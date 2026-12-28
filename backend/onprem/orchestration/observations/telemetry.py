"""One OpenTelemetry pipeline per application; no global providers are installed."""
import asyncio
import logging
import os
import time
from contextlib import contextmanager

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.logs import LogRecord, NoOpLoggerProvider, SeverityNumber
from opentelemetry.metrics import NoOpMeterProvider
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import BatchLogRecordProcessor, SimpleLogRecordProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Link, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from backend.onprem.storage.journals.logs import LEVEL, sanitize

_SEVERITY = dict(debug=SeverityNumber.DEBUG, info=SeverityNumber.INFO,
                 warning=SeverityNumber.WARN, error=SeverityNumber.ERROR)
_SECONDS = [.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300]
_LOGGERS = ('backend.onprem', 'uvicorn.error')


def remote_context(traceparent):
    """Context holding only the W3C parent; tracestate and baggage are never copied."""
    return TraceContextTextMapPropagator().extract({'traceparent': traceparent or ''})


def links(traceparent):
    """Span links to a persisted W3C traceparent; empty when there is none."""
    parent = trace.get_current_span(remote_context(traceparent)).get_span_context()
    return [Link(parent)] if parent.is_valid else []


def _without_exception(value):
    # Exception messages may quote bodies or identities: only the type name is logged.
    return type(value).__name__ if isinstance(value, BaseException) else value


class _LogBridge(logging.Handler):
    """Standard-library records enter the pipeline without tracebacks or extra attributes."""

    def __init__(self, telemetry):
        super().__init__(logging.INFO)
        self.telemetry = telemetry

    def emit(self, record):
        if record.name.endswith('.access'):
            return
        try:
            message, args = str(_without_exception(record.msg)), record.args
            if isinstance(args, dict):
                message %= {k: _without_exception(v) for k, v in args.items()}
            elif args:
                message %= tuple(map(_without_exception, args))
            level = ('error' if record.levelno >= logging.ERROR else
                     'warning' if record.levelno >= logging.WARNING else 'info')
            self.telemetry.log('backend', message, record.created, level=level)
        except Exception:
            self.handleError(record)


class Telemetry:
    """No-op until start(); shutdown() flushes and returns it to no-op."""

    def __init__(self):
        self._providers = ()
        self._bridge = _LogBridge(self)
        self._bind(trace.NoOpTracerProvider(), NoOpMeterProvider(), NoOpLoggerProvider())

    def _bind(self, traces, meters, logs):
        self.tracer = traces.get_tracer('cityverse')
        self._logger = logs.get_logger('cityverse')
        meter = meters.get_meter('cityverse')

        def duration(name):
            return meter.create_histogram(name, unit='s', explicit_bucket_boundaries_advisory=_SECONDS)

        self._requests = duration('http.server.request.duration')
        self._operations = duration('cityverse.operation.duration')
        self._failures = meter.create_counter('cityverse.operation.failures')
        self._cpu = meter.create_gauge('cityverse.pod.cpu', unit='m{cpu}')
        self._memory = meter.create_gauge('cityverse.pod.memory', unit='MiBy')
        self._restarts = meter.create_gauge('cityverse.pod.restarts', unit='{restart}')
        self._received = meter.create_histogram('cityverse.traffic.received', unit='Mbit/s')
        self._rtt = meter.create_histogram('cityverse.traffic.rtt_p95', unit='ms')
        self._packets = meter.create_counter('cityverse.traffic.packets', unit='{packet}')
        self._lost = meter.create_counter('cityverse.traffic.lost_packets', unit='{packet}')
        self._sla = meter.create_counter('cityverse.qos.sla_transitions')

    def start(self, read_model):
        """`read_model` is the SQLite log exporter behind the UI; OTLP is added when configured."""
        resource = Resource.create({'service.name': os.environ.get('OTEL_SERVICE_NAME') or 'cityverse-backend'})
        traces = TracerProvider(resource=resource, shutdown_on_exit=False)
        logs = LoggerProvider(resource=resource, shutdown_on_exit=False)
        logs.add_log_record_processor(SimpleLogRecordProcessor(read_model))
        readers = []
        # Only configure the requested signals. An unset endpoint must not send to an arbitrary listener.
        base = os.getenv('OTEL_EXPORTER_OTLP_ENDPOINT', '')
        if os.getenv('OTEL_EXPORTER_OTLP_TRACES_ENDPOINT', base).strip():
            traces.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(timeout=3)))
        if os.getenv('OTEL_EXPORTER_OTLP_LOGS_ENDPOINT', base).strip():
            logs.add_log_record_processor(BatchLogRecordProcessor(OTLPLogExporter(timeout=3), max_queue_size=8192))
        if os.getenv('OTEL_EXPORTER_OTLP_METRICS_ENDPOINT', base).strip():
            readers.append(PeriodicExportingMetricReader(OTLPMetricExporter(timeout=3)))
        meters = MeterProvider(resource=resource, metric_readers=readers, shutdown_on_exit=False)
        self._providers = traces, meters, logs
        self._bind(traces, meters, logs)
        for name in _LOGGERS:
            logging.getLogger(name).addHandler(self._bridge)

    def shutdown(self):
        for name in _LOGGERS:
            logging.getLogger(name).removeHandler(self._bridge)
        providers, self._providers = self._providers, ()
        for provider in providers:
            try:
                provider.shutdown()
            except Exception as error:
                logging.getLogger(__name__).warning('Telemetry shutdown: %s', type(error).__name__)
        self._bind(trace.NoOpTracerProvider(), NoOpMeterProvider(), NoOpLoggerProvider())

    def log(self, source, line, at=None, *, level=None, previous=False, origin=None):
        """The only way into the log pipeline: everything is sanitized before any exporter."""
        if not level:
            match = LEVEL.search(line)
            word = match[0].lower() if match else None
            level = ('info' if not word else 'debug' if word in ('debug', 'trace') else
                     'warning' if word.startswith('warn') else 'error')
        attributes = {'cityverse.log.source': sanitize(source), 'cityverse.log.previous': bool(previous)}
        if origin:
            attributes['cityverse.log.origin'] = origin
        now = time.time()
        self._logger.emit(LogRecord(
            timestamp=int((now if at is None else at) * 1e9), observed_timestamp=int(now * 1e9),
            severity_number=_SEVERITY[level], severity_text=level, body=sanitize(line), attributes=attributes))

    @contextmanager
    def span(self, operation, *, links=(), **attributes):
        """Trace and time one operation; `operation` must be a fixed, low-cardinality name."""
        started = time.monotonic()
        with self.tracer.start_as_current_span(
                operation, links=links, record_exception=False, set_status_on_exception=False,
                attributes={'cityverse.' + k: v for k, v in attributes.items() if v is not None}) as span:
            try:
                yield span
            except asyncio.CancelledError:
                span.set_attribute('cityverse.cancelled', True)
                raise
            except Exception as error:
                self.fail(operation, type(error).__name__)
                raise
            finally:
                self._operations.record(time.monotonic() - started, {'operation': operation})

    def fail(self, operation, code):
        """Count a failure and mark the current span, if one is still recording."""
        self._failures.add(1, {'operation': operation})
        span = trace.get_current_span()
        if span.is_recording():
            span.set_status(StatusCode.ERROR)
            span.set_attribute('error.type', str(code)[:200])

    def annotate(self, **attributes):
        trace.get_current_span().set_attributes(
            {'cityverse.' + k: v for k, v in attributes.items() if v is not None})

    def request(self, seconds, attributes):
        self._requests.record(seconds, attributes)

    def pods(self, site):
        attributes = {'cityverse.site': site['id']}
        for gauge, key in ((self._cpu, 'cpuM'), (self._memory, 'memoryMiB'), (self._restarts, 'restarts')):
            if site.get(key) is not None:
                gauge.set(site[key], attributes)

    def traffic(self, sample):
        """Summarise one persisted receiver interval; the sample itself is not changed."""
        try:
            direction = sample.get('direction')
            legs = ((('ul', sample), ('dl', sample.get('downlink') or {})) if direction == 'bidirectional'
                    else (('dl' if direction == 'dl' else 'ul', sample),))
            for name, leg in legs:
                attributes = {'direction': name}
                if leg.get('receivedMbps') is not None:
                    self._received.record(leg['receivedMbps'], attributes)
                if leg.get('packets') is not None:
                    self._packets.add(leg['packets'], attributes)
                    self._lost.add(leg.get('lostPackets') or 0, attributes)
            rtt = ((sample.get('applicationProbe') or {}).get('rttMs') or {}).get('p95')
            if rtt is not None:
                self._rtt.record(rtt)
        except Exception as error:
            # The interval has already committed. A metrics failure must not trigger a retry.
            logging.getLogger(__name__).warning('Traffic metrics unavailable: %s', type(error).__name__)

    def sla(self, status):
        try:
            self._sla.add(1, {'status': status})
        except Exception as error:
            logging.getLogger(__name__).warning('SLA metrics unavailable: %s', type(error).__name__)
