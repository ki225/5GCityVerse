"""Low-cardinality delivery and gateway counters, independent of trace sampling."""
import os
from collections import Counter
from threading import Lock

from opentelemetry import metrics
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult

_KINDS = {"agent", "model", "tool", "read", "action"}
_OUTCOMES = {"success", "cache_hit", "denied", "timeout", "failed", "cancelled"}


class GatewayMetrics:
    def __init__(self, resource=None):
        self.lock = Lock()
        self.counts = Counter()
        self.calls = Counter()
        self.exporting = False
        self.owned_provider = None
        provider = metrics.get_meter_provider()
        if resource is not None and (os.getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT") or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")):
            from opentelemetry.sdk.metrics import MeterProvider
            if not isinstance(provider, MeterProvider):
                from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
                from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
                reader = PeriodicExportingMetricReader(OTLPMetricExporter())
                self.owned_provider = provider = MeterProvider(metric_readers=[reader], resource=resource, shutdown_on_exit=False)
        meter = provider.get_meter("cityverse.agents")
        self.counter = meter.create_counter("cityverse.gateway.calls", unit="{call}")
        self.latency = meter.create_histogram("cityverse.gateway.duration", unit="s")

    def record(self, event):
        with self.lock:
            self.counts[event["event"]] += 1
            if event["event"] != "call.finished":
                return
            kind = event["kind"] if event["kind"] in _KINDS else "other"
            outcome = event["outcome"] if event["outcome"] in _OUTCOMES else "other"
            self.calls[kind, outcome] += 1
        labels = {"cityverse.kind": kind, "cityverse.outcome": outcome}
        self.counter.add(1, labels)
        self.latency.record(event["ms"] / 1000, labels)

    def snapshot(self, ledger):
        with self.lock:
            n = self.counts.copy()
            calls = self.calls.copy()
        received, finished = n["call.received"], n["call.finished"]
        total = n["exported"] + n["failed"] + n["dropped"] + n["pending"]
        return dict(callsReceived=received, callsFinished=finished, callCoverage=finished / received if received else None,
                    calls=[dict(kind=k, outcome=o, count=c) for (k, o), c in sorted(calls.items())],
                    attemptsStarted=n["attempt.started"], attemptsFinished=n["attempt.finished"],
                    **(ledger.counters() if ledger else dict(ledgerWritten=0, ledgerDropped=0, ledgerPending=0)),
                    exportEnabled=self.exporting, spansExported=n["exported"], spansFailed=n["failed"],
                    spansDropped=n["dropped"], spansPending=n["pending"],
                    exportRate=n["exported"] / total if total else None)


class CountedExporter(SpanExporter):
    def __init__(self, exporter, metrics):
        self.exporter, self.metrics = exporter, metrics

    def export(self, spans):
        result = SpanExportResult.FAILURE
        try:
            result = self.exporter.export(spans)
        except Exception:
            pass  # Count failures without logging exporter details (headers or endpoints).
        with self.metrics.lock:
            self.metrics.counts["pending"] -= len(spans)
            self.metrics.counts["exported" if result == SpanExportResult.SUCCESS else "failed"] += len(spans)
        return result

    def shutdown(self):
        self.exporter.shutdown()


class DeliveryBatch(BatchSpanProcessor):
    """Bound queued + in-flight spans before SDK enqueue so drops are countable without SDK internals."""
    def __init__(self, exporter, metrics):
        self.limit = int(os.getenv("OTEL_BSP_MAX_QUEUE_SIZE", "2048"))
        self.metrics = metrics
        size = min(self.limit, int(os.getenv("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", "512")))
        super().__init__(CountedExporter(exporter, metrics), max_queue_size=self.limit, max_export_batch_size=size)
        metrics.exporting = True

    def on_end(self, span):
        if not span.context.trace_flags.sampled:
            return
        with self.metrics.lock:
            if self.metrics.counts["pending"] >= self.limit:
                self.metrics.counts["dropped"] += 1
                return
            self.metrics.counts["pending"] += 1
        super().on_end(span)
