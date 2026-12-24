"""Low-cardinality delivery and gateway counters, independent of trace sampling."""
import os
from collections import Counter
from threading import Lock

from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult


class GatewayMetrics:
    def __init__(self):
        self.lock = Lock()
        self.counts = Counter()
        self.exporting = False

    def record(self, event):
        with self.lock:
            self.counts[event["event"]] += 1

    def snapshot(self, ledger):
        with self.lock:
            n = self.counts.copy()
        received, finished = n["call.received"], n["call.finished"]
        total = n["exported"] + n["failed"] + n["dropped"] + n["pending"]
        return dict(callsReceived=received, callsFinished=finished, callCoverage=finished / received if received else None,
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
