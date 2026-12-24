"""Process-local agent traces. Only an explicitly configured collector receives spans."""
import asyncio
import os
from contextlib import asynccontextmanager, contextmanager
from hashlib import sha256

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

_W3C = TraceContextTextMapPropagator()
_tracer = trace.NoOpTracer()


@asynccontextmanager
async def running(exporter=None):
    """Keep application ownership of the SDK; background export must not delay decisions."""
    global _tracer
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource({"service.name": "cityverse.onprem"}), shutdown_on_exit=False)
    if exporter is None and (os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")):
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        exporter = OTLPSpanExporter()
    if exporter is not None:
        provider.add_span_processor(BatchSpanProcessor(exporter))
    _tracer = provider.get_tracer("cityverse.agents")
    try:
        yield provider
    finally:
        _tracer = trace.NoOpTracer()
        await asyncio.to_thread(provider.shutdown)


@contextmanager
def span(name, *, context=None, attributes=None, kind=trace.SpanKind.INTERNAL):
    # Never attach exceptions: transport errors can contain model answers or request bodies.
    with _tracer.start_as_current_span(name, context=context, attributes=attributes, kind=kind,
                                       record_exception=False, set_status_on_exception=False) as current:
        try:
            yield current
        except BaseException:
            current.set_status(trace.StatusCode.ERROR)
            raise


def decision_round():
    return span("cityverse.decision.round", context=Context())


@contextmanager
def gateway_span(entry):
    fields = entry.fields
    if fields.get("transport") == "http" and fields["target"].startswith(("prometheus.", "smf.")):
        # Only trusted local services participate; never forward baggage or traces to the model provider.
        _W3C.inject(entry.headers)
    if "transport" in fields:
        yield
        return
    kind = fields.get("kind")
    name = {"agent": "invoke_agent", "model": "gateway.model", "read": "gateway.read",
            "tool": "gateway.tool", "action": "gateway.action"}.get(kind, "cityverse.internal")
    attributes = {"cityverse.operation": fields["name"]}
    if kind:
        attributes["cityverse.call.id"] = entry.id
    if kind == "agent":
        attributes.update({"gen_ai.operation.name": name, "gen_ai.agent.name": fields.get("agent", "unknown"),
                           "cityverse.agent.phase": fields.get("phase", "unknown")})
    with span(name, attributes=attributes) as current:
        try:
            yield
        finally:
            for key, attr in (("model", "gen_ai.request.model"), ("reportedModel", "gen_ai.response.model"),
                              ("parentCallId", "cityverse.parent_call.id"), ("sourceCallId", "cityverse.cache.source_id")):
                if fields.get(key):
                    current.set_attribute(attr, fields[key])
            current.set_attribute("cityverse.outcome", entry.outcome or "success")
            if entry.reason:
                current.set_attribute("cityverse.reason", entry.reason)
            if entry.outcome in ("timeout", "failed", "denied"):
                current.set_status(trace.StatusCode.ERROR)


def decision_context(snapshot, decision_id):
    """The submitted request is the intent identity for rounds predating explicit intent IDs."""
    root = trace.get_current_span()
    identity = snapshot.get("intentId") or snapshot.get("requestId") or snapshot["roundId"]
    root.set_attributes({"cityverse.intent.id": sha256(str(identity).encode()).hexdigest()[:32],
                         "cityverse.decision.id": decision_id, "cityverse.cycle": snapshot.get("decisionCount", 0)})
    previous = snapshot.get("aiDecisions") or []
    if previous and previous[-1].get("traceparent"):
        parent = _W3C.extract({"traceparent": previous[-1]["traceparent"]}, context=Context())
        link = trace.get_current_span(parent).get_span_context()
        if link.is_valid:
            root.add_link(link)
    carrier = {}
    _W3C.inject(carrier)
    return carrier


def verification(decision):
    # Receiver windows close in a later worker, after the decision task has returned.
    if decision.get("traceparent"):
        context = _W3C.extract({"traceparent": decision["traceparent"]}, context=Context())
        with span("cityverse.verify", context=context, attributes={
            "cityverse.fulfilment": decision.get("fulfilment", "unknown"),
            "cityverse.measurement": decision["measurementState"],
        }):
            pass
