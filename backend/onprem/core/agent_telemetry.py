"""Process-local agent traces. Only an explicitly configured collector receives spans."""
import asyncio
import json
import os
import re
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from hashlib import sha256

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from backend.onprem.core.agent_metrics import DeliveryBatch, GatewayMetrics

_W3C = TraceContextTextMapPropagator()
_tracer = trace.NoOpTracer()
_rates = None
_ledger = None
_metrics = GatewayMetrics()
_decision = ContextVar("agent_decision_id", default=None)

# Operations are labels, never arbitrary model-supplied tool names or resource identifiers.
_OPERATIONS = frozenset("""
    get_round_overview get_ue_qos get_cell_load get_access_options get_upf_slots get_upf_usage get_core_load
    get_host_pressure get_recent_decisions list_my_candidates explain_candidate list_proposed get_notes
    start_service_flows stop_service_flows place_application remove_application reestablish_sessions
    reattach_ue update_qos steer_session deploy_upf drain_upf deploy_gnb scale_nf upf_slot.cleanup
    openai.responses prometheus.query prometheus.discovery core.observations core.link_loads round.reconcile smf.reconcile
    smf.upf_capability smf.slot_census smf.session_rates smf.session_inspect smf.session-selection smf.upf-control-capability
    action_readback deployment traffic.query road_congestion verify_bearer
    smf.upf-control/read smf.upf-control/register smf.upf-control/selection smf.upf-control/unregister
    logs get create delete apply scale exec patch replace wait describe round_overview arbitrate
""".split())
_ROLE = r"(?:service|ran|core|traffic)"
_PHASE = r"(?:brief|propose|review|review_revision|cross_review|cross_review_revision|revise|application)"
_MODEL = r"(?:gpt-\d+(?:\.\d+)?|o\d+)(?:-\d{4}-\d{2}-\d{2})?"
_LABELS = {
    "agent": _ROLE, "phase": _PHASE, "kind": r"agent|action|read|tool|model", "transport": r"http|unix|kubectl",
    "model": _MODEL, "reportedModel": _MODEL,
    "callId": r"[0-9a-f]{32}", "attemptId": r"[0-9a-f]{32}", "parentCallId": r"[0-9a-f]{32}",
    "sourceCallId": r"[0-9a-f]{32}", "snapshotVersion": r"[0-9a-f]{16}", "traceId": r"[0-9a-f]{32}",
    "spanId": r"[0-9a-f]{16}", "outcome": r"success|denied|failed|cache_hit|timeout|cancelled",
    "reason": r"(?:provider_)?http_[1-5]\d\d|[A-Za-z]{1,48}(?:Error|Timeout)|CancelledError|"
              r"invalid|invalid_arguments|unknown_tool|wrong_task|not_authorized|token_budget|call_limit|tool_error|missing_evidence|"
              r"gateway_unavailable|action_rejected|operation_repeated|agents_only_propose|cleanup_incomplete|evidence_expired|"
              r"prometheus_(?:unavailable|not_found)|model_(?:refused|response_incomplete|response_schema_invalid|transport_unavailable)",
}
_NUMBERS = {"capturedAt", "turn", "retry", "number", "ms", "inputTokens", "outputTokens", "cachedTokens", "estimatedUsd"}


def _safe_label(key, value):
    if not isinstance(value, str):
        return "other"
    if key in ("name", "target"):
        return value if value in _OPERATIONS or re.fullmatch(_ROLE + r"\." + _PHASE, value) else "other"
    return value if re.fullmatch(_LABELS[key], value) else "other"


def safe_fields(fields):
    """Project a closed set before logs, custom sinks and persistent storage, including extension metadata."""
    result = {}
    for key, value in fields.items():
        if key in _LABELS or key in ("name", "target"):
            result[key] = None if value is None else _safe_label(key, value)
        elif key in _NUMBERS and type(value) in (float, int) and 0 <= value < 2**63:
            result[key] = value
        elif key == "roundId" and isinstance(value, str):
            result[key] = value if re.fullmatch(r"[a-z]\d{0,3}", value) else sha256(value.encode()).hexdigest()[:32]
        elif key == "rollback" and type(value) is bool:
            result[key] = value
    return result


@asynccontextmanager
async def running(exporter=None, *, ledger=None):
    """Keep application ownership of the SDK; background export must not delay decisions."""
    global _tracer, _rates, _ledger, _metrics
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider

    rates = json.loads(os.getenv("CITYVERSE_MODEL_USD_PER_MILLION", "null"))
    if rates is not None and (not isinstance(rates, dict) or set(rates) != {"input", "cached", "output"}
                              or not all(type(v) in (int, float) and 0 <= v <= 1e9 for v in rates.values())):
        raise ValueError("Set nonnegative USD per million input, cached and output tokens")
    _rates = rates
    provider = TracerProvider(resource=Resource({"service.name": "cityverse.onprem"}), shutdown_on_exit=False)
    if exporter is None and (os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")):
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        exporter = OTLPSpanExporter()
    _metrics = GatewayMetrics(provider.resource)
    if exporter is not None:
        provider.add_span_processor(DeliveryBatch(exporter, _metrics))
    if ledger is not None:
        ledger.start()
    _ledger = ledger
    _tracer = provider.get_tracer("cityverse.agents")
    try:
        yield provider
    finally:
        _tracer = trace.NoOpTracer()
        _rates = None
        _ledger = None
        shutdown = [provider.shutdown]
        if _metrics.owned_provider is not None:
            shutdown.append(_metrics.owned_provider.shutdown)
        if ledger is not None:
            shutdown.append(ledger.close)
        await asyncio.gather(*(asyncio.to_thread(stop) for stop in shutdown))


def record(event):
    if _decision.get():
        event["decisionId"] = _decision.get()
    if _ledger is not None:
        _ledger.submit(event.copy())
    _metrics.record(event)
    return _ledger is not None


def metrics():
    return _metrics.snapshot(_ledger)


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


@contextmanager
def decision_round():
    token = _decision.set(None)
    try:
        with span("cityverse.decision.round", context=Context()) as root:
            yield root
    finally:
        _decision.reset(token)


@contextmanager
def decision_readback(decision):
    """Continue only the read-only branch of an interrupted decision's trace."""
    token = _decision.set(decision["id"])
    try:
        context = _W3C.extract({"traceparent": decision.get("traceparent") or ""}, context=Context())
        with span("cityverse.reconcile", context=context, attributes={"cityverse.decision.id": decision["id"]}):
            yield
    finally:
        _decision.reset(token)


@contextmanager
def gateway_span(entry):
    fields = safe_fields(entry.fields)
    kind = fields.get("kind")
    attempt = "attemptId" in fields
    name = {"agent": "invoke_agent", "model": "gateway.model", "read": "gateway.read",
            "tool": "gateway.tool", "action": "gateway.action"}.get(kind, "cityverse.internal")
    if attempt:
        name = "gateway.attempt"
        attributes = {"cityverse.operation": fields["target"], "cityverse.transport": fields["transport"],
                      "cityverse.attempt.id": entry.id, "cityverse.attempt.number": fields["number"],
                      "cityverse.retry": fields["retry"]}
    else:
        attributes = {"cityverse.operation": fields["name"]}
    if "callId" in fields:
        attributes["cityverse.call.id"] = fields["callId"]
    if kind == "agent":
        attributes.update({"gen_ai.operation.name": name, "gen_ai.agent.name": fields.get("agent", "unknown"),
                           "cityverse.agent.phase": fields.get("phase", "unknown")})
    with span(name, attributes=attributes, kind=trace.SpanKind.CLIENT if attempt else trace.SpanKind.INTERNAL) as current:
        if attempt and fields["transport"] == "http" and fields["target"].startswith(("prometheus.", "smf.")):
            # Only trusted local services participate; never forward baggage or traces to the model provider.
            _W3C.inject(entry.headers)
        context = current.get_span_context()
        if context.is_valid:
            entry.note(traceId=trace.format_trace_id(context.trace_id), spanId=trace.format_span_id(context.span_id))
        try:
            yield
        finally:
            for key, attr in (("model", "gen_ai.request.model"), ("reportedModel", "gen_ai.response.model"),
                              ("parentCallId", "cityverse.parent_call.id"), ("sourceCallId", "cityverse.cache.source_id")):
                if entry.fields.get(key):
                    current.set_attribute(attr, _safe_label(key, entry.fields[key]))
            current.set_attribute("cityverse.outcome", _safe_label("outcome", entry.outcome or "success"))
            if entry.reason:
                current.set_attribute("cityverse.reason", _safe_label("reason", entry.reason))
            if entry.outcome in ("timeout", "failed", "denied"):
                current.set_status(trace.StatusCode.ERROR)
            if kind == "model":
                for key, attr in (("inputTokens", "gen_ai.usage.input_tokens"),
                                  ("cachedTokens", "gen_ai.usage.cache_read.input_tokens"),
                                  ("outputTokens", "gen_ai.usage.output_tokens"),
                                  ("estimatedUsd", "cityverse.cost.estimated_usd")):
                    if key in entry.fields and type(entry.fields[key]) in (int, float):
                        current.set_attribute(attr, entry.fields[key])


def model_usage(entry, usage, model):
    """Provider-reported counts for one turn. Cached input is included in input_tokens."""
    if entry is None or entry.kind != "model" or not isinstance(usage, dict) or "inputTokens" in entry.fields:
        return
    if isinstance(model, str):
        entry.note(reportedModel=model)
    inp, out = usage.get("input_tokens"), usage.get("output_tokens")
    if not all(type(v) is int and 0 <= v < 2**63 for v in (inp, out)):
        return
    entry.note(inputTokens=inp, outputTokens=out)
    details = usage.get("input_tokens_details")
    cached = details.get("cached_tokens") if isinstance(details, dict) else None
    if type(cached) is not int or not 0 <= cached <= inp:
        return
    entry.note(cachedTokens=cached)
    if _rates is not None:
        cost = (inp - cached) * _rates["input"] + cached * _rates["cached"] + out * _rates["output"]
        entry.note(estimatedUsd=cost / 1_000_000)


def decision_context(snapshot, decision_id):
    """The submitted request is the intent identity for rounds predating explicit intent IDs."""
    _decision.set(decision_id)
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
