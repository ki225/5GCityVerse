"""Round-scoped operator control. Browser correlation IDs are not authority."""
from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.intents.intent_report import child_report
from backend.onprem.domain.scenarios.round_verdict import (
    MIN_DECISION_PROBES, STALE_SECONDS, demand_samples, observation_time, round_verdict, sample_shortfalls, valid_reading,
)


def validate(request):
    numbers = ("generation", "controlRevision", "stateRevision")
    if (not isinstance(request.get("roundId"), str) or not request["roundId"].strip()
            or request.get("operation") not in ("pause", "resume")
            or any(type(request.get(k)) is not int or request[k] < 0 for k in numbers)
            or request.keys() - {"roundId", "operation", "handoffOperationId", *numbers}
            or ("handoffOperationId" in request and not isinstance(request["handoffOperationId"], str))):
        raise ApplicationError(400, "INVALID_REQUEST", "Expected a scoped pause or resume command")


def _ready(snapshot, targets, incident):
    demands = snapshot["startupReceipt"]["demands"]
    active = {d["demandId"] for d in demands if d.get("trafficStarted") and d.get("pduEstablished") and d.get("state") != "failed"}
    contract = snapshot.get("intentContract")
    children = (contract or {}).get("children", {})
    if (not active or len(active) != len(demands) or active != set(targets) or sample_shortfalls(snapshot, active)
            or (contract and active != children.keys())):
        return False
    now = observation_time(snapshot)
    samples = demand_samples(snapshot)
    for key in active:
        latest = samples[key][-1]
        receiver = latest.get("receiverInterval") or {}
        echoes = [(r.get("applicationProbe") or {}) for r in samples[key] if r.get("applicationProbe")]
        if not echoes:
            return False
        stamps = (latest["sampledAt"], receiver.get("closedAt") or latest.get("windowOpenedAt"),
                  echoes[-1].get("windowEnd") or echoes[-1].get("windowStart"))
        if not all(valid_reading(t) and 0 <= now - t <= STALE_SECONDS for t in stamps):
            return False
    for row in round_verdict(snapshot, targets)["perUe"]:
        key = row["demandId"]
        if contract:
            report = child_report(key, children[key], targets[key], row)
            if report["measurementState"] == "undecided" or any(t["measurementState"] == "undecided" for t in report["targets"]):
                return False
        if (row["pending"] or row["verdict"] == "undecided" or not row["metrics"]
                or any(m["sampleCount"] < MIN_DECISION_PROBES for m in row["metrics"])):
            return False
        if incident and (row["verdict"] != "met" or row["latest"] != "met"):
            return False
    return True


def transition(snapshot, request, targets, stamp):
    previous = snapshot.get("iterationControl") or {}
    incident = snapshot.get("humanHandoff")
    pause = request["operation"] == "pause"
    if (snapshot.get("roundId") != request["roundId"] or snapshot.get("stage") != "running"
            or snapshot.get("decisionPolicy") != "negotiate" or not snapshot.get("directExecution")
            or snapshot.get("generation") != request["generation"]
            or previous.get("revision", 0) != request["controlRevision"]
            or bool(previous.get("paused") or incident) == pause
            or (incident and not incident.get("operationId"))
            or request.get("handoffOperationId") != (incident or {}).get("operationId")):
        raise ApplicationError(409, "scenario.control_changed", "Round control changed")
    if not pause:
        if incident and incident.get("reasonCode") not in ("verification_timeout", "peer_regression", "target_regression"):
            raise ApplicationError(409, "scenario.unconfirmed_write", "An unresolved operation requires reconciliation")
        for decision in snapshot.get("aiDecisions", ()):
            if (decision["phase"] in ("deciding", "discussed", "negotiated", "applying")
                    or decision.get("measurementState") == "awaiting_interval"
                    or (decision.get("executionClaimedAt") and decision.get("applied") is None
                        and (decision.get("compensation") or {}).get("status") != "restored")):
                raise ApplicationError(409, "scenario.unconfirmed_write", "A decision is not yet settled")
        if not _ready(snapshot, targets, incident):
            raise ApplicationError(409, "scenario.evidence_not_ready", "Fresh and complete receiver evidence is required")
        snapshot.pop("humanHandoff", None)
    control = dict(paused=pause, revision=request["controlRevision"] + 1, changedAt=stamp)
    if incident:
        control["reviewedOperationId"] = incident["operationId"]
    snapshot.update(iterationControl=control, editWindow="open" if pause else "closed")
    return control
