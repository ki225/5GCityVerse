"""Pure optional polling projection; full ledger/GET remains authoritative.

This is a display view, never input to native, policy, recovery or admission
verification. It copies known fields without renewing timestamps and derives
a historical delivery verdict from raw reports. Nested raw reports, execution tokens and unknown fields are not
forwarded. No I/O, clocks, state writes or implicit endpoint wiring.
"""
from collections.abc import Mapping
import math
from backend.onprem.policy.capacity_verdict import capacity_verdict


VIEW_SCHEMA = "cityverse.round-summary/v1"
IDENTITY = ("scenario", "supi", "slice", "sessionId", "podUid", "ueIp", "ip", "tun", "interface", "upf",
            "roundId", "generation", "policyRevision", "smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch",
            "qfi", "uplinkTeid", "downlinkTeid")
WINDOW = ("direction", "receiverPodUid", "endpoint", "port", "durationSeconds", "offeredTargetMbps",
          "startedAt", "finishedAt", "receiverStartedAt", "receiverFinishedAt", "observedAt",
          "receivedMbps", "offeredObservedMbps", "receivedBytes", "packets", "lostPackets", "source",
          "clientExit", "serverExit", "qfi")
WORKLOAD = ("schemaVersion", "profileId", "budgetKbpsPerDirection", "requestedUplinkKbps",
            "requestedDownlinkKbps", "requestedCombinedKbps", "appliedUplinkKbps", "appliedDownlinkKbps",
            "appliedCombinedKbps", "capReason", "comparisonFingerprint", "qosEffectClaimed")


def _scalar(value):
    if value is None or type(value) in (str, bool, int):
        return value
    if type(value) is float and math.isfinite(value):
        return value
    return None


def _object(value, fields, children=None):
    if not isinstance(value, Mapping):
        return None
    result = {name: _scalar(value[name]) for name in fields if name in value}
    for name, project in (children or {}).items():
        if name in value:
            result[name] = project(value[name])
    return result


def _list(value, project):
    return [project(row) for row in value] if isinstance(value, (list, tuple)) else None


def _identity(value):
    return _object(value, (*IDENTITY, 'failureCode'), {'nas': lambda row: _object(row,
        ('source', 'supi', 'generation', 'podUid', 'observedAt', 'rmState', 'mmState', 'updateState'))})


def _window(value):
    return _object(value, WINDOW, {"binding": _identity})


def _workload(value):
    return _object(value, WORKLOAD, {"perUe": lambda rows: _list(rows, lambda row:
        _object(row, ("supi", "scenario", "slice", "requestedKbps", "appliedKbps")))})


def _counts(value):
    return _object(value, ("allocated", "registered", "pduEstablished", "trafficVerified", "requested", "failed",
                           "embb", "urllc", "mmtc", "v2x"))


def _action(value):
    return _object(value, ("id", "kind", "operation", "roundId", "generation", "policyRevision",
        "sourcePolicyRevision", "sourceSequence", "supi", "profileId", "strategy", "requested", "accepted",
        "installed", "effectVerified", "requestedAt", "finishedAt", "observedAt", "stage", "mode",
        "cleanupVerified", "cleanupState", "reconciliationRequired", "phase", "code", "errorType", "reason", "trafficActionId", "qfi"), {
        "counts": _counts, "workload": _workload,
        "reports": lambda rows: _list(rows, _window),
        "workerExits": lambda rows: _list(rows, lambda row: _object(row, ("key", "clientExit", "serverExit"))),
    })


def _measurement(value):
    return _object(value, (*IDENTITY, "source", "observedAt", "receivedUplinkMbps", "receivedDownlinkMbps", "rttMs"),
                   {"windows": lambda rows: _list(rows, _window)})


def _source(value):
    return (_object(value, ("name", "source", "available", "observedAt", "epoch"))
            if isinstance(value, Mapping) else _scalar(value))


def project_round_summary(snapshot):
    """Copy a bounded-schema display view; never repair missing observations.

    Absent keys remain absent; null stays null. Malformed nested/scalar values
    project to null rather than fabricated zero/empty evidence. Callers must
    opt in explicitly and keep the full evidence endpoint/ledger unchanged.
    """
    if not isinstance(snapshot, Mapping):
        raise ValueError("Round summary requires a snapshot object")
    result = _object(snapshot, ("roundId", "requestId", "generation", "policyRevision", "sequence", "observedAt",
        "stage", "executionOutcome", "cleanupStatus", "strategy"), {
        "allocation": lambda value: _object(value, ("baselineUes", "total"), {
            "events": lambda events: _object(events, ("concert", "typhoon", "accident", "medical", "iot_surge"))}),
        "requestedSliceUes": lambda value: _object(value, ("embb", "urllc", "v2x", "mmtc")),
        "trafficCounts": lambda value: _object(value, ("scope", "requested", "selected", "registered",
            "pduEstablished", "connectivityVerified", "observedTransmitting", "measurementScope", "observedAt")),
        "counts": _counts,
        "agentRuntime": lambda value: _object(value, ("roundId", "generation", "role", "phase", "tool",
            "response_id", "model", "status", "cycle", "code", "updatedAt")),
        "capabilities": lambda value: _object(value, ("start", "staticPolicy", "aiPolicy", "reason", "applicationMaxUes", "verifiedMaxUes", "verifiedMaxUesScope",
            "candidateMaxUes", "admissionMaxUes", "commissioningEnabled", "commissioningProfile", "commissioningLabel", "capacityStatus")),
        "perUe": lambda rows: _list(rows, _identity),
        "measurements": lambda rows: _list(rows, _measurement),
        "actions": lambda rows: _list(rows, _action),
        "errors": lambda rows: _list(rows, _scalar),
        "workload": _workload,
        "connectivityEvidence": lambda value: _object(value, ("source", "roundId", "generation", "stableSince",
            "observedAt", "verifiedAt"), {"identities": lambda rows: _list(rows, _identity),
                "evidenceSources": lambda rows: _list(rows, _source)}),
        "releaseProof": lambda value: _object(value, ("trafficStopped", "policiesAbsent", "rulesRestored",
            "uesReleased", "podsAbsent", "observedAt", "scope", "source", "roundId", "generation", "globalSmfInventoryComplete")),
    })
    result["viewSchema"] = VIEW_SCHEMA
    if "stage" in snapshot:
        result["performance"] = capacity_verdict(snapshot)
    return result
