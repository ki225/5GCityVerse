"""Strict public city-allocation views; private journal fields never cross this boundary."""
from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
import math
import re

from backend.onprem.intents.domain.allocations import RESOURCE_PHASES


_ID = re.compile(r"^.{1,128}$", re.DOTALL)
_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
_MISSING = object()
_VERDICT = {"unknown", "passed", "failed", "not_applicable"}
_DEMAND = {"accepted", "planning_infrastructure", "preparing_infrastructure", "admitting_sessions",
           "measuring", "operating", "blocked", "recovery_required", "draining_demand", "released"}
_OPERATION = {"queued", "running", "blocked", "recovery_required", "completed", "failed", "expired", "cancelled"}
_OP_PHASE = {"accepted", "planning", "precheck", "waiting_infrastructure", "admitting_sessions",
             "measuring", "postcheck", "releasing", "compensating", "waiting_evidence", "finished"}
def _value(source, name):
    if not isinstance(source, Mapping):
        raise ValueError("City projection requires a mapping")
    snake = re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()
    value = source.get(name, _MISSING)
    if value is _MISSING:
        value = source.get(snake, _MISSING)
    if value is _MISSING:
        raise ValueError(f"Missing city projection field: {name}")
    return value


def _record(source, fields):
    return {name: validator(_value(source, name)) for name, validator in fields.items()}


def _version(source, expected):
    value = source.get("schemaVersion", source.get("schema_version", expected)) if isinstance(source, Mapping) else None
    if value != expected:
        raise ValueError("Unsupported city schemaVersion")


def _enum(options):
    def check(value):
        if type(value) is not str or value not in options:
            raise ValueError("Invalid public enum")
        return value
    return check


def _id(value):
    if type(value) is not str or not _ID.fullmatch(value) or value != value.strip():
        raise ValueError("Invalid public ID")
    return value


def _revision(value):
    if type(value) is not int or not 1 <= value <= 2**53 - 1:
        raise ValueError("Invalid public revision")
    return value


def _count(value):
    if type(value) is not int or value < 0:
        raise ValueError("Invalid public count")
    return value


def _bool(value):
    if type(value) is not bool:
        raise ValueError("Invalid public boolean")
    return value


def _nullable(check):
    return lambda value: None if value is None else check(value)


def _time(value):
    if type(value) in (int, float) and math.isfinite(value):
        return datetime.fromtimestamp(value, timezone.utc).isoformat().replace("+00:00", "Z")
    if type(value) is str:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is not None and parsed.utcoffset() is not None:
            return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    raise ValueError("Invalid public timestamp")


def _digest(value):
    if type(value) is not str or not _DIGEST.fullmatch(value):
        raise ValueError("Invalid public digest")
    return value


def _list(check):
    def project(value):
        if type(value) is not list:
            raise ValueError("Invalid public list")
        return [check(item) for item in value]
    return project


def public_ref(value):
    return _record(value, {"id": _id, "revision": _revision, "digest": _digest})


def _capability(value):
    return _record(value, {"action": _id, "status": _enum({"configured", "not_configured", "unavailable"}),
                           "reasonCode": _nullable(_id)})


def allocation_view(value):
    _version(value, "cityverse.city-allocation/v1")
    result = _record(value, {"allocationId": _id, "revision": _revision, "mode": _enum({"continuous"}),
        "status": _enum({"active", "releasing", "released"}), "catalogRef": public_ref,
        "budgetRef": public_ref, "activeDemandId": _nullable(_id), "recoveryRequired": _bool,
        "lastOperationId": _nullable(_id), "capabilities": _list(_capability),
        "createdAt": _time, "updatedAt": _time})
    return {"schemaVersion": "cityverse.city-allocation/v1", **result}


def _continuity(value):
    # Read historical authority without granting it to a new execution. New
    # admission validates the stricter T01 contract before any mutation.
    result = _record(value, {"allowSessionRebuild": _bool, "maximumInterruptionSeconds": _nullable(_seconds)})
    if (result["allowSessionRebuild"] is False) != (result["maximumInterruptionSeconds"] is None):
        raise ValueError("Invalid continuity policy")
    return result


def _seconds(value):
    if type(value) not in (int, float) or not math.isfinite(value) or not 0 < value <= 300:
        raise ValueError("Invalid interruption budget")
    return value


def demand_view(value):
    _version(value, "cityverse.city-demand/v1")
    result = _record(value, {"demandId": _id, "allocationId": _id, "roundId": _id,
        "revision": _revision, "status": _enum(_DEMAND), "resumeStatus": _nullable(_enum(_DEMAND)),
        "continuityPolicy": _continuity, "demandRef": public_ref, "operationId": _nullable(_id),
        "executionOutcome": _enum({"unknown", "succeeded", "failed", "cancelled"}),
        "reasonCode": _nullable(_id), "createdAt": _time, "updatedAt": _time})
    if result["status"] in {"blocked", "recovery_required"} and result["resumeStatus"] is None:
        raise ValueError("Interrupted demand needs resumeStatus")
    return {"schemaVersion": "cityverse.city-demand/v1", **result}


def _native_ref(value):
    return _record(value, {"uid": _id, "epoch": _id, "configurationDigest": _digest})


def resource_view(value):
    _version(value, "cityverse.city-resource/v1")
    result = _record(value, {"resourceId": _id, "allocationId": _id, "revision": _revision,
        "kind": _enum({"node", "site", "gnb", "upf", "application"}),
        "managementMode": _enum({"bootstrap", "dynamic", "external"}), "siteId": _nullable(_id),
        "nodeId": _nullable(_id), "status": _enum({"inactive", "provisioning", "ready", "draining",
                                             "removing", "unknown", "failed"}), "phase": _id,
        "nativeRef": _nullable(_native_ref), "existence": _enum({"present", "absent", "unknown"}),
        "readiness": _enum({"ready", "not_ready", "unknown"}), "consumerCount": _nullable(_count),
        "nativeDependencyCount": _nullable(_count), "observedAt": _nullable(_time),
        "evidenceRef": _nullable(_id), "reasonCode": _nullable(_id), "recoveryRequired": _bool})
    if result["phase"] not in RESOURCE_PHASES[result["kind"]]:
        raise ValueError("Invalid resource phase")
    if (result["observedAt"] is None) != (result["evidenceRef"] is None):
        raise ValueError("Observation timestamp and evidence must travel together")
    return {"schemaVersion": "cityverse.city-resource/v1", **result}


def _path(value, *, actual=False):
    check = _nullable(_id) if actual else _id
    return _record(value, {"gnbId": check, "upfId": check, "endpointId": check})


def _interruption(value):
    return _record(value, {"startedAt": _nullable(_time), "deadlineAt": _nullable(_time),
                           "elapsedSeconds": _count})


def _session_verdicts(value):
    return _record(value, {name: _enum({"unknown", "passed", "failed"})
                           for name in ("registration", "pdu", "routing", "receiver")})


def session_view(value):
    _version(value, "cityverse.session-access/v1")
    result = _record(value, {"bindingId": _id, "deviceId": _id,
        "status": _enum({"pending", "admitting", "serving", "retiring", "retired", "recovery_required"}),
        "phase": _enum({"waiting_infrastructure", "admission_reserved", "admission_installed", "ran_connecting",
            "registered", "pdu_established", "binding_verified", "receiver_verified", "verify_destination",
            "stop_owned_flows", "close_old_admission", "retire_owned_session_and_context", "confirm_absence",
            "retired"}), "expectedPath": lambda row: _path(row),
        "actualPath": lambda row: _path(row, actual=True), "interruption": _interruption,
        "verdicts": _session_verdicts, "observedAt": _nullable(_time), "reasonCode": _nullable(_id)})
    return {"schemaVersion": "cityverse.session-access/v1", **result}


def operation_extension(value):
    _version(value, "cityverse.allocation-operation/v1")
    result = _record(value, {"allocationId": _id, "demandId": _nullable(_id),
        "allocationRevision": _revision, "demandRevision": _revision,
        "purpose": _enum({"activation", "service_optimization", "demand_release", "allocation_release"}),
        "phase": _enum(_OP_PHASE), "reasonCode": _nullable(_id),
        "retryAfterSeconds": _nullable(lambda n: n if type(n) is int and 1 <= n <= 60 else _invalid()),
        "verdicts": lambda row: _record(row, {name: _enum(_VERDICT) for name in
            ("installation", "access", "routing", "serviceEffect", "sla")}),
        "recoveryRequired": _bool})
    return {"schemaVersion": "cityverse.allocation-operation/v1", **result}


def _invalid():
    raise ValueError("Invalid public value")


def operation_receipt(value):
    _version(value, "cityverse.allocation-receipt/v1")
    result = _record(value, {"allocationId": _id, "demandId": _nullable(_id), "roundId": _nullable(_id),
        "revision": _revision, "operationId": _id, "operationUrl": str,
        "status": _enum(_OPERATION), "phase": _enum(_OP_PHASE), "reasonCode": _nullable(_id),
        "recoveryRequired": _bool})
    if result["operationUrl"] != f"/api/operations/{result['operationId']}":
        raise ValueError("Operation URL must identify the durable operation")
    return {"schemaVersion": "cityverse.allocation-receipt/v1", **result}


def context_view(value):
    _version(value, "cityverse.allocation-context/v1")
    result = _record(value, {"allocationId": _id, "revision": _revision,
        "demand": _nullable(demand_view), "catalogRef": public_ref, "declarations": _list(public_ref),
        "resources": _list(resource_view), "sessions": _list(session_view), "capabilities": _list(_capability),
        "evidenceGaps": _list(lambda row: _record(row, {"resourceId": _id, "reasonCode": _id})),
        "capturedAt": _time, "complete": _bool})
    return {"schemaVersion": "cityverse.allocation-context/v1", **result}
