"""Render bounded public scenario evidence, agent observations and discussion state."""
from __future__ import annotations
from collections.abc import Mapping
import math
import re
from backend.onprem.domain.capacity.performance import capacity_verdict
from backend.onprem.domain.evidence.ue import RequestGuardDiagnostic

REQUEST_BLOCKERS = frozenset({
    'ue.generation_not_ready', 'ue.retirement_quarantine', 'ue.request_generation_changed',
})
from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS as SESSION_FIELDS
from backend.onprem.domain.scenarios.lifecycle import validate_progress


VIEW_SCHEMA = "cityverse.round-summary/v1"
IDENTITY = ("scenario", "supi", "slice", "sessionId", "podUid", "ueIp", "ip", "tun", "interface", "upf",
            "roundId", "generation", "policyRevision", "smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch",
            "qfi", "uplinkTeid", "downlinkTeid")
IDENTITY = tuple(dict.fromkeys((*IDENTITY, *SESSION_FIELDS)))
WINDOW = ("direction", "receiverPodUid", "endpoint", "port", "durationSeconds", "offeredTargetMbps",
          "startedAt", "finishedAt", "receiverStartedAt", "receiverFinishedAt", "observedAt",
          "receivedMbps", "offeredObservedMbps", "receivedBytes", "packets", "lostPackets", "source",
          "clientExit", "serverExit", "qfi")
WORKLOAD = ("schemaVersion", "profileId", "budgetKbpsPerDirection", "serviceContractRevision", "requestedUplinkKbps",
            "requestedDownlinkKbps", "requestedCombinedKbps", "appliedUplinkKbps", "appliedDownlinkKbps",
            "appliedCombinedKbps", "capReason", "comparisonFingerprint", "qosEffectClaimed", "trafficMode")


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


def _workload(value, *, typed=False):
    result = _object(value, WORKLOAD, {"perUe": lambda rows: _list(rows, lambda row:
        _object(row, ("supi", "scenario", "slice", "requestedKbps", "appliedKbps",
                      "requestedUplinkKbps", "requestedDownlinkKbps", "appliedUplinkKbps", "appliedDownlinkKbps")))})
    if isinstance(value, Mapping) and value.get("profileId") == "controlled_qer_probe_v1":
        if (value.get("workloadKind") != "diagnostic_probe"
                or type(value.get("probeKbpsPerDirection")) is not int
                or not 1 <= value["probeKbpsPerDirection"] <= 100):
            return None
        result.update(workloadKind="diagnostic_probe", probeKbpsPerDirection=value["probeKbpsPerDirection"])
    if (typed and isinstance(value, Mapping)
            and value.get("schemaVersion") == "cityverse.round-workload/v1"
            and value.get("profileId") == "scenario-service-offered-load-v1"
            and value.get("trafficMode") == "qos" and value.get("qosEffectClaimed") is False):
        # A V2 device summary is not a PDU owner. Publish the existing bounded
        # declaration-only summary; native binding/receiver proof stays separate.
        result.pop("perUe", None)
        result.pop("serviceContractRevision", None)
        result.update(schemaVersion="cityverse.session-workload/v2",
                      profileId="session-service-offered-load-v2")
    return result


def _counts(value):
    return _object(value, ("allocated", "registered", "pduEstablished", "trafficVerified", "requested", "failed",
                           "embb", "urllc", "mmtc", "v2x"))


def _sla(value):
    if isinstance(value, Mapping) and value.get("schemaVersion") == "cityverse.service-sla/v1":
        return deepcopy(value)
    return _object(value, ("status", "reason", "scope", "historical", "windowId"), {
        "scenarios": lambda rows: _list(rows, lambda row:
            _object(row, ("scenario", "sampleId", "status", "reason")))})


def _display_sla(snapshot):
    """Read-only compatibility for completed v1 journals; never control input."""
    from backend.onprem.domain.scenarios.demand import ScenarioRequestError
    from backend.onprem.domain.scenarios.objectives import round_sla_assessment
    try:
        return round_sla_assessment(snapshot)
    except ScenarioRequestError as error:
        raw = snapshot.get("serviceRequirements")
        if not (snapshot.get("stage") == "completed" and isinstance(raw, Mapping)
                and raw.get("schemaVersion") == "cityverse.service-requirements/v1"
                and error.code == "INVALID_SERVICE_REQUIREMENTS"
                and str(error) == "Invalid service requirement schema or services"):
            raise
        return {"status": "unknown", "reason": "unsupported_historical_service_requirements",
                "scope": "historical-journal", "historical": True,
                "sourceSchemaVersion": raw["schemaVersion"], "supported": False,
                "scenarios": []}


def _action(value, *, typed_workload=False):
    result = _object(value, ("id", "kind", "operation", "roundId", "generation", "policyRevision",
        "sourcePolicyRevision", "sourceSequence", "supi", "profileId", "strategy", "requested", "accepted",
        "installed", "effectVerified", "requestedAt", "finishedAt", "observedAt", "stage", "mode",
        "cleanupVerified", "cleanupState", "reconciliationRequired", "phase", "code", "errorType", "reason", "trafficActionId", "qfi"), {
        "counts": _counts, "workload": lambda row: _workload(row, typed=typed_workload),
        "reports": lambda rows: _list(rows, _window),
        "workerExits": lambda rows: _list(rows, lambda row: _object(row, ("key", "clientExit", "serverExit"))),
    })
    if isinstance(value, Mapping):
        if value.get('kind') == 'demand_traffic_drain_requested':
            # A durable control journal event is not an actuator request or ACK.
            # Scope validation happens before projecting this private marker.
            result.update(requested=False, accepted=False, installed=False, effectVerified=False)
        if isinstance(value.get('nativeRequestBlocker'), str) and value['nativeRequestBlocker'] in REQUEST_BLOCKERS:
            result['nativeRequestBlocker'] = value['nativeRequestBlocker']
        diagnostic = RequestGuardDiagnostic.normalize(value.get('nativeRequestDiagnostic'))
        if diagnostic:
            result['nativeRequestDiagnostic'] = diagnostic
    return result


def _measurement(value):
    return _object(value, (*IDENTITY, "source", "observedAt", "receivedUplinkMbps", "receivedDownlinkMbps", "rttMs"),
                   {"windows": lambda rows: _list(rows, _window)})


def _source(value):
    return (_object(value, ("name", "source", "available", "observedAt", "epoch"))
            if isinstance(value, Mapping) else _scalar(value))


def project_agent_runtime(value):
    """Keep the existing public progress vocabulary while rich events stay private.

    This display projection never modifies the runtime or native evidence.
    Optional nulls and new event metadata must not break strict v1 clients.
    """
    if not isinstance(value, Mapping):
        return None
    statuses = {"started": "started", "completed": "completed", "failed": "failed",
        "entered": "started", "waiting": "started", "running": "started",
        "finished": "completed", "received": "completed", "proposed": "completed",
        "installed": "completed", "restored": "completed", "effect_verified": "completed",
        "no_op": "completed", "no_effect": "completed", "regressed": "completed", "no_holdout": "completed"}
    result = _object(value, ("roundId", "generation", "phase", "updatedAt"))
    if (not isinstance(result.get("roundId"), str) or not result["roundId"]
            or type(result.get("generation")) is not int or result["generation"] < 0
            or result.get("phase") not in {"initial", "challenge", "response", "completed", "failed"}
            or type(result.get("updatedAt")) not in (int, float) or result["updatedAt"] <= 0
            or not isinstance(value.get("status"), str) or value["status"] not in statuses):
        return None
    result["status"] = statuses[value["status"]]
    if isinstance(value.get("role"), str) and value["role"] in {"capacity_deployment", "qos_policy", "session_continuity"}:
        result["role"] = value["role"]
    if type(value.get("cycle")) is int and 0 <= value["cycle"] <= 10000:
        result["cycle"] = value["cycle"]
    for key in ("tool", "model", "response_id", "code"):
        if isinstance(value.get(key), str) and re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", value[key]):
            result[key] = value[key]
    return result


def project_capabilities(value, *, now):
    return _object(value, ("start", "staticPolicy", "aiPolicy", "reason", "applicationMaxUes", "verifiedMaxUes", "verifiedMaxUesScope",
        "candidateMaxUes", "admissionMaxUes", "commissioningEnabled", "commissioningProfile", "commissioningLabel", "capacityStatus",
        "formalAiEndpoint", "formalAiRequiresContract"))


def project_round_summary(snapshot, *, now):
    """Copy a bounded-schema display view; never repair missing observations.

    Absent keys remain absent; null stays null. Malformed nested/scalar values
    project to null rather than fabricated zero/empty evidence. Callers must
    opt in explicitly and keep the full evidence endpoint/ledger unchanged.
    """
    if not isinstance(snapshot, Mapping):
        raise ValueError("Round summary requires a snapshot object")
    _validate_drain_marker(snapshot)
    result = _object(snapshot, ("roundId", "requestId", "generation", "policyRevision", "sequence", "observedAt",
        "stage", "executionOutcome", "cleanupStatus", "strategy", "trafficMode", "populationRevision"), {
        "populationPending": lambda value: _object(value, ('operationId', 'baseRevision')),
        "allocation": lambda value: _object(value, ("baselineUes", "total"), {
            "events": lambda events: _object(events, ("video_streaming", "realtime_control", "connected_traffic", "factory_iot"))}),
        "spatialDemand": spatial_display,
        "requestedSliceUes": lambda value: _object(value, ("embb", "urllc", "v2x", "mmtc")),
        "trafficCounts": lambda value: _object(value, ("scope", "requested", "selected", "registered",
            "pduEstablished", "connectivityVerified", "observedTransmitting", "measurementScope", "observedAt")),
        "counts": _counts,
        "agentRuntime": project_agent_runtime,
        "operationProgress": project_progress,
        "cleanupProgress": project_progress,
        "lifecycle": lambda value: deepcopy(value) if isinstance(value, Mapping) else None,
        "capabilities": lambda value: project_capabilities(value, now=now),
        "perUe": lambda rows: _list(rows, _identity),
        "measurements": lambda rows: _list(rows, _measurement),
        "actions": lambda rows: _list(rows, lambda row: _action(row,
            typed_workload=snapshot.get("schemaVersion") == "cityverse.current-state/v2")),
        "errors": lambda rows: _list(rows, _scalar),
        "workload": _workload,
        "serviceRequirements": lambda value: deepcopy(value) if isinstance(value, Mapping) else None,
        "resolvedRequirements": lambda value: deepcopy(value) if isinstance(value, Mapping) else None,
        "connectivityEvidence": lambda value: _object(value, ("source", "roundId", "generation", "stableSince",
            "observedAt", "verifiedAt"), {"identities": lambda rows: _list(rows, _identity),
                "evidenceSources": lambda rows: _list(rows, _source)}),
        "releaseProof": lambda value: _object(public_release_proof(value), ("networkContinuity", "trafficStopped", "policiesAbsent", "rulesRestored",
            "uesReleased", "podsAbsent", "observedAt", "scope", "source", "roundId", "generation", "globalSmfInventoryComplete",
            "ueLeaseReleased", "fleetPreserved")),
    })
    result["viewSchema"] = VIEW_SCHEMA
    if snapshot.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1':
        # Native rounds record their requested population in the startup receipt.
        result['schemaVersion'] = snapshot['schemaVersion']
        if 'startupReceipt' in snapshot:
            result['startupReceipt'] = _object(snapshot['startupReceipt'], ('expectedUes',))
    if snapshot.get('schemaVersion') == 'cityverse.current-state/v2' or 'nativeSessionBindings' in snapshot:
        result['nativeSessionBindings'] = project_native_session_bindings(snapshot, now=now)
    if result.get("agentRuntime") is None:
        result.pop("agentRuntime", None)
    if "stage" in snapshot:
        result["performance"] = capacity_verdict(snapshot)
        result["sla"] = (_sla(snapshot["sla"]) if snapshot.get("viewSchema") == VIEW_SCHEMA
                         and isinstance(snapshot.get("sla"), Mapping) else _display_sla(snapshot))
    return result

from copy import deepcopy


def with_traffic_counts(snapshot, *, copy_snapshot=True):
    """Decorate counts without mutating the input.

    Service responses already own their freshly loaded nested evidence. They
    can retain that tree rather than copying every raw worker report again.
    Other callers keep the original independent deep-copy behavior by default.
    """
    result = deepcopy(snapshot) if copy_snapshot else dict(snapshot)
    if snapshot.get("viewSchema") != VIEW_SCHEMA:
        result["sla"] = _display_sla(snapshot)
    owners = result.get("perUe", [])
    counts = result.get("counts", {})
    measurements = result.get("measurements", [])
    indexed = {row.get("supi"): row for row in owners}
    transmitting = None
    if (owners and len(indexed) == len(owners) == len(measurements)
            and {row.get("supi") for row in measurements} == set(indexed)
            and all(row.get("source") == "receiver" and row.get("roundId") == result.get("roundId")
                    and row.get("generation") == result.get("generation")
                    and row.get("sessionId") == indexed[row["supi"]].get("sessionId")
                    and all(type(row.get(key)) in (int, float) and math.isfinite(row[key]) and row[key] >= 0
                            for key in ("receivedUplinkMbps", "receivedDownlinkMbps")) for row in measurements)):
        transmitting = sum(any(row[key] > 0 for key in ("receivedUplinkMbps", "receivedDownlinkMbps"))
                           for row in measurements)
    if result.get("schemaVersion") == "cityverse.city-scenario-runtime/v1":
        requested = (result.get("startupReceipt") or {}).get("expectedUes")
        selected = len(owners) if "perUe" in result else None
    else:
        requested = result["allocation"]["total"]
        selected = len(owners)
    result["trafficCounts"] = {
        "scope": "selected-round-ues", "requested": requested,
        "selected": selected, "registered": counts.get("registered"),
        "pduEstablished": counts.get("pduEstablished"), "connectivityVerified": counts.get("trafficVerified"),
        "observedTransmitting": transmitting,
        "measurementScope": "last-receiver-window" if transmitting is not None else "unavailable",
        "observedAt": result.get("observedAt") if transmitting is not None else None,
    }
    return result


"""Pure public scenario response projections."""

def project_submission(value):
    """Expose bounded execution waits without treating queued work as failed."""
    if not isinstance(value, dict):
        return value
    if value.get('schemaVersion') == 'cityverse.scenario-queue/v1':
        return {**value, 'entries': [project_submission(row) for row in value['entries']]}
    if value.get('schemaVersion') != 'cityverse.scenario-submission/v1':
        return value
    result = dict(value)
    wait = result.pop('_wait', None)
    if wait is not None:
        result['waiting'] = dict(reasonCode=wait['reason'], state=wait['state'],
            operationId=wait['operation_id'], scope=wait['scope'],
            retryAfterSeconds=wait['retry_after'], nextCheckAt=wait['next_check_at'])
    return result


def project_progress(value):
    """Bounded display metadata, never evidence for readiness or ownership."""
    try:
        validate_progress(value)
    except (ValueError,TypeError):
        return None
    if any(value[key] is not None and not re.fullmatch(r'[A-Za-z0-9_.:-]{1,96}',value[key])
           for key in ('phase','waitingFor','reasonCode')):
        return None
    return dict(value)

def public_progress(snapshot):
    return {key:project_progress(snapshot[key]) for key in ('operationProgress','cleanupProgress')
            if key in snapshot}


def public_release_proof(proof):
    if not isinstance(proof, Mapping):
        return proof
    # Historical completions stored "verified". A missing proof never establishes continuity.
    continuity = 'proven' if proof.get('networkContinuity') in ('verified', 'proven') else 'unproven'
    return dict(proof, networkContinuity=continuity)


def legacy_round(snapshot):
    # These new internal contracts are exposed only by opt-in observation
    # endpoints; strict legacy full/start/cancel clients keep their schema.
    value = {k: v for k, v in snapshot.items() if k not in {"qosObjectives", "rttObservations", "latestCompletedObservation"}}
    if 'releaseProof' in value:
        value['releaseProof'] = public_release_proof(value['releaseProof'])
    _validate_drain_marker(snapshot)
    if isinstance(snapshot.get('actions'), list):
        value['actions'] = [_action(row) if isinstance(row, Mapping)
                            and row.get('kind') == 'demand_traffic_drain_requested' else row
                            for row in snapshot['actions']]
    if value.get('fixedPopulation'):
        value['fixedPopulation'] = public_allocation(value['fixedPopulation'])
    if 'allocation' in value:
        value['allocation'] = public_spatial_record(value['allocation'])
    if 'spatialDemand' in value:
        value['spatialDemand'] = spatial_display(value['spatialDemand'])
    return value


def public_topology_revision(value):
    """Serialize only canonical bounded ordinals; malformed values remain unknown."""
    from backend.onprem.domain.city.definitions import parse_topology_revision
    if type(value) is int:
        return str(value) if 1 <= value <= 9223372036854775807 else None
    try:
        parse_topology_revision(value)
    except ValueError:
        return None
    return value


def public_spatial_record(value):
    """Detach public spatial records without changing persisted integer revisions."""
    if not isinstance(value, Mapping):
        return None
    result = deepcopy(value)
    if 'topologyRevision' in result:
        result['topologyRevision'] = public_topology_revision(result['topologyRevision'])
    for name in ('resolution', 'placementDemand'):
        if name in result:
            result[name] = public_spatial_record(result[name])
    return result




def spatial_display(value):
    """Historical coordinates are readable but never relabelled as current metres."""
    if not isinstance(value, Mapping):
        return None
    result = public_spatial_record(value)
    result.pop('spatialContext',None)
    result['migrationStatus'] = 'legacy-unsupported-spatial-context'
    return result


def _validate_drain_marker(snapshot):
    if any(isinstance(row, Mapping) and row.get('kind') == 'demand_traffic_drain_requested'
           for row in snapshot.get('actions', ())):
        from backend.onprem.domain.scenarios.lifecycle import continuous_drain_marker
        continuous_drain_marker(snapshot)


def present_round_result(value):
    if (isinstance(value, dict) and value.get('roundId')
            and value.get('schemaVersion') != 'cityverse.scenario-submission/v1'
            and 'allocation' in value):
        snapshot = with_traffic_counts(value)
        if isinstance(snapshot.get('capabilities'), dict):
            snapshot['capabilities'] = {**snapshot['capabilities'], **strategy_capabilities()}
        return legacy_round(snapshot)
    return value


def sanitize_progress(value):
    result = {key: item for key, item in value.items()
              if key not in {'operationProgress', 'cleanupProgress'}}
    result.update(public_progress(value))
    return result


def public_allocation(value):
    result = deepcopy(value)
    for row in result.get('allocations', []):
        for name in ('supi', 'credentialGroup', 'networkScope', 'subscriptionRef'):
            row.pop(name, None)
    return result

from backend.onprem.domain.evidence.sessions import SCHEMA as SESSION_BINDING_SCHEMA, validate_session_bindings


def project_native_session_bindings(snapshot, *, now):
    value = validate_session_bindings(snapshot, now=now)
    if value is None:
        return {'schemaVersion': SESSION_BINDING_SCHEMA, 'available': False, 'reason': 'native_session_evidence_unavailable'}
    return {**value, 'available': True}



def strategy_capabilities():
    """Public service routes are presentation metadata, not native authority."""
    return {"formalAiEndpoint": "/api/intents/submit", "formalAiRequiresContract": True}

from backend.onprem.core.errors import ApplicationError
import asyncio


async def with_runtime_discussion(context, value, owner, *, run_id=None):
    if not isinstance(value, dict):
        return value
    # These are private journal/engine envelopes regardless of adapter
    # availability or whether the requested run belongs to a city demand.
    value = {key: item for key, item in value.items()
             if key not in {'ai', 'controlReceipt', 'scenario_control_receipt', 'executionContext'}}
    if 'releaseProof' in value:
        value['releaseProof'] = public_release_proof(value['releaseProof'])
    run_id = run_id or value.get('roundId') or value.get('scenarioRunId')
    workspace = getattr(context, 'city_demand_workspace', None)
    reader = getattr(getattr(workspace, 'repository', None), 'discussion_for_run', None)
    raw_control = value.get('schemaVersion') == 'cityverse.scenario-control/v1'
    if not run_id or not callable(reader):
        if not raw_control:
            return value
        from backend.onprem.domain.intents.discussion_readmodel import project_discussion
        return dict(schemaVersion='cityverse.discussion-operation/v1', scenarioRunId=run_id,
                    orchestration=project_discussion(value))
    try:
        view = await asyncio.to_thread(reader, run_id, owner)
    except ApplicationError as error:
        if error.status == 404:
            # Historical non-city-demand receipts still get no raw private payload.
            if not raw_control:
                return value
            from backend.onprem.domain.intents.discussion_readmodel import project_discussion
            return dict(schemaVersion='cityverse.discussion-operation/v1', scenarioRunId=run_id,
                        orchestration=project_discussion(value))
        raise
    if raw_control:
        # A retry returns a public acknowledgement, never executionContext,
        # raw native snapshots, model arguments or prior private attempts.
        return dict(schemaVersion='cityverse.discussion-operation/v1', scenarioRunId=run_id,
                    orchestration=view)
    return {**{k: v for k, v in value.items() if k not in {'ai', 'controlReceipt'}}, 'orchestration': view}

from backend.onprem.core.time_codec import iso_datetime
from datetime import datetime, timezone

def _seconds(value):
    if type(value) in (int, float) and math.isfinite(value):
        return float(value)
    if isinstance(value, str):
        try:
            parsed = iso_datetime(value)
            if parsed.tzinfo is not None:
                return parsed.timestamp()
        except ValueError:
            pass
    raise ValueError('Observation timestamp is invalid')

def _text(value):
    return value if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_.:/-]{1,160}", value) else None

def _number(value):
    return value if type(value) in (int, float) and math.isfinite(value) and value >= 0 else None

def _time(value):
    try:
        return datetime.fromtimestamp(_seconds(value), timezone.utc).isoformat()
    except (ValueError, TypeError, OverflowError, OSError):
        return None


NODE_IDS = ("gnb", "amf", "smf", "pcf", "nssf", "udm-ausf", "nrf", "upf", "dn")

NF_NODES = {"amf": "amf", "smf": "smf", "pcf": "pcf", "nssf": "nssf",
            "udm": "udm-ausf", "ausf": "udm-ausf", "nrf": "nrf", "upf": "upf"}

TARGET_KEYS = {"mapNodeId", "scenario", "slice", "workloadRef", "podUid", "shared"}

def clean_targets(value):
    """The event channel accepts identifiers, never model text or arbitrary keys."""
    if not isinstance(value, list) or len(value) > 8:
        return []
    result = []
    for row in value:
        if (not isinstance(row, dict) or set(row) != TARGET_KEYS
                or row.get("mapNodeId") not in NODE_IDS or type(row.get("shared")) is not bool
                or any(row.get(k) is not None and _text(row[k]) is None
                       for k in TARGET_KEYS - {"mapNodeId", "shared"})):
            return []
        if row not in result:
            result.append(dict(row))
    return result

def evidence_targets(evidence, snapshot=None):
    """NF roles and dedicated slice attribution come from captured identities."""
    result = []
    parts = evidence.get("parts", []) if evidence.get("kind") == "overview" else [evidence]
    for part in parts:
        for row in part.get("workloads", []) + part.get("metrics", []):
            node = NF_NODES.get(row.get("nfType"))
            if node is None or not _text(row.get("podUid")) or not _text(row.get("workloadRef")):
                continue
            bound = [b for b in part.get("bindings", []) if b.get("status") == "bound"
                     and b.get("podUid") == row.get("podUid") and b.get("workloadRef") == row.get("workloadRef")]
            scopes = bound if node == "upf" and bound else [{}]
            for scope in scopes:
                scenarios = sorted({r.get("scenario", r.get("eventId")) for r in (snapshot or {}).get("perUe", [])
                    if r.get("slice") == scope.get("slice") and r.get("upf") == scope.get("upf")
                    and r.get("upfEpoch") == scope.get("upfEpoch") and _text(r.get("scenario", r.get("eventId")))})
                for scenario in scenarios or [None]:
                    result.append({"mapNodeId": node, "scenario": scenario, "slice": _text(scope.get("slice")),
                        "workloadRef": _text(row.get("workloadRef")), "podUid": _text(row.get("podUid")),
                        "shared": not bool(scope) or not bool(scenarios)})
    return clean_targets(result[:8])


def redact_log_lines(raw, *, limit=100):
    """Bound and redact at collection AND publication; never retain raw secrets."""
    raw = re.sub(r"-----BEGIN [^-]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-]*PRIVATE KEY-----|$)", "[redacted-private-key]", str(raw)[-65536:])
    result = []
    for line in raw.splitlines()[-min(limit, 100):]:
        line = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", line)
        # A credential value may be quoted, escaped or contain whitespace. Keep
        # the diagnostic prefix and discard the entire remaining field suffix;
        # tokenizing at whitespace would retain part of a real password.
        line = re.sub(r"(?i)(\b(?:authorization|api[_-]?key|token|password|secret|credential|private[_-]?key)['\"]?\s*[:=]\s*).*$", r"\1[redacted]", line)
        line = re.sub(r"(?i)(\bbearer\s+)[^\s,;\"']+", r"\1[redacted]", line)
        line = re.sub(r"(?i)(https?://)[^\s/@:]+:[^\s/@]+@", r"\1[redacted]@", line)
        line = re.sub(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b", "[redacted-token]", line)
        line = re.sub(r"(?i)\b(?:imsi-|supi-|msisdn-)?\d{10,16}\b", "[redacted-id]", line)
        line = re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}\b", "[redacted-ip]", line)
        line = re.sub(r"[\x00-\x08\x0b-\x1f\x7f]", "", line)
        result.append(line[:4096])
    return result
