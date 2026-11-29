"""Owner-scoped, read-only public context assembled from durable authority and evidence."""
from __future__ import annotations

from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, age_fresh
from datetime import datetime, timezone
from hashlib import sha256
import json
import time

from backend.onprem.intents.application.execution import invoke
from backend.onprem.core.errors import IntentNotFound


_OBSERVATION_GAP = "observation.unavailable_or_stale"
_CATALOG_GAP = "infrastructure.not_configured"
_PUBLIC_REASONS = {"allocation.revision_changed", "allocation.mode_mismatch", "allocation.lease_conflict",
                   "infrastructure.not_configured", "infrastructure.capacity_unavailable",
                   "infrastructure.write_unknown", "admission.binding_mismatch",
                   "session.interruption_budget_exhausted", _OBSERVATION_GAP,
                   "resource.dependencies_present"}


def _ref(identifier, revision, value):
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return {"id": identifier, "revision": revision, "digest": "sha256:" + sha256(encoded).hexdigest()}


def _source_snapshot(value, allocation_id, identifiers, now):
    """A per-site or stale read cannot attest a complete city census."""
    if (not isinstance(value, dict) or value.get("censusScope") != "city"
            or value.get("allocationId") != allocation_id
            or type(value.get("complete")) is not bool
            or not isinstance(value.get("items"), dict)
            or not set(value["items"]).issubset(identifiers)
            or not _fresh_evidence(value, now)):
        return False, {}
    return value["complete"], value["items"]


def _fresh_evidence(value, now):
    if not isinstance(value, dict) or not isinstance(value.get("evidenceRef"), str) or not value["evidenceRef"]:
        return False
    try:
        timestamp = iso_datetime(value["observedAt"])
        if timestamp.tzinfo is None:
            return False
        age = now - timestamp.timestamp()
        return age_fresh(age, EVIDENCE_WINDOW)
    except (KeyError, AttributeError, TypeError, ValueError, OverflowError):
        return False


def _public_reason(value):
    return value if isinstance(value, str) and value in _PUBLIC_REASONS else None


def _resource_evidence(value, now):
    if not _fresh_evidence(value, now):
        return False
    if value.get("existence") not in {"present", "absent", "unknown"} or value.get("readiness") not in {
            "ready", "not_ready", "unknown"}:
        return False
    if value["readiness"] == "ready" and value["existence"] != "present":
        return False
    if any(count is not None and (type(count) is not int or count < 0)
           for count in (value.get("consumerCount"), value.get("nativeDependencyCount"))):
        return False
    native_ref = value.get("nativeRef")
    if value["readiness"] == "ready" and native_ref is None:
        return False
    return native_ref is None or (isinstance(native_ref, dict) and
        set(native_ref) == {"uid", "epoch", "configurationDigest"} and
        all(isinstance(native_ref[key], str) for key in native_ref))


def _session_evidence(value, now):
    if not _fresh_evidence(value, now):
        return False
    actual = value.get("actualPath")
    verdicts = value.get("verdicts")
    return (isinstance(actual, dict) and set(actual) == {"gnbId", "upfId", "endpointId"}
            and all(item is None or isinstance(item, str) for item in actual.values())
            and isinstance(verdicts, dict)
            and set(verdicts) == {"registration", "pdu", "routing", "receiver"}
            and all(item in {"unknown", "passed", "failed"} for item in verdicts.values()))


class AllocationContextReader:
    def __init__(self, repository, *, catalog_reader=None, inventory_reader=None,
                 observation_reader=None, clock=time.time):
        self.repository = repository
        self.catalog_reader = catalog_reader
        self.inventory_reader = inventory_reader
        self.observation_reader = observation_reader
        self.clock = clock

    async def _snapshot(self, reader, allocation_id, identifiers):
        if reader is None:
            return False, {}
        try:
            identifiers = tuple(identifiers)
            value = await invoke(reader, allocation_id, identifiers)
            return _source_snapshot(value, allocation_id, set(identifiers), self.clock())
        except Exception:
            return False, {}

    async def _declarations(self, catalog_ref, budget_ref=None):
        if self.catalog_reader is None:
            return None
        try:
            city = await invoke(self.catalog_reader)
            if not isinstance(city, dict):
                return None
            digest = "sha256:" + sha256(json.dumps(city, sort_keys=True).encode()).hexdigest()
            if budget_ref and budget_ref['id'] == 'host-budgets':
                from backend.onprem.domain.intents.infrastructure import commissioned_host_budget_digest
                if (city.get('configRevision') != 'sha256:' + city['configDigest']
                        or commissioned_host_budget_digest(city) != budget_ref['digest']):
                    return None
                digest = city['configRevision']
            if digest != catalog_ref["digest"]:
                return None
            from backend.onprem.domain.city.projections import declared_cells
            facilities = [(identifier, value) for identifier, value in city.get("sites", {}).items()]
            facilities += [(row["cellId"], row) for row in declared_cells(city)]
            return [_ref(identifier, catalog_ref["revision"], value) for identifier, value in facilities]
        except Exception:
            return None

    async def read(self, principal_id, allocation_id):
        # read_context is deliberately unscoped; authorize before touching its private rows.
        owner = await invoke(self.repository.get_allocation, allocation_id, principal_id)
        if owner is None:
            raise IntentNotFound("Allocation not found")
        raw = await invoke(self.repository.read_context, allocation_id)
        allocation = raw["allocation"]
        if allocation["principal_id"] != principal_id or allocation["id"] != allocation_id:
            raise IntentNotFound("Allocation not found")
        payload = allocation["payload"]
        captured = self.clock()
        declarations = await self._declarations(payload["catalog_ref"], payload.get("budget_ref"))
        resources = raw["resources"]
        bindings = raw["session_bindings"]
        inventory_complete, inventory = await self._snapshot(
            self.inventory_reader, allocation_id, (row["id"] for row in resources))
        sessions_complete, observations = await self._snapshot(
            self.observation_reader, allocation_id, (row["id"] for row in bindings))
        gaps = []
        if declarations is None:
            gaps.append({"resourceId": allocation_id, "reasonCode": _CATALOG_GAP})
            declarations = []
        if not inventory_complete or not sessions_complete:
            gaps.append({"resourceId": allocation_id, "reasonCode": _OBSERVATION_GAP})

        public_resources = []
        for row in resources:
            detail = row["payload"]
            observed = inventory.get(row["id"])
            if not _resource_evidence(observed, captured):
                observed = None
                gaps.append({"resourceId": row["id"], "reasonCode": _OBSERVATION_GAP})
            public_resources.append({
                "resourceId": row["id"], "allocationId": allocation_id, "revision": row["revision"],
                "kind": row["kind"], "managementMode": detail["management_mode"],
                "siteId": detail.get("site_id"), "nodeId": detail.get("node_id"),
                "status": row["status"],
                "phase": detail["phase"],
                "nativeRef": observed.get("nativeRef") if observed else None,
                "existence": observed.get("existence", "unknown") if observed else "unknown",
                "readiness": observed.get("readiness", "unknown") if observed else "unknown",
                "consumerCount": observed.get("consumerCount") if observed else None,
                "nativeDependencyCount": observed.get("nativeDependencyCount") if observed else None,
                "observedAt": observed.get("observedAt") if observed else None,
                "evidenceRef": observed.get("evidenceRef") if observed else None,
                "reasonCode": _public_reason(detail.get("reason_code")),
                "recoveryRequired": bool(detail.get("recovery_required", row["status"] == "unknown")),
            })

        public_sessions = []
        for row in bindings:
            detail = row["payload"]
            expected = {name: detail.get(key) for name, key in
                        (("gnbId", "gnb_id"), ("upfId", "upf_id"), ("endpointId", "endpoint_id"))}
            if any(value is None for value in expected.values()):
                gaps.append({"resourceId": row["id"], "reasonCode": _OBSERVATION_GAP})
                continue
            observed = observations.get(row["id"])
            if not _session_evidence(observed, captured):
                observed = None
                gaps.append({"resourceId": row["id"], "reasonCode": _OBSERVATION_GAP})
            public_sessions.append({
                "bindingId": row["id"], "deviceId": row["device_id"], "status": row["status"],
                "phase": detail.get("phase", "waiting_infrastructure"), "expectedPath": expected,
                "actualPath": observed.get("actualPath") if observed else
                    {"gnbId": None, "upfId": None, "endpointId": None},
                "interruption": detail.get("interruption", {"startedAt": None, "deadlineAt": None,
                                                               "elapsedSeconds": 0}),
                "verdicts": observed.get("verdicts") if observed else
                    {name: "unknown" for name in ("registration", "pdu", "routing", "receiver")},
                "observedAt": observed.get("observedAt") if observed else None,
                "reasonCode": _public_reason(detail.get("reason_code")),
            })

        demand = None
        active_id = allocation["active_demand_id"]
        if active_id is not None:
            active = next((row for row in raw["demands"] if row["id"] == active_id), None)
            if active is None:
                raise ValueError("Active allocation demand is missing")
            detail = active["payload"]
            demand = {"demandId": active["id"], "allocationId": allocation_id,
                      "roundId": active["round_id"], "revision": active["revision"],
                      "status": active["status"], "resumeStatus": active["resume_status"],
                      "continuityPolicy": {"allowSessionRebuild": detail["continuity_policy"]["allow_session_rebuild"],
                                           "maximumInterruptionSeconds": detail["continuity_policy"]["maximum_interruption_seconds"]},
                      "demandRef": detail["demand_ref"], "operationId": detail.get("operation_id"),
                      "executionOutcome": detail["execution_outcome"],
                      "reasonCode": _public_reason(detail.get("reason_code")),
                      "createdAt": active["created_at"], "updatedAt": active["updated_at"]}
        capabilities = [{"action": row["action"], "status": row["status"],
                         "reasonCode": _public_reason(row.get("reasonCode", row.get("reason_code")))}
                        for row in payload.get("capabilities", [])]
        return {"schemaVersion": "cityverse.allocation-context/v1", "allocationId": allocation_id,
                "revision": allocation["revision"], "demand": demand, "catalogRef": payload["catalog_ref"],
                "declarations": declarations, "resources": public_resources, "sessions": public_sessions,
                "capabilities": capabilities, "evidenceGaps": gaps,
                "capturedAt": datetime.fromtimestamp(captured, timezone.utc).isoformat(),
                "complete": not gaps}
