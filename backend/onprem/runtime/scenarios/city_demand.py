"""Native, read-only preparation and exact live session observation."""
from __future__ import annotations

from backend.onprem.core.time_codec import NO_SKEW_WINDOW, age_fresh
from datetime import datetime, timezone
from hashlib import sha256

from backend.onprem.domain.intents.allocations import AllocationScope
from backend.onprem.domain.intents.infrastructure import (
    NativeDemandObservation,
    NativeSessionObservation,
    digest,
)
from backend.onprem.domain.intents.infrastructure import InfrastructurePolicy
from backend.onprem.core.time_codec import instant
from backend.onprem.domain.evidence.sessions import V2, IDENTITY_FIELDS, session_rows
import asyncio


class NativeCityDemand:
    def __init__(self, *, inventory, policy: InfrastructurePolicy, repository,
                 coordinator_reader, round_ledger, ue_controller, session_binding_reader):
        if (type(policy) is not InfrastructurePolicy or not callable(coordinator_reader)
                or inventory is None or repository is None or round_ledger is None
                or ue_controller is None or session_binding_reader is None):
            raise ValueError("Commissioned native city demand readers required")
        self.inventory, self.policy, self.repository = inventory, policy, repository
        self.coordinator_reader, self.round_ledger = coordinator_reader, round_ledger
        self.ue_controller, self.session_binding_reader = ue_controller, session_binding_reader

    def _owner(self, scope):
        if type(scope) is not AllocationScope or scope.demand_id is None:
            raise ValueError("Exact city demand scope required")
        owner = self.repository.get_allocation(scope.allocation_id, scope.principal_id)
        demand = self.repository.get_demand(scope.demand_id)
        if (owner is None or demand is None or owner["active_demand_id"] != scope.demand_id
                or demand["allocation_id"] != scope.allocation_id
                or owner["revision"] != scope.allocation_revision
                or demand["revision"] != scope.demand_revision):
            raise ValueError("Durable city owner or revision changed")
        return owner, demand

    async def prepare_demand(self, *, operation_id, scope, round_id, request_id,
                             expected_round_sequence, configuration, continuity_policy, deadline_at):
        """Legacy singleton path construction is retired, not a preparation receipt."""
        raise ValueError("startup_executor_not_configured")

    async def observe_demand(self, *, scope, round_id, request_id, expected_round_sequence,
                             expected_generation, deadline_at):
        return await asyncio.to_thread(self._observe_demand, scope=scope, round_id=round_id,
            request_id=request_id, expected_round_sequence=expected_round_sequence,
            expected_generation=expected_generation, deadline_at=deadline_at)

    def _observe_demand(self, *, scope, round_id, request_id, expected_round_sequence,
                        expected_generation, deadline_at):
        now = datetime.now(timezone.utc)
        if deadline_at is None or scope.valid_until is None or now >= deadline_at or now >= scope.valid_until:
            raise ValueError("City operating lease or observation deadline expired")
        owner, demand = self._owner(scope)
        snapshot = self.round_ledger.queries.live_snapshot(round_id)
        if (snapshot.get("roundId") != round_id or snapshot.get("requestId") != request_id
                or snapshot.get("allocationMode") != "continuous"
                or snapshot.get("allocationId") != scope.allocation_id
                or snapshot.get("demandId") != scope.demand_id
                or snapshot.get("sequence") != expected_round_sequence
                or snapshot.get("generation") != expected_generation
                or snapshot.get("schemaVersion") != V2):
            raise ValueError("Current round session fence changed")
        status = self.ue_controller.status()
        if (status.get("schemaVersion") != V2 or status.get("generation") != expected_generation
                or status.get("status") != "established"):
            raise ValueError("Fresh native UE session census unavailable")
        current_rows = session_rows(status)
        round_rows = session_rows(snapshot)
        current_identities = {row["sessionKey"]: tuple(row.get(field) for field in IDENTITY_FIELDS)
                              for row in current_rows}
        round_identities = {row["sessionKey"]: tuple(row.get(field) for field in IDENTITY_FIELDS)
                            for row in round_rows}
        if (not round_rows or len(current_identities) != len(current_rows)
                or len(round_identities) != len(round_rows)
                or current_identities != round_identities):
            raise ValueError("Native UE roster changed during round observation")
        native_batch = self.session_binding_reader.current_bindings(status)
        if not isinstance(native_batch, dict) or len(native_batch) != len(current_rows):
            raise ValueError("Complete independent SMF session binding census required")
        measurements = {row.get("sessionKey"): row for row in snapshot.get("measurements", [])}
        if set(measurements) != {row["sessionKey"] for row in current_rows}:
            raise ValueError("Full native receiver window census required")
        policy_targets = {row["resource_id"]: row for row in self.policy.targets}
        receivers = {row["slice_id"]: row for row in self.policy.targets if row["kind"] == "receiver"}
        bindings = []
        oldest = [now]
        for row in current_rows:
            key = row["sessionKey"]
            proof = row.get("proof") or {}
            spatial = proof.get("spatialRan") or {}
            native = native_batch.get((row["supi"], str(row["sessionId"])))
            if native is None:
                native = native_batch.get((row["supi"], row["sessionId"]))
            if native is None:
                raise ValueError("Independent native SMF/PFCP identity changed")
            native_at = datetime.fromtimestamp(native["observed_at"], timezone.utc)
            if (native.get("source") != "native-smf-session-inventory"
                    or not age_fresh((now - native_at).total_seconds(), NO_SKEW_WINDOW)):
                raise ValueError("Independent native SMF/PFCP observation expired")
            if (native.get("native_supi") != row["supi"]
                    or str(native.get("native_session_id")) != str(row["sessionId"])
                    or native.get("sm_context_ref") != row.get("smContextRef")
                    or native.get("upf_epoch") != row.get("upfEpoch")
                    or native.get("smf_boot_epoch") != proof.get("smfBootEpoch")
                    or native.get("native_upf_id") != row.get("nativeUpfId")
                    or native.get("binding", {}).get("upf_id") != row.get("upf")
                    or native.get("binding", {}).get("dnn") != row.get("dnn")
                    or native.get("binding", {}).get("s_nssai") != row.get("snssai")
                    or native.get("binding", {}).get("path_revision") != ":".join((
                        str(proof.get("smfBootEpoch")), str(row.get("nativeUpfId")),
                        str(row.get("upfEpoch")), str(row.get("pfcpSeid"))))):
                raise ValueError("Independent native SMF/PFCP identity changed")
            oldest.append(native_at)
            receiver_target = receivers.get(row["slice"])
            gnb_target = policy_targets.get(spatial.get("gnbId"))
            upf_target = policy_targets.get(row["upf"])
            if (receiver_target is None or gnb_target is None or upf_target is None
                    or gnb_target["kind"] != "gnb" or upf_target["kind"] != "upf"
                    or not {gnb_target["resource_id"], upf_target["resource_id"],
                            receiver_target["resource_id"]} <= set(scope.target_ids)
                    or spatial.get("gnbPodUid") != gnb_target["native_uid"]
                    or spatial.get("pdr_far_gnb_verified") is not True):
                raise ValueError("Native RAN/UPF/receiver path differs from commissioned scope")
            if not (proof.get("amf_registered") is True and proof.get("smf_active") is True
                    and proof.get("tun_present") is True and proof.get("pfcp_kernel_verified") is True
                    and proof.get("connectivity_verified") is True):
                raise ValueError("Native registration/PDU/routing proof is incomplete")
            measured = measurements[key]
            windows = measured.get("windows")
            if (not isinstance(windows, list) or len(windows) != 2
                    or {window.get("direction") for window in windows} != {"ul", "dl"}):
                raise ValueError("Both native receiver directions are required")
            for window in windows:
                source_at = datetime.fromtimestamp(window["finishedAt"], timezone.utc)
                window_binding = window.get("binding") or {}
                if (window.get("source") != "native-iperf3-receiver"
                        or window.get("receiverPodUid") != receiver_target["native_uid"]
                        or any(window_binding.get(field) != row.get(field)
                               for field in IDENTITY_FIELDS)
                        or str(window_binding.get("pfcpSeid")) != str(row.get("pfcpSeid"))
                        or window.get("receivedBytes", 0) <= 0
                        or not age_fresh((now - source_at).total_seconds(), NO_SKEW_WINDOW)):
                    raise ValueError("Exact fresh native receiver effect unavailable")
                oldest.append(source_at)
            observed_at = min(instant(proof["observedAt"]), native_at,
                              *[datetime.fromtimestamp(w["finishedAt"], timezone.utc) for w in windows])
            if not age_fresh((now - observed_at).total_seconds(), NO_SKEW_WINDOW):
                raise ValueError("Native session proof expired")
            oldest.append(observed_at)
            logical_id = row["logicalSessionId"]
            binding_id = "binding-" + sha256(
                f"{scope.allocation_id}:{scope.demand_id}:{logical_id}".encode()).hexdigest()[:40]
            bindings.append(NativeSessionObservation(
                binding_id=binding_id, device_id=row["deviceId"], logical_session_id=logical_id,
                native_session_key=key, group_id=row["demandGroupId"], supi=row["supi"],
                pdu_session_id=row["sessionId"], pod_uid=row["podUid"],
                container_epoch=row["processEpoch"], smf_context_id=row["smContextRef"],
                smf_boot_id=proof["smfBootEpoch"], pfcp_seid=str(row["pfcpSeid"]),
                upf_epoch=row["upfEpoch"], dnn=row["dnn"], snssai=row["snssai"],
                gnb_id=spatial["gnbId"], upf_id=row["upf"],
                endpoint_id=receiver_target["resource_id"],
                verdicts={name: "passed" for name in ("registration", "pdu", "routing", "receiver")},
                observed_at=observed_at,
                evidence_ref=digest({"proof": proof, "native": native, "windows": windows})))
        closing = self.round_ledger.queries.live_snapshot(round_id)
        if (closing.get("sequence"), closing.get("generation")) != (expected_round_sequence, expected_generation):
            raise ValueError("Round replaced during native session observation")
        return NativeDemandObservation(
            principal_id=scope.principal_id, allocation_id=scope.allocation_id,
            demand_id=scope.demand_id, round_id=round_id, request_id=request_id,
            allocation_revision=scope.allocation_revision, demand_revision=scope.demand_revision,
            expected_round_sequence=expected_round_sequence, expected_generation=expected_generation,
            complete=True, bindings=tuple(bindings), observed_at=min(oldest),
            evidence_ref=digest({"round": round_id, "sequence": expected_round_sequence,
                                 "generation": expected_generation,
                                 "bindings": [binding.evidence_ref for binding in bindings]}))

    async def session_context(self, allocation_id, identifiers, *, deadline_at):
        requested = tuple(identifiers)
        if len(set(requested)) != len(requested):
            raise ValueError("Duplicate city session census request")
        if not requested:
            now = datetime.now(timezone.utc)
            return {"censusScope": "city", "allocationId": allocation_id,
                    "complete": True, "items": {}, "observedAt": now.isoformat(),
                    "evidenceRef": digest({"allocation": allocation_id, "empty": True})}
        control = await asyncio.to_thread(self.round_ledger.authority.read)
        scope = AllocationScope.from_record(control["cityScope"])
        if scope.allocation_id != allocation_id:
            raise ValueError("Session census allocation owner changed")
        owner, demand = await asyncio.to_thread(self._owner, scope)
        snapshot = await asyncio.to_thread(self.round_ledger.queries.live_snapshot, control["roundId"])
        observation = await self.observe_demand(
            scope=scope, round_id=control["roundId"], request_id=control["requestId"],
            expected_round_sequence=snapshot["sequence"], expected_generation=snapshot["generation"],
            deadline_at=deadline_at)
        actual = {binding.binding_id: binding for binding in observation.bindings}
        rows = {row["id"]: row for row in
                (await asyncio.to_thread(self.repository.read_context, allocation_id))["session_bindings"]}
        items = {}
        for binding_id in requested:
            binding, stored = actual.get(binding_id), rows.get(binding_id)
            if (binding is None or stored is None or stored.get("status") != "serving"
                    or stored.get("native_session_key") != binding.native_session_key):
                continue
            items[binding_id] = {
                "actualPath": {"gnbId": binding.gnb_id, "upfId": binding.upf_id,
                               "endpointId": binding.endpoint_id},
                "verdicts": dict(binding.verdicts), "observedAt": binding.observed_at.isoformat(),
                "evidenceRef": binding.evidence_ref,
            }
        return {"censusScope": "city", "allocationId": allocation_id,
                "complete": len(items) == len(requested), "items": items,
                "observedAt": observation.observed_at.isoformat(),
                "evidenceRef": observation.evidence_ref}
