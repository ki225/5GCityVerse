"""Demand release handoff. Native reads finish before the SQLite commit."""

from backend.onprem.core.time_codec import iso_datetime
import asyncio
from datetime import datetime, timezone

from backend.onprem.domain.intents.allocations import DemandReleaseProof, require_id, require_revision
from backend.onprem.domain.intents.allocation_ports import NativeDemandReleasePort, NativeDemandReleaseReceipt
from backend.onprem.domain.intents.allocations import AllocationConflict
from backend.onprem.storage.city.allocation_repository import CityAllocationRepository
from backend.onprem.intents.application.execution import invoke
from backend.onprem.core.time_codec import fresh


class NativeReleaseUnknown(RuntimeError):
    """Native child journal cannot yet determine whether its write took effect."""


class DemandReleaseWorkflow:
    def __init__(self, repository: CityAllocationRepository, native: NativeDemandReleasePort,
                 *, clock=lambda: datetime.now(timezone.utc)):
        self.repository = repository
        self.native = native
        self.clock = clock

    async def release(self, *, allocation_id: str, demand_id: str, round_id: str,
                      operation_id: str, native_command_id: str, round_command_id: str,
                      expected_allocation_revision: int, expected_demand_revision: int,
                      expected_round_sequence: int, deadline_at: datetime) -> DemandReleaseProof | None:
        """Return proof only after the round completion outbox is confirmed."""
        for value in (allocation_id, demand_id, round_id, operation_id, native_command_id, round_command_id):
            require_id(value)
        require_revision(expected_allocation_revision)
        require_revision(expected_demand_revision)
        if not isinstance(deadline_at, datetime) or deadline_at.tzinfo is None \
                or deadline_at.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError("UTC deadline required")
        demand = await invoke(self.repository.get_demand, demand_id)
        if demand is None or demand["allocation_id"] != allocation_id or demand["round_id"] != round_id:
            raise AllocationConflict("demand identity changed")
        if demand["status"] == "released":
            saved = demand["payload"].get("release_proof")
            if not isinstance(saved, dict):
                raise AllocationConflict("released demand lacks durable proof")
            proof = DemandReleaseProof(
                demand_id, round_id, allocation_id, saved["evidence_ref"],
                iso_datetime(saved["observed_at"], normalize_z=False), saved["traffic_stop_ref"],
                saved["policy_release_ref"], saved["admission_release_ref"],
                saved["lease_release_ref"],
            )
            try:
                await invoke(self.repository.verify_demand_release, proof)
            except AllocationConflict as exc:
                if "pending child command" in str(exc):
                    return None
                raise
            return proof
        args = dict(command_id=native_command_id, operation_id=operation_id,
                    allocation_id=allocation_id, demand_id=demand_id,
                    round_id=round_id, deadline_at=deadline_at)
        # Read-only operator reconciliation is persisted independently of the
        # caller. It never enters a native release transport, even before the
        # original deadline; all three effect proofs remain mandatory.
        authority_reader = getattr(self.repository, 'release_authority', None)
        read_only = False
        if callable(authority_reader):
            authority = await invoke(authority_reader, native_command_id, missing_ok=True)
            if authority is not None and any(authority.get(key) != value for key, value in (
                    ('operation_id', operation_id), ('native_command_id', native_command_id),
                    ('allocation_id', allocation_id), ('demand_id', demand_id), ('round_id', round_id))):
                raise AllocationConflict('Release reconciliation authority changed')
            read_only = authority is not None and authority.get('release_mode') == 'read_only_reconciliation'
            if read_only and authority.get('scope', {}).get('allowed_actions') != []:
                raise AllocationConflict('Read-only release cannot authorize native actions')
        write_expired = self.clock() >= deadline_at
        if demand["status"] == "recovery_required":
            if demand["revision"] != expected_demand_revision + 1 or demand["resume_status"] != "draining_demand":
                raise AllocationConflict("recovery authority revision changed")
            async with asyncio.timeout(15):
                receipt = await invoke(self.native.readback, **args)
            if receipt is None:
                return None
            if not isinstance(receipt, NativeDemandReleaseReceipt):
                raise AllocationConflict('typed native recovery receipt required')
            if (receipt.command_id, receipt.operation_id, receipt.allocation_id,
                    receipt.demand_id, receipt.round_id) != (
                    native_command_id, operation_id, allocation_id, demand_id, round_id):
                raise AllocationConflict('native recovery receipt scope mismatch')
            try:
                fresh(receipt.observed_at, self.clock())
            except ValueError as error:
                raise AllocationConflict('native recovery readback unavailable or stale') from error
            continuation = await invoke(self.repository.reconcile_demand_release,
                operation_id=operation_id, receipt=receipt, expected_demand_revision=demand['revision'])
            expected_allocation_revision = continuation['expected_allocation_revision']
            expected_demand_revision = continuation['expected_demand_revision']
        else:
            if demand["revision"] != expected_demand_revision or demand["status"] != "draining_demand":
                raise AllocationConflict("demand is not in scoped release state")
            if write_expired or read_only:
                # Original authority cannot authorize a new transport entry.
                # A fresh read may still prove that its original child finished.
                async with asyncio.timeout(15):
                    receipt = await invoke(self.native.readback, **args)
            else:
                try:
                    receipt = await invoke(self.native.release, **args)
                except NativeReleaseUnknown:
                    receipt = None
        if receipt is None:
            await invoke(self.repository.update_demand_with_cas, demand_id, expected_demand_revision,
                         status="recovery_required", resume_status="draining_demand")
            return None
        if not isinstance(receipt, NativeDemandReleaseReceipt) or (
            receipt.command_id, receipt.operation_id, receipt.allocation_id,
            receipt.demand_id, receipt.round_id
        ) != (native_command_id, operation_id, allocation_id, demand_id, round_id):
            raise AllocationConflict("native release receipt scope mismatch")
        try:
            fresh(receipt.observed_at, self.clock())
        except ValueError as error:
            raise AllocationConflict('native release receipt unavailable or stale') from error
        await invoke(self.repository.commit_demand_release,
            receipt, expected_allocation_revision=expected_allocation_revision,
            expected_demand_revision=expected_demand_revision,
            round_command_id=round_command_id, expected_round_sequence=expected_round_sequence,
        )
        return None
