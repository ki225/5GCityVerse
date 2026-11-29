"""Private, evidence-gated baseline adoption; never uses generic service submit."""
import asyncio
import logging
import time
from hashlib import sha256

from backend.onprem.intents.application.execution import invoke
from backend.onprem.domain.intents.contracts import IntentConflict
from backend.onprem.core.errors import IntentNotFound
from backend.onprem.domain.intents.infrastructure import InfrastructurePolicy
from backend.onprem.domain.intents.infrastructure import digest
from backend.onprem.core.time_codec import instant
from backend.onprem.domain.intents.allocation_ports import ActiveInfrastructureReceipt


_BASELINE_REJECTION_CODES = {
    'Complete closed bootstrap baseline unavailable': 'baseline_cut_incomplete',
    'Closed commissioned owner claim or UID differs': 'baseline_owner_claim_uid_mismatch',
    'Current city baseline protocol source differs': 'baseline_snapshot_incomplete',
    'Required current baseline protocol proof unavailable': 'baseline_protocol_unavailable',
    'Formal baseline execution scope required': 'baseline_execution_scope_unavailable',
    'Execution capture deadline expired': 'execution_capture_deadline_expired',
    'Original baseline observation deadline expired': 'baseline_operation_deadline_expired',
}


class CityInfrastructureService:
    def __init__(self, repository, intent_service, policy, inventory, *, clock=time.time):
        if type(policy) is not InfrastructurePolicy:
            raise ValueError('Typed commissioning policy required')
        self.allocations, self.intent_service = repository, intent_service
        self.repository = intent_service.repository
        self.policy, self.inventory, self.clock = policy, inventory, clock
        self._locks = {}
        intent_service.infrastructure_service = self

    async def ensure_active(self, *, operation_id, principal_id, allocation_id,
                            catalog_ref, budget_ref, deadline_at):
        return await self._ensure_active(operation_id=operation_id, principal_id=principal_id,
            allocation_id=allocation_id, catalog_ref=catalog_ref, budget_ref=budget_ref,
            deadline_at=deadline_at)

    async def _ensure_active(self, *, operation_id, principal_id, allocation_id,
                             catalog_ref, budget_ref, deadline_at, activation_id=None):
        if dict(catalog_ref) != dict(self.policy.catalog_ref) or dict(budget_ref) != dict(self.policy.budget_ref):
            raise IntentConflict('Infrastructure pinned references changed')
        definition = self.policy.definition(principal_id, allocation_id)
        fingerprint = digest(definition)
        activation_id = activation_id or 'infra-activate-' + sha256(
            (definition.intent_id + fingerprint + ':' + operation_id).encode()).hexdigest()[:40]
        lock = self._locks.setdefault(definition.intent_id, asyncio.Lock())
        async with lock:
            now = self.clock()
            if now >= deadline_at.timestamp():
                raise IntentConflict('Infrastructure policy or admission expired')
            try:
                current = await invoke(self.repository.get, definition.intent_id, principal_id)
            except IntentNotFound:
                current = None
            if current and any(current.get(k) != v for k, v in definition.to_dict().items()):
                raise IntentConflict('Infrastructure definition changed')
            active = current is not None and current['status'] == 'active'
            if active:
                # Fresh readback of an active Intent preserves the activation
                # operation that owns its immutable evidence.
                activation_id = current['infrastructure_activation']['operation_id']
            else:
                operation = await invoke(self.repository.begin_infrastructure_activation, definition,
                    principal_id, activation_id, fingerprint, activation_id, deadline_at)
                # Recovery retains the first durable deadline, even after process restart.
                deadline_at = instant(operation['deadline_at'])
                if (operation['status'] not in {'queued', 'running'}
                        or self.clock() >= deadline_at.timestamp()):
                    raise IntentConflict('Original infrastructure activation attempt expired or terminal')
            stage = 'baseline_read'
            try:
                proof = await invoke(self.inventory.read_baseline, operation_id=activation_id,
                    principal_id=principal_id, allocation_id=allocation_id,
                    catalog_ref=dict(self.policy.catalog_ref), budget_ref=dict(self.policy.budget_ref),
                    deadline_at=deadline_at)
                stage = 'activation_commit'
                await invoke(self.repository.activate_infrastructure, activation_id, principal_id,
                    definition.revision, proof, observation_deadline=deadline_at if active else None)
            except Exception as error:
                # Exception bodies may contain provider responses or secrets.
                # Preserve the local phase and class, never remote text.
                fixed = error.args[0] if error.args and type(error.args[0]) is str else None
                logging.getLogger(__name__).warning(
                    'City infrastructure adoption rejected stage=%s failure_type=%s reasonCode=%s',
                    stage, type(error).__name__, _BASELINE_REJECTION_CODES.get(fixed, 'unclassified'))
                raise
            return ActiveInfrastructureReceipt(operation_id, principal_id, allocation_id,
                definition.intent_id, catalog_ref['digest'], budget_ref['digest'],
                proof.observed_at, proof.evidence_ref)

    async def recover(self, operation, owner):
        current = await invoke(self.repository.get, operation['intent_id'], owner)
        await self._ensure_active(operation_id=operation['operation_id'], principal_id=owner,
            allocation_id=current['allocation_id'], catalog_ref=current['catalog_ref'],
            budget_ref=current['budget_ref'], deadline_at=instant(operation['deadline_at']),
            activation_id=operation['operation_id'])

