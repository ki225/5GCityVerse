"""Admit city demand claims against the available capacity ledger."""
from datetime import datetime, timedelta, timezone
from dataclasses import fields
from hashlib import sha256
import json

from backend.onprem.core.errors import ApplicationError
from backend.onprem.core.config_files import memory_bytes
from backend.onprem.intents.application.execution import invoke
from backend.onprem.domain.intents.allocations import (
    AllocationScope, CityDemandClaim, require_id, require_revision,
)
from backend.onprem.domain.intents.allocation_ports import ActiveInfrastructureReceipt
from backend.onprem.domain.intents.infrastructure import (
    InfrastructureIntentDefinition,
    commissioned_host_budget_digest,
    ref,
)
from backend.onprem.core.time_codec import instant
from backend.onprem.core.time_codec import current_observation
from backend.onprem.domain.intents.allocations import AllocationConflict


def _digest(value) -> str:
    return "sha256:" + sha256(json.dumps(value, sort_keys=True, allow_nan=False).encode()).hexdigest()


class CityDemandAuthority:
    def __init__(self, repository, intent_service, *, catalog_reader=None,
                 allocation_provisioner=None, release_workflow=None,
                 commissioning=None,
                 clock=lambda: datetime.now(timezone.utc)):
        self.repository = repository
        self.intent_service = intent_service
        self.catalog_reader = catalog_reader
        self.allocation_provisioner = allocation_provisioner
        self.release_workflow = release_workflow
        self.commissioning = commissioning
        self.clock = clock

    def commissioned(self) -> bool:
        """Read-only prequeue gate; this never dispatches or reserves native work."""
        if (not callable(getattr(self.allocation_provisioner, "ensure_active", None))
                or not callable(getattr(self.intent_service, "get", None))):
            return False
        if self.commissioning is not None and not self.commissioning():
            return False
        try:
            self._server_refs()
        except ApplicationError:
            return False
        return True

    def _server_refs(self):
        if not callable(self.catalog_reader):
            raise ApplicationError(503, "infrastructure.not_configured", "City catalog is unavailable")
        try:
            city = self.catalog_reader()
            sites = city["sites"]
            revision = city.get("topologyRevision")
            formal = (isinstance(city.get('configDigest'), str) and len(city['configDigest']) == 64
                      and all(ch in '0123456789abcdef' for ch in city['configDigest'])
                      and city.get('configRevision') == 'sha256:' + city['configDigest'])
            if not isinstance(sites, dict) or not sites or (not formal and
                    (type(revision) is not int or revision < 1)):
                raise ValueError("invalid city catalog")
            budgets = {site_id: row["admissionBudget"] for site_id, row in sites.items()}
            for row in budgets.values():
                if (type(row.get("cpuMillicores")) is not int or row["cpuMillicores"] < 0
                        or memory_bytes(row) < 0):
                    raise ValueError("invalid site budget")
            catalog_digest, budget_digest = _digest(city), _digest(budgets)
            if formal:
                policy = getattr(self.allocation_provisioner, 'policy', None)
                if policy is None or policy.catalog_ref['id'] != 'city-catalog':
                    raise ValueError('formal catalog policy required')
                if policy.budget_ref['id'] == 'host-budgets':
                    catalog_digest = city['configRevision']
                    budget_digest = commissioned_host_budget_digest(city)
                elif policy.budget_ref['id'] != 'city-site-budgets':
                    raise ValueError('unknown formal budget pin')
                if (policy.catalog_ref['digest'] != catalog_digest
                        or policy.budget_ref['digest'] != budget_digest):
                    raise ValueError('formal catalog content differs from commissioned policy')
                return dict(ref(policy.catalog_ref)), dict(ref(policy.budget_ref))
            return ({"id": "city-catalog", "revision": revision, "digest": catalog_digest},
                    {"id": "city-site-budgets", "revision": revision, "digest": budget_digest})
        except Exception as exc:
            raise ApplicationError(503, "infrastructure.not_configured",
                                   "City catalog or budget is unavailable") from exc

    def admission_configuration(self):
        policy = getattr(self.allocation_provisioner, 'policy', None)
        if policy is None or not self.commissioned():
            raise ApplicationError(503, 'infrastructure.not_configured',
                                   'Commissioned city policy is unavailable')
        return ({'catalog_ref': dict(policy.catalog_ref), 'budget_ref': dict(policy.budget_ref),
                 'commissioning_ref': dict(policy.source_ref)},
                None)

    async def _active_intent(self, principal_id, intent_id, allocation_id,
                             catalog_ref, budget_ref, receipt, deadline_at):
        try:
            intent = await invoke(self.intent_service.get, intent_id, principal_id)
        except Exception as exc:
            raise ApplicationError(503, "infrastructure.not_configured",
                                   "Infrastructure Intent is unavailable") from exc
        if intent.get("intent_id") != intent_id or intent.get("status") != "active":
            raise ApplicationError(503, "infrastructure.not_configured",
                                   "Infrastructure Intent is not active")
        try:
            if any(key in intent for key in ('valid_from', 'valid_until', 'validFrom', 'validUntil')):
                raise ValueError('v2 infrastructure forbids source authority TTL')
            definition = InfrastructureIntentDefinition.from_dict({
                field.name: intent[field.name] for field in fields(InfrastructureIntentDefinition)})
            activation = intent['infrastructure_activation']
            now = self.clock()
            if (definition.principal_id != principal_id or definition.allocation_id != allocation_id
                    or definition.catalog_ref != catalog_ref or definition.budget_ref != budget_ref
                    or activation['intent_revision'] != definition.revision
                    or activation['evidence_ref'] != receipt.evidence_ref
                    or activation['manifest_digest'] != definition.commissioning_ref['digest']):
                raise ValueError('infrastructure authority linkage changed')
            current_observation(instant(activation['observed_at']), now, deadline_at)
            evidence = await invoke(self.intent_service.repository.infrastructure_evidence,
                                    receipt.evidence_ref, principal_id)
            if (evidence['operation_id'] != activation['operation_id']
                    or evidence['principal_id'] != principal_id
                    or evidence['allocation_id'] != allocation_id
                    or evidence['catalog_ref'] != catalog_ref or evidence['budget_ref'] != budget_ref):
                raise ValueError('infrastructure evidence linkage changed')
        except (KeyError, TypeError, ValueError, AttributeError) as error:
            raise ApplicationError(503, 'infrastructure.not_configured',
                                   'Typed infrastructure authority is unavailable') from error

    async def admit_city_demand(self, *, principal_id: str, round_id: str,
                                idempotency_key: str, demand_ref: dict,
                                continuity_policy: dict, deadline_at: datetime | None,
                                admission_refs: dict | None = None) -> CityDemandClaim:
        """The scenario service supplies its persisted round identity and request ref."""
        for value in (principal_id, round_id, idempotency_key):
            require_id(value)
        claim_deadline = deadline_at
        if deadline_at is None:
            context = getattr(getattr(self.allocation_provisioner, "inventory", None), "bootstrap_context", None)
            commission = getattr(context, "bootstrap_commission", None)
            # Bound this baseline read independently from durable scenario ownership.
            timeout_ms = getattr(commission, "observation_operation_timeout_ms", 60000)
            deadline_at = self.clock() + timedelta(milliseconds=timeout_ms)
        if (not isinstance(deadline_at, datetime) or deadline_at.tzinfo is None
                or deadline_at.utcoffset() != timezone.utc.utcoffset(None)):
            raise ValueError("UTC deadline required")
        catalog_ref, budget_ref = self._server_refs()
        if admission_refs is not None:
            if (not isinstance(admission_refs, dict)
                    or set(admission_refs) != {'catalog_ref', 'budget_ref', 'commissioning_ref'}
                    or admission_refs['catalog_ref'] != catalog_ref
                    or admission_refs['budget_ref'] != budget_ref):
                raise AllocationConflict('admitted city policy changed')
            policy = getattr(self.allocation_provisioner, 'policy', None)
            if policy is None or admission_refs['commissioning_ref'] != policy.source_ref:
                raise AllocationConflict('admitted commissioning policy changed')
        # A new operator grant owns new authority, even for the same principal
        # and unchanged native baseline. Never rebind a historical allocation.
        prior = await invoke(self.repository.get_admit_request, principal_id, idempotency_key)
        policy = getattr(self.allocation_provisioner, 'policy', None)
        if policy is None:
            raise ApplicationError(503, 'infrastructure.not_configured',
                                   'Typed infrastructure authority is unavailable')
        commissioning_ref = dict(ref(policy.source_ref))
        grant_key = json.dumps(commissioning_ref, sort_keys=True, separators=(',', ':'), allow_nan=False)
        allocation_id = 'city-' + sha256((principal_id + ':' + grant_key).encode()).hexdigest()[:40]
        request_body = {"principal_id": principal_id, "round_id": round_id,
                                  "demand_ref": demand_ref, "continuity_policy": continuity_policy,
                                  "catalog_ref": catalog_ref, "budget_ref": budget_ref}
        request_digest = _digest({**request_body, 'commissioning_ref': commissioning_ref})
        if prior is not None:
            owner = await invoke(self.repository.get_allocation, prior['allocation_id'], principal_id)
            if owner is None:
                raise AllocationConflict("city allocation receipt is missing")
            intent_id = owner["infrastructure_intent_id"]
            historical = await invoke(self.intent_service.get, intent_id, principal_id)
            if (historical.get('purpose') != 'city_infrastructure'
                    or historical.get('principal_id') != principal_id
                    or historical.get('allocation_id') != prior['allocation_id']
                    or historical.get('commissioning_ref') != commissioning_ref):
                raise AllocationConflict('city admission idempotency key belongs to another grant')
            # Existing durable mappings remain authoritative, including the
            # pre-grant-namespace request format. No stored digest is rewritten.
            if prior['request_digest'] not in {request_digest, _digest(request_body)}:
                raise AllocationConflict('city admission idempotency key reused')
            allocation_id = prior['allocation_id']
            request_digest = prior['request_digest']
        demand_id = "demand-" + sha256((allocation_id + ":" + round_id).encode()).hexdigest()[:40]
        # A new scenario request may start a new read-only activation attempt.
        # Replays keep the original round and therefore its original deadline.
        operation_id = "city-infra-" + sha256((allocation_id + ":" + round_id).encode()).hexdigest()[:40]
        if prior is not None and prior['result_id'] != demand_id:
            raise AllocationConflict('city admission idempotency key reused')
        provision = getattr(self.allocation_provisioner, "ensure_active", None)
        if not callable(provision):
            raise ApplicationError(503, "infrastructure.not_configured",
                                   "Commissioned city infrastructure provisioner is unavailable")
        receipt = await invoke(provision, operation_id=operation_id, principal_id=principal_id,
                               allocation_id=allocation_id, catalog_ref=catalog_ref,
                               budget_ref=budget_ref, deadline_at=deadline_at)
        now = self.clock()
        if (not isinstance(receipt, ActiveInfrastructureReceipt)
                    or (receipt.operation_id, receipt.principal_id, receipt.allocation_id,
                        receipt.catalog_digest, receipt.budget_digest)
                    != (operation_id, principal_id, allocation_id,
                        catalog_ref["digest"], budget_ref["digest"])
                    or not receipt.observed_at <= now <= deadline_at):
            raise ApplicationError(503, "infrastructure.not_configured",
                                   "Active city infrastructure receipt is unavailable")
        if prior is not None and intent_id != receipt.infrastructure_intent_id:
            raise AllocationConflict('replayed infrastructure Intent changed')
        intent_id = receipt.infrastructure_intent_id
        await self._active_intent(principal_id, intent_id, allocation_id,
                                  catalog_ref, budget_ref, receipt, deadline_at)
        saved = await invoke(self.repository.admit_city_demand,
                             principal_id=principal_id, allocation_id=allocation_id,
                             infrastructure_intent_id=intent_id, demand_id=demand_id,
                             round_id=round_id, catalog_ref=catalog_ref, budget_ref=budget_ref,
                             demand_ref=demand_ref, continuity_policy=continuity_policy,
                             idempotency_key=idempotency_key, request_digest=request_digest)
        owner, demand = saved["allocation"], saved["demand"]
        members = saved["scope_members"]
        scope = AllocationScope(
            principal_id=principal_id, allocation_id=allocation_id,
            infrastructure_intent_id=intent_id, allocation_revision=owner["revision"],
            demand_revision=demand["revision"], demand_id=demand_id,
            lease_versions=members["lease_versions"],
            reservation_ids=tuple(members["reservation_ids"]),
            evidence_refs=tuple(members["evidence_refs"]),
            allowed_actions=tuple(members["allowed_actions"]),
            target_ids=tuple(members["target_ids"]), valid_until=claim_deadline)
        return CityDemandClaim(principal_id, allocation_id, intent_id, demand_id, round_id,
                               owner["revision"], demand["revision"], demand["status"], scope)

    async def release_city_demand(self, *, principal_id: str, allocation_id: str,
                                  demand_id: str, round_id: str, operation_id: str,
                                  native_command_id: str, round_command_id: str,
                                  expected_allocation_revision: int,
                                  expected_demand_revision: int,
                                  expected_round_sequence: int, deadline_at: datetime):
        for value in (principal_id, allocation_id, demand_id, round_id):
            require_id(value)
        for value in (expected_allocation_revision, expected_demand_revision):
            require_revision(value)
        if type(expected_round_sequence) is not int or expected_round_sequence < 0:
            raise ValueError("invalid round sequence")
        owner = await invoke(self.repository.get_allocation, allocation_id, principal_id)
        demand = await invoke(self.repository.get_demand, demand_id)
        if (owner is None or demand is None or demand["allocation_id"] != allocation_id
                or demand["round_id"] != round_id):
            raise AllocationConflict("city release owner or round changed")
        if self.release_workflow is None:
            raise ApplicationError(503, "infrastructure.not_configured",
                                   "Trusted native demand release is unavailable")
        return await self.release_workflow.release(
            allocation_id=allocation_id, demand_id=demand_id, round_id=round_id,
            operation_id=operation_id, native_command_id=native_command_id,
            round_command_id=round_command_id,
            expected_allocation_revision=expected_allocation_revision,
            expected_demand_revision=expected_demand_revision,
            expected_round_sequence=expected_round_sequence, deadline_at=deadline_at)

from backend.onprem.domain.intents.allocation_ports import BackingCapacityReceipt


class CityCapacityLedger:
    def __init__(self, repository, inventory_reader=None):
        self.repository = repository
        self.inventory_reader = inventory_reader

    async def _backing(self, backing_id: str, deadline_at: datetime) -> BackingCapacityReceipt:
        reader = getattr(self.inventory_reader, "backing_capacity", None)
        if not callable(reader):
            raise AllocationConflict("native backing capacity not_configured")
        receipt = await invoke(reader, backing_id, deadline_at=deadline_at)
        if not isinstance(receipt, BackingCapacityReceipt) or receipt.backing_id != backing_id:
            raise AllocationConflict("native backing capacity readback unavailable")
        return receipt

    async def reserve_site_grant(self, *, backing_id: str, deadline_at: datetime, **request) -> dict:
        backing = await self._backing(backing_id, deadline_at)
        return await invoke(self.repository.reserve_site_grant, backing_id=backing_id,
                            backing_capacity=backing, **request)

    async def transfer_unused_site_grant(self, *, backing_id: str, deadline_at: datetime,
                                         **request) -> dict:
        backing = await self._backing(backing_id, deadline_at)
        return await invoke(self.repository.transfer_unused_site_grant, backing_id=backing_id,
                            backing_capacity=backing, **request)
