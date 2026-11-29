"""Bind attached intent operations to scenario-owned traffic."""
from __future__ import annotations
import time

from backend.onprem.core.errors import ContractError


class IntentScenarioTrafficAdapter:
    def __init__(self, ledger, repository, scenarios, *, clock=time.time):
        self.ledger, self.repository, self.scenarios = ledger, repository, scenarios
        self.clock = clock

    async def start(self, body, *, intent, operation_id, owner, reservation=None):
        from backend.onprem.domain.scenarios.demand import validate_scenario_request
        from backend.onprem.domain.scenarios.traffic_contract import admit_traffic
        from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease
        from backend.onprem.intents.application.traffic_diagnostics import run_stage
        await run_stage('request_validation',validate_scenario_request,body)
        generator_policy = await run_stage('generator_admission',admit_traffic,body)
        from backend.onprem.domain.scenarios.traffic_contract import traffic_contract
        from backend.onprem.domain.scenarios.service_requirements import ServiceRequirementCompiler
        resolved = (ServiceRequirementCompiler.compile(body['serviceRequirements'], body, traffic_mode=body.get('trafficMode'))
                    if 'serviceRequirements' in body else None)
        semantics = traffic_contract(resolved, now=self.clock(), limits=generator_policy) if resolved else None
        current = await run_stage('current_lease_read',self.ledger.leases.intent_traffic_lease)
        lease = await run_stage('lease_binding',ServiceIntentTrafficLease.issue,intent,owner,operation_id,body['requestId'])
        if current:
            existing = ServiceIntentTrafficLease.from_dict(current['lease'])
            if (existing.intent_id, existing.owner_id, existing.operation_id, existing.request_id) == (
                    intent.intent_id, owner, operation_id, body['requestId']):
                lease = existing
        result = await run_stage('scenario_admission',self.scenarios.start_intent_traffic,body,lease,
            **({'held_reservation': reservation} if reservation is not None else {}))
        return {'requestId': body['requestId'], 'accepted': True, 'source': 'scenario-service',
                'trafficSemantics': semantics,
                'service_intent_traffic_lease': lease.to_dict(), 'traffic': result}

    async def readback(self, intent, owner, operation_id, request_id):
        from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease
        from backend.onprem.intents.application.execution import invoke
        current = await invoke(self.ledger.leases.intent_traffic_lease)
        if not current:
            return None
        lease = ServiceIntentTrafficLease.from_dict(current['lease'])
        if (lease.intent_id, lease.owner_id, lease.operation_id, lease.request_id) != (
                intent.intent_id, owner, operation_id, request_id):
            raise ContractError('native_traffic_start_readback_owner_changed')
        return {'requestId': request_id, 'accepted': True, 'source': 'scenario-service-readback',
                'service_intent_traffic_lease': lease.to_dict()}

    async def release(self, intent, owner, release_operation_id):
        from backend.onprem.domain.scenarios.readiness import (
            ServiceIntentTrafficLease,
            IntentTrafficRestoration,
        )
        from backend.onprem.intents.application.execution import invoke
        current = await invoke(self.repository.current_intent_traffic, intent.intent_id, owner)
        if not current or current.get('native_restoration_complete') is not True:
            raise ContractError('native_restoration_required_before_traffic_release')
        lease = ServiceIntentTrafficLease.from_dict(current['receipt']['service_intent_traffic_lease'])
        if (lease.intent_id != intent.intent_id or lease.owner_id != owner
                or lease.operation_id != current['start_operation_id']):
            raise ContractError('native_traffic_release_owner_changed')
        # Renewal spans two durable journals. Cleanup uses the actual round lease
        # after checking immutable ownership, including a crash between the CASes.
        round_entry = await invoke(self.ledger.leases.intent_traffic_lease)
        if not round_entry:
            raise ContractError('native_traffic_release_round_missing')
        round_lease = ServiceIntentTrafficLease.from_dict(round_entry['lease'])
        if any(getattr(round_lease, key) != getattr(lease, key) for key in
               ('lease_id', 'intent_id', 'owner_id', 'operation_id', 'request_id', 'valid_from')):
            raise ContractError('native_traffic_release_round_owner_changed')
        lease = round_lease
        proof = IntentTrafficRestoration.for_lease(lease, release_operation_id)
        result = await self.scenarios.finish_intent_traffic(lease, proof)
        return {'released': isinstance(result, dict) and result.get('released') is True,
                'lease_id': lease.lease_id, 'requestId': lease.request_id,
                'source': 'intent-owned-traffic-release', 'traffic': result}

    async def drain(self, intent, owner, release_operation_id):
        from backend.onprem.domain.scenarios.readiness import (
            ServiceIntentTrafficLease,
            IntentTrafficDrainPermit,
        )
        from backend.onprem.intents.application.execution import invoke
        operation = await invoke(self.repository.operation, release_operation_id, owner)
        if (operation['intent_id'] != intent.intent_id
                or (operation['kind'] != 'release' and operation.get('failure_cleanup') is not True)
                or operation.get('policy_restoration_complete') is not True
                or operation.get('admissions_closed') is not True):
            raise ContractError('native_policy_restoration_required_before_traffic_drain')
        current = await invoke(self.repository.current_intent_traffic, intent.intent_id, owner)
        if not current:
            raise ContractError('native_traffic_drain_ownership_missing')
        lease = ServiceIntentTrafficLease.from_dict(current['receipt']['service_intent_traffic_lease'])
        round_entry = await invoke(self.ledger.leases.intent_traffic_lease)
        if not round_entry:
            raise ContractError('native_traffic_drain_round_missing')
        round_lease = ServiceIntentTrafficLease.from_dict(round_entry['lease'])
        if (lease.operation_id != current['start_operation_id'] or lease.owner_id != owner
                or lease.intent_id != intent.intent_id or any(getattr(round_lease, key) != getattr(lease, key)
                    for key in ('lease_id','intent_id','owner_id','operation_id','request_id','valid_from'))):
            raise ContractError('native_traffic_drain_owner_changed')
        permit = IntentTrafficDrainPermit.for_lease(round_lease, release_operation_id)
        result = await self.scenarios.drain_intent_traffic(round_lease, permit)
        return {'drained': isinstance(result, dict) and result.get('drained') is True,
                'native_ues_gone': isinstance(result, dict) and result.get('native_ues_gone') is True,
                'lease_id': round_lease.lease_id, 'source': 'intent-owned-traffic-drain', 'traffic': result}


class IntentLeaseCallbacks:
    """Expiry enqueues release; it never waits for the coordinator cleanup task."""
    def __init__(self, service, *, clock=time.time):
        self.service, self.clock = service, clock

    async def request_release(self, lease):
        return await self.service.reconcile(lease.intent_id, lease.owner_id,
            "traffic-expiry:" + lease.lease_id + ":" + str(lease.intent_revision),
            release=True, expected_revision=lease.intent_revision)

    async def renew(self, lease):
        from backend.onprem.intents.application.execution import invoke
        return await invoke(self.service.repository.renew_intent_traffic, lease, self.clock())

import asyncio

from backend.onprem.domain.scenarios.lifecycle import read_cleanup


class IntentScenarioAttachmentAdapter:
    def __init__(self, scenarios, repository, *, transition_adapter=None):
        self.scenarios = scenarios
        self.repository = repository
        self.transition_adapter = transition_adapter

    def attachment_guard(self, binding, owner):
        return self.scenarios.attachment_guard(binding, owner)

    async def read_attachment(self, binding, owner):
        return await self.scenarios.control.read_attachment(binding, owner)

    async def assert_hold_binding(self, binding, owner, intent_id):
        from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
        from backend.onprem.orchestration.commission.intent_population import verify_reservation
        from backend.onprem.domain.city.population import PopulationError

        ports = self.scenarios.ports
        async with ports.application_admission_lock:
            held = await asyncio.to_thread(self.repository.intent_scenario_attachment, intent_id, owner)
            raw = await asyncio.to_thread(read_cleanup, ports.round_ledger)
            if (held != binding or any(raw.get(k) != binding[k] for k in ('roundId', 'requestId', 'generation'))
                    or raw.get('stage') not in {'measuring_baseline', 'measuring_result'}
                    or raw.get('executionOutcome') is not None or raw.get('cancelRequested')
                    or any(a.get('kind') == 'scenario_cancel_requested' for a in raw.get('actions', ()))
                    or ports.shutting_down() or ports.maintenance_blocked()):
                raise ReobserveBeforeWrite('validation_hold_attachment_changed')
            if raw.get('fixedPopulation'):
                try:
                    await asyncio.to_thread(verify_reservation,
                        self.scenarios.control.ports.resident_population, raw)
                except (PopulationError, AttributeError, KeyError):
                    raise ReobserveBeforeWrite('validation_hold_attachment_changed') from None

    def released_snapshot(self, round_id):
        return self.scenarios.ports.round_ledger.queries.live_snapshot(round_id)

    def released_snapshot_matches(self, snapshot):
        return self.scenarios.ports.round_ledger.queries.released_snapshot_matches(snapshot)

    async def record_formal_started(self, binding, owner, operation_id, *,
                                    baseline_ref, operation_reader):
        return await asyncio.to_thread(
            self.scenarios.ports.round_ledger.authority.record_formal_started,
            binding, owner, operation_id, baseline_ref=baseline_ref,
            operation_reader=operation_reader)

    async def record_formal_outcome(self, binding, owner, operation_id, *,
                                    outcome, baseline_ref, operation_reader):
        return await asyncio.to_thread(
            self.scenarios.ports.round_ledger.authority.record_formal_outcome,
            binding, owner, operation_id, outcome=outcome, baseline_ref=baseline_ref,
            operation_reader=operation_reader)
