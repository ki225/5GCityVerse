"""Coordinate scenario commands and FIFO dispatch through the scenario service."""
from __future__ import annotations
from backend.onprem.core.time_codec import NO_SKEW_WINDOW, is_fresh
from dataclasses import dataclass
from typing import Callable

@dataclass(frozen=True)
class ScenarioControlPorts:
    round_ledger: object
    ue_controller: object
    resident_population: object
    coordinator: Callable
    shutting_down: Callable
    maintenance_blocked: Callable

@dataclass(frozen=True)
class ScenarioCommandPorts:
    round_ledger: object
    scenario_schedule: object
    application_admission_lock: object
    coordinator: Callable
    scheduler: Callable
    shutting_down: Callable
    maintenance_blocked: Callable
    runtime_policy_clear: Callable
    unavailable_reason: Callable
    city_demand_authority: object | None = None
    city_demand_lifecycle: object | None = None
    city_context: Callable | None = None

import asyncio
from backend.onprem.core.errors import ApplicationError, EvidenceUnavailable
from backend.onprem.orchestration.scenario_runs.city_lifecycle import ensure_city_claim


class ScenarioControlReads:
    def __init__(self, dependencies: ScenarioControlPorts):
        self.ports = dependencies

    async def _attachment_snapshot(self, round_id):
        raise ApplicationError(410, 'SCENARIO_ATTACHMENT_RETIRED', 'Finite scenario attachment is retired')

    async def typed_startup(self, round_id):
        """Exact persisted query only; never capture, publish, or renew evidence."""
        from datetime import datetime, timezone
        import msgspec
        from backend.onprem.domain.city.observations import Response, CitySnapshot
        from backend.onprem.domain.city.startup_summary import StartupSummary
        from backend.onprem.core.struct_digest import digest
        from backend.onprem.core.errors import RoundConflict
        try:
            authority = self.ports.round_ledger.authority
            current = await asyncio.to_thread(authority.read)
            owner = current.get('principalId')
            if not owner or current.get('roundId') != round_id:
                raise RoundConflict('Exact current scenario owner required')
            current, producer = await asyncio.to_thread(authority.iteration_context, round_id, owner)
            context = self.ports.coordinator().resources.city_context
            city, query = context.bootstrap_commission.city, context.city_model_service
            receipt = producer['startupReceipt']
            definition = await asyncio.to_thread(context.city_scenario_repository.read_city_definition,
                round_id, config_revision=receipt['configRevision'], scenario_revision=receipt['scenarioRevision'])
            if (definition is None or definition.config_revision != city.config_revision
                    or digest(definition) != producer['cityScenarioDefinitionDigest']):
                raise RoundConflict('Immutable scenario definition changed')
            revision = ((current.get('controlReceipt') or {}).get('latestObservation') or {}).get('snapshotRevision')
            revision = revision or receipt['snapshotRevision']
            response = await asyncio.to_thread(query.read_scenario_startup, city, revision, round_id)
            snapshot = await asyncio.to_thread(query.read_snapshot, city.definition.city_id, revision)
            validation = await asyncio.to_thread(query.validate_scenario_references, city, msgspec.to_builtins(definition))
            summary = response.data if type(response) is Response and type(response.data) is StartupSummary else None
            if summary is not None and (not validation.valid
                    or summary.scenario_digest != validation.normalized.scenario_digest
                    or (summary.scenario_run_id, summary.config_revision, summary.snapshot_revision)
                        != (round_id, city.config_revision, revision)
                    or summary.expected_ue_count != len(definition.participants)
                    or {u.ue_id for u in summary.ues} != {u.ue_id for u in definition.participants}
                    or {d.demand.demand_id for u in summary.ues for d in u.demands}
                        != {d.demand_id for d in definition.demands}):
                raise RoundConflict('Typed startup scope changed')
            observed = snapshot.data if type(snapshot) is Response and type(snapshot.data) is CitySnapshot else None
            fresh = bool(observed is not None and observed.config_revision == city.config_revision
                and observed.scope == 'city' and observed.evidence.completeness == 'complete'
                and observed.evidence.freshness(datetime.now(timezone.utc)) == 'fresh')
            closing = await asyncio.to_thread(authority.iteration_context, round_id, owner)
            if closing != (current, producer):
                raise RoundConflict('Scenario owner changed during read')
            return producer, definition, summary, observed, fresh
        except RoundConflict as error:
            raise ApplicationError(409, 'SCENARIO_BINDING_CHANGED', str(error)) from None
        except (AttributeError, KeyError, TypeError, ValueError) as error:
            raise ApplicationError(409, 'SCENARIO_TYPED_OBSERVATION_UNAVAILABLE', 'Exact typed startup observation unavailable') from error

    async def readiness(self, round_id):
        producer, definition, summary, observed, fresh = await self.typed_startup(round_id)
        result = self.startup_readiness(producer, definition, summary, observed, fresh)
        if result['ready']:
            return result
        resources = self.ports.coordinator().resources
        read_retained = getattr(resources, 'read_retained_startup_readiness', None)
        if not callable(read_retained):
            return result
        from backend.onprem.core.errors import ActuationBlocked
        from backend.onprem.runtime.scenarios.engine import ExecutionDeadlineExceeded
        from backend.onprem.core.errors import RoundConflict
        import time
        authority = self.ports.round_ledger.authority
        owner = (await asyncio.to_thread(authority.read)).get('principalId')
        if not owner:
            raise ApplicationError(409, 'SCENARIO_BINDING_CHANGED', 'Exact current scenario owner required')
        try:
            opening = await asyncio.to_thread(authority.iteration_context, round_id, owner)
            if opening[1] != producer:
                raise RoundConflict('Scenario producer changed before current read')
            proof = await asyncio.to_thread(read_retained, definition, producer)
            closing = await asyncio.to_thread(authority.iteration_context, round_id, owner)
            if closing != opening:
                raise EvidenceUnavailable('Scenario owner changed during current read')
        except RoundConflict as error:
            raise ApplicationError(409, 'SCENARIO_BINDING_CHANGED', str(error)) from None
        except (ActuationBlocked, EvidenceUnavailable, ExecutionDeadlineExceeded, OSError, TimeoutError, ValueError) as error:
            import logging
            logging.getLogger(__name__).warning('Current retained PDU readback unavailable: %s', type(error).__name__)
            return result
        if proof is None:
            return result
        receiver_at = proof['receiverWindowAt']
        receiver_fresh = receiver_at is not None and is_fresh(receiver_at, time.time(), NO_SKEW_WINDOW)
        blockers = [blocker for blocker in result['blockers'] if blocker['code'] != 'typed_startup_not_ready']
        if not receiver_fresh:
            blockers.append(dict(code='retained_receiver_window_unavailable',
                detail='A fresh interval from the original receiver connection is required'))
        ready = not blockers
        return dict(result, checks=dict(nativeFresh=True, registered=True, pduEstablished=True,
            approvedGnb=True, trafficJobsStarted=receiver_fresh, receiverWindowFresh=receiver_fresh),
            ready=ready, status='ready' if ready else 'not_ready', observedUes=1, blockers=blockers,
            snapshotRevision=proof['snapshotRevision'], evidenceState='complete' if receiver_fresh else 'partial')

    def startup_readiness(self, producer, definition, summary, observed, fresh):
        all_success = bool(fresh and summary and summary.expected_ue_count > 0
            and summary.success_ue_count == summary.expected_ue_count)
        all_workload = bool(all_success and summary.status == 'complete'
            and all(d.traffic_active and not d.issues for u in summary.ues for d in u.demands))
        checks = dict(nativeFresh=fresh, registered=all_success, pduEstablished=all_success,
            approvedGnb=all_success, trafficJobsStarted=all_workload, receiverWindowFresh=all_workload)
        blockers = [] if all_workload else [dict(code='typed_startup_not_ready',
            detail='Fresh complete typed startup and all declared workloads are required')]
        if self.ports.shutting_down() or self.ports.maintenance_blocked():
            blockers.append(dict(code='scenario_admission_blocked', detail='Scenario admission is stopped'))
        binding = dict(roundId=producer['roundId'], generation=producer.get('generation'),
            requestId=producer['requestId'], scenarioId=definition.scenario_run_id)
        return dict(schemaVersion='cityverse.scenario-readiness/v1', **binding, binding=binding,
            populationRevision=None, requestedUes=len(definition.participants),
            observedUes=sum(u.status == 'success' for u in summary.ues) if fresh and summary else 0,
            ready=all_workload and not blockers, status='ready' if all_workload and not blockers else 'not_ready',
            checks=checks, blockers=blockers, snapshotRevision=observed.snapshot_revision if observed else None,
            evidenceState=summary.status if fresh and summary else 'unknown')
    async def read_attachment(self, binding, owner):
        raise ApplicationError(410, 'SCENARIO_ATTACHMENT_RETIRED', 'Finite scenario attachment is retired')

from backend.onprem.domain.scenarios.lifecycle import read_cleanup

from backend.onprem.domain.scenarios.lifecycle import submission_receipt



import time

from contextlib import asynccontextmanager


from backend.onprem.orchestration.commission.admission import timed_admission_lock

from backend.onprem.domain.scenarios.demand import validate_scenario_request
from backend.onprem.core.errors import RoundConflict






from backend.onprem.domain.scenarios.traffic_contract import admit_traffic




class ScenarioCommands:
    def __init__(self, ports: ScenarioCommandPorts, control: ScenarioControlReads):
        self.ports = ports
        self.control = control

    async def _ensure_city_claim(self, authority, city_authority, body, principal_id):
        port = self.ports.city_demand_lifecycle
        lifecycle = port() if callable(port) else port
        if lifecycle is not None:
            # Scheduling is bounded and never waits for native I/O under admission.
            lifecycle.wake(body, principal_id)
            return None
        return await ensure_city_claim(authority, city_authority,
                                       self.ports.scenario_schedule, body, principal_id)



    @asynccontextmanager
    async def attachment_guard(self, binding, owner):
        async with self.ports.application_admission_lock:
            queued = await asyncio.to_thread(self.ports.scenario_schedule.entries)
            record = await asyncio.to_thread(self.ports.scenario_schedule.lifecycle_record, binding['roundId'])
            if queued or record.get('stopReason') == 'manual_stop':
                raise ApplicationError(409, 'SCENARIO_TRANSITION_PENDING', 'Scenario stop or switch is already admitted')
            yield await self.control.read_attachment(binding, owner)

    def _validate_spatial(self, body):
        """Pure typed/reference validation; replay never needs a new native cut."""
        if type(body) is dict and 'cityScenarioDefinition' not in body:
            raise ApplicationError(409, 'scenario.legacy_start_retired', 'Legacy cohort startup is retired')
        import msgspec
        context = self.ports.city_context() if self.ports.city_context else None
        model = getattr(context, 'city_model_service', None)
        commission = getattr(context, 'bootstrap_commission', None)
        if model is None or commission is None:
            raise ApplicationError(503, 'scenario.city_observation_unavailable',
                                   'Commissioned city model and native observation are required')
        raw = body.get('cityScenarioDefinition') if type(body) is dict else None
        checked = model.validate_scenario_references(commission.city, raw)
        if not checked.valid:
            raise ApplicationError(422, 'scenario.definition_invalid',
                                   str(msgspec.to_builtins(checked.errors)))
        from backend.onprem.core.struct_digest import digest
        if ('cityScenarioDefinitionDigest' in body
                and body['cityScenarioDefinitionDigest'] != digest(checked.normalized.scenario)):
            raise ApplicationError(422, 'scenario.definition_digest_conflict',
                                   'Submitted definition digest differs from exact typed definition')
        demand_ids = {d.demand_id for d in checked.normalized.scenario.demands}
        authorized = body.get('pduCreationAuthorizedDemands', [])
        traffic = body.get('trafficProfileRefs', {})
        if (type(authorized) is not list or any(type(v) is not str for v in authorized)
                or len(authorized) != len(set(authorized)) or set(authorized) - demand_ids
                or type(traffic) is not dict or set(traffic) - demand_ids
                or any(type(v) is not str or not v.strip() for v in traffic.values())):
            raise ApplicationError(422, 'scenario.execution_policy_invalid',
                                   'Exact demand IDs and explicit profile references required')
        return checked.normalized.scenario

    async def prepare_spatial(self, body, *, preview=False):
        """Validate explicit city demands against one fresh, pinned native cut."""
        from backend.onprem.domain.city.definitions import CityModelError
        definition = self._validate_spatial(body)
        context = self.ports.city_context()
        model, commission = context.city_model_service, context.bootstrap_commission
        capture = getattr(context, 'city_observation_capture', None)
        if not callable(capture):
            raise ApplicationError(503, 'scenario.city_observation_unavailable', 'Native observation required')
        def project(snapshot, scoped_model, frames):
            plan = scoped_model.plan_scenario_startup(commission.city, snapshot.snapshot_revision, definition)
            return snapshot, plan
        current = getattr(context, 'city_observation_consume_current', None)
        try:
            if callable(current):
                snapshot, plan = await asyncio.to_thread(getattr(current, 'with_resident_inventory', current), project)
            else:
                snapshot, frames = await asyncio.to_thread(capture)
                snapshot, plan = project(snapshot, model, frames)
        except TimeoutError as exc:
            raise ApplicationError(503, 'scenario.city_observation_timeout',
                                   'City observation expired before scenario admission') from exc
        from backend.onprem.storage.city.topology import TopologyHistory
        await asyncio.to_thread(TopologyHistory(context.settings.round_state_file.with_name(
            'topology-health.sqlite3')).publish_city_snapshot, snapshot)
        if isinstance(plan, CityModelError):
            raise ApplicationError(409, plan.code, plan.reason)
        return dict(definition=definition, snapshot=snapshot, plan=plan.data)


    async def resume_workspace_recovery(self, submission, owner, *, retry_probe=None):
        try:
            await asyncio.to_thread(self.ports.round_ledger.authority.enqueue_workspace_recovery,
                queue_id=submission['queueId'], request_id=submission['requestId'], principal_id=owner,
                retry_probe=retry_probe)
        except RoundConflict as error:
            raise ApplicationError(409, 'draft.startup_recovery_conflict', 'Original startup operation changed') from error
        self.ports.scheduler().wake()

    async def start(self, payload, *, principal_id=None, retry_cancelled_queue_id=None,
                    defer_workspace_start=False, expected_queue_id=None):
        """Admit an immutable typed run; never infer demands from legacy counts."""
        if type(payload) is dict and 'cityScenarioDefinition' not in payload:
            raise ApplicationError(409, 'scenario.legacy_start_retired', 'Legacy cohort startup is retired')
        import msgspec
        from backend.onprem.core.struct_digest import digest
        from copy import deepcopy
        if type(payload) is not dict or not payload.get('requestId') or not principal_id:
            raise ApplicationError(422, 'scenario.identity_required', 'Explicit request and authenticated principal required')
        body = deepcopy(payload)
        definition = self._validate_spatial(body)
        if ('cityScenarioDefinitionDigest' in body
                and body['cityScenarioDefinitionDigest'] != digest(definition)):
            raise ApplicationError(422, 'scenario.definition_digest_conflict',
                                   'Submitted definition digest differs from exact typed definition')
        body.update(cityScenarioDefinition=msgspec.json.decode(msgspec.json.encode(definition)),
                    cityScenarioDefinitionDigest=digest(definition))
        ports = self.ports
        coordinator = ports.coordinator()
        if coordinator is None:
            raise ApplicationError(503, 'scenario.runtime_unavailable', 'Native runtime unavailable')
        async with timed_admission_lock(ports.application_admission_lock):
            replay = await asyncio.to_thread(ports.scenario_schedule.replay, body)
            if expected_queue_id and (not replay or replay['queueId'] != expected_queue_id
                                      or replay['status'] not in {'queued', 'active'}):
                raise RoundConflict('Workspace startup submission changed')
            if retry_cancelled_queue_id and replay and replay['queueId'] == retry_cancelled_queue_id:
                control = await asyncio.to_thread(ports.round_ledger.authority.read)
                if control['state'] != 'idle':
                    raise ApplicationError(409, 'scenario.retry_city_busy', 'Another scenario holds the city')
            if replay is not None and replay['status'] == 'active':
                control = await asyncio.to_thread(ports.round_ledger.authority.read)
                if (control.get('principalId') != principal_id or control.get('requestId') != body['requestId']
                        or control.get('roundId') != definition.scenario_run_id):
                    raise RoundConflict('Replay does not own the current typed scenario')
        if replay is not None and replay['status'] == 'active':
            if defer_workspace_start:
                return replay
            return await coordinator.start(body, reserved_round_id=definition.scenario_run_id,
                                           principal_id=principal_id, queue_id=replay['queueId'])
        if not defer_workspace_start:
            await self.prepare_spatial(body)
        authority = ports.city_demand_authority
        authority = authority() if callable(authority) else authority
        if authority is None or not authority.commissioned():
            raise ApplicationError(503, 'scenario.allocation_authority_unavailable', 'Commissioned city allocation required')
        async with timed_admission_lock(ports.application_admission_lock):
            if ports.shutting_down() or ports.maintenance_blocked():
                raise ApplicationError(409, 'scenario.admission_blocked', 'Scenario admission is stopped')
            refs, admission_deadline = authority.admission_configuration()
            admitted = await asyncio.to_thread(ports.round_ledger.authority.admit, body, ports.scenario_schedule,
                                    principal_id=principal_id, admission_refs=refs, admission_deadline_at=admission_deadline,
                                    **({'defer_workspace_start': True} if defer_workspace_start else {}),
                                    **({'retry_cancelled_queue_id': retry_cancelled_queue_id} if retry_cancelled_queue_id else {}))
            if defer_workspace_start:
                ports.scheduler().wake()
                return admitted
            if expected_queue_id and (admitted['queueId'] != expected_queue_id or admitted['status'] not in {'queued', 'active'}):
                raise RoundConflict('Workspace startup submission changed')
            current = await asyncio.to_thread(ports.round_ledger.queries.live_snapshot)
        if (current.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1'
                and current.get('roundId') != definition.scenario_run_id
                and current.get('stage') != 'completed'):
            await coordinator.end_city_scenario(current['roundId'], principal_id=principal_id,
                command_key='next:' + body['requestId'], next_run_id=definition.scenario_run_id)
        async with timed_admission_lock(ports.application_admission_lock):
            if ports.shutting_down() or ports.maintenance_blocked():
                raise ApplicationError(409, 'scenario.admission_blocked', 'Scenario admission is stopped')
            if admitted['status'] != 'active':
                try:
                    await ensure_city_claim(ports.round_ledger.authority, authority,
                                            ports.scenario_schedule, body, principal_id)
                except Exception as error:
                    # A city commit may have succeeded before the round-side acknowledgement failed.
                    import hashlib
                    key = 'scenario-' + hashlib.sha256(body['requestId'].encode()).hexdigest()
                    mapping = await asyncio.to_thread(authority.repository.get_admit_request, principal_id, key)
                    if mapping is None:
                        raise
                    try:
                        await asyncio.to_thread(ports.round_ledger.authority.release_startup_claim,
                            admitted['queueId'], definition.scenario_run_id, principal_id, 'scenario.startup_claim_failed',
                            failure_type=type(error).__name__)
                    except RoundConflict as conflict:
                        raise ApplicationError(409, 'scenario.startup_release_unresolved', str(conflict)) from error
                    raise ApplicationError(503, 'scenario.startup_claim_failed',
                        'City claim acknowledgement failed; the pre-dispatch claim was released') from error
        return await coordinator.start(body, reserved_round_id=definition.scenario_run_id,
                                       principal_id=principal_id, queue_id=admitted['queueId'])

    async def reconcile_startup(self, round_id, *, principal_id, command_key, recover_workload=False):
        if (not principal_id or type(command_key) is not str or not 1 <= len(command_key) <= 128):
            raise ApplicationError(422, 'scenario.reconcile_identity_required',
                                   'Authenticated explicit reconciliation key required')
        prefix = 'release-before-dispatch:'
        if command_key.startswith(prefix):
            if recover_workload:
                raise ApplicationError(422, 'scenario.reconcile_identity_required', 'Workload recovery needs its own command key')
            queue_id = command_key[len(prefix):]
            async with self.ports.application_admission_lock:
                try:
                    proof = await asyncio.to_thread(self.ports.round_ledger.authority.release_startup_claim,
                        queue_id, round_id, principal_id, 'scenario.startup_reconciled')
                except RoundConflict as error:
                    raise ApplicationError(409, 'scenario.startup_release_unresolved', str(error)) from None
            return dict(roundId=round_id, queueId=queue_id, claimReleased=True, reason=proof['reason'])
        coordinator = self.ports.coordinator()
        if coordinator is None:
            raise ApplicationError(503, 'scenario.runtime_unavailable', 'Native runtime unavailable')
        try:
            return await coordinator.reconcile_city_startup(round_id, principal_id=principal_id,
                                                            command_key=command_key,
                                                            **({'recover_workload': True} if recover_workload else {}))
        except RoundConflict as error:
            raise ApplicationError(409, 'scenario.startup_reconcile_conflict', str(error)) from None

    async def retry_iterations(self, round_id, *, principal_id, command_key):
        if (not principal_id or type(command_key) is not str or not 1 <= len(command_key) <= 128):
            raise ApplicationError(422, 'scenario.retry_identity_required', 'Authenticated explicit retry key required')
        coordinator = self.ports.coordinator()
        if coordinator is None:
            raise ApplicationError(503, 'scenario.runtime_unavailable', 'Native runtime unavailable')
        # Accepts and returns at once; the round runs in the background and its
        # progress is read from the existing events, observation view and WebSocket.
        return await coordinator.start_city_iterations_retry(round_id, principal_id=principal_id,
                                                             command_key=command_key)

    async def start_intent_traffic(self,payload,lease,*,held_reservation=None):
        """Private trusted start: formal traffic is never a legacy finite NONE run."""
        from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease
        from backend.onprem.intents.application.traffic_diagnostics import run_stage
        if type(lease) is not ServiceIntentTrafficLease or not lease.active(time.time()):
            raise ApplicationError(409,'INTENT_TRAFFIC_LEASE_INVALID','Active typed intent traffic lease required')
        body=validate_scenario_request(payload)
        if body['strategy']!='none' or body['requestId']!=lease.request_id:
            raise ApplicationError(409,'INTENT_TRAFFIC_SCOPE_CHANGED','Lease requires exact NONE traffic request')
        ports=self.ports
        if ports.coordinator() is None:
            raise ApplicationError(503,'RUNTIME_UNAVAILABLE','Native scenario coordinator is unavailable')
        async with timed_admission_lock(ports.application_admission_lock):
            if ports.shutting_down() or ports.maintenance_blocked():
                raise ApplicationError(409,'RUNTIME_UNAVAILABLE','Native scenario admission is blocked')
            if not all(callable(getattr(ports.coordinator(), name, None))
                       for name in ('intent_traffic_restorer', 'intent_traffic_renewer')):
                raise ApplicationError(503, 'RUNTIME_UNAVAILABLE', 'Intent traffic lifecycle ports are unavailable')
            admit_traffic(body)
            await run_stage('spatial_readiness',self.prepare_spatial,body)
            result=await run_stage('round_admission',ports.coordinator().start,body,trusted_lease=lease,held_reservation=held_reservation)
        return {'requestId':lease.request_id,'accepted':True,'roundId':result['roundId'],
            'generation': result.get('generation'),
            'topologyRevision': result.get('spatialDemand', {}).get('topologyRevision'),
            'spatialRevision': result.get('spatialDemand', {}).get('resolution', {}).get('spatialRevision'),
            'status':'running','service_intent_traffic_lease':lease.to_dict(),'service_effect_verified':False}

    async def finish_intent_traffic(self,lease,proof):
        """Retired entry: reject before accessing journals or native resources."""
        raise ApplicationError(409, 'scenario.legacy_cleanup_retired', 'Legacy whole-network cleanup is retired')

    async def drain_intent_traffic(self,lease,permit):
        """Retired entry: reject before accessing journals or native resources."""
        raise ApplicationError(409, 'scenario.legacy_cleanup_retired', 'Legacy whole-network cleanup is retired')

    async def cancel_queued(self, queue_id, *, principal_id):
        from backend.onprem.runtime.scenarios.engine import run_blocking
        from backend.onprem.storage.core.connection import DatabaseError
        ports = self.ports
        async with ports.application_admission_lock:
            try:
                receipt = await run_blocking(ports.scenario_schedule.find, queue_id=queue_id)
                if receipt is None:
                    raise KeyError(queue_id)
                authority = getattr(ports.round_ledger, 'authority', None)
                control = await run_blocking(authority.read) if authority is not None else {}
                prior = (control.get('withdrawnSubmission') or {}).get('identity') or {}
                exact = (control.get('queueId') == queue_id and control.get('requestId') == receipt['requestId'])
                replay = (control.get('state') == 'idle' and prior.get('queue_id') == queue_id
                          and prior.get('request_id') == receipt['requestId'])
                owner = control.get('principalId') if exact else prior.get('principal_id') if replay else None
                if not principal_id or owner != principal_id:
                    raise ApplicationError(403, 'scenario.submission_owner_required',
                                           'Exact submission owner is required for cancellation')
                if receipt['status'] in {'queued','blocked','cancelled'}:
                    if exact or replay:
                        principal=control['principalId'] if exact else prior['principal_id']
                        lifecycle=ports.city_demand_lifecycle
                        lifecycle=lifecycle() if callable(lifecycle) else lifecycle
                        tasks=getattr(lifecycle,'tasks',None)
                        task=tasks.get((principal,receipt['requestId'])) if isinstance(tasks,dict) else None
                        if not isinstance(tasks,dict) or (task is not None and not task.done()):
                            raise ApplicationError(409,'SUBMISSION_OUTCOME_UNKNOWN',
                                                   'Scenario preparation must finish before cancellation')
                        city_authority=ports.city_demand_authority
                        city_authority=city_authority() if callable(city_authority) else city_authority
                        repository=getattr(city_authority,'repository',None)
                        path=getattr(repository,'path',None)
                        if path is None:
                            raise ApplicationError(503,'SUBMISSION_RECONCILIATION_UNAVAILABLE',
                                                   'City cancellation evidence is unavailable')
                        from backend.onprem.storage.scenario.withdrawal import withdraw_unprepared_submission
                        result=await run_blocking(withdraw_unprepared_submission,ports.round_ledger,path,
                            queue_id=queue_id,request_id=receipt['requestId'],principal_id=principal,
                            pending_round_id=control['pendingRoundId'] if exact else prior['pending_round_id'],
                            expected_authority_revision=control['revision'] if exact else prior['expected_authority_revision'])
                        ports.scheduler().wake()
                        return submission_receipt(result['submission'])
                if receipt['status'] == 'cancelled':
                    return submission_receipt(receipt)
                if receipt['status'] == 'dispatching':
                    # Current startup path: retire the pre-dispatch claim. The
                    # authority proves no native effect exists (RoundConflict
                    # otherwise) and commits the cancelled state itself.
                    if authority is None:
                        raise ApplicationError(503, 'SUBMISSION_RECONCILIATION_UNAVAILABLE',
                                               'Submission state is temporarily unavailable')
                    await run_blocking(authority.release_startup_claim, queue_id, receipt['roundId'],
                                       principal_id, 'scenario.startup_cancelled')
                    result = await run_blocking(ports.scenario_schedule.find, queue_id=queue_id)
                else:
                    result = await run_blocking(ports.scenario_schedule.transition, queue_id, 'cancelled', expected={'queued','blocked'})
                ports.scheduler().wake()
                return submission_receipt(result)
            except KeyError as exc:
                raise ApplicationError(404, 'SUBMISSION_NOT_FOUND', 'Scenario submission was not found') from exc
            except RoundConflict as exc:
                raise ApplicationError(409, 'SUBMISSION_ALREADY_STARTED', 'Cancel the owning scenario round instead') from exc
            except DatabaseError:
                raise ApplicationError(503, 'SUBMISSION_RECONCILIATION_UNAVAILABLE',
                                       'Submission state is temporarily unavailable') from None

    async def cancel(self, round_id, *, principal_id=None, command_key=None):
        ports = self.ports
        if ports.coordinator() is None:
            raise ApplicationError(503, "SCENARIO_CAPABILITY_UNAVAILABLE", "Native coordinator is unavailable")
        async with ports.application_admission_lock:
            if ports.shutting_down() or ports.maintenance_blocked():
                raise ApplicationError(409, "MAINTENANCE_UNRESOLVED", "Native admission is stopped")
            try:
                current = await asyncio.to_thread(read_cleanup, ports.round_ledger)
                if current.get('roundId') != round_id:
                    raise ApplicationError(409, 'ROUND_CONFLICT', 'Only the current scenario can be stopped')
                if current.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1':
                    if not principal_id or not command_key:
                        raise ApplicationError(422, 'scenario.manual_identity_required',
                                               'Authenticated principal and explicit command key required')
                    if current.get('stage') == 'completed':
                        # Completion clears active ownership. The immutable
                        # handoff receipt, not the now-idle authority, owns a
                        # retry of this same manual command.
                        completed = await asyncio.to_thread(
                            ports.round_ledger.authority.read_application_handoff_completion,
                            round_id, principal_id=principal_id, command_key=command_key)
                        await ports.coordinator().end_city_scenario(round_id,
                            principal_id=principal_id, command_key=command_key)
                        return completed
                    authority = await asyncio.to_thread(ports.round_ledger.authority.read)
                    if authority.get('principalId') != principal_id or authority.get('roundId') != round_id:
                        raise ApplicationError(403, 'scenario.run_owner_required',
                                               'Exact scenario owner is required for manual stop')
                    return await ports.coordinator().end_city_scenario(round_id,
                        principal_id=principal_id, command_key=command_key)
                if (current.get('allocationMode') is not None
                        or any(key in current for key in ('allocationId', 'demandId'))):
                    raise ApplicationError(409, 'allocation.mode_mismatch',
                                           'Continuous demand must be controlled through its city allocation')
                raise ApplicationError(409, 'scenario.legacy_cleanup_retired',
                                       'Legacy whole-network cleanup is retired')
            except RoundConflict as exc:
                raise ApplicationError(409, "ROUND_CONFLICT", str(exc)) from exc

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from backend.onprem.domain.intents.allocation_ports import AllocationDemandPort

@dataclass(frozen=True)
class ScenarioSchedulerPorts:
    round_ledger: object
    scenario_schedule: object
    application_admission_lock: object
    coordinator: Callable
    intent_service: Callable
    shutting_down: Callable
    maintenance: Callable
    runtime_policy_clear: Callable
    allocation_demand: AllocationDemandPort | None = None
    city_demand_authority: object | None = None
    city_demand_lifecycle: object | None = None
    workspace_commands: Callable | None = None







from backend.onprem.runtime.scenarios.diagnostics import log_failure as _log_failure
from backend.onprem.runtime.scenarios.engine import run_blocking




from backend.onprem.domain.scenarios.lifecycle import scenario_lifecycle, validate_evaluation_patch

def patch_evaluation(repository, round_id, **patch):
    validate_evaluation_patch(patch)
    repository.patch_lifecycle(round_id, **patch)

class ScenarioScheduler:
    def __init__(self, ports: ScenarioSchedulerPorts):
        self.ports = ports
        self.repository = ports.scenario_schedule
        self._stop = asyncio.Event()
        self._wake = asyncio.Event()
        self._task = None

    def wake(self):
        self._wake.set()

    def lifecycle(self, snapshot):
        record = self.repository.lifecycle_record(snapshot['roundId']) if snapshot.get('roundId') else {}
        repository = getattr(self.ports.intent_service(), 'repository', None)
        reader = getattr(repository, 'display_scenario_operations', None)
        if reader is None:
            reader = getattr(repository, 'scenario_operations', None)
        operations = reader(snapshot['roundId'], snapshot.get('requestId')) if snapshot.get('roundId') and callable(reader) else None
        value = scenario_lifecycle(snapshot, record, operations)
        entries = [entry for entry in self.repository.entries()
                   if entry['status'] in {'queued', 'dispatching'}]
        if entries:
            value.update(canSubmitEvaluation=False, submissionMode='blocked')
            value['revision'] = max(value['revision'], max(int(e['submittedAt'] * 1_000_000) for e in entries))
        authority = getattr(self.ports.round_ledger, 'authority', None)
        if authority is not None:
            control = authority.read()
            value.update(controlState=control['state'], controlRevision=control['revision'])
            value['revision'] = max(value['revision'], control['revision'])
            receipt = control.get('controlReceipt') or {}
            scoped = (isinstance(receipt, dict) and control.get('roundId') is not None
                      and receipt.get('scenarioRunId') == control['roundId'])
            normal_gate_open = bool(scoped and receipt.get('userActionEligible') is True
                                   and receipt.get('stopReason') in {'explicit-no-op', 'max-rounds', 'verified-objectives-met', 'no-progress'})
            can_submit = control['state'] == 'idle' and not entries
            block_reason = None
            if control['state'] != 'idle':
                guard = getattr(authority, 'require_normal_control_gate', None)
                if callable(guard):
                    try:
                        guard(control)
                    except RoundConflict as error:
                        block_reason = (receipt.get('blockReason') if scoped and not normal_gate_open
                                        else None) or str(error)
                    else:
                        can_submit = control['state'] == 'steady' and not entries
                else:
                    block_reason = 'scenario.control_contract_unavailable'
            if entries and block_reason is None:
                block_reason = 'scenario.dispatch_pending'
            value.update(userActionEligible=normal_gate_open, controlBlockReason=block_reason,
                         canSubmitEvaluation=can_submit, canSubmit=can_submit,
                         submissionMode=('start' if control['state'] == 'idle' else 'queue')
                         if can_submit else 'blocked')
        return value

    async def stop_current(self, current, key, *, switching=False):
        """Retired entry: reject before accessing journals or native resources."""
        raise ApplicationError(409, 'scenario.legacy_scheduler_retired', 'Legacy scheduler execution is retired')

    async def start(self):
        async with self.ports.application_admission_lock:
            authority = getattr(self.ports.round_ledger, 'authority', None)
            if authority is not None and not await self._pending_workspace_start():
                await run_blocking(authority.reconcile_startup)
        self._stop.clear()
        self._task = asyncio.create_task(self.run())

    async def close(self):
        self._stop.set()
        self._wake.set()
        if self._task:
            await self._task
        authority = getattr(self.ports.round_ledger, 'authority', None)
        if authority is not None and not await self._pending_workspace_start():
            await run_blocking(authority.begin_shutdown)

    async def dispatch(self, entry):
        """Retired entry: reject before accessing journals or native resources."""
        raise ApplicationError(409, 'scenario.legacy_scheduler_retired', 'Legacy scheduler execution is retired')

    async def reconcile_dispatch(self, queue_id, *, cancel=False):
        """Retired entry: reject before accessing journals or native resources."""
        raise ApplicationError(409, 'scenario.legacy_scheduler_retired', 'Legacy scheduler execution is retired')

    async def _pending_workspace_start(self):
        if self.ports.workspace_commands is not None:
            return await run_blocking(self.repository.pending_workspace_start)

    async def tick(self):
        work = await self._pending_workspace_start()
        if not work or self._stop.is_set() or self.ports.shutting_down() or self.ports.maintenance():
            return
        from backend.onprem.storage.core.connection import controller_fence
        from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable, evidence_response
        from contextlib import ExitStack
        # OS ownership is released on process exit. The queue row survives it.
        with ExitStack() as lock:
            try:
                lock.enter_context(controller_fence(str(self.repository.database.path) + '.workspace-start'))
            except EvidenceUnavailable:
                return
            if await self._pending_workspace_start() != work:
                return
            queue_id, owner, body = work
            error = None
            try:
                await self.ports.workspace_commands().start(body, principal_id=owner, expected_queue_id=queue_id)
            except EvidenceUnavailable:
                return  # The queue still owns this exact workspace start.
            except (EvidenceConflict, EvidenceIntegrityFault) as exc:
                error = evidence_response(exc)[1]
                _log_failure(exc, 'workspace_start')
            except Exception as exc:
                error = exc.code if isinstance(exc, ApplicationError) else 'scenario.workspace_start_failed'
                _log_failure(exc, 'workspace_start')
            await run_blocking(self.repository.finish_workspace_start, queue_id, error)

    async def run(self):
        while not self._stop.is_set():
            self._wake.clear()
            try:
                await self.tick()
            except Exception as error:
                # Durable blocked state is exposed by the API; no blind retry.
                _log_failure(error, 'scheduler_tick')
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=1)
            except TimeoutError:
                pass
