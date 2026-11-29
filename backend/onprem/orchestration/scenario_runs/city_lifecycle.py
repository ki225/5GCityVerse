"""Orchestrate admission, preparation and release of a city scenario demand."""
from __future__ import annotations
from backend.onprem.core.time_codec import iso_datetime
import asyncio
import hashlib
from datetime import datetime, timezone

from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.intents.allocations import AllocationScope


def admission_continuity_policy(value):
    """Convert the public round contract exactly once at the city boundary."""
    from backend.onprem.domain.scenarios.lifecycle import internal_continuity_policy as convert
    try:
        return convert(value)
    except ValueError:
        raise ApplicationError(409, 'SCENARIO_CITY_DEMAND_INVALID',
                               'Session rebuild is not authorized') from None


def admission_deadline(control):
    """A retry can read its original permit, never create a new five minutes."""
    try:
        value = control['admissionDeadlineAt']
        if value is None:
            return None
        deadline = iso_datetime(value)
        if deadline.tzinfo is None or deadline.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError()
        return deadline
    except (KeyError, TypeError, ValueError, AttributeError):
        raise ApplicationError(409, 'SCENARIO_CITY_DEMAND_INVALID',
                               'Persisted scenario admission deadline is unavailable') from None


async def ensure_city_claim(authority, city_authority, schedule, body, principal_id):
    control = await asyncio.to_thread(authority.read)
    # Another request for this same immutable submission may have completed
    # preparation while this caller was waiting for the admission lock. That
    # is a replay, not a new transition or permission to provision again.
    if (control.get('requestId') == body['requestId']
            and control.get('principalId') == principal_id
            and control.get('state') != 'preparing_scenario'):
        replay = await asyncio.to_thread(schedule.replay, body)
        if (replay is not None and replay['status'] == 'active'
                and replay.get('roundId') == control.get('roundId')):
            return control
    if (control.get('requestId') != body['requestId']
            or control.get('principalId') != principal_id
            or control.get('state') != 'preparing_scenario'):
        raise ApplicationError(409, 'SCENARIO_TRANSITION_PENDING',
                               'Scenario admission owner changed')
    deadline = admission_deadline(control)
    if deadline is not None and deadline <= datetime.now(timezone.utc):
        raise ApplicationError(409, 'SCENARIO_CITY_DEMAND_EXPIRED',
                               'Scenario admission deadline has expired')
    scope_record = control.get('cityScope')
    if isinstance(scope_record, dict):
        try:
            scope = AllocationScope.from_record(scope_record)
            if scope.valid_until is None or scope.valid_until > datetime.now(timezone.utc):
                return control
        except (TypeError, ValueError):
            raise ApplicationError(409, 'SCENARIO_CITY_DEMAND_INVALID',
                                   'Persisted city demand scope is malformed') from None
    _, digest = schedule._encoded(body)
    claim = await city_authority.admit_city_demand(
        principal_id=principal_id, round_id=control['pendingRoundId'],
        idempotency_key='scenario-' + hashlib.sha256(body['requestId'].encode()).hexdigest(),
        demand_ref={'id': body['requestId'], 'revision': 1, 'digest': 'sha256:' + digest},
        continuity_policy=admission_continuity_policy(control['continuityPolicy']),
        deadline_at=deadline, admission_refs=control.get('admissionRefs'))
    updated = await asyncio.to_thread(authority.record_city_claim, body['requestId'], claim)
    await asyncio.to_thread(schedule.transition, control['queueId'], 'queued', expected={'queued'})
    return updated

import logging
from dataclasses import replace

from backend.onprem.core.contracts import ConditionState, ResourceScope, WaitCondition
from backend.onprem.core.errors import (
    EvidenceConflict,
    EvidenceIntegrityFault,
    EvidenceUnavailable,
    evidence_response,
)
from backend.onprem.intents.application.execution import invoke
from backend.onprem.domain.intents.infrastructure import NativeDemandObservation
from backend.onprem.core.errors import NativeEvidenceUnavailable
from backend.onprem.domain.intents.allocations import AllocationConflict


class CityDemandLifecycle:
    def __init__(self, context, *, repository, authority, native, policy):
        self.context = context
        self.repository = repository
        self.authority = authority
        self.native = native
        self.policy = policy
        self.tasks = {}
        self.closed = False

    @staticmethod
    def is_prepared(control):
        try:
            scope = AllocationScope.from_record(control['cityScope'])
            return (bool(scope.lease_versions) and bool(scope.evidence_refs)
                    and {'admit_sessions', 'start_traffic'} <= set(scope.allowed_actions)
                    and bool(scope.target_ids)
                    and scope.valid_until > datetime.now(timezone.utc))
        except (KeyError, TypeError, ValueError):
            return False

    def wake(self, body, principal_id):
        """Only enqueue a bounded task; caller may hold the admission lock."""
        if self.closed or self.context.application_shutting_down:
            return
        key = (principal_id, body['requestId'])
        previous = self.tasks.get(key)
        if previous is None or previous.done():
            self.tasks[key] = asyncio.create_task(self._run(body, principal_id))

    async def _run(self, body, principal_id):
        schedule = self.context.scenario_schedule
        authority = self.context.round_ledger.authority
        queue_id = None
        try:
            async with self.context.application_admission_lock:
                control = await invoke(authority.read)
                if (control.get('requestId') != body['requestId']
                        or control.get('principalId') != principal_id
                        or control.get('state') != 'preparing_scenario'
                        or self.is_prepared(control)):
                    return
                queue_id = control['queueId']
                deadline = admission_deadline(control)
            # A native port must finish within its own short I/O deadlines. The
            # outer timer stops preparation at its original absolute deadline.
            remaining = (deadline - datetime.now(timezone.utc)).total_seconds() if deadline else None
            if remaining is not None and remaining <= 0:
                raise ApplicationError(409, 'SCENARIO_CITY_DEMAND_EXPIRED', 'Original admission deadline expired')
            async with asyncio.timeout(remaining):
                await self._prepare(body, principal_id, deadline)
        except (EvidenceConflict, EvidenceIntegrityFault) as error:
            if queue_id is not None:
                await invoke(schedule.transition, queue_id, 'blocked', expected={'queued'},
                             error=evidence_response(error)[1])
        except NativeEvidenceUnavailable:
            if queue_id is not None:
                await invoke(schedule.defer, queue_id,
                    WaitCondition('scenario.city_observation_unavailable', ResourceScope(None, None)))
        except (ValueError, AllocationConflict) as error:
            logging.getLogger(__name__).warning(
                'City demand preparation rejected failure_type=%s', type(error).__name__)
            if queue_id is not None:
                await invoke(schedule.transition, queue_id, 'blocked', expected={'queued'},
                             error='SCENARIO_CITY_DEMAND_INVALID')
        except ApplicationError as error:
            if queue_id is not None:
                if error.status < 500:
                    await invoke(schedule.transition, queue_id, 'blocked', expected={'queued'}, error=error.code)
                else:
                    await invoke(schedule.defer, queue_id,
                        WaitCondition('scenario.city_observation_unavailable', ResourceScope(None, None)))
        except (TimeoutError, EvidenceUnavailable):
            if queue_id is not None:
                await invoke(schedule.defer, queue_id,
                    WaitCondition('scenario.city_observation_unavailable', ResourceScope(None, None)))
        except Exception:
            # A failed local commit may have succeeded. Persist the uncertain
            # handoff and recover by its original request/operation identity.
            if queue_id is not None:
                await invoke(schedule.defer, queue_id,
                    WaitCondition('scenario.city_demand_admission_unknown', ResourceScope(None, None),
                                  state=ConditionState.UNCERTAIN))
        finally:
            self.context.scenario_scheduler.wake()

    async def _prepare(self, body, principal_id, deadline):
        """Reject before city claim/CAS; historical preparation is not new authority."""
        raise ApplicationError(503, "startup_executor_not_configured",
                               "Startup preparation is not commissioned")

    async def _record_preparation(self, body, principal_id, deadline, prepared):
        authority = self.context.round_ledger.authority
        async with self.context.application_admission_lock:
            current = await invoke(authority.read)
            if (current.get('state') != 'preparing_scenario'
                    or current.get('requestId') != body['requestId']
                    or current.get('pendingRoundId') != prepared.round_id
                    or current.get('principalId') != principal_id
                    or admission_deadline(current) != deadline
                    or self.context.application_shutting_down or self.context.maintenance_blocked()):
                raise AllocationConflict('replayed preparation authority changed')
            await invoke(authority.record_city_preparation, body['requestId'], prepared,
                         expected_revision=current['revision'])

    async def observe_snapshot(self, snapshot, *, expected_round_sequence, expected_generation):
        if (snapshot.get('allocationMode') != 'continuous'
                or snapshot.get('sequence') != expected_round_sequence
                or snapshot.get('generation') != expected_generation):
            raise AllocationConflict('native observation round fence changed')
        control = await invoke(self.context.round_ledger.authority.read)
        scope = AllocationScope.from_record(control['cityScope'])
        if ((scope.allocation_id, scope.demand_id, control.get('roundId'))
                != (snapshot.get('allocationId'), snapshot.get('demandId'), snapshot.get('roundId'))):
            raise AllocationConflict('native observation city owner changed')
        demand = await invoke(self.repository.get_demand, scope.demand_id)
        owner = await invoke(self.repository.get_allocation, scope.allocation_id, scope.principal_id)
        scope = AllocationScope(scope.principal_id, scope.allocation_id, scope.infrastructure_intent_id,
            owner['revision'], demand['revision'], scope.demand_id, scope.lease_versions,
            scope.reservation_ids, scope.evidence_refs, scope.allowed_actions, scope.target_ids, scope.valid_until)
        observation = await invoke(self.native.observe_demand, scope=scope, round_id=snapshot['roundId'],
            request_id=snapshot['requestId'], expected_round_sequence=expected_round_sequence,
            expected_generation=expected_generation, deadline_at=scope.valid_until)
        if type(observation) is not NativeDemandObservation:
            raise AllocationConflict('typed native session observation required')
        closing = await invoke(self.context.round_ledger.queries.control_snapshot)
        if (closing.get('roundId'), closing.get('generation'), closing.get('sequence')) != (
                snapshot['roundId'], expected_generation, expected_round_sequence):
            raise AllocationConflict('native observation round changed before publication')
        result = await invoke(self.repository.publish_session_bindings, observation=observation,
                              expected_demand_revision=demand['revision'])
        if (not observation.complete or not observation.bindings
                or any(value != 'passed' for binding in observation.bindings
                       for value in binding.verdicts.values())):
            raise EvidenceUnavailable('Complete receiver-backed session observation is required')
        # Receiver evidence is now complete. Preserve the original finite lease;
        # these CAS transitions do not renew acquisition or child authority.
        async with self.context.application_admission_lock:
            closing = await invoke(self.context.round_ledger.queries.control_snapshot)
            if (closing.get('roundId'), closing.get('generation'), closing.get('sequence')) != (
                    snapshot['roundId'], expected_generation, expected_round_sequence):
                raise AllocationConflict('session activation round fence changed')
            current = await invoke(self.context.round_ledger.authority.read)
            demand = await invoke(self.repository.get_demand, scope.demand_id)
            if demand['status'] == 'admitting_sessions':
                demand = await invoke(self.repository.update_demand_with_cas, scope.demand_id,
                                     demand['revision'], status='measuring')
            if demand['status'] == 'measuring':
                demand = await invoke(self.repository.update_demand_with_cas, scope.demand_id,
                                     demand['revision'], status='operating')
            if demand['status'] != 'operating':
                raise AllocationConflict('demand no longer accepts serving session publication')
            published_scope = replace(result['scope'], demand_revision=demand['revision'])
            await invoke(self.context.round_ledger.authority.record_city_observation,
                snapshot['requestId'], published_scope, result['observation_ref'],
                expected_revision=current['revision'], expected_round_id=snapshot['roundId'],
                expected_round_sequence=expected_round_sequence, expected_generation=expected_generation)
            return result

    async def close(self):
        self.closed = True
        # Cancellation never abandons a synchronous native mutation (prepare
        # only reads); native dispatch remains owned by the coordinator.
        for task in self.tasks.values():
            if not task.done():
                task.cancel()
        if self.tasks:
            await asyncio.gather(*self.tasks.values(), return_exceptions=True)
        self.tasks.clear()

from datetime import timedelta

from backend.onprem.core.errors import RetainedNetworkUnavailable


class ScenarioApplicationHandoff:
    """Normal manual end/next through app-only ports and durable stage receipts."""
    def __init__(self, authority, application_service, *, network_reader, result_reader):
        self.authority, self.applications = authority, application_service
        self.network_reader, self.result_reader = network_reader, result_reader
        self._lock = asyncio.Lock()

    @staticmethod
    def _network(proof):
        from backend.onprem.storage.scenario.control import ClosedHandoffNetwork
        current = type(proof) is ClosedHandoffNetwork
        if current:
            proof=proof.read()
        now = datetime.now(timezone.utc)
        if (not isinstance(proof, dict) or type(proof.get('complete')) is not bool
                or not proof.get('snapshotRevision')
                or any(type(proof.get(key)) is not list for key in ('nf', 'registrations', 'sessions', 'evidenceRefs'))
                or proof['complete'] and not proof['evidenceRefs']):
            raise EvidenceIntegrityFault('Malformed retained network census')
        try:
            observed = iso_datetime(proof['observedAt'])
            expiry = None if current else iso_datetime(proof['validUntil'])
            if observed > now or expiry is not None and expiry <= observed:
                raise ValueError('Invalid retained interval')
        except (AttributeError, KeyError, TypeError, ValueError, OverflowError) as error:
            raise EvidenceIntegrityFault('Invalid retained network census timestamps') from error
        if not proof['complete']:
            raise RetainedNetworkUnavailable('Retained network census is incomplete')
        if expiry is not None and expiry <= now:
            raise RetainedNetworkUnavailable('Retained network census expired')
        return proof

    async def _retained_network(self, round_id, stage):
        """Whole-city continuity evidence, best effort. Owned release never waits on it.

        When the census cannot be settled (it can take longer than its deadline), an explicit
        'unavailable' marker is recorded instead; continuity is then reported as unproven, never as
        verified. When both readings exist they are still compared exactly.
        """
        try:
            raw = await invoke(self.network_reader, round_id)
            return raw, self._network(raw)
        except RetainedNetworkUnavailable as exc:
            reason = type(exc).__name__
        logging.getLogger('backend.onprem.orchestration.scenario_runs.city_release').warning(
            'Retained network census unavailable stage=%s round=%s reason=%s; owned release continues',
            stage, round_id, reason)
        marker = self._unavailable(stage, reason)
        return marker, marker

    @staticmethod
    def _unavailable(stage, reason):
        return dict(complete=False, unavailable=True, stage=stage, reason=reason,
                    observedAt=datetime.now(timezone.utc).isoformat())

    @staticmethod
    def run_demand_ids(snapshot):
        """Every demand of the run, fence demand first: started, unmet and never-started alike."""
        fence = snapshot.get('demandId')
        rows = (snapshot.get('startupReceipt') or {}).get('demands') or ()
        others = sorted({r['demandId'] for r in rows if r.get('demandId')} - {fence})
        return ([fence] if fence else []) + others

    async def end(self, round_id, *, principal_id, command_key, next_run_id=None):
        async with self._lock:
            handoff = await invoke(self.authority.begin_application_handoff, round_id,
                principal_id=principal_id, command_key=command_key, next_run_id=next_run_id)
            # The same end intent under a new key resumes the original handoff and its key.
            command_key = (handoff.get('identity') or {}).get('commandKey', command_key)
            if handoff['phase'] == 'complete':
                return handoff
            # Only this explicit invocation resumes paused work. No timer calls
            # this adapter. The app service reconciles its persisted commands.
            receipts = handoff['receipts']
            async def record(stage, receipt):
                await invoke(self.authority.record_application_handoff, round_id,
                    command_key=command_key, stage=stage, receipt=receipt)
                receipts[stage] = receipt
            try:
                if 'network-before' not in receipts:
                    await record('network-before', (await self._retained_network(round_id, 'network-before'))[1])
                snapshot = await invoke(self.authority.rounds.queries.control_snapshot)
                demand_ids = self.run_demand_ids(snapshot)
                if 'traffic-stopped' not in receipts:
                    stopped = await self.applications.stop_run(scenario_run_id=round_id,
                        demand_ids=demand_ids, operation_id=command_key)
                    await record('traffic-stopped', stopped)
                if 'save-input' not in receipts:
                    result = await invoke(self.result_reader, round_id)
                    await record('save-input', dict(results=result['results'], diagnostics=result['diagnostics'],
                                                   network_evidence=receipts['network-before']))
                if 'results-saved' not in receipts:
                    await record('results-saved', await invoke(self.applications.save_results,
                        scenario_run_id=round_id, **receipts['save-input']))
                if 'applications-cleaned' not in receipts:
                    # Stop is re-read on recovery; a past empty process list
                    # never authorizes deleting a newly acquired consumer.
                    await self.applications.stop_run(scenario_run_id=round_id,
                        demand_ids=demand_ids, operation_id=command_key)
                    await record('applications-cleaned', await invoke(self.applications.cleanup_run,
                        scenario_run_id=round_id, operation_id=command_key,
                        deadline_at=datetime.now(timezone.utc) + timedelta(minutes=3)))
                if 'network-after' not in receipts:
                    if receipts['network-before'].get('unavailable'):
                        after = self._unavailable('network-after', 'network-before-unavailable')  # nothing to compare
                    else:
                        after = (await self._retained_network(round_id, 'network-after'))[1]
                    if not after.get('unavailable') and any(
                            after[key] != receipts['network-before'][key] for key in ('nf', 'registrations', 'sessions')):
                        raise ApplicationError(409, 'SCENARIO_NETWORK_CONTINUITY_UNKNOWN',
                                               'Network state changed during application cleanup')
                    await record('network-after', after)
                # Old immutable receipts document what happened; they never
                # grant a later completion after a crash. Re-read every native
                # absence and retained network immediately before committing.
                capture_started = datetime.now(timezone.utc).isoformat()
                stopped = await self.applications.stop_run(scenario_run_id=round_id,
                    demand_ids=demand_ids, operation_id=command_key)
                if receipts['network-before'].get('unavailable') or receipts['network-after'].get('unavailable'):
                    network_proof = final_network = self._unavailable('network-final', 'network-evidence-unavailable')
                else:
                    network_proof, final_network = await self._retained_network(round_id, 'network-final')
                absent = await invoke(self.applications.verify_cleanup_run, scenario_run_id=round_id,
                    deadline_at=datetime.now(timezone.utc) + timedelta(seconds=30))
                if not final_network.get('unavailable') and any(final_network[key] != receipts['network-before'][key]
                       for key in ('nf', 'registrations', 'sessions')):
                    raise ApplicationError(409, 'SCENARIO_NETWORK_CONTINUITY_UNKNOWN',
                                           'Network state changed before final completion')
                completion = dict(scenarioRunId=round_id, commandKey=command_key,
                    captureStartedAt=capture_started, network=network_proof, applications=absent, traffic=stopped)
                return await invoke(self.authority.complete_application_handoff, round_id,
                                    command_key=command_key, completion_proof=completion)
            except Exception as exc:
                await invoke(self.authority.pause_application_handoff, round_id,
                    command_key=command_key, reason=type(exc).__name__)
                raise


class ScenarioDemandReleaseAdapter:
    def __init__(self, context, *, repository, authority, completion, policy):
        self.context = context
        self.repository = repository
        self.authority = authority
        self.completion = completion
        self.policy = policy
        self.tasks = {}
        self.closed = False

    async def release_demand(self, *, round_id, request_id, idempotency_key, switching):
        """Start/poll only; the scheduler holds admission, native I/O never does."""
        key = (round_id, request_id)
        task = self.tasks.get(key)
        if task is not None and task.done():
            # A transient reader failure must be recoverable on the next
            # scheduler poll. Durable native command identity owns replay.
            self.tasks.pop(key, None)
            result = task.result()
            if result is not None:
                return result
        if self.closed:
            return None
        if task is None or task.done():
            self.tasks[key] = asyncio.create_task(self._release(
                round_id, request_id, idempotency_key, switching))
        return None

    async def _release(self, round_id, request_id, key, switching):
        current = await invoke(self.context.round_ledger.queries.control_snapshot)
        if (current.get('roundId'), current.get('requestId'), current.get('allocationMode')) != (
                round_id, request_id, 'continuous'):
            raise AllocationConflict('release no longer owns the continuous round')
        allocation_id, demand_id = current['allocationId'], current['demandId']
        allocation = await invoke(self.repository.get_allocation, allocation_id)
        demand = await invoke(self.repository.get_demand, demand_id)
        if (allocation is None or demand is None or demand['allocation_id'] != allocation_id
                or demand['round_id'] != round_id):
            raise AllocationConflict('release allocation demand linkage changed')
        if not await self._restore_attached_policy(round_id, request_id, allocation['principal_id'], key):
            return None
        current = await self._begin_cleanup(current, key)
        # New cleanup has its own bounded authority. begin persists this once;
        # replay reads the original command/deadline rather than extending it.
        deadline = datetime.now(timezone.utc) + timedelta(seconds=300)
        command = await invoke(self.repository.begin_demand_release,
            principal_id=allocation['principal_id'], allocation_id=allocation_id,
            demand_id=demand_id, round_id=round_id, idempotency_key=key,
            expected_round_sequence=current['sequence'], deadline_at=deadline)
        args = dict(principal_id=allocation['principal_id'], allocation_id=allocation_id,
            demand_id=demand_id, round_id=round_id, operation_id=command['operation_id'],
            native_command_id=command['native_command_id'], round_command_id=command['round_command_id'],
            expected_allocation_revision=command['expected_allocation_revision'],
            expected_demand_revision=command['expected_demand_revision'],
            expected_round_sequence=command['expected_round_sequence'],
            deadline_at=iso_datetime(command['deadline_at']))
        result = await self.authority.release_city_demand(**args)
        # City release may be committed while the round acknowledgement is
        # pending. Only the existing consumer can confirm that durable handoff.
        await self.completion.consume_pending()
        if result is not None:
            return result
        return await self.authority.release_city_demand(**args)

    async def _begin_cleanup(self, original, key):
        """CAS the real fenced round; never alter a copy passed to native code."""
        current = await invoke(self.context.round_ledger.queries.control_snapshot)
        fields = ('roundId', 'requestId', 'allocationId', 'demandId', 'generation')
        if (current.get('allocationMode') != 'continuous'
                or any(current.get(name) != original.get(name) for name in fields)):
            raise AllocationConflict('cleanup no longer owns the original continuous round')
        markers = [action for action in current.get('actions', ())
                   if action.get('kind') == 'demand_traffic_drain_requested']
        if (len(markers) != 1 or markers[0].get('commandKey') != key
                or any(markers[0].get(name) != current.get(name)
                       for name in ('roundId', 'requestId', 'allocationId', 'demandId', 'generation'))):
            raise AllocationConflict('cleanup requires its original durable drain fence')
        if current['stage'] in {'cleaning', 'completed'}:
            return current
        changes = {'stage': 'cleaning', 'cleanupStatus': 'pending'}
        if current.get('executionOutcome') is None:
            changes['executionOutcome'] = 'cancelled'
        # Existing round transition validation and current-only sequence CAS
        # bind the mutation to the freshly checked exact native owner.
        return await invoke(self.context.round_ledger.commands.update,
            current['roundId'], current['sequence'], changes, current_only=True)

    async def _restore_attached_policy(self, round_id, request_id, principal_id, key):
        """The attached service owns policy restoration; the city owns UE drain."""
        service = self.context.intent_service
        repository = service.repository
        attached = await invoke(repository.active_scenario_attachment, round_id)
        if attached is None:
            return True
        if attached['owner'] != principal_id:
            raise AllocationConflict('attached policy principal changed')
        latest = await invoke(repository.latest_operation, attached['intent_id'], attached['owner'])
        if latest is not None and latest['kind'] == 'release':
            if latest['status'] in {'queued', 'running'}:
                return False
            if latest['status'] != 'completed':
                raise ApplicationError(409, 'SCENARIO_RELEASE_REQUIRES_RECOVERY',
                                       'Attached policy restoration requires recovery')
            # A completed operation must have committed detachment; otherwise
            # retain native resources instead of inferring claim absence.
            return await invoke(repository.active_scenario_attachment, round_id) is None
        await service.reconcile(attached['intent_id'], attached['owner'],
            key + ':policy:' + attached['intent_id'], release=True,
            expected_revision=latest['revision'] if latest else None)
        return False

    async def close(self):
        self.closed = True
        # Keep the OS writer fence until bounded in-flight release returns.
        if self.tasks:
            await asyncio.gather(*self.tasks.values(), return_exceptions=True)
