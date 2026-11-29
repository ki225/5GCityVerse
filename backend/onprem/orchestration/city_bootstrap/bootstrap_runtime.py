"""Formal resumable bootstrap with durable, first-attempt-only registration pacing."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceError, EvidenceIntegrityFault, EvidenceUnavailable, evidence_response

from backend.onprem.core.native_dispatch import NativeDispatchNotSent
import asyncio
import hashlib
import logging
import math
import subprocess
import time
import traceback
import threading
from backend.onprem.runtime.sources.observation_scope import DispatchObservation as _DispatchObservation
from backend.onprem.domain.city.bootstrap import BootstrapCommission
from backend.onprem.domain.evidence.bootstrap import (
    BootstrapCensus,
    BootstrapCurrentBasis,
    BootstrapInfrastructureProgress,
)
from backend.onprem.orchestration.census.bootstrap_evidence import BootstrapPorts
from backend.onprem.orchestration.city_bootstrap.registration_lifecycle import pending_ue_targets
from backend.onprem.domain.city.population import canonical
from backend.onprem.orchestration.city_bootstrap.registration_lifecycle import (
    _AdoptionObservation,
    _StatusScenarioOwner,
)
from backend.onprem.orchestration.city_bootstrap.registration_lifecycle import _BootstrapRegistrationBatchMixin
from backend.onprem.orchestration.city_bootstrap.registration_lifecycle import _BootstrapNativeDispatchMixin
from backend.onprem.orchestration.city_bootstrap.registration_lifecycle import _BootstrapStatusMixin

class CityBootstrap(
    _BootstrapRegistrationBatchMixin,
    _BootstrapNativeDispatchMixin,
    _BootstrapStatusMixin,
):
    def __init__(self, controller, *, commission=None, ports=None, repository=None, guard=None, clock=time.time,
                 sleep=asyncio.sleep, active_scenario=None):
        self.controller, self.commission, self.ports = controller, commission, ports
        self.repository, self.guard, self.clock = repository, guard, clock
        self.sleep = sleep
        self.active_scenario = active_scenario
        self.lock = asyncio.Lock()
        self._start_lock = asyncio.Lock()
        self._active_target = None
        self._dispatch_observation = None
        self._adoption_observation = None
        self.observation_scope = None  # Installed only by the formal read scheduler.
        self.registration_batch_adapter = None
        self.registration_batch_repository = None
        self._registration_batch_tasks = {}
        self._registration_admission_retries = {}  # operationId -> last transient admission failure (diagnostic only)
        self._registration_dispatch_changed = asyncio.Event()

    async def census(self, *, allow_infrastructure=False, deadline=None, coordination_budget=0,
                     before_capture=None):
        """One bounded re-read when the runtime changed under a read-only capture.

        Right after a backend start the CRI sandboxes can still be settling, so the first
        opening/closing runtime cuts differ. The observation has no side effects, so one
        fresh capture inside the caller's own deadline is safe; a second change still
        propagates and nothing is mutated or replayed.
        """
        from backend.onprem.runtime.sources.observation_scope import retry_unsettled_capture_async
        arguments = dict(allow_infrastructure=allow_infrastructure, deadline=deadline,
                         coordination_budget=coordination_budget, before_capture=before_capture)
        return await retry_unsettled_capture_async(
            lambda: self._census_once(**arguments), attempts=2, deadline=deadline,
            when=lambda: before_capture is None,
            on_retry=lambda: logging.getLogger(__name__).info(
                'Bootstrap census re-read after local runtime capture change'))

    async def _census_once(self, *, allow_infrastructure=False, deadline=None, coordination_budget=0,
                     before_capture=None):
        caller_started=time.monotonic()
        if callable(self.observation_scope):
            # A read-only queue/drain shares this observation's original outer
            # cutoff, never an infrastructure mutation budget or evidence TTL.
            budget = self.commission.observation_operation_timeout_ms / 1000
            cutoff, timeout = self._budget(budget + coordination_budget, deadline)
            queue_cutoff = min(cutoff, caller_started + coordination_budget) if coordination_budget else cutoff
            cancelled=threading.Event()
            try:
                return await asyncio.wait_for(asyncio.to_thread(self._queued_census,
                    allow_infrastructure=allow_infrastructure,deadline=cutoff,cancelled=cancelled,
                    caller_started=caller_started,queue_cutoff=queue_cutoff,before_capture=before_capture),timeout)
            except BaseException:
                cancelled.set()  # The real worker, never this waiter, releases its read slot.
                raise
            finally:
                logging.getLogger(__name__).info('Bootstrap census caller timing callerWallSeconds=%.6f',
                    time.monotonic()-caller_started)
        timeout = self.commission.observation_operation_timeout_ms / 1000
        cutoff, timeout = self._budget(timeout, deadline)
        def read():
            if before_capture is not None:
                before_capture()
            return self.ports.read_census(self.commission, deadline=cutoff)
        raw = await asyncio.wait_for(asyncio.to_thread(read), timeout)
        return self._classify_census(raw,allow_infrastructure=allow_infrastructure)

    def _queued_census(self,*,allow_infrastructure,deadline,cancelled,caller_started,queue_cutoff,
                       before_capture=None):
        began=time.monotonic();entered=None;active_end=None
        try:
            with self.observation_scope(deadline=deadline,
                    cancelled=lambda: cancelled.is_set() or (entered is None and time.monotonic() >= queue_cutoff)):
                entered=time.monotonic()
                cutoff,_=self._budget(self.commission.observation_operation_timeout_ms/1000,deadline)
                if cancelled.is_set():
                    raise TimeoutError('Observation operation cancelled before capture')
                if before_capture is not None:
                    before_capture()
                raw=self.ports.read_census(self.commission,deadline=cutoff)
                result=self._classify_census(raw,allow_infrastructure=allow_infrastructure)
                if time.monotonic()>=cutoff:
                    raise TimeoutError('Complete bootstrap observation phase deadline expired')
                return result
        finally:
            active_end=time.monotonic()
            logging.getLogger(__name__).info('Bootstrap census worker timing executorQueueSeconds=%.6f coordinationQueueSeconds=%.6f activeSeconds=%.6f workerWallSeconds=%.6f',
                began-caller_started,
                (entered if entered is not None else active_end)-began,
                active_end-entered if entered is not None else 0.,active_end-began)

    async def status(self):
        # An owned reconciliation already holds the native journal fence.
        # Polling its journals here can block the event loop that must release it.
        if self.lock.locked() or self._start_lock.locked():
            progress = dict(state='starting', stage='bootstrap', retryable=False,
                            gateReason='bootstrap-operation-in-progress',
                            aiAdjustmentEligible=False, applicationTrafficEligible=False)
            if self._active_target:
                kind, target = self._active_target
                progress.update(stage={'core': 'core', 'ran': 'gnb', 'ue': 'ue'}[kind],
                                message=f'正在佈建與核對 {target}')
            return progress
        def require_status_ownership():
            if self.active_scenario is not None:
                round_id = self.active_scenario()
                if round_id is not None:
                    raise _StatusScenarioOwner(round_id)

        diagnostic = {}
        try:
            await asyncio.to_thread(require_status_ownership)
            record = await asyncio.to_thread(self.repository.bootstrap_record)
            if record['phase'] == 'unbound' and record['binding'] is None:
                await asyncio.to_thread(self.preflight, read_only=True, infrastructure=True)
                return self._reconciliation_request('absent', 'await-initial-bootstrap')
            provisional = record['phase'] == 'infrastructure'
            await asyncio.to_thread(self.preflight, read_only=True, infrastructure=provisional)
            check = self.repository.check_bootstrap_infrastructure if provisional else self.repository.check_bootstrap
            revisions = await asyncio.to_thread(check, self.commission.binding, require_bound=True)
            pending_readback = getattr(self.ports.prepare_infrastructure, 'has_pending_readback', None)
            if callable(pending_readback) and await asyncio.to_thread(pending_readback, self.commission, record):
                return self._reconciliation_request('pending', 'await-owned-resource-readback')
            diagnostic = await asyncio.to_thread(self.decision_history)
            # An old GET may only obtain its foreground slot after scenario
            # planning completed. Recheck there before taking the host lock.
            census, states = await self.census(allow_infrastructure=True,
                                              before_capture=require_status_ownership)
            # A frozen submission can acquire the city while this GET is in
            # its census. Never publish its obsolete registration-only result.
            await asyncio.to_thread(require_status_ownership)
            await asyncio.to_thread(check, self.commission.binding, require_bound=True, expected_revisions=revisions)
            if provisional:
                return dict(self.paused_summary(census, states, 'native-adoption-pending'), **revisions,
                            subscriptionAdoption='pending', **diagnostic)
            if (callable(self.ports.dispatch_registration)
                    and (await asyncio.to_thread(self.repository.bootstrap_record))['schedule'].get('activeTarget')):
                return dict(self.paused_summary(census, states, 'unsettled-dispatch'), **revisions, **diagnostic)
            return dict(self.summary(census, states), **revisions, **diagnostic)
        except _StatusScenarioOwner as owner:
            result = self.blocked('The current scenario owns the city network resources')
            return dict(result, gateReason='scenario-owns-resources', activeScenarioId=owner.args[0])
        except (ValueError, EvidenceError, OSError, asyncio.TimeoutError) as error:
            logging.getLogger(__name__).warning('Bootstrap status blocked errorType=%s frames=%s',
                type(error).__name__, [(frame.filename, frame.name, frame.lineno)
                    for frame in traceback.extract_tb(error.__traceback__)])
            if isinstance(error, (EvidenceConflict, EvidenceIntegrityFault)):
                _, code, detail = evidence_response(error)
                return dict(self.blocked(detail), gateReason=code, **diagnostic)
            return dict(self.blocked('Compiled bootstrap prerequisites or fresh native evidence unavailable; no mutation performed'), **diagnostic)

    async def adopt_population(self, *, deadline=None, _observation=None):
        """Fresh native subscription proof; no cached bound flag authorizes a send."""
        if self.ports.bootstrap_phase == 'core-infrastructure':
            raise EvidenceConflict('Core infrastructure phase cannot adopt subscribers')
        if self.ports.adopt_population is not None:
            self.ports.validate(self.commission)
            if self.guard is None or self.guard():
                raise EvidenceUnavailable('Bootstrap ownership unavailable for adoption')
            if self.ports.ownership_guard(self.commission) is not None:
                raise EvidenceUnavailable('Bootstrap ownership evidence unavailable')
            # An exact already-bound bind is read-only. It does not need a
            # separate BEFORE census: its original revision/roster checks and
            # the fresh AFTER cut below remain mandatory. Cold binding still
            # changes authority and retains both native cuts.
            bound_record = self.repository.bootstrap_record()
            bound_revisions = None
            if bound_record['phase'] == 'bound':
                bound_revisions = self.repository.check_bootstrap(self.commission.binding,require_bound=True)
                if self.repository.bootstrap_record() != bound_record:
                    raise EvidenceUnavailable('Bound adoption authority changed before binding')
            elif _observation is None:
                before, _ = await self.census(allow_infrastructure=True, deadline=deadline)
            else:
                self._budget(self.commission.observation_operation_timeout_ms / 1000, deadline)
                if type(_observation) is not _AdoptionObservation:
                    raise EvidenceConflict('Exact same-pass adoption opening required')
                before, _ = _observation.take(self,self.repository.bootstrap_record())
            if bound_revisions is None and any(t.state != 'ready' for t in before.targets if t.kind != 'ran'):
                raise EvidenceUnavailable('Core prerequisites unavailable for native adoption')
            record = bound_record if bound_revisions is not None else self.repository.bootstrap_record()
            self.repository.bind_bootstrap_infrastructure(self.commission.binding,
                expected_revision=record['populationRevision'])
            if bound_revisions is not None and self.repository.bootstrap_record() != bound_record:
                raise EvidenceUnavailable('Bound adoption authority changed during binding')
            if bound_revisions is not None and _observation is not None:
                if type(_observation) is not _AdoptionObservation:
                    raise EvidenceConflict('Exact same-pass bound adoption observation required')
                census, _ = _observation.take(self, self.repository.bootstrap_record())
                self._budget(self.commission.observation_operation_timeout_ms / 1000, deadline)
                census, states = self._classify_census(census, allow_infrastructure=False)
            else:
                census, states = await self.census(allow_infrastructure=True, deadline=deadline)
            record = self.repository.bootstrap_record()
            if bound_revisions is not None:
                self.repository.check_bootstrap(self.commission.binding,require_bound=True,
                    expected_revisions=bound_revisions)
                if record != bound_record:
                    raise EvidenceUnavailable('Bound adoption authority changed during observation')
            if any(t.state != 'ready' for t in census.targets if t.kind != 'ran'):
                raise EvidenceUnavailable('Core prerequisites unavailable for native adoption')
            timeout = self.commission.observation_operation_timeout_ms / 1000
            cutoff, timeout = self._budget(timeout, deadline)
            run_identity = object()
            operation_id = self.commission.digest + ':adopt-population'
            basis = BootstrapCurrentBasis.create(operation_id=operation_id,commission=self.commission,
                census=census,run_identity=run_identity)
            basis_record = basis.to_record()
            try:
                version = self.repository.bootstrap_observe(self.commission.digest,self.summary(census,states),
                    current_basis=basis,expected_version=record['decisionVersion'],action=dict(kind='adopt-population'))
            except BaseException:
                basis.revoke()
                raise
            basis.bind_current_guard(lambda: self.repository.check_bootstrap_current_basis(self.commission.digest,
                operation_id=operation_id,expected_version=version,basis_record=basis_record))
            failure, outcome = None, 'unknown'
            try:
                await asyncio.wait_for(asyncio.to_thread(self.ports.adopt_population,
                    self.commission,deadline=cutoff,current_basis=basis,run_identity=run_identity),timeout)
                self.repository.check_bootstrap(self.commission.binding, require_bound=True)
                outcome = 'completed'
            except BaseException as error:
                failure = error
                raise
            finally:
                basis.revoke()
                try:
                    self.repository.bootstrap_finish_decision(self.commission.digest,operation_id=operation_id,
                        expected_version=version,basis_record=basis_record,outcome=outcome,
                        reason='native-subscription-adoption')
                except BaseException as archive_error:
                    if failure is None:
                        raise
                    logging.getLogger(__name__).error('Bootstrap adoption archive failed (%s), original failure retained (%s)',
                        type(archive_error).__name__,type(failure).__name__)

    def _registration_batch_finished(self, operation_id, task):
        self._registration_batch_tasks.pop(operation_id, None)
        self._wake_registration_dispatch()
        if not task.cancelled() and task.exception() is not None:
            logging.getLogger(__name__).error('UE registration batch interrupted (%s)',
                                              type(task.exception()).__name__)

    @staticmethod
    def _log_registration_timing(operation_id, phase, started, *, target=None, outcome='complete'):
        logging.getLogger(__name__).warning(
            'UE registration batch timing operationId=%s phase=%s target=%s outcome=%s elapsedMs=%.1f',
            operation_id, phase, target or '-', outcome, (time.monotonic() - started) * 1000)

    async def _run_registration_batch(self, operation_id, ue_ids, idempotency_key):
        repository = self.registration_batch_repository
        binding = None
        try:
            queued_at = time.monotonic()
            async with self.lock:
                self._log_registration_timing(operation_id, 'bootstrap-lock-wait', queued_at)
                receipt = await asyncio.to_thread(repository.registration_batch, operation_id)
                if receipt['status'] == 'admitting' and receipt.get('reasonCode') != 'registration_batch_dispatch_deferred':
                    try:
                        cutoff, _ = self._budget(self.commission.observation_operation_timeout_ms / 1000)
                        binding = await self._batch_call(operation_id, 'admission', self._admit_registration_batch,
                                                         operation_id, ue_ids, idempotency_key, cutoff)
                    except (EvidenceUnavailable, OSError, subprocess.TimeoutExpired) as error:
                        # Evidence not currently obtainable (census/journal fence timeout) is transient. Nothing was
                        # reserved, so the batch stays 'admitting' and the SAME key resumes it; a terminal rejection
                        # here would make this key, and the same payload under any other key, unusable (409).
                        previous = self._registration_admission_retries.get(operation_id, {})
                        self._registration_admission_retries[operation_id] = dict(
                            attempts=previous.get('attempts', 0) + 1, errorType=type(error).__name__,
                            reasonCode='registration_batch_admission_unavailable',
                            lastFailureAt=self.clock())
                        raise
            # The durable active batch blocks legacy bootstrap. Deployment
            # admission and dispatch still serialize their shared mutations.
            await self._dispatch_registration_batch(operation_id, binding)
        except (ValueError, EvidenceConflict, EvidenceIntegrityFault) as error:
            from backend.onprem.domain.intents.allocations import AllocationConflict
            if isinstance(error, AllocationConflict):
                error = EvidenceConflict('Registration batch ownership or reservation changed')
            elif isinstance(error, ValueError):
                error = EvidenceIntegrityFault('Invalid registration batch evidence')
            _, code, _ = evidence_response(error)
            await asyncio.to_thread(repository.reject_registration_batch, operation_id, code)
            self._registration_admission_retries.pop(operation_id, None)
        except (EvidenceUnavailable, OSError, subprocess.TimeoutExpired) as error:
            retry = self._registration_admission_retries.get(operation_id, {})
            logging.getLogger(__name__).warning(
                'UE registration batch stopped operationId=%s errorType=%s admissionAttempts=%s retryable=%s',
                operation_id, type(error).__name__, retry.get('attempts', 0), binding is None and bool(retry))
        finally:
            await self._close_registration_observation(binding)

    async def _create_registration_batch_target(self, operation_id, ue_id, claim, binding, deadline, **prepared):
        try:
            cutoff, _ = self._budget(self.commission.registration.control_timeout_ms / 1000, deadline)
            await self._batch_call(operation_id, 'create', self.registration_batch_adapter.dispatch,
                                   operation_id, ue_id, claim, target=ue_id, deadline=cutoff, binding=binding,
                                   **prepared)
        except NativeDispatchNotSent:
            # The adapter restored the unsent hold if its armed revision is still current.
            raise
        except (EvidenceUnavailable, OSError, subprocess.TimeoutExpired) as error:
            reason = type(error).__name__
            logging.getLogger(__name__).warning('UE batch native send requires readback (%s)', reason)
            return False
        # Try the first independent readback while later CREATEs are paced.
        # If the Pod is still materializing, the shared group handles evidence.
        try:
            await self._record_registration_deployment(operation_id, ue_id, deadline=cutoff)
        except (EvidenceUnavailable, OSError, subprocess.TimeoutExpired):
            pass
        return True

    @property
    def start_in_progress(self):
        return self._start_lock.locked()

    async def start(self, *, deadline=None, batch_handoff=False):
        if self._start_lock.locked():
            return await self.status(), 202
        async with self._start_lock:
            self._recover_failed_run = True
            try:
                return await self._start(deadline=deadline, batch_handoff=batch_handoff)
            finally:
                self._recover_failed_run = False

    async def _start(self, *, deadline=None, batch_handoff=False):
        """Advance first attempts only; uncertain dispatch is never replayed.

        Native adoption follows core readiness, not cold-start entry. Provisional
        infrastructure binding never authorizes a RAN/UE send or full readiness.
        """
        automatic = False
        invocation, infrastructure_progress = object(), None
        previous = None
        unchanged_since = self.clock()
        while True:
            result, code = await self._reconcile_pass(automatic=automatic, deadline=deadline,
                infrastructure_progress=infrastructure_progress,invocation=invocation,
                _defer_partial_report=True, batch_handoff=batch_handoff)
            next_progress = result.pop('_infrastructureProgress',None)
            infrastructure_progress = (next_progress.bind_invocation(invocation)
                if type(next_progress) is BootstrapInfrastructureProgress else None)
            if code != 202 or result.get('scheduleState') == 'paused':
                return result, code
            progress = (result.get('registeredUes'), tuple((t['targetId'], t['state'])
                for t in result.get('targets', ())), tuple((u['ueId'],u['state']) for u in result.get('perUe',())),
                (infrastructure_progress.operation_id,infrastructure_progress.new_child_id,
                    infrastructure_progress.committed) if infrastructure_progress is not None else None)
            if progress != previous:
                previous, unchanged_since = progress, self.clock()
            wait_budget = (self.commission.registration.control_timeout_ms if self.commission.registration
                           else self.commission.observation_operation_timeout_ms) / 1000
            if self.clock() - unchanged_since >= wait_budget:
                result = dict(result, scheduleState='paused', scheduleReason='readback-timeout')
                self.repository.bootstrap_observe(self.commission.digest, result)
                return result, 202
            if infrastructure_progress is None:
                await self.sleep(self.commission.policy.batch_interval_seconds)
            automatic = True

    async def _reconcile_pass(self, *, automatic, deadline=None, infrastructure_progress=None, invocation=None,
                              _defer_partial_report=False, batch_handoff=False):
        """One fenced pass; automatic continuation never retries an earlier command."""
        async with self.lock:
            if (self.registration_batch_repository is not None
                    and await asyncio.to_thread(self.registration_batch_repository.registration_batch_blocks_legacy,
                                                self.commission.digest)):
                return self.blocked('A registration batch still owns resident dispatch'), 409
            observation_stage = 'continuation'
            try:
                if deadline is not None and (type(deadline) not in (int, float)
                        or not math.isfinite(deadline) or deadline <= time.monotonic()):
                    raise EvidenceUnavailable('Inherited bootstrap deadline expired or invalid')
                # Only the first explicitly requested pass may transition a
                # mismatched active binding. Reads and automatic pacing cannot.
                if not automatic and type(self.commission) is BootstrapCommission and type(self.ports) is BootstrapPorts:
                    binding = self.repository.bootstrap_record()['binding']
                    needs_transition = binding is not None and canonical(binding) != canonical(self.commission.binding)
                    if needs_transition or (binding is not None and callable(self.ports.continue_infrastructure)):
                        self.ports.validate(self.commission)
                        if not callable(self.ports.continue_infrastructure) or self.guard is None or self.guard():
                            raise EvidenceConflict('Explicit infrastructure continuation authority required')
                        # Maintenance is an operation with multiple independently
                        # bounded observations, not one observation's deadline.
                        timeout = self.ports.infrastructure_resource_timeout_ms / 1000
                        cutoff = time.monotonic() + timeout
                        if deadline is not None:
                            cutoff = min(cutoff, deadline)
                        timeout = cutoff - time.monotonic()
                        if timeout <= 0:
                            raise EvidenceUnavailable('Infrastructure continuation deadline expired')
                        await asyncio.wait_for(asyncio.to_thread(self.ports.continue_infrastructure,
                            self.commission, deadline=cutoff), timeout)
                    elif binding is not None:
                        reconcile = getattr(self.ports.prepare_infrastructure, 'reconcile_pending', None)
                        if callable(reconcile):
                            self.ports.validate(self.commission)
                            if self.guard is None or self.guard():
                                raise EvidenceConflict('Explicit infrastructure reconciliation authority required')
                            cutoff = time.monotonic() + self.ports.infrastructure_resource_timeout_ms / 1000
                            if deadline is not None:
                                cutoff = min(cutoff, deadline)
                            timeout = cutoff - time.monotonic()
                            if timeout <= 0:
                                raise EvidenceUnavailable('Infrastructure reconciliation deadline expired')
                            await asyncio.wait_for(asyncio.to_thread(reconcile,
                                self.commission, deadline=cutoff), timeout)
                observation_stage = 'artifact-preflight'
                self.preflight(infrastructure=True)
                if not automatic:
                    pending = self.repository.bootstrap_record()
                    if pending['currentBasis'] is not None:
                        # An explicit new run never restores a saved capability.
                        # Close only the exact version read here; native holds,
                        # commands and pacing remain unchanged on uncertainty.
                        self.repository.bootstrap_finish_decision(self.commission.digest,
                            operation_id=pending['currentBasis']['operationId'],
                            expected_version=pending['decisionVersion'],basis_record=pending['currentBasis'],
                            outcome='unknown',reason='new-run-requires-native-observation')
                core_only = self.ports.bootstrap_phase == 'core-infrastructure'
                # A first provisional bind may require one new closing cut.
                # Both observations share this original interval; binding must
                # not turn the earlier unbound facts into current authority.
                opening_deadline, _ = self._budget(self.commission.observation_operation_timeout_ms / 1000, deadline)
                observation_stage = 'opening-census'
                queue_budget = (self.commission.observation_operation_timeout_ms / 1000
                                if deadline is None and not automatic
                                and self.observation_scope is not None else 0)
                if queue_budget:
                    census, states = await self.census(allow_infrastructure=True, coordination_budget=queue_budget)
                    # The returned cut has already been classified and the active
                    # worker still used the original per-capture budget.
                    opening_deadline, _ = self._budget(self.commission.observation_operation_timeout_ms / 1000, deadline)
                else:
                    census, states = await self.census(allow_infrastructure=True, deadline=opening_deadline)
                observation_stage = 'resident-reconciliation'
                record = self.repository.bootstrap_record()
                # A fully ready opening cut can publish a bound roster within
                # this pass. No scheduling, pacing or native writes have run.
                if (record['phase'] == 'bound' and record['schedule'].get('activeTarget') is None
                        and census.source_cut_json and self.summary(census, states)['state'] == 'ready'
                        and not any(command.get('replacementComplete') is False
                                    for command in record['commands'].values())):
                    revisions = self.repository.check_bootstrap(self.commission.binding, require_bound=True)
                    if self.ports.adopt_population is not None:
                        opening = _AdoptionObservation(self, census, states, record)
                        self._adoption_observation = opening
                        observation_stage = 'bound-adoption'
                        try:
                            await self.adopt_population(deadline=opening_deadline, _observation=opening)
                        finally:
                            opening.close()
                            self._adoption_observation = None
                    census, states = self._classify_census(census, allow_infrastructure=False)
                    result = dict(self.summary(census, states), **revisions)
                    if result['state'] != 'ready':
                        raise EvidenceUnavailable('Same-pass bootstrap readiness expired')
                    self.repository.check_bootstrap(self.commission.binding, require_bound=True,
                                                    expected_revisions=revisions)
                    self.repository.bootstrap_observe(self.commission.digest, result)
                    self.repository.check_bootstrap(self.commission.binding, require_bound=True,
                                                    expected_revisions=revisions)
                    return result, 200
                if (not core_only and self.ports.adopt_population is not None
                        and all(t.state == 'ready' for t in census.targets if t.kind != 'ran')):
                    if record['phase'] == 'bound':
                        # This exact roster/binding check permits scheduling,
                        # never a send. Each non-core dispatch still adopts from
                        # fresh native proof AFTER pacing, and final readiness
                        # still performs the complete census/adoption below.
                        self.repository.check_bootstrap(self.commission.binding,require_bound=True)
                    else:
                        opening = (_AdoptionObservation(self,census,states,record)
                                   if type(census) is BootstrapCensus and census.source_cut_json else None)
                        if opening is None:
                            await self.adopt_population(deadline=deadline)
                        else:
                            self._adoption_observation = opening
                            try:
                                await self.adopt_population(deadline=deadline,_observation=opening)
                            finally:
                                opening.close()
                                self._adoption_observation = None
                        census, states = await self.census(allow_infrastructure=True, deadline=deadline)
                        record = self.repository.bootstrap_record()
                infrastructure_only = census.infrastructure_evidence is not None
                if infrastructure_only and any(key.startswith('ue:') for key in record['commands']):
                    raise EvidenceIntegrityFault('Prior UE dispatch requires full protocol reconciliation')
                active = record['schedule'].get('activeTarget')
                if core_only and (active or any(key.startswith(('ue:', 'ran:')) for key in record['commands'])):
                    raise EvidenceConflict('Core phase cannot resume prior RAN or UE work')
                recover = self.ports.recover_registration
                if (not core_only and not infrastructure_only and callable(recover)
                        and (not automatic or getattr(self,'_recover_failed_run',False))
                        and all(t.state == 'ready' for t in census.targets)
                        and not any(state == 'unknown' for state in states.values())):
                    candidates = [b.ue_id for b in self.commission.bindings if states[b.ue_id] == 'failed'
                        or (record['commands'].get('ue:'+b.ue_id,{}).get('replacementFromUid')
                            and record['commands']['ue:'+b.ue_id].get('replacementComplete') is False)]
                    if active and active[3:] in candidates:
                        candidates.remove(active[3:]); candidates.insert(0,active[3:])
                    if candidates:
                        if active and active[3:] not in candidates:
                            return self.paused_summary(census,states,'unsettled-dispatch'),202
                        others_pending = sum(s == 'pending' for u,s in states.items() if u != candidates[0])
                        if others_pending >= self.commission.policy.max_pending:
                            return dict(self.summary(census,states),scheduleState='waiting',
                                        scheduleReason='resident-replacement-await-registration'),202
                        delay = (self.repository.bootstrap_pacing_delay(record['schedule'],now=self.clock())
                                 if not active else 0)
                        if delay and not active:
                            await self.sleep(delay)
                        opening = (_DispatchObservation(self,census,states,record,
                            target=candidates[0],kind='ue-replacement') if census.source_cut_json else None)
                        self._dispatch_observation=opening
                        try:
                            arguments=dict(deadline=deadline)
                            if opening is not None:
                                arguments['_observation']=opening
                            # Recovery contains separate observations and native
                            # child operations, not one infrastructure child.
                            recovered = await asyncio.to_thread(recover,self.commission,candidates[0],**arguments)
                        finally:
                            if opening is not None:
                                opening.close()
                            self._dispatch_observation=None
                        from backend.onprem.runtime.sources.observation_scope import retry_unsettled_capture_async
                        cutoff, _ = self._budget(self.commission.observation_operation_timeout_ms / 1000, deadline)
                        census, states = await retry_unsettled_capture_async(
                            lambda: self.census(deadline=cutoff), attempts=2, deadline=cutoff,
                            when=lambda: bool(recovered))
                        return (dict(self.summary(census,states),scheduleState='recovering',
                                     scheduleReason='resident-replacement-readback') if recovered else
                                self.paused_summary(census,states,'resident-replacement-unresolved')),202
                if active:
                    if (callable(self.ports.dispatch_registration)
                            or states.get(active.removeprefix('ue:')) != 'registered'):
                        reconcile = self.ports.reconcile_registration
                        cutoff, _ = self._budget(self.commission.observation_operation_timeout_ms / 1000, deadline)
                        if automatic or not callable(reconcile) or await asyncio.to_thread(
                                reconcile, self.commission, active.removeprefix('ue:'),
                                deadline=cutoff) is not True:
                            return self.paused_summary(census, states, 'unsettled-dispatch'), 202
                        if self.repository.bootstrap_record()['schedule'].get('activeTarget') is not None:
                            raise EvidenceUnavailable('Resident reconciliation did not settle the exact send slot')
                        census, states = await self.census(deadline=deadline)
                    else:
                        self.settle_dispatch(active, record['commands'][active]['operationId'])
                    record = self.repository.bootstrap_record()
                provisional = (core_only or self.ports.adopt_population is not None) and record['phase'] != 'bound'
                first_provisional_binding = provisional and record['binding'] is None
                bind = self.repository.bind_bootstrap_infrastructure if provisional else self.repository.bind_bootstrap
                bind(self.commission.binding, expected_revision=record['populationRevision'])
                if first_provisional_binding:
                    bound = self.repository.bootstrap_record()
                    census, states = await self.census(allow_infrastructure=True, deadline=opening_deadline)
                    if self.repository.bootstrap_record() != bound:
                        raise EvidenceUnavailable('Provisional bootstrap binding changed during recapture')
                    infrastructure_only = census.infrastructure_evidence is not None
                self.repository.bootstrap_observe(self.commission.digest, self.summary(census, states))
                record = self.repository.bootstrap_record()
                if ((not infrastructure_only and any(state in {'unknown', 'failed'} for state in states.values()))
                        or any(t.state in {'unknown', 'failed'} for t in census.targets)
                        or any(key.startswith('ue:') and command['state'] in {'prepared', 'dispatch-unknown'}
                               and states.get(key[3:]) not in {'registered', 'pending'}
                               for key, command in record['commands'].items())):
                    result = dict(self.summary(census, states), scheduleState='paused',
                                  scheduleReason='failed-or-unknown-evidence')
                    self.repository.bootstrap_observe(self.commission.digest, result)
                    return result, 202
                if any(command['state'] == 'not-sent' for command in record['commands'].values()) and automatic:
                    return dict(self.summary(census, states), scheduleState='paused',
                                scheduleReason='explicit-retry-required'), 202
                core = [t for t in census.targets if t.kind != 'ran']
                ran = [t for t in census.targets if t.kind == 'ran']
                resume_parent = None
                if automatic and infrastructure_progress is not None:
                    progress = infrastructure_progress
                    verifier = getattr(self.ports.prepare_infrastructure,'verify_progress',None)
                    if (type(progress) is not BootstrapInfrastructureProgress or invocation is None
                            or progress._invocation is not invocation or not callable(verifier)):
                        raise EvidenceConflict('Same invocation infrastructure progress required')
                    candidates=[t for t in census.targets if t.target_id==progress.target_id
                        and ('ran' if t.kind=='ran' else 'core')==progress.kind]
                    if (len(candidates)!=1 or candidates[0].state not in {'absent','pending'}
                            or candidates[0].state=='pending' and not candidates[0].resumable
                            or not census.dependencies_ready(progress.target_id)):
                        raise EvidenceUnavailable('Fresh infrastructure continuation prerequisites changed')
                    timeout=opening_deadline-time.monotonic()
                    if timeout<=0:raise EvidenceUnavailable('Infrastructure progress observation deadline expired')
                    verified=await asyncio.wait_for(asyncio.to_thread(verifier,self.commission,progress,
                        census=census,deadline=opening_deadline),timeout)
                    if verified is not None:raise EvidenceIntegrityFault('Infrastructure progress verifier must reject by exception')
                    resume_parent=progress.kind+':'+progress.target_id
                def eligible_target(target, kind):
                    return census.dependencies_ready(target.target_id) and (target.state == 'absent'
                        or ((not automatic or resume_parent==kind+':'+target.target_id)
                            and target.state == 'pending' and target.resumable
                            and record['commands'].get(kind + ':' + target.target_id, {}).get('state') == 'prepared'))
                if any(t.state != 'ready' for t in core):
                    targets = [(t.target_id, 'core') for t in core if eligible_target(t, 'core')]
                elif core_only:
                    targets = []
                elif any(t.state != 'ready' for t in ran):
                    targets = [(t.target_id, 'ran') for t in ran if eligible_target(t, 'ran')]
                elif not infrastructure_only:
                    targets = [(b.ue_id, 'ue') for b in self.commission.bindings if states[b.ue_id] == 'absent']
                else:
                    targets = []  # Physical readiness is never a UE registration grant.
                targets = [(t, k) for t, k in targets if not record['commands'].get(k + ':' + t)
                           or ((not automatic or resume_parent==k+':'+t) and k != 'ue'
                               and record['commands'][k + ':' + t]['state'] == 'prepared')
                           or (not automatic and record['commands'][k + ':' + t]['state'] == 'not-sent'
                               and record['commands'][k + ':' + t]['attempt'] < self.commission.policy.max_attempts_per_target)]
                if resume_parent is not None:
                    targets=[(t,k) for t,k in targets if k+':'+t==resume_parent]
                if batch_handoff and targets and targets[0][1] == 'ue':
                    # Admission rechecks native evidence and capacity for each selected batch.
                    # Never transfer an earlier legacy command to a different dispatch owner.
                    if any('ue:' + target in record['commands'] for target, _ in targets):
                        return self.paused_summary(census, states, 'explicit-retry-required'), 202
                    self.repository.check_bootstrap(self.commission.binding, require_bound=True)
                    return dict(self.summary(census, states), scheduleState='paused',
                                scheduleReason='registration-batch-ready',
                                batchUeIds=[target for target, _ in targets]), 202
                limit = (self.commission.policy.launch_burst if infrastructure_only else
                    min(self.commission.policy.launch_burst,
                        self.commission.policy.max_pending - len(pending_ue_targets(states, record['commands']))))
                outgoing_progress = None
                for index, (target, kind) in enumerate(targets[:max(0, limit)]):
                    # Only the first core send has no intervening adoption or
                    # child mutation. Later sends must acquire a new complete cut.
                    cut = (_DispatchObservation(self,census,states,record,target=target,kind=kind)
                           if index == 0 and kind == 'core' and type(census) is BootstrapCensus
                           and census.source_cut_json else None)
                    if cut is None:
                        sent_progress=await self.dispatch(target, kind, record, deadline=deadline)
                    else:
                        self._dispatch_observation = cut
                        try:
                            sent_progress=await self.dispatch(target,kind,record,deadline=deadline,_observation=cut)
                        finally:
                            cut.close()
                            self._dispatch_observation = None
                    record = self.repository.bootstrap_record()
                    if type(sent_progress) is BootstrapInfrastructureProgress:
                        if infrastructure_progress is not None:
                            old_pins={pin[0]:pin for pin in infrastructure_progress.committed}
                            new_pins={pin[0]:pin for pin in sent_progress.committed}
                            if (sent_progress.operation_id!=infrastructure_progress.operation_id
                                    or any(new_pins.get(key)!=pin for key,pin in old_pins.items())
                                    or set(new_pins)-set(old_pins)!={sent_progress.new_child_id}):
                                raise EvidenceUnavailable('Infrastructure slice has no exact new committed progress')
                        outgoing_progress=sent_progress
                        break  # Next child needs the next complete observed pass.
                check = self.repository.check_bootstrap_infrastructure if provisional else self.repository.check_bootstrap
                revisions = check(self.commission.binding, require_bound=True)
                if outgoing_progress is not None and invocation is not None and _defer_partial_report:
                    # _start consumes this internal frontier immediately. Its next pass
                    # opens a new full census and verifies the exact committed child.
                    return {'_infrastructureProgress': outgoing_progress}, 202
                observation_stage = 'closing-census'
                census, states = await self.census(allow_infrastructure=True, deadline=deadline)
                observation_stage = 'final-adoption'
                check(self.commission.binding, require_bound=True, expected_revisions=revisions)
                if self.summary(census, states)['state'] == 'ready':
                    await self.adopt_population(deadline=deadline)
                    self.repository.check_bootstrap(self.commission.binding, require_bound=True,
                                                    expected_revisions=revisions)
                result = dict(self.summary(census, states), **revisions)
                if provisional:
                    result = dict(self.paused_summary(census, states, 'native-adoption-pending'), **revisions,
                                  subscriptionAdoption='pending')
                    # Core progress may continue automatically; only UE work is gated.
                    result.pop('scheduleState', None)
                    result.pop('scheduleReason', None)
                if core_only and all(t.state == 'ready' for t in census.targets if t.kind != 'ran'):
                    result.update(scheduleState='paused', scheduleReason='core-infrastructure-complete',
                                  subscriptionAdoption='not-authorized')
                self.repository.bootstrap_observe(self.commission.digest, result)
                # Stored observations are historical diagnostics, not current
                # readiness. Fence publication too if adoption changes on save.
                check(self.commission.binding, require_bound=True, expected_revisions=revisions)
                if outgoing_progress is not None:
                    result['_infrastructureProgress']=outgoing_progress
                return result, 200 if result['state'] == 'ready' else 202
            except (ValueError, EvidenceError, OSError, asyncio.TimeoutError, subprocess.TimeoutExpired) as error:
                # Never emit exception values, command input or frame locals:
                # source provenance and the failing guard location are enough.
                logging.getLogger(__name__).warning('Bootstrap reconcile blocked errorType=%s frames=%s',
                    type(error).__name__, [(frame.filename, frame.name, frame.lineno)
                        for frame in traceback.extract_tb(error.__traceback__)])
                result = self.blocked('Bootstrap paused; retained prior resources and journal; reconcile missing evidence')
                if isinstance(error, (TimeoutError, subprocess.TimeoutExpired)):
                    result['diagnostic'] = {'stage': observation_stage, 'code': 'observation_timeout'}
                from backend.onprem.core.errors import BootstrapRecoveryBlocked, BootstrapRecoveryExhausted
                from backend.onprem.orchestration.city_bootstrap.infrastructure_capture import NativeSubscriptionProofUnavailable
                if type(error) is NativeSubscriptionProofUnavailable:
                    result['diagnostic'] = {'stage': observation_stage, 'code': 'subscription_evidence_unavailable',
                                            'source': error.source}
                if isinstance(error, (BootstrapRecoveryBlocked, BootstrapRecoveryExhausted)):
                    result.update(gateReason=error.reason_code,reasonCode=error.reason_code,
                        diagnostic=dict(error.safe_diagnostic),
                        message='Resident recovery paused: target attempt limit reached; no native mutation performed'
                            if error.reason_code=='bootstrap.resident_recovery_attempt_limit_exhausted'
                            else 'Resident recovery paused: target is not confirmed failed; no native mutation performed')
                if self.repository is not None:
                    old = self.repository.bootstrap_record().get('lastObservation')
                    if old:
                        result['historicalObservation'] = old
                        result['historicalObservationIsCurrent'] = False
                if isinstance(error, EvidenceError):
                    status, code, detail = evidence_response(error)
                    return dict(result, error=code, detail=detail), status
                return result, 409

    async def dispatch(self, target, kind, record, *, deadline=None, _observation=None):
        # The token and live basis never survive this invocation. Persistent
        # current/history records cannot be deserialized back into this scope.
        run_identity, decision = object(), {}
        failure = None
        self._active_target = (kind, target)
        try:
            await self._dispatch(target,kind,record,deadline=deadline,
                run_identity=run_identity,decision=decision,_observation=_observation)
            return decision.get('infrastructureProgress')
        except BaseException as error:
            failure = error
            raise
        finally:
            self._active_target = None
            if decision:
                decision['basis'].revoke()
                try:
                    command = self.repository.bootstrap_record()['commands'].get(kind+':'+target,{})
                    state = command.get('state') if command.get('operationId') == decision['operationId'] else 'unknown'
                    outcome = ('cancelled' if isinstance(failure,asyncio.CancelledError) else
                        {'ready':'completed','completed':'completed','installed':'completed',
                         'failed':'failed','not-sent':'not-sent'}.get(state,'unknown'))
                    receipt_ref = lambda value: 'sha256:' + hashlib.sha256(canonical(value).encode()).hexdigest()
                    result = dict(operationId=decision['operationId'],commandKey=kind+':'+target,
                        parentOperationId=command.get('operationId',''),parentState=state,
                        parentReceiptRef=receipt_ref(command),verified=False)
                    child = decision.get('childReceipt')
                    if (type(child) is dict and child.get('operation_id') == decision['operationId']
                            and type(child.get('id')) is str and type(child.get('status')) is str):
                        result.update(childClaimId=child['id'],childState=child['status'],
                            childReceiptRef=receipt_ref(child),
                            verified=outcome == 'completed' and child['status'] == 'committed')
                    elif (type(child) is dict and child.get('operation_id') == decision['operationId']
                            and child.get('status') in {'children-committed','children-progress'}
                            and type(child.get('evidence_ref')) is str):
                        result.update(childState=child['status'],childReceiptRef=child['evidence_ref'])
                    summary = dict(self.repository.bootstrap_record().get('lastObservation') or {},decisionResult=result)
                    self.repository.bootstrap_finish_decision(self.commission.digest,
                        operation_id=decision['operationId'],expected_version=decision['version'],
                        basis_record=decision['record'],outcome=outcome,summary=summary)
                except Exception as archive_error:
                    if failure is None:
                        raise
                    # A stale worker must neither overwrite a replacement nor
                    # hide the original prepare/cancellation failure.
                    logging.getLogger(__name__).warning('Bootstrap decision archive rejected errorType=%s originalType=%s',
                        type(archive_error).__name__,type(failure).__name__)
