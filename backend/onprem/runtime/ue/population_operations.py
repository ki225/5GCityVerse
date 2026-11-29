"""Maintain the UE controller's population and owned-stop state."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from backend.onprem.runtime.teardown.recovery import RecoveryKind
from backend.onprem.runtime.scenarios.engine import run_blocking
from backend.onprem.core.settings import SLICES
import asyncio
import time


class _UeOwnedStopMixin:
    def _owned_native_guard(self):
        return self.mutation_authority.guard()

    def _owned_native_call(self, callback, *args):
        with self.mutation_authority.enter():
            return callback(*args)

    async def _owned_native_async(self, callback, *args):
        # The common runner drains the physical worker before ownership is released.
        return await run_blocking(self._owned_native_call, callback, *args)

    async def prepare_unestablished_compensation(self, resources, snapshot, *, execute=None):
        """Private exact-owned process compensation, never public mutation authority."""
        from backend.onprem.runtime.teardown.pre_session_compensation import UnestablishedCompensation
        from backend.onprem.runtime.teardown.recovery import read_journal as read_record
        async with self._lock:
            self._assert_startup_not_quarantined()
            factory = resources.owned_native_teardown_factory
            if not callable(factory):
                return None
            with self.store.connect() as db:
                record = read_record(db, kind=RecoveryKind.UNESTABLISHED)
            current = self.store.current()
            if not record or record.get('binding', {}).get('round_id') != snapshot.get('roundId'):
                if (not current or current['generation'] != snapshot.get('generation')
                        or current.get('lastEstablishedAt') or snapshot.get('perUe') != []
                        or snapshot.get('connectivityEvidence') is not None):
                    return None
                pods = await asyncio.to_thread(self.driver.read_pods)
                cohort = [p for p in pods.get('items', []) if p.get('metadata', {}).get('labels', {}).get(
                    'cityverse.io/managed-by') == 'onprem-ue-controller']
                if not cohort or any(p.get('status', {}).get('phase') != 'Running' for p in cohort):
                    return None
            adapter = await self._owned_native_async(factory, snapshot, self._owned_native_guard)
            if adapter.source.driver is not self.driver:
                raise EvidenceIntegrityFault('Compensation requires existing sole native driver')
            command = UnestablishedCompensation(resources, adapter, snapshot)
            if execute is None:
                await self._owned_native_async(command.inspect)
                return True
            lease, permit, guard = execute
            guard()
            return await self._owned_native_async(command.compensate, lease, permit, guard)

    async def prepare_unstarted_cancel(self, resources, snapshot, *, execute=None):
        """Private formal cancellation shares the sole writer and pinned source factory."""
        from backend.onprem.runtime.teardown.pre_session_compensation import UnstartedCancellation
        from backend.onprem.runtime.teardown.recovery import read_journal as read_record
        async with self._lock:
            self._assert_startup_not_quarantined()
            factory = resources.owned_native_teardown_factory
            if not callable(factory):
                return None
            # Do not redirect ordinary running/V2 stop into cancellation. A
            # pending durable intent always remains fenced, including restart.
            with self.store.connect() as db:
                record = read_record(db, kind=RecoveryKind.UNSTARTED)
            generation = self.store.current()
            if (record is None or record.get('binding', {}).get('round_id') != snapshot.get('roundId')):
                if not generation or generation['generation'] != snapshot.get('generation'):
                    return None
                pods = await asyncio.to_thread(self.driver.read_pods)
                cohort = [p for p in pods.get('items', []) if p.get('metadata', {}).get('labels', {}).get(
                    'cityverse.io/managed-by') == 'onprem-ue-controller']
                if not cohort or any(p.get('status', {}).get('phase') != 'Pending' for p in cohort):
                    return None
            adapter = await self._owned_native_async(factory, snapshot, self._owned_native_guard)
            if adapter.source.driver is not self.driver:
                raise EvidenceIntegrityFault('Unstarted cancel must use the existing sole native driver')
            cancellation = UnstartedCancellation(resources, adapter, snapshot)
            if execute is None:
                await self._owned_native_async(cancellation.inspect)
                return True
            lease, permit, guard = execute
            guard()
            return await self._owned_native_async(cancellation.cancel, lease, permit, guard)

    async def request_owned_native_stop(self,snapshot,lease,permit,*,admission_guard,factory):
        """Healthy ordinary stop with a pre-NAS baseline and atomic typed zero receipt."""
        from backend.onprem.runtime.ue.allocations import OwnedNormalStopRepository
        async with self._lock:
            self._assert_startup_not_quarantined()
            admission_guard()
            adapter=await self._owned_native_async(factory,snapshot,self._owned_native_guard)
            if adapter.source.driver is not self.driver:
                raise EvidenceIntegrityFault('Native teardown must use the existing sole UE driver')
            baseline=await self._owned_native_async(adapter.prepare_drain_baseline,snapshot)
            if baseline.lease!=lease.to_dict() or baseline.permit['release_operation_id']!=permit.release_operation_id:
                raise EvidenceConflict('Native baseline does not own the requested formal stop')
            journal=OwnedNormalStopRepository(self.store)
            receipt=journal.replay(baseline)
            if receipt is None:
                diagnostic={}
                blocker=self.mutation_blocker(dict.fromkeys(SLICES,0),diagnostic=diagnostic)
                if blocker:
                    failure=EvidenceUnavailable(blocker);failure.nativeRequestDiagnostic=diagnostic
                    raise failure
                permit.validate(lease,time.time())
                admission_guard()
                result,receipt=journal.stop(baseline)
                self.verifier.reset()
            else:result=journal.validate(receipt)['result']
            await self._owned_native_async(adapter.bind_stop_receipt,receipt)
            self._owned_native_adapter=adapter
            self.driver.owned_native_teardown=self._retire_owned_native
            self.driver.owned_native_nas=self._owned_native_nas
            self.driver.owned_native_nas_ack=adapter.acknowledge_nas
            return result

    def _owned_native_nas(self,pod,dispatch):
        with self._owned_native_guard():
            if self._owned_native_adapter is None:raise EvidenceUnavailable('Native NAS baseline unavailable')
            return self._owned_native_adapter.nas_shutdown(pod,dispatch)

    def _retire_owned_native(self):
        if self._owned_native_adapter is None:
            raise EvidenceUnavailable('Durable native teardown adapter is not hydrated')
        with self._owned_native_guard():
            results=self._owned_native_adapter.retire()
            if not results or any(r.get('core_contexts_gone') is not True for r in results):
                raise EvidenceUnavailable('Owned native core teardown awaits independently verified absence')
            return results

    def _hydrate_owned_native(self,current):
        # Reconstruct only the persisted baseline/stop pair after restart.
        from backend.onprem.runtime.ue.allocations import OwnedNormalStopRepository
        stop_journal=OwnedNormalStopRepository(self.store)
        receipt=stop_journal.read()
        if receipt is not None and current['generation']==receipt.zero_generation and stop_journal.active():
            if self._owned_native_adapter is None:
                if not callable(self._owned_native_factory):
                    raise EvidenceIntegrityFault('Owned native teardown restart factory is unavailable')
                snapshot=self._owned_native_snapshot_reader()
                self._owned_native_adapter=self._owned_native_factory(snapshot,self._owned_native_guard)
                baseline=self._owned_native_adapter.prepare_drain_baseline()
                if baseline!=receipt.baseline:
                    raise EvidenceConflict('Restarted native teardown baseline changed')
            self._owned_native_adapter.bind_stop_receipt(receipt)
            self.driver.owned_native_teardown=self._retire_owned_native
            self.driver.owned_native_nas=self._owned_native_nas
            self.driver.owned_native_nas_ack=self._owned_native_adapter.acknowledge_nas
        else:
            self._owned_native_adapter=None
            self.driver.owned_native_teardown=None
            self.driver.owned_native_nas=None
            self.driver.owned_native_nas_ack=None
        return receipt if self._owned_native_adapter is not None else None

    def _advance_owned_stop_before_observe(self,current):
        """Progress exact typed shutdown, never manufacture release evidence."""
        from backend.onprem.runtime.ue.allocations import OwnedNormalStopRepository
        from backend.onprem.core.errors import TeardownBlocked
        journal=OwnedNormalStopRepository(self.store)
        receipt=journal.read()
        if receipt is None or not journal.active():return
        if current['generation']!=receipt.zero_generation:
            raise EvidenceConflict('Typed owned stop current generation changed')
        journal.validate(receipt)
        self._hydrate_owned_native(current)
        adapter=self._owned_native_adapter
        # This checks current operation/lease and the immutable pre-NAS baseline
        # even when the in-memory adapter was already hydrated on a prior poll.
        if adapter.prepare_drain_baseline()!=receipt.baseline:
            raise EvidenceConflict('Typed owned stop baseline changed')
        _,_,scope=adapter.authority.check(adapter.round_id)
        pods=adapter.source.pods()
        adapter.source.validate_inventory(pods,scope['devices'])
        owned={d['podUid'] for d in scope['devices']}
        cohort=[p for p in pods if p.get('metadata',{}).get('uid') in owned]
        try:
            # Existing ACK-only mode strips all source proof. It can progress
            # journalled NAS/terminal-core stages, but cannot authorize DELETE.
            self.driver._retire_cohort(cohort,{},maximum_generation=receipt.baseline.original_generation,
                                       watchdog_ack_only=True)
        except (EvidenceUnavailable,TeardownBlocked):
            pass  # Original observer below must still independently prove release.

    def _reconcile_owned_native(self,current,evidence):
        self._hydrate_owned_native(current)
        return self.driver.reconcile(current,evidence)

    async def request_owned_drain(self,lease,permit,*,expected_generation,original_allocation,owned_snapshot,admission_guard=None,
                                  require_absent=False,absence_guard=None,policy_guard=None):
        """Private native-zero quarantine recovery for the original formal owner.

        Ordinary active UE shutdown keeps using request(zeros). This exceptional
        entry cannot terminate a running UE or reassign quarantined identities.
        """
        from backend.onprem.runtime.ue.allocations import OwnedDrainRepository
        from backend.onprem.domain.evidence.teardown import authority, native_zero, sha
        async with self._lock:
            self._assert_startup_not_quarantined()
            self.store.assert_no_active_exceptional()
            if not callable(admission_guard) or self.driver is None or not callable(getattr(self.driver,'owned_failed_drain_pods',None)):
                raise EvidenceIntegrityFault('Owned drain durable authority guard/native driver unavailable')
            admission_guard()
            allocation_sha=authority(lease,permit,expected_generation,original_allocation,owned_snapshot,time.time())
            repository=OwnedDrainRepository(self.store)
            replay=repository.replay(lease,expected_generation,allocation_sha)
            if replay is not None:
                admission_guard()
                return replay  # Command readback, never a native-gone claim.
            current=self.store.current()
            if not current or current['generation']!=expected_generation or sha(current['allocation'])!=allocation_sha:
                raise EvidenceConflict('Owned drain original generation/allocation changed')
            if any(k in current['result'] for k in ('recoveryMode','exceptionalRecovery','hostStateLoss')):
                raise EvidenceConflict('Exceptional recovery cannot use owned quarantine drain')
            if require_absent:
                if (current['result'].get('status')!='failed' or not callable(absence_guard)
                        or not callable(policy_guard) or await asyncio.to_thread(absence_guard) is not True
                        or await asyncio.to_thread(policy_guard) is not True):
                    raise EvidenceUnavailable('Exact failed allocation present absence and policy quiescence required')
            pods=await asyncio.to_thread(self.driver.owned_failed_drain_pods,current,owned_snapshot)
            if require_absent and pods!=[]:
                raise EvidenceConflict('Absent allocation recovery refuses any remaining owned Pod')
            observer=getattr(self.adapter,'observe_release',None)
            if not callable(observer):
                raise EvidenceUnavailable('Owned drain native release reader unavailable')
            evidence=await asyncio.to_thread(observer,expected_generation)
            native_zero(evidence,expected_generation,original_allocation)
            closing=await asyncio.to_thread(self.driver.owned_failed_drain_pods,current,owned_snapshot)
            if closing!=pods:
                raise EvidenceUnavailable('Owned drain residual Pod incarnation changed during native observation')
            if require_absent and (await asyncio.to_thread(absence_guard) is not True
                                   or await asyncio.to_thread(policy_guard) is not True):
                raise EvidenceUnavailable('Absent allocation inventory or policy changed before CAS')
            admission_guard()
            authority(lease,permit,expected_generation,original_allocation,owned_snapshot,time.time())
            proof_clock=native_zero(evidence,expected_generation,original_allocation)
            result=repository.stop(lease,permit,expected_generation,allocation_sha,proof_clock,pods,
                recovery_kind='already_absent_allocation' if require_absent else 'native_zero_terminal_allocation')
            self.verifier.reset()
            return result

from backend.onprem.core.time_codec import EVIDENCE_WINDOW, is_fresh
from backend.onprem.core.time_codec import seconds


class _UePopulationMixin:
    async def reserve_population(self,add_counts,remove_device_ids,*,lease,expected_population_revision,
                                 operation_id,profile=None,idempotency_key,valid_until,replacement_constraint=None):
        from backend.onprem.runtime.ue.population import PopulationRuntime
        from backend.onprem.storage.ue.population import PopulationTransitionJournal
        async with self._lock:
            self._assert_startup_not_quarantined()
            self.store.assert_no_active_exceptional()
            from backend.onprem.domain.intents.device_contracts import UEAdmissionLaunchProfile
            from backend.onprem.domain.intents.device_contracts import CurrentDeviceLaunchContract
            from backend.onprem.runtime.ue.devices import current_device_launch_contract
            if type(profile) is CurrentDeviceLaunchContract and getattr(self.driver,'backend',None)!='free-ran-ue':
                raise EvidenceIntegrityFault('current_population_launch_contract_requires_free_ran')
            if getattr(self.driver,'backend',None)=='free-ran-ue' and replacement_constraint is None:
                current_contract=current_device_launch_contract(self.driver)
                if type(profile) is CurrentDeviceLaunchContract and profile!=current_contract:
                    raise EvidenceConflict('current_population_launch_contract_changed')
                profile=current_contract
            if type(profile) not in (UEAdmissionLaunchProfile,CurrentDeviceLaunchContract):
                raise EvidenceIntegrityFault('typed_population_profile_required')
            if self.driver is None or getattr(self.driver,'device_profile',None) is None:
                raise EvidenceIntegrityFault('v2_device_population_driver_required')
            if (profile.image_digest!=self.driver.image.split('@')[-1]
                    or profile.configuration_digest!=self.driver.reservation_configuration_digest):
                raise EvidenceIntegrityFault('population_profile_driver_mismatch')
            current=self.store.current()
            if not current:
                raise EvidenceConflict('population_requires_active_generation')
            recorded=PopulationTransitionJournal(self.store).current()
            if recorded and recorded.get('idempotency_key')==idempotency_key:
                baseline=recorded.get('baseline_snapshot')
            else:
                observer=PopulationRuntime(self).observer()
                if (not current['allocation'] and recorded and recorded['generation']==current['generation']
                        and (recorded.get('delta') or {}).get('state')=='committed' and not recorded['births']):
                    from backend.onprem.domain.intents.device_contracts import HeldPopulationDelta
                    baseline=await asyncio.to_thread(observer.observe_population,HeldPopulationDelta.from_dict(recorded['delta']),())
                else:
                    baseline=await asyncio.to_thread(observer.observe,current['generation'])
            from backend.onprem.domain.evidence.sessions import session_rows
            session_rows(baseline)
            if not (recorded and recorded.get('idempotency_key')==idempotency_key) and not is_fresh(seconds(baseline.get('observedAt')), time.time(), EVIDENCE_WINDOW):
                raise EvidenceUnavailable('population_baseline_expired')
            return PopulationTransitionJournal(self.store).reserve(add_counts,remove_device_ids,lease=lease,
                expected_population_revision=expected_population_revision,operation_id=operation_id,
                profile=profile,idempotency_key=idempotency_key,valid_until=valid_until,baseline_snapshot=baseline,
                replacement_constraint=replacement_constraint)

    async def consume_population(self,delta):
        from backend.onprem.storage.ue.population import PopulationTransitionJournal
        from backend.onprem.runtime.ue.population import PopulationRuntime
        async with self._lock:
            self._assert_startup_not_quarantined()
            PopulationTransitionJournal(self.store).authorize(delta,'adding')
            return await asyncio.to_thread(PopulationRuntime(self).readback,delta)

    async def retire_population(self,delta):
        from backend.onprem.storage.ue.population import PopulationTransitionJournal
        from backend.onprem.runtime.ue.population import PopulationRuntime
        async with self._lock:
            self._assert_startup_not_quarantined()
            PopulationTransitionJournal(self.store).authorize(delta,'retiring')
            return await asyncio.to_thread(PopulationRuntime(self).readback,delta)

    async def population_readback(self,delta):
        from backend.onprem.runtime.ue.population import PopulationRuntime
        async with self._lock:
            return await asyncio.to_thread(PopulationRuntime(self).readback,delta)

    def population_empty_readback(self,delta):
        """Synchronous read-only native refresh for a committed empty cohort."""
        from backend.onprem.storage.ue.population import PopulationTransitionJournal
        from backend.onprem.runtime.ue.population import PopulationRuntime
        repository=PopulationTransitionJournal(self.store)
        with self.store.connect() as db:
            before=repository._owned(db,delta)
        if before['delta']['state']!='committed' or before['births']:
            raise EvidenceConflict('Current committed empty population required')
        result=PopulationRuntime(self).readback(delta)
        with self.store.connect() as db:
            after=repository._owned(db,delta)
        if (after['delta']['state']!='committed' or after['births'] or after['revision']!=before['revision']
                or after['delta']['version']!=before['delta']['version'] or not result.ready
                or not result.current_snapshot or not result.current_snapshot.get('nativeEmptyPopulation')):
            raise EvidenceUnavailable('Empty population changed during native refresh')
        return result

    async def quiesce_population(self,lease):
        from backend.onprem.storage.ue.population import PopulationTransitionJournal
        async with self._lock:
            self._assert_startup_not_quarantined()
            PopulationTransitionJournal(self.store).quiesce(lease)

    async def confirm_population_stopped(self,lease,proof):
        from backend.onprem.storage.ue.population import PopulationTransitionJournal
        async with self._lock:
            self._assert_startup_not_quarantined()
            PopulationTransitionJournal(self.store).confirm_stopped(lease,proof)
