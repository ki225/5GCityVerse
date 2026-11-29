"""Dispatch native round admission and read its resulting status."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from backend.onprem.core.time_codec import seconds
import asyncio
import hashlib
import json
import math
import time
from copy import deepcopy
from backend.onprem.runtime.scenarios.round_startup import _StartupCandidateRejected


class _RoundAdmissionDispatchMixin:
    def _read_retained_pdu_binding(self, installation, session, *, deadline):
        """Read the original SMF admission and exact active session after path qualification."""
        from backend.onprem.runtime.policy.pending_admission import PendingAdmissionCoordinator
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        context = self.city_context
        with deadline_scope(NativeDeadline.at(deadline, clock=time.monotonic)):
            context.city_deployment_authority(ownership=False)
            sources = self.city_sources_factory()
            reader = sources['session_reader']
            smf = reader.upf_control
            binding = PendingAdmissionCoordinator(smf.admission_api(), clock=reader.clock).read_binding(installation)
            inventory = smf.active_inventory()
            if (binding is None or inventory.get('source') != 'native-smf-active-sessions'
                    or inventory.get('complete') is not True
                    or inventory.get('network_scope') != installation.admission.identity.network_scope
                    or inventory.get('smf_boot_epoch') != installation.native_boot_epoch):
                raise EvidenceUnavailable('Retained native SMF binding unavailable')
            matched = [row for row in inventory['sessions'] if row.get('session_key') == binding.session_key]
            if len(matched) != 1:
                raise EvidenceConflict('Retained native SMF session identity changed')
            native = matched[0]
            observed = inventory.get('observed_at')
            observed = float(observed) if type(observed) in (int, float) else seconds(observed)
            if ((native.get('sessionId'), native.get('smContextRef'), native.get('upf_id'), native.get('dnn'),
                    native.get('sst'), native.get('sd') or '') != (session.key.pdu_session_id, binding.sm_context_ref,
                    binding.upf_id, session.dnn, session.sst, session.sd or '')
                    or not math.isfinite(observed) or observed > reader.clock() or time.monotonic() >= deadline):
                raise EvidenceConflict('Retained native SMF session facts changed')
            context.city_deployment_authority(ownership=False)
            return binding

    def continue_retained_city_applications(self, definition, rows):
        """Close a partially deployed receiver before the shared startup capture."""
        from datetime import datetime, timedelta, timezone
        from types import SimpleNamespace
        from backend.onprem.domain.intents.admission_contracts import AdmissionInstallation
        budget = self.city_context.bootstrap_commission.observation_operation_timeout_ms / 1000
        deadline = time.monotonic() + budget
        for row in rows:
            if not row.get('applicationInstanceId') or not row.get('sessionKey'):
                continue
            activation = row['activation']
            target, request = activation['target'], activation['request']
            native, identity = self.controller.driver.registration_control.status(target['podIdentity'][0], target['supi'])
            key = row['sessionKey']
            if (list(identity) != target['podIdentity'] or native['incarnation'] != target['incarnation']
                    or native['operationId'] != target['operationId'] or native['registrationState'] != 'registered'
                    or native['sessionState'] != 'active' or key['ueId'] != row['ueId']
                    or key['pduSessionId'] != request['expectedPduSessionId']):
                raise EvidenceConflict('Retained application PDU identity changed')
            session = SimpleNamespace(key=SimpleNamespace(pdu_session_id=key['pduSessionId']),
                                      dnn=request['dnn'], sst=request['sst'], sd=request['sd'])
            installation = AdmissionInstallation.from_dict(row['admission']['installation'])
            binding = self._read_retained_pdu_binding(installation, session, deadline=deadline)
            _, boot, context_ref = json.loads(key['generation'])
            if (binding.sm_context_ref != context_ref or installation.native_boot_epoch.replace('-', '') != boot):
                raise EvidenceConflict('Retained application SMF binding changed')
            self.configure_city_application().continue_after_verified_pod(instance_id=row['applicationInstanceId'],
                scenario_run_id=definition.scenario_run_id, deadline_at=datetime.now(timezone.utc)
                + timedelta(seconds=max(0, deadline-time.monotonic())))

    def capture_city_current_operation(self, *, deadline=None, session_domain=False, pdu_admission=False,
                                       retained_startup=False,
                                       pdu_ue_id=None, pdu_upf_id=None):
        """The configured server collector owns scope, cut and worker lifetime."""
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        from backend.onprem.runtime.sources.services import CurrentSessionCapture
        context = self.city_context
        port = getattr(context, 'city_observation_capture_session_current' if session_domain
                       else 'city_observation_capture_current', None)
        if not callable(port):
            raise EvidenceUnavailable('Formal current city observation port unavailable')
        commission = context.bootstrap_commission
        if retained_startup and (not session_domain or deadline is None or pdu_admission):
            raise EvidenceUnavailable('Retained startup requires a bounded session observation')
        budget_ms = (commission.observation_operation_timeout_ms
                     if retained_startup or (pdu_admission and deadline is not None)
                     else commission.policy.observation_timeout_ms)
        end = time.monotonic()+remaining_timeout(budget_ms/1000)
        if deadline is not None:
            end = min(end, deadline)
        options = {'pdu_admission': True, 'pdu_ue_id': pdu_ue_id, 'pdu_upf_id': pdu_upf_id} if pdu_admission else {}
        cap = port(deadline=end, **options)
        if type(cap) is not CurrentSessionCapture:
            raise EvidenceUnavailable('Live formal current city capture required')
        expected = context.bootstrap_commission.city
        try:
            cap.assert_current(run_identity=cap._run.identity)
            if (cap.snapshot.city_id != expected.definition.city_id
                    or cap.snapshot.config_revision != expected.config_revision):
                raise EvidenceConflict('Current city capture configuration differs')
            return cap
        except BaseException:
            cap.revoke()
            raise

    def city_admission_operation(self, upf_instance_id, *, deadline=None, qualify=None,
                                 pdu_admission=False, pdu_ue_id=None):
        """Keep the existing execution proof on this synchronous worker."""
        from contextlib import contextmanager
        from datetime import datetime, timedelta, timezone
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        @contextmanager
        def operation():
            commission = self.city_context.bootstrap_commission
            budget_ms = (commission.observation_operation_timeout_ms if pdu_admission and deadline is not None
                         else commission.policy.observation_timeout_ms)
            budget = remaining_timeout(budget_ms/1000)
            end = time.monotonic()+budget
            if deadline is not None:
                end = min(end,deadline)
            until = datetime.now(timezone.utc)+timedelta(seconds=max(0,end-time.monotonic()))
            scope = getattr(self.city_context,'city_deployment_execution_scope',None)
            if not callable(scope):
                raise EvidenceIntegrityFault('Bounded commissioned execution scope required')
            with scope(until):
                if qualify is None and not pdu_admission:
                    coordinator,state = self.city_admission_source(upf_instance_id,deadline=end)
                else:
                    coordinator,state = self.city_admission_source(upf_instance_id,deadline=end,
                        qualify=qualify,pdu_admission=pdu_admission,pdu_ue_id=pdu_ue_id)
                try:
                    # Closing must precede pending checkpoints/claim CAS: those
                    # are this operation's writes, not foreign source drift.
                    coordinator._qualify_current_source()
                    yield coordinator,state
                finally:
                    coordinator.revoke()
        return operation()

    def city_admission_call(self, upf_instance_id, method, *args, deadline=None):
        if method not in {'read_binding','recover_installation','recover_for_release','inspect_owned'}:
            raise EvidenceIntegrityFault('Explicit read-only city admission operation required')
        options = {'pdu_admission': True} if method == 'read_binding' else {}
        if deadline is not None:
            options['deadline'] = deadline
        with self.city_admission_operation(upf_instance_id, **options) as (coordinator,_):
            return getattr(coordinator,method)(*args)

    def city_admission_source(self, upf_instance_id, *, deadline=None, qualify=None,
                              pdu_admission=False, pdu_ue_id=None):
        from backend.onprem.runtime.policy.pending_admission import PendingAdmissionCoordinator
        cap = (self.capture_city_current_operation(deadline=deadline, session_domain=True, pdu_admission=True,
                                                   pdu_ue_id=pdu_ue_id,
                                                   pdu_upf_id=upf_instance_id if pdu_ue_id is not None else None)
               if pdu_admission else self.capture_city_current_operation(deadline=deadline))
        run = cap._run.identity
        try:
            if qualify is not None:
                try:
                    qualify(cap if pdu_admission else cap.snapshot)
                except _StartupCandidateRejected:
                    cap.close(run_identity=run)
                    raise
            source = cap.resolved_source
            targets = [key for key, value in source.instances['upf'].items() if value == upf_instance_id]
            if len(targets) != 1 or source.upf_control is None:
                raise EvidenceIntegrityFault('Exact commissioned native admission source required')
            target = targets[0]
            state = source.upf_control.read(target)
            observed = state.get('observed_at')
            observed = float(observed) if type(observed) in (int, float) else seconds(observed)
            if (state.get('complete') is not True or state.get('registered') is not True
                    or state.get('accepting') is not True or state.get('pfcp_associated') is not True
                    or state.get('network_scope') != source.network_scope
                    or state.get('target_upf_id') != source.paths.targets[target]['native_upf_id']
                    or not state.get('smf_boot_epoch')
                    or not math.isfinite(observed) or observed > time.time()):
                raise EvidenceUnavailable('Current native admission target required')
            coordinator = PendingAdmissionCoordinator(source.upf_control.admission_api(),clock=source.clock
                ).for_current_capture(cap,run_identity=run)
            return coordinator, state
        except BaseException:
            cap.revoke()
            raise

    def bind_city_admission_dispatch(self, coordinator, producer, permit, guard):
        """Commission one SMF send under the same host fence as native K8s writes.

        The durable CAS is not a reusable HTTP capability: the live producer,
        owner and outstanding command are checked again while holding the host
        lock. Selector cancellation can re-enter only against its original SMF version.
        """
        from contextlib import contextmanager
        from backend.onprem.runtime.resources.city_deployment_executor import CityDeploymentExecutor
        context = self.city_context
        commission = context.bootstrap_commission
        executor = context.city_deployment_executor
        gate = context.city_deployment_host_gate
        sources_current = context.city_deployment_authority
        authority = context.round_ledger.authority
        owner = deepcopy(authority.read())
        if (type(executor) is not CityDeploymentExecutor
                or executor.repository is not context.city_allocation_repository
                or (executor.context, executor.namespace) != (commission.context, commission.namespace)
                or permit.get('dispatch_permitted') is not True):
            raise EvidenceIntegrityFault('Exact commissioned SMF writer required')
        consumed = False

        @contextmanager
        def fence():
            # The base executor is bootstrap-exclusive and deliberately rejects
            # an active scenario. Like scenario application creation, this
            # operation uses the commissioned host gate plus its own exact
            # scenario authority, not bootstrap's no-owner precondition.
            sources_current(ownership=False)
            with gate.enter(mutation=True, commission_digest=commission.digest,
                            context=commission.context, namespace=commission.namespace):
                sources_current(ownership=False)
                if context.bootstrap_commission.digest != commission.digest:
                    raise EvidenceConflict('SMF writer commission changed')
                yield

        def final_guard(method, path, payload):
            nonlocal consumed
            current = context.round_ledger.queries.live_snapshot()
            pending = authority.outstanding_city_native_dispatch(producer['roundId'])
            expected = {k:v for k,v in permit.items() if k not in {'dispatch_permitted', 'status'}}
            matching = [p for p in pending if p.get('command_id') == permit['command_id']]
            if (consumed or authority.read() != owner
                    or (owner['cityScope']['valid_until'] is not None
                        and seconds(owner['cityScope']['valid_until']) <= time.time())
                    or any(current.get(k) != producer.get(k) for k in
                           ('roundId', 'allocationId', 'demandId', 'generation', 'sequence'))
                    or len(matching) != 1
                    or any(matching[0].get(k) != v for k,v in expected.items())):
                raise EvidenceConflict('SMF dispatch owner or durable CAS changed')
            guard(method, path, payload)
            consumed = True

        coordinator.api.commissioned_writer_fence = fence
        coordinator.api.mutation_guard = final_guard

    async def install_city_admission(self, definition, demand, candidate, row, receipt, checkpoint,
                                     native, operation, pod, *, deadline, qualify=None):
        """Keep capture, validation, closure and send on one bounded worker."""
        from threading import Event
        loop = asyncio.get_running_loop()
        stopped = Event()
        def save(value):
            if stopped.is_set() or time.monotonic() >= deadline:
                raise EvidenceConflict('Admission operation cancelled or expired')
            pending = asyncio.run_coroutine_threadsafe(checkpoint(value),loop)
            try:
                return pending.result(timeout=max(.001,deadline-time.monotonic()))
            except BaseException:
                pending.cancel()
                raise
        def run():
            if stopped.is_set() or time.monotonic() >= deadline:
                raise EvidenceConflict('Admission operation cancelled or expired')
            options = {} if qualify is None else {
                'qualify': qualify, 'pdu_admission': True, 'pdu_ue_id': demand.ue_id}
            with self.city_admission_operation(candidate.upf_instance_id,deadline=deadline,**options) as (coordinator,target):
                if qualify is not None:
                    seconds_left = deadline - time.monotonic()
                    if seconds_left < self.city_context.bootstrap_commission.registration.control_timeout_ms / 1000:
                        raise _StartupCandidateRejected('approved-native-timeout-exceeds-remaining-attempt')
                return self._install_city_admission_current(definition,demand,candidate,row,receipt,save,
                    native,operation,pod,deadline=deadline,coordinator=coordinator,target=target,
                    cancelled=stopped.is_set)
        try:
            return await asyncio.to_thread(run)
        except BaseException:
            stopped.set()
            raise

    def _install_city_admission_current(self, definition, demand, candidate, row, receipt, checkpoint,
                                     native, operation, pod, *, deadline, coordinator, target, cancelled):
        from backend.onprem.domain.intents.admission_contracts import AdmissionIdentity, PendingAdmission
        authority = self.city_context.round_ledger.authority
        recorded = row.get('admission')
        if recorded is None:
            now = time.time()
            until = now + max(0, deadline-time.monotonic())
            scope_deadline = authority.read()['cityScope']['valid_until']
            if scope_deadline is not None:
                until = min(until, seconds(scope_deadline))
            admission = PendingAdmission(AdmissionIdentity(target['network_scope'], native['supi'],
                native['nextPduSessionId'], operation), definition.scenario_run_id,
                target['target_upf_id'], now, until)
            row['admission'] = recorded = dict(request=admission.to_dict(), operationId=operation,
                smfBootEpoch=target['smf_boot_epoch'], upfInstanceId=candidate.upf_instance_id,
                nativeIncarnation=native['incarnation'], nativeRevision=native['revision'], state='pending')
            producer = checkpoint(receipt)
            command = 'admission-' + hashlib.sha256(json.dumps(recorded, sort_keys=True).encode()).hexdigest()
            recorded['commandId'] = command
            producer = checkpoint(receipt)
            permit = authority.claim_city_native_dispatch(definition.scenario_run_id,
                producer['allocationId'], producer['demandId'], producer['generation'],
                command, 'session-admission-install', producer['sequence'])
            def guard(method, path, payload):
                from backend.onprem.runtime.scenarios.engine import remaining_timeout
                if remaining_timeout(coordinator.api.timeout) < coordinator.api.timeout:
                    raise EvidenceUnavailable('Admission timeout exceeds remaining approved deadline')
                current = self.city_context.round_ledger.queries.live_snapshot()
                latest = [r for r in current.get('startupReceipt', {}).get('demands', [])
                          if r.get('demandId') == demand.demand_id]
                live, identity = self.controller.driver.registration_control.status(pod[0], native['supi'])
                allocation = self.city_context.city_allocation_repository.get_allocation(
                    current['allocationId'], authority.read()['principalId'])
                if (cancelled() or method != 'POST' or path != coordinator.api.prefix
                        or payload != admission.to_native_request(operation, 'absent')
                        or current.get('roundId') != definition.scenario_run_id
                        or current.get('stage') != 'starting' or len(latest) != 1
                        or latest[0].get('admission') != recorded
                        or any(a.get('kind') == 'demand_traffic_drain_requested' for a in current.get('actions', []))
                        or not allocation or allocation.get('status') != 'active'
                        or tuple(identity) != tuple(pod) or live != native
                        or not admission.active(time.time())):
                    raise EvidenceConflict('Native admission send authority changed')
            if not permit['dispatch_permitted']:
                raise EvidenceConflict('Existing native admission dispatch requires reconciliation')
            self.bind_city_admission_dispatch(coordinator, producer, permit, guard)
            installation = coordinator.install(admission, operation)
        else:
            admission = PendingAdmission.from_dict(recorded['request'])
            if (recorded['operationId'] != operation or recorded['upfInstanceId'] != candidate.upf_instance_id
                    or recorded['nativeIncarnation'] != native['incarnation']
                    or recorded['nativeRevision'] != native['revision']
                    or admission.identity.pdu_session_id != native['nextPduSessionId']):
                raise EvidenceConflict('Pending admission identity changed; reconciliation required')
            installation = coordinator.recover_installation(admission, operation, recorded['smfBootEpoch'])
        if installation.native_boot_epoch != recorded['smfBootEpoch']:
            raise EvidenceConflict('Native admission process changed')
        recorded.update(state='installed', installation=installation.to_dict())
        proof = 'admission-' + hashlib.sha256(json.dumps(installation.to_dict(), sort_keys=True).encode()).hexdigest()
        pending = authority.outstanding_city_native_dispatch(definition.scenario_run_id)
        if any(p['command_id'] == recorded['commandId'] for p in pending):
            authority.finish_city_native_dispatch(recorded['commandId'], proof)
        checkpoint(receipt)
        return installation

    async def cancel_unsent_city_admission(self, definition, row, receipt, checkpoint):
        """Cancel only our future selector after proven no NAS send; never release PDU."""
        from backend.onprem.domain.intents.admission_contracts import AdmissionInstallation
        recorded = row['admission']
        installation = AdmissionInstallation.from_dict(recorded['installation'])
        attempts = row.get('attempts') or []
        if (row.get('activation') or not attempts or attempts[-1].get('result') != 'not-sent'
                or attempts[-1].get('operationId') != installation.operation_id
                or installation.admission.owner_id != definition.scenario_run_id):
            raise EvidenceConflict('Exact unsent UE activation required before compensation')
        def qualify(capture):
            supi = installation.admission.identity.supi
            population = json.loads(capture.source_cut_json)['opening']['population']
            observed = [m['native_snapshot'] for m in population['evidence'] if m['proof']['supi'] == supi]
            if (len(observed) != 1 or observed[0].get('incarnation') != recorded['nativeIncarnation']
                    or observed[0].get('revision') != recorded['nativeRevision']
                    or observed[0].get('registrationState') != 'registered' or observed[0].get('operationId')
                    or observed[0].get('sessionState') != 'absent' or capture.snapshot.sessions is None
                    or any(s.key.ue_id == row['ueId'] for s in capture.snapshot.sessions)):
                raise EvidenceConflict('Resident or native session changed before admission compensation')
        def operation():
            # Cleanup is a separate operation after proven non-dispatch. Bind
            # a new observation deadline and this specific UE and installed UPF.
            end = time.monotonic() + self.city_context.bootstrap_commission.observation_operation_timeout_ms / 1000
            return self.city_admission_operation(recorded['upfInstanceId'], deadline=end,
                pdu_admission=True, pdu_ue_id=row['ueId'], qualify=qualify)
        def inspect():
            with operation() as (reader, _):
                return reader.inspect_owned(installation)
        state = await asyncio.to_thread(inspect)
        if state.status not in {'registered', 'expired', 'cancelled'}:
            raise EvidenceConflict('Admission was selected; no alternate PDU attempt permitted')
        authority = self.city_context.round_ledger.authority
        command = recorded.get('cancelCommandId')
        if state.status != 'cancelled':
            retry = {}
            if command is None:
                command = recorded['commandId'] + '-cancel'
                recorded.update(cancelCommandId=command, cancelExpectedVersion=state.version)
                producer = await checkpoint(receipt)
            else:
                if (state.version != recorded.get('cancelExpectedVersion')
                        or state.boot_epoch != installation.native_boot_epoch):
                    raise EvidenceConflict('Owned native selector version changed before cancellation')
                # The SMF release compares the original version atomically under the same owner/nonce.
                # A delayed first request and this recovery cannot both change the selector.
                retry['observed_selector_version'] = state.version
                producer = self.city_context.round_ledger.queries.live_snapshot()
            permit = authority.claim_city_native_dispatch(definition.scenario_run_id,
                producer['allocationId'], producer['demandId'], producer['generation'], command,
                'session-admission-cancel', producer['sequence'], **retry)
            if not permit['dispatch_permitted']:
                raise EvidenceConflict('Admission cancellation dispatch already owned')
            coordinator = None
            def guard(method, path, payload):
                from urllib.parse import quote
                current = self.city_context.round_ledger.queries.live_snapshot()
                rows = current.get('startupReceipt', {}).get('demands', [])
                matches = [r for r in rows if r.get('admission') == recorded]
                attempts = matches[0].get('attempts', []) if len(matches) == 1 else []
                expected = dict(ownerId=installation.admission.owner_id,
                    operationId=installation.operation_id, expectedVersion=state.version)
                if (method != 'POST' or path != coordinator.api.prefix + '/' +
                        quote(installation.admission.identity.nonce, safe='') + '/release'
                        or payload != expected or len(matches) != 1
                        or current.get('stage') != 'starting' or matches[0].get('activation') is not None
                        or not attempts or attempts[-1].get('result') != 'not-sent'
                        or attempts[-1].get('operationId') != installation.operation_id):
                    raise EvidenceConflict('Exact unsent admission cancellation required')
            def cancel():
                nonlocal coordinator
                # The inspection was a different read phase. Capture and close
                # this mutation phase on its worker; keep the original CAS.
                with operation() as (coordinator,_):
                    self.bind_city_admission_dispatch(coordinator, producer, permit, guard)
                    return coordinator.release(installation,state.version)
            state = await asyncio.to_thread(cancel)
        if command and any(p['command_id'] == command for p in authority.outstanding_city_native_dispatch(
                definition.scenario_run_id)):
            authority.finish_city_native_dispatch(command,
                'cancelled-' + hashlib.sha256(json.dumps([state.version, state.boot_epoch]).encode()).hexdigest())
        if not command or state.status != 'cancelled':
            raise EvidenceUnavailable('Owned admission cancellation readback unavailable')
        recorded['cancelledVersion'] = state.version
        row.setdefault('admissionAttempts', []).append(deepcopy(recorded))
        row.pop('admission')
        row.update(state='blocked', reason='native-pre-dispatch-rejected')
        await checkpoint(receipt)

from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS, V2, session_rows
from backend.onprem.domain.evidence.measurements import fresh
from backend.onprem.core.errors import RoundRuntimeBlocked


class _RoundNativeStatusMixin:
    def population_sampling_view(self, snapshot):
        """Private survivor jobs while public cohort awaits native absence."""
        excluded = set(snapshot.get('populationSamplingExcluded', ()))
        if not excluded:
            return snapshot
        if snapshot.get('schemaVersion') != V2 or not snapshot.get('populationPending'):
            raise RoundRuntimeBlocked('Population sampling exclusion lacks authority')
        view = deepcopy(snapshot)
        view['_populationRoundFence'] = self._round_fence(snapshot)
        view['devices'] = [d for d in view['devices'] if d['deviceId'] not in excluded]
        view['perSession'] = [s for s in view['perSession'] if s['deviceId'] not in excluded]
        view['perUe'] = [d for d in view.get('perUe', ()) if d.get('deviceId') not in excluded]
        session_rows(view)
        return view

    def session_workload_capabilities(self):
        from backend.onprem.domain.scenarios.workload import SessionWorkloadCompiler, SESSION_WORKLOAD_SCHEMA as SCHEMA
        ready=isinstance(getattr(self,'session_workload_compiler',None),SessionWorkloadCompiler)
        return {'configured':ready,'schemaVersion':SCHEMA,'multiplePduSessions':ready,
                'source':'server-pinned-service-catalog' if ready else None,'serviceEffectVerified':False}

    def validate_held_workload(self,reservation,body=None):
        """Check the same pinned forecast before consuming a typed device hold."""
        from backend.onprem.domain.intents.device_contracts import HeldUEAllocation
        if type(reservation) is not HeldUEAllocation or not reservation.devices:return
        from backend.onprem.runtime.traffic.native_execution import requested_session_workload
        from backend.onprem.domain.intents.planning_window import PlanningError
        try:
            return requested_session_workload(body or {},reservation,self.session_workload_compiler)
        except PlanningError:
            raise RoundRuntimeBlocked('v2 session workload catalog is not commissioned for the held sessions') from None

    def session_workload(self, snapshot):
        if snapshot.get('schemaVersion') != V2:
            return None
        if self.session_workload_compiler is None:
            raise RoundRuntimeBlocked('v2 session workload catalog is not commissioned')
        rows=[
            dict(identity=r['sessionKey'],service_type=r.get('service_type'),region=r.get('region'),slice=r['slice'],
                 ue_id=r['supi'],logical_session_id=r.get('logicalSessionId'))
            for r in session_rows(snapshot)]
        if isinstance(snapshot.get('allocation'),dict) and 'baselineUes' in snapshot['allocation']:
            from backend.onprem.domain.intents.contracts import bound_city_session_profiles
            access={d['supi']:d['slice'] for d in snapshot['devices']}
            fixed={'fixed_population':snapshot['fixedPopulation']} if 'fixedPopulation' in snapshot else {}
            profiles=bound_city_session_profiles(snapshot['allocation'],[dict(r,access_slice=access[r['ue_id']]) for r in rows],**fixed)
            rows=[dict(r,service_profile_id=profiles[r['identity']]) for r in rows]
        return self.session_workload_compiler.compile(rows,traffic_mode=snapshot.get('trafficMode','functional'),
            service_requirements=snapshot.get('serviceRequirements'))

    def service_route(self, snapshot, binding):
        registry = self.service_routes
        if registry is None or not registry.has_session(snapshot, binding):
            raise RoundRuntimeBlocked('Commissioned scenario-owned application service route is required')
        try:
            route = registry.for_session(snapshot, binding)
        except Exception:
            raise RoundRuntimeBlocked('Independent application/session route evidence unavailable') from None
        if (not snapshot.get('roundId') or type(snapshot.get('generation')) is not int
                or route.get('round_id') != snapshot['roundId']
                or type(route.get('generation')) is not int or route['generation'] != snapshot['generation']
                or not route.get('owner_id') or route.get('application_owner_id') != route['owner_id']
                or route.get('application_run_id') != snapshot['roundId']
                or not binding.get('sessionKey') or route.get('session_key') != binding['sessionKey']
                or route['upf_target_id'] != binding['upf'] or route['upf_epoch'] != binding['upfEpoch']
                or str(route['pfcp_seid']) != str(binding['pfcpSeid'])):
            raise RoundRuntimeBlocked('Application route differs from native PDU identity')
        return route

    def service_receiver(self, snapshot, binding, pods):
        route = self.service_route(snapshot, binding)
        matches = [pod for pod in pods if pod.get('metadata', {}).get('uid') == route['application_pod_uid']
            and pod['metadata'].get('name') == route['receiver_pod']]
        if len(matches) != 1 or matches[0].get('metadata', {}).get('deletionTimestamp'):
            raise RoundRuntimeBlocked('Exact application receiver Pod unavailable')
        return matches[0], route['address'], route

    async def traffic_jobs(self, snapshot):
        from backend.onprem.domain.scenarios.workload import session_rates
        workload = self.session_workload(snapshot)
        rates = session_rates(workload) if workload is not None else None
        pods = await asyncio.to_thread(self._pods)
        result = []
        fence = snapshot.get('_populationRoundFence') or self._round_fence(snapshot)
        for index, binding in enumerate(session_rows(snapshot)):
            ue = [p for p in pods if p["metadata"].get("uid") == binding["podUid"]]
            if len(ue) != 1:
                raise RoundRuntimeBlocked("Unique UE and slice receiver Pod required")
            receiver, endpoint, route = self.service_receiver(snapshot, binding, pods)
            for direction in ("ul", "dl"):
                result.append({"binding": {**binding, "ip": binding["ueIp"], "generation": snapshot["generation"]},
                               "ue_pod": ue[0]["metadata"]["name"], "receiver_pod": receiver["metadata"]["name"],
                               "receiver_uid": receiver["metadata"]["uid"], "endpoint": endpoint,
                               "port": ((route.get('direction_ports') or {}).get(direction, route['port'])
                                        if route else 20000 + index * 2 + int(direction == "dl")), "direction": direction,
                                "offered_mbps": (rates[binding['sessionKey']][direction]/1000 if rates is not None
                                                 else self.offered[binding["scenario"]]), "duration": self.duration,
                               "roundFence": deepcopy(fence), **({"serviceRoute": route} if route else {})})
        return result

    def _closing_round_owner(self, fence):
        current = self.round_reader()
        if (not self._round_fence_matches(current, fence) or current.get('cancelRequested') is True
                or current.get('scenarioCancelRequested') or current.get('executionOutcome') is not None
                or any(a.get('kind') == 'scenario_cancel_requested' for a in current.get('actions', ()))):
            raise RoundRuntimeBlocked('Closing native round owner changed')
        lease = current.get('fixedPopulation')
        if lease is not None:
            from backend.onprem.domain.city.population import validate_reservation
            repository = getattr(self, 'resident_population', None)
            if repository is None or lease.get('owner') != current.get('requestId'):
                raise RoundRuntimeBlocked('Closing native resident owner changed')
            validate_reservation(lease, repository.reservation(lease['owner']))
        return deepcopy({key: current.get(key) for key in ('roundId','requestId','generation',
            'fixedPopulation','populationRevision','fleetLease','cancelRequested','scenarioCancelRequested')})

    @staticmethod
    def _closing_cache_refresh_eligible(status, binding, fence):
        # Cached evidence never grants the read: durable V2 ownership is checked
        # by _closing_native_status and the commissioned controller read port.
        if (not isinstance(fence, dict) or fence.get('schemaVersion') != V2
                or not binding.get('sessionKey') or status.get('generation') != binding.get('generation')):
            return False
        if status.get('schemaVersion') == V2:
            try:
                rows = [r for r in session_rows(status) if r['sessionKey'] == binding['sessionKey']]
                return (len(rows) == 1 and rows[0].get('trafficVerified') is True
                    and all(rows[0].get(k) == binding.get(k) for k in IDENTITY_FIELDS))
            except (ValueError, TypeError, KeyError):
                return False
        # The controller intentionally strips expired established proof into a
        # blank status. Missing clocks here are not a grant or accepted proof.
        return not status.get('perSession') and not status.get('perUe')

    @staticmethod
    def _guard_clock_readback(status, checked):
        value = status.get('observedAt')
        kind = type(value).__name__ if type(value) in (str, int, float, bool, type(None)) else 'other'
        safe = value[:128] if type(value) is str else value if type(value) in (int, bool) else None
        if type(value) is float and math.isfinite(value):safe=value
        try:
            stamp=seconds(value)
            age=checked-stamp if math.isfinite(stamp) else None
        except (ValueError, TypeError):age=None
        return dict(cachedClockType=kind,cachedClockValue=safe,checkedAt=checked,cachedAge=age,
            refreshAttempted=False,refreshResult='not_requested',nativeClockValue=None,nativeAge=None,
            finalDecisionAt=checked)

    async def _closing_native_status(self, binding, fence, shared, *, before_closing=None, city_bindings=(), city_observer=None):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        before = await asyncio.to_thread(self._closing_round_owner, fence)
        if fence.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1':
            from backend.onprem.domain.city.evidence import _CURRENT_CAPTURE

            from backend.onprem.runtime.sources.native_session_reader import _CurrentNativeServiceSessionReader

            members = city_bindings or (binding,)
            def read_closing(snapshot, model, frames):
                capture, run_identity = _CURRENT_CAPTURE.get()
                capture.assert_current(run_identity=run_identity)
                producer = self.round_reader()
                if city_observer is not None:
                    city_observer(snapshot, model, frames)
                # The current flow census has just qualified the exact endpoint,
                # parent binding, SMF, kernel and N6 path. Reuse only that same
                # cut's private route for comparison with the final native read.
                original = {}
                for member in members:
                    key = member['sessionKey']
                    matches = [route for flow,route in frames.get('qualified_flow_routes',{}).items()
                               if route['session_key']==key and route['round_id']==producer['roundId']
                               and route['generation']==producer['generation']
                               and any(row.flow_id==flow and row.scenario_run_id==producer['roundId']
                                       for row in snapshot.flows or ())]
                    if not matches or any({k:v for k,v in row.items() if k!='observed_at'} !=
                            {k:v for k,v in matches[0].items() if k!='observed_at'} for row in matches[1:]):
                        raise RoundRuntimeBlocked('Unique current native service route required')
                    original[key] = matches[0]
                # Only the descriptor and commissioned native readers leave the full
                # cut. This independent read port has no current handle or cached path.
                pinned = _CurrentNativeServiceSessionReader.from_reader(capture.scoped_paths)
                pinned.expected_session_keys = set(capture.scoped_paths.expected_session_keys)
                return snapshot, frames, original, self.service_routes.with_session_reader(pinned)

            observation_budget = self.city_context.bootstrap_commission.observation_operation_timeout_ms / 1000
            prepare = getattr(self.city_context, 'city_observation_prepare_current', None)
            prepared = await asyncio.to_thread(prepare) if callable(prepare) else None
            cutoff = time.monotonic() + remaining_timeout(observation_budget)
            snapshot, frames, original, pinned = await asyncio.to_thread(self._consume_city_startup, read_closing,
                deadline=cutoff, **({'prepared': prepared} if prepared is not None else {}),
                **({'publish':False} if city_observer is not None else {}))
            if before_closing is not None:
                await asyncio.to_thread(before_closing)
            # Sample the native route and UE again AFTER the selected sender and
            # receiver intervals, using the exact identities qualified above.
            # The regular route registry also rejects stale endpoint/SMF/kernel clocks.
            producer = await asyncio.to_thread(self.round_reader)
            routes, observed = {}, []
            for member in members:
                key = member['sessionKey']
                owners = [r for r in frames['population_frame'].evidence if r.proof.supi == member['supi']]
                if len(owners) != 1:
                    raise RoundRuntimeBlocked('Closing native UE census is ambiguous')
                basis = owners[0]
                request_at = time.time()
                (native, pod), route = await asyncio.gather(
                    asyncio.to_thread(self.controller.driver.registration_control.status,
                                      basis.pod_identity[0], member['supi']),
                    asyncio.to_thread(pinned.recheck_session, producer, member, original[key]))
                if (tuple(pod) != tuple(basis.pod_identity) or native != basis.native_snapshot
                        or native['sessionState'] != 'active' or native['incarnation'] != member['processEpoch']
                        or native['ueIp'] != member['ueIp']
                        or {k:v for k,v in route.items() if k != 'observed_at'} !=
                           {k:v for k,v in original[key].items() if k != 'observed_at'}):
                    raise RoundRuntimeBlocked('Native UE or endpoint path changed during receiver window')
                observed.extend((request_at, route['observed_at']))
                routes[key] = route
            if await asyncio.to_thread(self._closing_round_owner, fence) != before:
                raise RoundRuntimeBlocked('Closing city owner changed')
            sampled_at = min(observed)
            from backend.onprem.core.time_codec import timestamp
            return dict(schemaVersion=fence['schemaVersion'], citySnapshot=snapshot, cityFrames=frames, cityRoutes=routes,
                observedAt=timestamp(sampled_at), observationFence=dict(closingSourceAt=sampled_at))
        remaining_timeout(15)
        task = shared.get('task')
        if task is None:
            reader = getattr(self.controller, 'read_current_native', None)
            if not callable(reader):
                raise EvidenceUnavailable('Closing native reader unavailable')
            task = asyncio.create_task(reader(binding['generation'],
                **({'before_closing':before_closing} if before_closing is not None else {})))
            shared['task'] = task
            shared['authority'] = before
        elif shared.get('authority') != before:
            raise RoundRuntimeBlocked('Closing native shared scope changed')
        try:
            value = await asyncio.shield(task)
        except asyncio.CancelledError:
            if before_closing is not None:
                before_closing.cancel_event.set()
                task.cancel()
            try:
                await task
            finally:
                raise
        after = await asyncio.to_thread(self._closing_round_owner, fence)
        if before != after:
            raise RoundRuntimeBlocked('Closing native round owner changed')
        return value

    async def _continuous_native_status(self, binding, fence):
        """Share one actual scoped capture while its original source remains fresh."""
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        remaining_timeout(15)
        cancel=getattr(self,'request_cancel_check',None)
        if callable(cancel):cancel()
        before=await asyncio.to_thread(self._closing_round_owner,fence)
        remaining_timeout(15)
        scope=json.dumps([before,fence],sort_keys=True,allow_nan=False)
        created=False
        flight=getattr(self,'_continuous_native_flight',None)
        if flight is not None and flight['scope']==scope and flight['task'].done():
            try:
                value=flight['task'].result()
                if not fresh(value.get('observedAt')):flight=None
            except BaseException:flight=None
        elif flight is not None and flight['scope']!=scope:
            # Never share another owner's in-flight read or launch alongside it.
            if not flight['task'].done():raise RoundRuntimeBlocked('Closing native shared scope changed')
            flight=None
        if flight is None:
            reader=getattr(self.controller,'read_current_native',None)
            if not callable(reader):raise EvidenceUnavailable('Closing native reader unavailable')
            remaining_timeout(15)
            def before_native():
                remaining_timeout(15)
                if callable(cancel):cancel()
                if self._closing_round_owner(fence)!=before:
                    raise RoundRuntimeBlocked('Closing native round owner changed')
            task=asyncio.create_task(reader(binding['generation'],before_native=before_native))
            flight={'scope':scope,'task':task}
            self._continuous_native_flight=flight
            created=True
        task=flight['task']
        timeout=remaining_timeout(15)
        try:value=await asyncio.wait_for(asyncio.shield(task),timeout=timeout)
        except asyncio.TimeoutError:
            if created:
                # The creator drains its bounded native IO before scenario cleanup.
                # A short-budget joiner may detach from another caller's capture.
                try:await task
                except Exception:pass
            raise
        except asyncio.CancelledError:
            # A cancelled sampler drains its exact capture; it never starts another.
            try:await task
            finally:raise
        remaining_timeout(15)
        after=await asyncio.to_thread(self._closing_round_owner,fence)
        if before!=after:raise RoundRuntimeBlocked('Closing native round owner changed')
        return value
