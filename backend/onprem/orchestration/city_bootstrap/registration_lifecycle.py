"""Dispatch bootstrap registration batches and observe their admission and status."""
from backend.onprem.core.errors import EvidenceIntegrityFault


def pending_ue_targets(states, commands):
    """Count identities, not observations: one UE occupies at most one slot.

    An uncertain send still occupies its slot after restart or an absence
    observation. Only fresh correlated registration settles it; absence is not
    evidence that the send never happened. Typed not-sent receipts do not occupy
    a dispatch slot, though independent pending/unknown census evidence does.
    """
    pending = {ue for ue, state in states.items() if state in {'pending', 'unknown'}}
    for key, command in commands.items():
        if not key.startswith('ue:'):
            continue
        ue = key[3:]
        if ue not in states or command.get('state') not in {'prepared', 'dispatch-unknown', 'not-sent'}:
            raise EvidenceIntegrityFault('Bootstrap dispatch journal scope or state is unknown')
        if command['state'] in {'prepared', 'dispatch-unknown'} and states[ue] != 'registered':
            pending.add(ue)
    return frozenset(pending)

from backend.onprem.core.errors import EvidenceError
from backend.onprem.core.errors import EvidenceConflict, EvidenceUnavailable
import asyncio
import json
import re
from backend.onprem.runtime.sources.observation_scope import DispatchObservation as _DispatchObservation
from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis, BootstrapInfrastructureProgress


class _BootstrapNativeDispatchMixin:
    async def _dispatch(self, target, kind, record, *, deadline, run_identity, decision, _observation=None):
        if self.ports.bootstrap_phase == 'core-infrastructure' and kind != 'core':
            raise EvidenceConflict('Core infrastructure phase cannot dispatch RAN or UE')
        command_key = kind + ':' + target
        old = record['commands'].get(command_key)
        prepared_resume = kind != 'ue' and old and old['state'] == 'prepared'
        if old and not prepared_resume and (old['state'] != 'not-sent' or old['attempt'] >= self.commission.policy.max_attempts_per_target):
            # Absence after an uncertain dispatch does not prove the old operation
            # was unsent. Do not replay NAS or native resource creation.
            return
        if kind == 'ue':
            delay = self.repository.bootstrap_pacing_delay(record['schedule'], now=self.clock())
            if delay:
                await self.sleep(delay)
            # A different process may have advanced while this coroutine slept.
            # Read again; the later SQLite CAS enforces both timing and identity.
            record = self.repository.bootstrap_record()
            old = record['commands'].get(command_key)
            if old and (old['state'] != 'not-sent' or old['attempt'] >= self.commission.policy.max_attempts_per_target):
                return
        if kind != 'core':
            await self.adopt_population(deadline=deadline)
        self.preflight(infrastructure=kind == 'core')
        operation_id = self.commission.digest + ':' + command_key
        if kind != 'ue' and callable(self.ports.infrastructure_operation_id):
            cutoff, timeout = self._budget(self.commission.observation_operation_timeout_ms / 1000, deadline)
            operation_id = await asyncio.wait_for(asyncio.to_thread(self.ports.infrastructure_operation_id,
                self.commission,target,kind,deadline=cutoff),timeout)
            if type(operation_id) is not str or not operation_id.strip():
                raise EvidenceConflict('Exact infrastructure operation identity required')
        if old and old['operationId'] != operation_id:
            raise EvidenceConflict('Infrastructure operation lineage changed')
        if _observation is None:
            latest, states = await self.census(allow_infrastructure=kind != 'ue', deadline=deadline)
        else:
            # Preserve the operation deadline, not an evidence age/TTL. All
            # mutable preflight authorities above and native writer fences below
            # remain mandatory even when this read is not repeated.
            self._budget(self.commission.observation_operation_timeout_ms / 1000, deadline)
            if type(_observation) is not _DispatchObservation or kind != 'core':
                raise EvidenceConflict('Exact same-pass core dispatch observation required')
            latest, states = _observation.take(self,self.repository.bootstrap_record(),target=target,kind=kind)
            checked = (latest.inspect_infrastructure(self.commission,now=self.clock())
                       if latest.infrastructure_evidence is not None else latest.inspect(self.commission,now=self.clock()))
            if checked != states:
                raise EvidenceUnavailable('Same-pass dispatch classifications changed')
        infrastructure_only = latest.infrastructure_evidence is not None
        if infrastructure_only and any(key.startswith('ue:') for key in record['commands']):
            raise EvidenceConflict('Prior UE dispatch blocks restricted infrastructure progression')
        if ((not infrastructure_only and any(state in {'unknown', 'failed'} for state in states.values()))
                or any(t.state in {'unknown', 'failed'} for t in latest.targets)):
            raise EvidenceUnavailable('Fresh bootstrap evidence requires reconciliation before further sends')
        absent = states.get(target) == 'absent' if kind == 'ue' else any(
            t.target_id == target and (t.state == 'absent' or
                (prepared_resume and t.state == 'pending' and t.resumable)) for t in latest.targets)
        # Later sends use a new full cut. The first same-pass send carries its
        # complete scheduling cut into the unchanged native/version closing guards.
        dependencies = (all(t.state == 'ready' for t in latest.targets if t.kind != 'ran')
                        if kind != 'core' else latest.dependencies_ready(target))
        if kind == 'ran':
            dependencies = dependencies and latest.dependencies_ready(target)
        if kind == 'ue':
            dependencies = dependencies and all(t.state == 'ready' for t in latest.targets if t.kind == 'ran')
        if not absent or not dependencies:
            raise EvidenceUnavailable('Fresh pre-dispatch prerequisites changed')
        # Re-evaluate per send, not merely per manual pass. The subsequent
        # journal CAS rejects concurrent writers using this command snapshot.
        if kind == 'ue' and len(pending_ue_targets(states, record['commands'])) >= self.commission.policy.max_pending:
            raise EvidenceUnavailable('Bootstrap pending registration capacity exhausted')
        # The full artifact byte/capability check ran immediately before this
        # census. Repeating it here can consume the entire evidence lifetime.
        # Recheck all mutable ownership/repository/driver authorities; actual
        # native executors retain their own per-image admission and final guard.
        self.preflight(infrastructure=kind == 'core', artifacts=False)
        admitted_registration = kind == 'ue' and callable(self.ports.dispatch_registration)
        manifest = self.registration_manifest(target, record) if kind == 'ue' else None
        def begin_current_decision():
            basis = BootstrapCurrentBasis.create(operation_id=operation_id,commission=self.commission,
                census=latest,run_identity=run_identity)
            basis_record = basis.to_record()
            current_record = self.repository.bootstrap_record()
            try:
                version = self.repository.bootstrap_observe(self.commission.digest,self.summary(latest,states),
                    current_basis=basis,expected_version=current_record['decisionVersion'],
                    action=dict(kind=kind,targetId=target))
            except BaseException:
                basis.revoke()
                raise
            decision.update(basis=basis,record=basis_record,version=version,operationId=operation_id)
            basis.bind_current_guard(lambda: self.repository.check_bootstrap_current_basis(self.commission.digest,
                operation_id=operation_id,expected_version=version,basis_record=basis_record))
            return basis
        def child_result(value):
            if type(value) is BootstrapInfrastructureProgress:
                if (value._dispatch_run is not run_identity or value.operation_id!=operation_id
                        or value.target_id!=target or value.kind!=kind or value._invocation is not None):
                    raise EvidenceIntegrityFault('Exact infrastructure slice result required')
                decision['infrastructureProgress']=value
                return value.receipt()
            return value
        if kind != 'ue':
            basis = begin_current_decision()
        if prepared_resume and callable(self.ports.validate_infrastructure_resume):
            cutoff, timeout = self._budget(self.commission.observation_operation_timeout_ms / 1000, deadline)
            validated = await asyncio.wait_for(asyncio.to_thread(self.ports.validate_infrastructure_resume,
                self.commission, target, kind, old, deadline=cutoff), timeout)
            if validated is not None:
                raise EvidenceIntegrityFault('Infrastructure resume validator must raise on uncertainty')
            # The exact persisted parent is immutable. The trusted validator
            # proves its current bridge; prepare revalidates before child work.
            cutoff, _ = self._budget(self.ports.infrastructure_resource_timeout_ms / 1000, deadline)
            decision['childReceipt'] = child_result(await asyncio.to_thread(self.ports.prepare_infrastructure,
                self.commission, target, kind, latest, old, deadline=cutoff,
                current_basis=basis,run_identity=run_identity))
            return
        if prepared_resume and (callable(self.ports.infrastructure_operation_id)
                or callable(self.ports.continue_infrastructure)):
            raise EvidenceIntegrityFault('Infrastructure continuation resume validator required')
        receipt = dict(operationId=operation_id,
                       state='dispatch-unknown' if kind == 'ue' and not admitted_registration else 'prepared',
                       attempt=old['attempt'] if prepared_resume else old['attempt'] + 1 if old else 1,
                       snapshotRevision=latest.revision, observedAt=latest.observed_at,
                       evidenceRefs=list(latest.census_refs))
        if admitted_registration:
            from backend.onprem.runtime.ue.registration_driver import bootstrap_registration_manifest
            manifest, receipt['nativeRequestSha256'] = bootstrap_registration_manifest(
                manifest, receipt['operationId'])
        if kind != 'ue':
            binding = self.ports.infrastructure_binding(target, kind)
            if (type(binding) is not dict or set(binding) != {'deploymentPlanSha256', 'renderedManifestSha256'}
                    or any(not isinstance(value, str) or re.fullmatch(r'[0-9a-f]{64}', value) is None
                           for value in binding.values())):
                raise EvidenceIntegrityFault('Exact commissioned infrastructure plan binding required')
            receipt.update(binding)
        commands = self.repository.bootstrap_checkpoint(self.commission.digest, command_key,
            expected_revision=record['populationRevision'], expected_commands=record['commands'], value=receipt,
            pacing=dict(burst=self.commission.policy.launch_burst, tempo=self.commission.policy.tempo_ms / 1000,
                        interval=self.commission.policy.batch_interval_seconds) if kind == 'ue' else None,
            now=self.clock() if kind == 'ue' else None)
        if kind == 'ue':
            # Reserve the complete durable command + pacing slot atomically
            # before the final write-authorizing opening cut. The preceding
            # observation remains the prepared receipt's honest provenance.
            # Cancellation/failed observation retains this exact unsent/unknown
            # hold; only the existing explicit reconciliation may release it.
            reserved = self.repository.bootstrap_record()
            latest, states = await self.census(allow_infrastructure=False, deadline=deadline)
            if (self.repository.bootstrap_record() != reserved
                    or reserved['commands'].get(command_key) != receipt
                    or reserved['schedule'].get('activeTarget') != command_key):
                raise EvidenceUnavailable('Reserved resident command or pacing changed during observation')
            if (states.get(target) != 'absent'
                    or any(state in {'unknown','failed'} for state in states.values())
                    or any(t.state != 'ready' for t in latest.targets)):
                raise EvidenceUnavailable('Reserved resident prerequisites changed before dispatch')
            # The exact new slot is already counted. Other pending identities
            # must still fit the original policy; no operation-wide exemption.
            pending = pending_ue_targets(states, reserved['commands'])
            if target not in pending or len(pending) > self.commission.policy.max_pending:
                raise EvidenceUnavailable('Bootstrap pending registration capacity exhausted')
            self.preflight(infrastructure=False, artifacts=False)
            basis = begin_current_decision()
        if kind != 'ue':
            cutoff, _ = self._budget(self.ports.infrastructure_resource_timeout_ms / 1000, deadline)
            decision['childReceipt'] = child_result(await asyncio.to_thread(self.ports.prepare_infrastructure, self.commission, target, kind, latest, receipt,
                                   deadline=cutoff,current_basis=basis,run_identity=run_identity))
            return
        if admitted_registration:
            # Admission, bounded observation and physical readback form one
            # deployment operation. Only the dispatcher's native CREATE uses
            # the narrower control-command budget.
            cutoff, _ = self._budget(self.ports.infrastructure_resource_timeout_ms / 1000, deadline)
            decision['childReceipt'] = await asyncio.to_thread(self.ports.dispatch_registration,
                self.commission,target,manifest,receipt,deadline=cutoff,current_basis=basis,run_identity=run_identity)
            self.settle_dispatch(command_key, receipt['operationId'])
            return
        binding = next(b for b in self.commission.bindings if b.ue_id == target)
        generation = max(1, record['populationRevision'])
        driver = self.controller.driver
        from backend.onprem.core.native_dispatch import KubeadmMutationKind, not_sent_proof
        body = json.dumps(manifest)
        mutation = driver._prepare_mutation(KubeadmMutationKind.POD_CREATE,
            {'bootstrapCommissionDigest': self.commission.digest, 'operationId': receipt['operationId'],
             'generation': generation, 'ueId': binding.ue_id, 'manifest': manifest},
            ['kubectl', '--context', driver.context, '--namespace', driver.namespace, 'create', '-f', '-', '-o', 'json'],
            input_text=body)
        try:
            _, native_timeout = self._budget(self.commission.registration.control_timeout_ms / 1000, deadline)
            result = await asyncio.to_thread(driver._dispatch_prepared, mutation,
                input=body, text=True, capture_output=True,
                timeout=native_timeout, check=False)
            driver._kubectl_result(result)
            self.settle_dispatch(command_key, receipt['operationId'])
        except EvidenceError as error:
            exc = not_sent_proof(error)
            if exc is None:
                raise
            if exc.matches(mutation):
                self.repository.bootstrap_checkpoint(self.commission.digest, command_key,
                    expected_revision=record['populationRevision'], expected_commands=commands,
                    value=dict(receipt, state='not-sent', rejectedRequestSha256=exc.mutation.request_sha256))
                self.settle_dispatch(command_key, receipt['operationId'])
            raise

    def registration_manifest(self, target, record, *, read_placement=None):
        """One commissioned manifest compiler for admission and native dispatch."""
        binding = next(b for b in self.commission.bindings if b.ue_id == target)
        from backend.onprem.domain.city.startup import commission_serving_gnb
        # bootstrap.accessMode decides the gNB: fixed bootstrap gNB or nearest deployed gNB.
        gnb = commission_serving_gnb(self.commission, target)
        shard = dict(slice=binding.native_access_slice, credentialGroup=binding.credential_group,
                     supis=[binding.supi], lifecycleOwner='resident-population', spatialAccess={'endpoint': gnb['workload']})
        generation = max(1, record['populationRevision'])
        driver = self.controller.driver
        manifest = driver.pod_manifest(generation, self.commission.bindings.index(binding), shard)
        if callable(self.ports.dispatch_registration):
            if not callable(self.ports.registration_placement):
                raise EvidenceUnavailable('Exact commissioned resident host placement unavailable')
            placement = (self.ports.registration_placement(self.commission)
                         if read_placement is None else read_placement)
            if (type(placement) is not dict or set(placement) not in ({'nodeName'}, {'nodeSelector'})
                    or ('nodeName' in placement and (not isinstance(placement['nodeName'], str)
                                                    or not placement['nodeName']))
                    or ('nodeSelector' in placement and (type(placement['nodeSelector']) is not dict
                        or set(placement['nodeSelector']) != {'kubernetes.io/hostname'}
                        or not isinstance(placement['nodeSelector']['kubernetes.io/hostname'], str)
                        or not placement['nodeSelector']['kubernetes.io/hostname']))):
                raise EvidenceIntegrityFault('Exact single-host resident placement required')
            # The legacy generic RAN-role selector is not physical authority.
            manifest['spec'].pop('nodeName', None)
            manifest['spec'].pop('nodeSelector', None)
            manifest['spec'].update(placement)
        identity = self.commission.city.profile(self.commission.city.definition.ues.identity_profile_ref, 'identity')
        profile = identity.resident_pod
        if profile is None or driver.resident_pod_profile != profile:
            raise EvidenceIntegrityFault('Explicit commissioned residentPod required')
        profile.validate(identity.per_ue_resources, self.commission.policy.ue_memory_limit_bytes)
        from backend.onprem.runtime.resources.city_deployment_executor import CityDeploymentExecutor
        if (CityDeploymentExecutor._pod_amount(manifest['spec']) != identity.per_ue_resources
                or {c['name'] for c in manifest['spec']['containers']} != {'ue', 'traffic'}
                or [c['name'] for c in manifest['spec']['initContainers']] != ['config']):
            raise EvidenceIntegrityFault('Rendered resident whole-Pod budget mismatch')
        profile.validate_manifest(manifest['spec'])
        return manifest

    def settle_dispatch(self, target, operation_id):
        self.repository.bootstrap_settle_dispatch(self.commission.digest, target, operation_id=operation_id,
            now=self.clock(), tempo=self.commission.policy.tempo_ms / 1000,
            interval=self.commission.policy.batch_interval_seconds)

import subprocess
import time


class _BootstrapRegistrationBatchMixin:
    def _registration_batch_response(self, receipt):
        if receipt is None:
            return {'code': 'registration_batch_not_found'}, 404
        value = dict(receipt, commissionDigest=self.commission.digest,
            configRevision=self.commission.city.config_revision,
            expectedUes=receipt['requestedUes'],
            evidenceScope='selected-ue-registration', applicationTrafficEligible=False,
            aiAdjustmentEligible=False,
            perUe=[dict(row, sliceAuthorizationVerified=row['state'] == 'registered')
                   for row in receipt['perUe']])
        if receipt['status'] == 'rejected':
            from backend.onprem.core.errors import HTTP_STATUS, EvidenceConflict, EvidenceIntegrityFault
            for kind in (EvidenceConflict, EvidenceIntegrityFault):
                status, code, detail = HTTP_STATUS[kind]
                if receipt['reasonCode'] == code:
                    return dict(value, error=code, detail=detail), status
        if receipt['complete']:
            return value, 200
        retry = self._registration_admission_retries.get(receipt['operationId']) if receipt['status'] == 'admitting' else None
        if receipt['status'] in {'admitting', 'pending'} and receipt.get('reasonCode') == 'registration_batch_dispatch_deferred':
            retry = dict(reasonCode=receipt['reasonCode'])
        if retry is not None and value['status'] in {'admitting', 'pending'}:
            # Not terminal: the same Idempotency-Key resumes admission once the evidence is available again.
            from backend.onprem.core.errors import HTTP_STATUS
            status, code, detail = HTTP_STATUS[EvidenceUnavailable]
            return dict(value, error=code, detail=detail,
                        admissionRetry=dict(retry, retryable=True, resend='same Idempotency-Key')), status
        return value, 409 if receipt['status'] in {'rejected', 'failed'} else 202

    async def registration_batch_status(self, operation_id):
        repository = self.registration_batch_repository
        if repository is None:
            return {'code': 'registration_batch_unavailable'}, 503
        receipt = await asyncio.to_thread(repository.registration_batch, operation_id)
        if receipt is not None and receipt.get('commissionDigest') != self.commission.digest:
            return {'code': 'registration_batch_not_found'}, 404
        return self._registration_batch_response(receipt)

    async def start_registration_batch(self, ue_ids, *, idempotency_key):
        """Wait for a real verified receipt within the HTTP budget; work is durable."""
        started = time.monotonic()
        repository = self.registration_batch_repository
        if repository is None or self.registration_batch_adapter is None:
            return {'code': 'registration_batch_unavailable'}, 503
        if (not ue_ids or len(set(ue_ids)) != len(ue_ids)
                or not set(ue_ids) <= {binding.ue_id for binding in self.commission.bindings}):
            return {'code': 'registration_batch_invalid_ues'}, 422
        selected = tuple(sorted(ue_ids))
        try:
            receipt = await asyncio.to_thread(repository.registration_batch_by_key,
                                               self.commission.digest, idempotency_key)
            request_replayed = receipt is not None
            if receipt is None:
                receipt = await asyncio.to_thread(repository.begin_registration_batch,
                                                   self.commission.digest, idempotency_key, selected)
                request_replayed = not receipt.pop('requestCreated')
            elif tuple(row['ueId'] for row in receipt['perUe']) != selected:
                return {'code': 'registration_batch_request_conflict'}, 409
        except ValueError:
            return {'code': 'registration_batch_request_conflict'}, 409
        operation_id = receipt['operationId']
        if receipt['complete'] or receipt['status'] in {'failed', 'rejected'}:
            value, code = self._registration_batch_response(receipt)
            return dict(value, requestReplayed=request_replayed), code
        task = self._registration_batch_tasks.get(operation_id)
        if task is None:
            task = asyncio.create_task(self._run_registration_batch(operation_id, selected, idempotency_key))
            self._registration_batch_tasks[operation_id] = task
            task.add_done_callback(lambda finished: self._registration_batch_finished(operation_id, finished))
        done, _ = await asyncio.wait({task}, timeout=max(0, started + 30 - time.monotonic()))
        value, code = await self.registration_batch_status(operation_id)
        value = dict(value, requestReplayed=request_replayed)
        if code == 200 and (not done or time.monotonic() - started > 30):
            return dict(value, requestWaitElapsed=True), 202
        return value, code

    @classmethod
    async def _batch_call(cls, operation_id, phase, operation, *args, target=None, **kwargs):
        started = time.monotonic()
        outcome = 'complete'
        try:
            return await asyncio.to_thread(operation, *args, **kwargs)
        except BaseException:
            outcome = 'interrupted'
            raise
        finally:
            cls._log_registration_timing(operation_id, phase, started, target=target, outcome=outcome)

    def _wake_registration_dispatch(self):
        self._registration_dispatch_changed.set()
        self._registration_dispatch_changed = asyncio.Event()

    async def _close_registration_observation(self, binding):
        close = getattr(self.registration_batch_adapter, 'close_observation', None)
        if binding is not None and callable(close):
            await asyncio.to_thread(close, binding)

    def _admit_registration_batch(self, operation_id, ue_ids, idempotency_key, deadline):
        adapter = self.registration_batch_adapter
        # The adapter verifies every distinct exact image from the manifests
        # that will be sent. Avoid a duplicate native verification here.
        self.preflight(artifacts=False)
        queued_at = time.monotonic()
        with adapter.admission_scope():
            self._log_registration_timing(operation_id, 'deployment-lock-wait', queued_at)
            record = self.repository.bootstrap_record()
            if record['schedule'].get('activeTarget'):
                raise EvidenceIntegrityFault('Previous bootstrap dispatch requires reconciliation')
            prepared = adapter.prepare(ue_ids, deadline=deadline)
            admission = {'admission': prepared['admission']} if 'admission' in prepared else {}
            started = time.monotonic()
            outcome = 'interrupted'
            try:
                self.registration_batch_repository.reserve_registration_batch(
                    commission_digest=self.commission.digest, idempotency_key=idempotency_key,
                    targets=prepared['targets'], capacity=prepared['capacity'],
                    node_hostname=prepared.get('node_hostname'), **admission)
                outcome = 'complete'
            finally:
                self._log_registration_timing(operation_id, 'admission-ledger', started, outcome=outcome)
                close = getattr(adapter, 'close_observation', None)
                if outcome != 'complete' and callable(close):
                    close(prepared['binding'])
        return prepared['binding']

    async def _dispatch_registration_batch(self, operation_id, binding):
        repository, adapter = self.registration_batch_repository, self.registration_batch_adapter
        rows = await asyncio.to_thread(repository.registration_batch_operations, operation_id)
        unfinished = [row for row in rows if row['status'] in {'pending', 'dispatch_unknown'}]
        if unfinished:
            await self._confirm_native_registration_group(operation_id, unfinished, binding, reconciling=True)
            rows = await asyncio.to_thread(repository.registration_batch_operations, operation_id)
            if any(row['status'] in {'pending', 'dispatch_unknown'} for row in rows):
                return
        candidates = tuple(row['ue_id'] for row in rows if row['status'] == 'held')
        if any(row['status'] == 'failed' for row in rows):
            await asyncio.to_thread(repository.stop_registration_batch_unsent, operation_id)
            return
        resumed = bool(candidates) and binding is None
        if resumed:
            cutoff, _ = self._budget(self.commission.observation_operation_timeout_ms / 1000)
            binding = await self._batch_call(operation_id, 'resume-basis', adapter.resume_dispatch,
                                              operation_id, candidates, deadline=cutoff)
        try:
            await self._dispatch_registration_targets(operation_id, candidates, binding)
        finally:
            if resumed:
                await self._close_registration_observation(binding)

    async def _dispatch_registration_targets(self, operation_id, candidates, binding):
        repository, adapter = self.registration_batch_repository, self.registration_batch_adapter
        policy, profile = self.commission.policy, self.commission.registration
        max_pending = min(5, policy.max_pending)
        launch_burst = min(5, policy.launch_burst)
        prepare = getattr(adapter, 'prepare_dispatch', None)
        workers = set()
        try:
            for ue_id in candidates:
                cutoff, _ = self._budget((profile.control_timeout_ms + profile.registration_timeout_ms) / 1000)
                claim = None
                prepared = {}
                if callable(prepare):
                    ticket = await self._batch_call(operation_id, 'dispatch-preflight', prepare,
                        operation_id, ue_id, binding, target=ue_id, deadline=cutoff)
                    prepared['prepared'] = ticket
                while time.monotonic() < cutoff:
                    dispatch_changed = self._registration_dispatch_changed
                    finished = {worker for worker in workers if worker.done()}
                    workers.difference_update(finished)
                    if not all(await asyncio.gather(*finished)):
                        break
                    if len(workers) >= max_pending:
                        await asyncio.wait(workers, timeout=max(0, cutoff - time.monotonic()),
                                           return_when=asyncio.FIRST_COMPLETED)
                        continue
                    slot_started = time.monotonic()
                    claim, rate_wait = await asyncio.to_thread(repository.claim_registration_batch_target,
                        operation_id, ue_id, max_pending=max_pending, launch_burst=launch_burst,
                        tempo_seconds=policy.tempo_ms / 1000, batch_interval_seconds=policy.batch_interval_seconds,
                        return_wait=True)
                    if claim is not None:
                        self._log_registration_timing(operation_id, 'dispatch-claim', slot_started, target=ue_id)
                        if callable(prepare):
                            loop = asyncio.get_running_loop()
                            def on_entered(target=ue_id, armed_at=time.monotonic()):
                                self._log_registration_timing(operation_id, 'dispatch-arm-to-transport', armed_at,
                                                              target=target)
                                loop.call_soon_threadsafe(self._wake_registration_dispatch)
                            prepared['on_dispatch_entered'] = on_entered
                        break
                    # Changes from workers in this process wake this wait. An
                    # external writer has no local event, so bound its poll.
                    delay = min(rate_wait if rate_wait is not None else .25,
                                max(0, cutoff - time.monotonic()))
                    try:
                        await asyncio.wait_for(dispatch_changed.wait(), timeout=delay)
                    except TimeoutError:
                        pass
                if claim is None:
                    break
                worker = asyncio.create_task(self._register_batch_target(
                    operation_id, ue_id, claim, binding, cutoff, **prepared))
                worker.add_done_callback(lambda _: self._wake_registration_dispatch())
                workers.add(worker)
        finally:
            # Drain already-sent operations even when a later claim is denied
            # or fails. Each worker persists its own deployment and NAS result.
            outcomes = await asyncio.gather(*workers, return_exceptions=True)
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                raise outcome
        rows = await asyncio.to_thread(repository.registration_batch_operations, operation_id)
        if any(row['status'] == 'failed' for row in rows):
            await asyncio.to_thread(repository.stop_registration_batch_unsent, operation_id)
        elif (all(row['status'] in {'registered', 'awaiting_verification'} for row in rows)
              and any(row['status'] == 'awaiting_verification' for row in rows)):
            await self._verify_registration_batch(operation_id, rows, binding)

    async def _register_batch_target(self, operation_id, ue_id, claim, binding, deadline, **prepared):
        sent = await self._create_registration_batch_target(operation_id, ue_id, claim, binding, deadline, **prepared)
        row = await asyncio.to_thread(self.registration_batch_repository.registration_batch_operation,
                                      operation_id, ue_id)
        return await self._confirm_native_registration_group(
            operation_id, (row,), binding, retry_readback={ue_id} if sent and row['status'] == 'dispatch_unknown' else ())

    async def _record_registration_deployment(self, operation_id, ue_id, *, deadline):
        adapter, repository = self.registration_batch_adapter, self.registration_batch_repository
        receipt = await self._batch_call(operation_id, 'pod-readback', adapter.readback,
                                         operation_id, ue_id, target=ue_id, deadline=deadline)
        await self._batch_call(operation_id, 'capacity-commit', repository.record_registration_batch_deployment,
                               operation_id, ue_id, receipt, target=ue_id)

    async def _confirm_native_registration_group(self, operation_id, rows, binding, *, retry_readback=(), reconciling=False):
        if not rows:
            return
        repository, adapter = self.registration_batch_repository, self.registration_batch_adapter
        timeout_ms = (self.commission.observation_operation_timeout_ms if reconciling
                      else self.commission.registration.registration_timeout_ms)
        cutoff, _ = self._budget(timeout_ms / 1000)
        watch = getattr(adapter, 'wait_for_pods', None)
        if retry_readback and callable(watch):
            try:
                await self._batch_call(operation_id, 'pod-watch', watch, operation_id,
                                       tuple(sorted(retry_readback)), deadline=cutoff, binding=binding)
            except (EvidenceUnavailable, OSError, subprocess.TimeoutExpired):
                # A missing hint never replaces independent physical readback.
                pass

        async def readback(row):
            if row['status'] == 'pending':
                return row['ue_id']
            while time.monotonic() < cutoff:
                try:
                    await self._record_registration_deployment(operation_id, row['ue_id'], deadline=cutoff)
                    return row['ue_id']
                except (EvidenceUnavailable, OSError, subprocess.TimeoutExpired):
                    if row['ue_id'] not in retry_readback or time.monotonic() >= cutoff:
                        break
                    await self.sleep(min(.25, max(0, cutoff - time.monotonic())))
            return None

        remaining = {ue for ue in await asyncio.gather(*(readback(row) for row in rows)) if ue is not None}
        expected = {row['ue_id'] for row in rows}
        registered = set()
        target = rows[0]['ue_id'] if len(rows) == 1 else None
        while remaining and time.monotonic() < cutoff:
            observed = await self._batch_call(operation_id, 'native-registration', adapter.observe_native,
                operation_id, tuple(sorted(remaining)), target=target, deadline=cutoff, binding=binding)
            for ue_id in tuple(sorted(remaining)):
                row = observed.get(ue_id, {})
                if row.get('state') == 'registered':
                    details = {'native_details': row['native_details']} if 'native_details' in row else {}
                    await self._batch_call(operation_id, 'native-registration-commit',
                        repository.record_registration_batch_native, operation_id, ue_id, target=ue_id,
                        pod_uid=row['pod_uid'], evidence_ref=row['evidence_ref'], **details)
                    self._wake_registration_dispatch()
                    remaining.remove(ue_id)
                    registered.add(ue_id)
                elif row.get('state') == 'failed' and row.get('evidence_ref'):
                    await asyncio.to_thread(repository.fail_registration_batch_target, operation_id, ue_id,
                                            pod_uid=row['pod_uid'], evidence_ref=row['evidence_ref'])
                    remaining.remove(ue_id)
            if remaining and time.monotonic() < cutoff:
                await self.sleep(min(.25, max(0, cutoff - time.monotonic())))
        return registered == expected

    async def _verify_registration_batch(self, operation_id, rows, binding):
        from backend.onprem.domain.evidence.registration import RegistrationEvidenceUnavailable
        repository, adapter = self.registration_batch_repository, self.registration_batch_adapter
        cutoff, _ = self._budget(self.commission.observation_operation_timeout_ms / 1000)
        selection = tuple(sorted(row['ue_id'] for row in rows))
        checkpoints = {row['ue_id']: (row['native_details'], row['native_evidence_ref'])
                       for row in rows if row.get('status') == 'awaiting_verification'
                       and row.get('native_evidence_ref') and 'pod_identity' in row.get('native_details', {})}
        checkpoint_args = {'checkpoints': checkpoints} if binding is not None and checkpoints else {}
        while time.monotonic() < cutoff:
            try:
                observed = await self._batch_call(operation_id, 'batch-nssai-verification', adapter.observe,
                                                   selection, deadline=cutoff, binding=binding, **checkpoint_args)
            except RegistrationEvidenceUnavailable as error:
                # UE state can change between the opening and closing reads
                # while a batch is registering. Discard that whole read frame.
                if error.reason not in {'native_membership_or_projection_changed',
                        'atomic_registration_membership_changed', 'native_ue_incarnation_or_state_changed',
                        'resident_pod_lifecycle_changed_during_census'}:
                    raise
                await self.sleep(min(.25, max(0, cutoff - time.monotonic())))
                continue
            if set(observed) == set(selection) and all(row['state'] == 'registered' for row in observed.values()):
                await self._batch_call(operation_id, 'batch-nssai-commit', repository.verify_registration_batch,
                                       operation_id, observed)
            return

import math
from backend.onprem.domain.city.bootstrap import BootstrapCommission
from backend.onprem.domain.evidence.bootstrap import BootstrapCensus
from backend.onprem.orchestration.census.bootstrap_evidence import BootstrapPorts


class _BootstrapStatusMixin:
    def preflight(self, *, read_only=False, infrastructure=False, artifacts=True):
        if type(self.commission) is not BootstrapCommission or type(self.ports) is not BootstrapPorts or self.repository is None:
            raise EvidenceIntegrityFault('Validated compiled city and trusted bootstrap ports are not commissioned')
        if read_only:
            self.ports.validate_read(self.commission)
        else:
            self.ports.validate(self.commission)
        check = (self.repository.check_bootstrap_infrastructure
                 if infrastructure and (self.ports.adopt_population is not None or self.ports.bootstrap_phase == 'core-infrastructure')
                 else self.repository.check_bootstrap)
        check(self.commission.binding)
        if not read_only and (self.guard is None or self.guard()):
            raise EvidenceConflict('Bootstrap application ownership admission blocked')
        if self.ports.ownership_guard(self.commission) is not None:
            raise EvidenceIntegrityFault('Bootstrap ownership guard must raise on uncertainty')
        if self.commission.count and not read_only and self.ports.bootstrap_phase == 'full':
            from backend.onprem.runtime.ue.registration_driver import ResidentFreeRanKubeadmDriver
            driver = self.controller.driver
            if (type(driver) is not ResidentFreeRanKubeadmDriver or driver.registration_profile != self.commission.registration
                    or driver.traffic_enabled or driver._final_mutation_guard is not self.ports.final_mutation_guard
                    or (driver.context, driver.namespace, driver.init_image) !=
                       (self.commission.context, self.commission.namespace, self.commission.init_image)):
                raise EvidenceIntegrityFault('Commissioned resident registration-only driver required; legacy factory rejected')
            identity = self.commission.city.profile(self.commission.city.definition.ues.identity_profile_ref, 'identity')
            if identity.resident_pod is None or driver.resident_pod_profile != identity.resident_pod:
                raise EvidenceIntegrityFault('Commissioned idle manager and exact container budgets required')
            if artifacts and self.ports.artifact_admission(self.commission.registration.image) is not None:
                raise EvidenceIntegrityFault('Artifact trust admission rejected')
            if artifacts and self.ports.artifact_admission(self.commission.init_image) is not None:
                raise EvidenceIntegrityFault('Init artifact trust admission rejected')
            if artifacts and self.ports.artifact_admission(identity.resident_pod.traffic_manager_image) is not None:
                raise EvidenceIntegrityFault('Traffic manager artifact trust admission rejected')
        current = self.controller.store.current()
        if current and current.get('allocation'):
            raise EvidenceIntegrityFault('Existing generation requires exact resident ownership migration')

    @staticmethod
    def _budget(seconds, deadline=None):
        cutoff = time.monotonic() + seconds
        if deadline is not None:
            if type(deadline) not in (int, float) or not math.isfinite(deadline):
                raise EvidenceIntegrityFault('Inherited bootstrap deadline invalid')
            cutoff = min(cutoff, deadline)
        remaining = cutoff - time.monotonic()
        if remaining <= 0:
            raise EvidenceUnavailable('Inherited bootstrap deadline expired')
        return cutoff, remaining

    def _classify_census(self,raw,*,allow_infrastructure):
        if type(raw) is not BootstrapCensus:
            raise EvidenceUnavailable('Typed complete native bootstrap census required')
        if allow_infrastructure and raw.infrastructure_evidence is not None:
            return raw, raw.inspect_infrastructure(self.commission, now=self.clock())
        return raw, raw.inspect(self.commission, now=self.clock())

    def summary(self, census, states):
        ready_targets = all(r.state == 'ready' for r in census.targets)
        registered = sum(s == 'registered' for s in states.values())
        core_only = self.ports.bootstrap_phase == 'core-infrastructure'
        complete = not core_only and census.complete is True and ready_targets and registered == self.commission.count
        unknown = sum(s == 'unknown' for s in states.values())
        state = ('ready' if complete else 'partial' if registered or any(r.state == 'ready' for r in census.targets)
                 else 'unknown' if unknown or any(r.state == 'unknown' for r in census.targets) else 'pending')
        return dict(state=state, stage='core-infrastructure' if core_only else None if complete else 'bootstrap',
            bootstrapPhase=self.ports.bootstrap_phase,
            cityId=self.commission.city.definition.city_id, configDigest=self.commission.city.config_digest,
            configRevision=self.commission.city.config_revision, commissionDigest=self.commission.digest,
            snapshotRevision=census.revision, expectedUes=self.commission.count, registeredUes=registered,
            observedAt=census.observed_at,
            pendingUes=sum(s == 'pending' for s in states.values()), unknownUes=unknown,
            failedUes=sum(s == 'failed' for s in states.values()), absentUes=sum(s == 'absent' for s in states.values()),
            registrationStage='not-applicable' if self.commission.count == 0 else ('complete' if complete else 'incomplete'),
            mode='infrastructure-only' if self.commission.count == 0 else 'registration-only',
            aiAdjustmentEligible=False, applicationTrafficEligible=False,
            gateReason='no-ues' if self.commission.count == 0 else 'await-scenario-demand' if complete else 'bootstrap-incomplete',
            pduSessionCount=census.pdu_session_count, applicationJobCount=census.application_job_count,
            applicationServerCount=census.application_server_count,
            protocolEvidenceComplete=census.complete is True,
            evidenceScope='infrastructure-only' if census.infrastructure_evidence is not None else 'full-bootstrap',
            perUe=[dict(ueId=r.ue_id, state=states[r.ue_id], position=None, evidenceRef=r.evidence_ref) for r in census.ues],
            targets=[dict(targetId=t.target_id, state=t.state, evidenceRef=t.evidence_ref,
                          resumable=t.resumable, dependencies=list(t.dependencies)) for t in census.targets],
            evidenceRefs=list(census.census_refs), retryable=not complete)

    @staticmethod
    def blocked(reason):
        return dict(state='blocked', stage='bootstrap', message=reason, retryable=False,
                    aiAdjustmentEligible=False, applicationTrafficEligible=False,
                    gateReason='bootstrap-prerequisite-missing')

    def paused_summary(self, census, states, reason):
        result = self.summary(census, states)
        if result['state'] == 'ready':
            result.update(state='partial', stage='bootstrap', gateReason='bootstrap-incomplete', retryable=True)
        return dict(result, scheduleState='paused', scheduleReason=reason)

    def _reconciliation_request(self, state, reason):
        return dict(state=state, stage='bootstrap', retryable=True, gateReason=reason,
                    expectedUes=self.commission.count, cityId=self.commission.city.definition.city_id,
                    configRevision=self.commission.city.config_revision, configDigest=self.commission.city.config_digest,
                    commissionDigest=self.commission.digest, aiAdjustmentEligible=False, applicationTrafficEligible=False)

    def decision_history(self):
        """Read-only public diagnostic projection; no native payload or minting."""
        record = self.repository.bootstrap_record()
        basis_fields = {'schemaVersion','operationId','commissionDigest','configRevision','snapshotRevision',
            'evidenceRefs','observedAt','sourceCutDigest','reconciliationClaimId'}
        summary_fields = {'state','stage','bootstrapPhase','cityId','configDigest','configRevision','commissionDigest',
            'snapshotRevision','observedAt','expectedUes','registeredUes','pendingUes','unknownUes','failedUes',
            'absentUes','registrationStage','mode','gateReason','evidenceRefs','scheduleState','scheduleReason'}
        def basis(value):
            return {k:v for k,v in value.items() if k in basis_fields} if value is not None else None
        history = []
        for item in record['historicalDecisions']:
            summary = {k:v for k,v in item['summary'].items() if k in summary_fields}
            result = item['summary'].get('decisionResult')
            if type(result) is dict:
                fields = {'operationId','commandKey','parentOperationId','parentState','parentReceiptRef','childClaimId',
                    'childState','childReceiptRef','verified'}
                summary['decisionResult'] = {k:v for k,v in result.items() if k in fields
                    and (type(v) is str or k == 'verified' and type(v) is bool)}
            history.append(dict(schemaVersion=item['schemaVersion'],outcome=item['outcome'],
                action={k:v for k,v in item['action'].items() if k in {'kind','targetId'}},
                basisRef=item['basisRef'],basis=basis(item['basis']),observedAt=item['observedAt'],
                summary=summary,reason=item['reason']))
        return dict(currentBasis=basis(record['currentBasis']),currentBasisIsWriteAuthority=False,
            currentBasisRequiresReobserve=record['currentBasis'] is not None,
            decisionVersion=record['decisionVersion'],historicalDecisions=history)

from copy import deepcopy


class _StatusScenarioOwner(Exception):
    """The durable scenario superseded a read-only bootstrap status request."""


class _AdoptionObservation(_DispatchObservation):
    """One opening check in this uninterrupted pass, never adoption/write proof."""
    def __init__(self, owner, census, states, record):
        super().__init__(owner,census,states,record,target='population',kind='adopt-population')
        # Any event-loop handoff (including pacing/checkpoint awaits) expires the
        # continuation, not the data. The immediate adopt call takes it before
        # its first await. There is no wall-clock TTL or restartable record.
        asyncio.get_running_loop().call_soon(self.close)

    def take(self, owner, record):
        valid = (self.active and owner is self.owner and owner.commission is self.commission
                 and getattr(owner, '_adoption_observation', None) is self
                 and record == self.record and self.census == self.sealed_census)
        self.close()
        if not valid:
            raise EvidenceUnavailable('Same-pass adoption opening changed or closed')
        return self.census, deepcopy(self.states)
