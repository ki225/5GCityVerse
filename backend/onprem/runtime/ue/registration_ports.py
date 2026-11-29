from backend.onprem.core.errors import EvidenceError
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import time
from backend.onprem.core.native_dispatch import KubeadmMutation, KubeadmMutationKind
from backend.onprem.runtime.ue.registration_driver import (
    ResidentBootstrapDispatcher,
    bootstrap_registration_manifest,
)
from backend.onprem.runtime.ue.registration_driver import ResidentFreeRanKubeadmDriver, read_census_after_delete
from backend.onprem.runtime.ue.registration_batch import ResidentRegistrationBatchAdapter


def resident_image_reader(commission, repository, target):
    binding, = (b for b in commission.bindings if b.ue_id == target)

    def read(pod, supi):
        meta = pod.get('metadata', {})
        claim_id = meta.get('labels', {}).get('cityverse.io/deployment-claim')
        if not claim_id or supi != binding.supi:
            return None
        row = repository.deployment_claim_for_read(claim_id)
        if row is None:
            return None
        body = row['payload']
        replacement = body.get('resident_replacement')
        if not any(r and r.get('ue_image')
                   for r in [*body.get('resident_replacement_history', ()), replacement]):
            return None
        expected_uid = (replacement['old_uid'] if replacement['phase'].startswith('delete-')
                        else body['pod_uid'])
        owner = row['owner_ref'] if body.get('registration_batch_id') else commission.digest
        if (row['owner_kind'] != 'bootstrap' or row['owner_ref'] != owner
                or row['operation_id'] != owner + ':ue:' + target
                or meta.get('name') != body['request']['manifest']['metadata']['name']
                or meta.get('namespace') != commission.namespace or meta.get('uid') != expected_uid):
            raise EvidenceConflict('Resident image continuation Pod identity changed')
        manifest = repository.effective_deployment_manifest(claim_id)
        container, = (c for c in manifest['spec']['containers'] if c['name'] == 'ue')
        return container['image']
    return read


def make_bootstrap_registration_ports(context):
    """Compose the existing deployment ledger and resident driver, never a bypass.

    Driver lookup is lazy so application composition can bind this same final
    guard before constructing the registration-only driver. A prepared parent
    is not physical dispatch; only the executor's exact child CAS permits I/O.
    """
    from backend.onprem.runtime.resources.city_deployment_executor import CityDeploymentExecutor
    from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis
    from contextvars import ContextVar
    from contextlib import contextmanager
    commission = context.bootstrap_commission
    base = context.city_deployment_executor
    if type(base) is not CityDeploymentExecutor or not commission.count:
        raise EvidenceIntegrityFault('Commissioned resident deployment executor required')
    active_basis = ContextVar('resident_bootstrap_current_basis', default=None)
    active_replacement = ContextVar('resident_bootstrap_replacement', default=None)
    active_batch = ContextVar('resident_registration_batch_dispatch', default=None)

    def require(condition, message, error_type=EvidenceConflict):
        if not condition:
            raise error_type(message)

    def expected(target, operation):
        require(operation == commission.digest + ':ue:' + target
                and any(b.ue_id == target for b in commission.bindings), 'Resident operation scope differs')
        record = context.resident_population.bootstrap_record()
        parent = record['commands'].get('ue:' + target, {})
        require(parent.get('state') == 'prepared' and parent.get('operationId') == operation,
                'No exact prepared resident parent')
        manifest, digest = bootstrap_registration_manifest(
            context.city_bootstrap.registration_manifest(target, record), operation)
        require(parent.get('nativeRequestSha256') == digest, 'Resident parent manifest changed')
        return record, parent, manifest, digest

    def check_row(row, *, status):
        live = active_basis.get()
        require(live is not None, 'Current resident bootstrap decision required')
        basis, run_identity = live
        basis.assert_write_current(operation_id=row['operation_id'] if row else '',
            commission=commission, run_identity=run_identity)
        context.city_deployment_authority()
        context.resident_population.check_bootstrap(commission.binding, require_bound=True)
        require(row is not None and row['status'] == status and
                context.city_allocation_repository.deployment_claim(row['id']) == row,
                'Resident physical reservation changed')
        prefix = commission.digest + ':ue:'
        require(row['operation_id'].startswith(prefix), 'Resident operation has foreign authority')
        target = row['operation_id'][len(prefix):]
        record, parent, manifest, digest = expected(target, row['operation_id'])
        check_claim_manifest(row, manifest, digest)
        return target, record, parent, manifest

    def check_claim_manifest(row, manifest, digest):
        """Pure immutable request/charge identity, shared by reads and writes."""
        _, cpu, memory = CityDeploymentExecutor._envelope(manifest)
        request = row.get('payload', {}).get('request', {})
        if row['owner_ref'] != commission.digest:
            require(row['payload'].get('registration_batch_id') and commission.execution is not None,
                    'Historical resident needs an exact commissioned batch claim', EvidenceIntegrityFault)
            commission.execution.inspect_claim(row)
        require(row['id'] == manifest['metadata']['labels']['cityverse.io/deployment-claim']
                and row['owner_kind'] == 'bootstrap'
                and row['site_id'] is None and row['target_key'] == '/'.join((commission.context,
                    commission.namespace, 'Pod', manifest['metadata']['name']))
                and request.get('manifest') == manifest and request.get('request_digest') == 'sha256:' + digest
                and type(row.get('revision')) is int and row['revision'] >= 1
                and type(row.get('cpu_millicores')) is int and row['cpu_millicores'] == cpu
                and type(row.get('memory_bytes')) is int and row['memory_bytes'] == memory
                and all(request.get(key) == row.get(key) for key in ('owner_kind','owner_ref','operation_id',
                    'target_key','site_id','cpu_millicores','memory_bytes','backing_id','backing_uid'))
                and all(type(request.get(key)) is str and request[key] for key in
                    ('backing_id','backing_uid','node_name','node_uid'))
                and (manifest['spec'].get('nodeName') is None
                     or request['node_name'] == manifest['spec']['nodeName']),
                'Resident physical reservation does not match commissioned manifest', EvidenceIntegrityFault)

    def claim_identity(row, *, read_placement=None):
        """Read-only durable membership; never a dispatch or registration grant.

        No active basis is needed to close a census. Mutations still use
        check_row, which requires a live current version and prepared parent.
        """
        require(type(row) is dict and row.get('status') in {'held','dispatch_unknown','committed'}
                and type(row.get('id')) is str and type(row.get('operation_id')) is str,
                'Exact active resident claim identity required')
        if row.get('payload', {}).get('registration_batch_id') is not None:
            batch_claim_identity(row)
            return
        actual = context.city_allocation_repository.deployment_claim(row['id'])
        require(actual == row, 'Resident source claim differs')
        context.resident_population.check_bootstrap(commission.binding, require_bound=True)
        prefix = commission.digest + ':ue:'
        require(row['operation_id'].startswith(prefix), 'Foreign resident operation')
        target = row['operation_id'][len(prefix):]
        require(any(binding.ue_id == target for binding in commission.bindings),
                'Resident target is not commissioned', EvidenceIntegrityFault)
        record = context.resident_population.registration_identity_record(target)
        parent = record['parent'] or {}
        # These are the actual producer states. Settling a slot does not invent
        # a verified/completed parent, nor does it prove native registration.
        states = {'prepared','not-sent'} if row['status'] == 'held' else {'prepared'}
        require(parent.get('operationId') == row['operation_id'] and parent.get('state') in states
                and type(parent.get('attempt')) is int and parent['attempt'] >= 1,
                'Resident durable parent lifecycle differs')
        manifest, digest = bootstrap_registration_manifest(
            context.city_bootstrap.registration_manifest(target, record,
                **({'read_placement': read_placement} if read_placement is not None else {})), row['operation_id'])
        require(parent.get('nativeRequestSha256') == digest, 'Resident parent manifest changed')
        check_claim_manifest(row,manifest,digest)
        if row['status'] == 'committed':
            payload = row['payload']
            native = payload.get('native_pods')
            require(all(type(payload.get(key)) is str and payload[key]
                    for key in ('pod_uid','resource_version','readback_evidence_ref','readback_at'))
                    and type(native) in (list,tuple) and len(native) == 1
                    and tuple(native[0]) == (payload['pod_uid'],row['cpu_millicores'],row['memory_bytes']),
                    'Resident committed physical readback identity unavailable', EvidenceUnavailable)
        closing = context.resident_population.registration_identity_record(target)
        again, _ = bootstrap_registration_manifest(
            context.city_bootstrap.registration_manifest(target, closing,
                **({'read_placement': read_placement} if read_placement is not None else {})), row['operation_id'])
        require(closing == record and again == manifest
                and context.city_allocation_repository.deployment_claim(row['id']) == row,
                'Resident identity source changed during read', EvidenceUnavailable)
        context.resident_population.check_bootstrap(commission.binding, require_bound=True,
            expected_revisions={key:record[key] for key in ('populationRevision','allocationRevision')})

    def final_mutation_guard(mutation):
        from backend.onprem.runtime.ue.reattach_managed import verify_dispatch
        if verify_dispatch(context, mutation):
            return
        replacement = active_replacement.get()
        if replacement is not None:
            row, target, parent, manifest, action = replacement
            context.city_deployment_authority()
            context.resident_population.check_bootstrap(commission.binding, require_bound=True)
            current_parent = (batch_recovery_parent(row, target) if row['payload'].get('registration_batch_id')
                              else context.resident_population.bootstrap_record()['commands'].get('ue:'+target))
            require(context.city_allocation_repository.deployment_claim(row['id']) == row
                    and current_parent == parent
                    and context.city_allocation_repository.effective_deployment_manifest(row['id']) == manifest
                    and (mutation.context, mutation.namespace) == (commission.context, commission.namespace),
                    'Resident replacement current ownership changed')
            value = json.loads(mutation.target_json)
            require(value.get('bootstrapCommissionDigest') == commission.digest
                    and value.get('residentReplacement') == row['id']
                    and value.get('oldUid') == row['payload']['resident_replacement']['old_uid'],
                    'Exact resident replacement native target required')
            require(mutation.kind is (KubeadmMutationKind.POD_DELETE if action == 'delete'
                                      else KubeadmMutationKind.POD_CREATE), 'Resident replacement action changed')
            require(row['payload']['resident_replacement']['phase'] ==
                    ('delete-unknown' if action == 'delete' else 'create-unknown'),
                    'Resident replacement dispatch phase changed')
            attempt=row['payload']['resident_replacement']
            require(type(attempt.get('attempt')) is int and 1 <= attempt['attempt'] <= commission.policy.max_attempts_per_target
                    and attempt.get('max_attempts') == commission.policy.max_attempts_per_target
                    and attempt.get('retry_exhausted') is False
                    and value.get('replacementAttempt') == attempt['attempt'],
                    'Resident replacement operation attempt changed')
            if action == 'create':
                require(json.loads(mutation.input_text) == manifest and value.get('manifest') == manifest
                        and mutation.argv == ('kubectl','--context',commission.context,'--namespace',commission.namespace,
                                              'create','-f','-','-o','json'),
                        'Resident replacement CREATE differs')
            else:
                body = json.loads(mutation.input_text)
                require(body == dict(apiVersion='v1',kind='DeleteOptions',preconditions=dict(
                    uid=value['oldUid'], resourceVersion=value['resourceVersion']),propagationPolicy='Background')
                    and mutation.argv == ('kubectl','--context',commission.context,'--namespace',commission.namespace,
                        'delete','--raw','/api/v1/namespaces/'+commission.namespace+'/pods/'+manifest['metadata']['name'],
                        '-f','-'), 'Resident replacement DELETE differs')
            return
        if type(mutation) is KubeadmMutation and mutation.kind is KubeadmMutationKind.GNB_CREATE:
            from backend.onprem.runtime.ue.gnb_deployment import verify_dispatch
            verify_dispatch(commission, mutation)
            return
        if type(mutation) is KubeadmMutation and mutation.kind is KubeadmMutationKind.NETWORK_LATENCY:
            from backend.onprem.runtime.ue import latency_reconcile
            source = getattr(context.ue_controller.driver, 'latency_topology_source', None)
            driver = context.ue_controller.driver
            placed = getattr(driver, 'latency_placed_upfs', None)
            owner = (lambda plan: placed.owns(plan, driver.read_pods())) if placed else None
            require(latency_reconcile.exact_target(commission, mutation, source, placed_upf_owner=owner,
                                                   pods=driver.read_pods()),
                    'Exact network latency target required', EvidenceIntegrityFault)
            return
        if type(mutation) is KubeadmMutation and mutation.kind is KubeadmMutationKind.UE_SESSION_ACTIVATE:
            from backend.onprem.runtime.ue.latency_reconcile import live_scenario_positions
            context.ue_controller.driver.bind_latency(
                commission, position_reader=lambda: live_scenario_positions(context))
            coordinator = getattr(context, 'round_coordinator', None)
            resources = getattr(coordinator, 'resources', None)
            guard = getattr(resources, 'validate_city_activation', None)
            require(callable(guard), 'Scenario activation authority unavailable', EvidenceUnavailable)
            guard(mutation)
            return
        batch = active_batch.get()
        if batch is not None:
            guard_batch_create(mutation, *batch)
            return
        require(type(mutation) is KubeadmMutation and mutation.kind is KubeadmMutationKind.POD_CREATE
                and (mutation.context, mutation.namespace) == (commission.context, commission.namespace),
                'Bootstrap only authorizes exact resident creation')
        value = json.loads(mutation.target_json)
        manifest = json.loads(mutation.input_text or '{}')
        identifier = manifest.get('metadata', {}).get('labels', {}).get('cityverse.io/deployment-claim')
        row = context.city_allocation_repository.deployment_claim(identifier)
        target, record, parent, wanted = check_row(row, status='dispatch_unknown')
        require(value == dict(bootstrapCommissionDigest=commission.digest, operationId=parent['operationId'],
                    bootstrapAttempt=parent['attempt'], generation=max(1, record['populationRevision']),
                    ueId=target, manifest=wanted)
                and manifest == wanted and mutation.argv == ('kubectl', '--context', commission.context,
                    '--namespace', commission.namespace, 'create', '-f', '-', '-o', 'json'),
                'Resident native target or request changed after admission')
        context.city_bootstrap_runtime_guard()

    @contextmanager
    def current_scope(current_basis, run_identity, operation_id):
        require(type(current_basis) is BootstrapCurrentBasis and current_basis.reconciliation_claim is None,
                'Typed resident creation decision required, not a readback-only basis', EvidenceIntegrityFault)
        current_basis.assert_write_current(operation_id=operation_id,
            commission=commission, run_identity=run_identity)
        token = active_basis.set((current_basis, run_identity))
        try:
            yield
        finally:
            active_basis.reset(token)

    def dispatch_registration(current, target, manifest, receipt, *, deadline, current_basis, run_identity):
        require(current.digest == commission.digest, 'Resident commission changed')
        remaining = deadline - time.monotonic()
        require(remaining > 0, 'Resident admission deadline expired', EvidenceUnavailable)
        deadline_at = datetime.now(timezone.utc) + timedelta(seconds=remaining)
        with current_scope(current_basis, run_identity, receipt['operationId']), base.writer_fence(), \
                context.city_bootstrap_runtime_scope(current_basis.census, deadline_at=deadline_at,
                    current_basis=current_basis, run_identity=run_identity):
            record, parent, wanted, _ = expected(target, receipt['operationId'])
            require(parent == receipt and wanted == manifest, 'Resident prepared dispatch changed')
            driver = context.ue_controller.driver
            require(type(driver) is ResidentFreeRanKubeadmDriver
                    and driver._final_mutation_guard is final_mutation_guard,
                    'Resident driver is not bound to physical admission', EvidenceIntegrityFault)
            adapter = ResidentBootstrapDispatcher(driver, commission, target, receipt, manifest,
                                                 max(1, record['populationRevision']))
            executor = CityDeploymentExecutor(base.repository, context=base.context, namespace=base.namespace,
                capacity_reader=base.capacity_reader, writer_fence=base.writer_fence,
                final_guard=lambda row: check_row(row, status='held'),
                artifact_admission=base.artifact_admission, runner=base.runner, native_dispatcher=adapter)
            # The executor commits only independent exact UID/placement readback.
            # Exceptions retain the active pacing slot and physical claim. No
            # transport failure is translated into permission to resend.
            return executor.execute(claim_id=manifest['metadata']['labels']['cityverse.io/deployment-claim'],
                owner_kind='bootstrap', owner_ref=commission.digest, operation_id=receipt['operationId'],
                site_id=None, manifest=manifest, deadline_at=deadline_at)

    def reconcile_registration(current, target, *, deadline):
        """Explicit readback only; never create, replay, or release capacity.

        The shared fence invalidates delayed workers before an unsent parent is
        reset. A crash between the parent CAS and slot settlement can resume
        from the same not-sent command without changing its attempt identity.
        """
        from subprocess import TimeoutExpired
        try:
            require(current.digest == commission.digest, 'Resident reconciliation scope changed')
            require(time.monotonic() < deadline, 'Resident reconciliation deadline expired', EvidenceUnavailable)
            deadline = min(deadline, time.monotonic() + commission.observation_operation_timeout_ms / 1000)
            with base.writer_fence():
                context.city_deployment_authority()
                context.resident_population.check_bootstrap(commission.binding, require_bound=True)
                record = context.resident_population.bootstrap_record()
                key, operation = 'ue:' + target, commission.digest + ':ue:' + target
                parent = record['commands'].get(key, {})
                require(any(b.ue_id == target for b in commission.bindings)
                        and record['schedule'].get('activeTarget') == key
                        and parent.get('operationId') == operation
                        and parent.get('state') in {'prepared', 'not-sent', 'dispatch-unknown'},
                        'No exact active resident send slot')
                manifest, digest = bootstrap_registration_manifest(
                    context.city_bootstrap.registration_manifest(target, record), operation)
                require(parent.get('nativeRequestSha256') == digest, 'Resident reconciliation manifest changed')
                claim_id = manifest['metadata']['labels']['cityverse.io/deployment-claim']
                row = context.city_allocation_repository.deployment_claim(claim_id)
                deadline_at = datetime.now(timezone.utc) + timedelta(seconds=deadline - time.monotonic())
                ledger = context.city_allocation_repository.capacity_census(deadline_at=deadline_at)
                children = [c for c in ledger['deployment_claims'] if c['operation_id'] == operation]
                require(ledger.get('complete') is True
                        and [c['id'] for c in children] == ([claim_id] if row is not None else []),
                        'Resident reconciliation has another physical child')
                if row is not None:
                    require(row['status'] in {'held', 'dispatch_unknown', 'committed'}
                            and row['owner_kind'] == 'bootstrap' and row['owner_ref'] == commission.digest
                            and row['operation_id'] == operation and row['site_id'] is None
                            and row['target_key'] == '/'.join((commission.context, commission.namespace,
                                                             'Pod', manifest['metadata']['name']))
                            and row['payload']['request']['manifest'] == manifest
                            and row['payload']['request']['request_digest'] == 'sha256:' + digest,
                            'Resident reconciliation physical identity changed')
                readback_only = row is not None and row['status'] == 'committed'
                opening_effective = (context.city_allocation_repository.effective_deployment_manifest(claim_id)
                                     if readback_only else None)
                census = context.city_bootstrap.ports.read_census(commission, deadline=deadline)
                require(callable(getattr(census, 'inspect', None)) and time.monotonic() < deadline,
                        'Resident reconciliation census timed out or is untyped', EvidenceUnavailable)
                states = census.inspect(commission, now=context.city_bootstrap.clock())
                state = states.get(target)
                if row is None or row['status'] == 'held':
                    require(parent['state'] in {'prepared', 'not-sent'} and state == 'absent',
                            'Resident unsent absence unavailable', EvidenceUnavailable)
                else:
                    require(state in {'registered', 'pending'}, 'Resident dispatched registration is unresolved', EvidenceUnavailable)
                    deadline_at = datetime.now(timezone.utc) + timedelta(seconds=deadline - time.monotonic())
                    if readback_only:
                        # A committed current-typed claim is already accounted.
                        # Revalidate its physical incarnation without trying to
                        # write it again through the generic commit boundary.
                        readback = base.readback(claim_id, deadline_at=deadline_at)
                        require(readback.claim_id == claim_id
                                and readback.request_digest == row['payload']['request']['request_digest']
                                and readback.node_uid == row['payload']['request']['node_uid']
                                and readback.pod_uid == row['payload']['pod_uid'],
                                'Committed resident readback identity changed')
                        committed = row
                    else:
                        committed = base.reconcile(claim_id, deadline_at=deadline_at)
                    require(committed['status'] == 'committed', 'Resident physical readback is unresolved', EvidenceUnavailable)
                    if state == 'registered':
                        ue = next(r for r in census.ues if r.ue_id == target)
                        require(ue.pod_identity[:2] == (manifest['metadata']['name'], committed['payload']['pod_uid']),
                                'Resident registration belongs to another Pod incarnation', EvidenceUnavailable)
                census.inspect(commission, now=context.city_bootstrap.clock())
                require(time.monotonic() < deadline
                        and context.resident_population.bootstrap_record() == record,
                        'Resident reconciliation parent changed or deadline expired', EvidenceUnavailable)
                context.city_deployment_authority()
                context.resident_population.check_bootstrap(commission.binding, require_bound=True,
                    expected_revisions={k: record[k] for k in ('populationRevision', 'allocationRevision')})
                if readback_only:
                    require(context.city_allocation_repository.deployment_claim(claim_id) == row
                            and context.city_allocation_repository.effective_deployment_manifest(claim_id) == opening_effective,
                            'Committed resident claim or effective lineage changed')
                if row is None or row['status'] == 'held':
                    require(context.city_allocation_repository.deployment_claim(claim_id) == row,
                            'Resident unsent claim changed during observation', EvidenceUnavailable)
                    context.resident_population.bootstrap_checkpoint(commission.digest, key,
                        expected_revision=record['populationRevision'], expected_commands=record['commands'],
                        value=dict(parent, state='not-sent'))
                require(time.monotonic() < deadline, 'Resident reconciliation closing deadline expired', EvidenceUnavailable)
                context.city_bootstrap.settle_dispatch(key, operation)
                return True
        except (ValueError, EvidenceUnavailable, OSError, TimeoutExpired):
            return False

    def batch_recovery_parent(row, target):
        batch_id = row['payload']['registration_batch_id']
        receipt = context.city_allocation_repository.registration_batch_operation(batch_id, target)
        origin = row['payload'].get('replacement_origin', {}).get('payload', row['payload'])
        require(receipt['status'] == 'registered' and receipt['claim'] == row
                and receipt.get('receipt_pod_uid') == origin.get('pod_uid') and origin.get('pod_uid'),
                'Batch recovery requires exact original registered Pod receipt')
        return dict(operationId=row['operation_id'], registrationBatchId=batch_id,
                    registeredPodUid=receipt['receipt_pod_uid'], attempt=1,
                    nativeRequestSha256=row['payload']['request']['request_digest'].removeprefix('sha256:'))

    def recover_registration(current, target, *, deadline=None, _observation=None, ue_image=None):
        scope = getattr(context, 'city_deployment_execution_scope', None)
        if scope is None:
            return recover_in_scope(current, target, deadline=deadline, _observation=_observation, ue_image=ue_image)
        seconds = (context.city_bootstrap.ports.infrastructure_resource_timeout_ms / 1000
                   if deadline is None else max(0, deadline-time.monotonic()))
        with scope(datetime.now(timezone.utc) + timedelta(seconds=seconds)):
            return recover_in_scope(current, target, deadline=deadline, _observation=_observation, ue_image=ue_image)

    def recover_in_scope(current, target, *, deadline, _observation, ue_image):
        """Replace a failed resident or explicitly change one resident's image.

        Image changes require zero sessions and an artifact pinned to this UE.
        Creation requires affirmative AMF/RAN absence after graceful deletion.
        """
        import math
        require(current.digest == commission.digest, 'Resident replacement commission changed')
        if deadline is not None:
            require(type(deadline) in (int,float) and math.isfinite(deadline), 'Invalid replacement deadline', EvidenceIntegrityFault)
            require(time.monotonic() < deadline, 'Resident replacement deadline expired', EvidenceUnavailable)
        repository = context.city_allocation_repository
        population = context.resident_population
        with base.writer_fence():
            context.city_deployment_authority()
            population.check_bootstrap(commission.binding, require_bound=True)
            record = population.bootstrap_record()
            key, operation = 'ue:'+target, commission.digest+':ue:'+target
            parent = record['commands'].get(key)
            batch_owned = parent is None
            if batch_owned:
                operation = commission.execution_digest + ':ue:' + target
                original, _ = bootstrap_registration_manifest(
                    context.city_bootstrap.registration_manifest(target, record), operation)
                owned = repository.deployment_claim(original['metadata']['labels']['cityverse.io/deployment-claim'])
                require(owned and owned['payload'].get('registration_batch_id'),
                        'Selected resident has no original batch claim', EvidenceIntegrityFault)
                parent = batch_recovery_parent(owned, target)
            require(parent is not None and parent.get('operationId') == operation
                    and record['schedule'].get('activeTarget') in (None, key),
                    'Resident replacement has another active send or foreign parent')
            manifest, _ = bootstrap_registration_manifest(
                context.city_bootstrap.registration_manifest(target, record), operation)
            row = repository.deployment_claim(manifest['metadata']['labels']['cityverse.io/deployment-claim'])
            require(row is not None, 'Resident replacement has no charged physical claim', EvidenceIntegrityFault)
            original = row['payload']['request']['manifest']
            _, original_digest = bootstrap_registration_manifest(original, operation)
            require(parent.get('nativeRequestSha256') == original_digest,
                    'Resident replacement original receipt differs')
            check_claim_manifest(row, original, original_digest)
            effective = repository.effective_deployment_manifest(row['id'])
            replacement = row['payload'].get('resident_replacement')
            ongoing = type(replacement) is dict and replacement.get('phase') != 'committed'
            if ongoing:
                require('managed_handoff' not in replacement, 'Managed resident replacement is in progress', EvidenceUnavailable)
                require(ue_image in (None, replacement.get('ue_image')), 'Resident replacement image changed')
                ue_image = replacement.get('ue_image')
            image_changed = ue_image is not None
            if image_changed:
                base.artifact_admission(ue_image, resident_target=target)
            if effective != manifest:
                from backend.onprem.domain.intents.config_revision import resident_manager_readback_revision
                annotated = deepcopy(manifest)
                # The new commission hashes its policy into newly generated Pods.
                # Replacement reproduces the committed Pod, whose annotation was
                # preserved by the image-only revision.
                key_name = 'cityverse.io/runtime-policy-sha256'
                recorded = effective.get('metadata', {}).get('annotations', {}).get(key_name)
                normalized = effective
                if any(r and r.get('ue_image') for r in
                       [*row['payload'].get('resident_replacement_history', ()), replacement]):
                    original_ue, = (c for c in original['spec']['containers'] if c['name'] == 'ue')
                    effective_ue, = (c for c in effective['spec']['containers'] if c['name'] == 'ue')
                    normalized = deepcopy(effective)
                    next(c for c in normalized['spec']['containers'] if c['name'] == 'ue')['image'] = original_ue['image']
                    next(c for c in annotated['spec']['containers'] if c['name'] == 'ue')['image'] = effective_ue['image']
                if recorded and resident_manager_readback_revision(original, normalized):
                    annotated['metadata']['annotations'][key_name] = recorded
                require(annotated == effective,
                    'Resident replacement cannot discard a newer effective configuration')
            manifest = effective
            def phase_deadline(milliseconds):
                cutoff=time.monotonic()+milliseconds/1000
                if deadline is not None:
                    cutoff=min(cutoff,deadline)
                require(time.monotonic() < cutoff, 'Resident replacement operation deadline expired', EvidenceUnavailable)
                return cutoff
            def budget():
                cutoff=phase_deadline(context.city_bootstrap.ports.infrastructure_resource_timeout_ms)
                return datetime.now(timezone.utc) + timedelta(seconds=cutoff-time.monotonic())
            last_observation=None
            if _observation is not None:
                from backend.onprem.runtime.sources.observation_scope import DispatchObservation
                require(type(_observation) is DispatchObservation,'Exact same-pass resident opening required')
                last_observation=_observation.take(context.city_bootstrap,record,target=target,kind='ue-replacement')
            def observe(*, post_delete=False):
                nonlocal last_observation
                if last_observation is None:
                    cutoff=phase_deadline(commission.observation_operation_timeout_ms)
                    census = read_census_after_delete(
                        context.city_bootstrap.ports.read_census, commission, cutoff, post_delete)
                    require(time.monotonic() < cutoff,'Resident replacement observation operation deadline expired', EvidenceUnavailable)
                    states = census.inspect(commission, now=context.city_bootstrap.clock())
                    last_observation=(census,states)
                census,states=last_observation
                require(all(t.state == 'ready' for t in census.targets)
                        and not any(state == 'unknown' for state in states.values()),
                        'Resident replacement requires complete ready core/RAN and protocol evidence', EvidenceUnavailable)
                return census, states
            def raw_pod():
                return base._command(['get','Pod',manifest['metadata']['name'],'--ignore-not-found','-o','json'],
                                     deadline_at=budget())
            def observe_target(*, post_delete=False):
                if not batch_owned:
                    census, states = observe(post_delete=post_delete)
                    evidence = next(u for u in census.ues if u.ue_id == target)
                    return states.get(target), evidence.registration_absent, evidence.evidence_ref
                from backend.onprem.runtime.ue.registration_evidence import RegistrationEvidenceReader
                cutoff = phase_deadline(commission.observation_operation_timeout_ms)
                driver = context.ue_controller.driver
                config, _ = driver.city_ran_source._resolve(cutoff)
                reader = RegistrationEvidenceReader(driver, config, registration_profile=commission.registration)
                roster = {b.ue_id:(context.city_bootstrap.registration_manifest(b.ue_id, record)['metadata']['name'],
                                   b.supi) for b in commission.bindings}
                frame = reader.observe_registration_batch((roster[target],), roster=tuple(roster.values()),
                                                         deadline=cutoff)
                state, = frame.states
                require(state.supi == roster[target][1] and (state.state not in {'failed', 'registered'} or
                        state.pod_uid == row['payload']['pod_uid']), 'Batch recovery incarnation changed', EvidenceUnavailable)
                return state.state, state.connection_state == 'absent', state.evidence_ref
            target_state, registration_absent, evidence_ref = observe_target()
            if (batch_owned and target_state == 'registered' and replacement
                    and replacement.get('phase') == 'committed'
                    and (ue_image is None or replacement.get('ue_image') == ue_image)):
                require(replacement.get('new_uid') == row['payload']['pod_uid']
                        and raw_pod().get('metadata', {}).get('uid') == replacement['new_uid'],
                        'Settled batch replacement incarnation changed', EvidenceUnavailable)
                return True
            if (type(replacement) is dict and replacement.get('phase') == 'committed'
                    and parent.get('replacementFromUid') == replacement['old_uid']
                    and parent.get('replacementComplete') is False):
                # Crash after claim commit but before parent settlement: confirm
                # the new incarnation, without consuming another attempt.
                settled = base.readback(row['id'],deadline_at=budget())
                require(settled.pod_uid == row['payload'].get('pod_uid')
                        and tuple(settled.native_pods) == tuple(tuple(p) for p in row['payload'].get('native_pods',[])),
                        'Committed resident replacement native incarnation changed', EvidenceUnavailable)
                population.bootstrap_checkpoint(commission.digest,key,expected_revision=record['populationRevision'],
                    expected_commands=record['commands'],value=dict(parent,replacementComplete=True))
                context.city_bootstrap.settle_dispatch(key,operation)
                return True
            if not ongoing:
                from backend.onprem.core.errors import BootstrapRecoveryBlocked
                diagnostic=dict(target_index=next(i for i,b in enumerate(commission.bindings) if b.ue_id==target),
                    state=target_state,attempt=parent.get('attempt',0),maximum=commission.policy.max_attempts_per_target)
                if target_state != 'failed' and not (image_changed and target_state == 'registered'):
                    raise BootstrapRecoveryBlocked('resident-not-failed',**diagnostic)
                live_upgrade = target_state == 'registered'
                if live_upgrade:
                    census, states = observe()
                    evidence = next(u for u in census.ues if u.ue_id == target)
                    require(states.get(target) == 'registered' and evidence.pod_identity[1] == row['payload']['pod_uid'],
                            'Running resident changed before image replacement')
                else:
                    require(registration_absent is True,
                            'Failed resident still has AMF/RAN membership or protocol absence is unknown', EvidenceUnavailable)
                pod = raw_pod()
                meta, spec, status = pod.get('metadata',{}), pod.get('spec',{}), pod.get('status',{})
                statuses = status.get('containerStatuses',[])
                init_statuses = status.get('initContainerStatuses',[])
                require(meta.get('uid') == row['payload'].get('pod_uid') and meta.get('resourceVersion')
                    and not meta.get('deletionTimestamp') and not meta.get('ownerReferences')
                    and base.matches_native(manifest,pod) and spec.get('restartPolicy') == 'Never'
                    and spec.get('nodeName') == row['payload']['request']['node_name']
                    and status.get('phase') == ('Running' if live_upgrade else 'Failed')
                    and {s.get('name') for s in statuses} == {c['name'] for c in spec['containers']}
                    and {s.get('name') for s in init_statuses} == {c['name'] for c in spec.get('initContainers',[])}
                    and (all(type(s.get('state', {}).get('running')) is dict for s in statuses)
                         if live_upgrade else all(type(s.get('state',{}).get('terminated')) is dict
                            and s['state']['terminated'].get('finishedAt')
                            and type(s['state']['terminated'].get('exitCode')) is int
                            for s in statuses+init_statuses)),
                    'Exact resident Pod phase and container state required', EvidenceUnavailable)
                node = base._command(['get','node',row['payload']['request']['node_name'],'-o','json'],deadline_at=budget())
                require(node.get('metadata',{}).get('uid') == row['payload']['request']['node_uid'],
                        'Resident replacement node incarnation changed', EvidenceUnavailable)
                row = repository.checkpoint_resident_replacement(row['id'],row['revision'],phase='delete-ready',
                    old_uid=meta['uid'],parent=parent,evidence_ref=evidence_ref,
                    maximum_attempts=commission.policy.max_attempts_per_target, ue_image=ue_image)
                replacement = row['payload']['resident_replacement']
            from backend.onprem.core.errors import BootstrapRecoveryExhausted
            require(type(replacement.get('attempt')) is int
                    and replacement.get('max_attempts') == commission.policy.max_attempts_per_target
                    and 1 <= replacement['attempt'] <= replacement['max_attempts']
                    and type(replacement.get('retry_exhausted')) is bool,
                    'Resident replacement operation attempt scope unavailable', EvidenceUnavailable)
            if replacement['retry_exhausted']:
                raise BootstrapRecoveryExhausted('attempt-limit-exhausted',
                    target_index=next(i for i,b in enumerate(commission.bindings) if b.ue_id==target),
                    state=target_state,attempt=replacement['attempt'],maximum=replacement['max_attempts'])
            old_uid = replacement['old_uid']
            original = replacement['previous_parent']
            next_parent = dict(original,replacementFromUid=old_uid,
                               replacementComplete=False)
            require(parent in (original,next_parent), 'Resident replacement parent changed')
            if not batch_owned and parent != next_parent:
                population.bootstrap_checkpoint(commission.digest,key,expected_revision=record['populationRevision'],
                    expected_commands=record['commands'],value=next_parent)
                parent = next_parent
            driver = context.ue_controller.driver
            require(type(driver) is ResidentFreeRanKubeadmDriver and driver._final_mutation_guard is final_mutation_guard,
                    'Resident replacement driver is not commissioned', EvidenceIntegrityFault)
            def send(action, body, argv, extra):
                nonlocal last_observation
                # Even a lost ACK invalidates the opening cut. A later phase
                # must obtain new physical/protocol evidence, never replay it.
                last_observation=None
                token = active_replacement.set((row,target,parent,manifest,action))
                try:
                    text = json.dumps(body,sort_keys=True,separators=(',',':'),allow_nan=False)
                    mutation = driver._prepare_mutation(KubeadmMutationKind.POD_DELETE if action == 'delete'
                        else KubeadmMutationKind.POD_CREATE,
                        dict(bootstrapCommissionDigest=commission.digest,
                             residentReplacement=row['id'],oldUid=old_uid,
                             replacementAttempt=row['payload']['resident_replacement']['attempt'],**extra),
                        ['kubectl','--context',commission.context,'--namespace',commission.namespace,*argv],input_text=text)
                    from backend.onprem.core.native_dispatch import not_sent_proof
                    try:
                        cutoff=phase_deadline(context.city_bootstrap.ports.infrastructure_resource_timeout_ms)
                        result = driver._dispatch_prepared(mutation,input=text,text=True,capture_output=True,
                            timeout=min(commission.registration.control_timeout_ms/1000,cutoff-time.monotonic()),check=False)
                        driver._kubectl_result(result)
                    except EvidenceError as error:
                        exc = not_sent_proof(error)
                        if exc is None:
                            raise
                        if exc.matches(mutation):
                            repository.checkpoint_resident_replacement(row['id'],row['revision'],
                                phase=action+'-ready',old_uid=old_uid,not_sent=exc)
                        raise
                finally:
                    active_replacement.reset(token)
            phase = row['payload']['resident_replacement']['phase']
            if phase == 'delete-ready':
                pod = raw_pod()
                require(pod.get('metadata',{}).get('uid') == old_uid
                        and not pod['metadata'].get('deletionTimestamp')
                        and base.matches_native(manifest, pod), 'Resident changed before DELETE')
                version = pod['metadata']['resourceVersion']
                row = repository.checkpoint_resident_replacement(row['id'],row['revision'],
                    phase='delete-unknown',old_uid=old_uid)
                send('delete',dict(apiVersion='v1',kind='DeleteOptions',preconditions=dict(uid=old_uid,
                    resourceVersion=version),propagationPolicy='Background'),
                    ['delete','--raw','/api/v1/namespaces/'+commission.namespace+'/pods/'+manifest['metadata']['name'],'-f','-'],
                    dict(resourceVersion=version))
                phase = 'delete-unknown'
            if phase == 'delete-unknown':
                # An uncertain DELETE is never assumed to have completed. The
                # same-name foreign UID blocks; a still-present Pod waits.
                pod = raw_pod()
                if pod:
                    require(pod.get('metadata',{}).get('uid') == old_uid,'Foreign resident appeared during deletion')
                    return False
                state, _, ref = observe_target(post_delete=True)
                require(state == 'absent', 'Resident protocol/physical absence unavailable after DELETE', EvidenceUnavailable)
                row = repository.checkpoint_resident_replacement(row['id'],row['revision'],
                    phase='create-ready',old_uid=old_uid,evidence_ref=ref)
                phase = 'create-ready'
            if phase == 'create-ready':
                manifest = repository.effective_deployment_manifest(row['id'])
                require(not raw_pod(), 'Resident name occupied before replacement CREATE')
                state, _, _ = observe_target()
                require(state == 'absent','Resident changed before replacement CREATE')
                row = repository.checkpoint_resident_replacement(row['id'],row['revision'],
                    phase='create-unknown',old_uid=old_uid)
                send('create',manifest,['create','-f','-','-o','json'],dict(manifest=manifest))
            # Unknown creation, including a process crash before transport, is
            # read-only from here. Absence cannot authorize another CREATE.
            readback = base.readback(row['id'],deadline_at=budget())
            require(readback.pod_uid != old_uid, 'Replacement readback still belongs to old resident', EvidenceUnavailable)
            row = repository.checkpoint_resident_replacement(row['id'],row['revision'],phase='committed',
                old_uid=old_uid,readback=readback)
            if batch_owned:
                return True
            latest = population.bootstrap_record()
            require(latest['commands'].get(key) == parent, 'Resident parent changed before replacement settlement')
            population.bootstrap_checkpoint(commission.digest,key,expected_revision=latest['populationRevision'],
                expected_commands=latest['commands'],value=dict(parent,replacementComplete=True))
            context.city_bootstrap.settle_dispatch(key,operation)
            return True

    dispatch_registration.reconcile_registration = reconcile_registration
    dispatch_registration.recover_registration = recover_registration

    def batch_claim_identity(row):
        operation_id = row.get('operation_id', '')
        prefix = row['owner_ref'] + ':ue:'
        require(operation_id.startswith(prefix), 'Foreign resident batch operation')
        target = operation_id[len(prefix):]
        require(any(binding.ue_id == target for binding in commission.bindings),
                'Resident batch target is not commissioned', EvidenceIntegrityFault)
        repository = context.city_allocation_repository
        context.resident_population.check_bootstrap(commission.binding, require_bound=True)
        record = context.resident_population.bootstrap_record()
        manifest, digest = bootstrap_registration_manifest(
            context.city_bootstrap.registration_manifest(target, record), operation_id)
        check_claim_manifest(row, manifest, digest)
        require(repository.deployment_claim(row['id']) == row,
                'Resident batch claim changed')
        if row['status'] == 'committed':
            payload = row['payload']
            native = payload.get('native_pods')
            require(type(native) in (list, tuple) and len(native) == 1
                    and all(type(payload.get(key)) is str and payload[key] for key in
                            ('pod_uid','resource_version','readback_evidence_ref','readback_at'))
                    and tuple(native[0]) == (payload['pod_uid'], row['cpu_millicores'], row['memory_bytes']),
                    'Resident batch committed claim lacks exact native readback', EvidenceUnavailable)
        return target, manifest

    def guard_batch_create(mutation, operation_id, target, claim, binding, deadline, prepared):
        require(type(mutation) is KubeadmMutation and mutation.kind is KubeadmMutationKind.POD_CREATE
                and (mutation.context, mutation.namespace) == (commission.context, commission.namespace),
                'Resident batch CREATE scope differs')
        require(claim['status'] == 'dispatch_unknown'
                and claim['payload']['registration_batch_id'] == operation_id,
                'Resident batch has no dispatched reservation')
        wanted_target, manifest = batch_claim_identity(claim)
        wanted_value = dict(bootstrapCommissionDigest=commission.digest, registrationBatchId=operation_id,
                            claimRevision=claim['revision'], operationId=claim['operation_id'], ueId=target, manifest=manifest)
        require(target == wanted_target and json.loads(mutation.target_json) == wanted_value
                and json.loads(mutation.input_text or '{}') == manifest
                and mutation.argv == ('kubectl', '--context', commission.context, '--namespace', commission.namespace,
                                      'create', '-f', '-', '-o', 'json'),
                'Exact commissioned resident batch CREATE required')
        batch_adapter.require_current(binding, deadline=deadline, operation_id=operation_id,
                                      absent_name=manifest['metadata']['name'], manifest=manifest,
                                      prepared=prepared)
        consumed = context.city_allocation_repository.consume_registration_batch_dispatch(operation_id, target,
            claim_id=claim['id'], expected_revision=claim['revision'])
        require(consumed == claim, 'Resident batch native send permit differs')

    batch_adapter = ResidentRegistrationBatchAdapter(context, base=base, commission=commission,
        active_batch=active_batch, final_guard=final_mutation_guard, claim_identity=batch_claim_identity)
    dispatch_registration.registration_batch_adapter = batch_adapter
    def current_claim_guard(row):
        require(type(row) is dict and row.get('status') in {'held','dispatch_unknown','committed'},
                'Exact active resident claim required')
        check_row(row,status=row['status'])
    context.city_bootstrap_registration_claim_guard = current_claim_guard
    context.city_bootstrap_registration_claim_identity = claim_identity
    return dispatch_registration, final_mutation_guard
