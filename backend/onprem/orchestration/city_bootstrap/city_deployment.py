from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import hashlib
import json
import os
import time
from backend.onprem.orchestration.city_bootstrap.infrastructure_capture import (
    _cold_capacity_cut,
    bind_bootstrap_subscription_source,
    bootstrap_claim_cut,
    bootstrap_target_dependencies,
)
from backend.onprem.orchestration.city_bootstrap.deployment_evidence import (
    _read_committed_infrastructure_child,
    _recovery_capacity,
    _require_recovery_incarnation,
    bootstrap_closing_native_capture,
    configured_bootstrap_runtime_evidence,
    read_named_deployment_objects,
)
from backend.onprem.orchestration.composition.observation_sources import (
    _selected_observation_configuration,
    compose_pinned_observation_sources,
)
from backend.onprem.orchestration.city_bootstrap.deployment_evidence import build_deployment_manifest_readers
from backend.onprem.orchestration.city_bootstrap.deployment_evidence import build_deployment_dependencies
from backend.onprem.orchestration.city_bootstrap.deployment_evidence import build_progress_verifier
from backend.onprem.orchestration.city_bootstrap.deployment_maintenance import build_infrastructure_maintenance


def _stable_journal_rows(value):
    return {name:{k:v for k,v in row.items() if k != 'observedAt'} for name,row in value.items()}


def configured_city_deployment(context):
    """Compose create-only deployment from independent, private authority pins.

    No transport or authorization callbacks are accepted here. The returned
    executor uses the actual six journals and the same native host writer gate.
    Retained dependencies are read-only prerequisites, never relabelled/adopted.
    """
    from contextlib import contextmanager
    from contextvars import ContextVar
    from copy import deepcopy
    from dataclasses import replace
    from datetime import timedelta
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        ObservationSourcesConfiguration,
        configured_commission,
        observation_document,
        observation_file,
    )
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        deployment_plan,
        deployment_artifact_policy,
        deployment_parent_bindings,
    )
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.runtime.resources.city_deployment_executor import CityDeploymentExecutor
    from backend.onprem.core.journal_sources import CAPACITY_JOURNAL_SOURCES
    from backend.onprem.storage.core.host_admission import HostAdmissionGate
    configuration = context.city_deployment_configuration
    if configuration is None:
        return None
    require(context.city_deployment_executor is None and context.city_prepare_infrastructure is None,
            'Formal deployment composition cannot replace injected executors')
    commission = context.bootstrap_commission
    from backend.onprem.runtime.sources.bootstrap_configuration import configuration_file_snapshot
    bootstrap_target_dependencies(commission, require_functional=True)
    opening_root = configuration.read()
    commission = replace(commission, _observation_operation_timeout_ms=
        opening_root.get('observationOperationTimeoutMilliseconds'))
    context.bootstrap_commission = commission
    if getattr(context, 'city_bootstrap', None) is not None:
        context.city_bootstrap.commission = commission
    configuration = replace(configuration, commission=commission)
    context.city_deployment_configuration = configuration
    opening_documents = ObservationSourcesConfiguration(**opening_root['observationSources'], commission=commission).read()
    source_snapshot = configuration_file_snapshot(opening_root, opening_documents)
    root, documents, creates, retained = deployment_plan(configuration)
    require(root == opening_root and documents == opening_documents,
            'Deployment configuration changed before composition')
    resource_timeout = root['infrastructureResourceTimeoutMilliseconds'] / 1000
    resource_deadline = ContextVar('bootstrap_infrastructure_resource_deadline', default=None)
    plan_document = observation_document(root['deploymentPlan'])
    deployment_observation = ObservationSourcesConfiguration(**root['observationSources'], commission=commission)
    observation = _selected_observation_configuration(context, configuration)
    current_observation_documents = observation.read()
    current_observation_snapshot = configuration_file_snapshot(
        dict(path=observation.path), current_observation_documents)
    require(not context.city_observation_sources, 'Formal deployment cannot use injected observation ports')
    sources = compose_pinned_observation_sources(context, observation)
    require(sources['inventory'] is not None and sources.get('admission_profile') is not None
            and set(sources['journal_sources']) == CAPACITY_JOURNAL_SOURCES
            and all(sources['journal_sources'].values()), 'Complete real capacity sources required for deployment')
    policy_ref = root['hostAdmissionPolicy']
    gate = HostAdmissionGate(**policy_ref)
    runtime_scope, runtime_guard = configured_bootstrap_runtime_evidence(context, root, gate)
    host = observation_document(policy_ref)
    journals = {}
    for name, source in sources['journal_sources'].items():
        repository = getattr(source, 'repository', source)
        journals[name] = str(Path(repository.path).resolve())
    require(host['journalPaths'] == journals, 'Host gate must enroll the exact six application writer paths')
    require((host['commissionDigest'], host['context'], host['namespace']) ==
            (commission.digest, commission.context, commission.namespace), 'Host gate commission scope differs')
    all_manifests = [manifest for _, manifest in creates] + [manifest for manifest, _ in retained]
    artifact_policy = deployment_artifact_policy(configuration, all_manifests)
    context.city_resident_replacement = artifact_policy.get('residentReplacement')
    parent_bindings = deployment_parent_bindings(configuration)
    current_parent_bindings = deepcopy(parent_bindings)
    continuation_ref = root.get('bootstrapContinuation')
    manager_pins = json.loads(os.environ.get('CITYVERSE_RESIDENT_MANAGER_REVISION_PINS', '[]'))
    require(type(manager_pins) is list and (not manager_pins or continuation_ref is not None),
            'Supplemental resident-manager pins require a continuation')
    identity_profile = commission.city.profile(commission.city.definition.ues.identity_profile_ref, 'identity')
    manager_image = identity_profile.resident_pod.traffic_manager_image if identity_profile.resident_pod else None
    continuation = None
    current_binding = json.loads(json.dumps(commission.binding))
    if continuation_ref is not None:
        from backend.onprem.core.struct_digest import digest as canonical_digest
        from backend.onprem.domain.intents.bootstrap_continuation import BootstrapContinuation
        from backend.onprem.domain.city.bootstrap import BootstrapExecution
        continuation_document = observation_document(continuation_ref)
        continuation = BootstrapContinuation.from_document(continuation_document,
            expected_digest=canonical_digest(continuation_document))
        current_binding = json.loads(json.dumps(commission.binding))
        require(continuation_document['currentBinding'] == current_binding,
                'Continuation current binding differs from compiled authority')
        from backend.onprem.orchestration.city_bootstrap.deployment_maintenance import continuation_operational_revision
        continuation_operational_revision(continuation_document, commission)
        require(set(continuation_document['parentPlans']) == set(current_parent_bindings),
                'Continuation must close the complete current parent plan')
        for parent, pin in current_parent_bindings.items():
            bridge = continuation_document['parentPlans'][parent]
            require(bridge['current'] == pin, 'Continuation current parent plan differs')
            parent_bindings[parent] = bridge['previous'] or pin
        execution_capture = ContextVar('bootstrap_execution_capture', default=None)

        def execution_reader():
            captured = execution_capture.get()
            require(captured is not None and captured[2][0], 'Execution identity requires an explicit bounded capture')
            require(datetime.now(timezone.utc) < captured[1], 'Execution capture deadline expired')
            return captured[0]

        def capture_execution(deadline_at, *, transition=False):
            # Restore only an explicitly approved, already durable transition.
            # Merely composing this reader never calls the repository CAS.
            require(datetime.now(timezone.utc) < deadline_at, 'Execution capture deadline expired')
            authority(ownership=False)
            from backend.onprem.orchestration.city_bootstrap.deployment_maintenance import continuation_input_pins
            from backend.onprem.domain.intents.bootstrap_continuation import continuation_document_inputs
            from backend.onprem.runtime.sources.bootstrap_configuration import committed_manifest_equal
            require(continuation_document_inputs(continuation_document) == continuation_input_pins(configuration),
                    'Continuation deployment inputs differ')
            continuation_operational_revision(continuation_document, commission)
            from backend.onprem.orchestration.city_bootstrap.deployment_maintenance import continuation_config_revision_pins
            continuation_config_revision_pins(continuation_document, context.city_allocation_repository,
                resident_manager_pins=manager_pins, resident_manager_image=manager_image)
            require(observation_document(continuation_ref) == continuation_document,
                    'Continuation source approval changed')
            record = context.resident_population.bootstrap_record()
            require(all(record['commands'].get(parent) == receipt
                        for parent, receipt in continuation_document['expectedCommands'].items()),
                    'Continuation historical parent receipt changed')
            _, claims = bootstrap_claim_cut(context, sources, deadline_at=deadline_at)
            resident_ids = set()
            for identifier,row in claims.items():
                if row['operation_id'].startswith(commission.digest+':ue:'):
                    commission.inspect_execution_claim(row)
                    resident_ids.add(identifier)
            # Application allocation claims are charged by deployment capacity.
            # They are outside the bootstrap continuation's child membership.
            core_claims = [row for identifier, row in claims.items()
                           if identifier not in resident_ids and row['owner_kind'] == 'bootstrap']
            history = context.resident_population.bootstrap_continuation_history()
            if transition:
                # This membership is restricted to the read-only maintenance
                # capture below. It is never used to dispatch native resources;
                # only a committed history can reopen normal execution_scope.
                from backend.onprem.domain.intents.bootstrap_continuation import validate_continuation_history
                validate_continuation_history(history)
                require(not history or history[-1]['document']['currentBinding'] == record['binding'],
                        'Transition previous durable history differs')
                inventory = context.resident_population.bootstrap_adoption_inventory()
                continuation.inspect(previous_binding=record['binding'], current_binding=current_binding,
                    execution_digest=history[0]['document']['executionDigest'] if history else record['binding']['digest'],
                    commands=record['commands'], claims=core_claims, scope=continuation_document['scope'],
                    roster_digest=inventory['rosterDigest'], revisions=dict(
                        populationRevision=inventory['populationRevision'], allocationRevision=inventory['allocationRevision'],
                        bindingRevision=len(history)), now=time.time(), history=history)
                proof = BootstrapExecution(continuation, json.dumps(core_claims).encode())
            else:
                proof = BootstrapExecution.from_history(continuation, history, record['binding'],
                    core_claims, now=time.time())
            preserved_ids = {pin['id'] for pin in continuation_document['preservedClaims']}
            # The resident Pods have their own verified manifests and never
            # appear among the Helm infrastructure children.
            preserved_ids -= {row['id'] for row in core_claims
                              if row['operation_id'].startswith(proof.digest + ':ue:')}
            old_by_target = {row['target_key']:row for row in claims.values() if row['id'] in preserved_ids}
            covered, unsent = set(), {parent:[] for parent in current_parent_bindings}
            for item, manifest in creates:
                expected = expected_manifest(item, manifest, execution_digest=proof.digest)
                target_key = '/'.join((commission.context, commission.namespace, item['kind'], item['name']))
                parent = item['bootstrapKind'] + ':' + item['bootstrapTarget']
                old = old_by_target.get(target_key)
                if old is not None:
                    effective = context.city_allocation_repository.effective_deployment_manifest(old['id'])
                    require(committed_manifest_equal(expected, effective)
                            and old['site_id'] == item['siteId'],
                            'Continuation current render changes an existing request or placement')
                    covered.add(old['id'])
                else:
                    unsent[parent].append(dict(kind=item['kind'], name=item['name'], targetKey=target_key,
                        requestDigest='sha256:' + canonical_digest(expected)))
            require(covered == preserved_ids, 'Continuation current plan omits existing claims')
            require(all(sorted(children, key=lambda child:child['targetKey']) ==
                sorted(continuation_document['parentPlans'][parent]['unsentChildren'],
                       key=lambda child:child['targetKey']) for parent, children in unsent.items()),
                'Continuation independently rendered unsent child closure differs')
            require(datetime.now(timezone.utc) < deadline_at, 'Execution capture deadline expired')
            for parent, pin in current_parent_bindings.items():
                parent_bindings[parent] = proof.parent_pin(parent, pin)
            return proof

        @contextmanager
        def execution_scope(deadline_at, *, capture_deadline_at=None):
            active = execution_capture.get()
            if active is not None:
                require(active[2][0], 'Execution capture already closed')
                token = execution_capture.set((active[0], min(deadline_at, active[1]), active[2]))
                try:
                    execution_reader()
                    yield active[0]
                finally:
                    execution_capture.reset(token)
                return
            capture_cutoff = deadline_at if capture_deadline_at is None else min(deadline_at,capture_deadline_at)
            proof = capture_execution(capture_cutoff)
            require(datetime.now(timezone.utc) < capture_cutoff, 'Execution capture phase deadline expired')
            live = [True]
            token = execution_capture.set((proof, deadline_at, live))
            try:
                yield proof
            finally:
                live[0] = False
                execution_capture.reset(token)

        commission = replace(commission, execution_reader=execution_reader)
        context.bootstrap_commission = commission
        context.city_bootstrap.commission = commission
        configuration = replace(configuration, commission=commission)
        context.city_deployment_configuration = configuration
    else:
        @contextmanager
        def execution_scope(deadline_at, *, capture_deadline_at=None):
            require(datetime.now(timezone.utc) < deadline_at, 'Execution capture deadline expired')
            if capture_deadline_at is not None:
                require(datetime.now(timezone.utc) < capture_deadline_at <= deadline_at,
                        'Execution capture deadline differs from operation')
            yield None
    projection_placement = ContextVar('resident-projection-placement', default=None)

    @contextmanager
    def resident_projection_scope():
        # Only the read-only claim classifier uses this placement. Native
        # dispatch always calls registration_placement and verifies its sources.
        placement = registration_placement(commission)
        token = projection_placement.set(placement)
        try:
            yield
            require(registration_placement(commission) == placement,
                    'Resident placement changed during inventory projection')
        finally:
            projection_placement.reset(token)

    def resident_claim_identity(row):
        reader = getattr(context,'city_bootstrap_registration_claim_identity',None)
        require(callable(reader),'Current resident claim identity reader unavailable')
        placement = projection_placement.get()
        return reader(row) if placement is None else reader(row, read_placement=placement)
    commission = replace(commission,resident_claim_reader=resident_claim_identity,
        resident_projection_scope=resident_projection_scope,
        effective_manifest_reader=context.city_allocation_repository.effective_deployment_manifest,
        revision_predecessor_reader=context.city_allocation_repository.deployment_revision_predecessors)
    context.bootstrap_commission = commission
    if getattr(context,'city_bootstrap',None) is not None:
        context.city_bootstrap.commission = commission
    configuration = replace(configuration,commission=commission)
    context.city_deployment_configuration = configuration
    expected_environment = {
        'CITYVERSE_DEPLOYMENT_SOURCES_FILE': configuration.path,
        'CITYVERSE_HOST_ADMISSION_POLICY_FILE': policy_ref['path']}
    require(configuration_file_snapshot(root, documents) == source_snapshot,
            'Deployment configuration changed during composition')
    require(observation.read() == current_observation_documents
        and configuration_file_snapshot(dict(path=observation.path), current_observation_documents)
            == current_observation_snapshot,
        'Current observation configuration changed during composition')

    def authority(*, ownership=True):
        require(all(os.environ.get(k) == v for k, v in expected_environment.items()),
                'Deployment environment authority changed')
        current = configured_commission(os.environ)
        require(current is not None and current.digest == commission.digest,
                'Deployment bootstrap commission changed')
        # Freeze inputs within this operation, without any external approval.
        require(configuration.read() == root and deployment_observation.read() == documents
                and observation_document(root['deploymentPlan']) == plan_document
                and deployment_artifact_policy(configuration, all_manifests) == artifact_policy
                and configuration_file_snapshot(root, documents) == source_snapshot,
                'Deployment source authority changed')
        require(_selected_observation_configuration(context, configuration).path == observation.path
            and observation.read() == current_observation_documents
            and configuration_file_snapshot(dict(path=observation.path), current_observation_documents)
                == current_observation_snapshot,
            'Current observation source authority changed')
        for group in ('retained', 'retainedDependencies', 'retainedExternalDependencies'):
            for item in plan_document.get(group, []):
                observation_file(item['observedObject'])
        require(context.bootstrap_commission.digest == commission.digest,
                'Application bootstrap commission changed')
        require(gate._policy() == host, 'Host enrollment authority changed')
        if ownership:
            blocker = context.bootstrap_blocker()
            require(blocker is None, 'Bootstrap ownership is not available')

    @contextmanager
    def writer_fence():
        authority()
        with gate.enter(mutation=True, commission_digest=commission.digest,
                        context=commission.context, namespace=commission.namespace):
            authority()
            yield

    def capacity_reader(*, deadline_at, observation_cut=None, native_receipt_callback=None,
                        observation_inventory=None):
        # A resource may take longer to deploy, but one complete observation
        # still has one shared observation budget, including authority checks.
        deadline_at = min(deadline_at, datetime.now(timezone.utc) +
                          timedelta(milliseconds=commission.observation_operation_timeout_ms))
        authority()
        if continuation is not None:
            commission.execution  # Revalidate persisted closed membership before joining capacity.
        active_basis = context.city_bootstrap_current_basis()
        from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis
        current_basis = ((active_basis[1], active_basis[4]) if active_basis is not None
            and type(active_basis[1]) is BootstrapCurrentBasis else None)
        inventory = sources['inventory'] if observation_inventory is None else observation_inventory
        return inventory.deployment_capacity(commission=commission,
            journal_sources=sources['journal_sources'], repository=context.city_allocation_repository,
            manifest_binding=sources['manifest_binding'], accounting_policy=sources['accounting_policy'],
            admission_profile=sources['admission_profile'], deadline_at=deadline_at,
            bootstrap_parent_bindings=parent_bindings, observation_cut=observation_cut,
            bootstrap_current_basis=current_basis, **({'native_receipt_callback': native_receipt_callback}
                if native_receipt_callback is not None else {}))

    capacity_without_execution_scope = capacity_reader
    def capacity_reader(*, deadline_at, reconciliation_readback=None):
        with execution_scope(deadline_at):
            observed = capacity_without_execution_scope(deadline_at=deadline_at)
            active = context.city_bootstrap_current_basis()
            from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis
            if active is None or type(active[1]) is not BootstrapCurrentBasis:
                return observed
            from backend.onprem.domain.intents.allocation_ports import BootstrapDeploymentCapacityReceipt
            basis, run_identity = active[1], active[4]
            basis.assert_write_current(operation_id=basis.operation_id, commission=commission, run_identity=run_identity)
            operation_prefix = (commission.digest if basis.operation_id.startswith(commission.digest+':ue:')
                                else commission.execution_digest)
            parent = basis.operation_id.removeprefix(operation_prefix + ':')
            receipt = context.resident_population.bootstrap_record()['commands'].get(parent)
            require(receipt is not None and receipt['operationId'] == basis.operation_id,
                    'Current capacity requires exact prepared parent')
            require(basis.census.source_cut_json is not None, 'Current bootstrap source cut unavailable')
            progress = active[5]
            def closing_guard(*, claim=None, native_readback=None):
                from backend.onprem.domain.evidence.bootstrap import (
                    bootstrap_native_facts,
                    inspect_bootstrap_source_cut,
                )
                basis.assert_write_current(operation_id=basis.operation_id, commission=commission, run_identity=run_identity)
                authority()
                if reconciliation_readback is not None:
                    _require_recovery_incarnation(reconciliation_readback, native_readback)
                first = bootstrap_claim_cut(context, sources, deadline_at=deadline_at)
                native, native_readback = bootstrap_closing_native_capture(sources['inventory'],executor,
                    claim=claim,native_readback=native_readback,deadline_at=deadline_at)
                last = bootstrap_claim_cut(context, sources, deadline_at=deadline_at)
                require(_stable_journal_rows(first[0]) == _stable_journal_rows(last[0]) and first[1] == last[1],
                        'Bootstrap closing journals changed during native read')
                actual = dict(native=bootstrap_native_facts(native), journals=last[0], claims=last[1],
                    effective={identifier:context.city_allocation_repository.effective_deployment_manifest(identifier)
                        for identifier in last[1]})
                if claim is not None:
                    require(context.city_allocation_repository.deployment_claim(claim['id']) == claim,
                            'Bootstrap exact current child changed')
                    if basis.operation_id.startswith(commission.digest+':ue:'):
                        guard = getattr(context,'city_bootstrap_registration_claim_guard',None)
                        require(callable(guard),'Exact current resident claim guard required')
                        guard(claim)
                    else:
                        commission.inspect_execution_claim(claim)
                inspect_bootstrap_source_cut(progress['cut'], actual, parent=parent, receipt=receipt,
                    claim=claim, native_readback=native_readback)
                runtime_guard()
                basis.assert_write_current(operation_id=basis.operation_id, commission=commission, run_identity=run_identity)
                if claim is not None and claim['status'] == 'committed' and native_readback is not None:
                    progress['cut'] = actual
            return BootstrapDeploymentCapacityReceipt.from_observation(observed, basis=basis,
                commission=commission, run_identity=run_identity, deadline_at=deadline_at, closing_guard=closing_guard)

    def unclaimed_capacity(*, deadline_at):
        cutoff = min(deadline_at, datetime.now(timezone.utc) +
                     timedelta(milliseconds=commission.observation_operation_timeout_ms))
        return _recovery_capacity(capacity_reader, deadline_at=cutoff)

    capacity_reader.unclaimed_capacity = unclaimed_capacity

    def capacity_observation(*, deadline_at, physical, opening_journals):
        with execution_scope(deadline_at):
            return capacity_without_execution_scope(deadline_at=deadline_at,
                observation_cut=(physical,opening_journals))
    capacity_reader.observation_cut = capacity_observation
    from functools import partial
    capacity_reader.cold_observation_cut = partial(_cold_capacity_cut, commission, sources['inventory'],
        execution_scope, capacity_without_execution_scope)
    def registration_batch_capture(*, deadline_at):
        receipts = []
        with execution_scope(deadline_at):
            observed = capacity_without_execution_scope(deadline_at=deadline_at,
                native_receipt_callback=receipts.append)
        require(len(receipts) == 1, 'Batch capacity requires one exact native opening')
        return observed, receipts[0]
    capacity_reader.registration_batch_capture = registration_batch_capture
    # Read-only producer identity for a same-call physical/capacity window.
    # This is not a receipt cache and never substitutes the admission reader.
    capacity_reader.observation_inventory = sources['inventory']
    def current_operation():
        from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis
        active = context.city_bootstrap_current_basis()
        return active if active is not None and type(active[1]) is BootstrapCurrentBasis else None
    capacity_reader.current_operation = current_operation

    (
        artifact_admission, claim_identity, parent_binding, registration_placement,
        expected_manifest, dependency_manifest,
    ) = build_deployment_manifest_readers(
        all_manifests=all_manifests, artifact_policy=artifact_policy, authority=authority,
        commission=commission, creates=creates, deepcopy=deepcopy,
        parent_bindings=parent_bindings, require=require, resource_deadline=resource_deadline,
        sources=sources,
    )

    def retained_preconditions(deadline_at, objects=None):
        if not retained:
            return
        if objects is None:
            # Fresh on every guard: batching removes repeated CLI setup, not
            # any retained UID/revision/content checks or dispatch-time reads.
            keys={(before['kind'],before['metadata']['name']) for _,before in retained}
            objects=read_named_deployment_objects(executor,keys,deadline_at=deadline_at,
                concurrency=sources['inventory'].read_concurrency)
        for desired, before in retained:
            key=(before['kind'],before['metadata']['name'])
            actual = objects.get(key,{})
            # Kubernetes omits an empty ownerReferences array. Normalize only
            # that structural omission in this local comparison, never on API objects.
            canonical = deepcopy(actual)
            if canonical:
                refs = canonical.get('metadata', {}).get('ownerReferences', [])
                require(type(refs) is list and refs == [], 'Retained dependency acquired an owner')
                canonical['metadata']['ownerReferences'] = refs
                for key in ('labels', 'annotations'):
                    values = canonical['metadata'].get(key, {})
                    require(type(values) is dict, 'Retained dependency metadata shape changed')
                    canonical['metadata'][key] = values
            pinned = before
            if before['kind'] == 'PodDisruptionBudget' and canonical:
                # The disruption controller updates status as each MongoDB Pod
                # becomes Ready. Preserve the admitted spec, generation, UID
                # and owner pin across these resourceVersion increments.
                meta = canonical['metadata']
                require(meta.get('resourceVersion') and not meta.get('deletionTimestamp')
                        and meta.get('uid') == before['metadata']['uid']
                        and meta.get('generation') == before['metadata']['generation']
                        and canonical.get('spec') == before['spec'],
                        'Retained interruption budget identity or spec changed')
                pinned = {k:v for k,v in before.items() if k != 'status'}
                pinned['metadata'] = {k:v for k,v in before['metadata'].items()
                                      if k not in {'resourceVersion', 'managedFields'}}
            require(canonical and executor.matches_native(pinned, canonical)
                    and all(canonical['metadata'].get(k, {} if k != 'ownerReferences' else []) == before['metadata'][k]
                            for k in ('labels', 'annotations', 'ownerReferences')),
                    'Retained dependency UID revision ownership or content changed')
            require(executor.matches_native({k: v for k, v in desired.items() if k not in {'metadata', 'status'}}, actual),
                    'Retained dependency does not satisfy commissioned storage or service content')

    def final_guard(row):
        authority()
        if continuation is not None:
            active = execution_capture.get()
            require(active is not None, 'Mutation requires bounded execution capture')
            capture_execution(active[1]).inspect_claim(row)
        context.resident_population.check_bootstrap_infrastructure(commission.binding, require_bound=True)
        require(row.get('status') in {'held', 'committed'}
                and context.city_allocation_repository.deployment_claim(row['id']) == row,
                'Deployment child reservation changed before dispatch')
        matched = [(item, document) for item, document in creates if claim_identity(item)[0] == row['id']]
        require(len(matched) == 1, 'Deployment claim is outside commissioned target allowlist')
        item, document = matched[0]
        _, operation = claim_identity(item)
        expected = expected_manifest(item, document)
        digest = 'sha256:' + hashlib.sha256(json.dumps(expected, sort_keys=True,
            separators=(',', ':'), allow_nan=False).encode()).hexdigest()
        commission.inspect_execution_claim(row)
        require(row['owner_kind'] == 'bootstrap' and row['owner_ref'] == commission.execution_digest
                and row['operation_id'] == operation and row['site_id'] == item['siteId']
                and row['target_key'] == '/'.join((commission.context, commission.namespace, item['kind'], item['name']))
                and row['payload']['request']['manifest'] == expected
                and row['payload']['request']['request_digest'] == digest,
                'Deployment claim manifest or ownership differs')
        record = context.resident_population.bootstrap_record()
        command = record['commands'].get(item['bootstrapKind'] + ':' + item['bootstrapTarget'], {})
        require(command.get('state') == 'prepared' and command.get('operationId') == operation
                and all(command.get(k) == v for k, v in parent_binding(
                    item['bootstrapTarget'], item['bootstrapKind']).items()),
                'No exact prepared bootstrap parent owns this deployment')
        guard_deadline = datetime.now(timezone.utc) + timedelta(milliseconds=commission.observation_operation_timeout_ms)
        if resource_deadline.get() is not None:
            guard_deadline = min(guard_deadline, resource_deadline.get())
        retained_preconditions(guard_deadline)
        for container in ((expected.get('spec') if item['kind'] == 'Pod' else
                expected.get('spec', {}).get('template', {}).get('spec')) or {}).get('containers', []):
            artifact_admission(container['image'])
        runtime_guard()

    def runtime_runner(argv, **kwargs):
        import subprocess
        if len(argv) > 6 and argv[6] == 'create':
            runtime_guard()  # After dispatch CAS, immediately before the native send.
        return subprocess.run(argv, **kwargs)
    executor = CityDeploymentExecutor(context.city_allocation_repository, context=commission.context,
        namespace=commission.namespace, capacity_reader=capacity_reader, writer_fence=writer_fence,
        final_guard=final_guard, artifact_admission=artifact_admission, runner=runtime_runner)

    dependencies = build_deployment_dependencies(
        authority=authority, claim_identity=claim_identity, commission=commission,
        context=context, creates=creates, dependency_manifest=dependency_manifest,
        execution_scope=execution_scope, executor=executor, expected_manifest=expected_manifest,
        parent_bindings=parent_bindings, require=require, retained=retained,
        retained_preconditions=retained_preconditions, sources=sources, timedelta=timedelta,
    )

    def prepare_unscoped(current_commission, target, kind, proof, receipt, *, deadline,
                         current_basis, run_identity):
        require(current_commission.digest == commission.digest and proof.commission_digest == commission.digest,
                'Bootstrap infrastructure commission differs')
        if proof.infrastructure_evidence is not None:
            proof.inspect_infrastructure(commission, now=time.time())
        else:
            proof.inspect(commission, now=time.time())
        require(any(t.target_id == target and (t.state == 'absent'
                or t.state == 'pending' and t.resumable is True) for t in proof.targets),
                'Infrastructure target absence is not proven')
        chosen = [(item, doc) for item, doc in creates
                  if (item['bootstrapTarget'], item['bootstrapKind']) == (target, kind)]
        require(chosen and receipt.get('state') == 'prepared'
                and receipt.get('operationId') == infrastructure_operation_id(commission, target, kind, deadline=deadline)
                and all(receipt.get(k) == v for k, v in parent_binding(target, kind).items()),
                'Infrastructure command has no exact create plan')
        validate_infrastructure_resume(current_commission, target, kind, receipt, deadline=deadline)
        remaining = deadline - time.monotonic()
        require(remaining > 0, 'Infrastructure deployment deadline expired')
        deadline_at = datetime.now(timezone.utc) + timedelta(seconds=remaining)
        committed_children = []
        with writer_fence(), runtime_scope(proof, deadline_at=deadline_at,
                current_basis=current_basis, run_identity=run_identity):
            initial = {claim_identity(item)[0]:context.city_allocation_repository.deployment_claim(claim_identity(item)[0])
                for item,_ in chosen}
            slice_parent = len(chosen)>1 and all(row is None or row['status']=='committed' for row in initial.values())
            previous_ids = {identifier for identifier,row in initial.items() if row is not None}
            for index, (item, manifest) in enumerate(chosen):
                # Only a different child receives a new budget. All phases of
                # the same child share one deadline; exceptions stop the loop.
                child_deadline = datetime.now(timezone.utc) + timedelta(seconds=resource_timeout)
                if index == 0:
                    child_deadline = min(deadline_at, child_deadline)
                token = resource_deadline.set(child_deadline)
                try:
                    with execution_scope(child_deadline):
                        validate_infrastructure_resume(current_commission, target, kind, receipt,
                            deadline=time.monotonic() + max(0,
                                (child_deadline - datetime.now(timezone.utc)).total_seconds()))
                        retained_preconditions(child_deadline)
                        claim_id, operation = claim_identity(item)
                        if continuation is not None and any(p['id'] == claim_id for p in continuation_document['preservedClaims']):
                            old = context.city_allocation_repository.deployment_claim(claim_id)
                            commission.inspect_execution_claim(old)
                            executor.readback(claim_id, deadline_at=child_deadline)
                            authority()
                            committed_children.append((old['id'],old['status'],old['revision'],old['payload'].get('pod_uid')))
                            continue  # Preserve original committed row bytes/revision too.
                        committed = _read_committed_infrastructure_child(commission,executor,
                            context.city_allocation_repository,claim_id=claim_id,operation_id=operation,
                            site_id=item['siteId'],manifest=manifest,deadline_at=child_deadline,guard=final_guard)
                        if committed is not None:
                            committed_children.append((committed['id'],committed['status'],committed['revision'],committed['payload'].get('pod_uid')))
                            continue
                        committed = executor.execute(claim_id=claim_id, owner_kind='bootstrap', owner_ref=commission.execution_digest,
                            operation_id=operation, site_id=item['siteId'], manifest=manifest, deadline_at=child_deadline)
                        committed_children.append((committed['id'],committed['status'],committed['revision'],committed['payload'].get('pod_uid')))
                        if slice_parent and claim_id not in previous_ids:
                            rows = [(claim_identity(entry)[0],context.city_allocation_repository.deployment_claim(claim_identity(entry)[0]))
                                for entry,_ in chosen]
                            require(all(row is None or row['status']=='committed' for _,row in rows),
                                'Infrastructure slice has unresolved child state')
                            remaining_ids = tuple(identifier for identifier,row in rows if row is None)
                            if remaining_ids:
                                from backend.onprem.domain.evidence.bootstrap import BootstrapInfrastructureProgress
                                runtime_guard()
                                return BootstrapInfrastructureProgress.from_committed_child(commission=commission,
                                    basis=current_basis,run_identity=run_identity,target=target,kind=kind,
                                    parent_receipt=receipt,new_child=committed,
                                    committed=tuple(row for _,row in rows if row is not None),
                                    remaining=remaining_ids,previous_ids=previous_ids)
                finally:
                    resource_deadline.reset(token)
        return dict(operation_id=receipt['operationId'],status='children-committed',evidence_ref='sha256:'+
            hashlib.sha256(json.dumps(committed_children,separators=(',',':')).encode()).hexdigest())

    def prepare(current_commission, target, kind, proof, receipt, *, deadline,
                current_basis=None, run_identity=None):
        from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis
        require(type(current_basis) is BootstrapCurrentBasis and current_basis.census is proof,
                'Current operation-local bootstrap basis required for deployment')
        current_basis.assert_write_current(operation_id=receipt['operationId'],
            commission=commission, run_identity=run_identity)
        deadline_at = datetime.now(timezone.utc) + timedelta(seconds=max(0, deadline-time.monotonic()))
        with execution_scope(deadline_at):
            return prepare_unscoped(current_commission, target, kind, proof, receipt, deadline=deadline,
                current_basis=current_basis, run_identity=run_identity)

    verify_progress = build_progress_verifier(
        authority=authority, claim_identity=claim_identity, commission=commission,
        context=context, creates=creates, execution_scope=execution_scope, executor=executor,
        expected_manifest=expected_manifest, gate=gate, parent_binding=parent_binding,
        require=require, timedelta=timedelta,
    )
    prepare.verify_progress = verify_progress

    def infrastructure_operation_id(current, target, kind, *, deadline):
        require(current.digest == commission.digest and kind in {'core', 'ran'},
                'Infrastructure execution operation scope differs')
        deadline_at = datetime.now(timezone.utc) + timedelta(seconds=max(0, deadline-time.monotonic()))
        with execution_scope(deadline_at):
            require(kind + ':' + target in current_parent_bindings, 'Unknown infrastructure parent')
            return commission.execution_digest + ':' + kind + ':' + target

    def validate_infrastructure_resume(current, target, kind, receipt, *, deadline):
        require(current.digest == commission.digest and kind in {'core', 'ran'},
                'Infrastructure resume scope differs')
        deadline_at = datetime.now(timezone.utc) + timedelta(seconds=max(0, deadline-time.monotonic()))
        with execution_scope(deadline_at):
            authority()
            parent = kind + ':' + target
            record = context.resident_population.bootstrap_record()
            require(record['binding'] == json.loads(json.dumps(commission.binding)),
                    'Infrastructure resume active binding differs')
            persisted = record['commands'].get(parent)
            require(persisted == receipt and receipt.get('state') == 'prepared'
                    and receipt.get('operationId') == commission.execution_digest + ':' + parent,
                    'Infrastructure resume requires exact durable prepared receipt')
            require(all(receipt.get(k) == v for k,v in parent_binding(target,kind).items()),
                    'Infrastructure resume parent plan differs')
            if continuation is not None:
                document = commission.execution.approval.document()
                bridge = document['parentPlans'][parent]
                if parent in document['expectedCommands']:
                    require(receipt == document['expectedCommands'][parent]
                            and canonical_digest(receipt) == bridge['previousCommandDigest'],
                            'Infrastructure historical receipt changed')
                else:
                    require(bridge['previous'] is None and bridge['previousCommandDigest'] is None,
                            'Infrastructure new parent is outside continuation bridge')

    continue_infrastructure, reconcile_infrastructure = build_infrastructure_maintenance(
        authority=authority, capacity_reader=capacity_reader,
        capture_execution=capture_execution if continuation is not None else None,
        claim_identity=claim_identity, commission=commission, context=context,
        contextmanager=contextmanager, continuation=continuation,
        continuation_document=continuation_document if continuation is not None else None,
        creates=creates, current_binding=current_binding,
        execution_capture=execution_capture if continuation is not None else None,
        execution_scope=execution_scope, executor=executor, expected_manifest=expected_manifest,
        gate=gate, journals=journals, parent_bindings=parent_bindings, require=require,
        resource_timeout=resource_timeout, retained=retained,
        retained_preconditions=retained_preconditions, root=root, runtime_scope=runtime_scope,
        sources=sources, timedelta=timedelta,
        validate_infrastructure_resume=validate_infrastructure_resume, writer_fence=writer_fence,
    )
    prepare.reconcile_pending = reconcile_infrastructure
    def has_pending_readback(current, record):
        """A restart hint only. The POST rechecks the live child and its owner."""
        if current.execution_digest != commission.execution_digest or record['binding'] != current_binding:
            return False
        for item, _ in creates:
            identifier, operation = claim_identity(item)
            parent = record['commands'].get(item['bootstrapKind'] + ':' + item['bootstrapTarget'], {})
            if parent.get('operationId') != operation:
                continue
            row = context.city_allocation_repository.deployment_claim(identifier)
            if (row and row['status'] == 'dispatch_unknown' and row['operation_id'] == operation
                    and row['owner_kind'] == 'bootstrap' and row['owner_ref'] == current.execution_digest
                    and row['target_key'] == '/'.join((current.context, current.namespace, item['kind'], item['name']))):
                current.inspect_execution_claim(row)
                return True
        return False
    prepare.has_pending_readback = has_pending_readback
    authority(ownership=False)  # No native I/O or journal reads/writes before startup initializes stores.
    context.city_observation_configuration = observation
    context.city_prepare_infrastructure = prepare
    context.city_deployment_artifact_admission = artifact_admission
    context.city_deployment_parent_binding = parent_binding
    context.city_deployment_parent_bindings = deepcopy(parent_bindings)
    context.city_deployment_dependencies = dependencies
    context.city_registration_placement = registration_placement
    context.city_deployment_host_gate = gate
    context.city_deployment_authority = authority
    context.city_deployment_sources = sources
    context.city_deployment_execution_scope = execution_scope
    context.city_continue_infrastructure = continue_infrastructure if continuation is not None else None
    context.city_infrastructure_operation_id = infrastructure_operation_id
    context.city_validate_infrastructure_resume = validate_infrastructure_resume
    if 'bootstrapSubscriptions' in root:
        from backend.onprem.orchestration.city_bootstrap.infrastructure_capture import NativeBootstrapSubscriberReader
        from backend.onprem.runtime.ue.kubernetes import KubeadmDriver
        subscriber_reader = NativeBootstrapSubscriberReader(**root['bootstrapSubscriptions'], commission=commission,
            repository=context.resident_population, driver=KubeadmDriver(commission.context, commission.namespace),
            source_binding=lambda value, *, deadline: bind_bootstrap_subscription_source(
                context, sources, value, deadline=deadline))
        def adopt(current_commission, *, deadline, current_basis, run_identity):
            require(current_commission.digest == commission.digest, 'Bootstrap adoption commission changed')
            current_basis.assert_write_current(operation_id=commission.digest+':adopt-population',
                commission=commission, run_identity=run_identity)
            deadline_at = datetime.now(timezone.utc)+timedelta(seconds=max(0,deadline-time.monotonic()))
            with writer_fence(), execution_scope(deadline_at), runtime_scope(current_basis.census, deadline_at=deadline_at,
                    current_basis=current_basis, run_identity=run_identity):
                evidence = subscriber_reader.capture_current(deadline=deadline,
                    current_basis=current_basis, run_identity=run_identity)
                authority()
                current_basis.assert_write_current(operation_id=commission.digest+':adopt-population',
                    commission=commission, run_identity=run_identity)
                return context.resident_population.adopt_bootstrap_current(commission.binding, evidence=evidence,
                    context=commission.context, namespace=commission.namespace)
        context.city_bootstrap_adoption = adopt
    return executor
