"""Build the maintenance workflow against its pinned continuation inputs."""
from __future__ import annotations
from backend.onprem.core.time_codec import iso_datetime
from datetime import datetime, timezone
from pathlib import Path
import hashlib
import json
import time
from backend.onprem.orchestration.city_bootstrap.infrastructure_capture import bootstrap_claim_cut
from backend.onprem.orchestration.city_bootstrap.deployment_evidence import (
    _recovery_capacity,
    _require_recovery_incarnation,
    bootstrap_closing_native_capture,
    read_named_deployment_objects,
)


def build_infrastructure_maintenance(
    *,
    authority, capacity_reader, capture_execution, claim_identity, commission, context,
    contextmanager, continuation, continuation_document, creates, current_binding,
    execution_capture, execution_scope, executor, expected_manifest, gate, journals,
    parent_bindings, require, resource_timeout, retained, retained_preconditions, root,
    runtime_scope, sources, timedelta, validate_infrastructure_resume, writer_fence,
):
    def maintain_infrastructure(current, *, deadline, validate_only=False, allow_transition=False):
        """Maintain exact infrastructure lineage and reconcile uncertain children.

        The optional approved transition uses its original CAS. Same-binding
        maintenance can commit only an exact existing claim after fresh native
        readback; it cannot reserve, CREATE, adopt UE or register anything.
        """
        require(current.digest == commission.digest,
                'Infrastructure reconciliation commission differs')
        import math
        require(type(deadline) in (int,float) and math.isfinite(deadline),
                'Transition operation deadline invalid')
        deadline_at = datetime.now(timezone.utc) + timedelta(
            seconds=max(0,min(resource_timeout,deadline-time.monotonic())))
        from backend.onprem.storage.core.connection import controller_fence
        from backend.onprem.domain.intents.bootstrap_continuation import BootstrapMaintenanceCut
        observation_budget = timedelta(milliseconds=commission.observation_operation_timeout_ms)
        def observation_deadline():
            now = datetime.now(timezone.utc)
            require(now < deadline_at, 'Transition operation deadline expired')
            return min(deadline_at, now + observation_budget)
        def observed_before(cutoff):
            require(datetime.now(timezone.utc) < cutoff, 'Transition observation phase deadline expired')
        controller = context.ue_controller
        lease_check = [None]
        def controller_owned():
            if lease_check[0] is not None:
                lease_check[0]()
        @contextmanager
        def controller_scope():
            with controller.process_lock_scope(Path(journals['runtime-generations'])) as verify:
                lease_check[0] = verify
                if verify is not None:
                    yield
                else:
                    with controller_fence(Path(journals['runtime-generations'])):
                        yield
        with controller_scope(), writer_fence():
            record = context.resident_population.bootstrap_record()
            require(record['binding'] == current_binding or (allow_transition and continuation is not None),
                    'Infrastructure reconciliation requires exact active binding')
            if record['binding'] != current_binding:
                capture_deadline = observation_deadline()
                proof = capture_execution(capture_deadline, transition=True)
                observed_before(capture_deadline)
                live = [True]
                token = execution_capture.set((proof, deadline_at, live))
                try:
                    capacity_deadline = observation_deadline()
                    opening_journals, opening_claims = bootstrap_claim_cut(context, sources, deadline_at=capacity_deadline)
                    maintenance = BootstrapMaintenanceCut.capture(continuation, opening_journals)
                    capacity = sources['inventory'].deployment_capacity(commission=commission,
                        journal_sources=sources['journal_sources'], repository=context.city_allocation_repository,
                        manifest_binding=sources['manifest_binding'], accounting_policy=sources['accounting_policy'],
                        admission_profile=sources['admission_profile'], deadline_at=capacity_deadline,
                        bootstrap_parent_bindings=parent_bindings, maintenance_cut=maintenance)
                    observed_before(capacity_deadline)
                    from backend.onprem.domain.intents.allocation_ports import DeploymentCapacityReceipt
                    require(type(capacity) is DeploymentCapacityReceipt
                        and datetime.now(timezone.utc) < deadline_at
                        and capacity.node_uid == continuation_document['scope']['nodeUid']
                        and capacity.occupied_cpu_millicores <= capacity.cpu_millicores
                        and capacity.occupied_memory_bytes <= capacity.memory_bytes,
                        'Transition capacity evidence incomplete or overcommitted')
                    caps = {site.id: commission.city.profile(site.capacity_profile_ref, 'capacity').cap
                            for site in commission.city.definition.facilities if site.kind != 'gnb'}
                    require(all(site in caps and cpu <= caps[site].cpu_millicores
                        and memory <= caps[site].memory_bytes for site,cpu,memory in capacity.site_usage),
                        'Transition site capacity overcommitted')
                    scope = continuation_document['scope']
                    def native_cut(phase_deadline):
                        observed_before(phase_deadline)
                        keys = {(row['payload']['request']['manifest']['kind'],
                                 row['payload']['request']['manifest']['metadata']['name'])
                                for row in opening_claims.values()}
                        keys.update((before['kind'], before['metadata']['name']) for _, before in retained)
                        objects = read_named_deployment_objects(executor, keys, deadline_at=phase_deadline,
                            concurrency=sources['inventory'].read_concurrency)
                        retained_preconditions(phase_deadline, objects=objects)
                        for row in opening_claims.values():
                            expected = context.city_allocation_repository.effective_deployment_manifest(row['id'])
                            actual = objects.get((expected['kind'], expected['metadata']['name']), {})
                            require(executor.matches_native(expected, actual)
                                and actual.get('metadata', {}).get('uid') == row['payload']['pod_uid']
                                and not actual.get('metadata', {}).get('deletionTimestamp')
                                and (expected['kind'] != 'ConfigMap' or all(actual.get(key) == expected.get(key)
                                     for key in ('data', 'binaryData'))), 'Transition preserved native identity differs')
                        nodes = executor._command(['get','nodes','-o','json'], deadline_at=phase_deadline)
                        require(sum(row['metadata']['uid'] == scope['nodeUid'] for row in nodes['items']) == 1,
                                'Transition original host identity differs')
                        require(executor._command(['get','namespace','kube-system','-o','json'], deadline_at=phase_deadline)
                                    ['metadata']['uid'] == scope['clusterUid']
                            and executor._command(['get','namespace',commission.namespace,'-o','json'], deadline_at=phase_deadline)
                                    ['metadata']['uid'] == scope['namespaceUid'], 'Transition native scope differs')
                        full_host = sources['inventory'].collect_census(deadline_at=phase_deadline, include_owners=True)
                        observed_before(phase_deadline)
                        require(full_host['complete'] and full_host['hostComplete'] and full_host['ownersComplete'],
                                'Transition full host native census incomplete')
                        return dict(objects={key: (value.get('metadata', {}).get('uid'),
                                      value.get('metadata', {}).get('resourceVersion')) for key,value in objects.items()},
                            host={key: full_host[key] for key in
                                  ('scope','pods','nodes','hostPods','hostAccounting','controllers')})
                    original_native = native_cut(observation_deadline())
                    # The repository calls final_guard before and after its
                    # update. Both guards and both claims reads share ONE
                    # closing observation budget, including transaction waits.
                    closing_deadline = observation_deadline()
                    def closing_claims():
                        observed_before(closing_deadline)
                        result = bootstrap_claim_cut(context, sources, deadline_at=closing_deadline)
                        observed_before(closing_deadline)
                        return result
                    def final_guard():
                        controller_owned()
                        authority()
                        require(datetime.now(timezone.utc) < deadline_at, 'Transition commit deadline expired')
                        latest, claims = closing_claims()
                        content = lambda cut: {name:{key:value for key,value in row.items() if key != 'observedAt'}
                                               for name,row in cut.items()}
                        require(content(latest) == content(opening_journals) and claims == opening_claims,
                                'Transition complete journal cut changed')
                        require(native_cut(closing_deadline) == original_native, 'Transition native objects changed before commit')
                        require(datetime.now(timezone.utc) < deadline_at,
                                'Transition operation deadline expired before commit')
                        controller_owned()
                    if validate_only:
                        final_guard()
                        return dict(state='validated', nativeWrites=False, journalWrites=False,
                                    bindingNeedsTransition=True, preservedClaims=len(opening_claims),
                                    residents=commission.count)
                    result = context.resident_population.continue_bootstrap_infrastructure(continuation,
                        current_binding=current_binding, scope=scope,
                        expected_revision=continuation_document['expectedRevisions']['populationRevision'],
                        expected_binding_revision=continuation_document['expectedRevisions']['bindingRevision'],
                        claims_reader=lambda:list(closing_claims()[1].values()),
                        final_guard=final_guard)
                    require(result['executionDigest'] == proof.digest, 'Transition execution identity changed')
                finally:
                    live[0] = False
                    execution_capture.reset(token)
            if record['binding'] == current_binding:
                # Explicit start only: settle previously dispatched children
                # before the physical-absence census, which correctly rejects
                # unknown writers. This path cannot reserve or CREATE anything.
                with execution_scope(deadline_at,capture_deadline_at=observation_deadline()):
                    accounting_deadline = observation_deadline()
                    _, claims = bootstrap_claim_cut(context, sources, deadline_at=accounting_deadline)
                    pending = []
                    for row in claims.values():
                        if row['status'] != 'dispatch_unknown':
                            continue
                        commission.inspect_execution_claim(row)
                        if not row['operation_id'].startswith(commission.digest+':ue:'):
                            pending.append(row)
                    if pending:
                        capacity = _recovery_capacity(capacity_reader, deadline_at=accounting_deadline)
                        require(datetime.now(timezone.utc) < deadline_at
                            and capacity.occupied_cpu_millicores <= capacity.cpu_millicores
                            and capacity.occupied_memory_bytes <= capacity.memory_bytes,
                            'Infrastructure reconciliation host capacity exceeded')
                        caps = {site.id: commission.city.profile(site.capacity_profile_ref,'capacity').cap
                                for site in commission.city.definition.facilities if site.kind != 'gnb'}
                        require(all(site in caps and cpu <= caps[site].cpu_millicores
                            and memory <= caps[site].memory_bytes for site,cpu,memory in capacity.site_usage),
                            'Infrastructure reconciliation site capacity exceeded')
                        retained_preconditions(accounting_deadline)
                    observed_before(accounting_deadline)
                    for row in pending:
                        readback_deadline = observation_deadline()
                        commission.inspect_execution_claim(row)
                        parent = row['operation_id'].removeprefix(commission.execution_digest+':')
                        kind, separator, target = parent.partition(':')
                        require(separator and kind in {'core','ran'}
                            and (root.get('bootstrapPhase','full') != 'core-infrastructure' or kind == 'core'),
                            'Infrastructure reconciliation parent is outside current phase')
                        receipt = context.resident_population.bootstrap_record()['commands'].get(parent)
                        require(type(receipt) is dict, 'Infrastructure reconciliation prepared parent missing')
                        validate_infrastructure_resume(current, target, kind, receipt,
                            deadline=time.monotonic()+max(0,(readback_deadline-datetime.now(timezone.utc)).total_seconds()))
                        planned = [(item, document) for item, document in creates
                            if claim_identity(item)[0] == row['id']]
                        require(len(planned) == 1, 'Infrastructure reconciliation claim is outside plan')
                        item, document = planned[0]
                        expected = expected_manifest(item, document)
                        request_digest = 'sha256:' + hashlib.sha256(json.dumps(expected,
                            sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
                        require(row['owner_kind'] == 'bootstrap' and row['owner_ref'] == commission.execution_digest
                            and row['operation_id'] == claim_identity(item)[1]
                            and (item['bootstrapKind'],item['bootstrapTarget']) == (kind,target)
                            and row['site_id'] == item['siteId']
                            and row['target_key'] == '/'.join((commission.context,commission.namespace,item['kind'],item['name']))
                            and (continuation is not None or (
                                row['payload']['request']['manifest'] == expected
                                and row['payload']['request']['request_digest'] == request_digest)),
                            'Infrastructure reconciliation original request differs from plan')
                        first = executor.readback(row['id'], deadline_at=readback_deadline)
                        authority()
                        controller_owned()
                        require(context.city_allocation_repository.deployment_claim(row['id']) == row
                            and context.resident_population.bootstrap_record()['commands'].get(parent) == receipt,
                            'Infrastructure reconciliation source claim or parent changed')
                        if validate_only:
                            second = executor.readback(row['id'], deadline_at=readback_deadline)
                            observed_before(readback_deadline)
                            _require_recovery_incarnation(first, second)
                        else:
                            # An uncertain CREATE is reconciled from a new complete
                            # source cut, never from its historical observation or
                            # from a fabricated protocol-ready/absence snapshot.
                            from backend.onprem.domain.evidence.bootstrap import (
                                BootstrapCensus,
                                BootstrapCurrentBasis,
                                BootstrapTarget,
                                BootstrapUe,
                                bootstrap_native_facts,
                            )
                            from backend.onprem.runtime.resources.city_inventory import LocalRuntimeAbsenceSource
                            observed_before(readback_deadline)
                            source_deadline = observation_deadline()
                            opening = bootstrap_claim_cut(context, sources, deadline_at=source_deadline)
                            native, refreshed = bootstrap_closing_native_capture(sources['inventory'], executor,
                                claim=row, native_readback=first, deadline_at=source_deadline)
                            _require_recovery_incarnation(first, refreshed)
                            closing = bootstrap_claim_cut(context, sources, deadline_at=source_deadline)
                            stable = lambda values: {name:{k:v for k,v in value.items() if k != 'observedAt'}
                                for name,value in values.items()}
                            require(native['complete'] is True and native['hostComplete'] is True
                                and native['ownersComplete'] is True and native['namespaceComplete'] is True
                                and stable(opening[0]) == stable(closing[0]) and opening[1] == closing[1],
                                'Reconciliation complete source cut changed')
                            require('runtimeAbsence' in root, 'Reconciliation actual runtime source required')
                            identity = LocalRuntimeAbsenceSource(**root['runtimeAbsence'],host_gate=gate).current_identity(
                                deadline_at=source_deadline)
                            observed_before(source_deadline)
                            source_cut = dict(native=bootstrap_native_facts(native),journals=closing[0],claims=closing[1],
                                effective={key:context.city_allocation_repository.effective_deployment_manifest(key)
                                    for key in closing[1]})
                            observed = iso_datetime(native['observedAt'], normalize_z=False).timestamp()
                            targets = tuple(BootstrapTarget(component['name'],component['kind'],'unknown',native['evidenceRef'])
                                for component in commission.compiled['compiledCity']['coreComponents'])
                            from backend.onprem.domain.city.startup import deployed_gnb_cells
                            targets += tuple(BootstrapTarget(cell['id'],'ran','unknown',native['evidenceRef'])
                                for cell in deployed_gnb_cells(commission.compiled))
                            census = BootstrapCensus(commission.digest,native['evidenceRef'],observed,False,targets,
                                tuple(BootstrapUe(binding.ue_id,'unknown',None,None,None,None,native['evidenceRef'])
                                    for binding in commission.bindings),None,None,None,None,(native['evidenceRef'],),None,
                                source_cut_json=json.dumps(source_cut,sort_keys=True,separators=(',',':')),
                                runtime_identity=identity)
                            run_identity = object()
                            basis = BootstrapCurrentBasis.create(operation_id=row['operation_id'],commission=commission,
                                census=census,run_identity=run_identity,reconciliation_claim=row['id'])
                            basis_record = basis.to_record()
                            population = context.resident_population
                            version = population.bootstrap_observe(commission.digest,
                                {'state':'reconciling','observedAt':observed},current_basis=basis,
                                expected_version=population.bootstrap_record()['decisionVersion'],
                                action={'kind':'reconcile-only','claimId':row['id']})
                            basis.bind_current_guard(lambda: population.check_bootstrap_current_basis(commission.digest,
                                operation_id=row['operation_id'],expected_version=version,basis_record=basis_record))
                            outcome = 'unknown'
                            try:
                                reconciliation_deadline = observation_deadline()
                                with runtime_scope(census,deadline_at=reconciliation_deadline,current_basis=basis,run_identity=run_identity):
                                    current_capacity = _recovery_capacity(capacity_reader, deadline_at=reconciliation_deadline,
                                        reconciliation_readback=first)
                                    executor.reconcile(row['id'],deadline_at=reconciliation_deadline,expected_uid=first.pod_uid,
                                        current_capacity=current_capacity)
                                    observed_before(reconciliation_deadline)
                                outcome = 'completed'
                            finally:
                                basis.revoke()
                                population.bootstrap_finish_decision(commission.digest,operation_id=row['operation_id'],
                                    expected_version=version,basis_record=basis_record,outcome=outcome)
                    if validate_only:
                        return dict(state='validated', pendingReconciliations=len(pending),
                                    nativeWrites=False,journalWrites=False)
        with execution_scope(deadline_at,capture_deadline_at=observation_deadline()):
            authority()
    def continue_infrastructure(current, *, deadline, validate_only=False):
        require(continuation is not None and current.digest == commission.digest,
                'Explicit current continuation approval required')
        return maintain_infrastructure(current, deadline=deadline, validate_only=validate_only,
                                       allow_transition=True)

    def reconcile_infrastructure(current, *, deadline):
        # Same-commission explicit start only. No lineage transition and no
        # reserve/CREATE: reuse the exact guarded unknown-child readback above.
        require(current.digest == commission.digest
            and context.resident_population.bootstrap_record()['binding'] == current_binding,
            'Infrastructure reconciliation requires exact active binding')
        authority()
        cutoff = datetime.now(timezone.utc) + timedelta(seconds=max(0, min(
            commission.observation_operation_timeout_ms / 1000, deadline-time.monotonic())))
        _, claims = bootstrap_claim_cut(context, sources, deadline_at=cutoff)
        if not any(row['status'] == 'dispatch_unknown'
                and not row['operation_id'].startswith(commission.digest+':ue:') for row in claims.values()):
            return
        return maintain_infrastructure(current, deadline=deadline)

    return continue_infrastructure, reconcile_infrastructure

import msgspec
from backend.onprem.domain.city.profiles import ProfileCatalog, profile_record
from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.intents.config_revision import config_revision_lineage
from backend.onprem.domain.intents.bootstrap_continuation import BootstrapContinuation, require
from backend.onprem.domain.city.bootstrap import BootstrapExecution
from backend.onprem.runtime.sources.bootstrap_configuration import (
    load_commission,
    observation_document,
    observation_file,
    source_revision,
)


def continuation_input_pins(configuration, *, commission_file=None):
    """Bind deployment inputs only; installed Python code is not an authority."""
    import os
    root = configuration.read()
    commission_sha = source_revision(dict(path=commission_file or os.environ.get('CITYVERSE_BOOTSTRAP_COMMISSION_FILE')))
    # Runtime observation duration is not a manifest, resident or operation-ID
    # authority change. It remains frozen by the full per-operation source read.
    # A targeted replacement also uses its own journal and per-operation source
    # check. It does not change any compiled CREATE or shared image profile.
    return {'deploymentRoot': digest({k:v for k,v in root.items()
                                     if k not in {'bootstrapContinuation', 'observationOperationTimeoutMilliseconds',
                                                  'residentReplacement'}}),
            'commissionFile': commission_sha}


def continuation_operational_inputs(ref, *, current=False):
    """Read immutable historical artifacts, never as current source authority.

    An old journal may refer to the original bytes with a content digest. That
    digest is evidence about history, not an approval required by current
    sources. Do not normalize or rewrite the stored document to load it.
    """
    from infrastructure.onprem.city_compiler.input import load_city, load
    def historical(reference):
        require(type(reference) is dict and set(reference) in
                ({'path'}, {'path', 'sha256'}), 'Historical artifact reference invalid')
        raw = observation_file({'path': reference['path']})
        if 'sha256' in reference:
            require(type(reference['sha256']) is str
                    and hashlib.sha256(raw).hexdigest() == reference['sha256'],
                    'Historical artifact bytes differ')
        return raw
    value = json.loads(historical(ref))
    require(set(value) == {'schemaVersion','cityInput','baseValues','compiledValues',
        'registrationProfile','identityMapping','execution','commissionDigest'}
        and value['schemaVersion']=='cityverse.bootstrap-commission/v1', 'Historical commission shape differs')
    source_keys = ('cityInput','baseValues','compiledValues','registrationProfile','identityMapping')
    for key in source_keys:
        historical(value[key])
    reference_shapes = {frozenset(value[key]) for key in source_keys}
    path_sources = reference_shapes == {frozenset({'path'})}
    hashed_sources = reference_shapes == {frozenset({'path', 'sha256'})}
    require(path_sources or hashed_sources, 'Mixed historical source reference contracts')
    definition, records, runtime = load_city(Path(value['cityInput']['path']))
    compiled = load(Path(value['compiledValues']['path']))
    native = load(Path(value['registrationProfile']['path']))
    mapping = load(Path(value['identityMapping']['path']))
    # These are two explicit source contracts, not alternate digest attempts.
    # Path-only commissioning uses the real typed compiler (including defaults).
    # Immutable hash-referenced history retains its original raw payload pins;
    # re-typing those bytes would add fields absent from its original schema.
    if current:
        require(type(ref) is dict and set(ref) == {'path'} and path_sources,
                'Current source requires path-only reference')
    if path_sources:
        validated = load_commission(ref['path'])
        profiles = sorted((dict(ref=p.ref, version=p.version, kind=p.kind, digest=p.digest)
                           for p in validated.source_profiles), key=lambda p:p['ref'])
    else:
        profiles = sorted((dict(ref=p['ref'], version=p['version'], kind=p['kind'],
                                digest=digest(p['data'])) for p in records), key=lambda p:p['ref'])
    require(digest(dict(compiled=compiled,native=native,mapping=mapping,execution=value['execution'],
        sourceProfilePins=profiles))
        == value['commissionDigest'], 'Historical artifact authority digest differs')
    return value, dict(definition=msgspec.to_builtins(definition),profiles=records,runtime=runtime,
        registration=native,mapping=mapping,execution=value['execution'],base=load(Path(value['baseValues']['path']))), compiled


def continuation_config_revision_plan(reference, *, previous_commission, current_commission, scope, claims,
                                      revision_rows=()):
    """Exact data-only revision plan, not native send authority."""
    value = observation_document(reference)
    require(type(value) is dict and set(value) == {'schemaVersion','previousCommission',
        'currentCommission','scope','revisions','planId'}
        and value['schemaVersion'] == 'cityverse.bootstrap-config-revisions/v1'
        and value['previousCommission'] == previous_commission
        and value['currentCommission'] == current_commission and value['scope'] == scope,
        'Config revision plan source or scope differs')
    rows = value['revisions']
    fields = {'claimId','beforeManifest','desiredManifest','expectedUid','expectedResourceVersion','revisionId'}
    require(type(rows) is list and bool(rows)
        and all(type(row) is dict and set(row) == fields for row in rows), 'Exact config revisions required')
    base = {k:v for k,v in value.items() if k != 'planId'}
    base['revisions'] = [{k:v for k,v in row.items() if k != 'revisionId'} for row in rows]
    require(value['planId'] == 'sha256:' + digest(base), 'Config revision plan identity differs')
    originals = {row['id']:row for row in claims}
    require(len(originals) == len(claims), 'Duplicate original claim')
    effective = config_revision_lineage(claims, revision_rows)
    names = set()
    for row in rows:
        old, new = row['beforeManifest'], row['desiredManifest']
        claim = originals.get(row['claimId'])
        require(claim is not None and claim['status'] == 'committed' and claim['owner_kind'] == 'bootstrap'
            and old == effective[row['claimId']], 'Revision original CREATE or committed predecessor differs')
        require(row['revisionId'] == 'cm-revision-' + digest([value['planId'],row['claimId']])[:40]
            and all(type(row[k]) is str and bool(row[k]) for k in ('expectedUid','expectedResourceVersion')),
            'Revision ID or native CAS pin differs')
        from backend.onprem.domain.intents.config_revision import gnb_readiness_revision
        from backend.onprem.domain.intents.config_revision import adopted_config_revision
        require(adopted_config_revision(old, new) or gnb_readiness_revision(old, new) or (type(new) is dict and old.get('kind') == new.get('kind') == 'ConfigMap'
            and old.get('apiVersion') == new.get('apiVersion') == 'v1'
            and old['metadata']['namespace'] == scope['namespace']
            and {k:v for k,v in old.items() if k not in {'data','binaryData'}} ==
                {k:v for k,v in new.items() if k not in {'data','binaryData'}}
            and old != new), 'Revision changes non-config identity or is empty')
        names.add(old['metadata']['name'])
    require(len(names) == len(rows) and len({r['claimId'] for r in rows}) == len(rows),
            'Duplicate config revision object')
    return value


def continuation_config_revision_pins(document, repository, *, resident_manager_pins=(), resident_manager_image=None):
    """Every effective revision must be covered; a subset is never a proof."""
    from backend.onprem.storage.core.codec import row_dict
    pins = document.get('configRevisionPins', [])
    require(type(pins) is list and all(type(p) is dict and set(p) == {'id','claimId','revisionDigest'} for p in pins)
        and len({p['id'] for p in pins}) == len(pins), 'Config revision pins invalid')
    with repository.connect() as db:
        rows = [row_dict(row) for row in db.execute('SELECT * FROM city_config_revisions ORDER BY rowid')]
    require(all(row['status'] == 'committed' for row in rows), 'Unresolved config revision blocks continuation')
    actual={row['id']:(row['claim_id'],digest(row)) for row in rows}
    require(all(actual.get(p['id'])==(p['claimId'],p['revisionDigest']) for p in pins),
        'Original config revision pins changed')
    from backend.onprem.domain.intents.config_revision import (
        gnb_readiness_revision,
        resident_manager_image_revision,
    )
    covered = {p['id'] for p in pins}
    supplemental = set()
    supplemental_claims = set()
    by_id = {row['id']: row for row in rows}
    for pin in resident_manager_pins:
        require(type(pin) is dict and set(pin) == {'id','claimId','revisionDigest'}
            and all(type(value) is str for value in pin.values())
            and pin['id'] not in covered | supplemental and pin['claimId'] not in supplemental_claims
            and actual.get(pin['id']) == (pin['claimId'],pin['revisionDigest']),
            'Supplemental resident-manager revision pin differs')
        row = by_id[pin['id']]
        request = row['payload']['request']
        before = request['before_manifest']
        require(resident_manager_image is not None
            and resident_manager_image_revision(before, resident_manager_image) == request['desired_manifest']
            and before['metadata']['labels'].get('cityverse.io/deployment-claim') == pin['claimId']
            and row['payload']['receipt']['uid'] == request['expected_uid'],
            'Supplemental revision is not the commissioned resident-manager image change')
        supplemental.add(pin['id'])
        supplemental_claims.add(pin['claimId'])
    covered |= supplemental
    require(all(row['id'] in covered or gnb_readiness_revision(row['payload']['request']['before_manifest'],
        row['payload']['request']['desired_manifest']) for row in rows), 'Unpinned non-readiness revision')
    preserved = {p['id'] for p in document['preservedClaims']}
    extra = {row['claim_id'] for row in rows if row['claim_id'] not in preserved}
    if extra:
        # A child explicitly unsent at the transition can have committed since
        # then. Its original CREATE must still belong to that closed catalogue.
        require(all(row['id'] not in covered for row in rows if row['claim_id'] in extra),
                'Pinned config revision outside original preserved claims')
        approval = BootstrapContinuation.from_document(document, expected_digest=digest(document))
        execution = BootstrapExecution(approval, msgspec.json.encode(
            [repository.deployment_claim(identifier) for identifier in preserved]))
        for identifier in extra:
            execution.inspect_claim(repository.deployment_claim(identifier))
    config_revision_lineage([repository.deployment_claim(identifier) for identifier in preserved | extra], rows)
    return rows


def validate_operational_resource_profiles(before, after):
    """Preserve ceilings; admit only qualified additive scenario startup rules."""
    def indexed(side):
        records = side['profiles']
        require(len({p['ref'] for p in records}) == len(records), 'Duplicate operational profile reference')
        return {p['ref']: p for p in records}

    previous, selected = indexed(before), indexed(after)
    previous_identity = {ref:p for ref,p in previous.items() if p['kind'] == 'identity'}
    selected_identity = {ref:p for ref,p in selected.items() if p['kind'] == 'identity'}
    require(previous_identity.keys() == selected_identity.keys(), 'Operational identity sources differ')
    from copy import deepcopy
    for ref, profile in previous_identity.items():
        candidate = deepcopy(selected_identity[ref])
        old_pod = profile['data'].get('residentPod')
        new_pod = candidate['data'].get('residentPod')
        if isinstance(old_pod, dict) and isinstance(new_pod, dict) and 'trafficManagerImage' in new_pod:
            new_pod['trafficManagerImage'] = old_pod.get('trafficManagerImage')
        require(profile == candidate, 'Operational change modifies resident identity or resources')
    capacities = lambda records: {ref:p for ref,p in records.items() if p['kind']=='capacity'}
    require(capacities(previous) == capacities(selected), 'Operational change modifies resource ceilings')
    old_admissions = {ref:p for ref,p in previous.items() if p['kind']=='admission'}
    require(all(selected.get(ref) == p for ref,p in old_admissions.items()),
            'Operational change modifies existing admission authority')
    added = {ref:p for ref,p in selected.items() if p['kind']=='admission' and ref not in previous}
    require(all(p['kind'] != 'admission' or ref in old_admissions or ref in added
                for ref,p in selected.items()), 'Operational profile kind changes admission authority')
    if not added:
        return
    old_startups = {ref:p for ref,p in previous.items() if p['kind']=='startup'}
    require(all(selected.get(ref) == p for ref,p in old_startups.items()),
            'New admission cannot alter existing startup authority')
    catalog = ProfileCatalog(tuple(profile_record(p['ref'],p['version'],p['kind'],p['data'])
                                   for p in selected.values()))
    referenced = set()
    smfs = {component.name for record in selected.values() if record['kind']=='core'
            for component in catalog.resolve(record['ref'],'core')[1].components
            if component.kind == 'nf' and component.nf_type == 'SMF'}
    for ref, record in selected.items():
        if record['kind'] != 'startup' or ref in previous:
            continue
        startup = catalog.resolve(ref, 'startup')[1]
        require(startup.max_attempts_per_demand > 0 and startup.attempt_timeout_ms > 0
                and startup.smf_instance_id in smfs, 'New startup policy is not executable')
        catalog.resolve(startup.admission_profile_ref, 'admission')
        referenced.add(startup.admission_profile_ref)
    require(set(added) <= referenced, 'New admission requires a new startup policy reference')
    for ref in added:
        admission = catalog.resolve(ref, 'admission')[1]
        require(admission.resource_basis == 'requests' and admission.overcommit == 'forbidden'
                and len(admission.nf_rules) == 1, 'New admission resource policy differs')
        rule = admission.nf_rules[0]
        require(rule.nf_type == 'UPF' and len(rule.required_interfaces) == 3
                and set(rule.required_interfaces) == {'N3','N4','N6'}
                and rule.require_pfcp is True and rule.allow_near_limit is False,
                'New admission requires exact qualified UPF capability')


def continuation_operational_revision(document, current):
    """Verify original historical bytes, and recompiled current operational inputs.

    A historical compiler artifact is not recompiled with today's serializer.
    Its original authority digest and every externally pinned source are checked.
    """
    import json
    revision = document.get('operationalRevision')
    if revision is None:
        require(all(document['previousBinding'][key] == document['currentBinding'][key] for key in
            ('cityId','configDigest','profilePins','runtimeProfile','identityMappingVersion',
             'registrationProfileDigest','residents')), 'Continuation operational revision required')
        return
    require(type(revision) is dict and set(revision) == {'previousCommission','currentCommission','deltaDigest'},
            'Exact operational revision references required')
    old, before, old_compiled = continuation_operational_inputs(revision['previousCommission'])
    new, after, new_compiled = continuation_operational_inputs(revision['currentCommission'], current=True)
    require(new['commissionDigest']==current.digest and old['commissionDigest']==document['previousDigest']
        and json.loads(json.dumps(current.binding))==document['currentBinding'], 'Operational commission binding differs')
    for field, compiled_field in (('configDigest','configDigest'),('profilePins','profilePins'),('runtimeProfile','runtimeProfile')):
        require(document['previousBinding'][field] == old_compiled['compiledCity'][compiled_field],
                'Historical compiled binding pin differs')
    delta = dict(before=before,after=after)
    require(digest(delta)==revision['deltaDigest'], 'Exact approved operational delta differs')
    require(before['definition']==after['definition'] and before['mapping']==after['mapping'],
            'Operational change modifies city identity')
    def without(value, keys):
        return {k:v for k,v in value.items() if k not in keys}
    require(without(before['registration'],{'image'})==without(after['registration'],{'image'}),
            'Registration identity subscription NSSAI or protocol changed')
    # Configuration is validated by today's compiler, artifact admission and
    # exact preserved-claim/native/capacity closure. Do not maintain an incident
    # allowlist of particular image digests or init-container command strings.
    # Identity, entitlement and resource ceilings are not operational aliases.
    for compiled in (old_compiled, new_compiled):
        image = compiled['images'].get('gnb')
        require(image and compiled['bootstrap']['nativePair']['image'] == image,
                'Compiled gNB image differs from native pair')
    validate_operational_resource_profiles(before, after)
    require(before['execution'] == after['execution'], 'Operational change modifies execution limits')
    require(all(document['previousBinding'][k]==document['currentBinding'][k]
                for k in ('cityId','identityMappingVersion','residents')), 'Resident authority changed')
