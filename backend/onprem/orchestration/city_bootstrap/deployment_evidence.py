"""Read deployment manifests and verify native bootstrap progress."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceUnavailable

from datetime import datetime, timezone
import hashlib
import json


def read_named_deployment_objects(executor, keys, *, deadline_at, concurrency):
    """Bounded parallel GETs of explicit names, never broad Secret/PV lists.

    kubectl serializes multi-name requests internally. Small bounded chunks
    preserve the exact read scope while all workers share the caller's deadline.
    A failed/foreign/duplicate chunk invalidates the entire read.
    """
    from concurrent.futures import ThreadPoolExecutor
    from backend.onprem.domain.intents.bootstrap_continuation import require
    keys=tuple(sorted(keys))
    require(type(concurrency) is int and 1<=concurrency<=8 and bool(keys),
            'Bounded explicit dependency read required')
    count=min(concurrency,max(1,(len(keys)+7)//8))
    chunks=[keys[index::count] for index in range(count)]
    def read(chunk):
        resource_names = {'NetworkAttachmentDefinition': 'network-attachment-definitions.k8s.cni.cncf.io'}
        value=executor._command(['get',*[resource_names.get(kind, kind)+'/'+name for kind,name in chunk],
            '--ignore-not-found','-o','json'],deadline_at=deadline_at)
        # A successful kubectl command prints nothing when every requested
        # object is absent, even when it lists multiple explicit names.
        if type(value) is dict and not value:
            value=dict(kind='List',items=[])
        elif len(chunk)==1 and type(value) is dict and value.get('kind')!='List':
            value=dict(kind='List',items=[value])
        require(type(value) is dict and value.get('kind')=='List' and type(value.get('items')) is list,
                'Complete named dependency response unavailable')
        rows={}
        for obj in value['items']:
            meta=obj.get('metadata',{});key=(obj.get('kind'),meta.get('name'))
            require(key in chunk and key not in rows and meta.get('uid') and meta.get('resourceVersion')
                    and meta.get('namespace')==(None if key[0]=='PersistentVolume' else executor.namespace),
                    'Named dependency response identity differs')
            rows[key]=obj
        return rows
    with ThreadPoolExecutor(max_workers=count) as pool:
        results=list(pool.map(read,chunks))
    require(datetime.now(timezone.utc)<deadline_at,'Infrastructure dependency census deadline expired')
    return {key:value for rows in results for key,value in rows.items()}


def configured_bootstrap_runtime_evidence(context, root, gate):
    """Bind one observed census to its actual send; never persist runtime incarnation."""
    from contextlib import contextmanager
    from contextvars import ContextVar
    from backend.onprem.domain.intents.bootstrap_continuation import require
    runtime_capture = ContextVar('bootstrap_current_runtime_evidence', default=None)
    def require_active(active):
        from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis
        require(active is not None and all(lease[0] for lease in active[3])
                and datetime.now(timezone.utc) < active[2],
                'Current runtime evidence scope required')
        require(type(active[1]) is BootstrapCurrentBasis, 'Typed current bootstrap runtime basis required')
        active[1].assert_write_current(operation_id=active[1].operation_id,
            commission=context.bootstrap_commission, run_identity=active[4])
    def runtime_guard():
        if 'runtimeAbsence' not in root:
            return
        from backend.onprem.runtime.resources.city_inventory import LocalRuntimeAbsenceSource
        active = runtime_capture.get()
        require_active(active)
        LocalRuntimeAbsenceSource(**root['runtimeAbsence'], host_gate=gate).require_current(
            active[0], deadline_at=active[2])
        require_active(active)
    @contextmanager
    def runtime_scope(proof, *, deadline_at, current_basis=None, run_identity=None):
        if 'runtimeAbsence' not in root:
            yield
            return
        from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis
        if current_basis is not None:
            require(type(current_basis) is BootstrapCurrentBasis and current_basis.census is proof,
                    'Typed current bootstrap basis required')
            current_basis.assert_write_current(operation_id=current_basis.operation_id,
                commission=context.bootstrap_commission, run_identity=run_identity)
            physical = proof.infrastructure_evidence
            identity = (physical.physical_after.runtime_identity if physical is not None else proof.runtime_identity)
            require(identity is not None and proof.source_cut_json is not None,
                    'Current bootstrap runtime source cut required')
            lease = [True]
            # This cut evolves only after an exact independent readback and
            # successful commit in this invocation; never restore it from JSON.
            progress = {'cut': json.loads(proof.source_cut_json)}
            ancestors = ()
            parent = runtime_capture.get()
            if parent is not None:
                require_active(parent)
                require(parent[0] == identity and parent[1] is current_basis,
                        'Nested current bootstrap runtime basis differs')
                deadline_at = min(deadline_at,parent[2])
                ancestors, progress = parent[3],parent[5]
            token = runtime_capture.set((identity, current_basis, deadline_at, ancestors+(lease,), run_identity, progress))
            try:
                runtime_guard()
                yield
            finally:
                lease[0] = False
                runtime_capture.reset(token)
            return
        raise EvidenceUnavailable('Typed current bootstrap runtime basis required')
    context.city_bootstrap_runtime_scope = runtime_scope
    context.city_bootstrap_runtime_guard = runtime_guard
    context.city_bootstrap_current_basis = lambda: runtime_capture.get()
    return runtime_scope, runtime_guard


def bootstrap_closing_native_capture(inventory, executor, *, claim, native_readback, deadline_at):
    """Close the original cut, with bounded recollection for partial reads.

    The caller keeps its original source cut and opening ledgers. A second
    capture is another READ within the same operation deadline. An uncertain
    controller CREATE may obtain one final cut after its exact Pods are ready.
    """
    def bounded():
        if datetime.now(timezone.utc) >= deadline_at:
            raise TimeoutError('Bootstrap closing operation deadline expired')
    bounded()
    native=inventory.collect_census(deadline_at=deadline_at,include_owners=True)
    bounded()
    if native.get('complete') is True:
        return native,native_readback
    from backend.onprem.runtime.resources.native_city_census import log_incomplete_native_census
    log_incomplete_native_census(native,stage='bootstrap_closing_initial')
    held_bootstrap = (claim is not None and claim.get('owner_kind') == 'bootstrap'
                      and claim.get('status') == 'held')
    if native_readback is None and (claim is None or held_bootstrap):
        # No native dispatch has entered. Recollect by the same deadline.
        # The caller still compares the complete read and journal state
        # against its original decision cut and exact current claim.
        scope = native.get('scope')
        bounded()
        fresh = inventory.collect_census(deadline_at=deadline_at,include_owners=True)
        bounded()
        if (type(scope) is not dict or not scope or fresh.get('scope') != scope
                or any(fresh.get(key) is not True for key in
                    ('complete','ownersComplete','namespaceComplete','hostComplete'))):
            log_incomplete_native_census(fresh,stage='bootstrap_predispatch_recollection')
            raise EvidenceUnavailable('Bootstrap complete pre-dispatch recollection unavailable')
        from backend.onprem.domain.evidence.bootstrap import bootstrap_native_facts
        bootstrap_native_facts(fresh)
        return fresh,None
    known={row[0] for row in native_readback.native_pods} if native_readback is not None else set()
    if (claim is None or claim.get('owner_kind')!='bootstrap'
            or claim.get('status') not in {'dispatch_unknown','committed'} or not known):
        raise EvidenceUnavailable('Bootstrap complete closing census unavailable')
    def exact_readback():
        bounded()
        fresh=executor.readback(claim['id'],deadline_at=deadline_at)
        bounded()
        # readback itself verifies the exact manifest, owner chain, placement
        # and resources. Recollection cannot enlarge this known UID footprint.
        _require_recovery_incarnation(native_readback, fresh)
        return fresh
    exact_readback()
    native=inventory.collect_census(deadline_at=deadline_at,include_owners=True)
    bounded()
    if any(native.get(key) is not True for key in ('complete','ownersComplete','namespaceComplete','hostComplete')):
        log_incomplete_native_census(native,stage='bootstrap_closing_recollection')
        reasons = native.get('reasons') or ()
        scopes = {r['source'].split(':', 1)[0] for r in reasons}
        # During a cold CREATE, readiness and controller status can change in
        # both immediately consecutive captures. Only an already identified
        # bootstrap child can wait for that transition and close once more.
        if (claim['status'] == 'dispatch_unknown' and scopes & {'hostPods','namespacePods'}
                and claim['payload']['request']['manifest']['kind'] in {'Deployment','StatefulSet'}
                and scopes <= {'hostPods','namespacePods','deployments','replicasets','statefulsets'}
                and all(r['code'] in {'closing_fence_changed_or_missing','watch_fence_unavailable'} for r in reasons)):
            exact_readback()
            executor.wait_owned_pods_ready(claim['id'], known, deadline_at=deadline_at)
            exact_readback()
            native=inventory.collect_census(deadline_at=deadline_at,include_owners=True)
            bounded()
    if any(native.get(key) is not True for key in ('complete','ownersComplete','namespaceComplete','hostComplete')):
        raise EvidenceUnavailable('Bootstrap complete closing recollection unavailable')
    from backend.onprem.domain.evidence.bootstrap import bootstrap_native_facts
    bootstrap_native_facts(native)  # A complete flag is not a mandatory-list proof.
    fresh=exact_readback()
    return native,fresh


def _recovery_capacity(reader, *, deadline_at, **kwargs):
    """Recollect a failed watch cut once within the original read deadline."""
    from backend.onprem.runtime.resources.native_city_census import NativeCensusFenceUnavailable
    try:
        receipt = reader(deadline_at=deadline_at, **kwargs)
    except NativeCensusFenceUnavailable:
        if datetime.now(timezone.utc) >= deadline_at:
            raise
        receipt = reader(deadline_at=deadline_at, **kwargs)
    if datetime.now(timezone.utc) >= deadline_at:
        raise TimeoutError('Bootstrap recovery capacity read deadline expired')
    return receipt


def _require_recovery_incarnation(opening, observed):
    from backend.onprem.core.errors import EvidenceUnavailable
    if (observed is None or observed.claim_id != opening.claim_id
            or observed.request_digest != opening.request_digest
            or observed.node_uid != opening.node_uid or observed.pod_uid != opening.pod_uid
            or sorted(observed.native_pods) != sorted(opening.native_pods)):
        raise EvidenceUnavailable('Infrastructure reconciliation native identity changed')


def _read_committed_infrastructure_child(commission, executor, repository, *, claim_id,
        operation_id, site_id, manifest, deadline_at, guard):
    """Revalidate an exact committed child without dispatch or revision churn."""
    from copy import deepcopy
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.domain.intents.allocation_ports import DeploymentReadback
    row = repository.deployment_claim(claim_id)
    if row is None or row['status'] != 'committed':
        return None
    expected = deepcopy(manifest)
    labels = {'cityverse.io/deployment-claim':claim_id,'cityverse.io/deployment-owner':'bootstrap'}
    require(all(k not in expected['metadata'].get('labels',{}) or expected['metadata']['labels'][k]==v
        for k,v in labels.items()),'Committed infrastructure ownership label differs')
    expected['metadata'].setdefault('labels',{}).update(labels)
    if expected['kind'] in {'Deployment','StatefulSet'}:
        require(all(k not in expected['spec']['template'].get('metadata',{}).get('labels',{})
            or expected['spec']['template']['metadata']['labels'][k]==v for k,v in labels.items()),
            'Committed infrastructure template ownership differs')
        expected['spec']['template'].setdefault('metadata',{}).setdefault('labels',{}).update(labels)
    request = row['payload']['request']
    expected_digest = 'sha256:' + hashlib.sha256(json.dumps(expected,sort_keys=True,
        separators=(',',':'),allow_nan=False).encode()).hexdigest()
    _,cpu,memory = executor._envelope(expected)
    commission.inspect_execution_claim(row)
    require((executor.context,executor.namespace)==(commission.context,commission.namespace)
        and row['id']==claim_id and row['owner_kind']=='bootstrap'
        and row['owner_ref']==commission.execution_digest and row['operation_id']==operation_id
        and row['site_id']==site_id and row['target_key']=='/'.join((executor.context,
            executor.namespace,expected['kind'],expected['metadata']['name']))
        and request['manifest']==expected and request['request_digest']==expected_digest
        and row['cpu_millicores']==request['cpu_millicores']==cpu
        and row['memory_bytes']==request['memory_bytes']==memory
        and datetime.now(timezone.utc)<deadline_at,
        'Committed infrastructure child request or ownership differs')
    guard(row)
    observed = executor.readback(claim_id,deadline_at=deadline_at)
    require(type(observed) is DeploymentReadback and observed.claim_id==claim_id
        and observed.request_digest==expected_digest and observed.node_uid==request['node_uid']
        and observed.pod_uid==row['payload'].get('pod_uid')
        and repository.deployment_claim(claim_id)==row
        and datetime.now(timezone.utc)<deadline_at,
        'Committed infrastructure child native incarnation changed')
    guard(row)  # Closing owner/parent/retained/runtime fence, not a commit.
    require(repository.deployment_claim(claim_id)==row,
        'Committed infrastructure child changed during readback')
    return row

import os


def build_deployment_manifest_readers(
    *,
    all_manifests, artifact_policy, authority, commission, creates, deepcopy, parent_bindings,
    require, resource_deadline, sources,
):
    def artifact_admission(image, *, resident_target=None):
        authority(ownership=False)
        if resident_target is None:
            artifacts = (artifact_policy.get('ueArtifact'), artifact_policy['nativePair'])
            artifact = next((row for row in artifacts if row and row['image'] == image), None)
        else:
            artifact = artifact_policy.get('residentReplacement')
            require(artifact is not None and artifact['ueId'] == resident_target and artifact['image'] == image,
                    'No artifact configured for the selected resident replacement')
        if artifact is None:
            return  # No native-pair capability assertion for other images.
        import subprocess
        import sys
        from dataclasses import asdict
        from backend.onprem.core.settings import PROJECT_ROOT
        profile = commission.registration
        native = None if profile is None else dict(schemaVersion='cityverse.native-registration-profile/v1',
            startupMode='registration-only-v1', image=image if resident_target is not None else profile.image,
            identityMappingVersion=profile.identity_mapping_version,
            authorizations=[dict(supi=supi, services=[asdict(s) for s in services])
                            for supi, services in profile.authorizations],
            timeouts=dict(registrationMilliseconds=profile.registration_timeout_ms,
                activationMilliseconds=profile.activation_timeout_ms, controlMilliseconds=profile.control_timeout_ms,
                stopMilliseconds=profile.stop_timeout_ms))
        environment = dict(os.environ, CITYVERSE_GNB_ARTIFACT_DIR=artifact['artifactDirectory'])
        # Isolated interpreter uses reviewed local helper code. Capability is
        # proven from OCI/source/test bytes, never an allowlist/receipt boolean.
        code = ('import sys,json;sys.path[:0]=sys.argv[1:3];'
            'from gnb_artifact import verify_from_environment;'
            'from native_artifact_profiles import REGISTRATION_PAIR;'
            'from backend.onprem.domain.evidence.registration import RegistrationOnlyProfile;'
            'p=json.load(sys.stdin);'
            'r=None if p["native"] is None else RegistrationOnlyProfile.from_document(p["native"]);'
            'assert verify_from_environment(p["image"],p["gnb"],profile=REGISTRATION_PAIR,registration_profile=r)')
        timeout = commission.observation_operation_timeout_ms / 1000
        if resource_deadline.get() is not None:
            timeout = min(timeout, (resource_deadline.get() - datetime.now(timezone.utc)).total_seconds())
        require(timeout > 0, 'Infrastructure deployment deadline expired')
        result = subprocess.run([sys.executable, '-I', '-c', code,
                str(PROJECT_ROOT / 'infrastructure/onprem/scripts/validation'), str(PROJECT_ROOT)],
            input=json.dumps(dict(image=image, gnb=commission.compiled['bootstrap']['gnbConfiguration'], native=native)),
            text=True, capture_output=True, check=False, env=environment,
            timeout=timeout)
        require(result.returncode == 0, 'Native pair artifact capability verification failed')
        authority(ownership=False)

    def claim_identity(item):
        operation = commission.execution_digest + ':' + item['bootstrapKind'] + ':' + item['bootstrapTarget']
        identifier = 'bootstrap-' + hashlib.sha256((operation + ':' + item['kind'] + ':' + item['name']).encode()).hexdigest()[:40]
        return identifier, operation

    def parent_binding(target, kind):
        authority()
        require(any((item['bootstrapTarget'], item['bootstrapKind']) == (target, kind) for item, _ in creates),
                'Bootstrap parent has no commissioned deployment plan')
        return dict(parent_bindings[kind + ':' + target])

    def registration_placement(current):
        authority(ownership=False)
        require(current.digest == commission.digest,
                'Resident placement scope differs')
        ran = [r for r in sources['manifest_binding']['workloads']
               if r['kind'] == 'ran' and r['componentId'] == commission.city.definition.bootstrap.gnb_id]
        require(len(ran) == 1, 'Unique selected RAN physical binding required')
        row = ran[0]
        documents = [d for d in all_manifests if (d['kind'], d['metadata']['name']) ==
                     (row['workloadKind'], row['workloadName'])]
        require(len(documents) == 1, 'Selected RAN workload missing from exact deployment plan')
        document = documents[0]
        spec = document['spec'] if document['kind'] == 'Pod' else document['spec']['template']['spec']
        node = spec.get('nodeName')
        hostname = spec.get('nodeSelector', {}).get('kubernetes.io/hostname')
        require((type(node) is str and bool(node)) or (type(hostname) is str and bool(hostname)),
                'Exact RAN host placement not commissioned')
        # The actual executor independently matches live node UID and capacity.
        # A virtual gNB/site ID or a role label never becomes a hostname.
        return dict(nodeName=node) if node else {'nodeSelector': {'kubernetes.io/hostname': hostname}}

    def expected_manifest(item, document, *, execution_digest=None):
        if execution_digest is None:
            claim_id, _ = claim_identity(item)
        else:
            operation = execution_digest + ':' + item['bootstrapKind'] + ':' + item['bootstrapTarget']
            claim_id = 'bootstrap-' + hashlib.sha256(
                (operation + ':' + item['kind'] + ':' + item['name']).encode()).hexdigest()[:40]
        result = deepcopy(document)
        labels = {'cityverse.io/deployment-claim': claim_id, 'cityverse.io/deployment-owner': 'bootstrap'}
        result['metadata'].setdefault('labels', {}).update(labels)
        if item['kind'] in {'Deployment', 'StatefulSet'}:
            result['spec']['template'].setdefault('metadata', {}).setdefault('labels', {}).update(labels)
        return result

    def dependency_manifest(expected, claim, *, effective):
        """Read an exact execution child through its validated committed lineage.

        CREATE admission still uses the immutable expected_manifest. A child
        created after continuation approval is not a preserved pin, but it is
        still a closed execution member and may have a committed repair.
        """
        from backend.onprem.runtime.sources.bootstrap_configuration import committed_manifest_equal
        commission.inspect_execution_claim(claim)
        return effective, committed_manifest_equal(expected, effective)

    return artifact_admission, claim_identity, parent_binding, registration_placement, expected_manifest, dependency_manifest

import time


def build_progress_verifier(
    *,
    authority, claim_identity, commission, context, creates, execution_scope, executor,
    expected_manifest, gate, parent_binding, require, timedelta,
):
    def verify_progress(current, progress, *, census, deadline):
        """Fresh read-only frontier check; this callback cannot authorize a send."""
        from backend.onprem.domain.evidence.bootstrap import BootstrapInfrastructureProgress, BootstrapCensus
        cutoff = datetime.now(timezone.utc)+timedelta(seconds=max(0,deadline-time.monotonic()))
        with execution_scope(cutoff), gate.enter(commission_digest=commission.digest,
                context=commission.context,namespace=commission.namespace):
            authority(ownership=False)
            require(type(progress) is BootstrapInfrastructureProgress and type(census) is BootstrapCensus
                and current.digest==commission.digest and census.commission_digest==commission.digest
                and census.source_cut_json and progress.kind in {'core','ran'},
                'Exact current infrastructure progress required')
            record = context.resident_population.bootstrap_record()
            parent = record['commands'].get(progress.kind+':'+progress.target_id)
            require(parent==json.loads(progress.parent_receipt_json) and parent.get('state')=='prepared'
                and progress.operation_id==commission.execution_digest+':'+progress.kind+':'+progress.target_id
                and parent.get('operationId')==progress.operation_id
                and all(parent.get(k)==v for k,v in parent_binding(progress.target_id,progress.kind).items()),
                'Infrastructure progress parent changed')
            chosen=[(item,manifest) for item,manifest in creates
                if (item['bootstrapTarget'],item['bootstrapKind'])==(progress.target_id,progress.kind)]
            rows=[];remaining=[]
            for item,manifest in chosen:
                identifier,operation=claim_identity(item)
                row=context.city_allocation_repository.deployment_claim(identifier)
                if row is None:
                    remaining.append(identifier);continue
                expected=expected_manifest(item,manifest)
                commission.inspect_execution_claim(row)
                require(row['status']=='committed' and row['operation_id']==operation
                    and row['owner_kind']=='bootstrap' and row['owner_ref']==commission.execution_digest
                    and row['site_id']==item['siteId'] and row['target_key']=='/'.join((commission.context,
                        commission.namespace,item['kind'],item['name']))
                    and row['payload']['request']['manifest']==expected
                    and row['payload']['request']['request_digest']=='sha256:'+hashlib.sha256(
                        json.dumps(expected,sort_keys=True,separators=(',',':')).encode()).hexdigest(),
                    'Infrastructure progress child state or request changed')
                rows.append(row)
            require(tuple(BootstrapInfrastructureProgress.child_pin(row) for row in rows)==progress.committed
                and tuple(remaining)==progress.remaining and bool(remaining)
                and progress.new_child_id in {row['id'] for row in rows},
                'Infrastructure progress frontier changed')
            frontier=next(row for row in rows if row['id']==progress.new_child_id)
            readback=executor.readback(frontier['id'],deadline_at=cutoff)
            require(readback.pod_uid==frontier['payload'].get('pod_uid')
                and all(context.city_allocation_repository.deployment_claim(row['id'])==row for row in rows)
                and context.resident_population.bootstrap_record()==record
                and datetime.now(timezone.utc)<cutoff,'Infrastructure progress closing changed')
            authority(ownership=False)

    return verify_progress

def build_deployment_dependencies(
    *,
    authority, claim_identity, commission, context, creates, dependency_manifest, execution_scope,
    executor, expected_manifest, parent_bindings, require, retained, retained_preconditions,
    sources, timedelta,
):
    def inspect_dependencies(target, kind, *, deadline, objects=None, cut=None):
        """Read-only dependency closure; controller readiness alone is insufficient."""
        if cut is None:
            authority(ownership=False)
        else:
            require(objects is not None, 'Dependency cut requires its named native objects')
        remaining = deadline - time.monotonic()
        require(remaining > 0, 'Infrastructure dependency census deadline expired')
        deadline_at = datetime.now(timezone.utc) + timedelta(seconds=remaining)
        chosen = [(item, doc) for item, doc in creates
                  if (item['bootstrapTarget'], item['bootstrapKind']) == (target, kind)]
        planned_targets = {row['componentId']: ('ran' if row['kind'] == 'ran' else 'core')
                           for row in sources['manifest_binding']['workloads']}
        require(planned_targets.get(target) == kind,
                'Infrastructure dependency target is outside plan')
        record = context.resident_population.bootstrap_record() if cut is None else cut['record']
        parent = record['commands'].get(kind + ':' + target, {})
        prepared = (parent.get('state') == 'prepared'
            and parent.get('operationId') == commission.execution_digest + ':' + kind + ':' + target
            and kind + ':' + target in parent_bindings
            and all(parent.get(k) == v for k, v in parent_bindings[kind + ':' + target].items()))
        if cut is None:
            retained_preconditions(deadline_at,objects)
        complete, resumable, refs = True, True, []
        opening = []
        opening_effective = {}
        for item, document in chosen:
            identifier, operation = claim_identity(item)
            claim = (context.city_allocation_repository.deployment_claim(identifier)
                     if cut is None else cut['claims'].get(identifier))
            opening.append((identifier, claim))
            key=(item['kind'],item['name'])
            actual = (objects.get(key,{}) if objects is not None else
                executor._command(['get', *key, '--ignore-not-found', '-o', 'json'],deadline_at=deadline_at))
            if not actual:
                complete = False
                # An uncertain/committed dispatch is never converted into a retry
                # merely because an API GET now returns absence.
                resumable = resumable and (claim is None or claim['status'] == 'held')
                continue
            expected = expected_manifest(item, document)
            manifest_matches = False
            if claim is not None:
                effective = (context.city_allocation_repository.effective_deployment_manifest(identifier)
                             if cut is None else cut['effective'][identifier])
                opening_effective[identifier] = effective
                expected, manifest_matches = dependency_manifest(expected, claim,
                    effective=effective)
            meta = actual.get('metadata', {})
            exact = (claim is not None and claim['status'] == 'committed'
                and claim['operation_id'] == operation and claim['owner_ref'] == commission.execution_digest
                and manifest_matches
                and executor.matches_native(expected, actual) and not meta.get('deletionTimestamp')
                and (expected['kind'] != 'ConfigMap' or all(actual.get(key,{}) == expected.get(key,{})
                    for key in ('data','binaryData')))
                and meta.get('uid') == claim['payload'].get('pod_uid')
                and bool(meta.get('resourceVersion')))
            complete = complete and exact
            resumable = resumable and exact
            if exact:
                refs.append('deployment-dependency:' + hashlib.sha256(json.dumps(actual,
                    sort_keys=True, separators=(',', ':')).encode()).hexdigest())
        if cut is None:
            require(context.resident_population.bootstrap_record() == record
                    and all(context.city_allocation_repository.deployment_claim(identifier) == row
                            for identifier, row in opening), 'Infrastructure dependency ownership changed during read')
            require(all(context.city_allocation_repository.effective_deployment_manifest(identifier) == manifest
                        for identifier, manifest in opening_effective.items()),
                    'Infrastructure dependency config lineage changed during read')
            authority(ownership=False)
        return dict(complete=complete, resumable=bool(not complete and prepared and resumable),
                    evidenceRefs=tuple(refs))

    inspect_dependencies_unscoped = inspect_dependencies
    def inspect_dependencies(target, kind, *, deadline, objects=None):
        deadline_at = datetime.now(timezone.utc) + timedelta(seconds=max(0, deadline-time.monotonic()))
        with execution_scope(deadline_at):
            return inspect_dependencies_unscoped(target, kind, deadline=deadline, objects=objects)

    def dependencies(target,kind,*,deadline):
        return inspect_dependencies(target,kind,deadline=deadline)

    def capture_dependencies(targets,*,deadline):
        """One read-only closure for one observation, never a dispatch cache."""
        keys={(doc['kind'],doc['metadata']['name']) for _,doc in (*creates,*retained)}
        def read():
            remaining=deadline-time.monotonic()
            require(remaining>0,'Infrastructure dependency census deadline expired')
            return read_named_deployment_objects(executor,keys,
                deadline_at=datetime.now(timezone.utc)+timedelta(seconds=remaining),
                concurrency=sources['inventory'].read_concurrency)
        authority(ownership=False)
        record=context.resident_population.bootstrap_record()
        def claims():
            return {claim_identity(item)[0]:context.city_allocation_repository.deployment_claim(claim_identity(item)[0])
                    for item,_ in creates}
        opening_claims=claims()
        effective = {identifier:context.city_allocation_repository.effective_deployment_manifest(identifier)
                     for identifier, claim in opening_claims.items() if claim is not None}
        before=read()
        retained_preconditions(datetime.now(timezone.utc)+timedelta(seconds=max(0,deadline-time.monotonic())),before)
        cut=dict(record=record,claims=opening_claims,effective=effective)
        result={(target,kind):inspect_dependencies_unscoped(target,kind,deadline=deadline,objects=before,cut=cut)
                for target,kind in targets}
        after=read()
        require(before==after and context.resident_population.bootstrap_record()==record
                and claims()==opening_claims,
                'Named infrastructure dependency closure changed')
        require(all(context.city_allocation_repository.effective_deployment_manifest(identifier)==manifest
                    for identifier,manifest in effective.items()),
                'Infrastructure dependency config lineage changed during read')
        authority(ownership=False)
        return result
    capture_dependencies_unscoped = capture_dependencies
    def capture_dependencies(targets, *, deadline):
        deadline_at = datetime.now(timezone.utc) + timedelta(seconds=max(0, deadline-time.monotonic()))
        with execution_scope(deadline_at):
            return capture_dependencies_unscoped(targets, deadline=deadline)
    dependencies.capture=capture_dependencies

    return dependencies
