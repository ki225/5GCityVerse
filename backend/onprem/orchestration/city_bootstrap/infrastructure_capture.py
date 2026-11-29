"""Capture bootstrap infrastructure and verify its commissioned subscribers."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceIntegrityFault, EvidenceUnavailable

from datetime import datetime, timezone
import hashlib
import json
import time
from backend.onprem.orchestration.city_bootstrap.deployment_evidence import bootstrap_closing_native_capture


def bootstrap_claim_cut(context, sources, *, deadline_at):
    """Read the complete native writer universe and its exact private claims."""
    from copy import deepcopy
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.core.journal_sources import CAPACITY_JOURNAL_SOURCES
    readers = sources['journal_sources']
    require(set(readers) == CAPACITY_JOURNAL_SOURCES, 'Bootstrap writer universe incomplete')
    journals = {name: deepcopy(readers[name].capacity_census(deadline_at=deadline_at))
                for name in sorted(readers)}
    public = journals['city-allocations']['deployment_claims']
    require(type(public) is list and len({r['id'] for r in public}) == len(public),
            'Bootstrap deployment census ambiguous')
    claims = {r['id']: deepcopy(context.city_allocation_repository.deployment_claim(r['id'])) for r in public}
    require(all(type(row) is dict for row in claims.values()), 'Bootstrap private claim unavailable')
    return journals, claims


def bind_bootstrap_subscription_source(context, sources, value, *, deadline):
    """Resolve only the commissioned Mongo target; never infer a future Pod UID."""
    from datetime import timedelta
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.runtime.sources.bootstrap_configuration import deployment_plan
    from backend.onprem.runtime.sources.bootstrap_configuration import source_revision
    commission = context.bootstrap_commission
    require(value['bindingMode'] == 'commissioned-deployment-owners/v1', 'Exact Mongo binding mode required')
    context.city_deployment_authority(ownership=False)
    _, observation, creates, _ = deployment_plan(context.city_deployment_configuration)
    mapping = sources['manifest_binding']
    require(mapping['manifestDigest'] == 'sha256:' + source_revision(observation['inventory']['renderedManifest']),
            'Mongo rendered source authority changed')
    targets = [(item, document) for item, document in creates if item['bootstrapTarget'] == value['bootstrapTarget']
               and item['kind'] in {'StatefulSet', 'Deployment'}]
    require(len(targets) == 1, 'Mongo must name one commissioned workload')
    item, document = targets[0]
    require(item['bootstrapKind'] == 'core' and item['bootstrapTarget'] == 'mongodb'
            and document['kind'] == 'StatefulSet', 'Subscription source is not the commissioned Mongo database')
    wanted = [c for c in document['spec']['template']['spec']['containers'] if c['name'] == value['containerName']]
    require(len(wanted) == 1 and wanted[0]['image'] == value['image'], 'Mongo artifact differs from pinned plan')
    context.city_deployment_artifact_admission(value['image'])
    deadline_at = datetime.now(timezone.utc) + timedelta(seconds=max(0, deadline-time.monotonic()))
    opening = bootstrap_claim_cut(context, sources, deadline_at=deadline_at)
    inventory = sources['inventory']
    # No subscriber mutation has entered. As in the infrastructure guard,
    # recollect a partial native read once inside the original journal bracket.
    native, _ = bootstrap_closing_native_capture(inventory, None, claim=None,
        native_readback=None, deadline_at=deadline_at)
    closing = bootstrap_claim_cut(context, sources, deadline_at=deadline_at)
    require(opening[1] == closing[1], 'Mongo deployment authority changed during native read')
    projection = inventory.bootstrap_owned_projection(commission, native, mapping, opening[1],
        {name: dict(opening=opening[0][name], closing=closing[0][name]) for name in opening[0]},
        context.city_deployment_parent_bindings, require_all_pods=False)
    rows = [r for r in projection['targets'] if r['target_id'] == value['bootstrapTarget']]
    require(len(rows) == 1 and rows[0]['state'] == 'ready', 'Commissioned Mongo not ready for subscription proof')
    pods = [p for p in native['pods'] if p['uid'] == rows[0]['pod_uid']]
    require(len(pods) == 1, 'Mongo Pod identity ambiguous')
    pod = pods[0]
    statuses = [c for c in pod['container_statuses'] if c['name'] == value['containerName']]
    require(len(statuses) == 1 and statuses[0]['container_id'] and statuses[0]['state'].get('running')
            and (native['scope']['clusterUid'], native['scope']['namespaceUid']) ==
                (value['clusterUid'], value['namespaceUid']), 'Mongo incarnation or cluster scope differs')
    resolved = dict(value, podName=pod['name'], podUid=pod['uid'], containerId=statuses[0]['container_id'])
    # Only this source's committed claim and native incarnation fence the read;
    # unrelated residents may exist, but are never counted as absent here.
    claim = opening[1][projection['classification'][pod['uid']]['deployment_claim_id']]
    fence = dict(claim=claim, pod=pod, scope=native['scope'], target=rows[0])
    fence['target'].pop('evidence_ref', None)
    context.city_deployment_authority(ownership=False)
    require(time.monotonic() < deadline, 'Mongo source binding deadline expired')
    return resolved, hashlib.sha256(json.dumps(fence, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def bootstrap_target_dependencies(commission, *, require_functional=False):
    """Resolve the explicit commissioned DAG, never component-list ordering."""
    from backend.onprem.domain.intents.bootstrap_continuation import require
    rows = commission.compiled['compiledCity']['coreComponents']
    components = {row['name']: row for row in rows}
    require(len(components) == len(rows), 'Duplicate bootstrap component identity')
    graph = {name: tuple(row.get('dependsOn', ())) for name, row in components.items()}
    active, done = set(), set()
    def visit(name):
        require(name not in active, 'Bootstrap dependency cycle')
        if name in done:
            return
        active.add(name)
        require(len(set(graph[name])) == len(graph[name]), 'Duplicate bootstrap dependency')
        for dependency in graph[name]:
            require(dependency in components, 'Unknown bootstrap dependency')
            visit(dependency)
        active.remove(name)
        done.add(name)
    for name in components:
        visit(name)
    if require_functional:
        mongo = [row for row in rows if row['name'] == 'mongodb' and row['kind'] == 'platform']
        nrf = [row for row in rows if row.get('nfType') == 'NRF']
        require(len(mongo) == len(nrf) == 1, 'One commissioned MongoDB and NRF required')
        require((mongo[0].get('readinessProbe') or {}).get('protocol') == 'mongodb-ping'
                and (nrf[0].get('readinessProbe') or {}).get('protocol') == 'nrf-http'
                and not graph[mongo[0]['name']] and mongo[0]['name'] in graph[nrf[0]['name']],
                'Formal bootstrap requires functional MongoDB then NRF dependency gates')
        for row in rows:
            if row['name'] not in {mongo[0]['name'], nrf[0]['name']}:
                require(bool(graph[row['name']]), 'Formal core component lacks dependency phase')
                ancestors = set()
                def collect(name):
                    for parent in graph[name]:
                        if parent not in ancestors:
                            ancestors.add(parent)
                            collect(parent)
                collect(row['name'])
                require(nrf[0]['name'] in ancestors, 'Formal core component bypasses required dependency phase')
    from backend.onprem.domain.city.startup import deployed_gnb_cells
    for cell in deployed_gnb_cells(commission.compiled):
        graph[cell['id']] = tuple(components)
    return graph


def bootstrap_functional_readiness(commission, inventory, projection, *, deadline):
    """Read bounded functional evidence against one exact owned Pod incarnation.

    This is not a liveness command or an application write. Missing/running-but-
    unavailable services stay pending. A changed source or malformed response is
    unknown; neither can authorize dependent CREATEs.
    """
    from backend.onprem.runtime.ue.kubernetes import KubeadmReadKind
    states = {}
    for component in commission.compiled['compiledCity']['coreComponents']:
        probe = component.get('readinessProbe')
        if probe is None:
            continue
        rows = [row for row in projection['targets'] if row['target_id'] == component['name']]
        if len(rows) != 1 or not (rows[0]['state'] == 'ready' or rows[0].get('kubernetes_ready') is True):
            continue
        target, driver = rows[0], inventory.driver
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise EvidenceUnavailable('Bootstrap functional observation deadline expired')
            # Transport includes the shared worker queue and Kubernetes latency.
            # All probe reads share this capture's original deadline.
            raw = driver._read_kubectl('get', 'pods', '--chunk-size=0', '-o', 'json', timeout=remaining)
            listed = json.loads(raw) if isinstance(raw, str) else raw
            candidates = [pod for pod in listed['items'] if pod['metadata']['uid'] == target['pod_uid']]
            if len(candidates) != 1:
                raise EvidenceUnavailable('Bootstrap functional source Pod UID unavailable')
            pod_name = candidates[0]['metadata']['name']
            def read_pod():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise EvidenceUnavailable('Bootstrap functional observation deadline expired')
                raw = driver._read_kubectl('get', 'pod', pod_name, '-o', 'json', timeout=remaining)
                value = json.loads(raw) if isinstance(raw, str) else raw
                statuses = [row for row in value.get('status', {}).get('containerStatuses', ())
                            if row['name'] == probe['containerName']]
                if (value['metadata']['uid'] != target['pod_uid'] or len(statuses) != 1
                        or not statuses[0].get('containerID') or not statuses[0].get('state', {}).get('running')):
                    raise EvidenceUnavailable('Bootstrap functional source incarnation unavailable')
                return value['metadata']['uid'], statuses[0]
            opening = read_pod()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise EvidenceUnavailable('Bootstrap functional observation deadline expired')
            if probe['protocol'] == 'mongodb-ping':
                args = ['exec', pod_name, '-c', probe['containerName'], '--', 'mongosh',
                        '--quiet', '--port', str(probe['port']), '--eval',
                        'print(JSON.stringify(db.getSiblingDB("admin").runCommand({ping:1,maxTimeMS:3000})))']
                command = ['kubectl', '--context', commission.context, '--namespace', commission.namespace, *args]
                response = driver.read_runner(KubeadmReadKind.NATIVE_PROBE)(command,
                    text=True, capture_output=True, timeout=remaining, check=False)
                if response.returncode:
                    states[component['name']] = dict(state='pending', evidence_ref='functional-probe-negative')
                    continue
                raw = response.stdout
                if not isinstance(raw, str) or len(raw.encode('utf-8')) > 1024 * 1024:
                    raise EvidenceIntegrityFault('Bootstrap functional response malformed')
                value = json.loads(raw)
            elif probe['protocol'] == 'nrf-http':
                # Pod proxy uses the selected Pod, not a Service that might select
                # some unrelated healthy replica. No curl dependency in the image.
                route = (f'/api/v1/namespaces/{commission.namespace}/pods/'
                         f'{pod_name}:{probe["port"]}/proxy/nnrf-nfm/v1/nf-instances?nf-type=NRF&limit=1')
                try:
                    raw = driver._read_kubectl('get', '--raw', route, timeout=remaining,
                                               max_response_bytes=1024 * 1024)
                except EvidenceUnavailable:
                    states[component['name']] = dict(state='pending', evidence_ref='functional-probe-negative')
                    continue
                # _read_kubectl already parses JSON through _kubectl_result;
                # Mongo's exec runner above instead returns raw stdout.
                if type(raw) is not dict:
                    raise EvidenceIntegrityFault('Bootstrap functional response malformed')
                value = raw
            else:
                raise EvidenceIntegrityFault('Unsupported bootstrap functional readiness protocol')
            valid = (type(value) is dict and value.get('ok') == 1 if probe['protocol'] == 'mongodb-ping'
                     else type(value) is dict and type(value.get('_link')) is dict)
            closing = read_pod()
            if opening != closing or time.monotonic() >= deadline:
                raise EvidenceUnavailable('Bootstrap functional source changed during observation')
            proof = dict(component=component['name'], probe=probe, source=opening, response=value)
            evidence = 'bootstrap-functional:' + hashlib.sha256(json.dumps(proof, sort_keys=True,
                separators=(',', ':')).encode()).hexdigest()
            states[component['name']] = dict(state='ready' if valid else 'pending', evidence_ref=evidence)
        except Exception:
            states[component['name']] = dict(state='unknown', evidence_ref='functional-probe-unavailable')
    return states


def _require_cold_inventory(commission, configured, inventory):
    from backend.onprem.domain.intents.infrastructure import wire
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.runtime.resources.native_city_inventory import NativeCityInventory
    require(type(configured) is NativeCityInventory and type(inventory) is NativeCityInventory
        and configured.policy is not None and wire(inventory.policy) == wire(configured.policy)
        and (inventory.driver.context, inventory.namespace) == (configured.driver.context, configured.namespace)
        == (commission.context, commission.namespace), 'Exact cold capacity observation inventory required')


def _cold_capacity_cut(commission, configured, execution_scope, read_capacity, *,
                       inventory, deadline_at, physical, opening_journals):
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.runtime.resources.bootstrap_window import BootstrapNativeWindow
    with execution_scope(deadline_at):
        _require_cold_inventory(commission, configured, inventory)
        cutoff = BootstrapNativeWindow.current_projection_deadline(commission, inventory,
            json.loads(physical.native_json))
        require(cutoff is not None and deadline_at <= cutoff,
                'Cold capacity observation requires its active physical window')
        return read_capacity(deadline_at=deadline_at, observation_inventory=inventory,
            observation_cut=(physical, opening_journals))


def capture_bootstrap_infrastructure(context, sources, physical, before, arguments, *, deadline, opening):
    """Bind the cold cut to one exact operation and mandatory physical close."""
    from backend.onprem.runtime.resources.bootstrap_window import BootstrapNativeWindow
    from backend.onprem.domain.intents.bootstrap_continuation import require
    commission = context.bootstrap_commission
    inventory = arguments['inventory']
    require(inventory is sources['inventory'], 'Cold projection requires the physical opening inventory')
    _require_cold_inventory(commission, getattr(context.city_deployment_executor.capacity_reader,
        'observation_inventory', None), inventory)
    native = json.loads(before.native_json)
    closed = []
    def close_physical():
        # Same exact producer instance, but a NEW native/CRI/six-journal close.
        after = physical.capture(**arguments, preceding_native=native)
        closed.append(after)
        return json.loads(after.native_json)
    window = BootstrapNativeWindow(commission,inventory,native,opening[0],close_physical,
        deadline_at=arguments['deadline_at'],runtime_proof=before)
    try:
        with window.current_scope(deadline_at=arguments['deadline_at']):
            return _capture_bootstrap_infrastructure_in_window(context,sources,physical,before,arguments,
                deadline=deadline,opening=opening,window=window,closed=closed)
    finally:
        window.revoke()


def _capture_bootstrap_infrastructure_in_window(context, sources, physical, before, arguments, *,
        deadline, opening, window, closed):
    """Closed physical-only startup cut; unknown protocol state never becomes zero."""
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.domain.evidence.bootstrap import BootstrapCensus, BootstrapTarget
    commission = context.bootstrap_commission
    record = context.resident_population.bootstrap_record()
    require(not any(key.startswith('ue:') for key in record['commands']),
            'Infrastructure-only census cannot bypass resident dispatch history')
    native = json.loads(before.native_json)
    capacity_reader = context.city_deployment_executor.capacity_reader
    inventory = sources['inventory']
    read_cut = getattr(capacity_reader, 'cold_observation_cut', None)
    cut_args = dict(deadline_at=arguments['deadline_at'], physical=before, opening_journals=opening[0])
    if callable(read_cut):
        capacity = read_cut(inventory=inventory, **cut_args)
    else:
        # An older cut reader is bound to its own inventory and cannot switch producers.
        read_cut = getattr(capacity_reader, 'observation_cut', None)
        require(callable(read_cut) and capacity_reader.observation_inventory is inventory,
                'Cold capacity requires a matching physical observation cut reader')
        capacity = read_cut(**cut_args)
    closing = bootstrap_claim_cut(context, sources, deadline_at=arguments['deadline_at'])
    require(opening[1] == closing[1], 'Bootstrap private authority changed around physical census')
    journal_pairs = {name: dict(opening=opening[0][name], closing=closing[0][name]) for name in opening[0]}
    projection = sources['inventory'].bootstrap_owned_projection(commission, native,
        sources['manifest_binding'], opening[1], journal_pairs, context.city_deployment_parent_bindings)
    phases = bootstrap_target_dependencies(commission)
    functional = bootstrap_functional_readiness(commission, sources['inventory'], projection, deadline=deadline)
    classification = projection['classification']
    pods = {p['uid']: p for p in native['pods']}
    require(all(state in {'SANDBOX_READY', 'SANDBOX_NOTREADY'} and uid in pods and pods[uid]['name'] == name
                for name, uid, state in before.runtime_pods),
            'Unclassified retained runtime sandbox prevents infrastructure application absence')
    app_reader = sources.get('application_reader')
    require(app_reader is not None, 'Infrastructure application census not commissioned')
    members = context.round_ledger.queries.durable_traffic_members_census()
    revision = 'infrastructure:' + hashlib.sha256((before.revision + capacity.evidence_ref).encode()).hexdigest()
    qualification = window.application_capture(app_reader, native, deadline_at=arguments['deadline_at'])
    app = app_reader.capture_current(qualification=qualification, deadline_at=arguments['deadline_at'], namespace_census=native,
        classification=classification, resident_pod_uids=set(), owned_members=members['members'], scope_revision=revision)
    targets = []
    dependency_reader=context.city_deployment_dependencies
    batch=getattr(dependency_reader,'capture',None)
    dependency_states=(batch([(r['target_id'],'ran' if r['kind']=='ran' else 'core')
        for r in projection['targets']],deadline=deadline) if callable(batch) else None)
    for row in projection['targets']:
        identifier, kind = row['target_id'], 'ran' if row['kind'] == 'ran' else 'core'
        state = row['state']
        if state == 'ready' and identifier in functional:
            state = functional[identifier]['state']
        require(state != 'absent' or identifier in before.absent_targets,
                'Infrastructure absence lacks runtime proof')
        dependency = (dependency_states[(identifier,kind)] if dependency_states is not None else
            dependency_reader(identifier,kind,deadline=deadline))
        resumable = False
        if not dependency['complete']:
            if dependency['resumable']:
                state, resumable = 'pending', True
            elif state == 'ready':
                state = 'unknown'
        target_ref = functional[identifier]['evidence_ref'] if identifier in functional else before.evidence_refs[0]
        targets.append(BootstrapTarget(identifier, row['kind'], state, target_ref, resumable,
            phases[identifier]))
    window.close(commission, inventory)
    require(len(closed) == 1, 'Fresh cold physical closing unavailable')
    after = closed[0]
    closing = bootstrap_claim_cut(context, sources, deadline_at=arguments['deadline_at'])
    journal_pairs = {name: dict(opening=row, closing=closing[0][name]) for name, row in opening[0].items()}
    window._close_application_sources(before=opening[1], after=closing[1], journal_pairs=journal_pairs)
    qualification.assert_receipt(app)
    require(context.resident_population.bootstrap_record() == record
            and context.round_ledger.queries.durable_traffic_members_census() == members,
            'Infrastructure resident or traffic ownership changed')
    context.city_deployment_authority(ownership=False)
    policy = sources['inventory'].policy
    value = BootstrapCensus.from_infrastructure(commission, revision=revision, physical_before=before,
        physical_after=after, capacity_receipt=capacity, application_receipt=app,
        resident_bindings=arguments['resident_bindings'], targets=tuple(targets),
        native_scope=dict(context=commission.context, namespace=commission.namespace,
            namespaceUid=policy.namespace_uid, clusterUid=policy.cluster_uid,
            networkScope=policy.network_scope, policyManifestDigest=policy.manifest_digest))
    from dataclasses import replace
    from backend.onprem.domain.evidence.bootstrap import bootstrap_native_facts
    cut = dict(native=bootstrap_native_facts(json.loads(after.native_json)), journals=closing[0],
        claims=closing[1], effective={identifier:context.city_allocation_repository.effective_deployment_manifest(identifier)
            for identifier in closing[1]})
    return replace(value, source_cut_json=json.dumps(cut, sort_keys=True, separators=(',', ':')))


def bootstrap_residents_present(inventory, commission, bindings, *, deadline):
    """Route to an evidence producer; never certify absence or authorize writes."""
    from backend.onprem.domain.intents.bootstrap_continuation import require
    remaining=deadline-time.monotonic()
    require(remaining>0,'Bootstrap routing deadline expired')
    raw=inventory.driver._read_kubectl('get','pods','--chunk-size=0','-o','json',timeout=remaining)
    selector=json.loads(raw) if isinstance(raw,str) else raw
    meta=selector.get('metadata',{}) if isinstance(selector,dict) else {}
    rows=selector.get('items') if isinstance(selector,dict) else None
    require(time.monotonic()<deadline and isinstance(rows,list) and isinstance(meta,dict)
        and isinstance(meta.get('resourceVersion'),str) and bool(meta['resourceVersion'])
        and meta.get('continue','')==''
        and ('remainingItemCount' not in meta or type(meta['remainingItemCount']) is int
             and meta['remainingItemCount']==0)
        and all(isinstance(p,dict) and isinstance(p.get('metadata'),dict)
            and p['metadata'].get('namespace')==commission.namespace
            and isinstance(p['metadata'].get('name'),str) and p['metadata']['name']
            and isinstance(p['metadata'].get('uid'),str) and p['metadata']['uid'] for p in rows),
        'Complete native bootstrap routing list unavailable')
    names={p['metadata']['name'] for p in rows}
    require(len(names)==len(rows) and len({p['metadata']['uid'] for p in rows})==len(rows),
        'Ambiguous native bootstrap routing list')
    return any(name in names for name,_ in bindings)

import logging
import re
import traceback
from pathlib import Path


class NativeSubscriptionProofUnavailable(ValueError):
    def __init__(self, source):
        self.source = source
        super().__init__('Native subscription proof unavailable or inconsistent')


class NativeBootstrapSubscriberReader:
    """Read actual Mongo runtime subscriptions against an existing exact roster.

    This adapter never provisions subscribers. A double native read brackets
    collection UUIDs, Mongo process, Pod/container incarnation, runtime Secret,
    and the SQLite roster revision. It is observational evidence, not a claim
    that standalone Mongo provides a multi-collection atomic snapshot.
    """
    COLLECTIONS = {
        'auth': 'subscriptionData.authenticationData.authenticationSubscription',
        'am': 'subscriptionData.provisionedData.amData',
        'sm': 'subscriptionData.provisionedData.smData',
        'smf': 'subscriptionData.provisionedData.smfSelectionSubscriptionData',
    }

    def __init__(self, path, *, commission, repository, driver, source_binding=None):
        self.reference = dict(path=path)
        self.commission, self.repository, self.driver = commission, repository, driver
        self.source_binding = source_binding
        self.configuration()  # Stable bounded source validation precedes native I/O.

    def configuration(self):
        from backend.onprem.runtime.sources.bootstrap_configuration import observation_document
        from backend.onprem.domain.intents.bootstrap_continuation import require
        value = observation_document(self.reference)
        fields = {'schemaVersion', 'commissionDigest', 'context', 'namespace', 'clusterUid',
            'namespaceUid', 'podName', 'podUid', 'containerName', 'containerId', 'image',
            'database', 'credentialsFile', 'credentialsSecretUid'}
        dynamic = type(value) is dict and value.get('bindingMode') == 'commissioned-deployment-owners/v1'
        if dynamic:
            fields = fields - {'podName', 'podUid', 'containerId'} | {'bindingMode', 'bootstrapTarget'}
            require(callable(self.source_binding), 'Dynamic Mongo source requires commissioned owner binding')
        require(type(value) is dict and set(value) == fields
                and value['schemaVersion'] == 'cityverse.bootstrap-subscriptions/v2',
                'Exact native bootstrap subscription source required')
        c = self.commission
        require((value['commissionDigest'], value['context'], value['namespace']) ==
                (c.digest, c.context, c.namespace) == (c.digest, self.driver.context, self.driver.namespace),
                'Native subscription source scope differs')
        require(all(type(value[k]) is str and value[k] for k in fields -
                    {'credentialsFile'}), 'Native subscription identity missing')
        require(re.fullmatch(r'[A-Za-z0-9_-]+', value['database']) is not None
                and re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', value['image']) is not None,
                'Pinned Mongo image and explicit database required')
        groups = observation_document(value['credentialsFile'])
        require(type(groups) is list and len(groups) == 4 and all(type(g) is dict
                and set(g) == {'key', 'opc'} and all(type(g[k]) is str
                    and re.fullmatch(r'[0-9a-fA-F]{32}', g[k]) for k in ('key', 'opc')) for g in groups),
                'Exact private credential groups required')
        return value, groups

    def _native(self, args, *, deadline, probe=False):
        import time
        from backend.onprem.runtime.ue.kubernetes import KubeadmReadKind
        from backend.onprem.domain.intents.bootstrap_continuation import require
        remaining = deadline - time.monotonic()
        require(remaining > 0, 'Native subscription observation deadline expired')
        command = ['kubectl', '--context', self.commission.context, '--namespace', self.commission.namespace,
                   '--request-timeout=5s', *args]
        try:
            result = self.driver.read_runner(KubeadmReadKind.NATIVE_PROBE if probe else KubeadmReadKind.METADATA)(
                command, text=True, capture_output=True, timeout=min(remaining, 10), check=False)
        except Exception:
            raise ValueError('Native subscription source unavailable') from None
        require(result.returncode == 0 and len(result.stdout) <= 16 * 1024 * 1024,
                'Native subscription source unavailable')
        try:
            return json.loads(result.stdout)
        except (ValueError, TypeError):
            raise ValueError('Native subscription source malformed') from None

    def _identity(self, value, groups, *, deadline):
        import base64
        from backend.onprem.domain.intents.bootstrap_continuation import require
        cluster = self._native(['get', 'namespace', 'kube-system', '-o', 'json'], deadline=deadline)
        namespace = self._native(['get', 'namespace', value['namespace'], '-o', 'json'], deadline=deadline)
        pod = self._native(['get', 'pod', value['podName'], '-o', 'json'], deadline=deadline)
        secret = self._native(['get', 'secret', 'cityverse-ue-credentials', '-o', 'json'], deadline=deadline)
        require(cluster.get('metadata', {}).get('uid') == value['clusterUid']
                and namespace.get('metadata', {}).get('uid') == value['namespaceUid']
                and pod.get('metadata', {}).get('uid') == value['podUid']
                and pod.get('metadata', {}).get('namespace') == value['namespace']
                and not pod.get('metadata', {}).get('deletionTimestamp')
                and secret.get('metadata', {}).get('uid') == value['credentialsSecretUid']
                and secret.get('metadata', {}).get('namespace') == value['namespace'],
                'Native subscription source identity changed')
        containers = [r for r in pod.get('spec', {}).get('containers', []) if r.get('name') == value['containerName']]
        statuses = [r for r in pod.get('status', {}).get('containerStatuses', []) if r.get('name') == value['containerName']]
        require(len(containers) == len(statuses) == 1 and containers[0].get('image') == value['image']
                and statuses[0].get('containerID') == value['containerId']
                and str(statuses[0].get('imageID', '')).endswith('@' + value['image'].split('@')[1])
                and statuses[0].get('ready') is True and statuses[0].get('state', {}).get('running'),
                'Native Mongo process incarnation unavailable')
        try:
            actual_groups = json.loads(base64.b64decode(secret['data']['groups.json'], validate=True))
        except (KeyError, ValueError, TypeError):
            raise ValueError('Runtime credential Secret unavailable') from None
        require(actual_groups == groups, 'Runtime credential Secret differs from commissioned credentials')
        return {'pod': pod['metadata']['uid'], 'container': statuses[0]['containerID'],
            'startedAt': statuses[0]['state']['running']['startedAt'],
            'secretUid': secret['metadata']['uid'], 'secretRevision': secret['metadata']['resourceVersion']}

    def _records(self, value, supis, *, deadline):
        # Only these fixed read commands can reach Mongo; no user-supplied JS or
        # URI, no findAndModify, provisioning or WebConsole snapshot fallback.
        script = ('const d=db.getSiblingDB(' + json.dumps(value['database']) + ');'
            'const ids=' + json.dumps(sorted(supis)) + ';const names=' + json.dumps(self.COLLECTIONS) + ';'
            'const h=d.adminCommand({hello:1});'
            'if(!h.topologyVersion||!h.topologyVersion.processId)throw Error("process identity unavailable");'
            'const out={process:h.topologyVersion.processId.toString(),'
            'collections:{},tables:{}};for(const [k,n] of Object.entries(names)) {'
            'const infos=d.getCollectionInfos({name:n});if(infos.length!==1||!infos[0].info?.uuid)'
            'throw Error("collection identity unavailable");out.collections[k]=infos[0].info.uuid.toString();'
            'out.tables[k]=d.getCollection(n).find({ueId:{$in:ids}},{_id:0}).maxTimeMS(3000).toArray();}'
            'print(JSON.stringify(out));')
        return self._native(['exec', value['podName'], '-c', value['containerName'], '--',
            'mongosh', '--quiet', '--eval', script], deadline=deadline, probe=True)

    @staticmethod
    def _validate_records(raw, bindings, services, groups):
        from backend.onprem.domain.intents.bootstrap_continuation import require
        require(type(raw) is dict and set(raw) == {'process', 'collections', 'tables'}
                and type(raw['process']) is str and raw['process']
                and type(raw['collections']) is dict and set(raw['collections']) == {'auth', 'am', 'sm', 'smf'}
                and all(type(v) is str and v for v in raw['collections'].values())
                and type(raw['tables']) is dict and set(raw['tables']) == {'auth', 'am', 'sm', 'smf'},
                'Native Mongo collection census incomplete')
        ids = {b.supi for b in bindings}
        tables = {}
        for name, rows in raw['tables'].items():
            require(type(rows) is list and all(type(r) is dict and r.get('ueId') in ids for r in rows),
                    'Native subscription population differs')
            tables[name] = {s: [r for r in rows if r['ueId'] == s] for s in ids}
        for binding in bindings:
            supi = binding.supi
            require(all(len(tables[k][supi]) == 1 for k in ('auth', 'am', 'smf')),
                    'Native subscription identity missing or duplicated')
            auth, am, smf = (tables[k][supi][0] for k in ('auth', 'am', 'smf'))
            credential = groups[binding.credential_group]
            require(auth.get('authenticationMethod') == '5G_AKA'
                    and str(auth.get('encPermanentKey', '')).lower() == credential['key'].lower()
                    and str(auth.get('encOpcKey', '')).lower() == credential['opc'].lower(),
                    'Native subscription runtime credentials differ')
            wanted = {(services[s].sst, services[s].sd.lower(), services[s].dnn) for s in binding.service_ids}
            slices = {(sst, sd) for sst, sd, _ in wanted}
            # The currently commissioned native credential adapter is PLMN 20893.
            # compile_commission validates this SUPI mapping; no other PLMN is inferred.
            def snssai(row):
                require(type(row) is dict and type(row.get('sst')) is int and type(row.get('sd')) is str,
                        'Native subscription S-NSSAI malformed')
                return row['sst'], row['sd'].lower()
            allowed = am.get('nssai', {}).get('singleNssais', [])
            require(type(allowed) is list and len(allowed) == len(slices)
                    and {snssai(r) for r in allowed} == slices and am.get('servingPlmnId') == '20893',
                    'Native subscription AM entitlements differ')
            defaults = am.get('nssai', {}).get('defaultSingleNssais', [])
            require(type(defaults) is list and bool(defaults)
                    and {snssai(r) for r in defaults} <= slices, 'Native subscription default slice differs')
            sessions = tables['sm'][supi]
            require(len(sessions) == len(slices) and all(r.get('servingPlmnId') == '20893' for r in sessions)
                    and len({snssai(r.get('singleNssai')) for r in sessions}) == len(slices),
                    'Native subscription SM records missing or duplicated')
            actual = set()
            for row in sessions:
                sst, sd = snssai(row.get('singleNssai'))
                dnns = row.get('dnnConfigurations')
                require(type(dnns) is dict and bool(dnns) and all(type(v) is dict and v for v in dnns.values()),
                        'Native subscription DNN configuration malformed')
                actual.update((sst, sd, dnn) for dnn in dnns)
            require(actual == wanted, 'Native subscription slice DNN entitlements differ')
            selected = smf.get('subscribedSnssaiInfos')
            require(smf.get('servingPlmnId') == '20893' and type(selected) is dict
                    and set(selected) == {f'{sst:02d}{sd}' for sst, sd in slices},
                    'Native subscription SMF selection differs')
            for sst, sd in slices:
                dnns = selected[f'{sst:02d}{sd}'].get('dnnInfos')
                expected = {d for s, x, d in wanted if (s, x) == (sst, sd)}
                require(type(dnns) is list and len(dnns) == len(expected)
                        and {r.get('dnn') for r in dnns if type(r) is dict} == expected,
                        'Native subscription SMF DNN selection differs')
        return {**raw, 'tables': {k: sorted(rows, key=lambda r: json.dumps(r, sort_keys=True))
                for k, rows in raw['tables'].items()}}

    def capture_current(self, *, deadline, current_basis, run_identity):
        import time
        from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis
        from backend.onprem.domain.city.population import BootstrapResidentSubscriptionEvidence
        if type(current_basis) is not BootstrapCurrentBasis or current_basis.reconciliation_claim is not None:
            raise ValueError('Current native subscription decision required')
        current_basis.assert_write_current(operation_id=self.commission.digest + ':adopt-population',
            commission=self.commission, run_identity=run_identity)
        try:
            facts = self._capture_facts(deadline=deadline)
        except Exception as error:
            sources = {
                'configuration': 'subscriber-source-configuration',
                '_identity': 'mongodb-identity',
                '_records': 'mongodb-read',
                '_validate_records': 'subscription-records',
                'bind_bootstrap_subscription_source': 'mongodb-ownership',
            }
            frames = traceback.extract_tb(error.__traceback__)
            source = next((sources[frame.name] for frame in reversed(frames) if frame.name in sources),
                          'subscription-consistency')
            # Stack locations distinguish ownership, epoch and deadline failures
            # without logging exception messages or raw subscriber records.
            logging.getLogger('backend.onprem.orchestration.city_bootstrap.subscriber_readback').warning('Native subscription proof failed source=%s frames=%s',
                source, [(Path(frame.filename).name, frame.name, frame.lineno) for frame in frames[-6:]])
            raise NativeSubscriptionProofUnavailable(source) from None
        result = BootstrapResidentSubscriptionEvidence(**facts, _commission=self.commission,
            _current_basis=current_basis, _run_identity=run_identity)
        result.validate(self.commission.binding, now=time.time())
        return result

    def _capture_facts(self, *, deadline):
        import time
        from backend.onprem.domain.intents.bootstrap_continuation import require
        opened = time.time()
        configured, groups = self.configuration()
        binding = None
        if configured.get('bindingMode') == 'commissioned-deployment-owners/v1':
            value, binding = self.source_binding(configured, deadline=deadline)
            require(type(value) is dict and type(binding) is str and binding
                    and all(value.get(k) == v for k, v in configured.items())
                    and set(value) == set(configured) | {'podName', 'podUid', 'containerId'}
                    and all(type(value[k]) is str and value[k] for k in ('podName', 'podUid', 'containerId')),
                    'Bound native subscription identity incomplete')
        else:
            value = configured
        before = self.repository.bootstrap_adoption_inventory()
        desired = {r.device_id: r.resident().to_dict() for r in self.commission.bindings}
        require(bool(desired) and len(before['residents']) == len(desired)
                and {r.get('device_id') for r in before['residents']} == set(desired),
                'Native adoption requires the exact existing roster')
        for resident in before['residents']:
            adopted = dict(resident)
            target = desired[resident['device_id']]
            if not adopted.get('service_ids'):
                adopted['service_ids'] = target['service_ids']
            if adopted.get('subscription_ref') == '':
                adopted['subscription_ref'] = target['subscription_ref']
            require(adopted == target, 'Native adoption cannot replace resident identity or entitlement')
        source = self._identity(value, groups, deadline=deadline)
        services = {s.id: s for s in self.commission.city.profile(
            self.commission.city.definition.service_catalog_ref, 'services').services}
        def read():
            return self._validate_records(self._records(value, {b.supi for b in self.commission.bindings},
                deadline=deadline), self.commission.bindings, services, groups)
        first, last = read(), read()
        require(first == last and self._identity(value, groups, deadline=deadline) == source
                and self.repository.bootstrap_adoption_inventory() == before
                and self.configuration() == (configured, groups), 'Native subscription observation changed during read')
        if binding is not None:
            require(self.source_binding(configured, deadline=deadline) == (value, binding),
                    'Native Mongo deployment ownership changed during read')
        require(time.monotonic() < deadline, 'Native subscription operation deadline expired')
        digest = lambda obj: hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        identity = digest(dict(cluster=value['clusterUid'], namespace=value['namespaceUid'], source=source,
                               database=value['database'], process=first['process'], collections=first['collections'],
                               deploymentBinding=binding))
        revision = digest(first)
        return dict(commission_digest=self.commission.digest, roster_digest=before['rosterDigest'],
            population_revision=before['populationRevision'], allocation_revision=before['allocationRevision'],
            residents=tuple(b.resident() for b in self.commission.bindings), context=self.commission.context,
            namespace=self.commission.namespace, source_identity='mongo-runtime:' + identity,
            source_revision=revision, observed_at=opened, evidence_ref='native-subscription:' + revision,
            runtime_credentials_verified=True)
