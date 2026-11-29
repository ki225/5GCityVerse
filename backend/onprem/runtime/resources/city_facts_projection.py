"""Project commissioned city facts and bootstrap ownership from an observed census."""

from __future__ import annotations

from backend.onprem.core.time_codec import iso_datetime
import re
from datetime import datetime, timezone
from backend.onprem.domain.capacity.pod_requests import pod_requests
from backend.onprem.domain.city.startup import deployed_gnb_cells
from backend.onprem.domain.city.profiles import NATIVE_IMAGE_DIGEST as _DIGEST
from backend.onprem.domain.intents.infrastructure import digest
from backend.onprem.domain.intents.pod_spec import matches_pod_spec_leaves
from backend.onprem.runtime.resources.bootstrap_window import BootstrapNativeWindow


def _bootstrap_capture_bindings(inventory, commission, receipt, mapping, private_claims,
                                journal_receipts, parent_bindings):
    """Capture-local identities from the same committed deployment ledger.

    Never updates the enrolled static policy. Controller UID is the durable
    creation readback; generated Pod identity must have its exact owner chain.
    """
    from copy import deepcopy
    from backend.onprem.runtime.resources.bootstrap_window import fenced_capacity_journals
    from backend.onprem.domain.capacity.pod_requests import (
        resize_expected_leaves,
        resize_deployment_base,
        resize_configuration_matches,
    )
    from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
    if type(private_claims) is not dict or type(parent_bindings) is not dict:
        raise ValueError('bootstrap_private_claim_scope_required')
    contract = commission.compiled['compiledCity']
    expected_scope = dict(context=commission.context, namespace=inventory.namespace,
        namespaceUid=inventory.policy.namespace_uid, clusterUid=inventory.policy.cluster_uid,
        networkScope=inventory.policy.network_scope, policyManifestDigest=inventory.policy.manifest_digest)
    if (commission.context != inventory.driver.context or commission.namespace != inventory.namespace
            or len(inventory.policy.backing) != 1 or receipt.get('scope') != expected_scope
            or any(receipt.get(k) is not True for k in ('complete', 'ownersComplete', 'namespaceComplete', 'hostComplete'))
            or mapping.get('schemaVersion') != 'cityverse.rendered-observation-mapping/v1'
            or mapping.get('mappingDigest') != digest({k:v for k,v in mapping.items() if k != 'mappingDigest'})
            or mapping.get('namespace') != inventory.namespace
            or any(mapping.get(k) != contract[k] for k in ('configRevision', 'configDigest'))
            or mapping.get('runtimeProfileDigest') != contract['runtimeProfile']['digest']):
        raise ValueError('bootstrap_capture_scope_changed')
    opened, closed = (iso_datetime(receipt[k], normalize_z=False) for k in ('openedAt', 'closedAt'))
    now = datetime.now(timezone.utc)
    current_until = BootstrapNativeWindow.current_projection_deadline(commission,inventory,receipt,now=now)
    BootstrapNativeWindow.check_projection_journals(journal_receipts)
    if (not opened <= closed <= now or current_until is None
            and (now-opened).total_seconds()*1000 > commission.policy.observation_timeout_ms):
        raise ValueError('bootstrap_capture_stale')
    components = {c['name']:c for c in contract['coreComponents']}
    deployed = {cell['id'] for cell in deployed_gnb_cells(commission.compiled)}
    if ({e['componentId'] for e in mapping['workloads']} != set(components) | deployed
            or len(mapping['workloads']) != len(components) + len(deployed)):
        raise ValueError('bootstrap_rendered_component_scope_changed')
    journals = fenced_capacity_journals(journal_receipts, receipt)
    public = {r['id']: r for r in journals['city-allocations']['deployment_claims']}
    if len(public) != len(journals['city-allocations']['deployment_claims']) or set(public) != set(private_claims):
        raise ValueError('bootstrap_private_claim_census_differs')
    for identifier, claim in private_claims.items():
        row = public[identifier]
        if (any(claim.get(k) != row.get(k) for k in ('id', 'revision', 'status', 'owner_kind',
                'owner_ref', 'operation_id', 'target_key', 'site_id', 'backing_id', 'cpu_millicores', 'memory_bytes'))
                or claim['payload']['request']['request_digest'] != row['payload']['request_digest']):
            raise ValueError('bootstrap_private_claim_changed')
    backing = inventory.policy.backing[0]
    nodes = [n for n in receipt['nodes'] if n['uid'] == backing['backing_uid']]
    if len(nodes) != 1:
        raise ValueError('bootstrap_backing_node_unknown')
    node = nodes[0]
    controllers = [c for rows in receipt['controllers'].values() for c in rows]
    pods = receipt['pods']
    if (len({c['uid'] for c in controllers}) != len(controllers)
            or len({p['uid'] for p in pods}) != len(pods)):
        raise ValueError('bootstrap_capture_identity_ambiguous')
    targets = {t['manifest_entry_id']: deepcopy(dict(t)) for t in inventory.policy.targets}
    bindings = {b['resource_id']: deepcopy(b) for b in receipt['targetBindings']}
    claim_ids, pending = {}, set()
    def owned(child, parent):
        owners = [o for o in child['owner_references'] if o.get('controller') is True]
        return (len(owners) == 1 and (owners[0]['kind'], owners[0]['name'], owners[0]['uid']) ==
                (parent['kind'], parent['name'], parent['uid']))
    for entry in mapping['workloads']:
        component = components.get(entry['componentId'])
        labels = entry['roleLabels']
        role = labels.get('nf') or labels.get('cityverse.io/component')
        if role is None and (labels.get('cityverse.io/role') == 'core' or labels.get('app.kubernetes.io/name') == 'mongodb'):
            role = labels.get('app.kubernetes.io/name')
        if (component is not None and (any(entry[k] != component[k] for k in ('kind', 'nfType', 'count'))
                or role != (component['nfType'].lower() if component['nfType'] else component['name']))
                or component is None and (entry['kind'] != 'ran' or entry['gnbId'] != entry['componentId']
                    or labels.get('cityverse.io/cell-id') != entry['gnbId'] or labels.get('cityverse.io/role') != 'ran')
                or entry['siteId'] != (commission.city.definition.bootstrap.central_site_id if component is not None else None)):
            raise ValueError('bootstrap_rendered_component_role_changed')
        kind, name = entry['workloadKind'], entry['workloadName']
        if kind not in {'Deployment', 'StatefulSet'} or entry['count'] != 1:
            raise ValueError('bootstrap_workload_kind_or_count_unsupported')
        target_key = '/'.join((commission.context, inventory.namespace, kind, name))
        claims = [c for c in private_claims.values() if c['target_key'] == target_key]
        roots = [c for c in controllers if (c['kind'], c['name'], c['namespace']) == (kind, name, inventory.namespace)]
        if len(claims) > 1 or len(roots) > 1:
            raise ValueError('bootstrap_controller_identity_ambiguous')
        target = targets.get(name)
        if target is None or target['site_id'] != entry['siteId']:
            raise ValueError('bootstrap_workload_not_commissioned')
        if 'binding_mode' not in target:
            # Mixed commissions retain their explicit pre-existing native
            # UID/configuration pins. The ordinary projection below still
            # validates those exact Pods and their complete owner chains.
            if claims or any(root['role_labels'].get('cityverse.io/deployment-claim') for root in roots):
                raise ValueError('static_target_cannot_adopt_deployment_claim')
            continue
        if target['binding_mode'] != 'commissioned-deployment-owners/v1':
            raise ValueError('bootstrap_target_binding_mode_unknown')
        if not claims:
            if roots or any(p['role_labels'].get('cityverse.io/deployment-claim') and
                all(p['role_labels'].get(k) == v for k, v in entry['roleLabels'].items()) for p in pods):
                raise ValueError('bootstrap_controller_unowned')
            bindings[target['resource_id']].update(existence='absent', identity_matches=None,
                configuration_matches=None, image_matches=None)
            continue
        claim = claims[0]
        parent = ('ran' if entry['kind'] == 'ran' else 'core') + ':' + entry['componentId']
        pin = parent_bindings.get(parent)
        request = claim['payload']['request']
        manifest = request['manifest']
        if (claim['status'] != 'committed' or claim['owner_kind'] != 'bootstrap'
                or claim['owner_ref'] != getattr(commission, 'execution_digest', commission.digest)
                or claim['operation_id'] != getattr(commission, 'execution_digest', commission.digest) + ':' + parent
                or type(pin) is not dict or set(pin) != {'deploymentPlanSha256', 'renderedManifestSha256'}
                or any(type(v) is not str or not re.fullmatch('[0-9a-f]{64}', v) for v in pin.values())
                or claim['site_id'] != entry['siteId'] or claim['backing_id'] != backing['backing_id']
                or (request['node_name'], request['node_uid']) != (node['name'], node['uid'])
                or request['request_digest'] != digest(manifest)
                or (manifest['kind'], manifest['metadata']['name'], manifest['metadata']['namespace']) != (kind, name, inventory.namespace)
                or manifest.get('apiVersion') != 'apps/v1' or manifest['spec']['replicas'] != 1):
            raise ValueError('bootstrap_committed_claim_binding_changed')
        if getattr(commission, 'execution_reader', None) is not None:
            commission.inspect_execution_claim(claim)
        effective_reader = getattr(commission, 'effective_manifest_reader', None)
        if callable(effective_reader):
            manifest = effective_reader(claim['id'])
        if not roots or roots[0]['uid'] != claim['payload'].get('pod_uid'):
            raise ValueError('bootstrap_committed_controller_missing_or_replaced')
        root = roots[0]
        spec = manifest['spec']['template']['spec']
        expected_leaves = spec_leaf_digests(spec)
        required_labels = dict(entry['roleLabels'], **{'cityverse.io/deployment-claim': claim['id'],
                                                     'cityverse.io/deployment-owner': 'bootstrap'})
        historical_reader = getattr(commission, 'revision_predecessor_reader', None)
        historical = historical_reader(claim['id']) if callable(historical_reader) else ()
        if (any(expected_leaves.get(k) != v for k, v in entry['templateLeaves'].items())
                and not any(all(spec_leaf_digests(old['spec']['template']['spec']).get(k)==v
                    for k,v in entry['templateLeaves'].items()) for old in historical)):
            raise ValueError('bootstrap_claim_template_differs_from_render')
        if root['owner_references'] or root['deletion_timestamp'] or root['replicas'] != 1:
            raise ValueError('bootstrap_controller_lifecycle_changed')
        replicasets = [r for r in controllers if r['kind'] == 'ReplicaSet' and owned(r, root)]
        for retired in (r for r in replicasets if r['replicas'] == 0):
            if (any(owned(p, retired) for p in pods) or not (
                    matches_pod_spec_leaves(expected_leaves, retired['template_leaves'])
                    or any(matches_pod_spec_leaves(spec_leaf_digests(old['spec']['template']['spec']),
                        retired['template_leaves']) for old in historical))):
                raise ValueError('bootstrap_retired_replicaset_template_or_pods_changed')
        active = [r for r in replicasets if r['replicas'] > 0]
        if kind == 'Deployment' and (len(active) > 1 or any(r['replicas'] != 1 for r in active)):
            raise ValueError('bootstrap_multiple_active_replicasets')
        children = [p for p in pods if owned(p, root) or any(owned(p, r) for r in replicasets)]
        if len(children) > 1 or (kind == 'Deployment' and children and
                (len(active) != 1 or not owned(children[0], active[0]))):
            raise ValueError('bootstrap_pod_owner_chain_ambiguous')
        chain = [root, *active, *children]
        for obj in chain:
            comparison_leaves = expected_leaves
            if kind == 'StatefulSet' and 'spec_leaves' in obj:
                from backend.onprem.domain.intents.pod_spec import stateful_pod_expected_spec
                materialized = stateful_pod_expected_spec(manifest, obj['name'], obj['spec_leaves'])
                if materialized is None:
                    raise ValueError('bootstrap_stateful_volume_binding_changed')
                comparison_leaves = spec_leaf_digests(materialized)
            if (obj['namespace'] != inventory.namespace or obj['deletion_timestamp']
                    or any(obj['role_labels'].get(k) != v for k, v in required_labels.items())
                    or not matches_pod_spec_leaves(resize_expected_leaves(comparison_leaves,obj,
                        journals['city-allocations'].get('resize_claims',())) if 'spec_leaves' in obj else comparison_leaves,
                        obj.get('template_leaves', obj.get('spec_leaves', {})),
                        admitted='spec_leaves' in obj, admission_actual=obj.get('admission_spec_leaves'))):
                raise ValueError('bootstrap_native_template_or_owner_changed')
        claim_ids[target['resource_id']] = claim['id']
        if not children:
            bindings[target['resource_id']].update(existence='absent', identity_matches=None,
                configuration_matches=None, image_matches=None)
            continue  # Existing controller becomes pending, never absent.
        pod = children[0]
        if pod['node_name'] != node['name']:
            raise ValueError('bootstrap_pod_placement_changed')
        images_complete = True
        for field, native_field, status_field in (('containers', 'containers', 'container_statuses'),
                ('initContainers', 'init_containers', 'init_container_statuses')):
            expected = {c['name']: c for c in spec.get(field, [])}
            actual = {c['name']: c for c in pod[native_field]}
            statuses = {c['name']: c for c in pod[status_field]}
            if (len(expected) != len(spec.get(field, [])) or set(expected) != set(actual)
                    or len(actual) != len(pod[native_field]) or len(statuses) != len(pod[status_field])
                    or not set(statuses) <= set(expected)):
                raise ValueError('bootstrap_container_set_changed')
            for container_name, container in expected.items():
                pin_image = _DIGEST.search(container['image'])
                observed = statuses.get(container_name)
                if pin_image is None or actual[container_name]['image'] != container['image']:
                    raise ValueError('bootstrap_image_not_pinned')
                if observed is None:
                    images_complete = False
                    continue
                observed_image = _DIGEST.search(observed.get('image_id') or '')
                if observed_image is None:
                    if observed.get('container_id') or pod['kubernetes_ready']:
                        raise ValueError('bootstrap_container_image_unknown')
                    images_complete = False
                elif observed_image[1] != pin_image[1] or not observed.get('container_id'):
                    raise ValueError('bootstrap_container_image_changed')
        expected_pod = dict(containers=[dict(resources=c.get('resources'), restart_policy=c.get('restartPolicy'))
                for c in spec['containers']], init_containers=[dict(resources=c.get('resources'),
                restart_policy=c.get('restartPolicy')) for c in spec.get('initContainers', [])],
                overhead=spec.get('overhead', {}), pod_resources=spec.get('resources'))
        resize_rows = journals['city-allocations'].get('resize_claims',())
        baseline_amount = resize_deployment_base(pod,resize_rows)
        expected_amount = pod_requests(expected_pod)
        if (tuple(baseline_amount) != (expected_amount.cpu_millicores,expected_amount.memory_bytes)
                if baseline_amount else pod_requests(pod) != expected_amount):
            raise ValueError('bootstrap_pod_resources_changed')
        if target.get('binding_mode') == 'commissioned-deployment-owners/v1' and any(
                target[key] is not None and pod[native_key] is not None and target[key] != pod[native_key]
                and not (key == 'configuration_digest' and resize_configuration_matches(pod,target[key],resize_rows))
                for key, native_key in (('name', 'name'), ('native_uid', 'uid'),
                                        ('configuration_digest', 'configuration_digest'),
                                        ('image_digest', 'image_digest'))):
            raise ValueError('bootstrap_known_native_pin_changed')
        target.update(name=pod['name'], native_uid=pod['uid'], node_id=node['name'],
            configuration_digest=pod['configuration_digest'], image_digest=pod['image_digest'])
        bindings[target['resource_id']].update(existence='present', observed_pod_uid=pod['uid'],
            identity_matches=True, configuration_matches=True, image_matches=images_complete,
            node_uid=node['uid'], backing_id=backing['backing_id'],
            bootstrap_template_leaves=expected_leaves)
        if not images_complete or not pod['native_epoch']:
            if pod['kubernetes_ready']:
                raise ValueError('bootstrap_ready_pod_incarnation_unknown')
            pending.add(pod['uid'])
    return targets, bindings, claim_ids, pending


def bootstrap_owned_projection(inventory, commission, receipt, mapping, private_claims,
                               journal_receipts, parent_bindings, *, require_all_pods=True):
    """Restricted startup reuses exactly the full snapshot's ownership join.

    This is a physical classification, not a complete city/protocol snapshot.
    All inputs belong to one closed capture; this method performs no reads.
    """
    targets, bindings, claims, pending = inventory._bootstrap_capture_bindings(
        commission, receipt, mapping, private_claims, journal_receipts, parent_bindings)
    pods = {p['uid']:p for p in receipt['pods']}
    classification, rows = {}, []
    for entry in mapping['workloads']:
        target = targets[entry['workloadName']]
        match = bindings[target['resource_id']]
        claim_id = claims.get(target['resource_id'])
        claim = private_claims[claim_id] if claim_id else None
        pod = pods.get(target['native_uid']) if match['existence'] == 'present' else None
        owner = claim['payload']['pod_uid'] if claim else None
        state = 'absent' if claim is None else 'pending'
        if pod is not None:
            if pod['uid'] not in pending and pod['kubernetes_ready']:
                state = 'ready'
            classification[pod['uid']] = dict(category=entry['kind'], component_id=entry['componentId'],
                instance_id=target['resource_id'], workload_name=entry['workloadName'], owner_uid=owner,
                site_id=entry['siteId'], nf_type=entry['nfType'], resources=pod_requests(pod),
                kubernetes_ready=state == 'ready', phase=pod['phase'], deployment_claim_id=claim_id,
                owner_id='deployment:' + claim_id, operation_id=claim['operation_id'])
        rows.append(dict(target_id=entry['componentId'], kind=entry['kind'], state=state,
            pod_uid=pod['uid'] if pod else None, owner_uid=owner, kubernetes_ready=state == 'ready',
            evidence_ref=receipt['evidenceRef']))
    if type(require_all_pods) is not bool:
        raise ValueError('bootstrap_capture_classification_mode_invalid')
    unclassified = tuple(sorted(set(pods) - set(classification)))
    if require_all_pods and unclassified:
        raise ValueError('bootstrap_capture_unclassified_pod')
    return dict(classification=classification, targets=rows, unclassified_pod_uids=unclassified)
