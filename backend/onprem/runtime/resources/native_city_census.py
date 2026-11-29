"""Verify the native city census and the identities of commissioned Pods."""
from __future__ import annotations
import re
from copy import deepcopy

from backend.onprem.domain.capacity.pod_requests import pod_requests, resource_quantity
from backend.onprem.domain.intents.pod_spec import matches_pod_spec_leaves


def _stateful_materialization_leaves(spec):
    """Normalize only PVC API defaults and exact storage quantity aliases.

    Unknown fields remain in the comparison. This observes claim templates;
    it does not establish that a PVC exists, is Bound, or has provisioned disk.
    """
    from decimal import Decimal
    from fractions import Fraction
    from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
    start = spec.get('ordinals', {}).get('start', 0)
    if type(start) is not int or start < 0:
        raise ValueError('invalid_stateful_start_ordinal')
    claims = deepcopy(spec.get('volumeClaimTemplates', []))
    for claim in claims:
        # ObjectMeta.Time serializes its zero value as null; populated native
        # metadata remains an exact comparison, not a blanket metadata ignore.
        claim.setdefault('metadata', {}).setdefault('creationTimestamp', None)
        claim_spec = claim.setdefault('spec', {})
        if claim_spec.get('volumeMode') is None:
            claim_spec['volumeMode'] = 'Filesystem'
        status = claim.setdefault('status', {})
        if status.get('phase', '') == '':
            status['phase'] = 'Pending'
        for direction in ('requests', 'limits'):
            resources = claim_spec.get('resources', {}).get(direction, {})
            if 'storage' not in resources:
                continue
            value = resources['storage']
            text = str(value)
            match = (re.fullmatch(r'([0-9]+(?:\.[0-9]+)?)([KMGTPE]i|[numkMGTPE]|[eE][+-]?[0-9]{1,2})?', text)
                     if len(text) <= 128 else None)
            if match is None:
                raise ValueError('stateful_storage_quantity_unsupported')
            number, suffix = match.groups()
            amount = Fraction(Decimal(number))
            if suffix and suffix.startswith(('e', 'E')) and len(suffix) > 1 and suffix[1] in '+-0123456789':
                amount *= Fraction(Decimal('1'+suffix))
            elif suffix and suffix.endswith('i'):
                amount *= 1024 ** ('KMGTPE'.index(suffix[0])+1)
            elif suffix:
                amount *= Fraction(10) ** {'n':-9, 'u':-6, 'm':-3, 'k':3,
                    'M':6, 'G':9, 'T':12, 'P':15, 'E':18}[suffix]
            # Kubernetes Quantity is bounded to signed 63-bit magnitude and
            # milliprecision. Reject unsupported precision, never round two
            # distinct declarations to an equal byte count.
            if not 0 < amount <= 2**63-1 or (amount * 1000).denominator != 1:
                raise ValueError('stateful_storage_quantity_unsupported')
            resources['storage'] = dict(numerator=amount.numerator, denominator=amount.denominator)
    return spec_leaf_digests(dict(
        ordinals=dict(spec.get('ordinals', {}), start=spec.get('ordinals', {}).get('start', 0)),
        volumeClaimTemplates=claims))


def _static_stateful_pod_leaves(entry, pod, namespace, *, controller=None):
    """Use retained-render authority, never the observed controller as intent."""
    from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
    from backend.onprem.domain.intents.pod_spec import stateful_pod_expected_spec
    manifest = entry.get('statefulManifest')
    if (not isinstance(manifest, dict) or manifest.get('kind') != 'StatefulSet'
            or manifest.get('metadata', {}).get('name') != entry['workloadName']
            or manifest.get('metadata', {}).get('namespace') != namespace
            or manifest.get('spec', {}).get('replicas') != entry['count']
            or spec_leaf_digests(manifest['spec']['template']['spec']) != entry['templateLeaves']):
        raise ValueError('static_stateful_render_manifest_not_commissioned')
    if controller is not None:
        if controller.get('stateful_materialization_leaves') != _stateful_materialization_leaves(manifest['spec']):
            raise ValueError('static_stateful_controller_materialization_changed')
    expected = stateful_pod_expected_spec(manifest, pod['name'], pod['spec_leaves'])
    if expected is None:
        raise ValueError('static_stateful_materialization_binding_changed')
    return spec_leaf_digests(expected)


def _validate_resident_pod(commission, pod, *, committed_manifest=None):
    """One exact resident resource/idle-manager contract for reads and admission."""
    from copy import deepcopy
    identity = commission.city.profile(commission.city.definition.ues.identity_profile_ref, 'identity')
    if identity.resident_pod is None:
        raise ValueError('deployment_resident_container_budgets_unconfigured')
    profile = identity.resident_pod
    profile.validate(identity.per_ue_resources, commission.policy.ue_memory_limit_bytes)
    if committed_manifest is not None and pod['phase'] == 'Failed':
        # The caller has already matched the Pod UID and full spec to its
        # committed manifest. A stopped Pod retains that deployed image.
        from msgspec.structs import replace
        traffic = next(c for c in committed_manifest['spec']['containers'] if c['name'] == 'traffic')
        profile = replace(profile, traffic_manager_image=traffic['image'])
    def canonical(container):
        result = deepcopy(container)
        resources = result.get('resources') or {}
        if (set(resources) != {'requests', 'limits'} or set(resources['requests']) != {'cpu', 'memory'}
                or set(resources['limits']) != {'memory'}):
            raise ValueError('deployment_resident_container_budget_shape_changed')
        result['resources'] = dict(requests=dict(
            cpu=str(resource_quantity(resources['requests']['cpu'], cpu=True))+'m',
            memory=str(resource_quantity(resources['requests']['memory']))),
            limits=dict(memory=str(resource_quantity(resources['limits']['memory']))))
        return result
    try:
        profile.validate_manifest(dict(containers=[canonical(c) for c in pod['containers']],
            initContainers=[canonical(c) for c in pod['init_containers']]))
    except ValueError as exc:
        raise ValueError('resident_pod_contract_mismatch') from exc
    if pod_requests(pod) != identity.per_ue_resources:
        raise ValueError('deployment_resident_profile_resources_changed')


def _committed_receiver(commission, pod, claim, app, backing, manifest):
    """Physical accounting only; endpoint/manager health has its own native source."""
    from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
    from backend.onprem.domain.intents.contracts import compact_json_digest
    request = claim['payload']['request']
    target, run = app['instanceId'], app['scenarioRunId']
    expected_op = 'app-' + compact_json_digest([run, app['demandId']])
    site = commission.city.definition.bootstrap.central_site_id
    labels = manifest['metadata']['labels']
    expected_labels = {'cityverse.io/application-target':target,
        'cityverse.io/application-owner':compact_json_digest(run)[:32],
        'cityverse.io/application-operation':compact_json_digest(expected_op)[:32],
        'cityverse.io/deployment-claim':claim['id'], 'cityverse.io/deployment-owner':'allocation'}
    meta = {k:manifest['metadata'].get(k,{}) for k in ('labels','annotations')}
    if (claim['status'] != 'committed' or claim['owner_kind'] != 'allocation'
            or claim['owner_ref'] != app['request']['allocationId'] or claim['operation_id'] != expected_op
            or app['request']['operationId'] != expected_op or app['request']['scenarioRunId'] != run
            or app['request']['demandId'] != app['demandId'] or app['request']['siteId'] != site
            or claim['site_id'] != site or pod['name'] != target
            or target != 'app-' + compact_json_digest([run,app['demandId']])[:40]
            or claim['id'] != 'app-' + compact_json_digest([target,'Pod'])[:48]
            or claim['target_key'] != '/'.join((commission.context,commission.namespace,'Pod',target))
            or manifest['kind'] != 'Pod' or manifest['metadata']['name'] != target
            or manifest['metadata']['namespace'] != commission.namespace or pod['namespace'] != commission.namespace
            or pod['deletion_timestamp'] or pod['owner_references'] or pod['uid'] != claim['payload'].get('pod_uid')
            or (claim['backing_id'],claim['backing_uid']) != (backing['backing_id'],backing['backing_uid'])
            or request['node_uid'] != backing['backing_uid'] or request['node_name'] != pod['node_name']
            or pod['node_name'] != app['request']['nodeId'] or labels != expected_labels
            or any(pod['metadata_leaves'].get(k) != v for k,v in spec_leaf_digests(meta).items())
            or not matches_pod_spec_leaves(spec_leaf_digests(manifest['spec']),pod['spec_leaves'],admitted=True,
                                           admission_actual=pod.get('admission_spec_leaves'))):
        raise ValueError('committed_scenario_receiver_identity_changed')
    return dict(category='application',instance_id=target,site_id=site,owner_id=run,operation_id=expected_op)

from backend.onprem.core.time_codec import iso_datetime
import json
import logging
from datetime import datetime, timezone

from backend.onprem.domain.evidence.native_census import _census_row_facts
from backend.onprem.runtime.sources.policy_candidates import _image_digest, _native_epoch, _ready
from backend.onprem.domain.intents.infrastructure import InfrastructurePolicy
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable, NativeEvidenceUnavailable
from backend.onprem.domain.intents.infrastructure import digest
from backend.onprem.domain.intents.pod_spec import pod_spec_without_admitted_token
from backend.onprem.runtime.resources.bootstrap_window import BootstrapNativeWindow


class NativeCensusFenceUnavailable(EvidenceUnavailable):
    """A complete fresh collection is required before admission can proceed."""


def _only_watch_fence_unavailable(receipt):
    reasons = {(row['code'], row['source']) for row in receipt['reasons']}
    scopes = {scope for code, scope in reasons if code == 'watch_fence_unavailable'}
    return bool(scopes) and reasons == {
        (code, scope) for scope in scopes
        for code in ('watch_fence_unavailable', 'closing_fence_changed_or_missing')
    }


def log_incomplete_native_census(receipt, *, stage, policy_configured=None, backing_count=None):
    """Fixed diagnostic vocabulary only; logging never changes evidence or errors."""
    try:
        allowed_codes = {'closing_clock_or_deadline_invalid','invalid_or_expired_deadline',
            'commissioned_policy_not_configured','commissioned_driver_scope_unavailable',
            'preceding_census_unavailable','read_deadline_expired','read_or_shape_unavailable',
            'read_transport_unavailable','commissioned_backing_identity_unavailable',
            'watch_fence_unavailable','closing_fence_changed_or_missing','cross_scope_membership_conflict',
            'incomplete_or_foreign_object_identity','missing_pod_namespace','invalid_pod_shape',
            'foreign_backing_pod','invalid_container_list','invalid_container_status_list',
            'foreign_node_namespace','invalid_controller_replicas','invalid_list_kind',
            'incomplete_list_metadata','paginated_list_not_complete','duplicate_list_identity',
            'foreign_namespace_or_cluster'}
        allowed_scopes = {'closing','commissioning','continuity','cluster','namespace','nodes',
            'namespacePods','hostPods','deployments','statefulsets','replicasets','configmaps'}
        def scope(value):
            key=value.split(':',1)[0] if type(value) is str else ''
            return key if key in allowed_scopes else 'other'
        reasons=[{'code':row.get('code') if row.get('code') in allowed_codes else 'other_reason',
            'scope':scope(row.get('source'))} for row in receipt.get('reasons',[])[:32] if type(row) is dict]
        failed=sorted({scope(row.get('scope')) for row in receipt.get('sources',[])
            if type(row) is dict and row.get('complete') is not True})
        flags={key:receipt.get(key) if type(receipt.get(key)) is bool else None
            for key in ('complete','ownersComplete','namespaceComplete','hostComplete','configmapsComplete')}
        from backend.onprem.runtime.sources.capture_timing import capture_timing
        capture=capture_timing.get()
        observation_id=capture[0] if capture is not None else None
        logging.getLogger(__name__).warning('native_city_incomplete %s',json.dumps(dict(
            stage=stage if stage in {'bootstrap_closing_initial','bootstrap_closing_recollection',
                'bootstrap_predispatch_recollection','deployment_capacity'} else 'other',
            observationId=observation_id,flags=flags,reasons=reasons,failedScopes=failed,
            policyConfigured=policy_configured,backingCount=backing_count),sort_keys=True))
    except Exception:
        pass  # Preserve the caller's exact result and original exception.


def _census_metadata(value, *, namespace=None):
    """No annotations, spec environment, mounted configuration or error output."""
    meta = value.get("metadata", {})
    if (not isinstance(meta, dict) or any(not isinstance(meta.get(k), str) or not meta[k]
            for k in ("name", "uid", "resourceVersion"))
            or (namespace is not None and meta.get("namespace") != namespace)):
        raise ValueError("incomplete_or_foreign_object_identity")
    return {"name": meta["name"], "uid": meta["uid"], "resource_version": meta["resourceVersion"],
            "namespace": meta.get("namespace"), "created_at": meta.get("creationTimestamp"),
            "deletion_timestamp": meta.get("deletionTimestamp"),
            "owner_references": [{k: owner.get(k) for k in
                ("apiVersion", "kind", "name", "uid", "controller", "blockOwnerDeletion")}
                for owner in meta.get("ownerReferences", [])]}


def _census_resources(resources):
    if resources is None:
        return None
    return {kind: {key: values.get(key) for key in ("cpu", "memory") if key in values}
            for kind, values in resources.items() if kind in ("requests", "limits")}


def _census_pod(pod, *, namespace=None, node_name=None):
    row = _census_metadata(pod, namespace=namespace)
    if not isinstance(row["namespace"], str) or not row["namespace"]:
        raise ValueError("missing_pod_namespace")
    spec, status = pod.get("spec"), pod.get("status", {})
    if not isinstance(spec, dict) or not isinstance(status, dict):
        raise ValueError("invalid_pod_shape")
    if node_name is not None and spec.get("nodeName") != node_name:
        raise ValueError("foreign_backing_pod")
    def requests(containers):
        if not isinstance(containers, list):
            raise ValueError("invalid_container_list")
        return [{"name": c.get("name"), "image": c.get("image"),
                 "command": c.get("command"), "args": c.get("args"),
                 "restart_policy": c.get("restartPolicy"),
                 "resources": _census_resources(c.get("resources"))} for c in containers]
    def incarnations(containers):
        if not isinstance(containers, list):
            raise ValueError("invalid_container_status_list")
        result = []
        for c in containers:
            state = c.get("state", {})
            result.append({"name": c.get("name"), "container_id": c.get("containerID"),
                "image_id": c.get("imageID"), "restart_count": c.get("restartCount"),
                "ready": c.get("ready"), "state": {kind: {key: val for key, val in details.items()
                    if key in {"startedAt", "finishedAt", "exitCode", "signal"}}
                    for kind, details in state.items() if kind in {"running", "waiting", "terminated"}}})
        return result
    try:
        image = _image_digest(pod)
    except ValueError:
        image = None  # Pending/failed Pods are inventory, not missing observations.
    row.update(node_name=spec.get("nodeName"), phase=status.get("phase"),
        configuration_digest=digest(spec), image_digest=image, native_epoch=_native_epoch(pod),
        containers=requests(spec.get("containers", [])),
        init_containers=requests(spec.get("initContainers", [])),
        container_statuses=incarnations(status.get("containerStatuses", [])),
        init_container_statuses=incarnations(status.get("initContainerStatuses", [])),
        overhead={k: spec["overhead"][k] for k in ("cpu", "memory") if k in spec.get("overhead", {})},
        pod_resources=_census_resources(spec.get("resources")),
        kubernetes_ready=_ready(pod), protocol_health="unknown", admission="unknown", capacity="unknown")
    from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
    row["spec_leaves"] = spec_leaf_digests(spec)
    comparison = pod_spec_without_admitted_token(spec)
    if comparison is not None:
        row["admission_spec_leaves"] = spec_leaf_digests(comparison)
    row["metadata_leaves"] = spec_leaf_digests({key: pod.get("metadata", {}).get(key, {})
                                               for key in ("labels", "annotations")})
    row["role_labels"] = _role_labels(pod.get("metadata", {}).get("labels", {}))
    return row


def _role_labels(labels):
    return {k: labels[k] for k in ("nf", "app.kubernetes.io/name", "cityverse.io/component",
        "cityverse.io/runtime", "cityverse.io/role", "cityverse.io/site", "cityverse.io/compute-site-id",
        "cityverse.io/cell-id", "cityverse.io/deployment-claim", "cityverse.io/deployment-owner") if k in labels}


def _census_controller(value, namespace):
    from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
    row = _census_metadata(value, namespace=namespace)
    template = value["spec"]["template"]
    replicas = value["spec"].get("replicas")
    if type(replicas) is not int or replicas < 0:
        raise ValueError("invalid_controller_replicas")
    row.update(kind=value["kind"], replicas=replicas,
        template_leaves=spec_leaf_digests(template["spec"]),
        role_labels=_role_labels(template["metadata"].get("labels", {})))
    if value['kind'] == 'StatefulSet':
        row['stateful_materialization_leaves'] = _stateful_materialization_leaves(value['spec'])
        row['stateful_materialization_raw_leaves'] = spec_leaf_digests(dict(
            ordinals=value['spec'].get('ordinals', {}),
            volumeClaimTemplates=value['spec'].get('volumeClaimTemplates', [])))
    return row


def _census_configmap(value, namespace):
    row = _census_metadata(value, namespace=namespace)
    row["configuration_digest"] = digest({key: value.get(key, {}) for key in ("data", "binaryData")})
    from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
    row["metadata_leaves"] = spec_leaf_digests({key: value.get("metadata", {}).get(key, {})
                                               for key in ("labels", "annotations")})
    return row


def _census_node(node):
    row = _census_metadata(node)
    if row["namespace"] is not None:
        raise ValueError("foreign_node_namespace")
    spec = node.get("spec", {})
    labels = node.get("metadata", {}).get("labels", {})
    if (not isinstance(spec, dict) or not isinstance(labels, dict)
            or any(type(k) is not str or type(v) is not str for k, v in labels.items())
            or type(spec.get("unschedulable", False)) is not bool):
        raise ValueError("invalid_node_scheduling_facts")
    taints = spec.get("taints", [])
    if (not isinstance(taints, list) or any(
            not isinstance(taint, dict)
            or any(type(taint.get(k)) is not str or not taint[k] for k in ("key", "effect"))
            or any(k in taint and type(taint[k]) is not str for k in ("value", "timeAdded"))
            for taint in taints)):
        raise ValueError("invalid_node_scheduling_facts")
    status = node.get("status", {})
    row.update(labels=dict(labels), unschedulable=spec.get("unschedulable", False),
        taints=[dict(taint) for taint in taints],
        boot_id=status.get("nodeInfo", {}).get("bootID"),
        allocatable={key: status.get("allocatable", {}).get(key) for key in ("cpu", "memory")},
        capacity={key: status.get("capacity", {}).get(key) for key in ("cpu", "memory")},
        conditions=[{k: c.get(k) for k in ("type", "status", "lastHeartbeatTime", "lastTransitionTime")}
                    for c in status.get("conditions", [])])
    return row


def _census_list(value, kind, projector):
    if not isinstance(value, dict) or value.get("kind") not in (kind + "List", "List"):
        raise ValueError("invalid_list_kind")
    meta, items = value.get("metadata"), value.get("items")
    if (not isinstance(meta, dict) or not isinstance(meta.get("resourceVersion"), str)
            or not meta["resourceVersion"] or not isinstance(items, list)):
        raise ValueError("incomplete_list_metadata")
    continuation, remaining = meta.get("continue", ""), meta.get("remainingItemCount")
    if (type(continuation) is not str or continuation != ""
            or (remaining is not None and (type(remaining) is not int or remaining != 0))):
        raise ValueError("paginated_list_not_complete")
    if kind in {'Deployment', 'ReplicaSet', 'StatefulSet'}:
        normalized = []
        for item in items:
            if not isinstance(item, dict):
                raise ValueError('invalid_controller_kind')
            # Typed Kubernetes API lists omit per-item TypeMeta. Only the
            # already-validated typed envelope supplies that exact kind;
            # generic List and explicit contradictory kinds remain unknown.
            actual_kind = item.get('kind')
            if 'kind' not in item and value['kind'] == kind + 'List':
                item = dict(item, kind=kind)
            elif actual_kind != kind:
                raise ValueError('invalid_controller_kind')
            normalized.append(item)
        items = normalized
    rows = [projector(item) for item in items]
    identities = [(r["namespace"], r["name"]) for r in rows]
    if len(set(identities)) != len(rows) or len({r["uid"] for r in rows}) != len(rows):
        raise ValueError("duplicate_list_identity")
    return {"resource_version": meta["resourceVersion"],
            "items": sorted(rows, key=lambda r: (r["namespace"] or "", r["name"], r["uid"]))}


def _changed_census_fields(before, after):
    """Return field names only; do not log inventory objects or their identities."""
    prior = {row['uid']: _census_row_facts(row) for row in before}
    current = {row['uid']: _census_row_facts(row) for row in after}
    changed = {'membership'} if prior.keys() != current.keys() else set()
    for uid in prior.keys() & current.keys():
        left, right = prior[uid], current[uid]
        changed.update(field for field in left.keys() | right.keys()
                       if left.get(field) != right.get(field))
    return sorted(changed)


def _validated_preceding(inventory, value, *, deadline_at, include_owners, include_configmaps, commission=None):
    """Validate an explicit observation-local receipt, not an absence cache."""
    from datetime import timedelta
    expected = dict(context=inventory.driver.context, namespace=inventory.namespace,
        namespaceUid=inventory.policy.namespace_uid, clusterUid=inventory.policy.cluster_uid,
        networkScope=inventory.policy.network_scope, policyManifestDigest=inventory.policy.manifest_digest)
    now = datetime.now(timezone.utc)
    if (type(value) is not dict or value.get('complete') is not True
            or value.get('namespaceComplete') is not True or value.get('hostComplete') is not True
            or value.get('scope') != expected or not value.get('evidenceRef')
            or value['evidenceRef'] != digest(dict(value,evidenceRef=None))
            or (include_owners and value.get('ownersComplete') is not True)
            or (include_configmaps and value.get('configmapsComplete') is not True)):
        raise ValueError('Incomplete or changed preceding census')
    opened, closed = (iso_datetime(value[k], normalize_z=False) for k in ('openedAt','closedAt'))
    current_until = BootstrapNativeWindow.current_continuity_deadline(inventory,value,deadline_at=deadline_at)
    if current_until is None and commission is not None:
        current_until = BootstrapNativeWindow.current_projection_deadline(commission,inventory,value)
        if current_until is not None and deadline_at > current_until:
            raise ValueError('Preceding census exceeds current observation deadline')
    if (not opened <= closed <= now < deadline_at
            or current_until is None and opened < deadline_at-timedelta(seconds=60)):
        raise ValueError('Preceding census is outside this observation deadline')
    return deepcopy(value)


def collect_census(inventory, *, deadline_at, include_owners=False, include_configmaps=False, preceding=None):
    """Fenced raw observations, never policy adoption or protocol/capacity proof.

    deadline_at is an aware datetime, as for read_baseline. List RVs are opaque
    exact fences: without a watch we conservatively reject changes, even if
    the projected membership looks equal. Host lists include every namespace;
    their completeness is not a host usage/accounting or reservation verdict.
    A changed opaque list RV may only be bridged by a watch bookmark and an
    Exact closing list at that revision, without any intervening events.
    """
    BootstrapNativeWindow.check_census_read(inventory, preceding, deadline_at=deadline_at)
    from backend.onprem.runtime.sources.capture_timing import capture_timing, timed_capture_call
    inherited_timing = capture_timing.get()
    def timed_source(stage, function, *args, **kwargs):
        # Propagate diagnostics ONLY, never operation/auth/deadline contexts.
        token = capture_timing.set(inherited_timing)
        try:
            return timed_capture_call(stage, function, *args, **kwargs)
        finally:
            capture_timing.reset(token)
    def timing_key(key):
        return key.split(':', 1)[0]  # Never log virtual host IDs.
    opened = datetime.now(timezone.utc)
    receipt = {"schemaVersion": "cityverse.native-city-census/v1", "status": "unknown",
        "complete": False, "namespaceComplete": False, "hostComplete": False,
        "openedAt": opened.isoformat(), "closedAt": None, "observedAt": None,
        "sourceTimeKind": "collector-read-window", "scope": None, "sources": [],
        "pods": None, "nodes": None, "hostPods": None, "hostAccounting": None,
        "controllers": None, "ownersComplete": False,
        "configmaps": None, "configmapsComplete": False,
        "commissionedTargets": None, "targetBindings": None, "reasons": [], "evidenceRef": None}
    def reason(code, source):
        receipt["reasons"].append({"code": code, "source": source})
    def finish():
        closed = datetime.now(timezone.utc)
        receipt["closedAt"] = closed.isoformat()
        if (isinstance(deadline_at, datetime) and deadline_at.tzinfo is not None
                and deadline_at.utcoffset() is not None and (closed >= deadline_at or closed < opened)):
            reason("closing_clock_or_deadline_invalid", "closing")
            receipt["complete"] = receipt["namespaceComplete"] = receipt["hostComplete"] = False
            receipt["ownersComplete"] = False
            receipt["configmapsComplete"] = False
            for binding in receipt["targetBindings"] or ():
                binding.update(existence="unknown", identity_matches=None,
                    configuration_matches=None, image_matches=None, node_uid=None, backing_id=None)
        if receipt["complete"]:
            receipt["status"] = "complete"
        elif any(s.get("evidenceRef") for s in receipt["sources"]):
            receipt["status"] = "partial"
        receipt["evidenceRef"] = digest(receipt)
        return receipt
    if (not isinstance(deadline_at, datetime) or deadline_at.tzinfo is None
            or deadline_at.utcoffset() is None or opened >= deadline_at):
        reason("invalid_or_expired_deadline", "commissioning")
        return finish()
    policy, driver = inventory.policy, inventory.driver
    if type(policy) is not InfrastructurePolicy:
        reason("commissioned_policy_not_configured", "commissioning")
        return finish()
    if (getattr(driver, "namespace", None) != inventory.namespace or not isinstance(getattr(driver, "context", None), str)
            or not driver.context or not callable(getattr(driver, "_read_kubectl", None))):
        reason("commissioned_driver_scope_unavailable", "commissioning")
        return finish()
    receipt["scope"] = {"context": driver.context, "namespace": inventory.namespace,
        "namespaceUid": policy.namespace_uid, "clusterUid": policy.cluster_uid,
        "networkScope": policy.network_scope, "policyManifestDigest": policy.manifest_digest}
    receipt["commissionedTargets"] = [{**dict(row), "checks": list(row["checks"])} for row in policy.targets]
    rounds = {"opening": {}, "closing": {}}
    list_commands = {}
    list_projectors = {}
    if preceding is not None:
        try:
            preceding = inventory._validated_preceding(preceding, deadline_at=deadline_at,
                include_owners=include_owners, include_configmaps=include_configmaps)
            versions = {s['scope']:s['resourceVersion'] for s in preceding['sources']
                if s.get('complete') is True and s.get('phase') in {'closing','watch-fence'}}
            prior = dict(nodes=preceding['nodes'], namespacePods=preceding['pods'])
            prior.update({'hostPods:'+key:rows for key,rows in preceding['hostPods'].items()})
            if include_owners:prior.update(preceding['controllers'])
            if include_configmaps:prior['configmaps']=preceding['configmaps']
            for key,items in prior.items():
                version=versions[key]
                if type(items) is not list or type(version) is not str or not version:
                    raise ValueError('Incomplete preceding list')
                rounds['opening'][key]=dict(resource_version=version,items=items)
            receipt['continuityFrom']=preceding['evidenceRef']
        except (ValueError,KeyError,TypeError):
            reason('preceding_census_unavailable','continuity')
            return finish()
    def read(phase, key, command, project):
        began = datetime.now(timezone.utc)
        source = {"phase": phase, "scope": key, "readStartedAt": began.isoformat(),
                  "readCompletedAt": None, "resourceVersion": None, "evidenceRef": None,
                  "complete": False}
        receipt["sources"].append(source)
        try:
            if began >= deadline_at or began < opened:
                raise TimeoutError()
            raw = timed_source('physical.inventory.'+phase+'.'+timing_key(key),
                driver._read_kubectl, *command, timeout=(deadline_at - began).total_seconds())
            ended = datetime.now(timezone.utc)
            if ended >= deadline_at or ended < began:
                raise TimeoutError()
            projected = project(raw)
            rounds[phase][key] = projected
            if '--chunk-size=0' in command:
                list_commands[key] = command
                list_projectors[key] = project
            source.update(complete=True, resourceVersion=projected["resource_version"],
                          evidenceRef=digest(projected))
        except TimeoutError:
            reason("read_deadline_expired", key + ":" + phase)
        except ValueError as exc:
            allowed = {"incomplete_or_foreign_object_identity", "missing_pod_namespace", "invalid_pod_shape",
                "foreign_backing_pod", "invalid_container_list", "invalid_container_status_list",
                "foreign_node_namespace", "invalid_controller_replicas", "invalid_list_kind", "incomplete_list_metadata",
                "paginated_list_not_complete", "duplicate_list_identity", "foreign_namespace_or_cluster"}
            reason(str(exc) if str(exc) in allowed else "read_or_shape_unavailable", key + ":" + phase)
        except (EvidenceConflict, EvidenceIntegrityFault):
            raise
        except (TypeError, KeyError, AttributeError, OSError, NativeEvidenceUnavailable):
            # Never publish exception messages: transport/config errors may contain secrets.
            reason("read_or_shape_unavailable", key + ":" + phase)
        except Exception:
            reason("read_transport_unavailable", key + ":" + phase)
        finally:
            source["readCompletedAt"] = datetime.now(timezone.utc).isoformat()
    def namespace_record(raw, name, uid):
        row = _census_metadata(raw)
        if row["name"] != name or row["uid"] != uid or row["namespace"] is not None:
            raise ValueError("foreign_namespace_or_cluster")
        return row
    def read_batch(phase,requests):
        if inventory.read_concurrency==1:
            for key,command,project in requests:read(phase,key,command,project)
        else:
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=inventory.read_concurrency) as pool:
                futures=[pool.submit(read,phase,key,command,project) for key,command,project in requests]
                for future in futures:future.result()
    backing_nodes = {}
    for phase in ("opening", "closing"):
        boundaries = [
            ("cluster", ("get", "namespace", "kube-system", "-o", "json"),
             lambda raw: namespace_record(raw, "kube-system", policy.cluster_uid)),
            ("namespace", ("get", "namespace", inventory.namespace, "-o", "json"),
             lambda raw: namespace_record(raw, inventory.namespace, policy.namespace_uid)),
            ("nodes", ("get", "nodes", "--chunk-size=0", "-o", "json"),
             lambda raw: _census_list(raw, "Node", _census_node)),
            ("namespacePods", ("get", "pods", "--chunk-size=0", "-o", "json"),
             lambda raw: _census_list(raw, "Pod", lambda pod: _census_pod(pod, namespace=inventory.namespace)))]
        if include_owners:
            for plural, kind in (("deployments", "Deployment"), ("statefulsets", "StatefulSet"),
                                 ("replicasets", "ReplicaSet")):
                boundaries.append((plural, ("get", plural, "--chunk-size=0", "-o", "json"),
                    lambda raw, kind=kind: _census_list(raw, kind,
                        lambda value: _census_controller(value, inventory.namespace))))
        if include_configmaps:
            boundaries.append(("configmaps", ("get", "configmaps", "--chunk-size=0", "-o", "json"),
                lambda raw: _census_list(raw, "ConfigMap", lambda value: _census_configmap(value, inventory.namespace))))
        for key,command,project in boundaries:
            if '--chunk-size=0' in command:
                list_commands[key],list_projectors[key]=command,project
        if phase == "opening":
            read_batch(phase,boundaries if preceding is None else boundaries[:2])
            node_rows = rounds[phase].get("nodes", {}).get("items", [])
            for backing in policy.backing:
                found = [node for node in node_rows if node["uid"] == backing["backing_uid"]]
                if (len(found) != 1 or not found[0]["boot_id"]
                        or not re.fullmatch(r"[a-z0-9][a-z0-9.-]*", found[0]["name"])):
                    reason("commissioned_backing_identity_unavailable", backing["backing_id"])
                else:
                    backing_nodes[backing["backing_id"]] = found[0]
        for backing_id, node in backing_nodes.items():
            key='hostPods:'+backing_id
            command=("get", "pods", "--all-namespaces", "--field-selector", "spec.nodeName=" + node["name"],
                     "--chunk-size=0", "-o", "json")
            project=lambda raw, name=node["name"]: _census_list(raw, "Pod", lambda pod: _census_pod(pod, node_name=name))
            list_commands[key],list_projectors[key]=command,project
            if preceding is None or phase == 'closing':
                read(phase,key,command,project)
        if phase == "closing":
            read_batch(phase,list(reversed(boundaries)))
    stable = {}
    # Independent read-only watches share the original deadline. None can
    # extend the budget or turn an empty/truncated watch into absence proof.
    watch = getattr(driver, 'read_list_fence', None)
    pending = {}
    watch_fields = {}
    def facts(items):
        return [_census_row_facts(row) for row in items]
    if callable(watch):
        from concurrent.futures import ThreadPoolExecutor
        from backend.onprem.runtime.ue.kubernetes import run_reserved_inventory_watch
        watch_workers = min(4, inventory.read_concurrency)
        if inventory.read_concurrency >= 6 and 4 < len(list_commands) <= 6:
            watch_workers = len(list_commands)
        with ThreadPoolExecutor(max_workers=watch_workers) as pool:
            for key,command in list_commands.items():
                before,after=rounds['opening'].get(key),rounds['closing'].get(key)
                remaining=(deadline_at-datetime.now(timezone.utc)).total_seconds()
                if (before is not None and after is not None and before != after
                        and facts(before['items'])==facts(after['items']) and remaining>1):
                    watch_fields[key] = set()
                    def equivalent(obj,prior=before,project=list_projectors[key],
                                   changed=watch_fields[key]):
                        if type(obj) is not dict or not obj.get('kind'):
                            return False
                        projected=project(dict(kind=obj['kind']+'List',metadata=obj.get('metadata'),items=[obj]))
                        value=facts(projected['items'])
                        if len(value) == 1 and value[0] not in facts(prior['items']):
                            matching = [row for row in prior['items'] if row['uid'] == value[0]['uid']]
                            changed.update(_changed_census_fields(matching, projected['items']))
                        return len(value)==1 and value[0] in facts(prior['items'])
                    def read_watch(command=command,before=before,after=after,equivalent=equivalent):
                        remaining=(deadline_at-datetime.now(timezone.utc)).total_seconds()
                        if remaining<=1:
                            raise TimeoutError('Original census deadline expired before watch entry')
                        return watch(command,before['resource_version'],after['resource_version'],
                            timeout=remaining,accept_modified=equivalent)
                    stage = 'physical.inventory.watch.' + timing_key(key)
                    if watch_workers > 4 and len(pending) >= 4:
                        pending[key] = pool.submit(timed_source, stage, run_reserved_inventory_watch, read_watch)
                    else:
                        pending[key] = pool.submit(timed_source, stage, read_watch)
            for key,future in pending.items():
                try:
                    proof=future.result()
                    before,after=rounds['opening'][key],rounds['closing'][key]
                    closed=list_projectors[key](proof['closingList'])
                    valid=(type(proof) is dict and proof.get('complete') is True and proof.get('changed') is False
                        and proof.get('openingVersion')==before['resource_version']
                        and proof.get('requestedClosingVersion')==after['resource_version']
                        and proof.get('closingVersion')==closed['resource_version']
                        and facts(closed['items'])==facts(before['items'])
                        and datetime.now(timezone.utc)<deadline_at)
                    if valid:
                        stable[key]=True
                        rounds['closing'][key]=closed
                        safe_proof={k:v for k,v in proof.items() if k!='closingList'}
                        safe_proof['closingProjection']=digest(closed)
                        receipt['sources'].append(dict(phase='watch-fence',scope=key,complete=True,
                            resourceVersion=closed['resource_version'],evidenceRef=digest(safe_proof)))
                    else:
                        reason('watch_fence_unavailable',key)
                except Exception:
                    reason('watch_fence_unavailable',key)
    for key in set(rounds["opening"]) | set(rounds["closing"]):
        before, after = rounds["opening"].get(key), rounds["closing"].get(key)
        stable[key] = stable.get(key,False) or (before is not None and before == after)
        if not stable[key]:
            reason("closing_fence_changed_or_missing", key)
            if key == 'nodes':
                changed = (set(_changed_census_fields(before['items'], after['items']))
                           if before is not None and after is not None else set())
                changed.update(watch_fields.get(key, ()))
                logging.getLogger(__name__).warning(
                    "Node census fence incomplete observationId=%s openingVersion=%r closingVersion=%r "
                    "elapsedSeconds=%.3f changedFields=%s",
                    inherited_timing[0] if inherited_timing is not None else None,
                    before['resource_version'] if before is not None else None,
                    after['resource_version'] if after is not None else None,
                    (datetime.now(timezone.utc) - opened).total_seconds(), sorted(changed),
                )
    identity_fence = stable.get("cluster", False) and stable.get("namespace", False)
    receipt["namespaceComplete"] = bool(identity_fence and stable.get("namespacePods"))
    receipt["hostComplete"] = bool(identity_fence and stable.get("nodes")
        and len(backing_nodes) == len(policy.backing)
        and all(stable.get("hostPods:" + b["backing_id"]) for b in policy.backing))
    closing = rounds["closing"]
    receipt["pods"] = closing.get("namespacePods", {}).get("items")
    receipt["nodes"] = closing.get("nodes", {}).get("items")
    receipt["hostPods"] = {b["backing_id"]: closing.get("hostPods:" + b["backing_id"], {}).get("items")
                           for b in policy.backing}
    if include_owners:
        owner_keys = ("deployments", "statefulsets", "replicasets")
        receipt["ownersComplete"] = bool(identity_fence and all(stable.get(k) for k in owner_keys))
        receipt["controllers"] = {k: closing.get(k, {}).get("items") for k in owner_keys}
    if include_configmaps:
        receipt["configmapsComplete"] = bool(identity_fence and stable.get("configmaps"))
        receipt["configmaps"] = closing.get("configmaps", {}).get("items")
    if receipt["hostComplete"] and receipt["namespaceComplete"]:
        for backing_id, node in backing_nodes.items():
            namespace_members = [p for p in receipt["pods"] if p["node_name"] == node["name"]]
            host_members = [p for p in receipt["hostPods"][backing_id] if p["namespace"] == inventory.namespace]
            if namespace_members != host_members:
                reason("cross_scope_membership_conflict", "hostPods:" + backing_id)
                receipt["hostComplete"] = False
    receipt["complete"] = bool(receipt["namespaceComplete"] and receipt["hostComplete"]
                               and (not include_owners or receipt["ownersComplete"])
                               and (not include_configmaps or receipt["configmapsComplete"]))
    receipt["targetBindings"] = inventory._census_target_bindings(receipt, backing_nodes)
    receipt["observedAt"] = opened.isoformat() if any(s["complete"] for s in receipt["sources"]) else None
    return finish()


def _census_target_bindings(inventory, receipt, backing_nodes):
    """Policy fields are explicit mappings; no role/site inference from Pod names."""
    pods = {(p["namespace"], p["name"]): p for p in receipt["pods"] or ()}
    node_by_name = {node["name"]: (backing_id, node) for backing_id, node in backing_nodes.items()}
    result = []
    for target in receipt["commissionedTargets"]:
        pod = pods.get((target["namespace"], target["name"]))
        same_uid = pod is not None and pod["uid"] == target["native_uid"]
        backing_id, node = node_by_name.get(pod["node_name"] if pod else None, (None, None))
        trusted_scope = (receipt["namespaceComplete"] and target["namespace"] == inventory.namespace
                         and target["kind"] in {"core", "upf", "gnb", "receiver"}
                         and not (target.get('binding_mode') == 'commissioned-deployment-owners/v1'
                                  and any(target[k] is None for k in ('name', 'native_uid', 'image_digest', 'configuration_digest'))))
        result.append({"resource_id": target["resource_id"],
            "existence": ("present" if same_uid else "absent" if pod is None else "unknown") if trusted_scope else "unknown",
            "observed_pod_uid": pod["uid"] if pod else None,
            "identity_matches": same_uid if trusted_scope else None,
            "configuration_matches": pod["configuration_digest"] == target["configuration_digest"] if same_uid and trusted_scope else None,
            "image_matches": pod["image_digest"] == target["image_digest"] if same_uid and trusted_scope and pod["image_digest"] else None,
            "node_uid": node["uid"] if node and receipt["hostComplete"] else None,
            "backing_id": backing_id if receipt["hostComplete"] else None})
    return result
