from backend.onprem.core.errors import EvidenceUnavailable
from datetime import datetime, timezone
from backend.onprem.domain.capacity.pod_requests import pod_spec_requests
from copy import deepcopy
from backend.onprem.domain.intents.allocation_ports import (
    DeploymentCapacityReceipt,
    BootstrapDeploymentCapacityReceipt,
)
from backend.onprem.domain.intents.allocations import AllocationConflict


class CityDeploymentExecutor:
    """Create-only native executor using the existing shared capacity authority.

    Composition supplies a complete census source and the SAME writer fence
    used by every commissioned mutator. Missing ports fail closed. No desired
    resource is patched over an existing object; uncertain sends are read back,
    never replayed. Object existence commits capacity, not NF service readiness.
    """
    def __init__(self, repository, *, context, namespace, capacity_reader,
                 writer_fence, final_guard, artifact_admission, runner=None, native_dispatcher=None,
                 pre_admission_guard=None, removal_guard=None, config_revision_guard=None,
                 readiness_revision_guard=None):
        import subprocess
        if (not context or not namespace or not all(callable(p) for p in
                (capacity_reader, writer_fence, final_guard, artifact_admission))):
            raise AllocationConflict('deployment native ports not commissioned')
        if native_dispatcher is not None and not callable(getattr(native_dispatcher, 'create', None)):
            raise AllocationConflict('deployment native dispatcher not commissioned')
        self.repository = repository
        self.context, self.namespace = context, namespace
        self.capacity_reader, self.writer_fence = capacity_reader, writer_fence
        self.final_guard, self.artifact_admission = final_guard, artifact_admission
        self.runner = runner or subprocess.run
        self.native_dispatcher = native_dispatcher
        if pre_admission_guard is not None and not callable(pre_admission_guard):
            raise AllocationConflict('deployment admission authority port invalid')
        self.pre_admission_guard = pre_admission_guard
        if removal_guard is not None and not callable(removal_guard):
            raise AllocationConflict('deployment removal authority port invalid')
        self.removal_guard = removal_guard
        self.config_revision_guard = config_revision_guard
        self.readiness_revision_guard = readiness_revision_guard

    def _command(self, args, *, deadline_at, document=None):
        import json
        args=list(args)
        if args and args[0]=='get':
            # kubectl does not resolve this CRD's CamelCase Kind as a resource
            # alias. Use its exact API group for both single and named-batch GETs.
            resource='network-attachment-definitions.k8s.cni.cncf.io'
            args=[resource if arg=='NetworkAttachmentDefinition' else
                  resource+'/'+arg.split('/',1)[1] if arg.startswith('NetworkAttachmentDefinition/') else arg
                  for arg in args]
        remaining = (deadline_at - datetime.now(timezone.utc)).total_seconds()
        if remaining <= 0:
            raise EvidenceUnavailable('deployment deadline expired')
        runner = self.runner
        if args and args[0] == 'get' and document is None:
            from backend.onprem.runtime.ue.kubernetes import native_read
            runner = lambda *a, **kw: native_read(self.runner, *a, **kw)
        result = runner(['kubectl', '--context', self.context, '--namespace', self.namespace,
            '--request-timeout=' + str(max(1, int(remaining))) + 's', *args],
            input=None if document is None else json.dumps(document, sort_keys=True),
            text=True, capture_output=True, timeout=remaining, check=False)
        if result.returncode:
            # Do not expose kubectl body/stderr: a manifest may contain secrets.
            if args and args[0] == 'get':
                raise EvidenceUnavailable('deployment native read unavailable')
            raise AllocationConflict('deployment native call failed; outcome requires readback')
        return json.loads(result.stdout or '{}')

    @staticmethod
    def _subset(expected, actual):
        if isinstance(expected, dict):
            return isinstance(actual, dict) and all(k in actual and CityDeploymentExecutor._subset(v, actual[k])
                                                   for k, v in expected.items())
        if isinstance(expected, list):
            return (isinstance(actual, list) and len(expected) == len(actual)
                    and all(CityDeploymentExecutor._subset(a, b) for a, b in zip(expected, actual)))
        return type(expected) is type(actual) and expected == actual

    _pod_amount = staticmethod(pod_spec_requests)

    @classmethod
    def matches_pod_spec(cls, expected, actual, *, admitted=False):
        from backend.onprem.domain.intents.pod_spec import matches_pod_spec_leaves, pod_spec_without_admitted_token
        from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
        if not isinstance(expected, dict) or not isinstance(actual, dict):
            return False
        # These observed Kubernetes omitempty fields have no value when null
        # or an empty list. Restore only missing exact paths in a comparison
        # view; nonempty intent/native values and original receipts stay exact.
        actual = deepcopy(actual)
        for parent, fields, empty in (
                ('affinity', ('nodeAffinity', 'podAffinity'), None),
                ('securityContext', ('supplementalGroups', 'sysctls'), [])):
            declared = expected.get(parent)
            if not isinstance(declared, dict):
                continue
            target = actual.setdefault(parent, {})
            if isinstance(target, dict):
                for field in fields:
                    if field in declared and declared[field] == empty and field not in target:
                        target[field] = deepcopy(empty)
        for group in ('containers', 'initContainers', 'ephemeralContainers'):
            left, right = expected.get(group, []), actual.get(group, [])
            if not isinstance(left, list) or not isinstance(right, list):
                continue
            for declared, target in zip(left, right):
                if not isinstance(declared, dict) or not isinstance(target, dict):
                    continue
                mounts, native_mounts = declared.get('volumeMounts', []), target.get('volumeMounts', [])
                if not isinstance(mounts, list) or not isinstance(native_mounts, list):
                    continue
                for mount, native_mount in zip(mounts, native_mounts):
                    if (isinstance(mount, dict) and isinstance(native_mount, dict)
                            and 'subPath' in mount and mount['subPath'] is None and 'subPath' not in native_mount):
                        native_mount['subPath'] = None
        # Private registry credentials are not part of this deployment model.
        # Empty historical/API fields still compare as omitted; a real secret
        # reference cannot be admitted through native readback.
        if expected.get('imagePullSecrets') or actual.get('imagePullSecrets'):
            return False
        for field in ('imagePullSecrets', 'tolerations'):
            if field in actual and not isinstance(actual[field], list):
                return False
        optional = {'imagePullSecrets', 'tolerations'}
        def matches(candidate):
            return (cls._subset({k: v for k, v in expected.items() if k not in optional}, candidate)
                and matches_pod_spec_leaves(
                    spec_leaf_digests({k: v for k, v in expected.items() if k in optional}),
                    spec_leaf_digests({k: v for k, v in candidate.items() if k in optional}),
                    admitted=admitted))
        if matches(actual):
            return True
        comparison = pod_spec_without_admitted_token(actual) if admitted else None
        return comparison is not None and matches(comparison)

    @classmethod
    def matches_template(cls, expected, actual):
        if not isinstance(expected, dict) or not isinstance(actual, dict):
            return False
        return (cls.matches_pod_spec(expected.get('spec'), actual.get('spec'))
                and cls._subset({k: v for k, v in expected.items() if k != 'spec'}, actual))

    @classmethod
    def matches_native(cls, expected, actual):
        """Match immutable intent, allowing only known API serialization defaults."""
        kind = expected.get('kind')
        if kind in {'Pod', 'Deployment', 'StatefulSet'}:
            if not isinstance(actual, dict) or not isinstance(actual.get('spec'), dict):
                return False
            outer = deepcopy(expected)
            if kind == 'Pod':
                spec = outer.pop('spec')
                # The API omits empty ObjectMeta annotations before CNI
                # publishes its network status on a newly scheduled Pod.
                if (outer.get('metadata', {}).get('annotations') == {}
                        and 'annotations' not in actual.get('metadata', {})):
                    outer['metadata'].pop('annotations')
                return (cls.matches_pod_spec(spec, actual['spec'], admitted=True)
                        and cls._subset(outer, actual))
            template = outer['spec'].pop('template')
            return (cls.matches_template(template, actual['spec'].get('template'))
                    and cls._subset(outer, actual))
        comparison = actual
        if (expected.get('kind') == 'Service' and expected.get('spec', {}).get('type') == 'ClusterIP'
                and actual.get('spec', {}).get('type') == 'ClusterIP'):
            # The API omits an unallocated nodePort rendered as YAML null.
            # Keep the raw native receipt/hash; allocated ports still mismatch.
            comparison = deepcopy(actual)
            for port in comparison.get('spec', {}).get('ports', []):
                if isinstance(port, dict):
                    port.setdefault('nodePort', None)
        if (kind == 'Service' and expected.get('metadata', {}).get('annotations') == {}
                and 'annotations' not in comparison.get('metadata', {})):
            comparison = deepcopy(comparison)
            comparison['metadata']['annotations'] = {}
        return cls._subset(expected, comparison)

    @classmethod
    def _envelope(cls, manifest):
        kind = manifest.get('kind')
        if ((kind == 'Secret' and manifest.get('type') in
             {'kubernetes.io/dockerconfigjson', 'kubernetes.io/dockercfg'})
                or kind == 'ServiceAccount' and manifest.get('imagePullSecrets')):
            raise AllocationConflict('private registry credentials are unsupported')
        if kind in {'ConfigMap', 'Service', 'NetworkAttachmentDefinition', 'Secret',
                    'PersistentVolumeClaim', 'ServiceAccount', 'Role', 'RoleBinding',
                    'PodDisruptionBudget', 'NetworkPolicy'}:
            return None, 0, 0
        if kind == 'Pod':
            spec, count = manifest['spec'], 1
        elif kind in {'Deployment', 'StatefulSet'}:
            spec = manifest['spec']['template']['spec']
            count = manifest['spec'].get('replicas')
            if type(count) is not int or count < 1:
                raise AllocationConflict('explicit positive deployment replicas required')
            # CREATE has no old ReplicaSet and cannot overlap a rolling update.
            # This executor never patches/scales an existing controller. A future
            # update actuator must separately reserve its maxSurge envelope.
        else:
            raise AllocationConflict('unsupported deployment object kind')
        if spec.get('imagePullSecrets'):
            raise AllocationConflict('private registry credentials are unsupported')
        amount = cls._pod_amount(spec)
        return spec, amount.cpu_millicores * count, amount.memory_bytes * count

    def execute(self, *, claim_id, owner_kind, owner_ref, operation_id, site_id,
                manifest, deadline_at):
        from hashlib import sha256
        import json
        manifest = deepcopy(manifest)
        if manifest.get('metadata', {}).get('namespace') != self.namespace:
            raise AllocationConflict('deployment namespace differs')
        name = manifest.get('metadata', {}).get('name')
        if not name or 'generateName' in manifest['metadata']:
            raise AllocationConflict('exact deployment object name required')
        kind = manifest.get('kind')
        api_versions = {'Pod': 'v1', 'Deployment': 'apps/v1', 'StatefulSet': 'apps/v1',
                        'ConfigMap': 'v1', 'Service': 'v1',
                        'Secret': 'v1', 'PersistentVolumeClaim': 'v1', 'ServiceAccount': 'v1',
                        'Role': 'rbac.authorization.k8s.io/v1', 'RoleBinding': 'rbac.authorization.k8s.io/v1',
                        'PodDisruptionBudget': 'policy/v1', 'NetworkPolicy': 'networking.k8s.io/v1',
                        'NetworkAttachmentDefinition': 'k8s.cni.cncf.io/v1'}
        if manifest.get('apiVersion') != api_versions.get(kind):
            raise AllocationConflict('unsupported deployment API identity')
        spec, cpu, memory = self._envelope(manifest)
        # Immutable ownership is installed before hashing and native dispatch.
        labels = manifest['metadata'].setdefault('labels', {})
        ownership = {'cityverse.io/deployment-claim': claim_id,
                     'cityverse.io/deployment-owner': owner_kind}
        if any(k in labels and labels[k] != v for k, v in ownership.items()):
            raise AllocationConflict('deployment ownership label conflict')
        labels.update(ownership)
        if kind in {'Deployment', 'StatefulSet'}:
            template_labels = manifest['spec']['template'].setdefault('metadata', {}).setdefault('labels', {})
            if any(k in template_labels and template_labels[k] != v for k, v in ownership.items()):
                raise AllocationConflict('deployment template ownership conflict')
            template_labels.update(ownership)
        request_digest = 'sha256:' + sha256(json.dumps(manifest, sort_keys=True,
            separators=(',', ':'), allow_nan=False).encode()).hexdigest()
        with self.writer_fence():
            if self.pre_admission_guard is not None:
                self.pre_admission_guard(dict(id=claim_id, owner_kind=owner_kind, owner_ref=owner_ref,
                    operation_id=operation_id, site_id=site_id,
                    target_key=self.context + '/' + self.namespace + '/' + kind + '/' + name,
                    payload=dict(request=dict(manifest=manifest, request_digest=request_digest))))
            old = self.repository.deployment_claim(claim_id)
            if old is not None:
                request = old['payload']['request']
                if (request['request_digest'] != request_digest or old['owner_ref'] != owner_ref
                        or old['owner_kind'] != owner_kind or old['operation_id'] != operation_id
                        or old['site_id'] != site_id or old['target_key'] !=
                        self.context + '/' + self.namespace + '/' + kind + '/' + name):
                    raise AllocationConflict('deployment replay authority differs')
                if old['status'] in {'dispatch_unknown', 'committed'}:
                    current_operation = getattr(self.capacity_reader, 'current_operation', None)
                    if callable(current_operation) and current_operation() is not None:
                        current = self.capacity_reader(deadline_at=deadline_at)
                        if type(current) is not BootstrapDeploymentCapacityReceipt:
                            raise AllocationConflict('Current bootstrap reconciliation capacity required')
                        return self.reconcile(claim_id, deadline_at=deadline_at, current_capacity=current)
                    return self.reconcile(claim_id, deadline_at=deadline_at)
                if old['status'] != 'held':
                    raise AllocationConflict('deployment claim is terminal')
            reader = self.capacity_reader
            if old is None and owner_kind == 'bootstrap':
                # A missing watch fence may be re-observed while the writer
                # is still held, before creating this deployment claim.
                reader = getattr(reader, 'unclaimed_capacity', reader)
            capacity = reader(deadline_at=deadline_at)
            if type(capacity) not in (DeploymentCapacityReceipt, BootstrapDeploymentCapacityReceipt):
                raise AllocationConflict('complete typed deployment census required')
            if type(capacity) is BootstrapDeploymentCapacityReceipt:
                capacity.assert_create_current(operation_id=operation_id, owner_kind=owner_kind, owner_ref=owner_ref)
                capacity.close_cut(operation_id=operation_id, owner_kind=owner_kind, owner_ref=owner_ref)
            node = self._command(['get', 'node', capacity.node_name, '-o', 'json'], deadline_at=deadline_at)
            if node.get('metadata', {}).get('uid') != capacity.node_uid:
                raise AllocationConflict('deployment node incarnation changed')
            if spec is not None:
                hostname = node.get('metadata', {}).get('labels', {}).get('kubernetes.io/hostname')
                if (spec.get('nodeName') != capacity.node_name and
                        not (spec.get('nodeName') is None and hostname
                             and spec.get('nodeSelector', {}).get('kubernetes.io/hostname') == hostname)):
                    raise AllocationConflict('deployment virtual site physical placement differs')
                for container in spec['containers'] + spec.get('initContainers', []):
                    self.artifact_admission(container['image'])
            row = self.repository.admit_deployment(claim_id=claim_id, owner_kind=owner_kind,
                owner_ref=owner_ref, operation_id=operation_id,
                target_key=self.context + '/' + self.namespace + '/' + kind + '/' + name,
                site_id=site_id, cpu_millicores=cpu, memory_bytes=memory,
                request_digest=request_digest, manifest=manifest, capacity=capacity)
            node = self._command(['get', 'node', capacity.node_name, '-o', 'json'], deadline_at=deadline_at)
            if node.get('metadata', {}).get('uid') != capacity.node_uid:
                raise AllocationConflict('deployment node incarnation changed')
            existing = self._command(['get', kind, name, '--ignore-not-found', '-o', 'json'], deadline_at=deadline_at)
            if existing:
                raise AllocationConflict('deployment target already exists without dispatched claim')
            self.final_guard(row)
            if type(capacity) is BootstrapDeploymentCapacityReceipt:
                capacity.close_cut(operation_id=operation_id, owner_kind=owner_kind, owner_ref=owner_ref, claim=row)
                self.repository.claim_deployment_dispatch(claim_id, row['revision'], current_capacity=capacity)
            else:
                self.repository.claim_deployment_dispatch(claim_id, row['revision'])
            if type(capacity) is BootstrapDeploymentCapacityReceipt:
                capacity.assert_create_current(operation_id=operation_id, owner_kind=owner_kind, owner_ref=owner_ref)
            expected_uid = None
            if self.native_dispatcher is None:
                created = self._command(['create', '-f', '-', '-o', 'json'], document=manifest, deadline_at=deadline_at)
                if owner_kind == 'allocation' and kind == 'Pod' and 'nodeName' not in spec:
                    # CREATE accepts a Pod before the scheduler assigns its
                    # admitted node. Re-read that one UID without another send.
                    import time
                    expected_uid = created.get('metadata', {}).get('uid')
                    if not expected_uid or not self.matches_native(manifest, created):
                        raise AllocationConflict('application Pod acknowledgement identity differs')
                    while not created['spec'].get('nodeName'):
                        remaining = (deadline_at - datetime.now(timezone.utc)).total_seconds()
                        if remaining <= 0:
                            raise AllocationConflict('application Pod scheduling deadline expired')
                        time.sleep(min(.3, remaining))
                        created = self._command(['get', 'Pod', name, '-o', 'json'], deadline_at=deadline_at)
                        if (created.get('metadata', {}).get('uid') != expected_uid
                                or created['metadata'].get('deletionTimestamp')
                                or not self.matches_native(manifest, created)):
                            raise AllocationConflict('application Pod identity changed before scheduling')
            else:
                # Concrete resident adapters retain their native mutation guard.
                # Hold the same host fence across both journals and the send.
                # Dispatcher output is never native readback evidence.
                self.native_dispatcher.create(deepcopy(manifest), deadline_at=deadline_at)
            return self.reconcile(claim_id, deadline_at=deadline_at, expected_uid=expected_uid,
                current_capacity=capacity if type(capacity) is BootstrapDeploymentCapacityReceipt else None)

    def revise_config(self, *, revision_id, claim_id, plan_id, before_manifest,
                      desired_manifest, expected_uid, expected_resource_version, deadline_at):
        """Revise only an explicitly commissioned configuration plan.

        Intent and the single-send claim commit before native I/O. An interrupted
        PATCH is never retried, including when readback still shows old content.
        """
        from hashlib import sha256
        import json
        encode = lambda value: json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)
        with self.writer_fence():
            claim = self.repository.deployment_claim(claim_id)
            request = dict(plan_id=plan_id, before_manifest=deepcopy(before_manifest),
                desired_manifest=deepcopy(desired_manifest), expected_uid=expected_uid,
                expected_resource_version=expected_resource_version,
                claim_digest='sha256:' + sha256(encode(claim).encode()).hexdigest())
            from backend.onprem.domain.intents.config_revision import gnb_readiness_revision
            readiness = gnb_readiness_revision(before_manifest, desired_manifest)
            from backend.onprem.domain.intents.config_revision import adopted_config_revision
            adopted = adopted_config_revision(before_manifest, desired_manifest)
            if readiness and not callable(self.readiness_revision_guard):
                raise AllocationConflict('readiness revision native quiescence guard required')
            kind = before_manifest.get('kind')
            if (kind != 'ConfigMap' and not (readiness or adopted) or self.namespace != 'free5gc-onprem'
                    or claim is None or claim['target_key'] != (
                    self.context + '/' + self.namespace + '/' + kind + '/' + before_manifest['metadata']['name'])):
                raise AllocationConflict('config revision context differs')
            if not callable(self.config_revision_guard):
                raise AllocationConflict('config revision explicit plan not configured')
            self.config_revision_guard(deepcopy(request))
            if readiness:
                self.readiness_revision_guard(deepcopy(request), deadline_at=deadline_at)
            if deadline_at.tzinfo is None or datetime.now(timezone.utc) >= deadline_at:
                raise AllocationConflict('config revision deadline expired')
            row = self.repository.reserve_config_revision(revision_id=revision_id, claim_id=claim_id, request=request)
            if row['status'] != 'held':
                return self._reconcile_config_revision_locked(revision_id, deadline_at=deadline_at)
            actual = self._command(['get', kind, before_manifest['metadata']['name'], '-o', 'json'], deadline_at=deadline_at)
            meta = actual.get('metadata', {})
            if adopted:
                if (meta.get('uid') != expected_uid or meta.get('resourceVersion') != expected_resource_version
                        or meta.get('deletionTimestamp') or not self.matches_native(desired_manifest, actual)):
                    raise AllocationConflict('Native readback differs from the staged deployment')
                self.repository.claim_config_revision_dispatch(revision_id, row['revision'])
                return self._reconcile_config_revision_locked(revision_id, deadline_at=deadline_at)
            if (meta.get('uid') != expected_uid or meta.get('resourceVersion') != expected_resource_version or
                    meta.get('deletionTimestamp') or not self.matches_native(before_manifest, actual) or
                    kind == 'ConfigMap' and any(actual.get(k) != before_manifest.get(k) for k in ('data', 'binaryData'))):
                raise AllocationConflict('config revision UID resourceVersion or old content conflict')
            patch = [dict(op='test', path='/metadata/uid', value=expected_uid),
                     dict(op='test', path='/metadata/resourceVersion', value=expected_resource_version)]
            if readiness:
                containers = actual['spec']['template']['spec']['containers']
                positions = [i for i,c in enumerate(containers) if c.get('name') == before_manifest['metadata']['name']]
                if len(positions) != 1:
                    raise AllocationConflict('readiness revision container differs')
                index = positions[0]
                desired_container = next(c for c in desired_manifest['spec']['template']['spec']['containers']
                    if c['name'] == before_manifest['metadata']['name'])
                path = '/spec/template/spec/containers/'+str(index)+'/readinessProbe'
                patch.extend([dict(op='test', path=path, value=containers[index]['readinessProbe']),
                    dict(op='add', path=path, value=desired_container['readinessProbe'])])
                if 'strategy' in actual['spec']:
                    patch.append(dict(op='test', path='/spec/strategy', value=actual['spec']['strategy']))
                patch.append(dict(op='add', path='/spec/strategy', value={'type':'Recreate'}))
            for key in (() if readiness else ('data', 'binaryData')):
                if key in actual:
                    patch.append(dict(op='test', path='/'+key, value=actual[key]))
                if key in desired_manifest:
                    patch.append(dict(op='add', path='/'+key, value=desired_manifest[key]))
                elif key in actual:
                    patch.append(dict(op='remove', path='/'+key))
            self.config_revision_guard(deepcopy(request))
            if readiness:
                self.readiness_revision_guard(deepcopy(request), deadline_at=deadline_at)
            if datetime.now(timezone.utc) >= deadline_at:
                raise AllocationConflict('config revision deadline expired')
            self.repository.claim_config_revision_dispatch(revision_id, row['revision'])
            self._command(['patch', kind, before_manifest['metadata']['name'], '--type=json',
                           '-p', encode(patch), '-o', 'json'], deadline_at=deadline_at)
            return self._reconcile_config_revision_locked(revision_id, deadline_at=deadline_at)

    def reconcile_config_revision(self, revision_id, *, deadline_at):
        """Public recovery boundary: same fence/plan/deadline as initial send."""
        with self.writer_fence():
            return self._reconcile_config_revision_locked(revision_id, deadline_at=deadline_at)

    def _reconcile_config_revision_locked(self, revision_id, *, deadline_at):
        # Caller holds the fence through GET, final guard, and durable commit.
        # Keep the helper private to avoid requiring reentrant external fences.
        from hashlib import sha256
        import json
        row = self.repository.config_revision(revision_id)
        if row is None or row['status'] not in {'dispatch_unknown', 'committed'}:
            raise AllocationConflict('config revision not dispatched')
        request = row['payload']['request']
        if not callable(self.config_revision_guard):
            raise AllocationConflict('config revision explicit plan not configured')
        self.config_revision_guard(deepcopy(request))
        if deadline_at.tzinfo is None or datetime.now(timezone.utc) >= deadline_at:
            raise AllocationConflict('config revision deadline expired')
        desired = request['desired_manifest']
        from backend.onprem.domain.intents.config_revision import gnb_readiness_revision
        readiness = gnb_readiness_revision(request['before_manifest'], desired)
        kind = desired.get('kind')
        claim = self.repository.deployment_claim(row['claim_id'])
        from backend.onprem.domain.intents.config_revision import (
            adopted_config_revision,
            resident_manager_readback_revision,
        )
        if (kind != 'ConfigMap' and not (readiness or adopted_config_revision(request['before_manifest'], desired)) or
                claim['target_key'] != self.context+'/'+self.namespace+'/'+kind+'/'+desired['metadata']['name']):
            raise AllocationConflict('config revision readback scope differs')
        actual = self._command(['get', kind, desired['metadata']['name'], '-o', 'json'], deadline_at=deadline_at)
        meta = actual.get('metadata', {})
        if (meta.get('uid') != request['expected_uid'] or not meta.get('resourceVersion') or
                meta.get('deletionTimestamp') or not self.matches_native(desired, actual) or
                kind == 'ConfigMap' and any(actual.get(k) != desired.get(k) for k in ('data','binaryData'))):
            raise AllocationConflict('config revision readback unresolved')
        if resident_manager_readback_revision(request['before_manifest'], desired):
            image = next(c['image'] for c in desired['spec']['containers'] if c['name'] == 'traffic')
            statuses = [c for c in actual.get('status', {}).get('containerStatuses', [])
                        if c.get('name') == 'traffic']
            if (len(statuses) != 1 or not statuses[0].get('ready')
                    or 'running' not in statuses[0].get('state', {})
                    or not statuses[0].get('imageID', '').endswith('@' + image.rsplit('@', 1)[1])):
                raise AllocationConflict('Resident traffic-manager image is not running and ready')
        if readiness:
            if not callable(self.readiness_revision_guard):
                raise AllocationConflict('readiness revision native quiescence guard required')
            receipt = self.readback(row['claim_id'], deadline_at=deadline_at, revision_id=revision_id)
            if len(receipt.native_pods) != 1 or receipt.pod_uid != request['expected_uid']:
                raise AllocationConflict('readiness revision materialized Pod unavailable')
            meta = dict(uid=receipt.pod_uid, resourceVersion=receipt.pod_resource_version)
            maintenance = self.readiness_revision_guard(deepcopy(request), deadline_at=deadline_at)
        if not callable(self.config_revision_guard):
            raise AllocationConflict('config revision explicit plan not configured')
        self.config_revision_guard(deepcopy(request))
        if datetime.now(timezone.utc) >= deadline_at:
            raise AllocationConflict('config revision deadline expired before commit')
        def commit_guard():
            if not callable(self.config_revision_guard):
                raise AllocationConflict('config revision explicit plan not configured')
            self.config_revision_guard(deepcopy(request))
            if datetime.now(timezone.utc) >= deadline_at:
                raise AllocationConflict('config revision deadline expired in transaction')
        committed_receipt = dict(uid=meta['uid'],
            resource_version=meta['resourceVersion'], observed_at=datetime.now(timezone.utc).isoformat(),
            evidence_ref='sha256:'+sha256(json.dumps(actual, sort_keys=True).encode()).hexdigest())
        if readiness:
            committed_receipt['maintenance_evidence_ref'] = maintenance
        return self.repository.commit_config_revision(revision_id, committed_receipt,
            deadline_at=deadline_at, commit_guard=commit_guard)

    def reconcile(self, claim_id, *, deadline_at, expected_uid=None, current_capacity=None):
        # Config revisions never rewrite the immutable original CREATE receipt.
        row = self.repository.deployment_claim(claim_id)
        if row and self.repository.effective_deployment_manifest(claim_id) != row['payload']['request']['manifest']:
            self.readback(claim_id, deadline_at=deadline_at)
            return row
        receipt = self.readback(claim_id, deadline_at=deadline_at)
        if expected_uid is not None and receipt.pod_uid != expected_uid:
            raise AllocationConflict('deployment reconciliation native incarnation changed')
        if type(current_capacity) is BootstrapDeploymentCapacityReceipt:
            current_capacity.close_cut(operation_id=row['operation_id'],
                owner_kind=row['owner_kind'], owner_ref=row['owner_ref'], claim=row, native_readback=receipt)
            committed = self.repository.commit_deployment(receipt, current_capacity=current_capacity)
            # Advance the invocation's cut only after the real commit. The
            # exact committed child is fenced again, not an operation wildcard.
            current_capacity.close_cut(operation_id=row['operation_id'],
                owner_kind=row['owner_kind'], owner_ref=row['owner_ref'], claim=committed, native_readback=receipt)
            return committed
        return self.repository.commit_deployment(receipt)

    def wait_owned_pods_ready(self, claim_id, expected_uids, *, deadline_at):
        """Wait only for the exact Pod set from a verified controller readback."""
        import time
        from backend.onprem.runtime.sources.policy_candidates import _ready
        selector = 'cityverse.io/deployment-claim=' + claim_id
        while expected_uids:
            value = self._command(['get', 'pods', '-l', selector, '-o', 'json'], deadline_at=deadline_at)
            metadata, pods = value.get('metadata', {}), value.get('items')
            if (metadata.get('continue') or metadata.get('remainingItemCount', 0) not in (0, None)
                    or not isinstance(pods, list) or len(pods) != len(expected_uids)
                    or {p['metadata'].get('uid') for p in pods} != expected_uids
                    or any(p['metadata'].get('namespace') != self.namespace
                           or p['metadata'].get('labels', {}).get('cityverse.io/deployment-claim') != claim_id
                           or p['metadata'].get('deletionTimestamp')
                           or p.get('status', {}).get('phase') not in {'Running', 'Pending'} for p in pods)):
                raise AllocationConflict('Bootstrap readiness wait lost the original Pod set')
            remaining = (deadline_at - datetime.now(timezone.utc)).total_seconds()
            if remaining <= 0:
                break
            if all(_ready(p) for p in pods):
                return
            time.sleep(min(1, remaining))
        raise AllocationConflict('Bootstrap Pod readiness wait expired or has no owned Pod')

    def readback(self, claim_id, *, deadline_at, revision_id=None):
        """Return exact native evidence without committing or changing a claim."""
        from backend.onprem.domain.intents.allocation_ports import DeploymentReadback
        from hashlib import sha256
        import json
        row = self.repository.deployment_claim(claim_id)
        if row is None or row['status'] not in {'dispatch_unknown', 'committed'}:
            raise AllocationConflict('deployment has no dispatched claim')
        request = row['payload']['request']
        retired = self.repository.deployment_revision_predecessors(claim_id, pending_revision_id=revision_id)
        if revision_id is None:
            expected = self.repository.effective_deployment_manifest(claim_id)
        else:
            revision = self.repository.config_revision(revision_id)
            if revision['claim_id'] != claim_id or not callable(self.config_revision_guard):
                raise AllocationConflict('revision readback claim differs')
            self.config_revision_guard(deepcopy(revision['payload']['request']))
            expected = revision['payload']['request']['desired_manifest']
        kind, name = expected['kind'], expected['metadata']['name']
        if (row['target_key'] != self.context + '/' + self.namespace + '/' + kind + '/' + name
                or expected['metadata'].get('namespace') != self.namespace):
            raise AllocationConflict('deployment readback scope differs')
        node = self._command(['get', 'node', request['node_name'], '-o', 'json'], deadline_at=deadline_at)
        if node.get('metadata', {}).get('uid') != request['node_uid']:
            raise AllocationConflict('deployment node incarnation changed')
        actual = self._command(['get', kind, name, '--ignore-not-found', '-o', 'json'], deadline_at=deadline_at)
        if not actual:
            raise EvidenceUnavailable('deployment exact native readback unavailable')
        if not self.matches_native(expected, actual):
            raise AllocationConflict('deployment manifest differs from admitted request')
        if kind == 'ConfigMap' and any(actual.get(k) != expected.get(k) for k in ('data', 'binaryData')):
            raise AllocationConflict('deployment exact ConfigMap content differs')
        _, actual_cpu, actual_memory = self._envelope(actual)
        if (actual_cpu, actual_memory) != (request['cpu_millicores'], request['memory_bytes']):
            raise AllocationConflict('deployment native requests differ from admission')
        meta = actual['metadata']
        if not meta.get('uid') or not meta.get('resourceVersion') or meta.get('deletionTimestamp'):
            raise EvidenceUnavailable('deployment native identity incomplete or terminating')
        native_pods = []
        if kind == 'Pod':
            if not actual['spec'].get('nodeName'):
                raise EvidenceUnavailable('deployment Pod awaiting placement')
            if actual['spec']['nodeName'] != request['node_name']:
                raise AllocationConflict('deployment Pod has not reached admitted node')
            amount = self._pod_amount(actual['spec'])
            if actual.get('status', {}).get('phase') in {'Failed', 'Succeeded'}:
                raise AllocationConflict('deployment Pod terminal')
            native_pods.append((meta['uid'], amount.cpu_millicores, amount.memory_bytes))
        elif kind in {'Deployment', 'StatefulSet'}:
            selector = 'cityverse.io/deployment-claim=' + claim_id
            owner_uids = {meta['uid']}
            if kind == 'Deployment':
                replicasets = self._command(['get', 'replicasets', '-l', selector, '-o', 'json'], deadline_at=deadline_at)
                if replicasets.get('metadata', {}).get('continue') or not isinstance(replicasets.get('items'), list):
                    raise EvidenceUnavailable('deployment ReplicaSet census incomplete')
                owner_uids = set()
                for rs in replicasets['items']:
                    rmeta = rs.get('metadata', {})
                    owners = [r for r in rmeta.get('ownerReferences', []) if r.get('controller') is True]
                    if (len(owners) != 1 or owners[0].get('uid') != meta['uid']
                            or rmeta.get('namespace') != self.namespace or not rmeta.get('uid')
                            or rmeta.get('deletionTimestamp')):
                        raise AllocationConflict('deployment ReplicaSet ownership or template differs')
                    if not self.matches_template(expected['spec']['template'], rs.get('spec', {}).get('template')):
                        if (rs.get('spec', {}).get('replicas') != 0 or not any(
                                self.matches_template(old['spec']['template'], rs.get('spec', {}).get('template')) for old in retired)):
                            raise AllocationConflict('deployment ReplicaSet ownership or template differs')
                        continue  # No Pod may join a retired ReplicaSet.
                    owner_uids.add(rmeta['uid'])
            pods = self._command(['get', 'pods', '-l', selector, '-o', 'json'], deadline_at=deadline_at)
            if pods.get('metadata', {}).get('continue') or not isinstance(pods.get('items'), list):
                raise EvidenceUnavailable('deployment Pod census incomplete')
            for pod in pods['items']:
                pmeta = pod.get('metadata', {})
                owners = [r for r in pmeta.get('ownerReferences', []) if r.get('controller') is True]
                expected_spec = expected['spec']['template']['spec']
                if kind == 'StatefulSet':
                    from backend.onprem.domain.intents.pod_spec import stateful_pod_expected_spec
                    from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
                    expected_spec = stateful_pod_expected_spec(expected, pmeta.get('name'),
                                                              spec_leaf_digests(pod.get('spec', {})))
                if (len(owners) != 1 or owners[0].get('uid') not in owner_uids
                        or pmeta.get('namespace') != self.namespace or not pmeta.get('uid')
                        or pmeta.get('deletionTimestamp')
                        or pod.get('spec', {}).get('nodeName') != request['node_name']
                        or pod.get('status', {}).get('phase') in {'Failed', 'Succeeded'}
                        or expected_spec is None
                        or not self.matches_pod_spec(expected_spec, pod.get('spec'), admitted=True)):
                    raise AllocationConflict('deployment Pod ownership placement or template differs')
                amount = self._pod_amount(pod['spec'])
                native_pods.append((pmeta['uid'], amount.cpu_millicores, amount.memory_bytes))
            if revision_id is not None and (len(native_pods) != 1 or any(
                    p.get('status', {}).get('phase') != 'Running' or not p.get('status', {}).get('containerStatuses')
                    or any(c.get('ready') is not True or set(c.get('state', {})) != {'running'}
                           for c in p['status']['containerStatuses']) for p in pods['items'])):
                raise EvidenceUnavailable('readiness revision new Pod not ready')
            if revision_id is not None:
                from backend.onprem.domain.evidence.registration import pod_container_identity
                for pod in pods['items']:
                    specs = expected['spec']['template']['spec']['containers']
                    if {r['name'] for r in pod['status']['containerStatuses']} != {r['name'] for r in specs}:
                        raise EvidenceUnavailable('readiness revision container identity incomplete')
                    for container in specs:
                        pod_container_identity(pod, namespace=self.namespace, name=pod['metadata']['name'],
                            container=container['name'], image=container['image'])
                closing = self._command(['get', kind, name, '-o', 'json'], deadline_at=deadline_at)
                if (closing.get('metadata', {}).get('uid') != meta['uid']
                        or closing.get('metadata', {}).get('resourceVersion') != meta['resourceVersion']
                        or not self.matches_native(expected, closing)):
                    raise EvidenceUnavailable('readiness revision controller changed during readback')
        reference = 'deployment-readback-' + sha256(json.dumps(actual, sort_keys=True).encode()).hexdigest()
        receipt = DeploymentReadback(claim_id, request['request_digest'], meta['uid'],
            meta['resourceVersion'], request['node_uid'], datetime.now(timezone.utc), reference, tuple(native_pods))
        # Reconciliation repeats these checks transactionally. Standalone
        # readback must not return weaker evidence to a continuation validator.
        if row['status'] == 'committed' and row['payload'].get('pod_uid') != receipt.pod_uid:
            raise AllocationConflict('deployment native incarnation changed')
        if (sum(p[1] for p in receipt.native_pods) > row['cpu_millicores']
                or sum(p[2] for p in receipt.native_pods) > row['memory_bytes']):
            raise AllocationConflict('deployment native amount exceeds admitted envelope')
        return receipt

    def verify_removed(self, claim_id, *, deadline_at):
        """Read-only verification after an independently authorized teardown.

        This method never sends DELETE and never releases an uncertain create.
        The same writer fence prevents an admitted replacement racing readback.
        """
        from backend.onprem.domain.intents.allocation_ports import DeploymentAbsenceReadback
        from hashlib import sha256
        import json
        with self.writer_fence():
            row = self.repository.deployment_claim(claim_id)
            if row is None or row['status'] != 'committed':
                raise AllocationConflict('deployment removal requires settled positive readback')
            request = row['payload']['request']
            manifest = request['manifest']
            kind, name = manifest['kind'], manifest['metadata']['name']
            if row['target_key'] != self.context + '/' + self.namespace + '/' + kind + '/' + name:
                raise AllocationConflict('deployment removal scope differs')
            node = self._command(['get', 'node', request['node_name'], '-o', 'json'], deadline_at=deadline_at)
            if node.get('metadata', {}).get('uid') != request['node_uid']:
                raise AllocationConflict('deployment removal node incarnation changed')
            existing = self._command(['get', kind, name, '--ignore-not-found', '-o', 'json'], deadline_at=deadline_at)
            if existing:
                raise AllocationConflict('deployment object still exists or was replaced')
            reads = []
            if kind in {'Deployment', 'StatefulSet'}:
                for child in (('replicasets', 'pods') if kind == 'Deployment' else ('pods',)):
                    value = self._command(['get', child, '-l', 'cityverse.io/deployment-claim='+claim_id, '-o', 'json'],
                                          deadline_at=deadline_at)
                    if value.get('metadata', {}).get('continue') or value.get('items') != []:
                        raise AllocationConflict('deployment child absence unproven')
                    reads.append(value)
            if self.removal_guard is None:
                self.final_guard(row)
            else:
                self.removal_guard(row, deadline_at=deadline_at)
            evidence = 'deployment-absence-' + sha256(json.dumps(reads, sort_keys=True).encode()).hexdigest()
            return self.repository.release_deployment(DeploymentAbsenceReadback(claim_id,
                request['request_digest'], row['payload']['pod_uid'], request['node_uid'],
                datetime.now(timezone.utc), evidence))
