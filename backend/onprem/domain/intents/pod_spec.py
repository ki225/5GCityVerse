"""Normalize commissioned Pod manifests and verify their observed specifications."""
from __future__ import annotations
from backend.onprem.domain.intents.infrastructure import digest


def pod_spec_without_admitted_token(spec):
    """Comparison-only view of the exact observed service-account admission.

    Never changes the receipt. Unrecognized projections, mounts, durations or
    duplicate names are not stripped. This is intentionally not a generic
    extra-volume exemption, nor an authorization to mount API credentials.
    """
    import re
    from copy import deepcopy
    if (not isinstance(spec, dict) or spec.get('automountServiceAccountToken') is False
            or not isinstance(spec.get('serviceAccountName'), str) or not spec['serviceAccountName']):
        return None
    volumes = spec.get('volumes')
    if not isinstance(volumes, list):
        return None
    candidates = [v for v in volumes if isinstance(v, dict) and
                  re.fullmatch(r'kube-api-access-[a-z0-9]{5}', str(v.get('name', '')))]
    if len(candidates) != 1:
        return None
    volume = candidates[0]
    name = volume['name']
    expected = dict(name=name, projected=dict(defaultMode=420, sources=[
        dict(serviceAccountToken=dict(expirationSeconds=3607, path='token')),
        dict(configMap=dict(name='kube-root-ca.crt', items=[dict(key='ca.crt', path='ca.crt')])),
        dict(downwardAPI=dict(items=[dict(path='namespace',
            fieldRef=dict(apiVersion='v1', fieldPath='metadata.namespace'))]))]))
    if digest(volume) != digest(expected):
        return None
    result = deepcopy(spec)
    mount = dict(name=name, mountPath='/var/run/secrets/kubernetes.io/serviceaccount', readOnly=True)
    for field in ('containers', 'initContainers', 'ephemeralContainers'):
        containers = result.get(field, [])
        if not isinstance(containers, list):
            return None
        for container in containers:
            mounts = container.get('volumeMounts')
            if not isinstance(mounts, list):
                return None
            matching = [m for m in mounts if isinstance(m, dict) and
                        (m.get('name') == name or m.get('mountPath') == mount['mountPath'])]
            if len(matching) != 1 or digest(matching[0]) != digest(mount):
                return None
            container['volumeMounts'] = [m for m in mounts if m is not matching[0]]
    result['volumes'] = [v for v in result['volumes'] if v.get('name') != name]
    return result


def stateful_pod_expected_spec(controller, pod_name, actual_leaves):
    """Materialize only declared VCT volumes for an independently owned Pod.

    Caller must verify controller UID/namespace ownership. Volume names align
    this map-like Kubernetes list; exact generated PVC leaves reject injection.
    """
    import re
    from copy import deepcopy
    from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
    name = controller.get('metadata', {}).get('name')
    spec = controller.get('spec', {})
    match = re.fullmatch(re.escape(str(name))+r'-(0|[1-9][0-9]*)', str(pod_name))
    start, replicas = spec.get('ordinals', {}).get('start', 0), spec.get('replicas', 1)
    if (controller.get('kind') != 'StatefulSet' or match is None
            or type(start) is not int or start < 0 or type(replicas) is not int or replicas < 0
            or not start <= int(match[1]) < start+replicas):
        return None
    expected = deepcopy(spec['template']['spec'])
    volumes = expected.get('volumes', [])
    by_name = {row['name']: row for row in volumes}
    if len(by_name) != len(volumes):
        return None
    generated = {}
    for claim in spec.get('volumeClaimTemplates', []):
        key = claim['metadata']['name']
        if key in by_name or key in generated:
            return None
        generated[key] = dict(name=key, persistentVolumeClaim=dict(claimName=key+'-'+pod_name))
    by_name.update(generated)
    if actual_leaves.get('/volumes/$length', digest(0) if not by_name else None) != digest(len(by_name)):
        return None
    ordered, seen = [], set()
    for index in range(len(by_name)):
        prefix = '/volumes/'+str(index)
        matches = [key for key in by_name if actual_leaves.get(prefix+'/name') == digest(key)]
        if len(matches) != 1 or matches[0] in seen:
            return None
        key = matches[0]
        if key in generated and {k:v for k,v in actual_leaves.items() if k.startswith(prefix+'/')} != spec_leaf_digests(generated[key], prefix):
            return None
        ordered.append(by_name[key]); seen.add(key)
    if by_name or 'volumes' in expected:
        expected['volumes'] = ordered
    return expected


def matches_pod_spec_leaves(expected, actual, *, admitted=False, admission_actual=None):
    """Compare PodSpec intent leaves, retaining raw census and receipt hashes.

    Only two observed API equivalences are permitted: omitted empty optional
    lists, and the exact 300-second default node-unreachable/not-ready
    tolerations added to *Pods*. Controller templates may not gain those
    tolerations. Explicit tolerations, ordering and all other leaves remain
    constraints; this is not a general list-subset comparison.
    """
    if admitted and admission_actual is not None:
        return (matches_pod_spec_leaves(expected, actual, admitted=True)
                or matches_pod_spec_leaves(expected, admission_actual, admitted=True))
    for leaves in (expected, actual):
        secrets = {k: v for k, v in leaves.items() if k.startswith('/imagePullSecrets/')}
        if secrets and secrets != {'/imagePullSecrets/$length': digest(0)}:
            return False
    comparison = dict(actual)
    # Exact native MongoDB evidence demonstrated these five omitted paths.
    # Never treat an existing nonempty subtree as an omitted null/list.
    import re
    for path, value in expected.items():
        nullable = (re.fullmatch(r'/affinity/(nodeAffinity|podAffinity)', path)
                    or re.fullmatch(r'/(containers|initContainers|ephemeralContainers)/[0-9]+/volumeMounts/[0-9]+/subPath', path))
        if (nullable and value == digest(None)
                and not any(k == path or k.startswith(path+'/') for k in comparison)):
            comparison[path] = value
        if (path in {'/securityContext/supplementalGroups/$length', '/securityContext/sysctls/$length'}
                and value == digest(0) and not any(k.startswith(path.rsplit('/',1)[0]+'/') for k in comparison)):
            comparison[path] = value
    for field in ('imagePullSecrets', 'tolerations'):
        prefix = '/' + field
        if (expected.get(prefix + '/$length') == digest(0)
                and not any(k == prefix or k.startswith(prefix + '/') for k in comparison)):
            comparison[prefix + '/$length'] = digest(0)

    def matches(leaves):
        return all(leaves.get(k) == v for k, v in expected.items())

    if matches(comparison):
        return True
    if not admitted:
        return False
    prefix = '/tolerations/'
    entries = {}
    for path, value in comparison.items():
        if not path.startswith(prefix) or path == prefix + '$length':
            continue
        index, separator, suffix = path[len(prefix):].partition('/')
        if not separator or not index.isdigit():
            return False
        entries.setdefault(int(index), {})[suffix] = value
    count = len(entries)
    if (set(entries) != set(range(count))
            or comparison.get(prefix + '$length') != digest(count)):
        return False
    removable = []
    for key in ('node.kubernetes.io/not-ready', 'node.kubernetes.io/unreachable'):
        default = {k: digest(v) for k, v in dict(key=key, operator='Exists',
                    effect='NoExecute', tolerationSeconds=300).items()}
        indices = [i for i, row in entries.items() if row == default]
        # Duplicate injection is not an admitted default.
        if len(indices) == 1:
            removable.extend(indices)
    # At most four candidates. Preserve explicit default tolerations by trying
    # removal combinations, not unconditionally erasing matching entries.
    for mask in range(1, 1 << len(removable)):
        removed = {index for bit, index in enumerate(removable) if mask & (1 << bit)}
        candidate = {k: v for k, v in comparison.items() if not k.startswith(prefix)}
        kept = [entries[i] for i in range(count) if i not in removed]
        candidate[prefix + '$length'] = digest(len(kept))
        for index, row in enumerate(kept):
            candidate.update({prefix + str(index) + '/' + k: v for k, v in row.items()})
        if matches(candidate):
            return True
    return False

from copy import deepcopy

from backend.onprem.domain.intents.allocations import AllocationConflict


def receiver_tmpdir_manifest(manifest):
    desired = deepcopy(manifest)
    if desired.get('kind') != 'Pod' or not desired['metadata']['labels'].get('cityverse.io/application-target'):
        raise AllocationConflict('Expected commissioned receiver Pod')
    listeners = [c for c in desired['spec']['containers'] if c.get('command', [])[:2] == ['iperf3', '-s']]
    if not listeners:
        raise AllocationConflict('Receiver has no iperf3 listeners')
    for container in listeners:
        env = container.setdefault('env', [])
        if any(var['name'] == 'TMPDIR' for var in env):
            raise AllocationConflict('Receiver already specifies TMPDIR')
        env.append(dict(name='TMPDIR', value='/dev/shm'))
    return desired
