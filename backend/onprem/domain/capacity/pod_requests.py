"""Interpret Pod resource requests and verify their expected changes after a resize."""
from __future__ import annotations
from decimal import Decimal, ROUND_CEILING
import re


def resource_quantity(value, *, cpu=False):
    """Scheduler requests, not usage; retain bytes and round CPU to millicores."""
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)([a-zA-Z]*)", str(value))
    if match is None:
        raise ValueError("unsupported_resource_quantity")
    amount, suffix = Decimal(match[1]), match[2]
    factors = {"": 1000, "m": 1, "u": Decimal("0.001"), "n": Decimal("0.000001")} if cpu else {
        "": 1, "Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4,
        "K": 1000, "M": 1000**2, "G": 1000**3, "T": 1000**4}
    if suffix not in factors:
        raise ValueError("unsupported_resource_quantity")
    return int((amount * factors[suffix]).to_integral_value(rounding=ROUND_CEILING))


def pod_requests(pod):
    """Kubernetes effective container/init/overhead requests, once per Pod UID.

    Omitted requests in a complete native Pod spec mean scheduler zero; missing
    census is rejected by callers. Pod-level resources are not silently ignored.
    """
    from backend.onprem.domain.city.definitions import Resources
    if pod.get("pod_resources"):
        raise ValueError("pod_level_accounting_unsupported")
    def amount(container):
        request = (container.get("resources") or {}).get("requests", {})
        return Resources(resource_quantity(request.get("cpu", "0"), cpu=True),
                         resource_quantity(request.get("memory", "0")))
    regular, sidecars, peak = Resources(0, 0), Resources(0, 0), Resources(0, 0)
    for container in pod["containers"]:
        regular = regular.plus(amount(container))
    for container in pod["init_containers"]:
        request = amount(container)
        if container["restart_policy"] == "Always":
            sidecars = sidecars.plus(request)
            current = sidecars
        else:
            current = sidecars.plus(request)
        peak = Resources(max(peak.cpu_millicores, current.cpu_millicores),
                         max(peak.memory_bytes, current.memory_bytes))
    steady = regular.plus(sidecars)
    overhead = pod["overhead"]
    return Resources(max(steady.cpu_millicores, peak.cpu_millicores) + resource_quantity(overhead.get("cpu", "0"), cpu=True),
                     max(steady.memory_bytes, peak.memory_bytes) + resource_quantity(overhead.get("memory", "0")))


def pod_spec_requests(spec):
    return pod_requests(dict(containers=spec['containers'],
        init_containers=[dict(c, restart_policy=c.get('restartPolicy')) for c in spec.get('initContainers', [])],
        overhead=spec.get('overhead', {}), pod_resources=spec.get('resources')))

from backend.onprem.core.errors import ActuationBlocked


def parse_cpu_millis(value):
    text = str(value)
    return int(text[:-1]) if text.endswith("m") else int(float(text) * 1000)


def parse_memory_bytes(value):
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)([KMGT]i|[kMGT])?", str(value))
    if not match:
        raise ActuationBlocked("Unsupported Kubernetes memory quantity")
    multipliers = {None: 1, "Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4,
                   "k": 1000, "M": 1000**2, "G": 1000**3, "T": 1000**4}
    return int(float(match[1]) * multipliers[match[2]])


_cpu_millis = parse_cpu_millis
_memory_bytes = parse_memory_bytes

from dataclasses import dataclass
import hashlib
import json


SCHEMA = 'cityverse.ue-resource-requests/v1'


DEFAULT_REQUESTS = {'ue': {'cpu': '100m', 'memory': '128Mi'},
                    'traffic': {'cpu': '50m', 'memory': '64Mi'}}


def resource_policy_digest(profile, *, traffic_enabled, traffic_memory_limit):
    """Seal actual complete resources as well as the selected request profile."""
    if profile is not None and type(profile) is not UERequestsProfile:
        raise ValueError('Typed operator UE request profile required')
    requests = DEFAULT_REQUESTS if profile is None else profile.to_dict()['containers']
    containers = {'ue': {'requests': requests['ue'], 'limits': {'memory': '384Mi'}}}
    if traffic_enabled:
        containers['traffic'] = {'requests': requests['traffic'], 'limits': {'memory': traffic_memory_limit}}
    value = {'schema': 'cityverse.ue-resource-policy/v1', 'containers': containers,
             'request_profile_sha256': profile.digest if profile is not None else None}
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def _quantity(value, suffix, minimum, maximum):
    if type(value) is not str or not re.fullmatch(r'[1-9][0-9]{0,5}' + suffix, value):
        raise ValueError('UE resource quantity requires bounded integer units')
    number = int(value[:-len(suffix)])
    if not minimum <= number <= maximum:
        raise ValueError('UE resource request outside operator bounds')
    return value


@dataclass(frozen=True)
class UERequestsProfile:
    profile_id: str
    ue_cpu: str
    ue_memory: str
    traffic_cpu: str
    traffic_memory: str

    def __post_init__(self):
        if type(self.profile_id) is not str or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,63}', self.profile_id):
            raise ValueError('Invalid operator UE resource profile identifier')
        for value, suffix, maximum in ((self.ue_cpu, 'm', 100), (self.ue_memory, 'Mi', 128),
                (self.traffic_cpu, 'm', 50), (self.traffic_memory, 'Mi', 64)):
            _quantity(value, suffix, 10 if suffix == 'm' else 16, maximum)

    def to_dict(self):
        return {'schemaVersion': SCHEMA, 'profileId': self.profile_id,
            'containers': {'ue': {'cpu': self.ue_cpu, 'memory': self.ue_memory},
                           'traffic': {'cpu': self.traffic_cpu, 'memory': self.traffic_memory}}}

    @property
    def digest(self):
        return hashlib.sha256(json.dumps(self.to_dict(), sort_keys=True, separators=(',', ':')).encode()).hexdigest()

    @classmethod
    def from_dict(cls, value):
        if (type(value) is not dict or set(value) != {'schemaVersion', 'profileId', 'containers'}
                or value.get('schemaVersion') != SCHEMA or type(value['containers']) is not dict
                or set(value['containers']) != {'ue', 'traffic'}
                or any(type(row) is not dict or set(row) != {'cpu', 'memory'} for row in value['containers'].values())):
            raise ValueError('Invalid operator UE resource profile schema')
        ue, traffic = value['containers']['ue'], value['containers']['traffic']
        return cls(value['profileId'], ue['cpu'], ue['memory'], traffic['cpu'], traffic['memory'])

def resize_expected_leaves(expected, pod, rows):
    """Allow only exact resource leaves of a durable same-incarnation resize.

    Controller templates remain immutable. This is a comparison view for the
    specific Pod, never a rewritten manifest, image, configuration or cap.
    """
    result = dict(expected)
    actual = pod.get('spec_leaves', {})
    selected = [r for r in rows if r['pod_uid'] == pod.get('uid')]
    allowed = {}
    for row in selected:
        request = row['payload']['authority']['request']
        if (request['namespace'] != pod.get('namespace') or request['target'] != pod.get('name')
                or request['nodeName'] != pod.get('node_name') or request['nativeEpoch'] != pod.get('native_epoch')):
            raise ValueError('resize_native_incarnation_changed')
        before, after = request['beforeLeaves'], request['afterLeaves']
        keys = {k for k in set(before)|set(after) if before.get(k) != after.get(k)}
        if not keys or any(not re.fullmatch(r'/containers/[0-9]+/resources/(requests|limits)/(cpu|memory)', k)
                           for k in keys):
            raise ValueError('resize_non_resource_leaf_changed')
        for key in keys:
            prior = allowed.get(key, {result.get(key)})
            if before.get(key) not in prior or key not in result or key not in after:
                raise ValueError('resize_resource_lineage_changed')
            if row['status'] == 'held':
                allowed[key] = {before[key]}
            elif row['status'] == 'dispatch_unknown':
                allowed[key] = {before[key], after[key]}
            elif row['status'] == 'committed':
                allowed[key] = {after[key]}
            else:
                raise ValueError('resize_status_unknown')
    for key, options in allowed.items():
        if actual.get(key) not in options:
            raise ValueError('resize_native_resource_drift')
        result[key] = actual[key]
    return result


def resize_deployment_base(pod, rows):
    selected = [r for r in rows if r['pod_uid'] == pod['uid']]
    return selected[0]['payload']['authority']['request']['beforeAmount'] if selected else None


def resize_configuration_matches(pod, expected_digest, rows):
    selected = [r for r in rows if r['pod_uid'] == pod.get('uid')]
    if not selected: return False
    first = selected[0]['payload']['authority']['request']
    last = selected[-1]['payload']['authority']['request']
    allowed = {last['afterConfigurationDigest']} if selected[-1]['status'] == 'committed' else {
        last['configurationDigest'],last['afterConfigurationDigest']}
    return first['configurationDigest'] == expected_digest and pod.get('configuration_digest') in allowed


def resize_pending_accounts(rows, pods, *, unresolved_dispatch_ids=()):
    """Unknown retains max(before, desired); shrink credit needs native commit."""
    latest = {}
    for row in rows:
        previous = latest.get(row['pod_uid'])
        request = row['payload']['authority']['request']
        if previous and (previous['status'] != 'committed' or
                previous['payload']['authority']['request']['afterAmount'] != request['beforeAmount']):
            raise ValueError('resize_amount_lineage_changed')
        latest[row['pod_uid']] = row
    result = []
    for uid,row in latest.items():
        pod = pods.get(uid)
        if pod is None:
            raise ValueError('resize_pod_absence_requires_reconciliation')
        request = row['payload']['authority']['request']
        native = pod_requests(pod)
        actual = (native.cpu_millicores,native.memory_bytes)
        if row['status'] == 'committed':
            if actual != tuple(request['afterAmount']):
                raise ValueError('resize_committed_native_amount_changed')
            if row['id'] in unresolved_dispatch_ids:
                result.append((row,(0,0)))
            continue
        before, after = request['beforeAmount'],request['afterAmount']
        if row['status'] == 'held' and actual != tuple(before):
            raise ValueError('resize_without_dispatch')
        if any(v < min(a,b) or v > max(a,b) for v,a,b in zip(actual,before,after)):
            raise ValueError('resize_unknown_native_amount_changed')
        delta = tuple(max(a,b)-v for a,b,v in zip(before,after,actual))
        # Zero additional CPU is not proof that an uncertain native send ended.
        result.append((row,delta))
    return result
