"""Read and verify native application Pods against their manifests."""
import json
from backend.onprem.domain.intents.contracts import compact_json_digest as digest
from copy import deepcopy


def _name(value):
    from backend.onprem.domain.intents.contracts import resource_name_match
    if not resource_name_match(value, 63):
        raise ValueError('Fixed application identity required')
    return value


def application_echo_container(application_probe, probe_image):
    """The commissioned UDP echo sidecar (same traffic-manager image, distinct port)."""
    echo_port = str(application_probe['port'])
    return dict(name='application-echo', image=probe_image,
        command=['/usr/local/bin/cityverse-traffic-manager', '--application-echo', ':'+echo_port],
        securityContext=dict(allowPrivilegeEscalation=False, readOnlyRootFilesystem=True,
            runAsNonRoot=True, runAsUser=65532, seccompProfile=dict(type='RuntimeDefault'),
            capabilities=dict(drop=['ALL'])),
        # The readiness exec shares the echo server's CPU quota with time-sensitive replies.
        readinessProbe=dict(exec=dict(command=['/usr/local/bin/cityverse-traffic-manager', '--application-echo-check', '127.0.0.1:'+echo_port]),
            periodSeconds=10, timeoutSeconds=1),
        resources=dict(requests=dict(cpu='10m',memory='16Mi'),limits=dict(cpu='500m',memory='32Mi')))


def combine_echo_readiness(containers, template):
    """Local policy (not 3GPP): one kubelet exec per Pod checks both TCP listeners, then the UDP echo.

    The shared Pod netns lets the echo sidecar see both listeners. Any other probe shape stays unchanged.
    """
    echo = template.get('application_probe')
    if not echo:
        return
    boxes = {c['name']: c for c in containers}
    listeners = list(template['direction_listeners'].values())
    group = [boxes[v['container']] for v in listeners] + [boxes[echo['container']]]
    probes = [c.get('readinessProbe', {}) for c in group]
    check = application_echo_container(echo, '')['readinessProbe']['exec']
    actions = [{'tcpSocket': {'port': v['port']}} for v in listeners] + [{'exec': check}]
    tunable = {'periodSeconds', 'timeoutSeconds', 'failureThreshold', 'successThreshold'}
    if (any('startupProbe' in c for c in group) or len({c.get('image') for c in group}) != 1
            or any({k: v for k, v in p.items() if k not in tunable} != a for p, a in zip(probes, actions))
            or len({(p.get('failureThreshold', 3), p.get('successThreshold', 1)) for p in probes}) != 1):
        return
    ul, dl = (format(v['port'], '04X') for v in listeners)
    # Constant script with hex ports only; the original echo check is passed as argv. No TCP connect.
    script = (f"awk '$4 == \"0A\" {{if ($2 ~ /:{ul}$/) u=1; if ($2 ~ /:{dl}$/) d=1}} "
              "END {exit !(u && d)}' /proc/net/tcp* && exec \"$@\"")
    # Never slower or more lenient than any replaced probe (Kubernetes defaults: period 10, timeout 1).
    group[-1]['readinessProbe'] = dict(probes[-1],
        exec={'command': ['sh', '-c', script, 'sh', *check['command']]},
        periodSeconds=min(5, *(p.get('periodSeconds', 10) for p in probes)),
        timeoutSeconds=min(p.get('timeoutSeconds', 1) for p in probes))
    for container in group[:-1]:
        del container['readinessProbe']


def application_echo_service_ports(application_probe):
    port = application_probe['port']
    return [dict(name='application-probe',port=port,targetPort=port,protocol='UDP'),
            dict(name='application-cohort',port=port,targetPort=port,protocol='TCP')]


def application_manifest(slot, template, *, target, owner_id, operation_id, node_id,
                         namespace, kind, node_hostname=None):
    """The same pure render is used for dispatch and exact capacity parent joins."""
    manifest = deepcopy(template['pod' if kind == 'Pod' else 'service'])
    labels = {'cityverse.io/application-target': target,
              'cityverse.io/application-owner': digest(owner_id)[:32],
              'cityverse.io/application-operation': digest(operation_id)[:32]}
    annotations = deepcopy(manifest.get('metadata', {}).get('annotations', {}))
    if kind == 'Pod' and slot.get('n6_ip_cidr'):
        networks = json.loads(annotations['k8s.v1.cni.cncf.io/networks'])
        for network in networks:
            if network['name'] == template['network_attachment'] and network['interface'] == 'n6':
                network['ips'] = [slot['n6_ip_cidr']]
        annotations['k8s.v1.cni.cncf.io/networks'] = json.dumps(networks)
    manifest['metadata'] = dict(name=slot['pod_name' if kind == 'Pod' else 'service_name'],
                               namespace=namespace, labels=labels, annotations=annotations)
    if kind == 'Pod':
        manifest['spec'].pop('nodeName', None)
        manifest['spec'].setdefault('affinity', {})['nodeAffinity'] = {
            'requiredDuringSchedulingIgnoredDuringExecution': {'nodeSelectorTerms': [
                {'matchFields': [{'key': 'metadata.name', 'operator': 'In', 'values': [node_id]}]}]}}
        manifest['spec']['automountServiceAccountToken'] = False
        manifest['spec']['restartPolicy'] = 'Never'
        if node_hostname:
            manifest['spec'].setdefault('nodeSelector', {})['kubernetes.io/hostname'] = node_hostname
    else:
        manifest['spec']['selector'] = dict(labels)
    return manifest
