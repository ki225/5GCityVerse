"""Validate commissioned application templates and slots."""
import json
import re
from backend.onprem.runtime.resources.application_readback import _name
from backend.onprem.domain.city.profiles import DIRECTIONAL_RECEIVER_INTERVAL_SECONDS


def validate_catalog(templates, slots):
    """Pure native template validation shared by commissioning and freeze."""
    if not templates or not slots:
        raise ValueError('Fixed application templates and slots required')
    for key, template in templates.items():
        _name(key)
        optional_network = {'endpoint_interface', 'network_attachment'} if 'endpoint_interface' in template else set()
        optional_direction = {'direction_listeners'} if 'direction_listeners' in template else set()
        optional_probe = {'application_probe'} if 'application_probe' in template else set()
        probe = template.get('application_probe')
        if probe is not None:
            from backend.onprem.runtime.traffic.application_probe import validate_profile, PROFILE_FIELDS
            if set(probe) != PROFILE_FIELDS | {'container', 'measurementDefinitionRef'} or probe['measurementDefinitionRef'] != 'udp-application-echo-roundtrip-v1':
                raise ValueError('Exact application echo profile required')
            validate_profile({k: probe[k] for k in PROFILE_FIELDS})
            _name(probe['container'])
        if (set(template) != {'pod', 'service', 'container', 'port', 'protocol'} | optional_network | optional_direction | optional_probe
                or template['protocol'] not in ('TCP', 'UDP') or type(template['port']) is not int or not 1 <= template['port'] <= 65535):
            raise ValueError('Approved controlled receiver template required')
        if optional_network:
            _name(template['network_attachment'])
            if template['endpoint_interface'] != 'n6':
                raise ValueError('Only a fixed commissioned N6 interface is supported')
        _name(template['container'])
        pod = template['pod']
        if (pod.get('kind') != 'Pod' or template['service'].get('kind') != 'Service'
                or pod['spec'].get('hostNetwork') or pod['spec'].get('hostPID')
                or pod['spec'].get('initContainers') or pod['spec'].get('volumes')
                or len(pod['spec'].get('containers', [])) != (2 if optional_direction else 1) + bool(optional_probe)):
            raise ValueError('Only isolated approved receiver processes are commissioned')
        listeners = template.get('direction_listeners', {})
        if probe and {c['name'] for c in pod['spec']['containers']} != {
                template['container'], probe['container'], *[v['container'] for v in listeners.values()]}:
            raise ValueError('Exact commissioned application echo container required')
        if optional_direction:
            if (set(listeners) != {'ul', 'dl'} or any(not isinstance(v, dict) or set(v) != {'container', 'port'}
                    or type(v['port']) is not int or not 1 <= v['port'] <= 65535 for v in listeners.values())
                    or len({v['container'] for v in listeners.values()}) != 2
                    or len({v['port'] for v in listeners.values()}) != 2
                    or listeners['ul'] != {'container': template['container'], 'port': template['port']}
                    or {c['name'] for c in pod['spec']['containers']} != {v['container'] for v in listeners.values()} | ({probe['container']} if probe else set())):
                raise ValueError('Exact two-direction receiver catalog required')
        for container in pod['spec']['containers']:
            security = container.get('securityContext', {})
            if (not re.fullmatch(r'[^@]+@sha256:[a-f0-9]{64}', container.get('image', ''))
                or security.get('privileged') or security.get('allowPrivilegeEscalation') is not False
                or security.get('capabilities', {}).get('drop') != ['ALL']
                or not container.get('readinessProbe') or not container.get('resources', {}).get('requests')):
                raise ValueError('Pinned bounded application with readiness probe and least privilege required')
            if probe and container['name'] == probe['container']:
                if (probe['container'] == template['container'] or probe['port'] in {template['port'], *[v['port'] for v in listeners.values()]}
                        or container.get('command') != ['/usr/local/bin/cityverse-traffic-manager', '--application-echo', ':' + str(probe['port'])]
                        or container.get('args')
                        or container.get('readinessProbe', {}).get('exec', {}).get('command') != ['/usr/local/bin/cityverse-traffic-manager', '--application-echo-check', '127.0.0.1:' + str(probe['port'])]
                        or any(not any(p.get('port') == probe['port'] and p.get('targetPort') == probe['port'] and p.get('protocol') == protocol
                            for p in template['service']['spec']['ports']) for protocol in ('TCP','UDP'))):
                    raise ValueError('Fixed application echo listener and Service required')
            elif optional_direction:
                listener = next(v for v in listeners.values() if v['container'] == container['name'])
                expected_command = ['iperf3', '-s', '-p', str(listener['port']), '--json-stream',
                                    '--forceflush', '-i', str(DIRECTIONAL_RECEIVER_INTERVAL_SECONDS)]
                if (container.get('command') not in (expected_command, expected_command[:-1] + ['5'])
                        or container.get('args')
                        or any(not any(p.get('port') == listener['port'] and p.get('targetPort') == listener['port']
                            and p.get('protocol') == protocol for p in template['service']['spec']['ports']) for protocol in ('TCP', 'UDP'))):
                    raise ValueError('Fixed native directional listener and Service ports required')
    for target, slot in slots.items():
        _name(target)
        extra = {'n6_ip_cidr'} if 'n6_ip_cidr' in slot else set()
        if (set(slot) != {'template_id', 'node_ids', 'pod_name', 'service_name', 'endpoint_id'} | extra
                or slot['template_id'] not in templates or not slot['node_ids']):
            raise ValueError('Fixed application slot required')
        if extra:
            import ipaddress
            ipaddress.IPv4Interface(slot['n6_ip_cidr'])
            if not templates[slot['template_id']].get('endpoint_interface'):
                raise ValueError('Slot N6 address requires commissioned interface template')
        for field in ('pod_name', 'service_name', 'endpoint_id'):
            _name(slot[field])
        for node in slot['node_ids']:
            _name(node)
    for field in ('pod_name', 'service_name', 'endpoint_id'):
        if len({s[field] for s in slots.values()}) != len(slots):
            raise ValueError('Application slot native identities must be unique')
    native_addresses = set()
    for slot in slots.values():
        template = templates[slot['template_id']]
        if template.get('endpoint_interface'):
            import ipaddress
            networks = json.loads(template['pod'].get('metadata', {}).get('annotations', {}).get('k8s.v1.cni.cncf.io/networks', '[]'))
            matches = [n for n in networks if n.get('name') == template['network_attachment'] and n.get('interface') == 'n6']
            if len(matches) != 1 or len(matches[0].get('ips', [])) != 1:
                raise ValueError('Exact N6 template attachment address required')
            address = str(ipaddress.IPv4Interface(slot.get('n6_ip_cidr', matches[0]['ips'][0])).ip)
            key = (template['network_attachment'], address)
            if key in native_addresses:
                raise ValueError('Application slots cannot share a static N6 address')
            native_addresses.add(key)
