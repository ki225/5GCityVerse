"""Render a registration-only FreeRAN resident Pod."""
from dataclasses import asdict
import json

from backend.onprem.domain.evidence.registration import SOCKET
from backend.onprem.runtime.ue.free_ran import pod_manifest


class ResidentPodRenderer:
    startup_mode = 'registration-only-v1'

    def __init__(self, commission):
        identity = commission.city.profile(commission.city.definition.ues.identity_profile_ref, 'identity')
        self.namespace = commission.namespace
        self.registration_profile = commission.registration
        self.resident_pod_profile = identity.resident_pod
        self.init_image = commission.init_image

    def pod_manifest(self, generation, index, shard):
        services = self.registration_profile.services(shard['supis'][0])
        access = shard['spatialAccess']
        manifest = pod_manifest(generation, index, shard, self.namespace, gnb_host=access['endpoint'],
                                image=self.registration_profile.image, init_image=self.init_image)
        manifest['metadata']['annotations']['cityverse.io/spatial-access'] = json.dumps(access, sort_keys=True)
        spec = manifest['spec']
        annotations = manifest['metadata']['annotations']
        annotations.update({'cityverse.io/ue-startup-mode': self.startup_mode,
                            'cityverse.io/registration-profile-sha256': self.registration_profile.digest})
        ue = next(c for c in spec['containers'] if c['name'] == 'ue')
        ue['command'] = self.registration_profile.command()
        ue.pop('args', None)
        # The traffic sidecar can stay Ready when a reconnect stalls after closing the UE socket.
        # Test the local inode only. Never send NAS or restart a UE for a readiness failure.
        ue['readinessProbe'] = dict(exec=dict(command=['sh', '-c', 'test -S "$1"', 'check', SOCKET]),
                                    periodSeconds=20, failureThreshold=1, timeoutSeconds=3)
        ue['volumeMounts'].append({'name': 'ue-control', 'mountPath': '/run/fru-control'})
        spec['volumes'].append({'name': 'ue-control', 'emptyDir': {'medium': 'Memory'}})
        init = next(c for c in spec['initContainers'] if c['name'] == 'config')
        init['volumeMounts'].append({'name': 'ue-control', 'mountPath': '/run/fru-control'})
        init['env'].append({'name': 'AUTHORIZED_SERVICES', 'value': json.dumps([asdict(s) for s in services])})
        # ue-managed consumes the name verbatim. Each single-UE Pod owns its
        # own netns, so index zero is the exact interface used by the traffic manager.
        init['command'][2] += "\nconfig['ue']['ueTunnelDevice'] = 'ueTun0'\nconfig['ue']['authorizedServices'] = json.loads(os.environ['AUTHORIZED_SERVICES'])\nos.chmod('/run/fru-control', 0o700)\nwith open('/run/fru/ue.json', 'w') as out: json.dump(config, out)\n"
        spec['terminationGracePeriodSeconds'] = max(spec['terminationGracePeriodSeconds'],
            (self.registration_profile.control_timeout_ms + self.registration_profile.stop_timeout_ms + 999) // 1000)
        if self.resident_pod_profile is not None:
            from backend.onprem.runtime.traffic.pod import manager_container
            profile = self.resident_pod_profile
            if [c['name'] for c in spec['containers']] != ['ue'] or [c['name'] for c in spec['initContainers']] != ['config']:
                raise ValueError('Resident manifest container census differs from budget')
            traffic = dict(name='traffic', securityContext=dict(allowPrivilegeEscalation=False,
                readOnlyRootFilesystem=True, capabilities=dict(drop=['ALL'], add=['NET_RAW'])),
                volumeMounts=[dict(name='traffic-tmp', mountPath='/tmp')])
            manager_container(traffic, image=profile.traffic_manager_image)
            if traffic.get('command') != ['/usr/local/bin/cityverse-traffic-manager']:
                raise ValueError('Pinned idle traffic manager required; legacy traffic image rejected')
            spec['containers'].append(traffic)
            spec['volumes'].append(dict(name='traffic-tmp', emptyDir={}))
            for container in spec['containers'] + spec['initContainers']:
                budget = getattr(profile, container['name'])
                container['resources'] = dict(requests=dict(cpu=f'{budget.requests.cpu_millicores}m',
                    memory=str(budget.requests.memory_bytes)), limits=dict(memory=str(budget.memory_limit_bytes)))
        return manifest
