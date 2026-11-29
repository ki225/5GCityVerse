"""Pinned device manifest compilers and current launch contracts."""
from __future__ import annotations
from backend.onprem.domain.intents.device_contracts import DeviceDriverProfile
from copy import deepcopy
from dataclasses import asdict
import hashlib
import json
import math


DEVICE_CONFIG_PATCH = "\nwith open('/run/ue/config.yaml') as f: config=json.load(f)\nconfig.update(json.loads(os.environ['DEVICE_SESSION_CONFIGURATION']))\nwith open('/run/ue/config.yaml','w') as f: json.dump(config,f)\n"


FREE_RAN_DEVICE_CONFIG_PATCH = "\nconfig['ue']['pduSession']=json.loads(os.environ['DEVICE_SESSION_CONFIGURATION'])\nwith open('/run/fru/ue.json','w') as out: json.dump(config,out)\nos.chmod('/run/fru/ue.json',0o600)\n"


class FreeRanDeviceCompiler:
    """Compile the commissioned FreeRAN single-PDU UE contract, not nr-ue."""
    def __init__(self, profile):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.device_contracts import DeviceDriverProfile
        if type(profile) is not DeviceDriverProfile or profile.driver != 'free-ran-ue':
            raise ContractError('free_ran_device_profile_required')
        self.profile = profile

    def configuration(self, device):
        self.profile.validate(device)
        session = device.sessions[0]
        # FreeRAN parses SST with Atoi and SD as the six hexadecimal digits.
        return {'dnn': session.dnn, 'snssai': {'sst': str(session.sst), 'sd': f'{session.sd:06x}'}}

    def pod_manifest(self, driver, generation, index, device, *, spatial_context=None):
        from backend.onprem.core.errors import ContractError
        if getattr(driver, 'backend', None) != 'free-ran-ue' or driver.image.split('@')[-1] != self.profile.image_digest:
            raise ContractError('device_driver_image_profile_mismatch')
        context = validate_device_spatial_context(spatial_context, self.profile)
        endpoint = context['spatialAccess']['endpoint'] if context else self.profile.gnb_search_endpoint
        if not self.profile.permits_endpoint(endpoint):
            raise ContractError('commissioned_matching_gnb_search_endpoint_required')
        # The ordinary FreeRAN manifest retains native credentials, TERM grace,
        # Pod ownership, security and traffic manager. No device recursion.
        manifest = driver.pod_manifest(generation, index, {'slice': device.access_slice,
            'credentialGroup': device.credential_group, 'supis': [device.supi],
            'spatialAccess': {'endpoint': endpoint}})
        patch = self.configuration(device)
        init = next(c for c in manifest['spec']['initContainers'] if c['name'] == 'config')
        ue = next(c for c in manifest['spec']['containers'] if c['name'] == 'ue')
        if ue.get('command') != ['/bin/sh', '-c'] or ue.get('args') != ['exec ./free-ran-ue ue -c /run/fru/ue.json -n 1 -p 1']:
            raise ContractError('one_native_process_per_device_required')
        init['env'].append({'name':'DEVICE_SESSION_CONFIGURATION', 'value':json.dumps(patch, sort_keys=True)})
        init['command'][-1] += FREE_RAN_DEVICE_CONFIG_PATCH
        annotations = manifest['metadata']['annotations']
        annotations.update({'cityverse.io/device-id':device.device_id,
            'cityverse.io/device-sessions':json.dumps(device.to_dict(), sort_keys=True),
            'cityverse.io/device-profile-revision':self.profile.source_revision,
            'cityverse.io/device-driver':'free-ran-ue',
            'cityverse.io/device-profile-sha256':hashlib.sha256(json.dumps(asdict(self.profile),sort_keys=True).encode()).hexdigest(),
            'cityverse.io/device-gnb-search-endpoint':endpoint,
            'cityverse.io/device-configuration-sha256':hashlib.sha256(json.dumps(patch, sort_keys=True).encode()).hexdigest()})
        if context:
            annotations['cityverse.io/spatial-access'] = json.dumps(context['spatialAccess'], sort_keys=True)
            annotations['cityverse.io/device-spatial-context'] = json.dumps(context, sort_keys=True, allow_nan=False)
        else:
            annotations.pop('cityverse.io/spatial-access', None)
        return manifest


class UeransimDeviceCompiler:
    """Compile the actual UERANSIM sessions[] configuration, never guess PDU IDs."""
    def __init__(self, profile: DeviceDriverProfile):
        from backend.onprem.core.errors import ContractError
        if profile.driver != 'ueransim':
            raise ContractError('ueransim_device_profile_required')
        self.profile = profile

    def configuration(self, device):
        self.profile.validate(device)
        slices = list({(s.sst, s.sd): {'sst': s.sst, 'sd': s.sd} for s in device.sessions}.values())
        return {'supi': device.supi, 'sessions': [
            {'type': 'IPv4', 'apn': s.dnn, 'slice': {'sst': s.sst, 'sd': s.sd}}
            for s in device.sessions], 'configured-nssai': slices, 'default-nssai': deepcopy(slices)}

    def pod_manifest(self, driver, generation, index, device, *, spatial_context=None):
        """Reuse the native Kubernetes security/credential/traffic-sidecar plumbing."""
        from backend.onprem.core.errors import ContractError
        if driver.image.split('@')[-1] != self.profile.image_digest:
            raise ContractError('device_driver_image_profile_mismatch')
        patch = self.configuration(device)
        spatial_context = validate_device_spatial_context(spatial_context, self.profile)
        manifest = driver.pod_manifest(generation, index, {'slice': device.access_slice,
            'credentialGroup': device.credential_group, 'supis': [device.supi]})
        ue = next(c for c in manifest['spec']['containers'] if c['name'] == 'ue')
        if ue['command'][:1] != ['/ueransim/nr-ue'] or ue['command'][-2:] != ['-n', '1']:
            raise ContractError('one_native_process_per_device_required')
        init = next(c for c in manifest['spec']['initContainers'] if c['name'] == 'config')
        for item in init['env']:
            if item['name']=='GNB':
                item['value']=self.profile.gnb_search_endpoint
        init['env'].append({'name': 'DEVICE_SESSION_CONFIGURATION', 'value': json.dumps(patch, allow_nan=False)})
        # Credentials remain inside the init container and never enter this patch.
        init['command'][-1] += DEVICE_CONFIG_PATCH
        manifest['metadata']['annotations'].update({
            'cityverse.io/device-id': device.device_id,
            'cityverse.io/device-sessions': json.dumps(device.to_dict(), sort_keys=True),
            'cityverse.io/device-profile-revision': self.profile.source_revision,
            'cityverse.io/device-gnb-search-endpoint':self.profile.gnb_search_endpoint,
            'cityverse.io/device-configuration-sha256': hashlib.sha256(json.dumps(patch, sort_keys=True).encode()).hexdigest()})
        if spatial_context:
            manifest['metadata']['annotations']['cityverse.io/device-spatial-context'] = json.dumps(spatial_context, sort_keys=True, allow_nan=False)
        return manifest


def validate_device_spatial_context(value, profile):
    """Frozen server allowlist selection and exact native gNB Pod UID pin.

    UERANSIM retains its single commissioned endpoint. FreeRAN can select any
    endpoint from its operator-owned profile; requests cannot extend that list.
    """
    from backend.onprem.core.errors import ContractError
    from backend.onprem.domain.intents.device_contracts import DEVICE_SPATIAL_FIELDS
    if not value:
        return None
    if not isinstance(value, dict) or not set(value).issubset(DEVICE_SPATIAL_FIELDS):
        raise ContractError('invalid_device_spatial_context')
    if set(value) <= {'demandProfile'}:
        return None  # A non-geographic service profile is not a location claim.
    access = value.get('spatialAccess')
    location = value.get('sourceLocation')
    if (not isinstance(access, dict) or not isinstance(location, dict) or location.get('type') != 'point'
            or not isinstance(location.get('position'), dict) or set(location['position']) != {'x', 'y'}
            or any(type(n) not in (int, float) or not math.isfinite(n) or not 0 <= n <= 24 for n in location['position'].values())
            or not profile.permits_endpoint(access.get('endpoint'))
            or any(not isinstance(access.get(k), str) or not access[k] for k in ('gnbId', 'cellId', 'gnbPodUid'))
            or not isinstance(value.get('demandGroupId'), str) or not value['demandGroupId']
            or value.get('servingCellId') != access['cellId']
            or access.get('groupId', value['demandGroupId']) != value['demandGroupId']):
        raise ContractError('commissioned_device_spatial_binding_required')
    return deepcopy(value)


PINNED_FREE_RAN_INITIAL_PDU_ID = 4


def current_device_launch_contract(driver):
    """Derive only from the supported compiler and its trusted driver config.

    The PDU number is the fixed binary's first single-session request, not an
    observed/established PDU claim. No HTTP field or archived profile supplies
    DNN, NSSAI, native service labels, image, compiler or gNB permissions.
    """
    from backend.onprem.core.errors import ContractError
    from backend.onprem.domain.intents.device_contracts import CurrentDeviceLaunchContract
    from backend.onprem.domain.intents.device_contracts import DeviceDriverProfile
    from backend.onprem.core.settings import SLICES
    from backend.onprem.domain.intents.device_contracts import SessionLaunchSpec
    from backend.onprem.runtime.ue.free_ran import CONFIG_INIT, UE_IMAGE
    profile = getattr(driver, 'device_profile', None)
    if (getattr(driver, 'backend', None) != 'free-ran-ue'
            or type(profile) is not DeviceDriverProfile or profile.driver != 'free-ran-ue'
            or getattr(driver, 'image', None) != UE_IMAGE
            or profile.image_digest != UE_IMAGE.split('@')[1]
            or profile.maximum_sessions != 1
            or not profile.commissioned_gnb_endpoints
            or not profile.permits_endpoint(profile.gnb_search_endpoint)):
        raise ContractError('current_free_ran_launch_configuration_required')
    digest = hashlib.sha256((CONFIG_INIT + FREE_RAN_DEVICE_CONFIG_PATCH
        + json.dumps(asdict(profile), sort_keys=True)).encode()).hexdigest()
    if getattr(driver, 'reservation_configuration_digest', None) != digest:
        raise ContractError('current_free_ran_launch_configuration_changed')
    sessions = tuple((name, (SessionLaunchSpec('baseline', 'internet', row['sst'],
        int(row['sd'], 16), 'baseline', 'city'),)) for name, row in SLICES.items())
    ids = tuple((name, PINNED_FREE_RAN_INITIAL_PDU_ID) for name in SLICES)
    device_ids = tuple((name, 'baseline', PINNED_FREE_RAN_INITIAL_PDU_ID) for name in SLICES)
    identity = hashlib.sha256(json.dumps(dict(image=profile.image_digest,
        configuration=digest, sessions=[(g, [asdict(s) for s in rows]) for g, rows in sessions],
        requested_pdu_ids=device_ids), sort_keys=True).encode()).hexdigest()
    return CurrentDeviceLaunchContract('current-free-ran-' + identity, profile.image_digest,
        digest, ids, sessions, device_ids)


INIT = """import json,os,re,socket,fcntl,struct
policies=json.loads(os.environ['ARP_INTERFACES'])
for policy in policies:
 name=policy['interface']
 if not re.fullmatch(r'n3[0-9]{1,2}',name): raise RuntimeError('Unowned N3 interface')
 with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
  actual=socket.inet_ntoa(fcntl.ioctl(sock.fileno(),0x8915,struct.pack('256s',name.encode()))[20:24])
 if actual!=policy['address']: raise RuntimeError('N3 interface address mismatch')
 path='/proc/sys/net/ipv4/conf/'+name+'/arp_announce'
 with open(path,'w') as f: f.write('2')
 with open(path) as f:
  if f.read().strip()!='2': raise RuntimeError('N3 ARP source policy unconfirmed')
config=json.loads(os.environ['RAN_CONFIG'])
config.update(linkIp=os.environ['POD_IP'],gtpIp=os.environ['POD_IP'],gtpAdvertiseIp=os.environ['POD_IP'])
with open('/run/gnb/gnb.yaml','w') as f: json.dump(config,f)
"""
