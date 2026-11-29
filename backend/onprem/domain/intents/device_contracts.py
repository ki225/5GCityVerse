"""Validate device launch specifications, population constraints and exact replacement identities."""
from backend.onprem.domain.intents.contracts import SessionBinding
from dataclasses import asdict
from dataclasses import dataclass
import hashlib
import ipaddress
import json
import re


@dataclass(frozen=True)
class SessionLaunchSpec:
    session_id: str
    dnn: str
    sst: int
    sd: int
    service_type: str
    region: str
    applications: tuple[str, ...] = ()

    def __post_init__(self):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.contracts import required
        for field in ('session_id', 'dnn', 'service_type', 'region'):
            required(getattr(self, field), field)
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9.-]{0,99}', self.dnn):
            raise ContractError('invalid_device_session_dnn')
        if type(self.sst) is not int or not 1 <= self.sst <= 255 or type(self.sd) is not int or not 0 <= self.sd <= 0xffffff:
            raise ContractError('invalid_device_session_snssai')
        object.__setattr__(self, 'applications', tuple(self.applications))
        if len(set(self.applications)) != len(self.applications):
            raise ContractError('duplicate_device_application')
        for item in self.applications:
            required(item, 'application')

    @property
    def snssai(self):
        return f'{self.sst}-{self.sd:06x}'


@dataclass(frozen=True)
class DeviceAllocation:
    device_id: str
    supi: str
    credential_group: int
    access_slice: str
    network_scope: str
    sessions: tuple[SessionLaunchSpec, ...]

    def __post_init__(self):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.contracts import required
        required(self.device_id, 'device_id')
        required(self.access_slice, 'access_slice')
        required(self.network_scope, 'network_scope')
        if not re.fullmatch(r'imsi-[0-9]{5,15}', self.supi):
            raise ContractError('invalid_device_supi')
        if type(self.credential_group) is not int or not 0 <= self.credential_group <= 3:
            raise ContractError('invalid_device_credentials')
        sessions = tuple(self.sessions)
        if not 1 <= len(sessions) <= 15 or any(type(s) is not SessionLaunchSpec for s in sessions):
            raise ContractError('typed_device_sessions_required')
        if len({s.session_id for s in sessions}) != len(sessions):
            raise ContractError('duplicate_device_session_id')
        # Native UERANSIM matches defaults by APN and S-NSSAI. Distinct service
        # labels alone cannot create two independent PDU sessions.
        if len({(s.dnn, s.sst, s.sd) for s in sessions}) != len(sessions):
            raise ContractError('ambiguous_device_session_network_identity')
        object.__setattr__(self, 'sessions', sessions)

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, value):
        return cls(**(dict(value) | {'sessions': tuple(SessionLaunchSpec(**s) for s in value['sessions'])}))


def validate_devices(devices):
    from backend.onprem.core.errors import ContractError
    devices = tuple(devices)
    if any(type(d) is not DeviceAllocation for d in devices):
        raise ContractError('typed_device_allocations_required')
    if len({(d.network_scope, d.supi) for d in devices}) != len(devices) or len({d.device_id for d in devices}) != len(devices):
        raise ContractError('duplicate_device_process_identity')
    return devices


@dataclass(frozen=True)
class DeviceDriverProfile:
    driver: str
    image_digest: str
    source_revision: str
    evidence_reference: str
    maximum_sessions: int = 1
    gnb_search_endpoint: str = ''
    commissioned_gnb_endpoints: tuple[str, ...] = ()

    def __post_init__(self):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.contracts import required
        if self.driver not in {'ueransim', 'free-ran-ue'}:
            raise ContractError('unsupported_device_driver')
        if not re.fullmatch(r'sha256:[0-9a-f]{64}', self.image_digest):
            raise ContractError('pinned_device_image_required')
        required(self.source_revision, 'source_revision')
        required(self.evidence_reference, 'evidence_reference')
        if type(self.maximum_sessions) is not int or not 1 <= self.maximum_sessions <= 15:
            raise ContractError('invalid_device_driver_session_capacity')
        if self.driver == 'free-ran-ue' and self.maximum_sessions != 1:
            raise ContractError('free_ran_single_session_only')
        endpoints = tuple(self.commissioned_gnb_endpoints)
        if len(set(endpoints)) != len(endpoints) or any(not isinstance(e, str) or not re.fullmatch(r'[a-z0-9][a-z0-9.-]*', e) or '..' in e for e in endpoints):
            raise ContractError('invalid_commissioned_device_gnb_endpoints')
        if endpoints and self.driver != 'free-ran-ue':
            raise ContractError('device_vendor_gnb_catalog_mismatch')
        object.__setattr__(self, 'commissioned_gnb_endpoints', endpoints)
        if self.driver=='ueransim':
            endpoint=self.gnb_search_endpoint
            if not isinstance(endpoint,str) or not re.fullmatch(r'[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?',endpoint):
                raise ContractError('commissioned_matching_gnb_search_endpoint_required')
            if '.' not in endpoint or '..' in endpoint:
                raise ContractError('fully_qualified_matching_gnb_endpoint_required')

    def validate(self, device):
        from backend.onprem.core.errors import ContractError
        if len(device.sessions) > self.maximum_sessions:
            raise ContractError('driver_multiple_sessions_not_commissioned')

    def permits_endpoint(self, endpoint):
        return bool(endpoint) and (endpoint == self.gnb_search_endpoint or (self.driver == 'free-ran-ue' and endpoint in self.commissioned_gnb_endpoints))


DEVICE_SPATIAL_FIELDS = ('spatialAccess', 'sourceLocation', 'demandGroupId', 'servingCellId', 'demandProfile')


@dataclass(frozen=True)
class NativeSessionInterface:
    pdu_session_id: int
    interface: str
    address: str

    def __post_init__(self):
        from backend.onprem.core.errors import ContractError
        if type(self.pdu_session_id) is not int or not 1 <= self.pdu_session_id <= 15:
            raise ContractError('invalid_native_device_pdu_id')
        if not re.fullmatch(r'[A-Za-z0-9_.-]{1,15}', self.interface):
            raise ContractError('invalid_native_session_interface')
        if ipaddress.ip_address(self.address).version != 4:
            raise ContractError('native_ipv4_session_required')


@dataclass(frozen=True)
class DeviceSessionReadback:
    device: DeviceAllocation
    pod_uid: str
    container_id: str
    process_epoch: str
    sessions: tuple[tuple[str, SessionBinding, NativeSessionInterface], ...]

    def per_device(self):
        return {'deviceId': self.device.device_id, 'supi': self.device.supi,
            'podUid': self.pod_uid, 'containerId': self.container_id,
            'processEpoch': self.process_epoch, 'sessionKeys': [s.key.token for _, s, _ in self.sessions],
            'sessionCount': len(self.sessions)}

    def per_session(self):
        return [{'logicalSessionId': name, 'sessionId': binding.key.pdu_session_id, 'sessionKey': binding.key.token,
            'deviceId': self.device.device_id, 'supi': binding.key.supi,
            'pduSessionId': binding.key.pdu_session_id, 'smContextRef': binding.key.established_epoch,
            'establishedEpoch': binding.key.established_epoch,
            'snssai': binding.s_nssai, 'dnn': binding.dnn, 'upfId': binding.upf_id, 'upf': binding.upf_id,
            'sst': next(s.sst for s in self.device.sessions if s.session_id==name),
            'sd': next(s.sd for s in self.device.sessions if s.session_id==name),
            'service_type': binding.service_type, 'region': binding.region,
            'declaredApplications': list(next(s.applications for s in self.device.sessions if s.session_id==name)),
            'observedApplications': sorted({f.application_id for f in binding.flows}),
            'podUid': self.pod_uid, 'interface': interface.interface, 'address': interface.address,
            'tun': interface.interface, 'ueIp': interface.address, 'ip': interface.address}
            for name, binding, interface in self.sessions]


@dataclass(frozen=True)
class CurrentDeviceLaunchContract:
    contract_id: str
    image_digest: str
    configuration_digest: str
    session_ids: tuple
    device_sessions: tuple
    device_session_ids: tuple

    def to_dict(self):
        return asdict(self)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


@dataclass(frozen=True)
class HeldPopulationDelta:
    delta_id: str
    version: str
    lease_id: str
    owner_id: str
    start_operation_id: str
    request_id: str
    operation_id: str
    generation: int
    base_revision: int
    next_revision: int
    state: str
    created_at: float
    valid_until: float
    added_devices: tuple
    reserved_sessions: tuple
    removed_device_ids: tuple
    added_records: tuple
    removed_records: tuple
    fingerprint: str

    def __post_init__(self):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.contracts import required
        for name in ('delta_id', 'version', 'lease_id', 'owner_id', 'start_operation_id', 'request_id', 'operation_id', 'fingerprint'):
            required(getattr(self, name), name)
        if (type(self.generation) is not int or self.generation < 1 or type(self.base_revision) is not int
                or self.base_revision < 0 or self.next_revision != self.base_revision + 1):
            raise ContractError('invalid_population_revision')
        if self.state not in {'reserved', 'adding', 'added_ready', 'retiring', 'committed', 'expired', 'recovery_required','quiesced'}:
            raise ContractError('invalid_population_state')
        if not 0 < self.created_at < self.valid_until:
            raise ContractError('invalid_population_validity')
        if len(set(self.removed_device_ids)) != len(self.removed_device_ids):
            raise ContractError('duplicate_population_removal')
        if any(type(d) is not DeviceAllocation for d in self.added_devices) or any(type(r) is not ReservedUE for r in self.reserved_sessions):
            raise ContractError('typed_population_reservations_required')
        if {d.supi for d in self.added_devices} != {r.supi for r in self.reserved_sessions}:
            raise ContractError('population_reserved_sessions_incomplete')
        for field in ('added_records','removed_records'):
            object.__setattr__(self,field,tuple(json.loads(json.dumps(getattr(self,field),allow_nan=False))))

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, value):
        fields = dict(value)
        fields['added_devices'] = tuple(DeviceAllocation.from_dict(d) for d in fields['added_devices'])
        fields['reserved_sessions'] = tuple(ReservedUE(**r) for r in fields['reserved_sessions'])
        for key in ('removed_device_ids', 'added_records', 'removed_records'):
            fields[key] = tuple(fields[key])
        return cls(**fields)


@dataclass(frozen=True)
class PopulationReadback:
    generation: int
    population_revision: int
    state: str
    ready: bool
    removed_native_absent: bool
    current_snapshot: dict | None
    committed_snapshot: dict | None
    addition_snapshot: dict | None = None
    additions_ready: bool = False

    def to_dict(self):
        return asdict(self)


@dataclass(frozen=True)
class UEAdmissionLaunchProfile:
    profile_id:str
    image_digest:str
    configuration_digest:str
    evidence_reference:str
    session_ids:tuple[tuple[str,int],...]
    valid_until:float
    source:str='native-ue-launch-profile/v1'
    device_sessions:tuple=()
    device_session_ids:tuple=()

    def __post_init__(self):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.contracts import required
        from backend.onprem.domain.intents.contracts import timestamp
        for field in ('profile_id','image_digest','configuration_digest','evidence_reference'):
            required(getattr(self,field),field)
        if self.source not in {'native-ue-launch-profile/v1','native-ue-device-launch-profile/v2'} or not self.image_digest.startswith('sha256:'):
            raise ContractError('commissioned_ue_launch_profile_required')
        pairs=tuple((str(k),v) for k,v in self.session_ids)
        if not pairs or len(dict(pairs))!=len(pairs) or any(type(v) is not int or not 1<=v<=15 for _,v in pairs):
            raise ContractError('explicit_ue_profile_pdu_ids_required')
        object.__setattr__(self,'session_ids',pairs)
        object.__setattr__(self,'valid_until',timestamp(self.valid_until))
        catalog=tuple((name,tuple(SessionLaunchSpec(**s) if isinstance(s,dict) else s for s in rows)) for name,rows in self.device_sessions)
        ids=tuple(tuple(row) for row in self.device_session_ids)
        if catalog or ids or self.source=='native-ue-device-launch-profile/v2':
            if self.source!='native-ue-device-launch-profile/v2' or not catalog or len(dict(catalog))!=len(catalog):
                raise ContractError('explicit_device_launch_catalog_required')
            keys={(group,s.session_id) for group,rows in catalog for s in rows}
            if any(not rows or any(type(s) is not SessionLaunchSpec for s in rows) for _,rows in catalog):
                raise ContractError('typed_device_launch_sessions_required')
            if len(ids)!=len(keys) or {(g,s) for g,s,_ in ids}!=keys:
                raise ContractError('commissioned_device_pdu_ids_incomplete')
            for group,rows in catalog:
                values=[pdu for g,_,pdu in ids if g==group]
                if len(set(values))!=len(values) or any(type(pdu) is not int or not 1<=pdu<=15 for pdu in values):
                    raise ContractError('commissioned_device_pdu_ids_invalid')
                DeviceAllocation('validation','imsi-208930000000001',0,group,'validation',rows)
        object.__setattr__(self,'device_sessions',catalog)
        object.__setattr__(self,'device_session_ids',ids)

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls,value):
        return cls(**value)


@dataclass(frozen=True)
class ReservedUE:
    supi:str
    pdu_session_id:int
    slice:str
    credential_group:int
    nonce:str
    session_id:str=''

    def __post_init__(self):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.contracts import required
        from backend.onprem.domain.intents.admission_contracts import AdmissionIdentity
        AdmissionIdentity('validation',self.supi,self.pdu_session_id,self.nonce)
        required(self.slice,'slice')
        if not isinstance(self.session_id,str):
            raise ContractError('invalid_reserved_logical_session_id')
        if type(self.credential_group) is not int or not 0<=self.credential_group<=3:
            raise ContractError('invalid_ue_credential_group')


@dataclass(frozen=True)
class HeldUEAllocation:
    reservation_id:str
    version:str
    owner_id:str
    operation_id:str
    request_id:str
    network_scope:str
    counts:tuple[tuple[str,int],...]
    allocation:tuple[ReservedUE,...]
    baseline_generation:int
    valid_until:float
    state:str
    created_at:float
    consumed_generation:int|None
    launch_profile_id:str
    devices:tuple=()
    runtime_policy_digest:str=''

    def __post_init__(self):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.contracts import required
        from backend.onprem.domain.intents.contracts import timestamp
        for field in ('reservation_id','version','owner_id','operation_id','request_id','network_scope','launch_profile_id'):
            required(getattr(self,field),field)
        from backend.onprem.domain.city.population import validate_counts
        counts=tuple(validate_counts(dict(self.counts)).items())
        allocation=tuple(self.allocation)
        devices=validate_devices(DeviceAllocation.from_dict(d) if isinstance(d,dict) else d for d in self.devices)
        identities={(r.supi,r.pdu_session_id) for r in allocation}
        if len(identities)!=len(allocation) or len({r.nonce for r in allocation})!=len(allocation):
            raise ContractError('duplicate_reserved_session_identity')
        if devices:
            if any(sum(d.access_slice==name for d in devices)!=n for name,n in counts):
                raise ContractError('reserved_device_allocation_differs_from_counts')
            if {(r.supi,r.pdu_session_id) for r in allocation} and {r.supi for r in allocation}!={d.supi for d in devices}:
                raise ContractError('reserved_device_sessions_incomplete')
            if len(allocation)!=sum(len(d.sessions) for d in devices):
                raise ContractError('reserved_device_sessions_incomplete')
        elif any(sum(r.slice==name for r in allocation)!=n for name,n in counts):
            raise ContractError('reserved_allocation_differs_from_counts')
        if self.state not in {'held','consumed','released','expired'}:
            raise ContractError('invalid_held_ue_state')
        if type(self.baseline_generation) is not int or self.baseline_generation<0:
            raise ContractError('invalid_reservation_baseline')
        if self.state=='consumed' and (type(self.consumed_generation) is not int or self.consumed_generation<=0):
            raise ContractError('consumed_reservation_requires_generation')
        object.__setattr__(self,'counts',counts)
        object.__setattr__(self,'allocation',allocation)
        object.__setattr__(self,'devices',devices)
        object.__setattr__(self,'created_at',timestamp(self.created_at))
        object.__setattr__(self,'valid_until',timestamp(self.valid_until))
        if self.valid_until<=self.created_at:
            raise ContractError('invalid_held_ue_validity')
        if reservation_version(self.to_dict())!=self.version:
            raise ContractError('held_reservation_content_version_mismatch')
        if (not isinstance(self.runtime_policy_digest, str) or self.runtime_policy_digest
                and (len(self.runtime_policy_digest) != 64 or any(c not in '0123456789abcdef' for c in self.runtime_policy_digest))):
            raise ContractError('invalid_reserved_runtime_policy_digest')

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls,value):
        fields=dict(value)
        fields['counts']=tuple(tuple(x) for x in fields['counts'])
        fields['allocation']=tuple(ReservedUE(**x) for x in fields['allocation'])
        return cls(**fields)

    def active(self,now):
        return self.state=='held' and self.created_at<=now<self.valid_until


def reservation_version(value):
    from backend.onprem.domain.intents.contracts import timestamp
    content=dict(value)
    content.pop('version',None)
    # Preserve the deployed v1 empty-device handle hash across additive migration.
    if not content.get('devices'):
        content.pop('devices',None)
    if not content.get('runtime_policy_digest'):
        content.pop('runtime_policy_digest', None)
    content['allocation']=[dict(row) for row in content['allocation']]
    for row in content['allocation']:
        if not row.get('session_id'):
            row.pop('session_id',None)
    for field in ('created_at','valid_until'):
        content[field]=timestamp(content[field])
    return hashlib.sha256(json.dumps(content,sort_keys=True,separators=(',',':')).encode()).hexdigest()

from backend.onprem.core.time_codec import EVIDENCE_WINDOW, is_fresh
from functools import partial
from backend.onprem.domain.intents.admission_contracts import exact_record_from_dict
from copy import deepcopy
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import compact_json_digest
import math
from backend.onprem.domain.intents.admission_contracts import PopulationParentAuthority

@dataclass(frozen=True)
class ExactSessionReplacement:
    parent:dict
    old_session_key:str
    old_nonces:tuple
    launch_profile_digest:str
    original_record:dict
    demand_profile:dict
    topology_revision:int
    spatial_revision:str

    def __post_init__(self):
        from backend.onprem.domain.evidence.sessions import canonical_session_key
        from backend.onprem.domain.scenarios.spatial import validate_demand_groups
        PopulationParentAuthority.from_dict(self.parent)
        identity=canonical_session_key(self.old_session_key)
        record=json.loads(json.dumps(self.original_record,allow_nan=False))
        device=DeviceAllocation.from_dict(record['device'])
        if (len(device.sessions)!=1 or device.supi!=identity.supi or not self.old_nonces
                or len(set(self.old_nonces))!=len(self.old_nonces) or any(not isinstance(v,str) or not v for v in self.old_nonces)
                or type(self.topology_revision) is not int or self.topology_revision<1
                or not isinstance(self.spatial_revision,str) or not self.spatial_revision
                or len(self.launch_profile_digest)!=64 or len(json.dumps(record))>16384):
            raise ContractError('invalid_exact_geographic_replacement')
        access=record['spatialAccess']
        if (record['demandGroupId']!=access['groupId'] or record['servingCellId']!=access['cellId']
                or any(not isinstance(access.get(k),str) or not access[k] for k in ('groupId','gnbId','cellId','endpoint'))):
            raise ContractError('replacement_original_geo_identity_missing')
        # Reuse the public point geometry validation, never accept endpoint or
        # native proof from the HTTP client as replacement authority.
        event=record.get('scenario','web_browsing')
        from backend.onprem.domain.scenarios.demand import EVENT_SLICES
        if event!='web_browsing' and event not in EVENT_SLICES:raise ContractError('replacement_scenario_missing')
        validate_demand_groups([{'groupId':access['groupId'],'profileId':event,'ueCount':1,
            'sourceLocation':record['sourceLocation']}],
            expected_counts={'web_browsing':int(event=='web_browsing'),**{k:int(k==event) for k in EVENT_SLICES}})
        if set(self.demand_profile)!={'service_type','region','dnn','snssai','logicalSessionId','slice','offered_ul_kbps','offered_dl_kbps'}:
            raise ContractError('replacement_demand_profile_missing')
        if any(type(self.demand_profile[k]) not in (int,float) or not math.isfinite(self.demand_profile[k]) or self.demand_profile[k]<=0
               for k in ('offered_ul_kbps','offered_dl_kbps')):raise ContractError('replacement_offered_load_missing')
        object.__setattr__(self,'old_nonces',tuple(self.old_nonces))
        object.__setattr__(self,'original_record',record)
        object.__setattr__(self,'demand_profile',deepcopy(self.demand_profile))

    to_dict = asdict
    from_dict = classmethod(partial(exact_record_from_dict, error='invalid_replacement_fields'))

    def validate_profile(self,profile):
        original=DeviceAllocation.from_dict(self.original_record['device'])
        proof=self.original_record.get('nativeSessionBaseline',{}).get('proof',{})
        geo=proof.get('spatialRan',{})
        access=self.original_record['spatialAccess']
        frozen=self.original_record.get('nativeDeviceProfile')
        if frozen is not None:
            native_profile=DeviceDriverProfile(**frozen)
            verify_vendor_geography(geo,access,native_profile)
            if native_profile.image_digest!=profile.image_digest:raise ContractError('replacement_native_profile_image_changed')
        elif geo.get('source')!='native-ueransim-single-commissioned-gnb/v1':
            raise ContractError('replacement_native_commissioned_vendor_profile_missing')
        if (type(profile) is not UEAdmissionLaunchProfile or compact_json_digest(profile.to_dict())!=self.launch_profile_digest
                or dict(profile.device_sessions).get(original.access_slice)!=original.sessions
                or next((p for g,s,p in profile.device_session_ids if g==original.access_slice and s==original.sessions[0].session_id),None)
                    !=json.loads(self.old_session_key)[2]
                or geo.get('source') not in {'native-ueransim-single-commissioned-gnb/v1','native-free-ran-ue-single-session/v2'}
                or geo.get('pdr_far_gnb_verified') is not True or geo.get('gnbPodUid')!=access.get('gnbPodUid')
                or geo.get('gnbId')!=access['gnbId'] or proof.get('gnbSearchEndpoint')!=access['endpoint']):
            raise ContractError('replacement_commissioned_profile_changed')

    def added_metadata(self):
        return {k:deepcopy(self.original_record[k]) for k in
            ('spatialAccess','sourceLocation','demandGroupId','servingCellId','scenario') if k in self.original_record} | {'demandProfile':deepcopy(self.demand_profile)}

    def validate_delta(self,delta):
        if len(delta.added_devices)!=1 or len(delta.reserved_sessions)!=1 or delta.removed_device_ids:
            raise ContractError('replacement_exact_single_device_required')
        row=delta.added_records[0]
        if (any(row.get(k)!=v for k,v in self.added_metadata().items())
                or delta.reserved_sessions[0].nonce in self.old_nonces
                or row['supi']==self.original_record['supi']):
            raise ContractError('replacement_reservation_geo_or_nonce_changed')

    def validate_retired(self,records):
        old=self.original_record
        matches=[r for r in records if r['device']['device_id']==old['device']['device_id']]
        fields=('groupId','gnbId','cellId','endpoint')
        if (len(matches)!=1 or matches[0]['device']!=old['device'] or matches[0].get('sourceLocation')!=old['sourceLocation']
                or any(matches[0].get('spatialAccess',{}).get(k)!=old['spatialAccess'].get(k) for k in fields)):
            raise ContractError('replacement_original_device_or_geography_not_retired')


    def validate_published(self,snapshot,delta):
        from backend.onprem.domain.evidence.sessions import session_rows
        from backend.onprem.core.time_codec import seconds
        import time
        self.validate_delta(delta)
        rows=[r for r in session_rows(snapshot) if r['deviceId']==delta.added_devices[0].device_id]
        if len(rows)!=1:raise ContractError('replacement_native_session_missing')
        row=rows[0];old=self.original_record;access=old['spatialAccess']
        if (row['sessionKey']==self.old_session_key
                or any(row.get(k)!=old[k] for k in ('sourceLocation','demandGroupId','servingCellId'))
                or any(row.get(k)!=v for k,v in self.demand_profile.items() if not k.startswith('offered_'))):
            raise ContractError('replacement_published_demand_changed')
        proof=snapshot.get('spatialRan') or (snapshot.get('connectivityEvidence') or {}).get('spatialRan',{})
        bindings=[r for r in proof.get('bindings',()) if r.get('supi')==row['supi']]
        expected_source=self.original_record['nativeSessionBaseline']['proof']['spatialRan']['source']
        if (proof.get('source')!=expected_source or len(bindings)!=1
                or bindings[0].get('gnbId')!=access['gnbId'] or bindings[0].get('servingCellId')!=access['cellId']
                or bindings[0].get('demandGroupId')!=access['groupId'] or not bindings[0].get('gnbPodUid')
                or bindings[0].get('gnbPodUid')!=access.get('gnbPodUid')
                or bindings[0].get('pdr_far_gnb_verified') is not True
                or not is_fresh(seconds(bindings[0].get('observedAt')), time.time(), EVIDENCE_WINDOW)):
            raise ContractError('replacement_native_gnb_proof_changed')
        if self.original_record.get('nativeDeviceProfile'):
            verify_vendor_geography(bindings[0],access,DeviceDriverProfile(**self.original_record['nativeDeviceProfile']))
        return row


def verify_vendor_geography(proof,access,device_profile):
    """A commissioned protocol port, never a caller's compatibility boolean."""
    source={'ueransim':'native-ueransim-single-commissioned-gnb/v1',
        'free-ran-ue':'native-free-ran-ue-single-session/v2'}.get(device_profile.driver)
    allowed=({device_profile.gnb_search_endpoint} if device_profile.driver=='ueransim' else
        set(getattr(device_profile,'commissioned_gnb_endpoints',()))|{device_profile.gnb_search_endpoint})
    if (source is None or proof.get('source')!=source or proof.get('pdr_far_gnb_verified') is not True
            or proof.get('gnbPodUid')!=access.get('gnbPodUid') or proof.get('gnbId')!=access.get('gnbId')
            or access.get('endpoint') not in allowed):
        raise ContractError('replacement_native_vendor_gnb_profile_changed')
    if device_profile.driver=='free-ran-ue' and (proof.get('vendor')!='free-ran-ue'
            or proof.get('gnbSearchEndpoint')!=access['endpoint'] or not proof.get('gnbN3Address')
            or not proof.get('gnbIncarnation') or not proof.get('amfIncarnation')
            or proof.get('peer',{}).get('ngSetupState')!='CONNECTED'):
        raise ContractError('replacement_native_freeran_reciprocal_proof_missing')
    return source
