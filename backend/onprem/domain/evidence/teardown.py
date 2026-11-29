"""Exact teardown identities, scopes and immutable native proofs."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, FreshnessWindow, TEARDOWN_MAX_AGE_SECONDS, TICK_SKEW_SECONDS, age_fresh, is_fresh
from backend.onprem.domain.intents.action_contracts import UpfEvidenceRoute
from dataclasses import asdict
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID
import hashlib
import ipaddress
import json
import math
import re
import time


@dataclass(frozen=True)
class OwnedDrainBaseline:
    """Immutable accepted-V2 pre-stop authority, never captured after NAS."""
    round_id:str
    lease:dict
    permit:dict
    original_generation:int
    allocation_sha256:str
    snapshot_sha256:str
    targets_sha256:str
    configuration_seal:str
    source:str='owned-native-drain-baseline/v1'
    upf_topology:object=None

    def __post_init__(self):
        if self.upf_topology is not None:
            if isinstance(self.upf_topology,dict):object.__setattr__(self,'upf_topology',OwnedUpfTopology.from_dict(self.upf_topology))
            if type(self.upf_topology) is not OwnedUpfTopology:raise ValueError('Typed immutable topology pin required')
        from backend.onprem.domain.scenarios.readiness import (
            ServiceIntentTrafficLease,
            IntentTrafficDrainPermit,
        )
        lease=ServiceIntentTrafficLease.from_dict(self.lease)
        permit=IntentTrafficDrainPermit(**self.permit)
        permit.validate(lease,float(permit.observed_at))
        if (self.source!='owned-native-drain-baseline/v1' or type(self.original_generation) is not int
                or self.original_generation<1):
            raise ValueError('Exact original owned drain baseline required')
        object.__setattr__(self,'lease',lease.to_dict())
        object.__setattr__(self,'permit',permit.to_dict())
        for value in (self.round_id,self.configuration_seal):_identifier(value)
        for value in (self.allocation_sha256,self.snapshot_sha256,self.targets_sha256):
            if not isinstance(value,str) or not re.fullmatch('[0-9a-f]{64}',value):
                raise ValueError('Exact owned drain baseline digest required')

    @property
    def digest(self):
        return hashlib.sha256(json.dumps(self.to_dict(),sort_keys=True,separators=(',',':')).encode()).hexdigest()

    def to_dict(self):
        value=asdict(self)
        if self.upf_topology is None:value.pop('upf_topology')
        return value


@dataclass(frozen=True)
class OwnedZeroGenerationStopReceipt:
    """Issued atomically with a normal owned zero write, not a gen+1 guess."""
    baseline:OwnedDrainBaseline
    zero_generation:int
    source:str='owned-zero-generation-stop/v1'

    def __post_init__(self):
        if (type(self.baseline) is not OwnedDrainBaseline or self.source!='owned-zero-generation-stop/v1'
                or type(self.zero_generation) is not int or self.zero_generation<=self.baseline.original_generation):
            raise ValueError('Typed owned zero generation receipt required')

    def to_dict(self):return dict(baseline=self.baseline.to_dict(),zero_generation=self.zero_generation,source=self.source)

    @classmethod
    def from_dict(cls,value):
        values=dict(value);values['baseline']=OwnedDrainBaseline(**values['baseline'])
        return cls(**values)


def _identifier(value):
    if not isinstance(value,str) or not value or len(value)>2048 or any(ord(c)<32 for c in value):
        raise ValueError('Invalid native teardown identity')


def _native_uuid(value):
    if not isinstance(value,str) or str(UUID(value))!=value:
        raise ValueError('Exact canonical native UPF UUID is required')


@dataclass(frozen=True)
class CommissionedUpfBinding:
    logical_target: str
    native_upf_id: str
    node_ip: str
    upf_epoch: str

    def __post_init__(self):
        if self.logical_target not in {'embb','urllc','mmtc','v2x'} and type(self) is not PinnedCommissionedUpfBinding:
            raise ValueError('Unknown commissioned UPF target')
        for name in ('native_upf_id','upf_epoch'):
            _identifier(getattr(self,name))
        _native_uuid(self.native_upf_id)
        ipaddress.ip_address(self.node_ip)


class PinnedCommissionedUpfBinding(CommissionedUpfBinding):
    """Accepted only with the separately validated immutable target topology."""


@dataclass(frozen=True)
class OwnedSession:
    session_key: str
    pdu_session_id: int
    sm_context_ref: str
    smf_epoch: str
    upf_id: str
    upf_epoch: str
    native_upf_id: str
    upf_node_ip: str
    native_owner_id: str | None
    native_operation_id: str | None
    version: str
    pfcp_seid: str

    def __post_init__(self):
        for name in ('session_key','sm_context_ref','smf_epoch','upf_id','upf_epoch','native_upf_id','upf_node_ip'):
            _identifier(getattr(self,name))
        if self.upf_id not in {'embb','urllc','mmtc','v2x'} and type(self) is not PinnedOwnedSession:
            raise ValueError('Session requires an explicit commissioned logical UPF target')
        _native_uuid(self.native_upf_id)
        ipaddress.ip_address(self.upf_node_ip)
        for name in ('native_owner_id','native_operation_id'):
            value=getattr(self,name)
            if value in (None,''):
                object.__setattr__(self,name,None)
            else:
                _identifier(value)
        if not isinstance(self.version,str) or re.fullmatch('[0-9a-f]{64}',self.version) is None:
            raise ValueError('Exact native session version digest is required')
        if (not isinstance(self.pfcp_seid,str) or not self.pfcp_seid.isdecimal()
                or str(int(self.pfcp_seid))!=self.pfcp_seid or not 0<int(self.pfcp_seid)<2**64):
            raise ValueError('Exact native PFCP SEID is required')
        if type(self.pdu_session_id) is not int or not 1<=self.pdu_session_id<=15:
            raise ValueError('Invalid PDU session ID')
        try:
            key=json.loads(self.session_key)
            if (not isinstance(key,list) or len(key)!=4 or type(key[2]) is not int
                    or key[2]!=self.pdu_session_id or self.session_key!=json.dumps(key,separators=(',',':'))):
                raise ValueError()
            for index in (0,1,3):
                _identifier(key[index])
        except (TypeError,ValueError):
            raise ValueError('Canonical session identity must bind scope, SUPI, PDU and establishment epoch') from None

    @classmethod
    def from_native_row(cls,row,*,smf_epoch,upf_bindings):
        """Bind the actual complete native census fields, not a caller-supplied opaque key."""
        try:
            expected=[row['networkScope'],row['supi'],row['sessionId'],row['establishedEpoch']]
            if row['smf_boot_epoch']!=smf_epoch or row['session_key']!=json.dumps(expected,separators=(',',':')):
                raise ValueError()
            bindings=tuple(upf_bindings)
            if len({b.logical_target for b in bindings})!=len(bindings) or len({b.native_upf_id for b in bindings})!=len(bindings) or len({b.node_ip for b in bindings})!=len(bindings):
                raise ValueError()
            matches=[b for b in bindings if (b.native_upf_id,b.node_ip,b.upf_epoch)==(row['upf_id'],row['upf_node_ip'],row['upfEpoch'])]
            if len(matches)!=1:
                raise ValueError()
            return cls(row['session_key'],row['sessionId'],row['smContextRef'],smf_epoch,
                matches[0].logical_target,row['upfEpoch'],row['upf_id'],row['upf_node_ip'],
                row['owner_id'],row['operation_id'],row['version'],row['pfcpSeid'])
        except (KeyError,TypeError,ValueError):
            raise ValueError('Native session census identity or epoch is inconsistent') from None


class PinnedOwnedSession(OwnedSession):
    """Dynamic UPF identity still requires exact membership in target topology."""


@dataclass(frozen=True)
class OwnedAmfContext:
    supi: str
    amf_epoch: str
    amf_ue_ngap_id: str
    ran_ue_ngap_id: str
    access_type: str
    sm_context_refs: tuple[str,...]
    provenance: str

    def __post_init__(self):
        for name in ('supi','amf_epoch','amf_ue_ngap_id','ran_ue_ngap_id'):
            _identifier(getattr(self,name))
        if not self.amf_ue_ngap_id.isdecimal() or not self.ran_ue_ngap_id.isdecimal():
            raise ValueError('Exact native NGAP identifiers are required')
        if self.access_type!='3GPP_ACCESS' or self.provenance!='amf-active-ue-context':
            raise ValueError('Supported native AMF access and provenance are required')
        object.__setattr__(self,'sm_context_refs',tuple(self.sm_context_refs))
        if len(set(self.sm_context_refs))!=len(self.sm_context_refs) or len(self.sm_context_refs)>30:
            raise ValueError('Ambiguous AMF child context references')
        for ref in self.sm_context_refs:
            _identifier(ref)

    @classmethod
    def from_native_row(cls,row,*,amf_epoch):
        """amf_epoch comes from the protected Pod/container/process, never nfInstanceId."""
        try:
            observation=row['ueAmbrObservation']
            if row['Supi']!=observation['supi'] or row['AccessType']!=observation['accessType']:
                raise ValueError()
            return cls(row['Supi'],amf_epoch,observation['amfUeNgapId'],observation['ranUeNgapId'],
                row['AccessType'],tuple(s['SmContextRef'] for s in row['PduSessions']),observation['source'])
        except (KeyError,TypeError,ValueError):
            raise ValueError('Native AMF ownership identity is inconsistent') from None


@dataclass(frozen=True)
class OwnedAssociation:
    association_id: str
    pcf_epoch: str

    def __post_init__(self):
        _identifier(self.association_id)
        _identifier(self.pcf_epoch)

    @classmethod
    def from_native_oam_row(cls,row,*,pcf_epoch,queried_supi,expected_supi):
        """Ownership comes from exact SUPI-filtered OAM; resource GET need not contain SUPI."""
        if queried_supi!=expected_supi or row.get('AccessType')!='3GPP_ACCESS':
            raise ValueError('PCF OAM scope or access type does not match owned UE')
        return cls(row['PolicyAssociationID'],pcf_epoch)


@dataclass(frozen=True)
class OwnedTeardownTarget:
    operation_id: str
    lease_id: str
    owner_id: str
    generation: int
    supi: str
    pod_uid: str
    namespace: str
    container_id: str
    process_epoch: str
    configuration_seal: str
    protected_nf_identities: tuple[tuple[str,str],...]
    sessions: tuple[OwnedSession,...]
    associations: tuple[OwnedAssociation,...]
    amf_context: OwnedAmfContext | None = None
    upf_topology:object=None

    def __post_init__(self):
        if self.upf_topology is not None:
            if isinstance(self.upf_topology,dict):object.__setattr__(self,'upf_topology',OwnedUpfTopology.from_dict(self.upf_topology))
            if type(self.upf_topology) is not OwnedUpfTopology:raise ValueError('Typed immutable topology pin required')
            allowed={r.logical_target:r for r in self.upf_topology.registered}
            if any(s.upf_id not in allowed or (s.native_upf_id,s.upf_node_ip,s.upf_epoch,s.smf_epoch)!=(
                    allowed[s.upf_id].native_upf_id,allowed[s.upf_id].node_ip,allowed[s.upf_id].kernel_epoch,allowed[s.upf_id].smf_epoch)
                    for s in self.sessions):raise ValueError('Session is outside immutable registered topology')
        elif any(s.upf_id not in {'embb','urllc','mmtc','v2x'} for s in self.sessions):
            raise ValueError('Dynamic target requires immutable topology pin')
        for name in ('operation_id','lease_id','owner_id','supi','pod_uid','namespace','container_id','process_epoch','configuration_seal'):
            _identifier(getattr(self,name))
        if type(self.generation) is not int or self.generation<0:
            raise ValueError('Invalid generation')
        object.__setattr__(self,'sessions',tuple(self.sessions))
        object.__setattr__(self,'associations',tuple(self.associations))
        object.__setattr__(self,'protected_nf_identities',tuple(tuple(v) for v in self.protected_nf_identities))
        names={k for k,v in self.protected_nf_identities}
        if not {'amf','smf','pcf','embb','urllc','mmtc','v2x'}<=names or len(names)!=len(self.protected_nf_identities):
            raise ValueError('Complete protected native NF identity fence is required')
        for key,value in self.protected_nf_identities:
            _identifier(key)
            _identifier(value)
        if not 1<=len(self.sessions)<=30 or len({s.session_key for s in self.sessions})!=len(self.sessions):
            raise ValueError('Owned session census must be nonempty and unique')
        if len({s.sm_context_ref for s in self.sessions})!=len(self.sessions):
            raise ValueError('Duplicate SM context')
        if any(json.loads(s.session_key)[1]!=self.supi for s in self.sessions):
            raise ValueError('Native session SUPI does not match owned target')
        if any(s.native_owner_id is not None or s.native_operation_id is not None for s in self.sessions):
            raise ValueError('Native policy ownership must be restored before teardown baseline is pinned')
        if len({a.association_id for a in self.associations})!=len(self.associations):
            raise ValueError('Duplicate policy association')
        if self.amf_context is not None:
            if self.amf_context.supi!=self.supi or not set(self.amf_context.sm_context_refs)<={s.sm_context_ref for s in self.sessions}:
                raise ValueError('AMF context does not belong to the owned UE session census')

    @property
    def digest(self):
        return hashlib.sha256(json.dumps(self.to_dict(),sort_keys=True,separators=(',',':')).encode()).hexdigest()

    def to_dict(self):
        value=asdict(self)
        if self.upf_topology is None:value.pop('upf_topology')
        return value

    @property
    def identity(self):
        value=[self.lease_id,self.generation,self.supi,self.pod_uid]
        return hashlib.sha256(json.dumps(value,separators=(',',':')).encode()).hexdigest()

    @classmethod
    def from_dict(cls,value):
        values=dict(value)
        session_type=PinnedOwnedSession if values.get('upf_topology') is not None else OwnedSession
        values['sessions']=tuple(session_type(**s) for s in values['sessions'])
        values['associations']=tuple(OwnedAssociation(**a) for a in values['associations'])
        if values.get('amf_context') is not None:
            values['amf_context']=OwnedAmfContext(**values['amf_context'])
        return cls(**values)


@dataclass(frozen=True)
class KernelView:
    upf_id: str
    epoch: str
    observed_at: float
    session_count: int
    residual_count: int
    available: bool = True
    source: str = 'gtp5g-netlink'
    errors: tuple[str,...] = ()
    native_upf_id: str = ''
    node_ip: str = ''


@dataclass(frozen=True)
class CurrentTeardownEvidence:
    observed_at: float
    operation_id: str
    lease_id: str
    owner_id: str
    generation: int
    supi: str
    pod_uid: str
    namespace: str
    container_id: str
    process_epoch: str
    configuration_seal: str
    protected_nf_identities: tuple[tuple[str,str],...]
    admissions_closed: bool
    policy_restoration_complete: bool
    amf_absent: bool
    amf_observed_at: float
    ue_terminal: bool
    quiescence_observed_at: float
    smf_complete: bool
    smf_epoch: str
    sessions: tuple[OwnedSession,...]
    pcf_epoch: str
    associations: tuple[str,...]
    kernels: tuple[KernelView,...]
    authority_valid: bool = True
    pcf_complete: bool = True
    smf_observed_at: float = 0
    pcf_observed_at: float = 0
    authority_observed_at: float = 0
    protected_nf_observed_at: float = 0
    upf_bindings: tuple[CommissionedUpfBinding,...] = ()
    amf_context: OwnedAmfContext | None = None
    amf_epoch: str = ''
    amf_complete: bool = True
    amf_context_count: int = 0
    pcf_queried_supi: str = ''
    pcf_access_types: tuple[tuple[str,str],...] = ()
    upf_topology:object=None


class CurrentTeardownReader(Protocol):
    def snapshot(self,target:OwnedTeardownTarget)->CurrentTeardownEvidence: ...


def sha(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()


def authority(lease,permit,expected_generation,original_allocation,snapshot,now):
    from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease, IntentTrafficDrainPermit
    if type(lease) is not ServiceIntentTrafficLease or type(permit) is not IntentTrafficDrainPermit:
        raise EvidenceConflict('Typed owned-generation drain authority required')
    permit.validate(lease,now)
    if (type(expected_generation) is not int or expected_generation<=0 or not isinstance(original_allocation,list)
            or not original_allocation or not isinstance(snapshot,dict)
            or snapshot.get('generation')!=expected_generation or snapshot.get('requestId')!=lease.request_id):
        raise EvidenceConflict('Owned drain original round/generation mismatch')
    receipts=[a for a in snapshot.get('actions',[]) if a.get('kind')=='ue_allocation'
              and a.get('accepted') is True and a.get('reused') is False]
    if len(receipts)!=1 or receipts[0].get('generation')!=expected_generation:
        raise EvidenceConflict('Owned drain needs original non-reused allocation receipt')
    return sha(original_allocation)


def native_zero(evidence,generation,allocation,now=None):
    from backend.onprem.core.errors import EvidenceUnavailable
    from backend.onprem.core.time_codec import seconds
    from backend.onprem.core.settings import SLICES
    now=time.time() if now is None else now
    if (not isinstance(evidence,dict) or evidence.get('schemaVersion')!='cityverse.evidence/v1'
            or evidence.get('generation')!=generation or not is_fresh(seconds(evidence.get('observedAt')), now, EVIDENCE_WINDOW)):
        raise EvidenceUnavailable('Owned drain requires fresh native generation evidence')
    expected_sources={'amf':'free5gc-v4.2.2:namf-oam/v1','smf':'free5gc-v4.2.2:nsmf-oam/v1',
                      'upf':'gtp5g-netlink:four-upf'}
    clocks=[]
    for name in ('ue','amf','smf','upf'):
        row=evidence.get('sources',{}).get(name,{})
        valid_source=(row.get('source') in {'kubernetes-uid:free-ran-ue-tun','kubernetes-uid:ueransim-nr-cli'}
                      if name=='ue' else row.get('source')==expected_sources[name])
        if row.get('available') is not True or not valid_source or not is_fresh(seconds(row.get('observedAt')), now, EVIDENCE_WINDOW):
            raise EvidenceUnavailable('Owned drain native source unavailable or stale')
        clocks.append(seconds(row['observedAt']))
    if evidence['sources']['smf'].get('inventoryComplete') is not True:
        raise EvidenceUnavailable('Owned drain requires complete native SMF inventory')
    for name in ('amf','smf'):
        count=evidence['sources'][name].get('contextCount')
        if type(count) is not int or count!=0:
            raise EvidenceConflict('Owned quarantine drain requires explicit zero native AMF/SMF census')
    if evidence['sources']['amf'].get('scope')!='all-native-amf-registered-contexts':
        raise EvidenceUnavailable('Owned drain requires full native AMF census scope')
    try:
        epochs=json.loads(evidence['sources']['upf']['epoch'])
    except (KeyError,TypeError,ValueError):
        raise EvidenceUnavailable('Owned drain complete kernel epochs unavailable') from None
    if set(epochs)!=set(SLICES) or any(not isinstance(v,str) or not v for v in epochs.values()):
        raise EvidenceUnavailable('Owned drain complete kernel epochs unavailable')
    inventories=evidence['sources']['upf'].get('inventories')
    if not isinstance(inventories,dict) or set(inventories)!=set(SLICES):
        raise EvidenceUnavailable('Owned drain requires all native kernel census counts')
    for name,row in inventories.items():
        if (row.get('epoch')!=epochs[name] or any(type(row.get(k)) is not int or row[k]!=0 for k in ('sessionCount','residualCount'))
                or not is_fresh(seconds(row.get('observedAt')), now, EVIDENCE_WINDOW)):
            raise EvidenceConflict('Owned quarantine drain refuses native kernel sessions/residuals')
        clocks.append(seconds(row['observedAt']))
    supis={r['supi'] for r in allocation}
    rows=evidence.get('ues')
    if not isinstance(rows,list) or len({r.get('supi') for r in rows})!=len(rows):
        raise EvidenceIntegrityFault('Owned drain native identities malformed')
    for row in rows:
        if (row.get('supi') not in supis or row.get('generation')!=generation
                or row.get('amf',{}).get('registered') not in (None,False)
                or row.get('smf',{}).get('established') not in (None,False)
                or row.get('smf',{}).get('sessionCount',0)!=0
                or row.get('smf',{}).get('smContextRef') or row.get('smf',{}).get('sessionId')
                or row.get('upf') or row.get('ue',{}).get('running') is True
                or row.get('traffic',{}).get('success') is True):
            raise EvidenceConflict('Owned quarantine drain refuses active or unattributed native state')
    return min(clocks+[seconds(evidence['observedAt'])])


@dataclass(frozen=True)
class OwnedUpfMember:
    logical_target:str
    registry_target_id:str
    pod_name:str
    pod_uid:str
    process_identity:str
    native_upf_id:str
    node_ip:str
    smf_epoch:str
    kernel_epoch:str
    evidence_route:UpfEvidenceRoute
    owner_id:str
    operation_id:str
    journal_revision:int
    version:str
    state:str
    registered:bool
    admission_ready:bool

    def __post_init__(self):
        for name in ('logical_target','registry_target_id','pod_name'):
            if not isinstance(getattr(self,name),str) or not re.fullmatch('[a-z0-9][a-z0-9-]{0,62}',getattr(self,name)):
                raise ValueError('Exact native topology target required')
        for name in ('pod_uid','process_identity','smf_epoch','kernel_epoch','version','state'):
            value=getattr(self,name)
            if not isinstance(value,str) or not value or len(value)>4096 or any(ord(c)<32 for c in value):
                raise ValueError('Complete physical UPF incarnation required')
        if str(UUID(self.native_upf_id))!=self.native_upf_id:raise ValueError('Canonical UPF UUID required')
        ipaddress.ip_address(self.node_ip)
        route=self.evidence_route if type(self.evidence_route) is UpfEvidenceRoute else UpfEvidenceRoute(**self.evidence_route)
        if route.pod_name!=self.pod_name:raise ValueError('Exact topology Pod proxy route required')
        object.__setattr__(self,'evidence_route',route)
        identity=json.loads(self.process_identity)
        if (not isinstance(identity,list) or len(identity)!=3 or identity[0]!=self.pod_uid
                or not all(isinstance(x,str) and x for x in identity)):
            raise ValueError('Exact Pod/container/process UPF identity required')
        if (type(self.registered) is not bool or type(self.admission_ready) is not bool
                or type(self.journal_revision) is not int or self.journal_revision<0
                or not isinstance(self.owner_id,str) or not isinstance(self.operation_id,str)
                or bool(self.owner_id)!=bool(self.operation_id)):
            raise ValueError('Complete lifecycle authority required')
        if not self.registered and not self.owner_id:raise ValueError('Inactive cleanup UPF must have exact owner')


@dataclass(frozen=True)
class OwnedUpfTopology:
    members:tuple[OwnedUpfMember,...]
    registry_revision:str
    observed_at:float
    source:str='owned-native-upf-topology/v1'

    def __post_init__(self):
        object.__setattr__(self,'members',tuple(self.members))
        if (self.source!='owned-native-upf-topology/v1' or not 1<=len(self.members)<=64
                or not all(type(r) is OwnedUpfMember for r in self.members)
                or not any(r.registered for r in self.members)
                or not isinstance(self.registry_revision,str) or not re.fullmatch('[0-9a-f]{64}',self.registry_revision)
                or type(self.observed_at) not in (int,float) or not math.isfinite(self.observed_at)):
            raise ValueError('Complete bounded attested teardown topology required')
        for name in ('logical_target','registry_target_id','native_upf_id','node_ip','pod_uid','pod_name'):
            values=[getattr(r,name) for r in self.members]
            if len(set(values))!=len(values):raise ValueError('Topology physical alias is forbidden')

    @property
    def identity(self):
        value=self.to_dict();value.pop('observed_at')
        return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':')).encode()).hexdigest()

    @property
    def registered(self):return tuple(r for r in self.members if r.registered)

    @property
    def cleanup(self):return tuple(r for r in self.members if not r.registered)

    def to_dict(self):return asdict(self)

    @classmethod
    def from_dict(cls,value):
        raw=dict(value);raw['members']=tuple(OwnedUpfMember(**r) for r in raw['members'])
        return cls(**raw)


def _time(value):
    return float(value) if type(value) in {int,float} else iso_datetime(value).timestamp()


def _fresh(value,now,age=TEARDOWN_MAX_AGE_SECONDS):
    from backend.onprem.core.errors import TeardownBlocked
    result=_time(value)
    if not age_fresh(now-result, FreshnessWindow(age, TICK_SKEW_SECONDS)):
        raise TeardownBlocked(f'Current native adapter source is stale (age_seconds={now-result:.6f})')
    return result
