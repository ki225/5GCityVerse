"""Pure typed native action contracts; no transport or workflow dependencies."""
from backend.onprem.core.time_codec import CONTRACT_MAX_AGE_CEILING_SECONDS, EVIDENCE_MAX_AGE_SECONDS
from dataclasses import asdict, dataclass, field
from typing import Any, Protocol

ACTIONS = ("update_qos", "resize_nf", "add_upf", "assign_sessions",
           "provision_node", "place_nf", "drain_and_remove", "place_application", "remove_application",
           "bind_application_endpoint", "drain_application_endpoint", "reestablish_sessions",
           "start_service_flows", "stop_service_flows", "drain_application", "scale_nf", "reattach_ue", "deploy_gnb")

from backend.onprem.core.errors import ActuationBlocked

@dataclass(frozen=True)
class Capability:
    action: 'str'
    status: 'str'
    reason: 'str' = ""

    to_dict = asdict

@dataclass(frozen=True)
class ActionRequest:
    action: 'str'
    target_id: 'str'
    owner_id: 'str'
    operation_id: 'str'
    expected_version: 'str'
    parameters: 'dict[str, Any]' = field(default_factory=dict)
    session_keys: 'tuple[str, ...]' = ()

    def __post_init__(self):
        if self.action not in ACTIONS:
            raise ValueError("Unknown resource action")
        if any(not isinstance(v, str) or not v or len(v) > 1024 for v in
               (self.target_id, self.owner_id, self.operation_id, self.expected_version)):
            raise ValueError("Resource command requires exact target, owner, operation and version")
        if not isinstance(self.parameters, dict) or len(set(self.session_keys)) != len(self.session_keys):
            raise ValueError("Malformed resource command")
        if any(not isinstance(k, str) or not k for k in self.session_keys):
            raise ValueError("Invalid session key")

    to_dict = asdict

    @classmethod
    def from_dict(cls, value):
        return cls(**{**value, "session_keys": tuple(value.get("session_keys", ()))})

@dataclass
class ActionReceipt:
    request: 'ActionRequest'
    state: 'str'
    before: 'dict' = field(default_factory=dict)
    installed: 'dict' = field(default_factory=dict)
    evidence: 'dict' = field(default_factory=dict)
    started_at: 'float' = 0
    verified_at: 'float | None' = None
    installation_confirmed_at: 'float | None' = None

    to_dict = asdict

    @classmethod
    def from_dict(cls, value):
        return cls(**{**value, "request": ActionRequest.from_dict(value["request"])})

class ResourceProvider(Protocol):
    """Providers own bounded native IO, exact selectors and compare-and-swap."""
    def capabilities(self) -> 'tuple[Capability, ...]': ...
    def inspect(self, request: 'ActionRequest') -> 'dict': ...
    def preflight(self, request: 'ActionRequest', before: 'dict') -> 'dict': ...
    def mutate(self, request: 'ActionRequest', before: 'dict') -> 'dict': ...
    def observe(self, request: 'ActionRequest', mutation: 'dict') -> 'dict': ...
    def confirmed(self, request: 'ActionRequest', observed: 'dict') -> 'bool': ...
    def restore(self, request: 'ActionRequest', before: 'dict', installed: 'dict') -> 'dict': ...

QER_IDENTITY_FIELDS = ('session_key', 'networkScope', 'supi', 'sessionId', 'establishedEpoch', 'smContextRef', 'pfcpSeid', 'upfEpoch', 'sst', 'sd', 'dnn')


class RequestedWorkloadRates(dict):
    """Compiled requested rates, never observed traffic or admission authority."""
    source = 'validated-city-workload/v1'

    def __init__(self, profile, direction_kbps):
        super().__init__((key, sum(value.values())*1000) for key, value in direction_kbps.items())
        self.traffic_profile = profile
        self.direction_bps = {key: {d: rate[d]*1000 for d in ('ul', 'dl')}
                              for key, rate in direction_kbps.items()}


def requested_workload_rates(profile, direction_kbps):
    return RequestedWorkloadRates(profile, direction_kbps)

from backend.onprem.core.errors import ContractError

def _commissioned_upf_name(value):
    from backend.onprem.domain.intents.contracts import resource_name_match
    if not resource_name_match(value, 253):
        raise ContractError('invalid_commissioned_upf_name')
    return value

def _required(value):
    if not isinstance(value,str) or not value or len(value)>1024:
        raise ContractError('incomplete_commissioned_upf_identity')
    return value

@dataclass(frozen=True)
class UpfEvidenceRoute:
    context: str
    namespace: str
    pod_name: str
    strategy: str = 'kubernetes-pod-proxy'
    port: int = 9081

    def __post_init__(self):
        _required(self.context);_commissioned_upf_name(self.namespace);_commissioned_upf_name(self.pod_name)
        if self.strategy!='kubernetes-pod-proxy' or self.port!=9081:
            raise ContractError('uncommissioned_upf_evidence_strategy')


SERVER_PARAMETERS = {
    'start_service_flows': frozenset({'round_id', 'generation'}),
    'stop_service_flows': frozenset({'round_id', 'generation'}),
    'reestablish_sessions': frozenset({'round_id', 'generation', 'expected_population_revision'}),
    'bind_application_endpoint': frozenset({'round_id', 'generation', 'service_type',
        'demand_group_id', 'upf_epoch', 'expected_app_version'}),
}


"""provider contracts responsibilities."""

class SessionQerApi(Protocol):
    def capability(self) -> 'dict': ...
    def inventory(self, session_keys: 'tuple[str, ...]') -> 'dict': ...
    def write(self, identity: 'dict', rates: 'dict', *, owner_id: 'str', operation_id: 'str',
              expected_version: 'str', restore: 'bool', restore_metadata: 'dict | None' = None) -> 'dict': ...


class UpfControlApi(Protocol):
    """Native controller contract; all methods enforce expected-version and owner CAS."""
    def capabilities(self) -> 'dict': ...
    def inspect(self, target_id: 'str') -> 'dict': ...
    def deploy(self, target_id: 'str', *, template_id: 'str', node_id: 'str', owner_id: 'str',
               operation_id: 'str', expected_version: 'str', facility_id: 'str | None' = None) -> 'dict': ...
    def configure_smf(self, target_id: 'str', *, accepting: 'bool', owner_id: 'str',
                      operation_id: 'str', expected_version: 'str') -> 'dict': ...
    def assign(self, target_id: 'str', session_keys: 'tuple[str, ...]', *, mode: 'str', pending_admissions=(),
               owner_id: 'str', operation_id: 'str', expected_version: 'str') -> 'dict': ...
    def remove(self, target_id: 'str', *, owner_id: 'str', operation_id: 'str', expected_version: 'str') -> 'dict': ...
    def restore(self, target_id: 'str', before: 'dict', *, owner_id: 'str', operation_id: 'str',
                expected_version: 'str') -> 'dict': ...


UPF_ACTIONS = ("add_upf", "place_nf", "assign_sessions", "drain_and_remove")


"""route contracts responsibilities."""
from backend.onprem.domain.intents.contracts import canonical_json
import ipaddress
import json
import re

_json = canonical_json


def _text(value):
    if not isinstance(value, str) or not value or len(value) > 1024:
        raise ActuationBlocked('Bounded route identity required')
    return value


@dataclass(frozen=True)
class ServiceRouteBinding:
    binding_id: str
    intent_id: str
    round_id: str
    generation: int
    service_type: str
    demand_group_id: str
    session_key: str
    upf_target_id: str
    upf_epoch: str
    application_instance_id: str
    application_pod_uid: str
    endpoint_id: str
    endpoint_revision: str
    address: str
    port: int
    protocol: str
    receiver_pod: str
    receiver_peer: str
    receiver_address: str
    owner_id: str
    operation_id: str
    version: str
    accepting: bool = True
    direction_ports: dict = field(default_factory=dict)
    direction_containers: dict = field(default_factory=dict)

    def __post_init__(self):
        for name, value in asdict(self).items():
            if name not in {'generation', 'port', 'accepting', 'direction_ports', 'direction_containers'}:
                _text(value)
        from backend.onprem.domain.intents.contracts import SessionKey
        try:
            if SessionKey(*json.loads(self.session_key)).token != self.session_key:
                raise ValueError()
            ipaddress.IPv4Address(self.address)
            ipaddress.IPv4Address(self.receiver_peer)
            ipaddress.IPv4Address(self.receiver_address)
        except (ValueError, TypeError):
            raise ActuationBlocked('Exact session and IPv4 receiver route required') from None
        if (type(self.generation) is not int or self.generation < 1
                or type(self.port) is not int or not 1 <= self.port <= 65535
                or self.protocol != 'udp' or type(self.accepting) is not bool
                or re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}', self.receiver_pod) is None):
            raise ActuationBlocked('Invalid route generation, port or protocol')
        if self.direction_ports or self.direction_containers:
            if (not isinstance(self.direction_ports, dict) or not isinstance(self.direction_containers, dict)
                    or set(self.direction_ports) != {'ul', 'dl'} or set(self.direction_containers) != {'ul', 'dl'}
                    or any(type(p) is not int or not 1 <= p <= 65535 for p in self.direction_ports.values())
                    or len(set(self.direction_ports.values())) != 2 or self.direction_ports['ul'] != self.port
                    or any(not isinstance(c, str) or re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,62}', c) is None
                        for c in self.direction_containers.values()) or len(set(self.direction_containers.values())) != 2):
                raise ActuationBlocked('Exact commissioned directional application ports and containers required')

    to_dict = asdict


from copy import deepcopy
"""Private effect comparison authority; factories alone register minted bridges."""
import weakref
from backend.onprem.domain.intents.contracts import compact_json_digest as digest

_effect_bridges = weakref.WeakSet()

def _bridge_trace_scope(before, after, payload):
    """Only the two journal-owned directional job endpoint projections move."""
    from backend.onprem.domain.scenarios.readiness import observation_job_scopes
    normalized=[]
    for trace, jobs in ((before,payload['old_jobs']), (after,payload['new_jobs'])):
        scope=deepcopy(trace['phase_scope'])
        scope.get('authority',{}).pop('policyRevision',None)
        expected=observation_job_scopes({'actions':[{'kind':'traffic_window','jobs':jobs}]})
        replacement={value:'owned-transition-direction:'+json.loads(value)['direction'] for value in expected}
        actual=scope['jobs']
        if not set(expected)<=set(actual):
            return False
        scope['jobs']=sorted(replacement.get(value,value) for value in actual)
        normalized.append(scope)
    return digest(normalized[0])==digest(normalized[1])

@dataclass(frozen=True, eq=False)
class EffectTransitionBridge:
    """Factory-issued private comparison authority; serialization cannot mint it."""
    transition_id: str
    session_keys: tuple
    request_digest: str
    validated_plan_digest: str
    intent_revision: int
    before_trace_digest: str
    after_trace_digest: str
    interruption_seconds: float
    _payload_json: str

    def matches(self, before_trace, after_trace):
        try:
            return (self in _effect_bridges and digest(before_trace)==self.before_trace_digest
                and digest(after_trace)==self.after_trace_digest
                and _bridge_trace_scope(before_trace,after_trace,json.loads(self._payload_json)))
        except (KeyError,TypeError,ValueError):
            return False

    def to_dict(self):
        # Approval and native proofs remain private; this is not a launch grant.
        return dict(transition_id=self.transition_id,transition_gap_seconds=self.interruption_seconds,
            comparison_scope='same-pdu-endpoint-transition')


"""upf contracts responsibilities."""
from backend.onprem.domain.intents.contracts import compact_json_digest
import math
import uuid

@dataclass(frozen=True)
class CommissionedUpfSlot:
    target_id: str
    pod_name: str
    native_node_ip: str
    template_id: str = ''
    evidence_target: str = ''
    slice_instance_id: str = ''
    evidence_route: UpfEvidenceRoute | None = None
    ue_prefixes: tuple[str,...] = ()

    def __post_init__(self):
        _commissioned_upf_name(self.target_id);_commissioned_upf_name(self.pod_name)
        ipaddress.IPv4Address(self.native_node_ip)
        if self.template_id:_commissioned_upf_name(self.template_id)
        if self.evidence_target:_commissioned_upf_name(self.evidence_target)
        if self.evidence_target and self.evidence_target!=self.target_id:
            raise ContractError('commissioned_upf_exporter_alias_forbidden')
        object.__setattr__(self,'ue_prefixes',tuple(self.ue_prefixes))
        for prefix in self.ue_prefixes:ipaddress.ip_network(prefix,strict=True)
        if self.evidence_route is not None and (type(self.evidence_route) is not UpfEvidenceRoute
                or self.evidence_route.pod_name!=self.pod_name):
            raise ContractError('commissioned_upf_evidence_pod_mismatch')


@dataclass(frozen=True)
class ActiveUpfBinding:
    target_id: str
    pod_uid: str
    native_upf_id: str
    native_node_ip: str
    smf_boot_epoch: str
    kernel_epoch: str
    owner_id: str
    operation_id: str
    journal_revision: int
    version: str
    observed_at: float
    admission_ready: bool = False

    def __post_init__(self):
        _commissioned_upf_name(self.target_id)
        for field in ('pod_uid','smf_boot_epoch','kernel_epoch','version'):
            _required(getattr(self,field))
        if str(uuid.UUID(self.native_upf_id))!=self.native_upf_id:
            raise ContractError('canonical_native_upf_uuid_required')
        ipaddress.IPv4Address(self.native_node_ip)
        if (type(self.journal_revision) is not int or self.journal_revision<0
                or type(self.observed_at) not in (float,int) or not math.isfinite(self.observed_at)
                or type(self.admission_ready) is not bool):
            raise ContractError('invalid_commissioned_upf_revision_or_clock')
        if bool(self.owner_id)!=bool(self.operation_id):
            raise ContractError('incomplete_commissioned_upf_owner')

    to_dict = asdict


@dataclass(frozen=True)
class CommissionedUpfObservation:
    slot: CommissionedUpfSlot
    state: str
    binding: ActiveUpfBinding | None = None
    inflight_pod_uid: str = ''
    native_registered: bool = False

    def __post_init__(self):
        if self.state not in {'reserved','deploying','registered','draining','retired','recovery_required'}:
            raise ContractError('invalid_commissioned_upf_state')
        if self.binding and (self.binding.target_id!=self.slot.target_id
                or self.binding.native_node_ip!=self.slot.native_node_ip):
            raise ContractError('commissioned_upf_slot_binding_mismatch')
        if self.state=='registered' and self.binding is None:
            raise ContractError('registered_upf_binding_required')
        if (type(self.native_registered) is not bool or (self.native_registered and self.binding is None)
                or (self.state=='registered' and not self.native_registered)):
            raise ContractError('registered_upf_census_proof_required')
        if self.binding and self.binding.admission_ready and self.state!='registered':
            raise ContractError('nonregistered_upf_admission_forbidden')


@dataclass(frozen=True)
class RegistrySnapshot:
    observations: tuple[CommissionedUpfObservation,...]
    observed_at: float
    maximum_age_seconds: float = EVIDENCE_MAX_AGE_SECONDS

    def __post_init__(self):
        object.__setattr__(self,'observations',tuple(self.observations))
        rows=self.observations
        if (not 1<=len(rows)<=64 or len({r.slot.target_id for r in rows})!=len(rows)
                or len({r.slot.native_node_ip for r in rows})!=len(rows)
                or len({r.slot.pod_name for r in rows})!=len(rows)
                or type(self.observed_at) not in (int,float) or not math.isfinite(self.observed_at)
                or not 0<self.maximum_age_seconds<=CONTRACT_MAX_AGE_CEILING_SECONDS):
            raise ContractError('ambiguous_or_unbounded_commissioned_upf_registry')
        bindings=self.observation_bindings()
        for field in ('native_upf_id','pod_uid'):
            values=[getattr(b,field) for b in bindings]
            if len(set(values))!=len(values):raise ContractError('commissioned_upf_incarnation_alias')
        prefixes=[ipaddress.ip_network(p,strict=True) for r in rows for p in r.slot.ue_prefixes]
        if any(a.overlaps(b) for i,a in enumerate(prefixes) for b in prefixes[i+1:]):
            raise ContractError('commissioned_upf_prefix_overlap')

    @property
    def revision(self):
        # Sample time is freshness, not identity; do not renew incarnation pins.
        payload=asdict(self)
        payload.pop('observed_at')
        for row in payload['observations']:
            if row['binding']:row['binding'].pop('observed_at')
        return compact_json_digest(payload, allow_nan=True)

    def require_fresh(self,now):
        clocks=[self.observed_at,*[r.binding.observed_at for r in self.observations if r.binding]]
        if any(not 0<=now-at<=self.maximum_age_seconds for at in clocks):
            raise ContractError('commissioned_upf_registry_stale')

    def observation_bindings(self):
        return tuple(r.binding for r in self.observations if r.native_registered)

    def cleanup_bindings(self):
        return tuple(r.binding for r in self.observations if r.binding is not None)

    def to_dict(self):return dict(schema='cityverse.commissioned-upfs/v1',revision=self.revision,**asdict(self))


class CommissionedUpfRegistry:
    """Read-through port; only the trusted lifecycle producer supplies snapshots."""
    def __init__(self,reader):self.reader=reader
    def snapshot(self):
        value=self.reader()
        if type(value) is not RegistrySnapshot:
            raise ContractError('typed_commissioned_upf_registry_required')
        return value


def _upf_name(value):
    from backend.onprem.domain.intents.contracts import resource_name_match
    if not resource_name_match(value, 63):
        raise ActuationBlocked('Exact configured resource name required')
    return value
