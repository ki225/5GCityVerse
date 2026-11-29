"""Define exact session admission identities, route authority and installation receipts."""
from dataclasses import asdict, dataclass
import json
import re
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import required, timestamp, within_validity

class BootstrapBlocked(ContractError):
    pass


class AdmissionBlocked(ContractError):
    pass

@dataclass(frozen=True)
class AdmissionIdentity:
    network_scope: 'str'
    supi: 'str'
    pdu_session_id: 'int'
    nonce: 'str'

    def __post_init__(self):
        required(self.network_scope,'network_scope')
        required(self.supi,'supi')
        if type(self.pdu_session_id) is not int or not 1 <= self.pdu_session_id <= 15:
            raise AdmissionBlocked('PDU session ID must be 1..15')
        if not isinstance(self.nonce,str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}',self.nonce):
            raise AdmissionBlocked('Invalid admission nonce')

    @property
    def token(self):
        return json.dumps([self.network_scope,self.supi,self.pdu_session_id,self.nonce],separators=(',',':'))

def _admission_from_dict(cls, value):
    from backend.onprem.domain.intents.contracts import strict_fields, construct
    strict_fields(value, set(cls.__dataclass_fields__))
    values = dict(value)
    strict_fields(values.get('identity'), set(AdmissionIdentity.__dataclass_fields__))
    values['identity'] = construct(AdmissionIdentity, values['identity'])
    return construct(cls, values)

@dataclass(frozen=True)
class PendingAdmission:
    identity: 'AdmissionIdentity'
    owner_id: 'str'
    target_upf_id: 'str'
    valid_from: 'float'
    valid_until: 'float'

    def __post_init__(self):
        required(self.owner_id,'owner_id')
        required(self.target_upf_id,'target_upf_id')
        object.__setattr__(self,'valid_from',timestamp(self.valid_from))
        object.__setattr__(self,'valid_until',timestamp(self.valid_until))
        if self.valid_until <= self.valid_from:
            raise AdmissionBlocked('Invalid admission validity')

    active = within_validity

    to_dict = asdict

    from_dict = classmethod(_admission_from_dict)

    def to_native_request(self,operation_id,expected_version):
        required(operation_id,'operation_id')
        required(expected_version,'expected_version')
        return {'networkScope':self.identity.network_scope,'supi':self.identity.supi,
                'pduSessionId':self.identity.pdu_session_id,'nonce':self.identity.nonce,
                'ownerId':self.owner_id,'operationId':operation_id,'expectedVersion':expected_version,
                'targetUpfId':self.target_upf_id,'validFrom':self.valid_from,'validUntil':self.valid_until}

@dataclass(frozen=True)
class AdmissionInstallation:
    admission: 'PendingAdmission'
    operation_id: 'str'
    native_version: 'str'
    native_registered_at: 'float'
    native_boot_epoch: 'str'

    def __post_init__(self):
        for name in ('operation_id','native_version','native_boot_epoch'):
            required(getattr(self,name),name)
        object.__setattr__(self,'native_registered_at',timestamp(self.native_registered_at))

    to_dict = asdict

    @classmethod
    def from_dict(cls,value):
        values=dict(value)
        values['admission']=PendingAdmission.from_dict(values['admission'])
        return cls(**values)


import hashlib

class AdmissionRequestNotSent(AdmissionBlocked):
    """Trusted transport rejected this exact request before its first send.

    Socket errors are excluded: beginning send may already have written bytes.
    """
    def __init__(self,request):
        super().__init__('Native admission request proven not sent')
        self.request_identity=(request.get_method(),request.full_url,
            hashlib.sha256(request.data or b'').hexdigest())

    def matches(self,request):
        return self.request_identity==(request.get_method(),request.full_url,
            hashlib.sha256(request.data or b'').hexdigest())


@dataclass(frozen=True)
class NativeSessionAdmissionBinding:
    sm_context_ref: 'str'
    established_epoch: 'str'
    session_key: 'str'
    created_at: 'float'
    upf_id: 'str'
    upf_node_ip: 'str'
    installation_version: 'str'

    def __post_init__(self):
        for name in ('sm_context_ref','established_epoch','session_key','upf_id','upf_node_ip','installation_version'):
            required(getattr(self,name),name)
        object.__setattr__(self,'created_at',timestamp(self.created_at))

    @classmethod
    def from_native(cls,value):
        try:
            return cls(value['smContextRef'],value['establishedEpoch'],value['session_key'],value['created_at'],value['upf_id'],value['upf_node_ip'],value['installation_version'])
        except (KeyError,TypeError) as error:
            raise AdmissionBlocked('Native session creation proof incomplete') from error


@dataclass(frozen=True)
class NativeAdmissionState:
    status: 'str'
    version: 'str'
    owner_id: 'str'
    operation_id: 'str'
    identity: 'AdmissionIdentity'
    target_upf_id: 'str'
    valid_from: 'float'
    valid_until: 'float'
    registered_at: 'float'
    boot_epoch: 'str'
    observed_at: 'float'
    source: 'str'
    binding: 'NativeSessionAdmissionBinding | None' = None
    installation_version: 'str' = ''

    def __post_init__(self):
        if self.status not in {'registered','selected','bound','expired','cancelled'}:
            raise AdmissionBlocked('Unknown native admission status')
        for name in ('version','owner_id','operation_id','target_upf_id','boot_epoch'):
            required(getattr(self,name),name)
        if self.source != 'native-smf-session-admission/v1':
            raise AdmissionBlocked('Native admission source unconfirmed')
        for name in ('valid_from','valid_until','registered_at','observed_at'):
            object.__setattr__(self,name,timestamp(getattr(self,name)))
        if not self.valid_from <= self.registered_at < self.valid_until:
            raise AdmissionBlocked('Native registration outside validity')
        if self.registered_at > self.observed_at:
            raise AdmissionBlocked('Native registration after observation')
        if self.status == 'bound' and self.binding is None:
            raise AdmissionBlocked('Bound status requires native creation proof')
        if not self.installation_version:
            original=self.binding.installation_version if self.binding else self.version if self.status=='registered' else ''
            required(original,'native installation version')
            object.__setattr__(self,'installation_version',original)

    @classmethod
    def from_native(cls,value):
        try:
            identity=AdmissionIdentity(value['network_scope'],value['supi'],value['pdu_session_id'],value['nonce'])
            binding=NativeSessionAdmissionBinding.from_native(value['binding']) if value.get('binding') else None
            return cls(value['status'],value['version'],value['owner_id'],value['operation_id'],identity,value['target_upf_id'],value['valid_from'],value['valid_until'],value['registered_at'],value['boot_epoch'],value['observed_at'],value['source'],binding,value.get('installation_version',''))
        except (KeyError,TypeError) as error:
            raise AdmissionBlocked('Native admission readback incomplete') from error

from backend.onprem.domain.intents.contracts import SessionKey




@dataclass(frozen=True)
class DeferredPendingAdmission:
    """A logical dependency reference, never a native request or guessed UUID."""
    identity: 'AdmissionIdentity'
    owner_id: 'str'
    target_id: 'str'
    dependency_action_id: 'str'
    reservation_id: 'str'
    reservation_version: 'str'
    valid_from: 'float'
    valid_until: 'float'

    def __post_init__(self):
        for field in ('owner_id','target_id','dependency_action_id','reservation_id','reservation_version'):
            required(getattr(self,field),field)
        object.__setattr__(self,'valid_from',timestamp(self.valid_from))
        object.__setattr__(self,'valid_until',timestamp(self.valid_until))
        if self.valid_until<=self.valid_from:raise AdmissionBlocked('Invalid deferred admission validity')

    active = within_validity
    to_dict = asdict

    from_dict = classmethod(_admission_from_dict)


@dataclass(frozen=True)
class SessionAssignment:
    """A future admission is never represented by a fabricated established key."""
    target_id: 'str'
    mode: 'str'
    pending_admissions: 'tuple[PendingAdmission | DeferredPendingAdmission,...]' = ()
    session_keys: 'tuple[str,...]' = ()

    def __post_init__(self):
        required(self.target_id,'assignment target')
        object.__setattr__(self,'pending_admissions',tuple(self.pending_admissions))
        object.__setattr__(self,'session_keys',tuple(self.session_keys))
        if self.mode == 'new_sessions':
            if not self.pending_admissions or self.session_keys:
                raise AdmissionBlocked('New sessions require pending admissions, not established session keys')
            deferred=[type(p) is DeferredPendingAdmission for p in self.pending_admissions]
            if any(deferred) and not all(deferred):raise AdmissionBlocked('Mixed native/deferred admissions')
            targets={p.target_id if type(p) is DeferredPendingAdmission else p.target_upf_id for p in self.pending_admissions}
            identities={(p.identity.network_scope,p.identity.supi,p.identity.pdu_session_id) for p in self.pending_admissions}
            nonces={p.identity.nonce for p in self.pending_admissions}
            if len(targets)!=1 or len(identities)!=len(self.pending_admissions) or len(nonces)!=len(self.pending_admissions):
                raise AdmissionBlocked('Duplicate/ambiguous pending assignment cohort')
        elif self.mode == 'migrate':
            if self.pending_admissions or not self.session_keys or len(set(self.session_keys))!=len(self.session_keys):
                raise AdmissionBlocked('Migration requires exact existing session keys')
            for token in self.session_keys:
                try:
                    values=json.loads(token)
                    if not isinstance(values,list) or len(values)!=4 or SessionKey(*values).token!=token:
                        raise ValueError
                except (ValueError,TypeError):
                    raise AdmissionBlocked('Invalid existing session identity') from None
        else:
            raise AdmissionBlocked('Unsupported assignment mode')

    @classmethod
    def from_action(cls,action):
        if action.kind!='assign_sessions':
            raise AdmissionBlocked('Not a session assignment action')
        if set(action.parameters)-{'mode','pending_admissions'}:
            raise AdmissionBlocked('Unknown assignment parameters')
        pending=tuple((DeferredPendingAdmission if 'dependency_action_id' in v else PendingAdmission).from_dict(v)
            for v in action.parameters.get('pending_admissions',()))
        for p in pending:
            if type(p) is DeferredPendingAdmission and (p.target_id!=action.target_id or p.dependency_action_id not in action.depends_on):
                raise AdmissionBlocked('Deferred admission requires exact target/add dependency')
        return cls(action.target_id,action.parameters.get('mode','new_sessions'),pending,action.session_keys)

    def to_plan_action(self,action_id,expected_version,depends_on=(),timeout_seconds=60):
        from backend.onprem.domain.intents.resource_plan import PlanAction
        parameters={'mode':self.mode}
        if self.pending_admissions:
            parameters['pending_admissions']=[p.to_dict() for p in self.pending_admissions]
        return PlanAction(action_id,'assign_sessions',self.target_id,parameters,self.session_keys,tuple(depends_on),expected_version,timeout_seconds)

    def validate_authority(self,*,owner_id,native_target_upf_id,now,migration_supported=False):
        if self.mode=='migrate':
            if migration_supported is not True:
                raise AdmissionBlocked('Existing session migration is unsupported')
            return
        for admission in self.pending_admissions:
            if type(admission) is DeferredPendingAdmission:
                raise AdmissionBlocked('Deferred admission must be materialized before native preflight')
            if admission.owner_id!=owner_id or admission.target_upf_id!=native_target_upf_id or not admission.active(now):
                raise AdmissionBlocked('Pending assignment owner/target/validity mismatch')

from functools import partial




def _validate_authority(value, identity_fields, size_error, revision_error):
    for key in identity_fields:
        if len(required(getattr(value, key), key)) > 256:
            raise ContractError(size_error)
    if (type(value.intent_revision) is not int or value.intent_revision < 1
            or type(value.generation) is not int or value.generation < 1):
        raise ContractError(revision_error)


def exact_record_from_dict(cls, value, *, error):
    if not isinstance(value, dict) or set(value) != set(cls.__dataclass_fields__):
        raise ContractError(error)
    return cls(**value)


@dataclass(frozen=True)
class NewSessionRouteConstraint:
    parent_operation_id: str
    intent_id: str
    intent_revision: int
    round_id: str
    generation: int
    target_id: str

    def __post_init__(self):
        _validate_authority(self, ('parent_operation_id','intent_id','round_id','target_id'),
            'route constraint identity too large', 'invalid route constraint revision/generation')
    to_dict = asdict
    from_dict = classmethod(partial(exact_record_from_dict, error='invalid route constraint fields'))


@dataclass(frozen=True)
class PopulationParentAuthority:
    parent_operation_id: str
    intent_id: str
    intent_revision: int
    round_id: str
    generation: int

    def __post_init__(self):
        _validate_authority(self, ('parent_operation_id','intent_id','round_id'),
            'parent authority identity too large', 'invalid parent authority revision/generation')
    to_dict = asdict
    from_dict = classmethod(partial(exact_record_from_dict, error='invalid parent authority fields'))
