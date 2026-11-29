"""Pure cross-intent QoS resolution; callers persist claims transactionally."""
from backend.onprem.core.time_codec import NO_SKEW_WINDOW, is_fresh
from backend.onprem.domain.intents.contracts import canonical_json, compact_json_digest
from dataclasses import asdict, dataclass
import hashlib
import json
import math

from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import finite, required, session_supi
from backend.onprem.domain.intents.scope import Member, PolicyMerger, ServicePolicy


def effective_owner(member: Member) -> str:
    identity = json.dumps(asdict(member), sort_keys=True, separators=(",", ":"))
    return "policy:" + hashlib.sha256(identity.encode()).hexdigest()


@dataclass(frozen=True)
class QoSPolicyClaim:
    intent_id: str
    revision: int
    member: Member
    ul_min_bps: float
    ul_max_bps: float
    dl_min_bps: float
    dl_max_bps: float
    desired_ul_bps: float
    desired_dl_bps: float
    allocation_authority: str

    def __post_init__(self):
        required(self.intent_id, "intent_id")
        required(self.allocation_authority, "allocation_authority")
        if type(self.revision) is not int or self.revision < 1:
            raise ContractError("invalid claim revision")
        if self.member.flow_id:
            raise ContractError("native QER flow discrimination not supported")
        for direction in ("ul", "dl"):
            minimum, maximum, desired = (getattr(self, f"{direction}_{name}_bps") if name in {"min", "max"} else getattr(self, f"desired_{direction}_bps") for name in ("min", "max", "desired"))
            for name, value in (("minimum", minimum), ("maximum", maximum), ("desired", desired)):
                finite(value, name)
            if not minimum <= desired <= maximum:
                raise ContractError("desired allocation outside authorized bounds")

    to_dict = asdict

    @classmethod
    def from_dict(cls, data):
        values = dict(data)
        values["member"] = Member(**values["member"])
        return cls(**values)

    @classmethod
    def from_validated_action(cls, *, intent_id, revision, session_key, action, allocation_authority, ul_min_bps, ul_max_bps, dl_min_bps, dl_max_bps):
        if action.kind != "update_qos" or session_key not in action.session_keys:
            raise ContractError("claim requires explicit validated QoS action membership")
        if action.parameters.get("flow_ids"):
            raise ContractError("native QER flow discrimination not supported")
        rates = action.parameters.get("rates_by_session", {}).get(session_key) or action.parameters.get("rates_kbps")
        if not isinstance(rates, dict) or set(rates) != {"ul", "dl"}:
            raise ContractError("claim requires explicit native rates, not inferred objectives")
        for rate in rates.values():
            if type(rate) is not int or rate < 1:
                raise ContractError("native rate must be positive integer Kbps")
        return cls(intent_id, revision, Member(session_key), ul_min_bps, ul_max_bps, dl_min_bps, dl_max_bps, rates["ul"] * 1000, rates["dl"] * 1000, allocation_authority)


@dataclass(frozen=True)
class EffectiveResourcePolicy:
    member: Member
    owner_id: str
    desired_revision: str
    owners: tuple[tuple[str, int], ...]
    ul_min_bps: float
    ul_max_bps: float
    dl_min_bps: float
    dl_max_bps: float
    rates_kbps: dict

    to_dict = asdict


class EffectivePolicyResolver:
    def reconcile(self, claims: tuple[QoSPolicyClaim, ...]) -> tuple[EffectiveResourcePolicy, ...]:
        grouped, unique = {}, set()
        for claim in claims:
            identity = (claim.intent_id, claim.member)
            if identity in unique:
                raise ContractError("duplicate active claim or intent revision")
            unique.add(identity)
            grouped.setdefault(claim.member, []).append(claim)
        result = []
        for member, active in sorted(grouped.items()):
            merged = {}
            rates = {}
            for direction in ("ul", "dl"):
                policies = tuple(ServicePolicy(c.intent_id, c.revision, (member,), getattr(c, direction + "_min_bps"), getattr(c, direction + "_max_bps")) for c in active)
                effective = PolicyMerger().merge(policies)[0]
                requested = max(getattr(c, "desired_" + direction + "_bps") for c in active)
                chosen = min(effective.maximum_bps, max(effective.minimum_bps, requested))
                kbps = math.floor(chosen / 1000)
                if kbps < 1 or kbps * 1000 < effective.minimum_bps:
                    raise ContractError("native Kbps precision cannot satisfy guarantee")
                merged[direction] = effective
                rates[direction] = kbps
            owners = tuple(sorted((c.intent_id, c.revision) for c in active))
            owner_id = effective_owner(member)
            body = {"owners": owners, "rates_kbps": rates, "bounds": {d: (merged[d].minimum_bps, merged[d].maximum_bps) for d in merged}}
            revision = compact_json_digest(body, allow_nan=True)
            result.append(EffectiveResourcePolicy(member, owner_id, revision, owners, merged["ul"].minimum_bps, merged["ul"].maximum_bps, merged["dl"].minimum_bps, merged["dl"].maximum_bps, rates))
        return tuple(result)

    def release(self, claims: tuple[QoSPolicyClaim, ...], intent_id: str):
        remaining = tuple(c for c in claims if c.intent_id != intent_id)
        return remaining, self.reconcile(remaining)


"""Server-only contextual parameters; models cannot supply these identities."""










"""Current verified service policy definitions, independent of member epochs."""

from backend.onprem.domain.intents.contracts import ServiceIntent


OBSERVE_SOURCE='verified-current-service-policy/v2'
OBSERVE_EFFECTIVE_SOURCE='verified-current-service-policy/v3'
OBSERVE_SCOPE='session-ambr-mbr-and-pdr-cardinality'


@dataclass(frozen=True)
class ObserveNativePolicyDefinition:
    """A verified no-change policy, never a native rate allocation template."""
    intent_id:str
    revision:int
    semantic_hash:str
    baseline_profiles:tuple[dict,...]
    verified_observation_id:str
    effect_evidence_sha256:str

    def to_dict(self):
        return {**asdict(self),'baseline_profiles':list(self.baseline_profiles),
            'source':OBSERVE_SOURCE,'policy_kind':'observe_native','supported':True,
            'allocation_rule':'preserve_native_configuration','observation_scope':OBSERVE_SCOPE}


@dataclass(frozen=True)
class ObserveEffectiveConfigurationDefinition(ObserveNativePolicyDefinition):
    """Nonallocating constraints may observe a positively validated shared policy."""
    def to_dict(self):
        return {**super().to_dict(),'source':OBSERVE_EFFECTIVE_SOURCE,
            'allocation_rule':'observe_effective_configuration','allocating':False,
            'baseline_profiles_role':'unowned-fallback-and-original-restoration-provenance'}


def observe_native(definition):
    return isinstance(definition,dict) and definition.get('policy_kind')=='observe_native'


def validate_observe_native(intent,definition):
    v3=(isinstance(definition,dict) and definition.get('source')==OBSERVE_EFFECTIVE_SOURCE
        and definition.get('allocation_rule')=='observe_effective_configuration'
        and definition.get('allocating') is False
        and definition.get('baseline_profiles_role')=='unowned-fallback-and-original-restoration-provenance')
    v2=(isinstance(definition,dict) and definition.get('source')==OBSERVE_SOURCE
        and definition.get('allocation_rule')=='preserve_native_configuration')
    if (not observe_native(definition) or not (v2 or v3)
            or definition.get('intent_id')!=intent.intent_id or definition.get('semantic_hash')!=semantic_hash(intent)
            or type(definition.get('revision')) is not int or not 1<=definition['revision']<=intent.revision
            or definition.get('observation_scope')!=OBSERVE_SCOPE or definition.get('supported') is not True
            or not isinstance(definition.get('baseline_profiles'),list) or not definition['baseline_profiles']
            or not definition.get('verified_observation_id') or not definition.get('effect_evidence_sha256')
            or definition.get('template') is not None):
        raise ContractError('observe_native_policy_definition_missing_or_stale')
    return definition['baseline_profiles']


def observes_effective_configuration(intent,definition):
    validate_observe_native(intent,definition)
    return definition['source']==OBSERVE_EFFECTIVE_SOURCE


def validate_current_definition(intent,definition):
    return validate_observe_native(intent,definition) if observe_native(definition) else validate_definition(intent,definition)


def _native_profile(row,binding,*,require_unowned):
    """Only the native API's actual exposed fields are compared across members."""
    from uuid import UUID
    if require_unowned and (row.get('owner_id') not in (None,'') or row.get('operation_id') not in (None,'')):
        raise ContractError('observe_native_requires_unowned_current_baseline')
    try:
        if str(UUID(row['upf_id']))!=row['upf_id']:raise ValueError
    except (KeyError,ValueError,TypeError):
        raise ContractError('observe_native_upf_identity_missing') from None
    expected=f"{row.get('smf_boot_epoch')}:{row['upf_id']}:{row.get('upfEpoch')}:{row.get('pfcpSeid')}"
    snssai=f"{row.get('sst')}-{row.get('sd')}"
    if (binding.path_revision!=expected or snssai!=binding.s_nssai or row.get('dnn')!=binding.dnn
            or row.get('session_key')!=binding.key.token or not row.get('upfEpoch')):
        raise ContractError('observe_native_session_path_changed')
    qers=row.get('qers')
    if not isinstance(qers,list) or not 1<=len(qers)<=64:
        raise ContractError('observe_native_current_qer_policy_missing')
    shapes=[]
    for qer in qers:
        pdrs=qer.get('pdrIds')
        if not isinstance(pdrs,list) or not pdrs:raise ContractError('observe_native_pdr_policy_missing')
        shapes.append({**{k:v for k,v in qer.items() if k not in {'id','pdrIds'}},'pdr_count':len(pdrs)})
    return dict(target_id=binding.upf_id,network_scope=binding.key.network_scope,
        native_upf_id=row['upf_id'],upf_epoch=row['upfEpoch'],s_nssai=snssai,dnn=binding.dnn,
        qers=sorted(shapes,key=encoded))


def native_baseline(row,binding):
    return _native_profile(row,binding,require_unowned=True)


def native_effective_configuration(row,binding,policy,receipt):
    """Positive exact installation proof, never recognition by owner prefix."""
    from backend.onprem.domain.evidence.measurements import _ambr_qer
    from backend.onprem.domain.intents.action_contracts import QER_IDENTITY_FIELDS
    request=receipt.get('request',{})
    installed=receipt.get('installed',{}).get('sessions',{}).get(binding.key.token,{})
    if (receipt.get('state') not in {'installation_confirmed','effect_verified'}
            or request.get('action')!='update_qos' or request.get('session_keys') not in ([binding.key.token],(binding.key.token,))
            or request.get('target_id')!=binding.upf_id
            or request.get('owner_id')!=policy.owner_id or row.get('owner_id')!=policy.owner_id
            or not request.get('operation_id') or row.get('operation_id')!=request['operation_id']
            or request.get('parameters')!={'rates_kbps':policy.rates_kbps}
            or row.get('version')!=installed.get('version') or row.get('qers')!=installed.get('qers')
            or any(row.get(f)!=installed.get(f) for f in QER_IDENTITY_FIELDS)
            or _ambr_qer(row['qers'])['mbrKbps']!=policy.rates_kbps):
        raise ContractError('population_observed_effective_native_installation_unproven')
    return dict(profile=_native_profile(row,binding,require_unowned=False),session_key=binding.key.token,
        path_revision=binding.path_revision,owner_id=row['owner_id'],operation_id=row['operation_id'],version=row['version'])


def effective_supports_observer(intent,policy,supi=None):
    """Check enforceable rate constraints; receiver attainment remains pending."""
    for objective in intent.objectives:
        if objective.metric not in {'ul_throughput','dl_throughput'}:continue
        if supi is not None and not objective.applies_to(supi):continue
        if objective.scope!='per_session':
            raise ContractError('population_observe_effective_group_constraint_not_configured')
        rate=policy.rates_kbps[objective.metric.split('_',1)[0]]*1000
        if ((objective.direction=='at_least' and rate<objective.target)
                or (objective.direction=='at_most' and rate>objective.target)):
            raise ContractError('population_observed_effective_policy_violates_objective')


def observer_configuration_cost(validator,intent,policy,target,supi=None):
    """All observers constrain a shared configuration; none obtains a rate claim."""
    if validator is None or intent.definition_issues(validator.authority):
        raise ContractError('population_observe_effective_authority_unproven')
    native=validator.targets.get(('update_qos',target));budget=validator.budgets.get(intent.resource_budget_id)
    if (native is None or budget is None or not native.preserves_guarantees
            or native.disruption_seconds>intent.continuity_policy.maximum_interruption_seconds):
        raise ContractError('population_observe_effective_continuity_unproven')
    effective_supports_observer(intent,policy,supi)
    params={'rates_kbps.ul':policy.rates_kbps['ul'],'rates_kbps.dl':policy.rates_kbps['dl']}
    return native.fixed_cost+sum(params[k]*v for k,v in native.unit_prices.items())


def baseline_supports_minimums(intent,row,supi=None):
    from backend.onprem.domain.evidence.measurements import _ambr_qer
    rates=_ambr_qer(row['qers'])['mbrKbps']
    for objective in intent.objectives:
        if supi is not None and not objective.applies_to(supi):continue
        if (objective.scope=='per_session' and objective.direction=='at_least'
                and objective.metric in {'ul_throughput','dl_throughput'}):
            direction=objective.metric.split('_',1)[0]
            if finite(rates.get(direction),'native baseline MBR',0)*1000<objective.target:
                raise ContractError('observe_native_baseline_below_service_minimum')




def from_verified_hold(intent,plan,effect,before,after,membership,inventory,now,shared=None):
    keys={m.session_token for m in membership.members}
    rows=inventory.get('sessions',{})
    if (plan.actions or not keys or any(m.flow_id for m in membership.members)
            or effect.get('met') is not True or effect.get('protected_services_met') is not True
            or effect.get('owner_id')!=intent.intent_id or set(effect.get('session_keys',()))!=keys
            or inventory.get('source')!='native-upf-qer' or set(rows)!=keys
            or not is_fresh(finite(inventory.get('observed_at'),'native baseline clock',0), now, NO_SKEW_WINDOW)
            or before.configuration_revision!=after.configuration_revision):
        raise ContractError('verified_whole_cohort_hold_required_for_definition')
    bindings={b.key.token:b for b in after.sessions}
    old_versions,new_versions=dict(before.target_versions),dict(after.target_versions)
    profiles={}
    for key in sorted(keys):
        version=inventory.get('session_versions',{}).get(key)
        if not version or old_versions.get(key)!=version or new_versions.get(key)!=version:
            raise ContractError('observe_native_baseline_changed_during_effect')
        if shared and key in shared['records']:
            record=shared['records'][key]
            native_effective_configuration(rows[key],bindings[key],shared['policies'][key],record['receipt'])
            original=record['baseline']['before']['sessions'][key]
            from backend.onprem.domain.intents.action_contracts import QER_IDENTITY_FIELDS
            if any(original.get(f)!=rows[key].get(f) for f in QER_IDENTITY_FIELDS):
                raise ContractError('observe_effective_original_baseline_path_changed')
            # Original preflight receipt supplies restoration provenance; only
            # current independently pinned NF metadata fills its absent fields.
            profile=native_baseline({**rows[key],**original},bindings[key])
        else:profile=native_baseline(rows[key],bindings[key])
        baseline_supports_minimums(intent,rows[key],session_supi(key))
        profile_key=encoded({k:profile[k] for k in ('target_id','network_scope','s_nssai','dnn')})
        if profile_key in profiles and profiles[profile_key]!=profile:
            raise ContractError('observe_native_heterogeneous_baseline')
        profiles[profile_key]=profile
    return ObserveEffectiveConfigurationDefinition(intent.intent_id,intent.revision,semantic_hash(intent),
        tuple(profiles[k] for k in sorted(profiles)),after.observation_id,
        compact_json_digest(effect)).to_dict()


encoded = canonical_json


def semantic_hash(intent):
    if type(intent) is not ServiceIntent:
        raise ContractError('typed_service_policy_definition_required')
    value=intent.to_dict()
    for field in ('revision','valid_from','valid_until'):
        value.pop(field)
    # All selectors/classification, objectives, priority, degradation, continuity,
    # budget and provenance remain part of the authorization identity.
    value['allocation_rule']='demand'
    return compact_json_digest(value)


def from_verified_commit(intent,claims,updates):
    own=[r['claim'] for r in claims if r['claim']['intent_id']==intent.intent_id]
    if not own:
        return None  # Logical empty-group withdrawal must retain desired policy.
    for claim in own:
        key=claim['member']['session_token']
        receipt=updates.get(key,{}).get('receipt',{})
        if receipt.get('state')!='effect_verified' or receipt.get('request',{}).get('session_keys') not in ([key],(key,)):
            return None  # Proposal/installation alone cannot mint a definition.
    templates={encoded({k:v for k,v in claim.items() if k not in {'member','intent_id','revision'}}) for claim in own}
    supported=len(templates)==1
    return dict(source='verified-current-service-policy/v1',intent_id=intent.intent_id,
        revision=intent.revision,semantic_hash=semantic_hash(intent),allocation_rule='demand',
        supported=supported,reason='' if supported else 'heterogeneous_current_service_policy',
        template=json.loads(next(iter(templates))) if supported else None)


def validate_definition(intent,definition):
    if observe_native(definition):
        raise ContractError('observe_native_policy_has_no_rate_template')
    if (not isinstance(definition,dict) or definition.get('source')!='verified-current-service-policy/v1'
            or definition.get('intent_id')!=intent.intent_id or definition.get('semantic_hash')!=semantic_hash(intent)
            or definition.get('allocation_rule')!='demand' or definition.get('revision',0)>intent.revision):
        raise ContractError('current_verified_service_policy_definition_missing_or_stale')
    if definition.get('supported') is not True or not isinstance(definition.get('template'),dict):
        raise ContractError('heterogeneous_current_service_policy')
    return definition['template']


def membership_with_pending(current,*,intent_id,revision,additions=(),removals=(),installed_keys=()):
    """Desired membership is separate from a newly installed receiver effect."""
    def identity(member): return member['session_token'],member.get('flow_id','')
    removed=set(removals)
    wanted={identity(m):dict(m) for m in current.get('members',()) if m['session_token'] not in removed}
    pending={identity(m):dict(m) for m in current.get('pending_members',()) if m['session_token'] not in removed}
    for key in additions:
        member={'session_token':key,'flow_id':''};wanted[identity(member)]=member;pending[identity(member)]=member
    members=[wanted[k] for k in sorted(wanted)]
    waiting=[pending[k] for k in sorted(pending) if k in wanted]
    return dict(intent_id=intent_id,intent_revision=revision,members=members,rejected=current.get('rejected',[]),
        pending_members=waiting,desired_count=len(members),pending_count=len(waiting),
        installed_count=sum(m['session_token'] in set(installed_keys) for m in members),effect_invalidated=bool(members))


def preserve_pending_membership(current,state,incoming,issues):
    """An old/partial observation cannot certify or erase desired new members."""
    if not current.get('effect_invalidated') or state not in {'active','satisfied','degraded'}:
        return state,incoming,issues
    def identities(value):
        return {(m['session_token'],m.get('flow_id','')) for m in (value or {}).get('members',())}
    wanted=identities(current)
    # Only the normal successful whole-cohort verification path clears the
    # marker. Mere active/planning publication, even with all keys, cannot.
    if state=='satisfied' and incoming is not None and identities(incoming)==wanted:
        return state,incoming,issues
    if incoming is not None and identities(incoming)==wanted:
        incoming=dict(incoming,**{k:current[k] for k in ('pending_members','desired_count','pending_count','installed_count','effect_invalidated')})
    else:
        incoming=current
    return ('active' if state=='satisfied' else state),incoming,tuple(dict.fromkeys((*issues,'pending_members:receiver_effect_not_verified')))


