"""Validate intent contracts against the commissioned city and native session profiles."""
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.scenarios.demand import PROFILE_IDS, PROFILE_SLICES




_NO_FIXED_POPULATION = object()


def configured_profile(logical_session_id, service_type, slice_id=None):
    candidates = {value for value in (logical_session_id, service_type) if value in PROFILE_IDS}
    if len(candidates) > 1:
        raise ContractError('service_profile_classification_conflict')
    profile = next(iter(candidates), '')
    if profile and slice_id is not None and PROFILE_SLICES[profile] != slice_id:
        raise ContractError('service_profile_slice_conflict')
    return profile


def configured_session_profile(spec):
    from backend.onprem.core.settings import SLICES
    slices = [key for key, value in SLICES.items()
              if value['sst'] == spec.sst and int(value['sd'], 16) == spec.sd]
    if len(slices) != 1:
        raise ContractError('service_profile_slice_not_commissioned')
    return configured_profile(spec.session_id, spec.service_type, slices[0])


def bound_city_session_profiles(body, records, *, fixed_population=_NO_FIXED_POPULATION):
    """Bind canonical demand to exact trusted devices; never rename native class.

    Callers must authenticate the held allocation or native generation first.
    Multiple PDU sessions need their own configured canonical classifications;
    a physical UE's requested profile cannot classify all its applications.
    """
    from backend.onprem.domain.scenarios.demand import bind_scenarios
    devices={};counts={};seen=set()
    for row in records:
        identity,ue_id=row['identity'],row['ue_id']
        if not identity or not ue_id or identity in seen:
            raise ContractError('city_workload_exact_session_identity_required')
        seen.add(identity)
        access=row['access_slice']
        if ue_id in devices and devices[ue_id]!=access:
            raise ContractError('city_workload_device_access_slice_conflict')
        devices[ue_id]=access;counts[ue_id]=counts.get(ue_id,0)+1
    fixed={} if fixed_population is _NO_FIXED_POPULATION else {'fixed_population':fixed_population}
    owners={r['supi']:r['scenario'] for r in bind_scenarios(body,
        [{'supi':key,'slice':value} for key,value in devices.items()],**fixed)}
    result={}
    for row in records:
        native=configured_profile(row.get('logical_session_id',''),row['service_type'],row['slice'])
        if counts[row['ue_id']]==1:
            profile=configured_profile(owners[row['ue_id']],row['service_type'],row['slice'])
            if native and native!=profile:
                raise ContractError('service_profile_classification_conflict')
        else:
            profile=native
            # An empty profile still requires the workload compiler's unique
            # native-class/region/slice catalog match. Never reuse the UE label.
        result[row['identity']]=profile
    return result


def matches_service_types(selected, native_type, profile_id=''):
    """Canonical selectors require a canonical classification; legacy is exact.

    Never map baseline to web (or to any other profile) by alias. The caller
    obtains profile_id from an independently bound launch classification.
    """
    if profile_id and profile_id not in PROFILE_IDS:
        raise ContractError('unknown_service_profile_classification')
    if profile_id and native_type in PROFILE_IDS and native_type != profile_id:
        raise ContractError('service_profile_classification_conflict')
    if not selected:
        return True
    return any((profile_id or native_type) == value if value in PROFILE_IDS
               else native_type == value for value in selected)

from backend.onprem.core.time_codec import iso_datetime
from dataclasses import asdict, dataclass, field
from datetime import datetime
from functools import partial
from math import isfinite
import hashlib
import json
import re
from typing import Any, Mapping
from copy import deepcopy
from backend.onprem.domain.intents.managed_actions import _managed_kinds


CITY_START_REQUEST_PREFIX = 'city-start-'


def within_validity(value, now):
    return value.valid_from <= now < value.valid_until


OBJECTIVE_UNITS={'ul_throughput':'bps','dl_throughput':'bps','rtt':'ms','loss':'percent',
    'availability':'percent','demand_satisfaction':'percent'}


OBJECTIVE_STATISTICS=('mean','p95','max','min','sum')


OBJECTIVE_SCOPES=('per_session','per_flow','group')


OBJECTIVE_DIRECTIONS=('at_least','at_most')


def timestamp(value: 'str | float | int | datetime') -> 'float':
    if isinstance(value, bool):
        raise ContractError("invalid timestamp")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ContractError("timestamp requires timezone")
        return value.timestamp()
    if isinstance(value, str):
        try:
            return timestamp(iso_datetime(value))
        except ValueError as error:
            raise ContractError('invalid timestamp') from error
    try:
        result = float(value)
    except (TypeError,ValueError,OverflowError) as error:
        raise ContractError('invalid timestamp') from error
    if not isfinite(result):
        raise ContractError("timestamp must be finite")
    return result


def finite(value: 'Any', name: 'str', minimum: 'float' = 0) -> 'float':
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value) or value < minimum:
        raise ContractError(f"{name} must be finite and >= {minimum}")
    return float(value)


def required(value: 'str', name: 'str') -> 'str':
    if not isinstance(value, str) or not value.strip():
        raise ContractError(f"{name} is required")
    return value


def strict_fields(data: 'Mapping', allowed: 'set[str]') -> 'None':
    if not isinstance(data, Mapping):
        raise ContractError("expected object")
    extra = set(data) - allowed
    if extra:
        raise ContractError(f"unknown fields: {sorted(extra)}")


def construct(cls, values):
    try:
        return cls(**values)
    except TypeError as error:
        raise ContractError('missing or malformed '+cls.__name__) from error


@dataclass(frozen=True)
class Objective:
    metric: 'str'
    target: 'float'
    unit: 'str'
    statistic: 'str'
    scope: 'str'
    window_seconds: 'float'
    provenance: 'str'
    direction: 'str' = "at_least"
    # Optional binding: None/empty keeps the legacy meaning (applies to the whole selector).
    demand_id: 'str | None' = None
    supis: 'tuple[str, ...]' = ()

    def __post_init__(self):
        if isinstance(self.supis, str) or not isinstance(self.supis, (list, tuple)):
            raise ContractError("objective supis requires an array")
        object.__setattr__(self, "supis", tuple(required(v, "objective supi") for v in self.supis))
        if self.demand_id is not None:
            required(self.demand_id, "objective demand_id")
        if (self.demand_id is None) != (not self.supis):
            raise ContractError("objective demand_id and supis must be given together")
        if self.demand_id is not None and len(self.demand_id) > 256:
            raise ContractError("objective demand_id too long")
        if len(set(self.supis)) != len(self.supis) or any(len(v) > 256 for v in self.supis):
            raise ContractError("objective supis must be unique and at most 256 characters")
        if OBJECTIVE_UNITS.get(self.metric) != self.unit:
            raise ContractError("unsupported metric/unit")
        finite(self.target, "target")
        if self.unit == "percent" and self.target > 100:
            raise ContractError("percent exceeds 100")
        if self.statistic not in OBJECTIVE_STATISTICS:
            raise ContractError("unsupported statistic")
        if self.scope not in OBJECTIVE_SCOPES:
            raise ContractError("unsupported objective scope")
        if self.direction not in OBJECTIVE_DIRECTIONS:
            raise ContractError("unsupported direction")
        finite(self.window_seconds, "window_seconds", 0.001)
        required(self.provenance, "objective provenance")

    def applies_to(self, supi: 'str') -> 'bool':
        return not self.supis or supi in self.supis

    def to_dict(self):
        result = asdict(self)
        # Unbound objectives keep the pre-binding wire shape and fingerprint.
        if self.demand_id is None and not self.supis:
            result.pop('demand_id')
            result.pop('supis')
        return result


def session_supi(token: 'str') -> 'str':
    import json
    value = token.split(':', 1)[0] if not token.startswith('[') else token
    try:
        # SessionKey.token is JSON; a flow target appends ':<flow_id>' after it.
        return json.JSONDecoder().raw_decode(token)[0][1]
    except (ValueError, IndexError, TypeError):
        return value


def objective_targets(objective: 'Objective', intent_id: 'str', tokens, flows=()) -> 'tuple[str, ...]':
    """Evaluation targets of one objective; a bound objective keeps only its own UEs."""
    if objective.scope == 'group':
        return (intent_id,)
    chosen = tokens if objective.scope == 'per_session' else flows
    return tuple(t for t in chosen if objective.applies_to(session_supi(t)))


@dataclass(frozen=True)
class Selector:
    regions: 'tuple[str, ...]' = ()
    service_types: 'tuple[str, ...]' = ()
    applications: 'tuple[str, ...]' = ()
    supis: 'tuple[str, ...]' = ()
    slice_ids: 'tuple[str, ...]' = ()

    def __post_init__(self):
        for name in self.__dataclass_fields__:
            values = getattr(self, name)
            if isinstance(values, str) or not isinstance(values, (list, tuple)):
                raise ContractError(f"{name} requires an array")
            object.__setattr__(self, name, tuple(required(v, name) for v in values))
        if not any(getattr(self, n) for n in self.__dataclass_fields__):
            raise ContractError("selector cannot match the entire network implicitly")


@dataclass(frozen=True)
class ContinuityPolicy:
    allow_session_rebuild: 'bool' = False
    maximum_interruption_seconds: 'float' = 0

    def __post_init__(self):
        if type(self.allow_session_rebuild) is not bool:
            raise ContractError("allow_session_rebuild must be boolean")
        finite(self.maximum_interruption_seconds, "maximum_interruption_seconds")


@dataclass(frozen=True)
class PolicyAuthority:
    priority_policy_ids: 'frozenset[str]'
    degradation_policy_ids: 'frozenset[str]'
    resource_budget_ids: 'frozenset[str]'
    allowed_metrics: 'frozenset[str]' = frozenset()

    def __post_init__(self):
        for name in self.__dataclass_fields__:
            object.__setattr__(self, name, frozenset(getattr(self, name)))


@dataclass(frozen=True)
class ScenarioManagedRun:
    """Persisted run identity, never a live execution capability."""

    owner: str
    city_id: str
    config_revision: str
    scenario_run_id: str
    scenario_revision: str
    canonical_digest: str
    definition_digest: str
    traffic_request_id: str
    generation: int
    cohort_digest: str
    policy_digest: str

    def __post_init__(self):
        for name in self.__dataclass_fields__:
            if name != 'generation':
                required(getattr(self, name), name)
        if type(self.generation) is not int or self.generation < 1:
            raise ContractError('managed_run_generation_required')

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, Mapping) or set(value) != set(cls.__dataclass_fields__):
            raise ContractError('managed_run_identity_required')
        return construct(cls, dict(value))


@dataclass(frozen=True)
class ServiceIntent:
    intent_id: 'str'
    revision: 'int'
    source_event_id: 'str'
    selector: 'Selector'
    valid_from: 'float | None'
    valid_until: 'float | None'
    objectives: 'tuple[Objective, ...]'
    priority_policy_id: 'str'
    degradation_policy_id: 'str'
    resource_budget_id: 'str'
    continuity_policy: 'ContinuityPolicy' = field(default_factory=ContinuityPolicy)
    provenance: 'str' = ""
    validity_mode: str = 'time-window'
    managed_run: 'ScenarioManagedRun | None' = None

    def __post_init__(self):
        for name in ("intent_id", "source_event_id", "priority_policy_id", "degradation_policy_id", "resource_budget_id", "provenance"):
            required(getattr(self, name), name)
        if type(self.revision) is not int or self.revision < 1:
            raise ContractError("revision must be a positive integer")
        if self.validity_mode == 'time-window':
            if self.managed_run is not None:
                raise ContractError('time_window_cannot_bind_managed_run')
            object.__setattr__(self, "valid_from", timestamp(self.valid_from))
            object.__setattr__(self, "valid_until", timestamp(self.valid_until))
            if self.valid_until <= self.valid_from:
                raise ContractError("valid_until must follow valid_from")
        elif self.validity_mode == 'scenario-managed':
            if (self.valid_from is not None or self.valid_until is not None
                    or type(self.managed_run) is not ScenarioManagedRun):
                raise ContractError('managed_run_requires_identity_without_time_window')
            if self.source_event_id != self.managed_run.traffic_request_id:
                raise ContractError('managed_run_source_request_differs')
        else:
            raise ContractError('unsupported_intent_validity_mode')
        object.__setattr__(self, "objectives", tuple(self.objectives))
        owner = {}
        for objective in self.objectives:
            for supi in objective.supis:
                if supi not in self.selector.supis:
                    raise ContractError("objective binds a supi outside the selector")
                if owner.setdefault(supi, objective.demand_id) != objective.demand_id:
                    raise ContractError("supi bound to two different demands")

    @classmethod
    def from_dict(cls, data: 'Mapping[str, Any]') -> 'ServiceIntent':
        strict_fields(data, set(cls.__dataclass_fields__))
        values = dict(data)
        selector = values.get("selector", {})
        strict_fields(selector, set(Selector.__dataclass_fields__))
        values["selector"] = construct(Selector,selector)
        objectives = []
        for obj in values.get("objectives", []):
            strict_fields(obj, set(Objective.__dataclass_fields__))
            objectives.append(construct(Objective,obj))
        values["objectives"] = tuple(objectives)
        continuity = values.get("continuity_policy", {})
        strict_fields(continuity, set(ContinuityPolicy.__dataclass_fields__))
        values["continuity_policy"] = construct(ContinuityPolicy,continuity)
        if values.get('managed_run') is not None:
            values['managed_run'] = ScenarioManagedRun.from_dict(values['managed_run'])
        try:
            return cls(**values)
        except TypeError as exc:
            raise ContractError(str(exc)) from exc

    def to_dict(self):
        result = asdict(self)
        result['objectives'] = tuple(o.to_dict() for o in self.objectives)
        # Preserve the existing explicit-window wire contract and fingerprints.
        if self.validity_mode == 'time-window':
            result.pop('validity_mode')
            result.pop('managed_run')
        return result

    def is_active(self, now: 'float') -> 'bool':
        if self.validity_mode == 'scenario-managed':
            # The round authority must validate the persisted binding separately.
            # Deserializing identity cannot restore a live run or mint authority.
            return False
        return self.valid_from <= now < self.valid_until

    def definition_issues(self, authority: 'PolicyAuthority', metrics: 'frozenset[str] | None' = None) -> 'tuple[str, ...]':
        issues = []
        for name, allowed in (("priority_policy_id", authority.priority_policy_ids), ("degradation_policy_id", authority.degradation_policy_ids), ("resource_budget_id", authority.resource_budget_ids)):
            if getattr(self, name) not in allowed:
                issues.append(f"unauthorized:{name}")
        if not self.objectives:
            issues.append("objectives_missing")
        available = authority.allowed_metrics if metrics is None else metrics
        issues.extend(f"unobservable:{o.metric}" for o in self.objectives if o.metric not in available)
        return tuple(issues)


@dataclass(frozen=True, order=True)
class SessionKey:
    network_scope: 'str'
    supi: 'str'
    pdu_session_id: 'int'
    established_epoch: 'str'

    def __post_init__(self):
        for name in ("network_scope", "supi", "established_epoch"):
            required(getattr(self, name), name)
        if type(self.pdu_session_id) is not int or not 1 <= self.pdu_session_id <= 15:
            raise ContractError("PDU session ID must be 1..15")

    @property
    def token(self) -> 'str':
        # JSON prevents delimiter collisions in opaque session identities.
        import json
        return json.dumps([self.network_scope, self.supi, self.pdu_session_id, self.established_epoch], separators=(",", ":"))


def scenario_native_intent_binding(value):
    """Validate a persisted bridge receipt; this alone grants no run authority."""
    fields = {'schemaVersion', 'state', 'principalId', 'scenarioRunId', 'manualRequest',
        'decisionRoundId', 'nativeIntent', 'nativeIntentDigest', 'm01EvidenceRef',
        'm01SnapshotRevision', 'canonicalDigest', 'policyDigest', 'cohort', 'cohortDigest',
        'submissionMetadata', 'submissionFingerprint', 'operationId', 'bindingDigest'}
    if (type(value) is not dict or set(value) != fields
            or value['schemaVersion'] != 'cityverse.scenario-native-intent-binding/v1'
            or value['state'] not in {'pending', 'bound'}):
        raise ContractError('scenario_native_intent_binding_required')
    for name in ('principalId', 'scenarioRunId', 'decisionRoundId', 'm01EvidenceRef',
                 'm01SnapshotRevision', 'canonicalDigest', 'policyDigest'):
        required(value[name], name)
    manual = value['manualRequest']
    if (type(manual) is not dict or set(manual) != {'actor', 'requestRef'}
            or manual['actor'] != value['principalId']):
        raise ContractError('scenario_native_intent_manual_request_required')
    required(manual['requestRef'], 'requestRef')
    intent = ServiceIntent.from_dict(value['nativeIntent'])
    run = intent.managed_run
    if (intent.validity_mode != 'scenario-managed'
            or (run.owner, run.scenario_run_id, run.canonical_digest, run.policy_digest)
            != (value['principalId'], value['scenarioRunId'], value['canonicalDigest'], value['policyDigest'])
            or value['nativeIntentDigest'] != compact_json_digest(intent.to_dict())):
        raise ContractError('scenario_native_intent_payload_changed')
    cohort = value['cohort']
    if (type(cohort) is not list or not cohort or any(type(k) is not str for k in cohort)
            or cohort != sorted(set(cohort))):
        raise ContractError('scenario_native_intent_exact_cohort_required')
    try:
        keys = [SessionKey(*json.loads(k)) for k in cohort]
    except (TypeError, ValueError):
        raise ContractError('scenario_native_intent_exact_cohort_required') from None
    if ([k.token for k in keys] != cohort or run.cohort_digest != compact_json_digest(cohort)
            or value['cohortDigest'] != run.cohort_digest
            or set(intent.selector.supis) != {k.supi for k in keys}):
        raise ContractError('scenario_native_intent_cohort_changed')
    metadata = value['submissionMetadata']
    options = metadata.get('control_options') if type(metadata) is dict else None
    actions = options.get('allowed_actions') if type(options) is dict else None
    if (type(options) is not dict or set(options) != {'allowed_actions'}
            or type(actions) is not list or any(type(a) is not str for a in actions)
            or len(actions) != len(set(actions)) or set(actions) - _managed_kinds()):
        raise ContractError('scenario_native_intent_action_scope_changed')
    expected = dict(scenario_iteration=dict(scenarioRunId=run.scenario_run_id,
        decisionRoundId=value['decisionRoundId'], index=1, policyDigest=run.policy_digest),
        control_options=options,
        expected_traffic_request_id=run.traffic_request_id, traffic_admission_state='accepted')
    # Existing control scope is preserved; the bridge grants no mutation.
    if metadata != expected or value['submissionFingerprint'] != compact_json_digest(metadata):
        raise ContractError('scenario_native_intent_submission_changed')
    if ((value['state'] == 'pending' and value['operationId'] is not None)
            or (value['state'] == 'bound' and not isinstance(value['operationId'], str))
            or value['state'] == 'bound' and not value['operationId']):
        raise ContractError('scenario_native_intent_operation_required')
    if value['bindingDigest'] != compact_json_digest({k: v for k, v in value.items() if k != 'bindingDigest'}):
        raise ContractError('scenario_native_intent_binding_changed')
    return intent


def _current_scenario_intent_binding(intent, *, owner, authority, producer, binding, required_state):
    """Require the actual current run plus its durable bound native payload."""
    saved = scenario_native_intent_binding(binding)
    control = authority.get('controlReceipt') or {}
    traffic = control.get('trafficEvidence') or {}
    run = saved.managed_run
    receipt = producer.get('startupReceipt') or {}
    if (type(intent) is not ServiceIntent or intent.to_dict() != saved.to_dict()
            or binding['state'] != required_state or owner != run.owner
            or authority.get('principalId') != owner or authority.get('roundId') != run.scenario_run_id
            or authority.get('state') in {'idle', 'releasing_current', 'shutting_down'}
            or control.get('nativeIntentBinding') != binding or control.get('abort') is not None
            or control.get('phase') in {'aborted', 'waiting-user'} or control.get('handoff') is not None
            or producer.get('roundId') != run.scenario_run_id
            or producer.get('generation') != run.generation or producer.get('stage') == 'completed'
            or producer.get('applicationHandoff')
            or producer.get('requestId') != run.traffic_request_id
            or not run.traffic_request_id.startswith(CITY_START_REQUEST_PREFIX)
            or producer.get('cityScenarioDefinitionDigest') != run.definition_digest
            or receipt.get('configRevision') != run.config_revision
            or receipt.get('scenarioRevision') != run.scenario_revision
            or traffic.get('kind') != 'application-workload' or type(traffic.get('activeUes')) is not int
            or traffic['activeUes'] < 1 or traffic.get('evidenceRef') != binding['m01EvidenceRef']
            or traffic.get('snapshotRevision') != binding['m01SnapshotRevision']
            or traffic.get('policyDigest') != run.policy_digest):
        raise ContractError('scenario_native_intent_current_binding_required')
    return deepcopy(binding)


def validate_managed_intent_binding(intent, *, owner, authority, producer, binding):
    return _current_scenario_intent_binding(intent, owner=owner, authority=authority,
        producer=producer, binding=binding, required_state='bound')


def validate_reserved_native_intent_binding(intent, *, owner, authority, producer, binding):
    """Pending source qualification only; not a bound native intent capability."""
    return _current_scenario_intent_binding(intent, owner=owner, authority=authority,
        producer=producer, binding=binding, required_state='pending')


@dataclass(frozen=True)
class FlowBinding:
    flow_id: 'str'
    application_id: 'str'
    qfi: 'int'
    classification_source: 'str'
    separable: 'bool' = False

    def __post_init__(self):
        for name in ("flow_id", "application_id", "classification_source"):
            required(getattr(self, name), name)
        if type(self.qfi) is not int or not 1 <= self.qfi <= 63:
            raise ContractError("QFI must be 1..63")
        if type(self.separable) is not bool:
            raise ContractError("separable must be boolean")


@dataclass(frozen=True)
class SessionBinding:
    key: 'SessionKey'
    s_nssai: 'str'
    dnn: 'str'
    smf_id: 'str'
    upf_id: 'str'
    slice_instance_id: 'str'
    region: 'str'
    service_type: 'str'
    path_revision: 'str'
    flows: 'tuple[FlowBinding, ...]' = ()
    service_profile_id: 'str' = ""
    spatial_regions: 'tuple[str,...]' = ()

    def __post_init__(self):
        if (isinstance(self.spatial_regions,str) or len(self.spatial_regions)>32
                or any(not isinstance(v,str) or re.fullmatch(r'building:[A-Za-z0-9_.:-]{1,100}',v) is None for v in self.spatial_regions)
                or len(set(self.spatial_regions))!=len(self.spatial_regions)):
            raise ContractError('invalid_session_spatial_regions')
        object.__setattr__(self,'spatial_regions',tuple(self.spatial_regions))
        if self.service_profile_id:
            matches_service_types((), self.service_type, self.service_profile_id)
        for name in ("s_nssai", "dnn", "smf_id", "upf_id", "slice_instance_id", "path_revision"):
            required(getattr(self, name), name)
        object.__setattr__(self, "flows", tuple(self.flows))
        if len({f.flow_id for f in self.flows}) != len(self.flows):
            raise ContractError("duplicate flow identity")


def resource_name_match(value, maximum_length):
    if not isinstance(value, str) or not 1 <= len(value) <= maximum_length:
        return None
    return re.fullmatch(r'[a-z0-9][a-z0-9.-]*', value)


canonical_json = partial(json.dumps, sort_keys=True, separators=(',', ':'), allow_nan=False)


def json_digest(value, *, compact, allow_nan=False):
    options = {'separators': (',', ':')} if compact else {}
    return hashlib.sha256(json.dumps(value, sort_keys=True, allow_nan=allow_nan,
        **options).encode()).hexdigest()


compact_json_digest = partial(json_digest, compact=True)


spaced_json_digest = partial(json_digest, compact=False)


class IntentConflict(ValueError):
    pass


class AttachmentDefinitionError(ContractError):
    def __init__(self, code, detail):
        super().__init__(detail)
        self.code, self.detail = code, detail


def closed(properties):
    return {'type':'object','properties':properties,'required':list(properties),'additionalProperties':False}
