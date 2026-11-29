"""Validate and schedule the actions of a managed resource plan."""
import json
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any, Mapping
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import finite, required, timestamp




EXECUTION_MODES=('new_sessions_only','reestablish_sessions')


class ActionKind(str, Enum):
    UPDATE_QOS = "update_qos"
    RESIZE_NF = "resize_nf"
    ADD_UPF = "add_upf"
    ASSIGN_SESSIONS = "assign_sessions"
    PROVISION_NODE = "provision_node"
    PLACE_NF = "place_nf"
    DRAIN_AND_REMOVE = "drain_and_remove"
    PLACE_APPLICATION = "place_application"
    REMOVE_APPLICATION = "remove_application"
    DRAIN_APPLICATION = "drain_application"
    BIND_APPLICATION_ENDPOINT = "bind_application_endpoint"
    DRAIN_APPLICATION_ENDPOINT = "drain_application_endpoint"
    REESTABLISH_SESSIONS = "reestablish_sessions"
    START_SERVICE_FLOWS = "start_service_flows"
    STOP_SERVICE_FLOWS = "stop_service_flows"
    SCALE_NF = "scale_nf"
    DEPLOY_GNB = "deploy_gnb"
    REATTACH_UE = "reattach_ue"


@dataclass(frozen=True)
class PlanAction:
    action_id: 'str'
    kind: 'str'
    target_id: 'str'
    parameters: 'dict[str, Any]'
    session_keys: 'tuple[str, ...]' = ()
    depends_on: 'tuple[str, ...]' = ()
    expected_version: 'str' = ""
    timeout_seconds: 'float' = 60
    compensation: 'dict[str, Any]' = field(default_factory=dict)
    cohort_from_action_id: 'str' = ""

    def __post_init__(self):
        for name in ("action_id", "target_id", "expected_version"):
            required(getattr(self, name), name)
        try:
            object.__setattr__(self, "kind", ActionKind(self.kind).value)
        except ValueError as exc:
            raise ContractError("unsupported action") from exc
        if not isinstance(self.cohort_from_action_id, str) or len(self.cohort_from_action_id) > 128:
            raise ContractError("invalid cohort dependency reference")
        finite(self.timeout_seconds, "timeout_seconds", 0.001)
        object.__setattr__(self, "session_keys", tuple(self.session_keys))
        object.__setattr__(self, "depends_on", tuple(self.depends_on))
        if not isinstance(self.parameters, dict) or not isinstance(self.compensation, dict):
            raise ContractError("action parameters/compensation require objects")


def _validate_path_dependencies(actions):
    """Fence traffic-bearing chains; spare deployment alone remains valid.

    Dependency completion is native confirmed readiness in the existing runtime,
    not merely successful dispatch. This structural check grants no path proof.
    """
    by_id = {action.action_id: action for action in actions}
    deployments = {action.target_id: action for action in actions
        if action.kind in {'place_nf', 'add_upf', 'place_application'}}
    def ancestors(action):
        result, todo = set(), list(action.depends_on)
        while todo:
            key = todo.pop()
            if key not in result:
                result.add(key)
                todo.extend(by_id[key].depends_on)
        return result
    for action in actions:
        prior = ancestors(action)
        if action.kind == 'assign_sessions':
            mode = action.parameters.get('mode', 'new_sessions')
            if mode == 'reestablish':
                from backend.onprem.domain.intents.contracts import SessionKey
                try:
                    (old,) = action.session_keys
                    canonical = SessionKey(*json.loads(old)).token
                except (TypeError, ValueError) as error:
                    raise ContractError('single_active_session_required_for_reestablishment') from error
                if old != canonical or action.parameters != {'mode':'reestablish'}:
                    raise ContractError('single_active_session_required_for_reestablishment')
            if (action.parameters.get('migrate_existing') or mode not in {'new_sessions', 'migrate', 'reestablish'}
                    or mode == 'migrate' and not action.session_keys):
                raise ContractError('active_session_migration_unsupported')
            deployed = deployments.get(action.target_id)
            if deployed and deployed.action_id not in prior:
                raise ContractError('session_selection_requires_native_ready_dependency')
        if action.kind == 'bind_application_endpoint':
            app_id = action.parameters.get('application_instance_id')
            upf_id = action.parameters.get('upf_target_id')
            for target in (app_id, upf_id):
                deployed = deployments.get(target)
                if deployed and deployed.action_id not in prior:
                    raise ContractError('endpoint_binding_requires_native_ready_dependency')
            if upf_id in deployments:
                selections = [by_id[key] for key in prior if by_id[key].kind in {'assign_sessions', 'reestablish_sessions'}
                    and by_id[key].target_id == upf_id]
                if len(selections) != 1 or action.cohort_from_action_id != selections[0].action_id:
                    raise ContractError('new_upf_endpoint_requires_exact_selected_cohort')
        if action.kind == 'start_service_flows' and action.target_id in deployments:
            bindings = [by_id[key] for key in prior if by_id[key].kind == 'bind_application_endpoint'
                and by_id[key].parameters.get('application_instance_id') == action.target_id]
            if len(bindings) != 1:
                raise ContractError('new_application_flow_requires_endpoint_binding_dependency')
            if action.cohort_from_action_id != bindings[0].cohort_from_action_id:
                raise ContractError('flow_and_endpoint_selected_cohort_differ')


@dataclass(frozen=True)
class ResourcePlan:
    plan_id: 'str'
    intent_id: 'str'
    intent_revision: 'int'
    observation_id: 'str'
    actions: 'tuple[PlanAction, ...]'
    evidence: 'tuple[str, ...]'
    uncertainty: 'tuple[str, ...]'
    expected_attainment: 'float'
    cost: 'float'
    disruption: 'float'
    change_size: 'float'
    guarantees_preserved: 'bool'
    expires_at: 'float | None'
    model_response_id: 'str' = ''
    model_name: 'str' = ''
    spatial_context_ref: 'str' = ''
    topology_revision: 'int | None' = None
    demand_revision: 'str' = ''
    cohort_digest: 'str' = ''
    path_bindings_ref: 'str' = ''
    offered_load_ref: 'str' = ''
    expected_path_bindings_ref: 'str' = ''
    execution_mode: 'str' = 'new_sessions_only'
    decision_kind: 'str' = 'adjust'
    decision_reason: 'str' = ''

    def __post_init__(self):
        if self.decision_kind not in {'adjust', 'no-op'} or type(self.decision_reason) is not str:
            raise ContractError('invalid_explicit_decision')
        if self.decision_kind == 'no-op' and (self.actions or not self.decision_reason.strip()):
            raise ContractError('explicit_no_op_requires_reason_and_no_actions')
        for name in ("plan_id", "intent_id", "observation_id"):
            required(getattr(self, name), name)
        if type(self.intent_revision) is not int or self.intent_revision < 1:
            raise ContractError("intent_revision must be positive")
        if type(self.guarantees_preserved) is not bool:
            raise ContractError("guarantees_preserved must be boolean")
        for name in ("expected_attainment", "cost", "disruption", "change_size"):
            finite(getattr(self, name), name)
        if self.expected_attainment > 1:
            raise ContractError("expected_attainment must be 0..1")
        for name in ("actions", "evidence", "uncertainty"):
            object.__setattr__(self, name, tuple(getattr(self, name)))
        if self.expires_at is not None:
            object.__setattr__(self, "expires_at", timestamp(self.expires_at))
        for name in ('spatial_context_ref', 'demand_revision', 'cohort_digest', 'path_bindings_ref',
                     'offered_load_ref', 'expected_path_bindings_ref'):
            if not isinstance(getattr(self, name), str) or len(getattr(self, name)) > 1024:
                raise ContractError('invalid plan evidence reference')
        if self.topology_revision is not None and (type(self.topology_revision) is not int or self.topology_revision < 1):
            raise ContractError('invalid plan topology revision')
        if self.execution_mode not in EXECUTION_MODES:
            raise ContractError('unsupported session execution mode')
        seen = set()
        for action in self.actions:
            if action.action_id in seen or not set(action.depends_on) <= seen:
                raise ContractError("duplicate action or unordered/cyclic dependency")
            if action.cohort_from_action_id:
                source = next((a for a in self.actions if a.action_id == action.cohort_from_action_id), None)
                if (action.kind not in {'bind_application_endpoint', 'drain_application_endpoint', 'start_service_flows', 'stop_service_flows'}
                        or source is None or source.action_id not in action.depends_on
                        or source.kind not in {'assign_sessions', 'reestablish_sessions'}):
                    raise ContractError('invalid staged session cohort dependency')
                if source.kind == 'reestablish_sessions' and (not action.session_keys
                        or not set(action.session_keys) <= set(source.session_keys)):
                    raise ContractError('staged rebuild cohort must select exact authorized old sessions')
                if source.kind == 'assign_sessions' and (action.session_keys
                        or source.parameters.get('mode', 'new_sessions') != 'new_sessions'):
                    raise ContractError('staged admission cohort must use the complete new-session binding')
            seen.add(action.action_id)
        if not self.evidence:
            raise ContractError("plan requires observation evidence")
        _validate_path_dependencies(self.actions)

    @classmethod
    def from_dict(cls, data: 'Mapping[str, Any]') -> 'ResourcePlan':
        from backend.onprem.domain.intents.contracts import strict_fields
        strict_fields(data, set(cls.__dataclass_fields__))
        values = dict(data)
        actions = []
        for raw in values.get("actions", ()):
            strict_fields(raw, set(PlanAction.__dataclass_fields__))
            actions.append(PlanAction(**raw))
        values["actions"] = tuple(actions)
        try:
            return cls(**values)
        except TypeError as exc:
            raise ContractError(str(exc)) from exc

    to_dict = asdict

from typing import Callable


EXCLUSIVE = 'exclusive'
SHARED = 'shared'
SCHEDULE_SCHEMA = 'cityverse.plan-schedule/v1'

SESSION_IN_MULTIPLE_ACTIONS = 'scenario.ai_session_in_multiple_actions'
KIND_UNDECLARED = 'scenario.ai_schedule_kind_undeclared'
DEPENDENCY_UNKNOWN = 'scenario.ai_schedule_dependency_unknown'
DEPENDENCY_CYCLE = 'scenario.ai_schedule_dependency_cycle'
SCOPE_INVALID = 'scenario.ai_schedule_scope_invalid'

HOST_GATE = 'host-gate'
CITY_ALLOCATION = 'city-allocation'
UPF_CONTROLLER = 'upf-controller'
# Kinds whose completion changes capacity that a same-plan QoS raise may rely on.
CAPACITY_KINDS = frozenset({'resize_nf', 'scale_nf', 'add_upf', 'assign_sessions'})


def _no_dependency(action, other):
    return None


@dataclass(frozen=True)
class KindRule:
    scopes: Callable
    depends_on: Callable = _no_dependency


def _sessions(action):
    return [('session:' + key, EXCLUSIVE) for key in action.session_keys]


def _qos_depends(action, other):
    # The capacity checker of a QoS raise reads the capacity the other action changes.
    return 'update_qos_waits_for_capacity_change' if other.kind in CAPACITY_KINDS else None


def _assign_depends(action, other):
    if other.kind == 'add_upf' and (other.target_id == action.target_id
                                    or action.expected_version == 'dependency:' + other.action_id):
        return 'assign_sessions_waits_for_add_upf'
    return None


def _reattach_depends(action, other):
    if other.kind == 'deploy_gnb' and action.parameters.get('target_gnb_id') == other.target_id:
        return 'reattach_waits_for_ready_gnb'
    return None


MANAGED_RULES = {
    'deploy_gnb': KindRule(lambda a: [('resource:' + a.target_id, EXCLUSIVE), (HOST_GATE, EXCLUSIVE)]),
    # Short socket write per session; same QoS target is shared (one joint claim/capacity check).
    'update_qos': KindRule(lambda a: [*_sessions(a), ('resource:' + a.target_id, SHARED), (HOST_GATE, SHARED)],
                           _qos_depends),
    # One kubectl patch; the allocation revision CAS admits one resize at a time.
    'resize_nf': KindRule(lambda a: [('resource:' + a.target_id, EXCLUSIVE), (CITY_ALLOCATION, EXCLUSIVE),
                                     (HOST_GATE, SHARED)]),
    # Waits for readyReplicas while holding the host gate.
    'scale_nf': KindRule(lambda a: [('resource:' + a.target_id, EXCLUSIVE), (HOST_GATE, EXCLUSIVE)]),
    'add_upf': KindRule(lambda a: [('resource:' + a.target_id, EXCLUSIVE), (UPF_CONTROLLER, EXCLUSIVE),
                                   (HOST_GATE, EXCLUSIVE)]),
    'assign_sessions': KindRule(lambda a: [*_sessions(a), ('resource:' + a.target_id, EXCLUSIVE),
                                           (UPF_CONTROLLER, EXCLUSIVE), (HOST_GATE, EXCLUSIVE)],
                                _assign_depends),
    'reattach_ue': KindRule(lambda a: [('ue:' + str(a.parameters.get('supi') or a.target_id), EXCLUSIVE),
                                       *_sessions(a), (HOST_GATE, EXCLUSIVE)], _reattach_depends),
}


@dataclass(frozen=True)
class PlanSchedule:
    batches: tuple
    edges: tuple
    scopes: dict = field(default_factory=dict)

    def batch_of(self, action_id):
        return next(i for i, batch in enumerate(self.batches) if action_id in batch)

    def to_dict(self):
        return dict(schema=SCHEDULE_SCHEMA, batches=[list(b) for b in self.batches],
                    edges=[dict(e) for e in self.edges],
                    scopes={k: [dict(scope=s, mode=m) for s, m in v] for k, v in self.scopes.items()})


def _scopes(rule, action):
    rows = []
    for scope, mode in rule.scopes(action):
        if not isinstance(scope, str) or not scope or mode not in (EXCLUSIVE, SHARED):
            raise ContractError(SCOPE_INVALID)
        rows.append((scope, mode))
    return tuple(dict.fromkeys(rows))


def _conflict(left, right):
    modes = {}
    for scope, mode in left:
        modes.setdefault(scope, set()).add(mode)
    for scope, mode in right:
        if scope in modes and EXCLUSIVE in modes[scope] | {mode}:
            return scope
    return None


def build_schedule(actions, rules=None):
    """Validated batches; raises ContractError with a stable code on refusal."""
    rules = MANAGED_RULES if rules is None else rules
    actions = tuple(actions)
    ids = [a.action_id for a in actions]
    if len(set(ids)) != len(ids):
        raise ContractError(DEPENDENCY_UNKNOWN)
    owners = {}
    for action in actions:
        if action.kind not in rules:
            raise ContractError(KIND_UNDECLARED + ':' + action.kind)
        for key in action.session_keys:
            if owners.setdefault(key, action.action_id) != action.action_id:
                raise ContractError(SESSION_IN_MULTIPLE_ACTIONS)
        if not set(action.depends_on) <= set(ids) or action.action_id in action.depends_on:
            raise ContractError(DEPENDENCY_UNKNOWN)
    scopes = {a.action_id: _scopes(rules[a.kind], a) for a in actions}
    edges = []
    for i, first in enumerate(actions):
        for second in actions[i + 1:]:
            if (first.action_id in second.depends_on and rules[first.kind].depends_on(first, second)
                    or second.action_id in first.depends_on and rules[second.kind].depends_on(second, first)):
                raise ContractError(DEPENDENCY_CYCLE)
            if first.action_id in second.depends_on:
                edges.append(dict(before=first.action_id, after=second.action_id, reason='declared_dependency'))
            elif second.action_id in first.depends_on:
                edges.append(dict(before=second.action_id, after=first.action_id, reason='declared_dependency'))
            elif (reason := rules[second.kind].depends_on(second, first)) is not None:
                edges.append(dict(before=first.action_id, after=second.action_id, reason=reason))
            elif (reason := rules[first.kind].depends_on(first, second)) is not None:
                edges.append(dict(before=second.action_id, after=first.action_id, reason=reason))
    # Dependencies fix a total order (plan position breaks ties). Scope conflicts
    # are oriented by that order, so they can never form a cycle with a dependency.
    order = []
    while len(order) < len(ids):
        ready = [a for a in ids if a not in order
                 and all(e['before'] in order for e in edges if e['after'] == a)]
        if not ready:
            raise ContractError(DEPENDENCY_CYCLE)
        order.append(ready[0])
    position = {a: i for i, a in enumerate(order)}
    ordered = {frozenset((e['before'], e['after'])) for e in edges}
    for i, first in enumerate(order):
        for second in order[i + 1:]:
            if frozenset((first, second)) in ordered:
                continue
            scope = _conflict(scopes[first], scopes[second])
            if scope is not None:
                edges.append(dict(before=first, after=second, reason='scope_conflict:' + scope))
    edges.sort(key=lambda e: (position[e['after']], position[e['before']]))
    waiting = {a: {e['before'] for e in edges if e['after'] == a} for a in ids}
    batches, done = [], set()
    while len(done) < len(ids):
        ready = [a for a in order if a not in done and waiting[a] <= done]
        batches.append(tuple(ready))
        done.update(ready)
    return PlanSchedule(tuple(batches), tuple(edges), scopes)
