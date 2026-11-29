"""Execute the bounded planner and its ordered action schedule."""
from backend.onprem.domain.intents.contracts import (
    objective_targets,
    PolicyAuthority,
    ServiceIntent,
    finite,
    timestamp,
)
from dataclasses import dataclass, field
import time
import math
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.scope import ServiceMembership
from backend.onprem.domain.evidence.observations import ObservationSnapshot, evaluate_objective
from backend.onprem.domain.intents.resource_plan import PlanAction, ResourcePlan
from backend.onprem.domain.intents.planning_window import PlanningError


@dataclass(frozen=True)
class Diagnosis:
    bottleneck: 'str'
    resource_id: 'str'
    evidence: 'tuple[str, ...]'
    suggested_actions: 'tuple[str, ...]'


class DiagnosticEngine:
    """Diagnostic hints are conditional evidence, never installation authority."""
    def diagnose(self, snapshot: 'ObservationSnapshot', now: 'float | None' = None) -> 'tuple[Diagnosis, ...]':
        now = time.time() if now is None else now
        grouped: 'dict[str, dict[str, float]]' = {}
        windows = {}
        sources={}
        for metric in snapshot.fresh_metrics(now):
            # Input unit contracts prevent comparing percentages with core counts.
            units = {"offered_bps": "bps", "received_bps": "bps", "qer_cap_bps": "bps", "path_capacity_bps": "bps", "cpu_throttled_percent": "percent", "node_free_cpu": "cores", "nf_pending_cpu": "cores", "link_utilization_percent": "percent", "rtt": "ms", "rtt_target": "ms"}
            for direction in ('ul','dl'):
                units.update({name:'bps' for name in (direction+'_offered_bps',direction+'_received_bps',
                    'qer_'+direction+'_cap_bps','path_'+direction+'_capacity_bps')})
            if metric.unit == units.get(metric.name):
                grouped.setdefault(metric.resource_id, {})[metric.name] = metric.value
                windows[(metric.resource_id,metric.name)]=(metric.observed_at,metric.window_seconds)
                sources[(metric.resource_id,metric.name)]=metric.source
        result = []
        for resource, m in sorted(grouped.items()):
            offered, received, cap, capacity = (m.get(k) for k in ("offered_bps", "received_bps", "qer_cap_bps", "path_capacity_bps"))
            if None not in (offered, received, cap, capacity) and received < offered and cap < min(offered,capacity):
                result.append(Diagnosis("policy_limited", resource, ("offered_bps", "received_bps", "qer_cap_bps", "path_capacity_bps"), ("update_qos",)))
            for direction in ('ul','dl'):
                names=(direction+'_offered_bps',direction+'_received_bps',
                       'qer_'+direction+'_cap_bps','path_'+direction+'_capacity_bps')
                values=tuple(m.get(k) for k in names)
                coherent=windows.get((resource,names[0]))==windows.get((resource,names[1]))
                if (not coherent and snapshot.spatial_context.get('source')=='typed-native-scenario-workload'
                        and sources.get((resource,names[0]))=='native-iperf3-sender'
                        and sources.get((resource,names[1]))=='native-iperf3-receiver'):
                    from backend.onprem.domain.evidence.intent_observations import declared_directions
                    if (resource,direction) in declared_directions(snapshot,{resource}):
                        # Both intervals were matched by job, PDU, cookie and interval index
                        # at collection. Sender and receiver retain independent source clocks.
                        a,da=windows[(resource,names[0])];b,db=windows[(resource,names[1])]
                        coherent=min(a,b)-max(a-da,b-db)>=.98*max(da,db)
                if (coherent and None not in values and values[1]<values[0] and values[2]<min(values[0],values[3])):
                    # One direction's native window is sufficient; no invented
                    # combined bidirectional measurement is needed.
                    result.append(Diagnosis('policy_limited',resource,names,('update_qos',)))
                if (coherent and m.get('cpu_throttled_percent',0)>0
                        and values[0] is not None and values[1] is not None and values[1]<values[0]):
                    result.append(Diagnosis('cpu_quota_limited',resource,
                        ('cpu_throttled_percent',names[0],names[1]),('resize_nf','add_upf')))
            if m.get("cpu_throttled_percent", 0) > 0 and offered is not None and received is not None and received < offered:
                result.append(Diagnosis("cpu_quota_limited", resource, ("cpu_throttled_percent", "offered_bps", "received_bps"), ("resize_nf", "add_upf")))
            if "nf_pending_cpu" in m and "node_free_cpu" in m and m["nf_pending_cpu"] > m["node_free_cpu"]:
                result.append(Diagnosis("node_capacity_limited", resource, ("nf_pending_cpu", "node_free_cpu"), ("provision_node", "place_nf")))
            if m.get("link_utilization_percent", 0) >= 95 and "rtt" in m and "rtt_target" in m and m["rtt"] > m["rtt_target"]:
                result.append(Diagnosis("path_limited", resource, ("link_utilization_percent", "rtt", "rtt_target"), ("place_nf", "assign_sessions")))
        if not result:
            result.append(Diagnosis("insufficient_evidence", "", ("collect_missing_service_and_resource_metrics",), ()))
        return tuple(result)


@dataclass(frozen=True)
class PlanContext:
    intent: 'ServiceIntent'
    snapshot: 'ObservationSnapshot'
    membership: 'ServiceMembership'
    authority: 'PolicyAuthority'
    configured_actions: 'frozenset[str]'
    allowed_targets: 'frozenset[str]'
    maximum_cost: 'float'
    now: 'float'
    maximum_actions: 'int' = 16
    allow_session_migration: 'bool' = False
    # Trusted calculator/validator supplies IDs; a model boolean is not proof.
    validated_plan_ids: 'frozenset[str]' = frozenset()
    reserved_identities: 'frozenset[str]' = frozenset()
    # Process-local source query, never populated by public/model JSON.
    managed_intent_guard: object = field(default=None, repr=False, compare=False)

    def __post_init__(self):
        finite(self.maximum_cost, "maximum_cost")
        timestamp(self.now)
        if type(self.maximum_actions) is not int or not 1 <= self.maximum_actions <= 256:
            raise ContractError("maximum_actions must be 1..256")
        if type(self.allow_session_migration) is not bool:
            raise ContractError("allow_session_migration must be boolean")


def staged_precondition(plan: 'ResourcePlan', action: 'PlanAction') -> 'tuple[str, str]':
    """Only explicit same-resource version bindings or exact node placement defer IO."""
    actions = {a.action_id:a for a in plan.actions}
    version_source = ''
    node_source = ''
    if action.expected_version.startswith('dependency:'):
        version_source = action.expected_version.removeprefix('dependency:')
        source = actions.get(version_source)
        if (source is None or source.action_id not in action.depends_on or source.target_id != action.target_id
                or source.kind not in {'add_upf','place_nf','assign_sessions','resize_nf','place_application','bind_application_endpoint','drain_application_endpoint','drain_application'}):
            raise PlanningError('invalid_dependency_version_binding')
    if action.kind in {'add_upf','place_nf','place_application'}:
        for dependency in action.depends_on:
            source = actions[dependency]
            if source.kind == 'provision_node':
                if action.parameters.get('node_id') != source.target_id:
                    raise PlanningError('placement_dependency_node_mismatch')
                node_source = dependency
    return version_source,node_source


class ConstrainedPlanner:
    def rejection_reasons(self, plan: 'ResourcePlan', context: 'PlanContext') -> 'tuple[str, ...]':
        reasons = list(context.intent.definition_issues(context.authority))
        active = context.intent.is_active(context.now)
        if context.intent.validity_mode == 'scenario-managed':
            try:
                _require_managed_current(context.intent, context.managed_intent_guard)
                active = True
            except Exception:
                active = False
        if not active:
            reasons.append("intent_inactive")
        if plan.intent_id != context.intent.intent_id or plan.intent_revision != context.intent.revision or plan.observation_id != context.snapshot.observation_id:
            reasons.append("stale_plan")
        if context.intent.validity_mode == 'scenario-managed':
            valid_window = (active and plan.expires_at is None
                and math.isfinite(context.snapshot.observed_at) and context.snapshot.observed_at <= context.now)
        else:
            valid_window = (plan.expires_at is not None
                and 0 <= context.now - context.snapshot.observed_at <= context.snapshot.maximum_age_seconds
                and context.now < plan.expires_at)
        if not valid_window:
            reasons.append("stale_observation_or_plan")
        if context.membership.intent_id != context.intent.intent_id or context.membership.intent_revision != context.intent.revision:
            reasons.append("stale_membership")
        if context.membership.rejected:
            reasons.append("unresolved_members")
        if not context.membership.members and not context.reserved_identities:
            reasons.append("no_members")
        if plan.cost > context.maximum_cost:
            reasons.append("budget_exceeded")
        if not plan.guarantees_preserved:
            reasons.append("guarantees_violated")
        if plan.actions and plan.plan_id not in context.validated_plan_ids:
            reasons.append("resource_policy_validation_missing")
        if len(plan.actions) > context.maximum_actions:
            reasons.append("too_many_actions")
        if (plan.execution_mode == 'reestablish_sessions' or any(a.kind == 'reestablish_sessions' for a in plan.actions)) and not context.intent.continuity_policy.allow_session_rebuild:
            reasons.append('session_rebuild_forbidden')
        for name in ('spatial_context_ref', 'topology_revision', 'demand_revision', 'cohort_digest', 'path_bindings_ref', 'offered_load_ref'):
            observed = getattr(context.snapshot, name, None)
            proposed = getattr(plan, name, None)
            if observed not in (None, '') and proposed != observed:
                reasons.append('stale_' + name)
        if plan.disruption > context.intent.continuity_policy.maximum_interruption_seconds:
            reasons.append("continuity_violated")
        session_keys = {m.session_token for m in context.membership.members}
        observed_keys = {s.key.token for s in context.snapshot.sessions}
        if not session_keys <= observed_keys:
            reasons.append("membership_session_missing")
        for action in plan.actions:
            if context.reserved_identities and action.kind!='assign_sessions':
                reasons.append('pretraffic_action_not_supported')
            if action.kind not in context.configured_actions:
                reasons.append(f"not_configured:{action.kind}")
            if action.target_id not in context.allowed_targets:
                reasons.append(f"unauthorized_target:{action.target_id}")
            if not set(action.session_keys) <= session_keys:
                reasons.append("foreign_session")
            if action.kind == "assign_sessions" and (action.parameters.get("migrate_existing") or action.parameters.get('mode') == 'migrate') and not context.allow_session_migration:
                reasons.append("migration_unsupported")
            if action.kind == 'assign_sessions' and action.parameters.get('mode') == 'reestablish':
                if (context.intent.validity_mode != 'scenario-managed' or not context.allow_session_migration
                        or not context.intent.continuity_policy.allow_session_rebuild
                        or context.intent.continuity_policy.maximum_interruption_seconds <= 0):
                    reasons.append('session_rebuild_forbidden')
            if action.kind == "update_qos" and not action.session_keys:
                reasons.append("qos_sessions_missing")
            if action.parameters.get("rebuild_sessions") and not context.intent.continuity_policy.allow_session_rebuild:
                reasons.append("session_rebuild_forbidden")
        if context.reserved_identities:
            reserved=[]
            try:
                from backend.onprem.domain.intents.admission_contracts import SessionAssignment
                for action in plan.actions:
                    assignment=SessionAssignment.from_action(action)
                    if assignment.mode!='new_sessions' or action.session_keys:
                        raise ContractError('Only new-session pending selections are supported')
                    for admission in assignment.pending_admissions:
                        if (admission.owner_id!=context.intent.intent_id or not admission.active(context.now)
                                or admission.valid_from<context.intent.valid_from or admission.valid_until>context.intent.valid_until):
                            raise ContractError('Reserved selection owner or validity changed')
                        reserved.append(admission.identity.token)
                if len(reserved)!=len(set(reserved)) or set(reserved)!=context.reserved_identities:
                    reasons.append('reserved_session_coverage_changed')
            except (ContractError,TypeError,ValueError,KeyError):
                reasons.append('reserved_session_selection_invalid')
        qos_actions = tuple(a for a in plan.actions if a.kind == "update_qos")
        if qos_actions:
            covered = {key for a in qos_actions for key in a.session_keys}
            if covered != session_keys:
                reasons.append("partial_group_qos_coverage")
            for session in context.snapshot.sessions:
                if session.key.token not in covered:
                    continue
                selected = {m.flow_id for m in context.membership.members if m.session_token == session.key.token}
                if "" not in selected and selected != {f.flow_id for f in session.flows}:
                    reasons.append("unsupported_qos_flow_granularity")
        if not plan.actions:
            for objective in context.intent.objectives:
                targets = tuple(sorted(objective_targets(objective, context.intent.intent_id, session_keys,
                    tuple(m.session_token + ":" + m.flow_id for m in context.membership.members if m.flow_id))))
                if evaluate_objective(objective, context.snapshot, targets, context.now).status != "passed":
                    reasons.append("hold_without_verified_attainment")
        return tuple(sorted(set(reasons)))

    def select(self, candidates: 'tuple[ResourcePlan, ...]', context: 'PlanContext') -> 'ResourcePlan':
        feasible = [p for p in candidates if not self.rejection_reasons(p, context)]
        if not feasible:
            errors = sorted({r for p in candidates for r in self.rejection_reasons(p, context)})
            raise PlanningError("no_feasible_plan:" + ",".join(errors or ["no_candidates"]))
        return min(feasible, key=lambda p: (-p.expected_attainment, p.disruption, p.cost, p.change_size, p.plan_id))


def _require_managed_current(intent, reader):
    from .discussion_contracts import current_managed_binding
    try:
        return current_managed_binding(intent, reader)
    except ContractError as exc:
        raise PlanningError(str(exc)) from exc

from backend.onprem.domain.intents.resource_plan import SCHEDULE_SCHEMA


async def execute_schedule(schedule, *, dispatch, apply, settle):
    """Run batches in order; actions of one batch run concurrently.

    dispatch(batch)            records every dispatch of the batch before any native write
    apply(action_id)           one native action (its exception is passed to settle)
    settle(batch, outcomes)    records results, returns {action_id: state}
    After a batch with any non-succeeded state, every action of the batch has
    still completed and no later batch is dispatched: its actions are returned
    as 'not-executed'.
    """
    import asyncio
    states = {}
    for index, batch in enumerate(schedule.batches):
        await dispatch(batch)
        outcomes = await asyncio.gather(*(apply(action_id) for action_id in batch), return_exceptions=True)
        result = await settle(batch, dict(zip(batch, outcomes)))
        states.update({action_id: result[action_id] for action_id in batch})
        if any(states[action_id] != 'succeeded' for action_id in batch):
            for later in schedule.batches[index + 1:]:
                states.update({action_id: 'not-executed' for action_id in later})
            break
    return states


def plan_result(schedule, states):
    """Plan-level outcome recorded with the round for the next decision."""
    values = set(states.values())
    if values == {'succeeded'}:
        outcome = 'succeeded'
    elif 'unknown' in values:
        outcome = 'recovery_required'
    elif 'succeeded' in values:
        outcome = 'partially_applied'
    else:
        outcome = 'not_applied'
    return dict(schema=SCHEDULE_SCHEMA, outcome=outcome, states=dict(states),
                batches=[list(b) for b in schedule.batches])
