from backend.onprem.domain.intents.managed_actions import action_operation_key
import time
from typing import Mapping
from backend.onprem.domain.intents.quality_targets import MEASURED_AFTER_REASON
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import PolicyAuthority, finite
from dataclasses import replace
from backend.onprem.domain.intents.managed_actions import MANAGED_ACTION_KINDS as MANAGED_KINDS
from backend.onprem.domain.intents import managed_actions as catalog_limits
from backend.onprem.intents.planning.bounded_planner import (
    ConstrainedPlanner,
    DiagnosticEngine,
    PlanContext,
    _require_managed_current,
    staged_precondition,
)
from backend.onprem.domain.intents.proposal_policy import (
    MeasurementRequired,
    ResourceBudget,
    TargetPolicy,
    _flatten,
)
from backend.onprem.domain.intents.planning_window import PlanningError
from backend.onprem.domain.intents.proposal_policy import aggregate_qos_constraints


def _qos_trial_plan(actions):
    """Only a one-action, one-session update_qos plan is judged by the qos-trial evaluator."""
    return len(actions) == 1 and actions[0].kind == 'update_qos' and len(actions[0].session_keys) == 1


def _authorizable_kind_targets(actions):
    """Managed kinds only; each non-QoS (kind, target) at most once per plan.

    Several update_qos actions (each with one or more sessions) may share a QoS
    target: the runner prepares them as one joint claim.
    """
    others = [a for a in actions if a.kind != 'update_qos']
    moves = [a.parameters.get('supi') for a in actions if a.kind == 'reattach_ue']
    return (all(a.kind in MANAGED_KINDS for a in actions)
            and all(isinstance(supi, str) for supi in moves) and len(set(moves)) == len(moves)
            and len({(a.kind, a.target_id) for a in others}) == len(others))


def _unknown_prediction_limited(guard, actions):
    """catalog.MAX_UNKNOWN_PREDICTION_ACTIONS applies unless the unknown is only RTT/loss measured-after."""
    return (guard.get('predictedServiceFeasibility') == 'unknown'
            and len(actions) > catalog_limits.MAX_UNKNOWN_PREDICTION_ACTIONS
            and not _unknown_only_measured_after(guard))


def _unknown_only_measured_after(guard):
    """True when every non-passing prediction is an RTT/loss target judged after execution."""
    rows = [c for c in guard.get('checks', []) if str(c.get('id', '')).startswith('prediction:')]
    open_rows = [c for c in rows if c.get('result') != 'pass']
    return bool(open_rows) and all(c.get('result') == 'unknown' and c.get('reasonCodes') == [MEASURED_AFTER_REASON]
                                   for c in open_rows)


class CapacityPolicyValidator:
    """Native preflight and deployment-owned policy replace model resource claims."""
    def __init__(self, *, authority: 'PolicyAuthority', registry, budgets: 'Mapping[str, ResourceBudget]', targets: 'tuple[TargetPolicy, ...]', profiles=(), clock=time.time, measurement_source_guard=None, managed_intent_guard=None):
        self.authority, self.registry, self.clock = authority, registry, clock
        self.budgets = dict(budgets)
        self.targets = {(p.action, p.target_id): p for p in targets}
        if len(self.targets) != len(targets):
            raise ContractError("duplicate target policy")
        self.profiles = {p.profile_id: p for p in profiles}
        self.measurement_source_guard = measurement_source_guard
        self.managed_intent_guard = managed_intent_guard

    def proposal_deadline(self, intent, snapshot):
        deadline = snapshot.observed_at + snapshot.maximum_age_seconds
        if intent.validity_mode == 'scenario-managed':
            _require_managed_current(intent, self.managed_intent_guard)
            return None
        return min(intent.valid_until, deadline)

    def qos_claim(self, intent, action, session_key):
        from backend.onprem.domain.intents.policy import QoSPolicyClaim
        policy = self.targets.get((action.kind, action.target_id))
        if policy is None or not policy.preserves_guarantees:
            raise PlanningError("qos_allocation_authority_missing")
        fixed = _flatten(policy.fixed_parameters)
        bounds = {}
        for direction in ('ul','dl'):
            paths = ('rates_kbps.' + direction, 'rates_by_session.' + session_key + '.' + direction)
            selected = next((path for path in paths if path in policy.numeric_bounds or path in fixed),None)
            if selected is None:
                raise PlanningError("qos_allocation_bound_missing")
            maximum = policy.numeric_bounds[selected][1] if selected in policy.numeric_bounds else fixed[selected]
            bounds[direction + '_min_bps'] = 0
            bounds[direction + '_max_bps'] = finite(maximum,'maximum native rate') * 1000
        return QoSPolicyClaim.from_validated_action(intent_id=intent.intent_id,revision=intent.revision,session_key=session_key,action=action,allocation_authority='pinned:'+intent.resource_budget_id,**bounds)

    def materialize_native_parameters(self, request, native_anchor=None):
        from backend.onprem.intents.application.policy import materialize_native_parameters
        policy = self.targets.get((request.action, request.target_id))
        if policy is None or not policy.server_parameter_names:
            return request
        return materialize_native_parameters(request, policy.server_parameter_names,
            self.registry.get(request.action).provider, native_anchor)

    def context(self, intent, snapshot, membership, validated_plan_ids=frozenset(), *, require_action_capabilities=True):
        budget = self.budgets.get(intent.resource_budget_id)
        if budget is None:
            raise PlanningError("resource_budget_not_configured")
        # A canonical hold cannot dispatch an action. Probing write adapters here
        # adds native I/O without authorizing anything, and can expire the fresh
        # receiver evidence before the actual policy clock is sampled.
        configured = (frozenset(c.action for c in self.registry.capabilities() if c.status == "configured")
            & budget.allowed_actions) if require_action_capabilities else frozenset()
        return PlanContext(intent, snapshot, membership, self.authority, configured, frozenset(p.target_id for p in self.targets.values()), budget.maximum_cost, self.clock(), allow_session_migration=budget.allow_session_migration, validated_plan_ids=validated_plan_ids, managed_intent_guard=self.managed_intent_guard)

    def validate_effective_qos(self,intent,snapshot,rates_by_key):
        """Pure post-merge budget check; offered traffic is not always an SLA.

        A throughput-only policer may drop excess video demand. A full-demand or
        low-loss promise cannot use that interpretation. Other owners' merged
        rates are never silently reduced to make a plan fit.
        """
        from backend.onprem.domain.evidence.observations import MeasurementRequest
        now=self.clock();fresh=snapshot.fresh_metrics(now)
        metrics={(m.resource_id,m.name):m.value for m in fresh if m.unit=='bps' and m.scope=='per_session' and m.statistic=='mean'}
        sessions={s.key.token:s for s in snapshot.sessions}
        from backend.onprem.domain.intents.scope import MembershipResolver
        matching={m.session_token for m in MembershipResolver().resolve(intent,snapshot.sessions).members}
        def required_full(key):
            return any((o.metric=='loss' and o.direction=='at_most' or o.metric=='demand_satisfaction'
                and o.direction=='at_least' and o.target>=100) and o.applies_to(sessions[key].key.supi)
                for o in intent.objectives)
        predicted={};offered_all={}
        from backend.onprem.domain.evidence.intent_observations import declared_directions
        directions=declared_directions(snapshot,set(rates_by_key))
        for key,rates in rates_by_key.items():
            if key not in sessions or set(rates)!= {'ul','dl'}:
                raise PlanningError('qos_effective_cohort_changed')
            values={};offered_values={}
            for direction in ('ul','dl'):
                rate=finite(rates[direction],'effective native rate',1)*1000
                if (key,direction) not in directions:
                    native=[m for m in fresh if m.resource_id==key and m.name=='qer_'+direction+'_cap_bps'
                        and m.source=='native-upf-qer' and m.unit=='bps' and m.scope=='per_session' and m.statistic=='mean']
                    if (len(native)!=1 or native[0].value!=rate or key in matching and any(
                            o.metric==direction+'_throughput' and o.applies_to(sessions[key].key.supi) for o in intent.objectives)):
                        raise PlanningError('needs_measurement:undeclared_direction_qer_or_objective_changed')
                    continue
                offered=metrics.get((key,direction+'_offered_bps'),metrics.get((key,'offered_bps')))
                capacity=metrics.get((key,'path_'+direction+'_capacity_bps'),metrics.get((key,'path_capacity_bps')))
                if offered is None or capacity is None:
                    raise MeasurementRequired((MeasurementRequest('native_path_calibration','path_capacity_missing',key,
                        ('path_ul_capacity_bps','path_dl_capacity_bps')),))
                load=min(offered,rate)
                if load>capacity or required_full(key) and key in matching and (offered>capacity or rate<offered):
                    raise PlanningError('qos_effective_post_load_exceeds_measured_capacity')
                values[direction]=load;offered_values[direction]=offered
            predicted[key]=values;offered_all[key]=offered_values
        for aggregate in aggregate_qos_constraints(snapshot, rates_by_key, now=now):
            if aggregate['proposed_post_load_bps'] is None:
                raise PlanningError('needs_measurement:complete_native_upf_aggregate_load_missing')
            if aggregate['proposed_post_load_bps'] > aggregate['allowed_bps']:
                raise PlanningError('qos_effective_post_load_exceeds_measured_capacity')
        for objective in intent.objectives:
            if objective.metric in {'ul_throughput','dl_throughput'} and objective.direction=='at_least':
                direction=objective.metric[:2]
                bound={k:v[direction] for k,v in predicted.items() if k in matching and objective.applies_to(sessions[k].key.supi)}
                values=list(bound.values())
                below=sorted(k for k,v in bound.items() if v<objective.target)
                if objective.scope=='per_session' and below:
                    error=PlanningError('qos_effective_rate_below_explicit_objective')
                    error.session_keys=tuple(below)
                    raise error
                if objective.scope=='group' and objective.statistic=='sum' and sum(values)<objective.target:
                    raise PlanningError('qos_effective_rate_below_explicit_objective')
            if objective.metric=='demand_satisfaction' and objective.direction=='at_least':
                if any(sum(predicted[k].values())<sum(offered_all[k].values())*objective.target/100 for k in predicted
                       if k in matching and objective.applies_to(sessions[k].key.supi)):
                    raise PlanningError('qos_effective_rate_below_explicit_objective')

    def validate(self, candidate, intent, snapshot, membership,*,reserved_identities=frozenset(),native_anchor=None,require_action_capabilities=True):
        return self._validate(candidate,intent,snapshot,membership,reserved_identities=reserved_identities,native_anchor=native_anchor,require_action_capabilities=require_action_capabilities)

    def _validate(self, candidate, intent, snapshot, membership,*,reserved_identities=frozenset(),operator_reduction=False,native_anchor=None,require_action_capabilities=True):
        if intent.validity_mode=='scenario-managed':
            _require_managed_current(intent,self.managed_intent_guard)
        from backend.onprem.domain.intents.action_contracts import ActionRequest
        now = self.clock()
        qos_keys={key for a in candidate.actions if a.kind=='update_qos' for key in a.session_keys}
        missing=tuple(r for r in snapshot.measurement_requests if r.resource_id in qos_keys
            and r.kind in {'native_path_calibration','native_qer_inventory'})
        if missing:raise MeasurementRequired(missing)
        context = self.context(intent, snapshot, membership, frozenset({candidate.plan_id}),
            require_action_capabilities=require_action_capabilities or bool(candidate.actions))
        context=replace(context,reserved_identities=frozenset(reserved_identities))
        # Predicted numeric values and guarantee claims are replaced below, not accepted.
        candidate = replace(candidate, cost=0, disruption=0, guarantees_preserved=True)
        from backend.onprem.domain.intents import managed_actions as catalog
        for action in candidate.actions:
            if action.kind == 'scale_nf':
                provider = getattr(self.registry.get('scale_nf'), 'provider', None)
                native_type = (getattr(provider, 'deployments', None) or {}).get(action.target_id)
                code = catalog.scale_rejection(native_type or action.parameters.get('nf_type'))
                if code:
                    raise PlanningError(code)
        failures = ConstrainedPlanner().rejection_reasons(candidate, context)
        explicit = [catalog.NOT_CONFIGURED_CODES[f.split(':', 1)[1]] for f in failures
                    if f.startswith('not_configured:') and f.split(':', 1)[1] in catalog.NOT_CONFIGURED_CODES]
        if explicit:
            raise PlanningError(explicit[0])
        if failures:
            raise PlanningError("policy_rejected:" + ",".join(failures))
        cost, disruption, requirements, attainable = 0.0, 0.0, {}, []
        validated_actions = []
        diagnoses = DiagnosticEngine().diagnose(snapshot, now)
        diagnosis_keys = {(d.bottleneck, d.resource_id) for d in diagnoses}
        for action in candidate.actions:
            from backend.onprem.domain.intents.managed_actions import QOS_VERSION_UNAVAILABLE
            if action.kind=='update_qos' and action.expected_version==QOS_VERSION_UNAVAILABLE:
                raise PlanningError('native_qos_target_version_missing')
            policy = self.targets.get((action.kind, action.target_id))
            if policy is None or policy.preserves_guarantees is not True:
                raise PlanningError("target_guarantees_not_authorized")
            if policy.server_parameter_names:
                from backend.onprem.intents.application.policy import NativeOperationAnchor
                if type(native_anchor) is not NativeOperationAnchor or native_anchor.intent_id != intent.intent_id:
                    raise PlanningError('native_operation_anchor_required')
                if snapshot.traffic_request_id != native_anchor.traffic_request_id:
                    raise PlanningError('native_operation_anchor_observation_changed')
            parameters = _flatten(action.parameters)
            if reserved_identities and action.kind=='assign_sessions':
                parameters.pop('pending_admissions',None)
            fixed = _flatten(policy.fixed_parameters)
            if set(parameters) != set(policy.numeric_bounds) | set(fixed):
                raise PlanningError("action_parameter_allowlist_mismatch")
            if any(parameters[k] != value for k, value in fixed.items()):
                raise PlanningError("fixed_policy_parameter_changed")
            for key, (lower, upper) in policy.numeric_bounds.items():
                value = finite(parameters[key], key)
                if not lower <= value <= upper:
                    raise PlanningError("parameter_outside_authorized_range")
            diagnosis_resources=(action.session_keys if action.kind=='update_qos' and policy.required_diagnosis=='policy_limited' else (policy.measurement_source_target_id or action.target_id,))
            if (policy.required_diagnosis and not (operator_reduction and action.kind=='update_qos' and policy.required_diagnosis=='policy_limited')
                    and (not diagnosis_resources or any((policy.required_diagnosis, resource) not in diagnosis_keys for resource in diagnosis_resources))):
                raise PlanningError("bottleneck_evidence_missing")
            if action.kind in {"resize_nf", "add_upf", "place_nf"}:
                profile = self.profiles.get(policy.calibration_profile_id)
                identities = policy.measurement_resource_ids
                measurement_target=policy.measurement_source_target_id or action.target_id
                if policy.measurement_source_target_id:
                    if not callable(getattr(self.measurement_source_guard,'validate_snapshot',None)):
                        raise PlanningError('native_calibration_source_guard_required')
                    self.measurement_source_guard.validate_snapshot(policy,profile,action,snapshot,membership)
                actual_members = dict(snapshot.target_measurement_ids).get(measurement_target,())
                if not identities or set(identities) != set(actual_members):
                    raise PlanningError('calibration_target_measurements_incomplete')
                if profile is None or (profile.load_metric_name,profile.load_metric_source,profile.load_metric_scope)!=(policy.load_metric_name,policy.load_metric_source,policy.load_metric_scope):
                    raise PlanningError('calibration_load_metric_semantics_mismatch')
                loads = [m for m in snapshot.fresh_metrics(now) if m.name == policy.load_metric_name and m.unit == 'bps' and m.statistic == 'mean' and m.resource_id in identities
                         and (not policy.load_metric_source or m.source==policy.load_metric_source)
                         and (not policy.load_metric_scope or m.scope==policy.load_metric_scope)]
                if len(loads) != len(identities) or {m.resource_id for m in loads} != set(identities):
                    raise PlanningError('calibration_current_offered_load_missing')
                if len({(m.observed_at,m.window_seconds) for m in loads}) != 1:
                    raise PlanningError('calibration_offered_load_windows_mismatch')
                current_load = finite(sum(m.value for m in loads),'current offered load')
                calibrated_scope = dict(policy.calibration_scope)
                calibrated_scope['load_bps'] = current_load
                if profile is None or not profile.supports(**calibrated_scope, now=now):
                    raise PlanningError("capacity_calibration_missing_or_outside_scope")
                if action.kind == "resize_nf":
                    if policy.calibration_resource_class:
                        from backend.onprem.domain.capacity.path_calibration import resource_class
                        if resource_class(action.parameters.get('resources'))!=policy.calibration_resource_class['resource_class']:
                            raise PlanningError('requested_resource_class_not_calibrated')
                    # Trusted scope must describe the requested target allocation.
                    if "cpu_cores" in action.parameters and action.parameters["cpu_cores"] != profile.cpu_cores:
                        raise PlanningError("requested_cpu_not_calibrated")
                    if "memory_bytes" in action.parameters and action.parameters["memory_bytes"] != profile.memory_bytes:
                        raise PlanningError("requested_memory_not_calibrated")
                    resources = action.parameters.get("resources")
                    if resources is not None:
                        from backend.onprem.domain.capacity.pod_requests import (
                            parse_cpu_millis,
                            parse_memory_bytes,
                        )
                        limits = resources.get("limits", {})
                        if parse_cpu_millis(limits.get("cpu")) / 1000 != profile.cpu_cores or parse_memory_bytes(limits.get("memory")) != profile.memory_bytes:
                            raise PlanningError("requested_native_resources_not_calibrated")
            for resource, amount in policy.resource_requirements.items():
                requirements[resource] = requirements.get(resource, 0) + amount
            # For every affected session the action needs independent current evidence.
            if action.kind == "update_qos":
                cohorts=dict(snapshot.native_target_session_keys)
                sessions={s.key.token:s for s in snapshot.sessions}
                metrics={(m.resource_id,m.name) for m in snapshot.fresh_metrics(now)
                         if m.unit=='bps' and m.statistic=='mean' and m.scope=='per_session'
                         and m.name in {'ul_throughput','dl_throughput'}}
                for key in action.session_keys:
                    session=sessions.get(key)
                    if session is None or session.upf_id not in cohorts:
                        raise PlanningError('needs_measurement:complete_native_upf_protected_cohort_missing')
                    cohort=set(cohorts[session.upf_id])
                    if key not in cohort or not cohort<=set(sessions):
                        raise PlanningError('needs_measurement:unknown_native_upf_user_requires_protection')
                    from backend.onprem.domain.evidence.intent_observations import declared_directions
                    if any((other,direction+'_throughput') not in metrics for other,direction in declared_directions(snapshot,cohort)):
                        raise PlanningError('needs_measurement:complete_native_upf_protected_receiver_missing')
                diagnosed = {d.resource_id for d in diagnoses if d.bottleneck == "policy_limited"}
                if not operator_reduction and not set(action.session_keys) <= diagnosed:
                    raise PlanningError("qos_bottleneck_not_proven_for_all_sessions")
                rates=action.parameters.get('rates_by_session') or {key:action.parameters.get('rates_kbps') for key in action.session_keys}
                self.validate_effective_qos(intent,snapshot,rates)
            if policy.derive_impacted_services:
                # Original model parameters passed the exact allowlist above. The model
                # cannot supply this metadata, even when its proposed values are correct.
                reader = getattr(self.registry.get(action.kind).provider, 'service_reader', None)
                if not callable(reader):
                    raise PlanningError('needs_measurement:native_impacted_service_inventory_missing')
                try:
                    services = reader(action.target_id)
                    if not isinstance(services, (tuple, list)) or len(services) > 10000:
                        raise ValueError('invalid bounded service inventory')
                    if any(not isinstance(item, str) or not item.strip() or len(item)>512 for item in services):
                        raise ValueError('invalid service identity')
                    if len(set(services)) != len(services):
                        raise ValueError('duplicate service identity')
                except Exception as exc:
                    raise PlanningError('needs_measurement:native_impacted_service_inventory_invalid') from exc
                action = replace(action, parameters=dict(action.parameters) | {'impacted_service_ids': sorted(services)})
            validated_actions.append(action)
            request = ActionRequest(action.kind, action.target_id, intent.intent_id, action_operation_key(candidate.plan_id, action.action_id), action.expected_version, dict(action.parameters), action.session_keys)
            if policy.server_parameter_names:
                request = replace(request, operation_id=native_anchor.operation_id)
            version_source,node_source = staged_precondition(candidate,action)
            if version_source or node_source:
                # Static authority, budget and calibration were checked above. Dynamic native
                # prerequisites are checked after the exact dependency receipt exists.
                if not version_source:
                    native = self.registry.get(action.kind).provider.inspect(request)
                    if native.get('version') != action.expected_version or native.get('exists') is not False:
                        raise PlanningError('dependent_placement_target_changed')
                checks = {'before':{'dependency_version':version_source,'node_action':node_source},'checks':{'deferred_native_preflight':True}}
            elif action.cohort_from_action_id:
                source = next((a for a in candidate.actions if a.action_id == action.cohort_from_action_id), None)
                if source is None or source.kind not in {'assign_sessions', 'reestablish_sessions'} or source.action_id not in action.depends_on:
                    raise PlanningError('typed_cohort_source_invalid')
                checks = {'before': {'cohort_source_action': source.action_id},
                          'checks': {'deferred_native_cohort_preflight': True}}
            elif action.kind == 'update_qos':
                from backend.onprem.domain.intents.policy import effective_owner
                from backend.onprem.domain.intents.scope import Member
                adapter = self.registry.get(action.kind)
                before = adapter.provider.inspect(request)
                if before.get('version') != action.expected_version:
                    raise PlanningError('native_version_changed')
                for key in action.session_keys:
                    self.qos_claim(intent,action,key)
                    rates = action.parameters.get('rates_by_session',{}).get(key) or action.parameters.get('rates_kbps')
                    child = replace(request,owner_id=effective_owner(Member(key)),session_keys=(key,),parameters={'rates_kbps':rates})
                    child_before = adapter.provider.inspect(child)
                    self.registry.preflight(replace(child,expected_version=child_before['version']))
                checks = {'before':before,'checks':{'exact_sessions':len(action.session_keys)}}
            elif action.kind == 'assign_sessions' and action.parameters.get('mode') == 'reestablish':
                provider = self.registry.get(action.kind).provider
                before = provider.inspect(request)
                capability = provider.api.capabilities()
                if (request.expected_version not in {catalog.LATE_BOUND_VERSION,before.get('version')}
                        or before.get('owner_id') not in {None,request.owner_id}
                        or not before.get('pod_uid') or not before.get('native_upf_id')
                        or not all(before.get(k) is True for k in ('ready','pfcp_associated','path_verified','smf_selected'))
                        or capability.get('source') != 'native-upf-controller'
                        or capability.get('assign_sessions') is not True):
                    raise PlanningError('new_session_admission_target_unavailable')
                checks = {'before':before,'checks':{'new_session_admission':True}}
            else:
                request = self.materialize_native_parameters(request,native_anchor)
                if action.kind in catalog.LATE_BOUND_KINDS and request.expected_version == catalog.LATE_BOUND_VERSION:
                    native = self.registry.get(action.kind).provider.inspect(request)
                    request = replace(request, expected_version=str(native.get('version')))
                checks = self.registry.preflight(request)
            if not isinstance(checks, dict) or not checks.get("before") or "checks" not in checks:
                raise PlanningError("native_preflight_evidence_missing")
            cost += policy.fixed_cost + sum(parameters[k] * price for k, price in policy.unit_prices.items())
            disruption += policy.disruption_seconds
            attainable.append(policy.expected_attainment)
        if qos_keys:
            # Multiple actions cannot each spend the same aggregate headroom.
            # Check the conservative per-direction maximum across this proposal.
            proposed_rates = {}
            for action in candidate.actions:
                if action.kind != 'update_qos':
                    continue
                for key in action.session_keys:
                    rates = action.parameters.get('rates_by_session', {}).get(key) or action.parameters.get('rates_kbps', {})
                    current = proposed_rates.setdefault(key, {})
                    for direction in ('ul', 'dl'):
                        current[direction] = max(current.get(direction, 0), rates[direction])
            self.validate_effective_qos(intent, snapshot, proposed_rates)
        capacity = dict(snapshot.available_resources)
        if any(resource not in capacity or amount > capacity[resource] for resource, amount in requirements.items()):
            raise PlanningError("insufficient_observed_capacity")
        if cost > context.maximum_cost or disruption > intent.continuity_policy.maximum_interruption_seconds:
            raise PlanningError("trusted_budget_or_continuity_exceeded")
        return replace(candidate, actions=tuple(validated_actions), cost=cost, disruption=disruption, change_size=float(len(candidate.actions)), guarantees_preserved=True, expected_attainment=min(attainable) if attainable else 1)
