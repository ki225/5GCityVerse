"""Evaluate proposal constraints and describe revisable policy rejections."""
from dataclasses import dataclass, field
from typing import Mapping
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import finite, required
from backend.onprem.domain.intents.resource_plan import ActionKind
from backend.onprem.domain.intents.planning_window import PlanningError




def _flatten(values, prefix=""):
    result = {}
    for name, value in values.items():
        path = prefix + str(name)
        if isinstance(value, dict) and value:
            result.update(_flatten(value, path + "."))
        else:
            result[path] = value
    return result


class MeasurementRequired(PlanningError):
    """A terminal bounded request for evidence, not a missing service contract."""
    def __init__(self,requests,*,model_response_id=None):
        from backend.onprem.domain.evidence.observations import MeasurementRequest
        self.requests=tuple(requests)
        import re
        if model_response_id is not None and (not isinstance(model_response_id,str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}',model_response_id)):
            raise ContractError('invalid_measurement_model_provenance')
        self.model_response_id=model_response_id
        if not self.requests or len(self.requests)>64 or any(type(r) is not MeasurementRequest for r in self.requests):
            raise ContractError('invalid_measurement_request_outcome')
        super().__init__('needs_measurement:current_native_evidence_missing')


@dataclass(frozen=True)
class ResourceBudget:
    maximum_cost: 'float'
    allowed_actions: 'frozenset[str]'
    allow_session_migration: 'bool' = False

    def __post_init__(self):
        finite(self.maximum_cost, "maximum_cost")
        object.__setattr__(self, "allowed_actions", frozenset(self.allowed_actions))


@dataclass(frozen=True)
class TargetPolicy:
    target_id: 'str'
    action: 'str'
    numeric_bounds: 'Mapping[str, tuple[float, float]]' = field(default_factory=dict)
    fixed_parameters: 'Mapping[str, object]' = field(default_factory=dict)
    unit_prices: 'Mapping[str, float]' = field(default_factory=dict)
    fixed_cost: 'float' = 0
    disruption_seconds: 'float' = 0
    calibration_profile_id: 'str' = ""
    calibration_scope: 'Mapping[str, object]' = field(default_factory=dict)
    required_diagnosis: 'str' = ""
    resource_requirements: 'Mapping[str, float]' = field(default_factory=dict)
    preserves_guarantees: 'bool' = False
    expected_attainment: 'float' = 0
    measurement_resource_ids: 'tuple[str,...]' = ()
    allocation_resource_id: 'str' = ''
    load_metric_name: 'str' = 'offered_bps'
    load_metric_source: 'str' = ''
    load_metric_scope: 'str' = ''
    forecast_load_multiplier: 'float | None' = None
    forecast_packet_profile: 'str' = ''
    derive_impacted_services: 'bool' = False
    server_parameter_names: 'tuple[str, ...]' = ()
    measurement_source_target_id: 'str' = ''
    calibration_resource_class: 'Mapping[str, object]' = field(default_factory=dict)

    def __post_init__(self):
        required(self.target_id, "target_id")
        if self.calibration_resource_class:
            from backend.onprem.domain.capacity.path_calibration import resource_class
            c=self.calibration_resource_class
            if (self.action not in {'resize_nf','add_upf','place_nf'} or set(c)!={'resource_class','cgroup_source','cpu_scheduling'}
                    or c['cgroup_source'] not in {'native-nf-cgroup-v1/v1','native-nf-cgroup-v2/v1'}
                    or set(c['resource_class'])!={'requests','limits'}):
                raise ContractError('invalid_calibration_resource_class')
            normalized=c['resource_class']
            try:
                check=resource_class({k:dict(cpu=str(v['cpu_millicores'])+'m',memory=str(v['memory_bytes'])) for k,v in normalized.items()})
            except (KeyError,TypeError,ValueError):
                raise ContractError('invalid_calibration_resource_class') from None
            if check!=normalized:raise ContractError('invalid_calibration_resource_class')
        if (not isinstance(self.measurement_source_target_id,str) or len(self.measurement_source_target_id)>256
                or self.measurement_source_target_id and (self.action not in {'add_upf','place_nf'}
                    or self.measurement_source_target_id==self.target_id)):
            raise ContractError('invalid_calibration_measurement_source')
        from backend.onprem.domain.intents.action_contracts import SERVER_PARAMETERS
        if (isinstance(self.server_parameter_names, str) or
                not set(self.server_parameter_names) <= SERVER_PARAMETERS.get(self.action, frozenset()) or
                len(set(self.server_parameter_names)) != len(self.server_parameter_names) or
                set(self.server_parameter_names).intersection(set(_flatten(self.fixed_parameters)) | set(self.numeric_bounds))):
            raise ContractError('invalid_server_parameter_policy')
        object.__setattr__(self, 'server_parameter_names', tuple(self.server_parameter_names))
        if type(self.derive_impacted_services) is not bool:
            raise ContractError("derive_impacted_services_requires_boolean")
        if self.derive_impacted_services and (self.action != "resize_nf" or
                any(k == "impacted_service_ids" or k.startswith("impacted_service_ids.")
                    for k in set(_flatten(self.fixed_parameters)) | set(self.numeric_bounds))):
            raise ContractError("derived_service_inventory_requires_exclusive_resize_policy")
        if self.load_metric_name!='offered_bps' and (not self.load_metric_source or self.load_metric_scope!='resource'):
            raise ContractError('non_payload_load_requires_explicit_metric_source_scope')
        if self.forecast_load_multiplier is not None:
            finite(self.forecast_load_multiplier,'forecast load multiplier',1)
        ActionKind(self.action)
        finite(self.fixed_cost, "fixed_cost")
        finite(self.disruption_seconds, "disruption_seconds")
        finite(self.expected_attainment, "expected_attainment")
        if self.expected_attainment > 1:
            raise ContractError("expected_attainment must be 0..1")
        if isinstance(self.measurement_resource_ids,str):
            raise ContractError('measurement_resource_ids requires an array')
        object.__setattr__(self,'measurement_resource_ids',tuple(self.measurement_resource_ids))
        if len(set(self.measurement_resource_ids)) != len(self.measurement_resource_ids):
            raise ContractError('duplicate target load measurement ID')
        for resource in self.measurement_resource_ids:
            required(resource,'load measurement resource')
        for lower, upper in self.numeric_bounds.values():
            finite(lower, "lower bound")
            finite(upper, "upper bound")
            if lower > upper:
                raise ContractError("invalid parameter range")
        for price in self.unit_prices.values():
            finite(price, "unit price")
        if set(self.unit_prices) - set(self.numeric_bounds):
            raise ContractError("price references unvalidated parameter")
        for value in self.resource_requirements.values():
            finite(value, "resource requirement")

from backend.onprem.domain.intents.contracts import spaced_json_digest
from copy import deepcopy
import hashlib
import json
from backend.onprem.domain.intents import managed_actions as catalog_limits


REVISABLE_CODES = frozenset({'qos_effective_post_load_exceeds_measured_capacity',
    'qos_effective_rate_below_explicit_objective', 'parameter_outside_authorized_range'})


def session_ref(key):
    return 'session-sha256:' + hashlib.sha256(key.encode()).hexdigest()


def proposal_fingerprint(candidate):
    """Ignore generated IDs/provenance; an unchanged resource write is no repair."""
    actions = candidate.to_dict().get('actions', ())
    if not actions and candidate.decision_kind == 'no-op':
        return spaced_json_digest(['no-op'])
    if actions and all(a['kind'] in catalog_limits.TOPOLOGY_ACTION_KINDS for a in actions):
        # Generated step names can differ across reviewers, but execution order, dependencies,
        # target versions, timeouts and compensation are part of the selected native plan.
        steps = {a['action_id']: str(i) for i, a in enumerate(actions)}
        normalized = []
        for action in actions:
            row = dict(action, action_id=steps[action['action_id']],
                       depends_on=sorted(steps[d] for d in action['depends_on']),
                       session_keys=sorted(action['session_keys']))
            version = row['expected_version']
            if version.startswith('dependency:'):
                row['expected_version'] = 'dependency:' + steps.get(version[11:], version[11:])
            normalized.append(row)
        return spaced_json_digest([candidate.execution_mode, normalized])
    values = [{k: a.get(k) for k in ('kind', 'target_id', 'parameters', 'session_keys')} for a in actions]
    for value in values:
        value['session_keys'] = sorted(value['session_keys'] or ())
    values.sort(key=lambda a: json.dumps(a, sort_keys=True, allow_nan=False))
    return spaced_json_digest(values)


def qos_planning_context(intent, snapshot, *, now):
    """One row per known session and direction; unknown evidence stays null."""
    from backend.onprem.domain.intents.scope import MembershipResolver
    matching = {m.session_token for m in MembershipResolver().resolve(intent, snapshot.sessions).members}
    from backend.onprem.domain.evidence.intent_observations import declared_directions
    declared=declared_directions(snapshot,{s.key.token for s in snapshot.sessions})
    fresh = {(m.resource_id, m.name): m for m in snapshot.fresh_metrics(now)
             if m.unit == 'bps' and m.scope == 'per_session' and m.statistic == 'mean'}
    rows = []
    demand_of = {}
    for objective in intent.objectives:
        if objective.demand_id is not None:
            for supi in objective.supis:
                demand_of.setdefault(supi, objective.demand_id)
    for session in snapshot.sessions:
        key = session.key.token
        for direction in ('ul', 'dl'):
            def metric(name, fallback=None):
                return fresh.get((key, name), fresh.get((key, fallback)))
            qer = metric('qer_' + direction + '_cap_bps')
            capacity = metric('path_' + direction + '_capacity_bps', 'path_capacity_bps')
            offered = metric(direction + '_offered_bps', 'offered_bps')
            actual = metric(direction + '_throughput')
            objectives = [o for o in intent.objectives if key in matching and o.metric == direction + '_throughput'
                          and o.direction == 'at_least' and o.scope == 'per_session' and o.applies_to(session.key.supi)]
            required = max((o.target for o in objectives), default=None)
            evidence = [m for m in (qer, capacity, offered, actual) if m is not None]
            rows.append({'target_id': session.upf_id, 'session_ref': session_ref(key), 'direction': direction,
                'demand_id': demand_of.get(session.key.supi),
                'scope': 'per_session', 'scope_id': session_ref(key),
                'current_qer_bps': qer.value if qer else None,
                'commissioned_capacity_bps': capacity.value if capacity else None,
                'offered_bps': offered.value if offered else None,
                'actual_bps': actual.value if actual else None, 'required_bps': required,
                'workload_direction_declared':(key,direction) in declared,
                'unchanged_native_qer_required':(key,direction) not in declared,
                'gap_bps': max(0, required - actual.value) if required is not None and actual else None,
                'evidence_expires_at': min((m.observed_at + snapshot.maximum_age_seconds for m in evidence), default=None),
                'observation_id': snapshot.observation_id,
                'evidence': [{'metric': m.name, 'source': m.source, 'observed_at': m.observed_at} for m in evidence]})
    return rows[:512]


def aggregate_qos_constraints(snapshot, rates_by_key, *, now):
    """Only explicitly resource-scoped evidence authorizes an aggregate budget.

    Include untouched native users at their current QER, never divide a UPF
    allowance into invented per-session shares.
    """
    fresh = snapshot.fresh_metrics(now)
    sessions = {s.key.token: s for s in snapshot.sessions}
    targets = {sessions[k].upf_id for k in rates_by_key if k in sessions}
    metrics = {(m.resource_id, m.name): m for m in fresh
        if m.unit == 'bps' and m.statistic == 'mean' and m.scope == 'per_session'}
    rows = []
    for capacity in fresh:
        if (capacity.scope != 'resource' or capacity.unit != 'bps' or capacity.statistic != 'mean'
                or capacity.resource_id not in targets
                or capacity.name not in {'path_ul_capacity_bps', 'path_dl_capacity_bps'}):
            continue
        direction = capacity.name[5:7]
        load, known = 0, True
        for key, session in sessions.items():
            if session.upf_id != capacity.resource_id:
                continue
            offered = metrics.get((key, direction + '_offered_bps'), metrics.get((key, 'offered_bps')))
            qer = metrics.get((key, 'qer_' + direction + '_cap_bps'))
            proposed = rates_by_key.get(key, {}).get(direction)
            rate = proposed * 1000 if type(proposed) in (int, float) else qer.value if qer else None
            if offered is None or rate is None:
                known = False
                break
            load += min(offered.value, rate)
        rows.append({'scope': 'resource', 'scope_id': capacity.resource_id,
            'target_id': capacity.resource_id, 'direction': direction,
            'proposed_post_load_bps': load if known else None, 'allowed_bps': capacity.value,
            'allocation_rule': 'sum_post_merge_native_cohort_no_implied_per_session_share',
            'evidence_expires_at': capacity.observed_at + snapshot.maximum_age_seconds,
            'evidence': {'metric': capacity.name, 'source': capacity.source, 'observed_at': capacity.observed_at}})
    return rows


def rejection_feedback(candidate, error, intent, snapshot, *, now):
    """Accept only fixed local codes; never copy provider exception text."""
    code = str(error) if type(error) is PlanningError and str(error) in REVISABLE_CODES else 'validation_evidence_or_policy_rejected'
    rows = qos_planning_context(intent, snapshot, now=now)
    relevant = []
    aggregate = []
    for action in candidate.actions:
        if action.kind != 'update_qos':
            continue
        rates_by_key = {k: action.parameters.get('rates_by_session', {}).get(k)
            or action.parameters.get('rates_kbps', {}) for k in action.session_keys}
        aggregate.extend(aggregate_qos_constraints(snapshot, rates_by_key, now=now))
        for row in rows:
            key = next((k for k in action.session_keys if session_ref(k) == row['session_ref']), None)
            if key is None:
                continue
            rates = action.parameters.get('rates_by_session', {}).get(key) or action.parameters.get('rates_kbps', {})
            proposed = rates.get(row['direction'])
            relevant.append(dict(row, proposed_bps=proposed * 1000 if type(proposed) in (int, float) else None,
                allowed_bps=row['commissioned_capacity_bps']))
    retryable = code in REVISABLE_CODES and bool(relevant) and all(
        r['current_qer_bps'] is not None and (r['unchanged_native_qer_required'] or
        r['commissioned_capacity_bps'] is not None and r['offered_bps'] is not None) for r in relevant)
    # Keep the rejected numeric proposal without native identities or arbitrary
    # model text. The original full plan remains in the existing private artifact.
    proposal = [{'kind': a.kind, 'target_id': a.target_id,
        'rates': [{'session_ref': session_ref(k), 'rates_kbps': deepcopy(
            a.parameters.get('rates_by_session', {}).get(k) or a.parameters.get('rates_kbps', {}))}
            for k in a.session_keys[:256]]} for a in candidate.actions[:16] if a.kind == 'update_qos']
    return {'schema': 'cityverse.validator-planner-feedback/v1', 'code': code,
        'retryability': 'revise_proposal' if retryable else 'new_evidence_required',
        'proposal_fingerprint': proposal_fingerprint(candidate),
        'proposal': proposal, 'constraints': relevant[:512], 'aggregate_constraints': aggregate[:128],
        'observation_id': snapshot.observation_id}


def revisable_feedback(error):
    """Only structured local candidate rejection can consume a repair attempt."""
    values = getattr(error, 'validator_feedback', ())
    if not isinstance(values, (tuple, list)) or not 1 <= len(values) <= 8:
        return ()
    if any(type(v) is not dict or v.get('schema') != 'cityverse.validator-planner-feedback/v1'
           or v.get('code') not in REVISABLE_CODES or v.get('retryability') != 'revise_proposal'
           for v in values):
        return ()
    return tuple(deepcopy(values))
