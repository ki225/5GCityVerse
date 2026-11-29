"""Define capacity profile inputs and compile their resource configuration."""
from dataclasses import dataclass
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import finite, required, timestamp

@dataclass(frozen=True)
class CapacityProfile:
    profile_id: 'str'
    nf_type: 'str'
    hardware_id: 'str'
    software_version: 'str'
    traffic_profile: 'str'
    cpu_cores: 'float'
    memory_bytes: 'float'
    minimum_load_bps: 'float'
    maximum_load_bps: 'float'
    error_fraction: 'float'
    calibration_evidence: 'str'
    valid_until: 'float'
    load_metric_name: 'str' = 'offered_bps'
    load_metric_source: 'str' = ''
    load_metric_scope: 'str' = ''

    def __post_init__(self):
        for name in ("profile_id", "nf_type", "hardware_id", "software_version", "traffic_profile", "calibration_evidence"):
            required(getattr(self, name), name)
        for name in ("cpu_cores", "memory_bytes", "minimum_load_bps", "maximum_load_bps", "error_fraction"):
            finite(getattr(self, name), name)
        if self.cpu_cores == 0 or self.memory_bytes == 0 or self.maximum_load_bps < self.minimum_load_bps or self.error_fraction >= 1:
            raise ContractError("invalid calibration range")
        object.__setattr__(self, "valid_until", timestamp(self.valid_until))
        if self.load_metric_name!='offered_bps' and (not self.load_metric_source or self.load_metric_scope!='resource'):
            raise ContractError('non_payload_calibration_requires_explicit_metric_source_scope')

    def supports(self, *, nf_type: 'str', hardware_id: 'str', software_version: 'str', traffic_profile: 'str', cpu_cores: 'float', memory_bytes: 'float', load_bps: 'float', now: 'float') -> 'bool':
        finite(load_bps, "load_bps")
        return now < self.valid_until and (nf_type, hardware_id, software_version, traffic_profile, cpu_cores, memory_bytes) == (self.nf_type, self.hardware_id, self.software_version, self.traffic_profile, self.cpu_cores, self.memory_bytes) and self.minimum_load_bps <= load_bps <= self.maximum_load_bps * (1 - self.error_fraction)

from dataclasses import asdict
import re
from pathlib import Path
from backend.onprem.core.errors import ActuationBlocked
from copy import deepcopy
from backend.onprem.domain.intents.proposal_policy import ResourceBudget, TargetPolicy
from urllib.parse import urlsplit

def node_hardware(node):
    info=node.get('status',{}).get('nodeInfo',{})
    result=dict(source='native-kubernetes-node-hardware/v1',node_name=node['metadata']['name'],node_uid=node['metadata']['uid'],
        system_uuid=info.get('systemUUID'),machine_id=info.get('machineID'),architecture=info.get('architecture'),
        operating_system=info.get('operatingSystem'),kernel_version=info.get('kernelVersion'),os_image=info.get('osImage'),
        container_runtime=info.get('containerRuntimeVersion'),capacity=node['status'].get('capacity'))
    if (any(not isinstance(v,str) or not v or v.lower() in {'unknown','none','null'} for k,v in result.items() if k!='capacity')
            or not isinstance(result['capacity'],dict) or not all(result['capacity'].get(k) for k in ('cpu','memory'))):
        raise ActuationBlocked('Complete current destination hardware required')
    return result


def image_digest(value):
    match=re.search(r'sha256:[a-f0-9]{64}$',value or '')
    if not match:raise ActuationBlocked('Immutable NF image digest required')
    return match[0]








ACTION_PROVIDERS = {
    'update_qos': 'qos', 'resize_nf': 'kubernetes',
    'add_upf': 'upf', 'place_nf': 'upf', 'assign_sessions': 'upf',
    'drain_and_remove': 'upf', 'place_application': 'applications',
    'drain_application': 'applications', 'remove_application': 'applications',
    'bind_application_endpoint': 'service_routes',
    'drain_application_endpoint': 'service_routes',
    'reestablish_sessions': 'service_routes',
    'start_service_flows': 'service_routes', 'stop_service_flows': 'service_routes',
    'provision_node': 'nodes',
    'scale_nf': 'kubernetes_scale', 'reattach_ue': 'ue_reattach', 'deploy_gnb': 'gnb_deployment',
}


FRAGMENT_KEYS = frozenset({'providers', 'placement', 'placement_topology',
    'qos_telemetry_targets', 'nf_telemetry_targets', 'native_nf_load',
    'native_nf_services', 'service_route_observation', 'path_capacity_publication'})


CALIBRATED_ACTIONS = frozenset({'resize_nf', 'add_upf', 'place_nf'})


def _require(condition, reason):
    if not condition:
        raise ContractError(reason)


def compile_resource_configuration(base, manifest, inventory, fragment=None):
    """Return a new configuration and an honest configured/authorized matrix.

    Each grant is an exact TargetPolicy plus an inventory identity and explicit
    compensation scope. The resource list is an operator commissioning artifact;
    execution still requires independent, current native evidence and ownership.
    """
    _require(base.get('schema') == 'cityverse.intent-configuration/v1', 'invalid_base_configuration')
    _require(manifest.get('schema') == 'cityverse.resource-enablement/v1', 'invalid_enablement_manifest')
    _require(set(manifest) <= {'schema', 'budgets', 'grants', 'capacity_profiles'}, 'unknown_enablement_field')
    _require(inventory.get('schema') == 'cityverse.resource-inventory/v1', 'invalid_resource_inventory')
    fragment = fragment or {}
    _require(not set(fragment) - FRAGMENT_KEYS, 'unsupported_provider_fragment_field')
    if 'path_capacity_publication' in fragment:
        _require(type(fragment['path_capacity_publication']) is bool, 'path_capacity_publication_requires_boolean')
    config = deepcopy(base)
    for key, value in fragment.items():
        if isinstance(value, dict):
            config[key] = {**config.get(key, {}), **deepcopy(value)}
        else:
            config[key] = deepcopy(value)
    resources = {}
    for resource in inventory['resources']:
        target_id = resource['target_id']
        key = (target_id, resource.get('provider'))
        _require(key not in resources and isinstance(target_id, str) and bool(target_id), 'duplicate_inventory_target')
        _require(resource.get('commissioned') is True, 'resource_not_commissioned')
        _require(isinstance(resource.get('actions'), list) and bool(resource['actions']), 'inventory_actions_missing')
        resources[key] = resource
    budgets = {key: ResourceBudget(**value) for key, value in manifest['budgets'].items()}
    _require(bool(budgets), 'resource_budgets_missing')
    for budget in budgets.values():
        _require(0 < budget.maximum_cost <= 100, 'resource_budget_outside_operator_limit')
        _require(not budget.allowed_actions - ACTION_PROVIDERS.keys(), 'unsupported_budget_action')
        _require(not budget.allow_session_migration or 'reestablish_sessions' in budget.allowed_actions,
                 'migration_requires_explicit_reestablishment_grant')
    profile_rows = deepcopy(base.get('capacity_profiles', []))
    profile_rows.extend(deepcopy(manifest.get('capacity_profiles', [])))
    profiles = {p['profile_id']: CapacityProfile(**p) for p in profile_rows}
    _require(len(profiles) == len(profile_rows), 'duplicate_capacity_profile')
    targets, matrix, seen = [], [], set()
    for grant in manifest['grants']:
        _require(set(grant) == {'policy', 'budget_ids', 'restore_scope'}, 'invalid_resource_grant_fields')
        policy = TargetPolicy(**grant['policy'])
        key = (policy.action, policy.target_id)
        _require(key not in seen, 'duplicate_resource_grant')
        seen.add(key)
        provider = ACTION_PROVIDERS[policy.action]
        resource = resources.get((policy.target_id, provider))
        _require(resource is not None and policy.action in resource['actions'], 'target_not_in_commissioned_inventory')
        _require(resource.get('provider') == provider, 'inventory_provider_mismatch')
        if policy.measurement_source_target_id:
            source=resources.get((policy.measurement_source_target_id,'qos'))
            _require(source is not None and source.get('pod_uid') and source.get('commissioned') is True,
                     'existing_commissioned_measurement_source_required')
            _require(bool(source.get('slice')) and source.get('slice')==resource.get('slice'),
                     'measurement_source_slice_mismatch')
        provider_config = config.get('providers', {}).get(provider)
        _require(bool(provider_config), 'resource_provider_not_configured')
        _require(policy.preserves_guarantees is True, 'explicit_guarantee_policy_required')
        _require(0 < policy.fixed_cost <= 100, 'positive_bounded_action_cost_required')
        _require(0 <= policy.disruption_seconds <= 120, 'disruption_outside_operator_limit')
        _require(isinstance(grant['budget_ids'], list) and bool(grant['budget_ids']), 'grant_budget_missing')
        for budget_id in grant['budget_ids']:
            _require(budget_id in budgets and policy.action in budgets[budget_id].allowed_actions,
                     'grant_not_in_resource_budget')
            _require(policy.fixed_cost <= budgets[budget_id].maximum_cost, 'action_exceeds_resource_budget')
        # The current runtime scopes budgets by action, not by target. Do not
        # pretend that a manifest budget_ids field creates a narrower boundary.
        _require(set(grant['budget_ids']) == {key for key, value in budgets.items()
                     if policy.action in value.allowed_actions}, 'runtime_budget_target_scope_not_representable')
        _require(grant['restore_scope'] in {'owned_previous_state', 'owned_created_instance', 'owned_binding'},
                 'invalid_restore_scope')
        fixed = policy.fixed_parameters
        if policy.action == 'add_upf' and 'facility_id' in fixed:
            _require(bool(resource.get('site_id')) and fixed['facility_id'] == resource['site_id'],
                     'resource_identity_parameter_mismatch:facility_id')
        for field in ('node_id', 'template_id', 'container'):
            if policy.action == 'resize_nf' and field != 'container':
                continue
            if policy.action != 'resize_nf' and field == 'container':
                continue
            if field in resource and policy.action in {'resize_nf', 'add_upf', 'place_nf', 'place_application'}:
                _require(fixed.get(field) == resource[field], 'resource_identity_parameter_mismatch:' + field)
                _require(field not in policy.numeric_bounds, 'resource_identity_cannot_be_numeric')
        if provider == 'kubernetes':
            _require(policy.target_id in provider_config.get('pod_allowlist', ()), 'pod_not_in_provider_allowlist')
            _require(provider_config.get('namespace') == resource.get('namespace'), 'resource_namespace_mismatch')
            _require(provider_config.get('in_place_resize') is True, 'in_place_resize_not_enabled')
        if policy.action in {'add_upf', 'place_nf', 'place_application'}:
            _require(fixed.get('template_id') in provider_config.get('templates', ()), 'template_not_in_provider_allowlist')
        if policy.action == 'provision_node':
            _require(resource.get('pool_commissioned') is True and fixed.get('pool_id') in provider_config.get('pools', ()),
                     'native_node_pool_not_commissioned')
        if policy.action == 'reestablish_sessions':
            _require(all(budgets[k].allow_session_migration for k in grant['budget_ids']), 'session_interruption_not_authorized')
        blocked = []
        if policy.action in CALIBRATED_ACTIONS and policy.calibration_profile_id not in profiles:
            blocked.append('native_capacity_calibration_required')
        if policy.action == 'update_qos':
            blocked.append('current_native_qer_path_capacity_and_cohort_required')
        blocked.append('current_native_preflight_and_ownership_required')
        targets.append(deepcopy(grant['policy']))
        matrix.append({'action': policy.action, 'target_id': policy.target_id,
            'provider_configured': True, 'authorized_target': True,
            'native_capability_status': 'not_observed', 'budget_authorized': True,
            'budget_ids': grant['budget_ids'],
            'restore_scope': grant['restore_scope'], 'execution_requirements': blocked,
            'native_execution_verified': False})
    _require(bool(targets), 'resource_targets_missing')
    granted_actions = {p['action'] for p in targets}
    _require(all(b.allowed_actions <= granted_actions for b in budgets.values()), 'budget_action_has_no_target')
    config['targets'] = targets
    config['budgets'] = {key: asdict(value) | {'allowed_actions': sorted(value.allowed_actions)} for key, value in budgets.items()}
    config['capacity_profiles'] = profile_rows
    return config, {'schema': 'cityverse.resource-enablement-report/v1', 'targets': matrix,
        'native_execution_verified': False, 'note': 'Configured authority is not capacity, installation or service-effect proof.'}


_FIELDS = {
    'qos': ({'origin'}, {'controller_origin', 'timeout', 'token_file'}),
    'kubernetes': ({'context', 'namespace', 'pod_allowlist'},
                   {'in_place_resize', 'observer_origin', 'token_file', 'timeout'}),
    'upf': ({'origin', 'templates'}, {'timeout', 'token_file'}),
    'applications': ({'origin', 'templates'}, {'timeout', 'token_file'}),
    'nodes': ({'origin', 'pools'}, {'timeout', 'token_file'}),
    'service_routes': ({'journal_file', 'context', 'namespace', 'session_targets'}, {'scenario_transition'}),
    'kubernetes_scale': ({'context', 'namespace', 'deployments'},
                         {'min_replicas', 'max_replicas', 'ready_timeout_seconds', 'timeout'}),
}


def _name(value):
    from backend.onprem.domain.intents.contracts import resource_name_match
    return resource_name_match(value, 253)


def validate_provider_configuration(config):
    if config is None:
        return {}
    if not isinstance(config, dict) or set(config) - set(_FIELDS):
        raise ValueError('Unknown or invalid native provider configuration')
    for name, values in config.items():
        required, optional = _FIELDS[name]
        if not isinstance(values, dict) or not required <= set(values) or set(values) - required - optional:
            raise ValueError('Incomplete or unknown native provider fields: ' + name)
        if name == 'service_routes' and 'scenario_transition' in values:
            setting = values['scenario_transition']
            if not isinstance(setting, dict) or set(setting) != {'enabled'} or type(setting['enabled']) is not bool:
                raise ValueError('Explicit scenario transition commissioning setting required')
        for key in ('origin', 'controller_origin', 'observer_origin'):
            if key not in values:
                continue
            parsed = urlsplit(values[key])
            if (parsed.scheme not in {'http', 'https'} or not parsed.hostname or parsed.username
                    or parsed.password or parsed.path not in {'', '/'} or parsed.query or parsed.fragment):
                raise ValueError('Fixed native provider origin required: ' + name)
        for key in ('journal_file',):
            if key in values and (not isinstance(values[key], str) or not Path(values[key]).is_absolute()):
                raise ValueError('Absolute operator-owned native provider path required: ' + name)
        if 'timeout' in values and (type(values['timeout']) not in (int, float)
                                    or not 0 < values['timeout'] <= 30):
            raise ValueError('Bounded native provider timeout required: ' + name)
        if 'context' in values and (not isinstance(values['context'], str) or not values['context'].strip()):
            raise ValueError('Exact native Kubernetes context required')
        if 'namespace' in values and not _name(values['namespace']):
            raise ValueError('Exact native Kubernetes namespace required')
        if 'in_place_resize' in values and type(values['in_place_resize']) is not bool:
            raise ValueError('Explicit boolean native resize capability required')
        for key in ('templates', 'pools', 'pod_allowlist'):
            if key in values:
                rows = values[key]
                if (not isinstance(rows, (list, tuple)) or (not rows and not (name == 'upf' and key == 'templates')) or len(rows) > 64
                        or not all(_name(row) for row in rows) or len(set(rows)) != len(rows)):
                    raise ValueError('Unique nonempty bounded provider scope required: ' + key)
        if name == 'kubernetes_scale':
            from backend.onprem.domain.intents.managed_actions import scale_rejection
            rows = values['deployments']
            if (not isinstance(rows, dict) or not rows or len(rows) > 64
                    or not all(_name(k) and isinstance(v, str) for k, v in rows.items())):
                raise ValueError('Exact commissioned scalable Deployment map required')
            refused = sorted(f'{k}:{scale_rejection(v)}' for k, v in rows.items() if scale_rejection(v))
            if refused:
                raise ValueError('Deployment is not horizontally scalable: ' + ','.join(refused))
            low, high = values.get('min_replicas', 1), values.get('max_replicas', 3)
            if type(low) is not int or type(high) is not int or not 1 <= low <= high <= 10:
                raise ValueError('Bounded integer replica range 1<=min<=max<=10 required')
            ready = values.get('ready_timeout_seconds', 120)
            if type(ready) not in (int, float) or not 0 < ready <= 600:
                raise ValueError('Bounded scale readiness timeout required')
        if name == 'service_routes' and (not isinstance(values['session_targets'], dict)
                                         or not values['session_targets']):
            raise ValueError('Exact native service route session targets required')
    result = deepcopy(config)
    for values in result.values():
        values.pop('token_file', None)  # Accept legacy configuration without reading credentials.
    return result
