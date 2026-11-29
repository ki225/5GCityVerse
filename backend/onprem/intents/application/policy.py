"""Capture owned native facts before materializing server-only parameters."""
from backend.onprem.domain.intents.action_contracts import SERVER_PARAMETERS
from dataclasses import dataclass, replace
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.domain.evidence.sessions import session_rows


@dataclass(frozen=True)
class NativeOperationAnchor:
    intent_id: str
    operation_id: str
    traffic_request_id: str
    round_id: str
    generation: int

    def __post_init__(self):
        if (any(not isinstance(v, str) or not v for v in
                (self.intent_id, self.operation_id, self.traffic_request_id, self.round_id))
                or type(self.generation) is not int or self.generation < 1):
            raise ActuationBlocked('native_operation_anchor_invalid')

def native_snapshot_reader(provider):
    reader = getattr(provider, 'snapshot_reader', None) or getattr(provider, '_snapshot', None)
    return reader if callable(reader) else getattr(getattr(provider, 'registry', None), 'current_snapshot_reader', None)

def materialize_native_parameters(request, names, provider, anchor=None):
    names = frozenset(names)
    if not names:
        return request
    if not names <= SERVER_PARAMETERS.get(request.action, frozenset()):
        raise ActuationBlocked('unsupported_server_parameter')
    if names.intersection(request.parameters):
        raise ActuationBlocked('model_supplied_server_parameter')
    if type(anchor) is not NativeOperationAnchor:
        raise ActuationBlocked('native_operation_anchor_required')
    if (anchor.intent_id, anchor.operation_id) != (request.owner_id, request.operation_id):
        raise ActuationBlocked('native_operation_anchor_owner_changed')
    registry = getattr(provider, 'registry', None)
    reader = native_snapshot_reader(provider)
    if not callable(reader):
        raise ActuationBlocked('current_native_round_reader_required')
    snapshot = reader()
    def assert_anchor(value):
        if (value.get('roundId'), value.get('generation'), value.get('requestId')) != (
                anchor.round_id, anchor.generation, anchor.traffic_request_id):
            raise ActuationBlocked('native_operation_anchor_scope_changed')
    assert_anchor(snapshot)
    transition = getattr(registry, 'scenario_transition_adapter', None)
    attachment_reader = getattr(registry, 'current_scenario_attachment_reader', None)
    if request.action == 'bind_application_endpoint' and transition is not None and callable(attachment_reader):
        attachment = attachment_reader(anchor.round_id)
        if attachment is not None:
            if attachment.get('intent_id') != request.owner_id:
                raise ActuationBlocked('Scenario transition attachment belongs to another intent')
            import json
            binding = attachment['binding']
            binding = json.loads(binding) if isinstance(binding, str) else binding
            return transition.materialize(request, binding, attachment['owner'])
    if (not snapshot.get('roundId') or type(snapshot.get('generation')) is not int
            or snapshot['generation'] < 1 or snapshot.get('stage') in {'completed', 'cleaning'}):
        raise ActuationBlocked('current_native_round_required')
    ownership_reader = getattr(registry, 'current_ownership_reader', None)
    if not callable(ownership_reader):
        raise ActuationBlocked('current_native_traffic_owner_required')
    ownership = ownership_reader(snapshot['roundId'])
    lease = (ownership or {}).get('lease', {})
    if ((ownership or {}).get('state') != 'active' or lease.get('intent_id') != request.owner_id
            or not snapshot.get('requestId') or lease.get('request_id') != snapshot['requestId']):
        raise ActuationBlocked('current_native_traffic_owner_changed')
    rows = session_rows(snapshot)
    selected = [row for row in rows if row.get('sessionKey') in request.session_keys]
    if not selected or len(selected) != len(request.session_keys) or len(set(request.session_keys)) != len(selected):
        raise ActuationBlocked('current_native_session_scope_required')
    if any(row.get('generation', snapshot['generation']) != snapshot['generation'] for row in selected):
        raise ActuationBlocked('current_native_session_generation_changed')
    values = {'round_id': snapshot['roundId'], 'generation': snapshot['generation']}
    if request.action in {'start_service_flows', 'stop_service_flows'} and registry is not None:
        if any(registry.for_session(snapshot, row).get('application_instance_id') != request.target_id for row in selected):
            raise ActuationBlocked('native_flow_application_target_changed')
    if 'expected_population_revision' in names:
        value = snapshot.get('populationRevision')
        if type(value) is not int or value < 0:
            raise ActuationBlocked('current_native_population_revision_required')
        values['expected_population_revision'] = value
    if request.action == 'bind_application_endpoint':
        if len(selected) != 1 or registry is None:
            raise ActuationBlocked('one_native_endpoint_session_required')
        row = selected[0]
        endpoint = registry.endpoint(request.parameters['application_instance_id'])
        path = registry.session(request.session_keys[0], endpoint['address'])
        if (endpoint.get('owner_id') != request.owner_id or path.get('upf_target_id') != request.parameters['upf_target_id']
                or path.get('session_key') != request.session_keys[0] or path.get('upf_epoch') != row.get('upfEpoch')):
            raise ActuationBlocked('native_endpoint_or_upf_owner_changed')
        values.update(service_type=row.get('service_type'), demand_group_id=row.get('demandGroupId'),
                      upf_epoch=path.get('upf_epoch'))
        app = registry.inspect_application(request.parameters['application_instance_id'])
        values['expected_app_version'] = app.get('version')
    if any(name not in values or values[name] is None or values[name] == '' for name in names):
        raise ActuationBlocked('current_native_parameter_evidence_missing')
    closing = reader()
    assert_anchor(closing)
    if any(closing.get(k) != snapshot.get(k) for k in ('roundId', 'generation', 'populationRevision')):
        raise ActuationBlocked('current_native_round_changed')
    if [row for row in session_rows(closing) if row.get('sessionKey') in request.session_keys] != selected:
        raise ActuationBlocked('current_native_session_scope_changed')
    if ownership_reader(snapshot['roundId']) != ownership:
        raise ActuationBlocked('current_native_traffic_owner_changed')
    return replace(request, parameters=dict(request.parameters) | {name: values[name] for name in names})

from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import ServiceIntent, session_supi
from backend.onprem.domain.intents.policy import QoSPolicyClaim, EffectivePolicyResolver, validate_definition, native_effective_configuration, encoded, observer_configuration_cost

def shared_observation(service,intent,snapshot,membership):
    """Authorize only a read lock on positively known current shared policies."""
    from backend.onprem.domain.intents.resource_plan import PlanAction
    from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
    keys={m.session_token for m in membership.members}
    claims,records=service.repository.qos_state(keys)
    if not records:return {'scopes':[],'records':{},'policies':{}}
    if service.qos_claim_authorizer is None:raise ContractError('shared_observation_authority_missing')
    active={}
    for owner,value in service.repository.iter_active():
        if len(active)>=1000:raise ContractError('active_service_policy_census_bound_exceeded')
        contract=ServiceIntent.from_dict({k:v for k,v in value.items() if k in ServiceIntent.__dataclass_fields__})
        if contract.is_active(service.clock()):active[contract.intent_id]=contract
    for row in claims:
        claim=QoSPolicyClaim.from_dict(row['claim']);contract=active.get(claim.intent_id)
        if contract is None or contract.definition_issues(service.authority):
            raise ContractError('shared_observation_current_claim_authority_missing')
        selected=service.membership.resolve(contract,snapshot.sessions)
        if selected.rejected or claim.member not in selected.members:
            raise ContractError('shared_observation_current_claim_membership_changed')
        template=validate_definition(contract,service.repository.current_qos_definition(contract.intent_id))
        if {k:v for k,v in claim.to_dict().items() if k not in {'intent_id','revision','member'}}!=template:
            raise ContractError('shared_observation_current_definition_changed')
        action=PlanAction('observe','update_qos',row['target_id'],{'rates_kbps':{
            'ul':int(claim.desired_ul_bps//1000),'dl':int(claim.desired_dl_bps//1000)}},(claim.member.session_token,),
            expected_version='read-only-current-shared-policy')
        authorized=service.qos_claim_authorizer(contract,action,claim.member.session_token)
        if (claim.revision>contract.revision or claim.allocation_authority!=authorized.allocation_authority
                or any(getattr(claim,d+'_min_bps')<getattr(authorized,d+'_min_bps')
                    or getattr(claim,d+'_max_bps')>getattr(authorized,d+'_max_bps') for d in ('ul','dl'))):
            raise ContractError('shared_observation_current_claim_bounds_changed')
    policies={p.member.session_token:p for p in EffectivePolicyResolver().reconcile(tuple(QoSPolicyClaim.from_dict(r['claim']) for r in claims))}
    if set(policies)!=set(records):raise ContractError('shared_observation_current_claims_incomplete')
    provider=service.registry.get('update_qos').provider
    inventory=provider.current_policy(tuple(sorted(records)))
    bindings={b.key.token:b for b in snapshot.sessions}
    versions=dict(snapshot.target_versions)
    validator=getattr(getattr(getattr(service,'pre_traffic_admission',None),'planner',None),'validator',None)
    validator=validator or getattr(service.qos_claim_authorizer,'__self__',None)
    observed_cost=0
    for key,record in records.items():
        if inventory['session_versions'].get(key)!=versions.get(key):
            raise ReobserveBeforeWrite('shared_observation_native_configuration_changed')
        native_effective_configuration(inventory['sessions'][key],bindings[key],policies[key],record['receipt'])
        if encoded(record['value'])!=encoded(policies[key].to_dict()):
            raise ContractError('shared_observation_effective_claim_set_changed')
        observed_cost+=observer_configuration_cost(validator,intent,policies[key],record['target_id'],session_supi(key))
    if observed_cost>validator.budgets[intent.resource_budget_id].maximum_cost:
        raise ContractError('population_observe_effective_budget_exceeded')
    return {'scopes':sorted({'session:'+k for k in records}|{'resource:'+r['target_id'] for r in records.values()}),
        'records':records,'policies':policies}
