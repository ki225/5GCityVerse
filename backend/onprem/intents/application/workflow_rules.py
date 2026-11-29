"""Shared operation invariants; no task registry or natural-language compiler."""
import json
from backend.onprem.storage.core.connection import OperationalError
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import ServiceIntent, SessionKey
from dataclasses import replace
from backend.onprem.domain.intents.action_contracts import ActionReceipt, ActionRequest
from backend.onprem.domain.intents.policy import EffectivePolicyResolver, QoSPolicyClaim
from dataclasses import asdict, is_dataclass
from backend.onprem.intents.application.execution import invoke

class FleetDependencyBlocked(ContractError):
    pass

async def assert_independent_fleet_lifetime(service,intent,owner):
    traffic=await invoke(service.repository.current_intent_traffic,intent.intent_id,owner)
    if not traffic:
        return  # A policy-only intent does not own a native fleet lifetime.
    if not all(callable(getattr(service.repository,name,None)) for name in
            ('dependency_version','begin_fleet_closing','assert_fleet_open')):
        raise FleetDependencyBlocked('fleet_closing_repository_upgrade_required')
    try:
        epoch=await invoke(service.repository.dependency_version)
    except OperationalError:
        raise FleetDependencyBlocked('fleet_closing_repository_state_unavailable') from None
    others=[]
    for other_owner,raw in await invoke(lambda:list(service.repository.iter_active())):
        if raw['intent_id']!=intent.intent_id:
            candidate=ServiceIntent.from_dict({k:v for k,v in raw.items() if k in ServiceIntent.__dataclass_fields__})
            if candidate.is_active(service.clock()):others.append(candidate)
    claims=await invoke(service.repository.other_current_policy_sessions,intent.intent_id)
    if not others and not claims:
        return epoch
    snapshot=await service._snapshot(intent)
    request_id=traffic.get('receipt',{}).get('requestId')
    if not request_id or snapshot.traffic_request_id!=request_id:
        raise FleetDependencyBlocked('owned_fleet_scope_unconfirmed')
    # The native current snapshot is the whole owned traffic request, never the
    # releasing intent's selector. Every co-resident PDU belongs to the device.
    devices={(s.key.network_scope,s.key.supi) for s in snapshot.sessions}
    for key in claims:
        try:
            fields=json.loads(key)
            if not isinstance(fields,list) or len(fields)!=4:
                raise ValueError
            native=SessionKey(*fields)
            if native.token!=key:
                raise ValueError
            scope,supi=native.network_scope,native.supi
        except (TypeError,ValueError,ContractError):
            raise FleetDependencyBlocked('dependent_policy_identity_unconfirmed') from None
        if (scope,supi) in devices:
            raise FleetDependencyBlocked('owned_fleet_has_dependent_intents')
    for candidate in others:
        membership=service.membership.resolve(candidate,snapshot.sessions)
        if membership.rejected:
            raise FleetDependencyBlocked('dependent_membership_unconfirmed')
        if membership.members:
            raise FleetDependencyBlocked('owned_fleet_has_dependent_intents')
    return epoch

async def close_owned_fleet(service,intent,owner,operation_id):
    from backend.onprem.domain.intents.contracts import IntentConflict
    epoch=await assert_independent_fleet_lifetime(service,intent,owner)
    if epoch is None:return
    # A pending owned delta must first stop future dispatch and account for its
    # unknown native commands. Its leases transfer to this SAME full release;
    # unrelated outstanding operations still block the closing transaction.
    quiesce=getattr(getattr(service,'population_coordinator',None),'quiesce_for_release',None)
    if callable(quiesce):
        await invoke(quiesce,intent,owner,operation_id)
        epoch=await assert_independent_fleet_lifetime(service,intent,owner)
    try:
        await invoke(service.repository.begin_fleet_closing,intent.intent_id,owner,operation_id,epoch)
    except IntentConflict as error:
        reasons={
            'Fleet dependency epoch changed before closing':'fleet_closing_waiting_for_dependency_epoch',
            'Fleet dependencies have outstanding operations':'fleet_closing_waiting_for_outstanding_operations',
            'Owned release operation required for fleet closing':'fleet_closing_authority_unconfirmed',
            'Native city fleet closing owner changed':'fleet_closing_owner_changed',
        }
        raise FleetDependencyBlocked(reasons.get(str(error),'fleet_closing_unconfirmed')) from None

class SharedQoSRuntime:
    def __init__(self, repository, registry, claim_authorizer):
        self.repository, self.registry, self.claim_authorizer = repository, registry, claim_authorizer
        self.coordinator = EffectivePolicyResolver()

    def prepare(self, intent, actions, *, snapshot=None):
        claims = []
        keys = {key for action in actions for key in action.session_keys}
        rows, previous = self.repository.qos_state(keys,intent_id=intent.intent_id)
        if self.claim_authorizer is None:
            raise ContractError('qos_allocation_authority_not_configured')
        for action in actions:
            for key in action.session_keys:
                claim = self.claim_authorizer(intent,action,key)
                claims.append({'target_id':action.target_id,'claim':claim.to_dict()})
        retained = [r for r in rows if r['claim']['intent_id'] != intent.intent_id]
        combined = retained + claims
        target_by_key = {}
        for row in rows + claims:
            key = row['claim']['member']['session_token']
            if key in target_by_key and target_by_key[key] != row['target_id']:
                raise ContractError('shared_session_target_changed')
            target_by_key[key] = row['target_id']
        effective = {p.member.session_token:p for p in self.coordinator.reconcile(tuple(QoSPolicyClaim.from_dict(r['claim']) for r in combined))}
        for row in retained:
            claim=QoSPolicyClaim.from_dict(row['claim']);policy=effective[claim.member.session_token]
            if any(policy.rates_kbps[d]*1000<getattr(claim,'desired_'+d+'_bps') for d in ('ul','dl')):
                raise ContractError('qos_existing_claim_would_be_reduced')
        # Capacity is checked on everything this intent keeps after the plan: its claims
        # committed by an earlier managed round for sessions outside this plan count too.
        own = {r['claim']['member']['session_token']:r for r in rows if r['claim']['intent_id'] == intent.intent_id}
        carried = [r for key,r in own.items() if key not in keys]
        capacity = ({p.member.session_token:p.rates_kbps for p in self.coordinator.reconcile(tuple(
            QoSPolicyClaim.from_dict(r['claim']) for r in combined + carried))} if carried
            else {k:p.rates_kbps for k,p in effective.items()})
        checker=getattr(getattr(self.claim_authorizer,'__self__',None),'validate_effective_qos',None)
        if callable(checker):
            if snapshot is None:raise ContractError('qos_current_capacity_snapshot_missing')
            checker(intent,snapshot,capacity)
        elif snapshot is not None and (snapshot.measurement_requests or any(m.name.startswith('path_') for m in snapshot.metrics)):
            raise ContractError('qos_merged_capacity_authority_missing')
        return {'claims':combined,'capacity_rates':capacity,'previous':previous,'effective':effective,'targets':target_by_key,'updates':{},'receipts':[],'actions':actions,
                'own_claims':own,'definition_intent':intent,'capacity_snapshot':snapshot,'capacity_checker':checker}

    def scopes(self, prepared):
        return [*('session:'+k for k in prepared['targets']),*('resource:'+v for v in prepared['targets'].values())]

    def requests(self, intent, operation_id, prepared):
        requests = []
        for action in prepared.get('actions',()):
            original = ActionRequest('update_qos',action.target_id,intent.intent_id,operation_id,action.expected_version,action.parameters,action.session_keys)
            current = self.registry.get('update_qos').provider.inspect(original)
            if current['version'] != action.expected_version:
                raise ContractError('native_qos_cohort_changed')
        for key, policy in sorted(prepared['effective'].items()):
            request = ActionRequest('update_qos',prepared['targets'][key],policy.owner_id,operation_id,'inspect',{'rates_kbps':policy.rates_kbps},(key,))
            native = self.registry.get('update_qos').provider.inspect(request)
            requests.append(replace(request,expected_version=native['version']))
        checker=prepared.get('capacity_checker')
        if callable(checker):
            checker(intent,prepared['capacity_snapshot'],prepared.get('capacity_rates')
                    or {k:p.rates_kbps for k,p in prepared['effective'].items()})
        return tuple(requests)

    def installed(self, prepared, receipt):
        key = receipt.request.session_keys[0]
        prior = prepared['previous'].get(key)
        prepared['updates'][key] = {'target_id':receipt.request.target_id,'baseline':prior['baseline'] if prior else receipt.to_dict(),'receipt':receipt.to_dict(),'value':prepared['effective'][key].to_dict()}

    def commit(self, intent_id, operation_id, prepared, scopes):
        from backend.onprem.domain.intents.policy import from_verified_commit
        definition=(from_verified_commit(prepared['definition_intent'],prepared['claims'],prepared['updates'])
                    if 'definition_intent' in prepared else None)
        self.repository.commit_qos(intent_id,operation_id,prepared['claims'],prepared['updates'],scopes,
            **({'desired_definition':definition} if definition is not None else {}))

    def commit_verified(self, intent_id, operation_id, prepared, scopes):
        """Commit only this intent's claims whose session was installed and verified.

        A joint plan claim can cover sessions whose action never ran, failed or was
        restored; those new claims are dropped (other intents' retained claims are
        kept). This intent's claims committed by an earlier round for sessions not
        installed now are kept unchanged: a later managed round never orphans them.
        """
        updated = prepared['updates']
        claims = [row for row in prepared['claims'] if row['claim']['intent_id'] != intent_id
                  or row['claim']['member']['session_token'] in updated]
        claims += [row for key, row in sorted(prepared.get('own_claims', {}).items()) if key not in updated]
        self.commit(intent_id, operation_id, dict(prepared, claims=claims), scopes)

    def release_plan(self, intent_id):
        rows, previous = self.repository.qos_state(intent_id=intent_id)
        remaining = [r for r in rows if r['claim']['intent_id'] != intent_id]
        effective = {p.member.session_token:p for p in self.coordinator.reconcile(tuple(QoSPolicyClaim.from_dict(r['claim']) for r in remaining))}
        return {'claims':remaining,'previous':previous,'effective':effective,'targets':{k:r['target_id'] for k,r in previous.items()},'updates':{}}

    def final_release_receipt(self, record):
        """Latest native owner/operation fence plus the very first original baseline."""
        latest = ActionReceipt.from_dict(record['receipt'])
        first = ActionReceipt.from_dict(record['baseline'])
        latest.before = first.before
        return latest

    def retirements(self, prepared):
        return tuple((key,self.final_release_receipt(record)) for key,record in prepared['previous'].items() if key not in prepared['effective'])

def document(value):
    if hasattr(value, 'to_dict'):
        return document(value.to_dict())
    if is_dataclass(value):
        return document(asdict(value))
    if isinstance(value,dict):
        return {k:document(v) for k,v in value.items()}
    if isinstance(value,(tuple,list,set,frozenset)):
        return [document(v) for v in value]
    return value

def model_failure(error):
    """Map trusted exception types to fixed public values, never provider data."""
    from backend.onprem.agents.model.model_client import StructuredOutputError
    if isinstance(error,StructuredOutputError):
        codes={'refusal':'model_refused','incomplete':'model_response_incomplete',
            'schema':'model_response_schema_invalid','transport':'model_transport_unavailable'}
        category=error.category if error.category in codes else 'schema'
        return {'code':codes[category],'category':category,'stage':'response'}
    from backend.onprem.intents.planning.proposals import (
        ModelProposalUnavailable,
        ModelProposalTransportUnavailable,
        ModelProposalTimeoutUnavailable,
        ModelProposalIncompleteUnavailable,
        ModelProposalToolUnavailable,
        ModelProposalSchemaUnavailable,
        ModelProposalValidationUnavailable,
        ModelProposalRefusalUnavailable,
    )
    for kind,category,stage in (
        (ModelProposalTimeoutUnavailable,'timeout','transport'),
        (ModelProposalTransportUnavailable,'transport','transport'),
        (ModelProposalIncompleteUnavailable,'incomplete','transport'),
        (ModelProposalRefusalUnavailable,'refusal','response'),
        (ModelProposalToolUnavailable,'tool','tool'),
        (ModelProposalSchemaUnavailable,'schema','proposal_schema'),
        (ModelProposalValidationUnavailable,'validation','validation'),
        (ModelProposalUnavailable,'unavailable','proposal')):
        if isinstance(error,kind):
            result = {'code':'model_proposal_unavailable','category':category,'stage':stage}
            if kind is ModelProposalSchemaUnavailable:
                from backend.onprem.intents.planning.proposals import safe_proposal_schema_diagnostic
                diagnostic = safe_proposal_schema_diagnostic(error)
                if diagnostic is not None:
                    result['proposal_schema_diagnostic'] = diagnostic
            return result
    return None
