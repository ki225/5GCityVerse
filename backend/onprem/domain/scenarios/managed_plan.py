"""Round-scoped preparation receipts for automatic RAN and UPF placement."""
from copy import deepcopy
import re

from backend.onprem.domain.intents.managed_actions import LATE_BOUND_VERSION, TOPOLOGY_ACTION_KINDS
from backend.onprem.domain.intents.contracts import compact_json_digest
from backend.onprem.core.errors import RoundConflict
from backend.onprem.domain.scenarios.iteration import _id, _instant, _need, action_key, action_namespace


def direct_placement(assessment):
    """New discussions route a selected topology option or hold to direct preparation."""
    if 'placementSelection' not in assessment:
        return False
    candidates = assessment.get('candidates', ())
    def placement(candidate):
        actions = candidate.get('actions')
        return actions and all(action.get('kind') in TOPOLOGY_ACTION_KINDS for action in actions)
    selection = assessment.get('placementSelection') or {}
    candidate = next((raw for raw in candidates if compact_json_digest(raw) == selection.get('candidateDigest')), None)
    if not any(placement(raw) for raw in candidates):
        return bool(len(candidates) == 1 and candidate is not None and candidate.get('decision_kind') == 'no-op'
                    and candidate.get('actions') == [] and selection.get('source') == 'proposal'
                    and selection.get('modelResponseId') == candidate.get('model_response_id'))
    return candidate is None or bool(placement(candidate)) or candidate.get('decision_kind') == 'no-op'


def prepared_operation(current, operation_id=None, request=None):
    """Accept historical decisions or the exact operation from this round's prepared plan."""
    plan = current.get('managedPlan')
    if plan is None:
        return (current.get('authorization') or {}).get('state') == 'allowed'
    if type(plan) is not dict:
        return False
    decision = current.get('decision') or {}
    operations = plan.get('operationIds') or []
    requests = plan.get('preparedRequests')
    if (type(operations) is not list or not operations or not all(_id(k) for k in operations)
            or type(requests) is not list or len(requests) != len(operations)
            or current.get('authorization') is not None or current.get('decisionRoundId') != plan.get('decisionRoundId')
            or decision.get('formalOperationId') != plan.get('formalOperationId')
            or plan.get('proposalDigest') != compact_json_digest(plan.get('plan'))
            or decision.get('operationIds') != operations or set(operations) != set(current.get('operations', {}))):
        return False
    if operation_id is None:
        return True
    return operation_id in operations and (request is None or compact_json_digest(request)
            == compact_json_digest(requests[operations.index(operation_id)]))


def _selected(assessment, payload):
    selection = assessment.get('placementSelection') or {}
    digest, response = payload.get('selectedCandidateDigest'), payload.get('selectedModelResponseId')
    matches = [p for p in assessment.get('candidates', []) if compact_json_digest(p) == digest]
    _need(_id(response) and len(matches) == 1 and selection.get('candidateDigest') == digest
          and selection.get('modelResponseId') == response and selection.get('source') in {'proposal','model-choice'},
          'scenario.managed_plan_model_selection_changed')
    if selection['source'] == 'proposal':
        _need(matches[0].get('model_response_id') == response, 'scenario.managed_plan_model_response_changed')
    return matches[0]


def transition(value, current, event, payload, now, plan_tools=None):
    """plan_tools: (ResourcePlan, build_schedule), injected by the storage layer (scenarios stay pure)."""
    binding = value.get('nativeIntentBinding') or {}
    formal = payload.get('formalOperationId')
    _need(current and value['phase'] in {'proposal-ready','decision-paused'} and binding.get('state') == 'bound'
          and formal == binding.get('operationId') == current['decision'].get('formalOperationId')
          and current.get('decisionRoundId') == payload.get('decisionRoundId') and not current['operations']
          and current['decision']['kind'] == 'proposal-only' and not any(k in current for k in
              ('authorization','managedPlan','managedPlanRejection','managedPlanHold'))
          and _id(formal) and payload.get('evidenceRefs') == [formal]
          and _instant(current['input']['observedAt']) <= _instant(payload.get('checkedAt')) <= now,
          'scenario.managed_plan_round_changed')
    common = {'decisionRoundId','formalOperationId','evidenceRefs','checkedAt'}
    if event == 'managed-plan-rejected':
        reasons = payload.get('reasonCodes')
        _need(set(payload) == common | {'reasonCodes'} and type(reasons) is list and reasons
              and all(type(s) is str and s for s in reasons) and any(raw.get('actions') and
                  all(a.get('kind') in TOPOLOGY_ACTION_KINDS for a in raw['actions'])
                  for raw in current['assessment'].get('candidates', ())), 'scenario.managed_plan_rejection_invalid')
        current.update(managedPlanRejection=deepcopy(payload), state='decision-paused', pauseReason=reasons[0])
        value.update(phase='decision-paused',blockReason=reasons[0],pauseReason=reasons[0],attentionRequired=True)
        return
    common |= {'proposalId','selectedCandidateDigest','selectedModelResponseId'}
    selected = _selected(current['assessment'], payload)
    _need((selected.get('intent_id'),selected.get('intent_revision')) ==
          (binding['nativeIntent']['intent_id'], binding['nativeIntent']['revision']),
          'scenario.managed_plan_intent_changed')
    decision = dict(kind='adjust',decisionRoundId=current['decisionRoundId'],formalOperationId=formal,
                    proposalId=payload.get('proposalId'),evidenceRef=formal)
    if event == 'managed-plan-hold':
        _need(set(payload) == common and selected.get('decision_kind') == 'no-op' and selected.get('actions') == []
              and selected.get('plan_id') == payload['proposalId'], 'scenario.managed_plan_hold_changed')
        current.update(managedPlanHold=deepcopy(payload),decision=dict(decision,kind='no-op',
                       reason=selected['decision_reason']),state='no-op',executionState='not_started',pauseReason=None)
        value.update(phase='waiting-user',stopReason='explicit-no-op',blockReason=None,pauseReason=None,
                     userActionEligible=True,attentionRequired=False,decisionState='no-op')
        return
    from backend.onprem.domain.intents.action_contracts import ActionRequest
    _need(plan_tools is not None, 'scenario.managed_plan_tools_missing')
    ResourcePlan, build_schedule = plan_tools
    fields = common | {'plan','proposalDigest','operationIds','preparedRequests','preflightDigests',
                       'predictionBasis','checkEvidence'}
    _need(set(payload) in (fields, fields | {'schedule'}) and payload.get('predictionBasis') == 'measured-after-placement',
          'scenario.managed_plan_fields_invalid')
    try:
        plan = ResourcePlan.from_dict(payload['plan'])
        proposed = ResourcePlan.from_dict(selected)
        schedule = build_schedule(plan.actions)
        requests = [ActionRequest.from_dict(r) for r in payload['preparedRequests']]
    except (ValueError, KeyError, TypeError) as error:
        raise RoundConflict('scenario.managed_plan_malformed') from error
    ids = [action_key(action_namespace(current), a.action_id) for a in plan.actions]
    kinds = {a.kind for a in plan.actions}
    _need(kinds and kinds <= TOPOLOGY_ACTION_KINDS and payload['proposalId'] == plan.plan_id == proposed.plan_id
          and payload['proposalDigest'] == compact_json_digest(payload['plan'])
          and plan.intent_id == proposed.intent_id == binding['nativeIntent']['intent_id']
          and plan.intent_revision == proposed.intent_revision == binding['nativeIntent']['revision']
          and plan.actions == proposed.actions and payload['operationIds'] == ids and len(requests) == len(ids)
          and type(payload['preflightDigests']) is list and len(payload['preflightDigests']) == len(ids)
          and all(type(item) is str and re.fullmatch(r'[a-f0-9]{64}', item) for item in payload['preflightDigests'])
          and not any(set(ids) & set(r['operations']) for r in value['rounds'][:-1])
          and payload.get('schedule') == (schedule.to_dict() if len(ids)>1 else None),
          'scenario.managed_plan_actions_changed')
    checks = payload['checkEvidence']
    required = {'native:affected-service-census'}
    if 'deploy_gnb' in kinds:
        required.add('gnb-runtime:facility-ready')
    if 'reattach_ue' in kinds:
        required.add('ue-runtime:reattach_ue_via_gnb')
    if kinds & {'add_upf','assign_sessions'}:
        required.add('native-upf-controller:expected-version-cas')
    _need(type(checks) is list and all(_id(s) for s in checks) and required <= set(checks),
          'scenario.managed_plan_preflight_missing')
    for action, key, req in zip(plan.actions, ids, requests):
        _need((req.action,req.owner_id,req.operation_id,req.target_id,req.parameters,req.session_keys) ==
              (action.kind,plan.intent_id,key,action.target_id,action.parameters,action.session_keys)
              and (req.expected_version == action.expected_version or action.kind in {'add_upf','assign_sessions'}
                   and action.expected_version == LATE_BOUND_VERSION), 'scenario.managed_plan_preflight_changed')
    current.update(managedPlan=deepcopy(payload),decision=dict(decision,operationIds=ids,reason='city.managed_plan_prepared'),
                   state='decided',executionState='prepared',pauseReason=None,
                   operations={key:dict(state='pending',receipts=[]) for key in ids})
    value.update(phase='decided',executionState='prepared',blockReason=None,pauseReason=None,attentionRequired=False)
