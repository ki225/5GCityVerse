PURPOSES = {
    'validate_proposal': '檢查模型回傳的候選方案格式',
    'propose_resource_plans': '提出資源配置候選方案',
    'request_measurement': '指出仍缺少的網路量測',
    'execute_decision': '執行已核准的資源方案',
    'restore_owned_resources': '還原本次操作持有的資源',
}


def public_execution(page, operation):
    """Pure public view of an already owner-checked event page."""
    operation_id = operation['operation_id']
    if page is None:
        return dict(schema='cityverse.execution.v1', operationId=operation_id, availability='unavailable',
                    status='not_started', events=[], nextCursor=0, hasMore=False, gap=False)
    events = []
    for raw in page['events'][-200:]:
        kind = raw.get('kind')
        if kind in {'deterministic_port', 'deterministic_recovery'}:
            kind = 'tool'
        if kind not in {'agent', 'model', 'tool'} or raw.get('role') not in {'capacity_deployment', 'qos_policy', 'session_continuity'}:
            continue
        status = {'entered':'started', 'waiting':'started', 'received':'completed', 'finished':'completed'}.get(raw.get('status'), raw.get('status'))
        if status not in {'started','completed','failed','cancelled'}:
            continue
        item = dict(sequence=raw['ordinal'], kind=kind, role=raw['role'], status=status, at=raw['at'])
        # Phase and tool names are identifiers, never arbitrary model/native strings.
        phase = raw.get('phase')
        if phase in {'initial', 'challenge', 'response'}:
            item['phase'] = phase
        tool = raw.get('tool')
        if tool in PURPOSES:
            item.update(tool=tool, purpose=PURPOSES[tool])
        if type(raw.get('duration_ms')) in (int,float) and 0 <= raw['duration_ms'] <= 86400000:
            item['durationMs'] = raw['duration_ms']
        summary = raw.get('output_summary')
        if isinstance(summary,dict) and summary.get('type') in {'object','array','string','number','boolean','null'}:
            item['summary'] = {k:v for k,v in summary.items() if k=='type' or k in {'fieldCount','itemCount'} and type(v) is int and 0 <= v <= 1000000}
        events.append(item)
    status = operation.get('status')
    state = ('running' if status == 'running' else
             'cancelled' if status in {'cancelled','canceled'} else
             'completed' if status == 'completed' else 'failed' if status in {'failed','degraded','recovery_required'} else 'not_started')
    result = dict(schema='cityverse.execution.v1', operationId=operation_id,
                availability='available' if events else 'no_events', status=state, events=events,
                nextCursor=page['nextCursor'], hasMore=page['hasMore'], gap=page['gap'] or len(page['events'])>200)
    plan = operation.get('plan')
    if isinstance(plan,dict) and isinstance(plan.get('actions'),list):
        allowed={'update_qos','resize_nf','add_upf','assign_sessions','provision_node','place_nf','drain_and_remove',
                 'place_application','remove_application','bind_application_endpoint','start_service_flows','reestablish_sessions',
                 'scale_nf','reattach_ue','deploy_gnb'}
        result['decision'] = {'actionCount':len(plan['actions']),
                              'actionKinds':sorted({a.get('kind') for a in plan['actions'] if isinstance(a,dict) and a.get('kind') in allowed})}
    return result


"""Allowlisted public summaries; native evidence and model proposals stay private."""
from backend.onprem.core.time_codec import clamp_max_age
from math import isfinite
import re

from backend.onprem.domain.intents.proposal_policy import REVISABLE_CODES


FEEDBACK_SCHEMA='cityverse.validator-planner-feedback/v1'
EFFECT_FLAGS=('evaluation_protocol_verified','service_effect_verified','objectives_met',
    'comparison_eligible','observed_stable','steady_state_verified','improved')


def number(value):
    try:
        return value if type(value) in (int,float) and isfinite(value) and value>=0 else None
    except OverflowError:
        return None


def enum(value, allowed):
    return type(value) is str and value in allowed


def truth(value):
    return value if type(value) is bool else None


def validator_feedback(value):
    """Bounded local reason codes and numeric evidence, without identity or text."""
    if not isinstance(value,(tuple,list)):
        return []
    result=[]
    for raw in value[:8]:
        if (not isinstance(raw,dict) or raw.get('schema')!=FEEDBACK_SCHEMA
                or not enum(raw.get('code'),REVISABLE_CODES)
                or not enum(raw.get('retryability'),{'revise_proposal','new_evidence_required'})):
            continue
        rows=[]
        constraints=raw.get('constraints')
        for row in constraints[:32] if isinstance(constraints,(tuple,list)) else ():
            if not isinstance(row,dict) or not enum(row.get('direction'),{'ul','dl'}):
                continue
            rows.append({'direction':row['direction'],**{key:number(row.get(key)) for key in
                ('current_qer_bps','proposed_bps','allowed_bps','actual_bps','required_bps','evidence_expires_at')}})
        item={'schema':FEEDBACK_SCHEMA,'code':raw['code'],'retryability':raw['retryability'],'constraints':rows}
        aggregate=raw.get('aggregate_constraints')
        if isinstance(aggregate,(tuple,list)):
            item['aggregate_constraints']=[{'direction':row['direction'],'scope':row['scope'],
                **{key:number(row.get(key)) for key in ('proposed_post_load_bps','allowed_bps','evidence_expires_at')}}
                for row in aggregate[:32] if isinstance(row,dict) and enum(row.get('direction'),{'ul','dl'})
                and enum(row.get('scope'),{'resource','per_session'})]
        result.append(item)
    return result


def effect_summary(value, operation=None):
    """Preserve boolean false versus unconfirmed null; strip native row identity."""
    raw=value if isinstance(value,dict) else {}
    operation=operation if isinstance(operation,dict) else {}
    result={key:truth(operation[key] if key in operation else raw.get(key)) for key in EFFECT_FLAGS}
    for key in ('met','protected_services_met','same_membership','fresh_window','path_changed'):
        if key in raw:
            result[key]=truth(raw[key])
    for key in ('observed_at','window_started_at'):
        if key in raw:
            result[key]=number(raw[key])
    result['evaluation_gap_seconds']=number(raw.get('evaluation_gap_seconds'))
    result['outage_seconds']=None  # No exact native outage producer is commissioned.
    result['disrupted_flow']=truth(raw.get('disrupted_flow'))
    result['comparison_basis']=(raw['comparison_basis'] if enum(raw.get('comparison_basis'),
        {'same_native_job','authorized_scenario_transition','unknown'}) else 'unknown')
    if enum(raw.get('steady_state_status'),{'burst_warmup_unknown','burst_warmup_unverified','unconfirmed','unknown'}):
        result['steady_state_status']=raw['steady_state_status']
    rows=raw.get('throughput_changes')
    result['throughput_changes']=[{'metric':row['metric'],'before_bps':number(row.get('before_bps')),
        'after_bps':number(row.get('after_bps'))} for row in rows[:32]
        if isinstance(row,dict) and enum(row.get('metric'),{'ul_throughput','dl_throughput'})] if isinstance(rows,(tuple,list)) else []
    return result


ACTION_KINDS=frozenset({'update_qos','resize_nf','add_upf','assign_sessions','provision_node',
    'place_nf','drain_and_remove','place_application','remove_application','bind_application_endpoint',
    'drain_application_endpoint','reestablish_sessions','start_service_flows','stop_service_flows','drain_application',
    'scale_nf','reattach_ue','deploy_gnb'})
STATUSES=frozenset({'queued','running','completed','blocked','stale','failed','needs_definition',
    'degraded','recovery_required','traffic_admission_failed','cancelled','canceled','expired','active','satisfied'})
STAGES=STATUSES|frozenset({'observing','recovering','planning','validating','applying','verifying',
    'compiling','waiting_observation','waiting_members','waiting_dependencies','waiting_session_reservation',
    'waiting_traffic_admission','waiting_native_session_binding','starting_traffic','reobserving',
    'needs_measurement','model_unavailable','superseded','compensating','closing_population_admissions',
    'policy_restored','draining_traffic','restoring_infrastructure','releasing_traffic','precheck',
    'postcheck','restore_check','plan','apply','restore','learn','preparing_sessions'})
VERDICTS=frozenset({'passed','failed','unknown','not_applicable'})
RECEIPT_STATES=frozenset({'applying','installation_confirmed','effect_verified','compensating',
    'compensated','released','recovery_required'})


def items(value,limit=32):
    return value[:limit] if isinstance(value,(tuple,list)) else ()


def safe_enum(value,allowed):
    return value if enum(value,allowed) else None


def plan_summary(value):
    if not isinstance(value,dict):
        return None
    return {'actions':[{'kind':row['kind']} for row in items(value.get('actions'))
        if isinstance(row,dict) and enum(row.get('kind'),ACTION_KINDS)],
        **{key:number(value.get(key)) for key in ('cost','expires_at')}}


def receipt_summaries(value):
    result=[]
    for row in items(value):
        if not isinstance(row,dict):
            continue
        request=row.get('request') if isinstance(row.get('request'),dict) else {}
        result.append({'state':safe_enum(row.get('state'),RECEIPT_STATES),
            'request':{'action':safe_enum(request.get('action'),ACTION_KINDS)},
            **{key:number(row.get(key)) for key in ('started_at','installation_confirmed_at','verified_at')}})
    return result


def observation_summary(value):
    if not isinstance(value,dict):
        return None
    # Native IDs, exact cohorts, cookie bindings and receiver-path proofs have
    # no public passthrough. Numeric clocks alone do not establish fresh effect.
    return {key:number(value.get(key)) for key in ('observed_at','maximum_age_seconds')}


def control_summary(value):
    nodes=[node for node in items(value.get('graph_nodes'),3) if enum(node,{'planner','executor','validator'})]
    if not nodes:
        return None
    receipts=receipt_summaries(value.get('receipts'))
    raw_receipts=value.get('receipts')
    effect=value.get('effect') if isinstance(value.get('effect'),dict) else {}
    return {'nodes':nodes,'role':safe_enum(value.get('graph_role'),{'planner','executor','validator'}),
        'phase':safe_enum(value.get('graph_phase'),STAGES),
        'installation_verified':isinstance(raw_receipts,(tuple,list)) and 0<len(raw_receipts)<=32
            and len(receipts)==len(raw_receipts) and all(r['state'] in {'installation_confirmed','effect_verified'} for r in receipts),
        'receiver_sla_verified':effect.get('met') is True and effect.get('protected_services_met') is True,
        'comparison_eligible':truth(effect.get('comparison_eligible')),
        'restoration_verified':truth(value.get('restoration_verified')),
        'recovery_required':value.get('status')=='recovery_required',
        'desired_policy_retained':value.get('kind')!='release' and value.get('status')=='completed' and effect.get('met') is True}


def public_id(value):
    return value if type(value) is str and re.fullmatch(r'[A-Za-z0-9_.:-]{1,128}',value) else None


def scenario_summary(value):
    if not isinstance(value,dict):
        return None
    result={key:public_id(value.get(key)) for key in ('roundId','requestId','scenarioId')}
    generation=value.get('generation')
    if (not all(result.values()) or type(generation) is not int or generation<1
            or result['roundId']!=result['scenarioId']):
        return None
    return dict(result,generation=generation)


def presentation_summary(value):
    """Verify private proof joins before projecting only public identity and facts."""
    plan=value.get('plan') if isinstance(value.get('plan'),dict) else {}
    effect=value.get('effect') if isinstance(value.get('effect'),dict) else {}
    after=value.get('after') if isinstance(value.get('after'),dict) else {}
    actions=plan.get('actions')
    planned=(isinstance(plan.get('plan_id'),str) and bool(plan['plan_id']) and plan.get('intent_id')==value.get('intent_id')
        and type(plan.get('intent_revision')) is int and plan.get('intent_revision')==value.get('revision') and isinstance(actions,list)) if plan else None
    receipts=value.get('receipts')
    def matches(action, historical=False):
        if not isinstance(action,dict):
            return False
        for receipt in receipts:
            if not isinstance(receipt,dict):
                continue
            request=receipt.get('request') if isinstance(receipt.get('request'),dict) else {}
            installed=receipt.get('installed')
            if (receipt.get('action_id')==action.get('action_id') and bool(action.get('action_id'))
                    and request.get('operation_id')==value.get('operation_id')
                    and request.get('action')==action.get('kind') and request.get('target_id')==action.get('target_id')
                    and isinstance(installed,dict) and bool(installed)
                    and (receipt.get('state') in {'installation_confirmed','effect_verified'}
                        or historical and number(receipt.get('installation_confirmed_at')) is not None)):
                return True
        return False
    installation=historical=None
    if planned is True and actions and isinstance(receipts,list):
        installation=all(matches(action) for action in actions)
        historical=all(matches(action,True) for action in actions)
    verified=None
    if effect:
        observed=number(after.get('observed_at'))
        verified=(effect.get('met') is True and effect.get('protected_services_met') is True
            and effect.get('same_membership') is True and effect.get('fresh_window') is True
            and effect.get('operation_id')==value.get('operation_id') and effect.get('owner_id')==value.get('intent_id')
            and effect.get('source')=='current-native-receiver' and bool(effect.get('observation_id'))
            and effect.get('observation_id')==after.get('observation_id') and observed is not None
            and effect.get('observed_at')==observed and isinstance(effect.get('objectives'),list)
            and bool(effect['objectives']) and all(isinstance(o,dict) and o.get('status')=='passed' for o in effect['objectives'])
            and value.get('objectives_met',effect.get('objectives_met')) is True
            and value.get('service_effect_verified',effect.get('service_effect_verified')) is True
            and value.get('evaluation_protocol_verified',effect.get('evaluation_protocol_verified')) is True)
        explicit_failure=any(effect.get(key) is False for key in ('met','protected_services_met','same_membership','fresh_window')) or any(
            value.get(key,effect.get(key)) is False for key in ('objectives_met','service_effect_verified','evaluation_protocol_verified'))
        if not verified and not explicit_failure:
            verified=None
    binding=scenario_summary(value.get('scenario_binding'))
    request=public_id(value.get('expected_traffic_request_id'))
    if binding and request!=binding['requestId']:
        binding=None
    maximum_age=number(after.get('maximum_age_seconds'))
    return {'schema':'cityverse.intent-operation-summary/v1','intent_id':public_id(value.get('intent_id')),
        'operation_id':public_id(value.get('operation_id')),'intent_revision':number(value.get('revision')),
        'traffic_request_id':request,'scenario_binding':binding,'planned':planned,
        'installation_verified':installation,'installation_historical':historical,'effect_verified':verified,
        'observed_at':number(after.get('observed_at')),'maximum_age_seconds':clamp_max_age(maximum_age) if maximum_age is not None else None}


def operation_progress_summary(value):
    """running/waiting -> terminal domain verdict; old progress cannot undo it.

    Measurement/member waits remain resumable. Completed resource operations
    mean operation success only; installation, routing and SLA stay separate.
    Project only known codes, never arbitrary persisted/model/native strings.
    """
    from backend.onprem.domain.scenarios.lifecycle import operation_progress
    status, stage = safe_enum(value.get('status'),STATUSES), safe_enum(value.get('stage'),STAGES)
    phase = stage or 'operation'
    if status in {'failed', 'cancelled', 'canceled', 'stale', 'expired', 'traffic_admission_failed'}:
        return operation_progress('failed', phase)
    if stage == 'needs_measurement' and status in {'blocked','needs_definition'}:
        return operation_progress('waiting_evidence', phase,waiting_for='requested_native_measurements_pending')
    if status == 'needs_definition':
        return operation_progress('needs_input', phase)
    if status == 'completed' and stage != 'waiting_members':
        return operation_progress('succeeded', phase)
    if stage in {'needs_measurement', 'waiting_members'}:
        return operation_progress('waiting_evidence', phase,
            waiting_for='requested_native_measurements_pending' if stage == 'needs_measurement' else 'service_members_pending')
    raw = value.get('operationProgress')
    if isinstance(raw,dict):
        progress = safe_enum(raw.get('status'),{'accepted','running','waiting_evidence','retrying','needs_input'})
        if progress:
            raw_phase = safe_enum(raw.get('phase'),STAGES|{'restoration','planner','replan'})
            if raw_phase:
                phase = raw_phase
            waiting = safe_enum(raw.get('waitingFor'),{
                'current_native_evidence_pending','requested_native_measurements_pending','validation_inputs_require_replan'})
            retry = number(raw.get('retryAfterSeconds'))
            if retry is None or retry > 300:
                retry = None
            return operation_progress(progress,phase,waiting_for=waiting,retry_after=retry)
    return operation_progress('accepted' if status == 'queued' else 'running',phase)


def project_operation(result, value):
    """Build a public DTO from scratch; never copy durable evidence dictionaries."""
    # The operation and intent IDs are the existing public API identities, not
    # native session/resource identities. All nested evidence is summarized.
    if (value.get('stage') == 'discussion_proposal_only'
            or isinstance(value.get('discussion'), dict) and isinstance(value.get('scenario_control_receipt'), dict)):
        from backend.onprem.domain.intents.discussion_readmodel import project_discussion, validate_discussion_binding
        from backend.onprem.core.errors import ApplicationError
        receipt = value.get('scenario_control_receipt')
        try:
            validate_discussion_binding(receipt, value.get('discussion'))
        except (ValueError, TypeError, KeyError):
            raise ApplicationError(503, 'discussion.binding_mismatch',
                                   'Discussion result does not match its persisted input') from None
        view = project_discussion(receipt, assessment=value.get('discussion'))
        execution = view['executionState']
        status = ('blocked' if view.get('placementOutcome') == 'preflight-failed' else
                  'running' if execution in {'prepared','authorized','applying','verifying'} else
                  'failed' if execution == 'failed' else 'blocked' if execution == 'unknown' else 'completed')
        stage = ({'no-op':'managed_plan_hold','preflight-failed':'managed_plan_rejected'}.get(
            view.get('placementOutcome'), 'discussion_proposal_only') if execution == 'not_started'
            else 'applying' if execution == 'authorized' else execution)
        progress = 'running' if status == 'running' else 'failed' if status in {'failed', 'blocked'} else 'succeeded'
        met = view['observedFulfilment'] == 'met'
        return dict(operation_id=public_id(value.get('operation_id')), intent_id=public_id(value.get('intent_id')),
            revision=number(value.get('revision')), kind='discussion' if execution == 'not_started' else 'reconcile', status=status,
            stage=stage, orchestration=view,
            operationProgress=dict(status=progress, phase='discussion' if execution == 'not_started' else stage,
                waitingFor=None, retryAfterSeconds=None),
            execution=dict(status=execution), service_effect_verified=met, objectives_met=met,
            evaluation_protocol_verified=met, throughput_changes=False)
    result={key:value[key] for key in ('operation_id','intent_id')
        if type(value.get(key)) is str and len(value[key])<=256}
    for key in ('revision','created_at','updated_at'):
        if key in value:
            result[key]=number(value[key])
    result['kind']=safe_enum(value.get('kind'),{'reconcile','release','commissioning_fixture','population_change'})
    result['status']=safe_enum(value.get('status'),STATUSES)
    result['stage']=safe_enum(value.get('stage'),STAGES)
    result['operationProgress']=operation_progress_summary(value)
    for key in ('installation_verdict','routing_verdict','sla_verdict'):
        if key in value:
            result[key]=safe_enum(value[key],VERDICTS) or 'unknown'
    if 'restore_status' in value:
        result['restore_status']=safe_enum(value['restore_status'],{'not_required','not_applicable','unknown',
            'pending','restored','unverified'}) or 'unknown'
    for key in ('restoration_verified','effect_invalidated','retained_valid_configuration','replan_required'):
        if key in value:
            result[key]=truth(value[key])
    if 'plan' in value:
        result['plan']=plan_summary(value['plan'])
    for key in ('receipts','compensation','released'):
        if key in value:
            result[key]=receipt_summaries(value[key])
    for key in ('before','after'):
        if key in value:
            result[key]=observation_summary(value[key])
    if isinstance(value.get('evaluation_windows'),(tuple,list)):
        result['evaluation_window_count']=len(value['evaluation_windows'])
    protocol=value.get('measurement_protocol')
    if isinstance(protocol,dict):
        result['measurement_protocol']={key:number(protocol.get(key)) for key in
            ('minimum_window_seconds','consecutive_windows','minimum_evaluation_seconds','warmup_seconds',
             'closing_native_budget_seconds','required_remaining_seconds')}
    error=value.get('error')
    if error:
        codes=REVISABLE_CODES|frozenset({'model_proposal_unavailable','model_not_configured',
            'CITY_COMPILER_SCOPE_MISMATCH','CITY_OBJECTIVES_REQUIRED','CITY_OBJECTIVES_CONFLICT',
            'CITY_OBJECTIVES_SCOPE_UNSUPPORTED','CITY_OBJECTIVES_EVALUATION_UNSUPPORTED','CITY_OBJECTIVE_METRIC_UNAUTHORIZED',
            'model_refused','model_response_incomplete','model_response_schema_invalid','model_transport_unavailable',
            'native_installation_timeout','native_execution_deadline_exceeded','native_restoration_timeout',
            'intent_or_plan_expired_during_installation','continuous_receiver_measurement_not_configured',
            'continuous_receiver_measurement_invalid','continuous_receiver_measurement_stale',
            'effect_evaluation_protocol_unverified','service_objectives_not_met','validation_inputs_require_replan',
            'insufficient_post_installation_verification_budget','needs_measurement','unchanged_rejected_proposal'})
        result['error']={'code':safe_enum(error.get('code'),codes) or 'operation_failed'} if isinstance(error,dict) else {'code':'operation_failed'}
        if isinstance(error,dict) and enum(error.get('category'),{'timeout','transport','refusal','incomplete','tool','schema','validation','unavailable'}):
            result['error']['category']=error['category']
    provenance=value.get('model_provenance')
    if isinstance(provenance,dict):
        result['model_provenance']={'provider':safe_enum(provenance.get('provider'),{'openai'}),
            'response_received':truth(provenance.get('response_received'))}
    bootstrap=value.get('pretraffic_infrastructure')
    if isinstance(bootstrap,dict):
        phase=safe_enum(bootstrap.get('phase'),{'ready','compensated','planning','applying','preparing','recovery_required'})
        result['bootstrap']={'phase':phase,'pending':phase not in {'ready','compensated'},'service_effect_verified':False}
    result['validator_feedback']=validator_feedback(value.get('validator_feedback'))
    result['presentation_summary']=presentation_summary(value)
    result['public_actions']=public_actions(value)
    retries=value.get('precheck_retries')
    if type(retries) is int and 0<=retries<=5:
        result['retry_count']=retries
    result['effect']=effect_summary(value.get('effect'),value)
    for key in EFFECT_FLAGS:
        result[key]=result['effect'][key]
    result['throughput_changes']=result['effect']['throughput_changes']
    if 'control_result' in value:
        result['control_result']=effect_summary(value['control_result'])
    control=control_summary(value)
    if control is not None:
        result['control']=control
    return result


"""Historical public action facts; never expose native selectors or model text."""
import hashlib
import json
import math
from backend.onprem.domain.intents.action_contracts import ACTIONS


def bounded(value,maximum):
    try:return value if type(value) in (int,float) and math.isfinite(value) and 0<=value<=maximum else None
    except OverflowError:return None


def record(value):
    return value if isinstance(value,dict) else {}


def rows(value):
    return value if isinstance(value,(list,tuple)) else ()


def nonempty(value):
    return type(value) is str and 0<len(value)<=2048


def rates(parameters,keys):
    values=parameters.get('rates_by_session')
    if values is None:values={key:parameters.get('rates_kbps') for key in keys}
    if not isinstance(values,dict) or not keys or set(values)!=set(keys):return None
    rows=list(values.values())
    if any(not isinstance(r,dict) or set(r)!={'ul','dl'} or any(type(r[d]) is not int or not 1<=r[d]<=500_000 for d in ('ul','dl')) for r in rows):return None
    return {'uplink_bps':{'min':min(r['ul'] for r in rows)*1000,'max':max(r['ul'] for r in rows)*1000},
        'downlink_bps':{'min':min(r['dl'] for r in rows)*1000,'max':max(r['dl'] for r in rows)*1000},'session_count':len(keys)}


def resources(value):
    if not isinstance(value,dict) or set(value)!={'requests','limits'}:return None
    result={}
    for category in ('requests','limits'):
        row=value[category]
        if not isinstance(row,dict) or set(row)!={'cpu','memory'}:return None
        cpu,memory=row['cpu'],row['memory']
        if type(cpu) not in (str,int,float) or type(memory) not in (str,int,float):return None
        if not re.fullmatch(r'[0-9]+(?:\.[0-9]+)?m?',str(cpu)) or not re.fullmatch(r'[0-9]+(?:\.[0-9]+)?(?:[KMGT]i|[kMGT])?',str(memory)):return None
        from backend.onprem.domain.capacity.pod_requests import parse_cpu_millis, parse_memory_bytes
        try:mcpu,mib=parse_cpu_millis(cpu),parse_memory_bytes(memory)/1048576
        except (ValueError,OverflowError,RuntimeError):return None
        if bounded(mcpu,1_000_000) is None or bounded(mib,2**30) is None or min(mcpu,mib)<=0:return None
        result[category]={'cpu_mcpu':mcpu,'memory_mib':mib}
    if any(result['requests'][key]>result['limits'][key] for key in ('cpu_mcpu','memory_mib')):return None
    return result


def exact_receipt(action,receipt,operation):
    if not isinstance(receipt,dict) or not nonempty(action.get('action_id')) or receipt.get('action_id')!=action['action_id']:return False
    request=receipt.get('request')
    if not isinstance(request,dict):return False
    created=bounded(operation.get('created_at'),1e12);updated=bounded(operation.get('updated_at'),1e12);start=bounded(receipt.get('started_at'),1e12)
    if created is None or updated is None or start is None or not created<=start<=updated+1 or record(receipt.get('before')).get('version')!=action.get('expected_version'):return False
    return (request.get('operation_id')==operation.get('operation_id') and nonempty(operation.get('operation_id'))
        and nonempty(action.get('target_id')) and request.get('target_id')==action['target_id']
        and request.get('action')==action.get('kind') and nonempty(action.get('expected_version'))
        and request.get('expected_version')==action['expected_version']
        and isinstance(action.get('parameters'),dict) and isinstance(request.get('parameters'),dict)
        and request['parameters']==action['parameters'] and nonempty(request.get('owner_id'))
        and isinstance(action.get('session_keys'),(list,tuple)) and isinstance(request.get('session_keys'),(list,tuple))
        and all(nonempty(k) for k in action['session_keys']) and all(nonempty(k) for k in request['session_keys'])
        and len(set(action['session_keys']))==len(action['session_keys'])
        and tuple(request['session_keys'])==tuple(action['session_keys']))


def native_values(kind,receipt):
    before,actual,request=receipt.get('before'),receipt.get('installed'),receipt['request']
    if not isinstance(before,dict) or not isinstance(actual,dict):return None
    if before.get('version')!=request['expected_version'] or not nonempty(actual.get('version')):return None
    if kind=='update_qos':
        from backend.onprem.domain.intents.action_contracts import QER_IDENTITY_FIELDS
        from backend.onprem.domain.evidence.measurements import session_qer_identity_preserved
        from backend.onprem.domain.evidence.measurements import _ambr_qer
        keys=request['session_keys'];old=before.get('sessions');new=actual.get('sessions')
        if not isinstance(old,dict) or not isinstance(new,dict) or set(old)!=set(keys) or set(new)!=set(keys):return None
        observed=bounded(actual.get('observed_at'),1e12)
        if observed is None or not receipt['started_at']-1<=observed<=receipt['installation_confirmed_at']+1:return None
        values={}
        try:
            for key in keys:
                a,b=old[key],new[key]
                if (not isinstance(a,dict) or not isinstance(b,dict) or a.get('session_key')!=key
                        or not isinstance(b.get('qers'),list) or not 1<=len(b['qers'])<=128
                        or any(not isinstance(q,dict) or type(q.get('id')) is not int or not isinstance(q.get('pdrIds'),list) or not q['pdrIds'] for q in b['qers'])
                        or any(not nonempty(a.get(f)) and type(a.get(f)) is not int for f in QER_IDENTITY_FIELDS)
                        or any(a.get(f)!=b.get(f) for f in QER_IDENTITY_FIELDS)
                        or b.get('owner_id')!=request['owner_id'] or b.get('operation_id')!=request['operation_id']):return None
                values[key]=_ambr_qer(b['qers'])['mbrKbps']
            if not session_qer_identity_preserved(before,actual):return None
        except (ValueError,TypeError,KeyError,RuntimeError):return None
        return rates({'rates_by_session':values},keys)
    if kind=='resize_nf':
        if (not nonempty(before.get('uid')) or actual.get('uid')!=before['uid'] or not nonempty(before.get('node'))
                or actual.get('node')!=before['node'] or actual.get('owner_id')!=request['owner_id']
                or actual.get('operation_id')!=request['operation_id']):return None
        name=request['parameters'].get('container')
        containers=[c for c in rows(actual.get('containers')) if isinstance(c,dict) and c.get('name')==name]
        status=record(actual.get('status'))
        statuses=[c for c in rows(status.get('containerStatuses')) if isinstance(c,dict) and c.get('name')==name]
        old_statuses=[c for c in rows(record(before.get('status')).get('containerStatuses')) if isinstance(c,dict) and c.get('name')==name]
        if (not nonempty(name) or len(containers)!=1 or len(statuses)!=1 or statuses[0].get('ready') is not True
                or len(old_statuses)!=1 or type(old_statuses[0].get('restartCount')) is not int
                or type(statuses[0].get('restartCount')) is not int
                or statuses[0].get('restartCount')!=old_statuses[0]['restartCount']
                or containers[0].get('resources')!=statuses[0].get('resources')
                or any(isinstance(c,dict) and c.get('status')=='True' and str(c.get('type','')).startswith('PodResize') for c in rows(status.get('conditions')))):return None
        return resources(statuses[0].get('resources'))
    return None


def public_actions(operation):
    plan=operation.get('plan')
    if (not isinstance(plan,dict) or plan.get('intent_id')!=operation.get('intent_id')
            or type(plan.get('intent_revision')) is not int or plan['intent_revision']!=operation.get('revision')):return None
    actions=plan.get('actions');receipts=operation.get('receipts')
    if not isinstance(actions,(list,tuple)) or len(actions)>32:return None
    steps=[]
    for action in actions:
        if not isinstance(action,dict) or action.get('kind') not in ACTIONS:continue
        kind=action['kind'];parameters=action.get('parameters') if isinstance(action.get('parameters'),dict) else {}
        keys=action.get('session_keys')
        keys=keys if isinstance(keys,(list,tuple)) and len(keys)<=1500 and all(nonempty(k) for k in keys) else ()
        proposed=rates(parameters,keys) if kind=='update_qos' else resources(parameters.get('resources')) if kind=='resize_nf' else None
        matched=[r for r in receipts if exact_receipt(action,r,operation)] if isinstance(receipts,(list,tuple)) and len(receipts)<=1500 else []
        matched=matched if sum(isinstance(a,dict) and a.get('action_id')==action.get('action_id') for a in actions)==1 else []
        receipt=matched[0] if len(matched)==1 else None
        verified=validated=state=actual=reference=readback=None
        if receipt is not None:
            reference='step-sha256:'+hashlib.sha256(json.dumps([operation['operation_id'],action['action_id'],kind]).encode()).hexdigest()
            state=receipt.get('state') if type(receipt.get('state')) is str and receipt['state'] in {'applying','installation_confirmed','effect_verified','compensating','compensated','released','recovery_required'} else None
            checks=record(receipt.get('evidence')).get('preflight',{})
            if isinstance(checks,dict):
                if kind=='update_qos' and type(checks.get('target_count')) is int and checks['target_count']==len(keys) and checks.get('rates') is not None:
                    validated=rates({'rates_by_session':checks['rates']},keys)==proposed if proposed is not None else None
                if kind=='resize_nf' and checks.get('capacity_checked') is True and nonempty(checks.get('uid')) and checks['uid']==record(receipt.get('before')).get('uid'):validated=True
            stamp=bounded(receipt.get('installation_confirmed_at'),1e12);start=bounded(receipt.get('started_at'),1e12)
            updated=bounded(operation.get('updated_at'),1e12)
            if state in {'installation_confirmed','effect_verified'} and stamp is not None and start is not None and updated is not None and start<=stamp<=updated+1:
                actual=native_values(kind,receipt)
                verified=actual==proposed if actual is not None and proposed is not None else None
                readback=stamp if actual is not None else None
            elif state in {'compensated','released','recovery_required'}:verified=False
        steps.append({'publicStepRef':reference,'kind':kind,'proposal':proposed,'validated':validated,
            'receipt_state':state,'installation_verified':verified,'installed':actual,'readback_at':readback,
            'nf_type':'UPF' if kind=='add_upf' else None,'site_tier':None})
    return {'schema':'cityverse.public-actions/v1','intent_id':operation.get('intent_id'),'operation_id':operation.get('operation_id'),
        'intent_revision':operation.get('revision'),'historical':True,'steps':steps}
