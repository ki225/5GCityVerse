"""City pure receipt transitions and startup-census evidence projection.

Trusted execution adapters report evidence through the existing authority CAS.
Receipt transitions perform no deployment, probing, cleanup, or cancellation.
"""
from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import SKEWED_UNBOUNDED_WINDOW, age_fresh
from copy import deepcopy
from datetime import datetime, timezone

from backend.onprem.core.errors import RoundConflict


def _need(condition, reason):
    if not condition:
        raise RoundConflict(reason)


def _id(value):
    return type(value) is str and 0 < len(value) <= 256


def _instant(value):
    _need(type(value) is str, 'Timestamp with UTC offset required')
    try:
        parsed = iso_datetime(value)
    except ValueError:
        raise RoundConflict('Invalid evidence timestamp') from None
    _need(parsed.tzinfo is not None, 'Timestamp with UTC offset required')
    return parsed


def evidence(value, run_id, *, now, snapshot=False, managed_binding=None):
    _need(type(value) is dict and value.get('scenarioRunId') == run_id
          and _id(value.get('evidenceRef')) and _id(value.get('source')),
          'Scoped evidence reference and source required')
    observed = _instant(value.get('observedAt'))
    if managed_binding is not None:
        from backend.onprem.domain.intents.contracts import scenario_native_intent_binding
        scenario_native_intent_binding(managed_binding)
        _need(value.get('managedIntentBindingDigest')==managed_binding['bindingDigest']
            and value.get('validUntil') is None and age_fresh((now-observed).total_seconds(), SKEWED_UNBOUNDED_WINDOW),
            'scenario.managed_observation_binding_changed')
    else:
        _need(age_fresh((now-observed).total_seconds(), SKEWED_UNBOUNDED_WINDOW) and now < _instant(value.get('validUntil')), 'Evidence missing, future or stale')
    if snapshot:
        _need(_id(value.get('snapshotRevision')), 'Pinned snapshot revision required')
    return deepcopy(value)


def _record_progress(value, current, *, now=None):
    """Record per-UE change and report whether the consecutive stall limit was reached."""
    from backend.onprem.domain.scenarios.managed_completion import (
        assess_progress,
        fresh_receiver_samples,
        next_no_progress_count,
        NO_PROGRESS_LIMIT,
    )
    samples = current['postActionObservation'].get('managedReceiverSamples')
    # The baseline is this round's own decision input: it was captured right before the
    # round decided, i.e. after any revert of the previous round. The previous post-action
    # sample is only a fallback for an input without receiver samples.
    before = (current.get('input') or {}).get('managedReceiverSamples', value.get('lastPostActionSamples'))
    verification = current.get('verification') or {}
    cutoff = _instant(verification['observedAt']).timestamp() if verification.get('observedAt') else None
    progress = assess_progress(before, samples, value['nativeIntentBinding']['nativeIntent']['objectives'],
                               now=now, not_before=cutoff, handoffs=current.get('managedHandoffBindings', ()))
    value['lastPostActionSamples'] = deepcopy(fresh_receiver_samples(samples, now=now, not_before=cutoff))
    if progress is None:
        return False
    from backend.onprem.domain.scenarios.managed_completion import assess_probe_progress
    assess_probe_progress(progress, current, value['nativeIntentBinding']['nativeIntent']['objectives'],
                          cutoff=cutoff or 0, now=now)
    current['progress'] = progress
    value['noProgressRounds'] = next_no_progress_count(value.get('noProgressRounds', 0), progress)
    return value['noProgressRounds'] >= NO_PROGRESS_LIMIT


def initial_receipt(run_id):
    return dict(schemaVersion='cityverse.scenario-control/v1', scenarioRunId=run_id,
                phase='awaiting-traffic', rounds=[], currentRound=None, trafficEvidence=None,
                latestObservation=None, stopReason=None, userActionEligible=False,
                blockReason='actual-application-traffic-required', abort=None, handoff=None)


def action_namespace(current):
    """Operation-key prefix of a round's actions.

    Every managed round shares one formal operation; round N>1 namespaces its
    action keys (formal:rN:action_id) so a model may reuse its action ids.
    """
    formal = (current.get('decision') or {}).get('formalOperationId')
    index = current.get('index') or 1
    return formal if index == 1 or not formal else '%s:r%d' % (formal, index)


def round_namespace(formal_operation_id, index):
    """action_namespace of round `index` of one formal operation (no receipt row at hand)."""
    return action_namespace(dict(index=index, decision=dict(formalOperationId=formal_operation_id)))


def action_key(namespace, action_id):
    """The operation key of one action: its round namespace (action_namespace) plus the action id."""
    _need(type(namespace) is str and bool(namespace) and _id(action_id), 'scenario.ai_action_key_invalid')
    from backend.onprem.domain.intents.managed_actions import action_operation_key
    return action_operation_key(namespace, action_id)


def settled_plan_rows(current):
    """Operation states of a plan-settled round, or None when any row disagrees.

    planResult must name every operation; succeeded/failed/unknown rows end on
    their own execution-result receipt (succeeded ones were dispatched) and
    not-executed rows were never dispatched. Only the current attempt counts:
    receipts up to the latest manual-retry reconciliation belong to earlier attempts.
    """
    formal = (current.get('decision') or {}).get('formalOperationId')
    operations = current.get('operations') or {}
    plan = (current.get('planResult') or {}).get('states')
    if not formal or type(plan) is not dict or len(operations) < 2:
        return None
    states = {key: row.get('state') for key, row in operations.items()}
    prefix = action_namespace(current)
    if {action_key(prefix, str(action_id)): state for action_id, state in plan.items()} != states:
        return None
    for row in operations.values():
        receipts = _attempt_receipts(row.get('receipts') or [])
        if row['state'] == 'not-executed':
            if receipts or row.get('dispatch'):
                return None
        elif (row['state'] not in {'succeeded', 'failed', 'unknown'} or not receipts
              or receipts[-1].get('state') != row['state']
              or row['state'] == 'succeeded' and not row.get('dispatch')):
            return None
    return states


def _attempt_receipts(receipts):
    marks = [i for i, proof in enumerate(receipts) if 'reconciledOperations' in proof]
    return receipts[marks[-1] + 1:] if marks else receipts


def _next_managed_round(value, current, proof, *, no_progress=False):
    """A measured, not-yet-met managed round: stop on a limit, otherwise open the next decision.

    A round that hurt an already met UE is reverted first, also when this round
    reaches a stop condition (no-progress, max-rounds): the stop then waits as
    pendingStop and takes effect only once the revert succeeded (round-reverted).
    """
    current.update(postActionObservation=proof, state='observed-not-met')
    value.update(latestObservation=proof, blockReason=None)
    stop = 'no-progress' if no_progress else 'max-rounds' if current['index'] >= 5 else None
    progress = current.get('progress') or {}
    if progress.get('revertRequired'):
        # The next decision (or the stop) happens only after the harmful round was compensated.
        value['phase'] = 'ready-for-decision'
        value['revertPending'] = dict(decisionRoundId=current['decisionRoundId'],
                                      reasons=list(progress.get('revertReasons') or []))
        value['pendingStop'] = stop
        return
    if stop is not None:
        value.update(phase='waiting-user', stopReason=stop, userActionEligible=True)
        return
    value['phase'] = 'ready-for-decision'


def _pause(value, reason):
    value.update(phase='paused', userActionEligible=False, blockReason=reason)


def transition_receipt(original, event, payload, *, now=None, plan_tools=None):
    now = now or datetime.now(timezone.utc)
    value = deepcopy(original)
    _need(type(payload) is dict, 'Control event payload must be an object')
    run_id = value['scenarioRunId']
    current = value['rounds'][-1] if value['rounds'] else None
    if event == 'emergency-abort':
        _need(_id(payload.get('actor')) and _id(payload.get('reason'))
              and _id(payload.get('requestRef')), 'Explicit human abort request required')
        _need(value['abort'] is None, 'Scenario was already aborted')
        value.update(phase='aborted', stopReason='manual-abort', userActionEligible=False,
                     blockReason='in-flight-reconciliation-required', abort=deepcopy(payload))
        # Operation outcomes are deliberately untouched: acceptance is not cancellation.
        return value
    if event == 'reconcile-operation':
        _need(value['abort'] is not None and current is not None,
              'Post-abort reconciliation requires the aborted round')
        key = payload.get('operationId')
        _need(key in current['operations'] and payload.get('state') in {'succeeded', 'failed', 'not-executed'},
              'Conclusive scoped operation readback required')
        row = current['operations'][key]
        _need(row['state'] != 'succeeded' or payload['state'] == 'succeeded',
              'Completed operation cannot become a new execution')
        proof = evidence(payload, run_id, now=now)
        _need(not row['receipts'] or _instant(proof['observedAt']) >= _instant(row['receipts'][-1]['observedAt']),
              'Reconciliation cannot supersede newer evidence')
        row['state'] = payload['state']
        row['receipts'].append(proof)
        return value
    _need(value['abort'] is None, 'Aborted scenario cannot start new work')
    if event in {'native-intent-reserved', 'native-intent-submitted'}:
        from backend.onprem.domain.intents.contracts import scenario_native_intent_binding, compact_json_digest
        from backend.onprem.core.errors import ContractError
        binding = payload.get('binding')
        try:
            intent = scenario_native_intent_binding(binding)
        except (ContractError, TypeError, KeyError, ValueError):
            raise RoundConflict('scenario.native_intent_binding_invalid') from None
        traffic = value.get('trafficEvidence') or {}
        first_submission=(event=='native-intent-submitted' and len(value['rounds'])==1
            and value['phase'] in {'deciding','paused'}
            and value['rounds'][0]['decisionRoundId']==binding['decisionRoundId']
            and value['rounds'][0].get('decision') is None and not value['rounds'][0]['operations'])
        _need((value['phase'] == 'ready-for-decision' and not value['rounds'] or first_submission)
              and set(payload) == {'binding'} and binding['scenarioRunId'] == run_id
              and binding['principalId'] == value.get('principalId')
              and traffic.get('kind') == 'application-workload'
              and type(traffic.get('activeUes')) is int and traffic['activeUes'] > 0
              and traffic.get('evidenceRef') == binding['m01EvidenceRef']
              and traffic.get('snapshotRevision') == binding['m01SnapshotRevision']
              and traffic.get('policyDigest') == binding['policyDigest'],
              'scenario.persisted_m01_required_for_native_intent')
        old = value.get('nativeIntentBinding')
        if event == 'native-intent-reserved':
            _need(old is None and binding['state'] == 'pending',
                  'scenario.native_intent_already_reserved')
        else:
            _need(type(old) is dict and old.get('state') == 'pending' and binding['state'] == 'bound'
                  and compact_json_digest({k: v for k, v in old.items()
                      if k not in {'state', 'operationId', 'bindingDigest'}})
                  == compact_json_digest({k: v for k, v in binding.items()
                      if k not in {'state', 'operationId', 'bindingDigest'}}),
                  'scenario.native_intent_submission_changed')
        value['nativeIntentBinding'] = deepcopy(binding)
        value['latestObservation']=dict(value['latestObservation'],validUntil=None,
            managedIntentBindingDigest=binding['bindingDigest'])
        if first_submission:
            _need(compact_json_digest((current.get('executionContext') or {}).get('intent'))
                ==compact_json_digest(binding['nativeIntent']),
                'scenario.native_intent_submission_changed')
            current['state']='deciding'
            value.update(phase='deciding',blockReason=None)
    elif event == 'traffic-observed':
        _need(value['phase'] == 'awaiting-traffic', 'Traffic gate already established')
        observed = evidence(payload, run_id, now=now, snapshot=True,
            managed_binding=value.get('nativeIntentBinding'))
        _need(payload.get('kind') == 'application-workload'
              and type(payload.get('activeUes')) is int and payload['activeUes'] > 0,
              'Probe, registration or estimated traffic cannot open AI gate')
        value.update(phase='ready-for-decision', trafficEvidence=observed,
                     latestObservation=observed, blockReason=None)
    elif event == 'decision-input-observation':
        _need(value['phase'] == 'ready-for-decision' and len(value['rounds']) < 5,
              'Only an awaiting decision may read a newer native input')
        observed = evidence(payload, run_id, now=now, snapshot=True,
            managed_binding=value.get('nativeIntentBinding'))
        previous = value['latestObservation']
        _need(observed['snapshotRevision'] != previous['snapshotRevision']
              and _instant(observed['observedAt']) > _instant(previous['observedAt']),
              'Decision input must be a newer captured observation')
        value['latestObservation'] = observed
    elif event == 'round-reverted':
        pending = value.get('revertPending')
        _need(current is not None and value['phase'] == 'ready-for-decision' and type(pending) is dict
              and payload.get('decisionRoundId') == pending['decisionRoundId'] == current['decisionRoundId']
              and type(payload.get('revert')) is dict and payload['revert'].get('state') in {'reverted', 'failed'},
              'Pending revert of the previous round required')
        proof = evidence(payload, run_id, now=now)
        if current.get('revert') is not None:
            current.setdefault('revertAttempts', []).append(current['revert'])
        current['revert'] = dict(deepcopy(payload['revert']), reasons=pending['reasons'],
                                 evidenceRef=proof['evidenceRef'], observedAt=proof['observedAt'])
        value['revertPending'] = None
        if payload['revert']['state'] != 'reverted':
            # A stop that waits for this revert (pendingStop) stays pending: not stopped yet.
            _pause(value, 'revert-failed')
        elif value.get('pendingStop'):
            value.update(phase='waiting-user', stopReason=value['pendingStop'], userActionEligible=True,
                         blockReason=None, pendingStop=None)
    elif event == 'begin-decision':
        _need(not value.get('revertPending') and not value.get('pendingStop'),
              'Previous round must be reverted before the next decision')
        _need(value['phase'] == 'ready-for-decision' and len(value['rounds']) < 5,
              'Previous round incomplete or maximum decision rounds reached')
        observed = evidence(value['latestObservation'], run_id, now=now, snapshot=True,
            managed_binding=value.get('nativeIntentBinding'))
        _need(_id(payload.get('decisionRoundId'))
              and payload.get('inputSnapshotRevision') == observed['snapshotRevision']
              and all(r['decisionRoundId'] != payload['decisionRoundId'] for r in value['rounds']),
              'Unique decision ID and latest verified input snapshot required')
        current = dict(decisionRoundId=payload['decisionRoundId'], index=len(value['rounds'])+1,
                       attempt=1, attempts=[], input=observed, decision=None, operations={},
                       verification=None, postActionObservation=None, state='deciding')
        current['executionContext'] = deepcopy(payload.get('executionContext'))
        value['rounds'].append(current)
        value.update(currentRound=current['decisionRoundId'], phase='deciding', blockReason=None)
    elif event == 'decision-assessment':
        _need(current is not None and value['phase'] == 'deciding', 'No discussion is pending')
        assessment = payload.get('assessment')
        _need(payload.get('decisionRoundId') == current['decisionRoundId']
              and _id(payload.get('reason')) and _id(payload.get('evidenceRef'))
              and type(assessment) is dict
              and assessment.get('schemaVersion') == 'cityverse.discussion-result/v1'
              and assessment.get('decision') in {'feasible', 'infeasible', 'unknown'}
              and assessment.get('executionAllowed') is False
              and assessment.get('authorization') == 'deny-mutation'
              and type(assessment.get('attentionRequired')) is bool
              and type(assessment.get('messages')) is list
              and assessment.get('feasibility') == assessment.get('decision')
              and type(assessment.get('guards')) is list,
              'Bound proposal-only discussion result required')
        binding = assessment.get('binding') or {}
        import hashlib
        import json
        context = (current.get('executionContext') or {}).get('cityDecisionContext') or {}
        identity = context.get('identityAndVersion') or {}
        native_binding=value.get('nativeIntentBinding')
        if native_binding is not None:
            from backend.onprem.domain.intents.contracts import ServiceIntent
            managed=ServiceIntent.from_dict(native_binding['nativeIntent']).managed_run
            _need(binding.get('managedBindingDigest')==native_binding.get('bindingDigest')
                and binding.get('validUntil') is None
                and all(identity.get(name)==expected for name,expected in dict(cityId=managed.city_id,
                    configRevision=managed.config_revision,scenarioRunId=managed.scenario_run_id,
                    scenarioRevision=managed.scenario_revision).items()),
                'scenario.managed_discussion_binding_changed')
        _need(binding.get('roundId') == current['decisionRoundId']
              and binding.get('contextDigest') == hashlib.sha256(json.dumps(context,
                  sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                  allow_nan=False).encode('utf-8')).hexdigest()
              and binding.get('observationId') == current['input']['snapshotRevision']
              and binding.get('intentId') == identity.get('intentId')
              and binding.get('intentRevision') == identity.get('intentRevision'), 'Discussion input changed')
        from backend.onprem.domain.evidence.observations import (
            digest as content_digest,
            validate_evaluation_evidence,
        )
        from backend.onprem.core.errors import ContractError
        guards=assessment['guards']
        _need(bool(guards) or assessment['decision']!='feasible','Feasible discussion requires checked candidates')
        expected_evidence=[g.get('evaluationEvidence') for g in guards]
        _need(assessment.get('evaluationEvidence',[])==expected_evidence,
            'Discussion service evaluation projection changed')
        for guard in guards:
            evaluation_bundle=guard.get('evaluationEvidence')
            try:
                validate_evaluation_evidence(evaluation_bundle,now=now,
                    proposal_digest=guard['proposalDigest'],context_digest=guard['contextDigest'],
                    managed_binding=value.get('nativeIntentBinding'))
                valid=(evaluation_bundle.get('inputContextDigest')==binding['contextDigest']
                    and guard.get('evaluationEvidenceDigest')==content_digest(evaluation_bundle)
                    and guard.get('evaluationEvidenceValid') is True)
            except (KeyError,TypeError,ValueError,ContractError,OverflowError):
                valid=False
            _need(valid,'Bound system service evaluation required')
        phase = 'proposal-ready' if assessment['decision'] == 'feasible' else 'decision-paused'
        pause_reason = 'execution_pipeline_not_commissioned' if phase == 'proposal-ready' else 'decision_' + assessment['decision']
        current.update(assessment=deepcopy(assessment), decision=dict(
            kind='proposal-only', decisionRoundId=current['decisionRoundId'],
            formalOperationId=payload.get('formalOperationId'), reason=payload['reason'],
            evidenceRef=payload['evidenceRef'], feasibility=assessment['decision']),
            state=phase, executionState='not_started', nativeEffectsUnknown=False,
            pauseReason=pause_reason, resumePhase='deciding')
        value.update(phase=phase, blockReason=pause_reason, userActionEligible=False,
            executionState='not_started', nativeEffectsUnknown=False,
            decisionState=assessment['decision'], pauseReason=pause_reason,
            attentionRequired=assessment['attentionRequired'])
    elif event in {'managed-plan-prepared','managed-plan-rejected','managed-plan-hold'}:
        from backend.onprem.domain.scenarios.managed_plan import transition
        transition(value, current, event, payload, now, plan_tools)
    elif event == 'system-authorization':
        from backend.onprem.domain.intents.contracts import compact_json_digest
        from backend.onprem.domain.scenarios.managed_plan import direct_placement
        _need(current is not None and value['phase'] in {'proposal-ready','decision-paused'}
            and value.get('nativeIntentBinding') is not None and not current['operations']
            and not any(k in current for k in ('authorization','managedPlan','managedPlanHold','managedPlanRejection')),
            'Current managed proposal required')
        _need(not direct_placement(current.get('assessment') or {}), 'scenario.managed_placement_requires_preflight')
        _need(payload.get('decisionRoundId') == current['decisionRoundId']
            and payload.get('formalOperationId') == current['decision']['formalOperationId']
            and payload.get('state') in {'allowed','denied'}
            and type(payload.get('reasonCodes')) is list and type(payload.get('evidenceRefs')) is list,
            'Explicit system authorization evidence required')
        authorization = deepcopy(payload)
        if payload['state'] == 'allowed':
            plan = payload.get('plan')
            operations = payload.get('operationIds')
            _need(type(plan) is dict and plan.get('actions')
                and payload.get('proposalId') == plan.get('plan_id')
                and payload.get('proposalDigest') == compact_json_digest(plan)
                and operations == [action_key(action_namespace(dict(current, decision=dict(
                    formalOperationId=payload['formalOperationId']))), a['action_id']) for a in plan['actions']]
                and len(set(operations)) == len(operations), 'Exact authorized native actions required')
            _need(not any(set(operations) & set(prior['operations']) for prior in value['rounds'][:-1]),
                'scenario.ai_action_id_reused_across_rounds')
            current.update(decision=dict(kind='adjust',decisionRoundId=current['decisionRoundId'],
                formalOperationId=payload['formalOperationId'],operationIds=operations,
                proposalId=payload['proposalId'],reason='city.system_authorized',
                evidenceRef=payload['formalOperationId']),state='decided',executionState='authorized',
                operations={key:dict(state='pending',receipts=[]) for key in operations})
            value.update(phase='decided',executionState='authorized',blockReason=None,pauseReason=None)
        current['authorization'] = authorization
    elif event == 'decision-discussion-retry':
        _need(current is not None and value['phase'] in {'proposal-ready', 'decision-paused'}
              and type(current.get('assessment')) is dict
              and (current.get('decision') or {}).get('kind') == 'proposal-only'
              and not current['operations']
              and _id(payload.get('actor')) and _id(payload.get('requestRef')),
              'Explicit human retry of a read-only discussion required')
        observed = evidence(payload, run_id, now=now, snapshot=True,
            managed_binding=value.get('nativeIntentBinding'))
        context = payload.get('executionContext')
        _need(type(context) is dict and type(context.get('cityDecisionContext')) is dict,
              'Fresh discussion input required')
        city_context = context['cityDecisionContext']
        identity = city_context.get('identityAndVersion') or {}
        attempt = city_context.get('orchestrationState', {}).get('discussionAttempt') or {}
        _need(identity.get('decisionRoundId') == current['decisionRoundId']
              and identity.get('snapshotRevision') == observed['snapshotRevision']
              and attempt.get('index') == current['attempt'] + 1 and _id(attempt.get('attemptId')),
              'Exact next discussion attempt required')
        current['attempts'].append(dict(attempt=current['attempt'], input=deepcopy(current['input']),
            executionContext=deepcopy(current.get('executionContext')), assessment=deepcopy(current['assessment']),
            decision=deepcopy(current['decision']), request={key: deepcopy(payload[key])
                for key in ('actor', 'requestRef', 'evidenceRef')}))
        if 'managedPlanRejection' in current:
            current['attempts'][-1]['managedPlanRejection'] = current.pop('managedPlanRejection')
        current.pop('authorization', None)
        current.update(attempt=current['attempt']+1, input=observed, executionContext=deepcopy(context),
            assessment=None, decision=None, state='deciding')
        value.update(phase='deciding', latestObservation=observed, blockReason=None,
            decisionState='planning', pauseReason=None, attentionRequired=False)
    elif event == 'decision':
        _need(current is not None and value['phase'] == 'deciding', 'No decision is pending')
        _need(payload.get('decisionRoundId') == current['decisionRoundId']
              and _id(payload.get('reason')) and _id(payload.get('evidenceRef')),
              'Exact decision identity, reason and evidence required')
        if payload.get('kind') == 'no-op':
            _need(not payload.get('operationIds'), 'No-op cannot include adjustments')
            current.update(decision=deepcopy(payload), state='no-op')
            value.update(phase='waiting-user', stopReason='explicit-no-op',
                         userActionEligible=True, blockReason=None)
        else:
            operations = payload.get('operationIds')
            _need(payload.get('kind') == 'adjust' and type(operations) is list and operations
                  and all(_id(x) for x in operations) and len(set(operations)) == len(operations),
                  'Explicit adjustment and unique operation IDs required')
            _need(not any(set(operations) & set(prior['operations']) for prior in value['rounds'][:-1]),
                  'Operation IDs cannot be reused across decision rounds')
            current.update(decision=deepcopy(payload), state='decided',
                           operations={x: dict(state='pending', receipts=[]) for x in operations})
            value['phase'] = 'decided'
    elif event == 'execution-started':
        _need(current is not None and value['phase'] == 'decided', 'Decision is not executable')
        wanted = {key for key, row in current['operations'].items() if row['state'] == 'pending'}
        _need(type(payload.get('operationIds')) is list
              and len(payload['operationIds']) == len(wanted)
              and set(payload['operationIds']) == wanted and wanted,
              'Dispatch must cover only pending reconciled operations')
        for key in wanted:
            current['operations'][key]['state'] = 'in-flight'
        current['state'] = current['executionState'] = 'applying'
        value['phase'] = value['executionState'] = 'applying'
    elif event == 'action-dispatched':
        _need(current is not None and value['phase'] == 'applying', 'No executable action')
        key = payload.get('operationId')
        _need(key in current['operations'] and current['operations'][key]['state'] == 'in-flight'
              and not current['operations'][key].get('dispatch'), 'Action already dispatched or not pending')
        if current.get('managedPlan') is not None:
            from backend.onprem.domain.scenarios.managed_plan import prepared_operation
            from backend.onprem.domain.intents.contracts import compact_json_digest
            prepared = current['managedPlan']
            _need(isinstance(payload.get('request'),dict) and isinstance(payload.get('before'),dict)
                  and prepared_operation(current,key,payload['request'])
                  and compact_json_digest({'request':payload['request'],'before':payload.get('before')}) ==
                      prepared['preflightDigests'][prepared['operationIds'].index(key)],
                  'scenario.managed_plan_dispatch_changed')
            schedule = current['managedPlan'].get('schedule')
            if schedule:
                namespace = action_namespace(current)
                index = payload.get('scheduleBatch')
                _need(type(index) is int and 0 <= index < len(schedule['batches'])
                      and key in {action_key(namespace, aid) for aid in schedule['batches'][index]}
                      and all(current['operations'][action_key(namespace, aid)]['state'] == 'succeeded'
                              for batch in schedule['batches'][:index] for aid in batch),
                      'scenario.managed_plan_dependencies_incomplete')
        current['operations'][key]['dispatch'] = evidence(payload, run_id, now=now)
    elif event == 'execution-result':
        _need(current is not None and value['phase'] in {'applying', 'paused'}, 'No in-flight operation')
        key, state = payload.get('operationId'), payload.get('state')
        _need(key in current['operations'] and current['operations'][key]['state'] == 'in-flight'
              and state in {'succeeded', 'failed', 'unknown'}, 'Exact outstanding operation result required')
        proof = evidence(payload, run_id, now=now)
        _need(_instant(proof['observedAt']) >= _instant(current['input']['observedAt']),
              'Execution result predates its decision input')
        prior_receipts = current['operations'][key]['receipts']
        _need(not prior_receipts or
              _instant(proof['observedAt']) >= _instant(prior_receipts[-1]['observedAt']),
              'Execution result predates the latest operation reconciliation or evidence')
        current['operations'][key]['state'] = state
        current['operations'][key]['receipts'].append(proof)
        links = ((proof.get('nativeReceipt') or {}).get('installed') or {}).get('handoffBindings')
        if state == 'succeeded' and links:
            current.setdefault('managedHandoffBindings', []).extend(deepcopy(links))
            value.setdefault('managedHandoffBindings', []).extend(deepcopy(links))
        if state != 'succeeded':
            _pause(value, 'execution-failed-or-unknown')
            current['state'] = 'paused'
            current['executionState'] = value['executionState'] = state
            current['nativeEffectsUnknown'] = value['nativeEffectsUnknown'] = state == 'unknown'
        elif value['phase'] != 'paused' and all(r['state'] == 'succeeded' for r in current['operations'].values()):
            value['phase'] = current['state'] = 'verifying'
            current['executionState'] = value['executionState'] = 'verifying'
    elif event == 'execution-not-dispatched':
        _need(current is not None and value['phase'] == 'paused'
            and type(payload.get('operationIds')) is list, 'Failed execution required')
        for key in payload['operationIds']:
            _need(key in current['operations'] and current['operations'][key]['state'] == 'in-flight'
                and not current['operations'][key].get('dispatch'), 'Only unsent action can be stopped')
            current['operations'][key]['state'] = 'not-executed'
    elif event == 'plan-settled':
        # A multi-action plan with a non-succeeded action closes on its plan result:
        # applied subset -> verify it; unknown native effect -> explicit recovery;
        # nothing applied -> paused for manual retry/abort. Never a locked round.
        states = {key: row['state'] for key, row in (current or {}).get('operations', {}).items()}
        _need(current is not None and value['phase'] == 'paused' and current.get('state') == 'paused'
              and len(states) > 1 and current.get('planResult') is None
              and type(payload.get('planResult')) is dict and payload.get('operationStates') == states
              and set(states.values()) <= {'succeeded', 'failed', 'unknown', 'not-executed'}
              and set(states.values()) != {'succeeded'}, 'Settled multi-action plan result required')
        current['planResult'] = deepcopy(payload['planResult'])
        if 'unknown' in states.values():
            value['blockReason'] = 'recovery-required:native-effect-unknown'
        elif 'succeeded' in states.values():
            current['state'] = current['executionState'] = 'verifying'
            value.update(phase='verifying', executionState='verifying', blockReason=None)
        else:
            value['blockReason'] = 'plan-not-applied'
    elif event == 'verification':
        _need(current is not None and value['phase'] == 'verifying', 'Execution is not complete')
        proof = evidence(payload, run_id, now=now)
        _need(_instant(proof['observedAt']) >= max(_instant(row['receipts'][-1]['observedAt'])
              for row in current['operations'].values() if row['receipts']), 'Verification predates execution result')
        _need(type(payload.get('passed')) is bool, 'Explicit verification verdict required')
        current['verification'] = proof
        current['executionState'] = value['executionState'] = 'succeeded'
        # Managed run, measured not met, every native effect settled (kept,
        # compensated or claimed): observe per UE and decide again.
        carry_on = (payload.get('continueDecision') is True and value.get('nativeIntentBinding') is not None
                    and payload.get('observedFulfilment') == 'not_met')
        _need(payload.get('continueDecision') in (None, False) or carry_on,
              'Only a measured managed shortfall continues to the next decision')
        if payload['passed'] or carry_on:
            value['phase'] = current['state'] = 'awaiting-observation'
        else:
            current['state'] = 'paused'
            _pause(value, 'verification-failed')
    elif event == 'post-action-observation':
        _need(current is not None and value['phase'] == 'awaiting-observation', 'Verification not complete')
        proof = evidence(payload, run_id, now=now, snapshot=True, managed_binding=value.get('nativeIntentBinding'))
        last = max(_instant(row['receipts'][-1]['observedAt']) for row in current['operations'].values() if row['receipts'])
        _need(proof['snapshotRevision'] != current['input']['snapshotRevision']
              and _instant(proof['observedAt']) > max(last, _instant(current['input']['observedAt']))
              and _instant(proof['observedAt']) >= _instant(current['verification']['observedAt']),
              'A genuinely new post-action observation is required')
        if value.get('nativeIntentBinding') and 'managedReceiverSamples' in proof:
            from backend.onprem.domain.scenarios.managed_completion import verified_objectives_met
            if verified_objectives_met(value['nativeIntentBinding'], current, proof, now,
                                       history=value.get('managedHandoffBindings', ())):
                current.update(postActionObservation=proof, state='completed')
                value.update(latestObservation=proof, blockReason=None, phase='waiting-user',
                             stopReason='verified-objectives-met', userActionEligible=True)
            else:
                current['postActionObservation'] = proof
                _next_managed_round(value, current, proof, no_progress=_record_progress(value, current, now=now.timestamp()))
            return value
        current.update(postActionObservation=proof, state='completed')
        value.update(latestObservation=proof, blockReason=None)
        if current['index'] == 5:
            value.update(phase='waiting-user', stopReason='max-rounds', userActionEligible=True)
        else:
            value['phase'] = 'ready-for-decision'
    elif event == 'failure':
        _need(current is not None and value['phase'] not in {'waiting-user', 'ready-for-decision'},
              'No active decision to pause')
        _need(_id(payload.get('reason')) and _id(payload.get('evidenceRef')), 'Failure evidence required')
        current.setdefault('failures', []).append(deepcopy(payload))
        current['resumePhase'] = value['phase']
        current['state'] = 'paused'
        _pause(value, payload['reason'])
    elif event == 'manual-retry' and value.get('blockReason') == 'revert-failed':
        # Retrying a failed revert re-runs the revert (never a re-verification).
        _need(current is not None and value['phase'] == 'paused' and type(current.get('revert')) is dict
              and _id(payload.get('actor')) and _id(payload.get('requestRef')),
              'Manual retry requires the paused failed revert')
        proof = evidence(payload, run_id, now=now)
        current.setdefault('revertRetries', []).append(dict(request={k: payload[k] for k in ('actor', 'requestRef')},
                                                            evidenceRef=proof['evidenceRef']))
        value.update(phase='ready-for-decision', blockReason=None, revertPending=dict(
            decisionRoundId=current['decisionRoundId'], reasons=list(current['revert'].get('reasons') or [])))
    elif event == 'manual-retry':
        _need(current is not None and value['phase'] == 'paused'
              and _id(payload.get('actor')) and _id(payload.get('requestRef')),
              'Manual retry requires the paused current round')
        states = payload.get('reconciledOperations')
        _need(type(states) is dict and set(states) == set(current['operations']),
              'Every operation must be reconciled before retry')
        proof = evidence(payload, run_id, now=now)
        prior_times = [_instant(row['receipts'][-1]['observedAt'])
                       for row in current['operations'].values() if row['receipts']]
        _need(not prior_times or _instant(proof['observedAt']) >= max(prior_times),
              'Retry reconciliation predates the latest operation evidence')
        for key, row in current['operations'].items():
            _need(states[key] in {'succeeded', 'not-executed', 'failed'}, 'Unknown outcome cannot be retried')
            _need(row['state'] != 'succeeded' or states[key] == 'succeeded',
                  'Completed operation cannot be redispatched')
            if row['state'] != 'succeeded' and states[key] == 'succeeded':
                links = ((proof.get('nativeReceipts') or {}).get(key, {}).get('installed') or {}).get('handoffBindings')
                if links:
                    current.setdefault('managedHandoffBindings', []).extend(deepcopy(links))
                    value.setdefault('managedHandoffBindings', []).extend(deepcopy(links))
            row['state'] = 'succeeded' if states[key] == 'succeeded' else 'pending'
            row['receipts'].append(proof)
        # The settled plan result belongs to the attempt being retried; the next
        # attempt settles (or verifies) on its own.
        current['attempts'].append(dict(attempt=current['attempt'], request=deepcopy(payload),
                                        planResult=current.pop('planResult', None)))
        current['attempt'] += 1
        current['verification'] = None
        for key, row in current['operations'].items():
            if row['state'] == 'pending':
                row.pop('dispatch', None)
        current['state'] = ('decided' if any(r['state'] == 'pending' for r in current['operations'].values())
                            else 'verifying' if current['operations'] else 'deciding')
        value.update(phase=current['state'], blockReason=None)
    elif event == 'handoff-receipt':
        _need(value['userActionEligible'] is True, 'Normal handoff gate is closed')
        stages = ['manual-request', 'traffic-stopped', 'results-saved', 'applications-cleaned', 'next-prepared']
        handoff = value['handoff'] or dict(nextScenarioRunId=payload.get('nextScenarioRunId'), receipts=[])
        _need(_id(handoff['nextScenarioRunId']) and handoff['nextScenarioRunId'] != run_id
              and payload.get('nextScenarioRunId') == handoff['nextScenarioRunId'], 'Exact next scenario identity required')
        index = len(handoff['receipts'])
        _need(index < len(stages) and payload.get('stage') == stages[index], 'Handoff receipt order violated')
        proof = evidence(payload, run_id, now=now)
        if index == 0:
            _need(_id(payload.get('actor')) and _id(payload.get('requestRef')), 'Explicit manual request required')
        else:
            _need(_instant(proof['observedAt']) >= _instant(handoff['receipts'][-1]['observedAt']), 'Handoff evidence precedes prerequisite')
        if index == 3:
            _need(payload.get('applicationOnly') is True and payload.get('ownershipVerified') is True
                  and payload.get('cleanupConfirmed') is True and payload.get('networkRetained') is True,
                  'App-only owned cleanup and retained network evidence required')
        handoff['receipts'].append(proof)
        handoff['stage'] = stages[index]
        value['handoff'] = handoff
    else:
        raise RoundConflict('Unsupported control event; timers and workload completion cannot end a scenario')
    return value




def project_startup_census(snapshot, definition, producer, *, validated_scenario_digest=None):
    """Join durable demand attempts to current native session/application facts.

    This collector projection cannot make a workload eligible: the application
    query independently verifies ownership, backend, path and both measurements.
    Missing rows remain unknown in the original definition's full population.
    """
    from backend.onprem.domain.city.observations import StartupCensus, DemandStartupObservation
    from backend.onprem.domain.city.evidence import Evidence
    from backend.onprem.core.struct_digest import digest
    if (not _id(validated_scenario_digest)
            or type(producer) is not dict or producer.get('roundId') != definition.scenario_run_id
            or producer.get('cityScenarioDefinitionDigest') != digest(definition)
            or producer.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
            or snapshot.config_revision != definition.config_revision):
        return None
    receipt = producer.get('startupReceipt') or {}
    if (receipt.get('scenarioRunId') != definition.scenario_run_id
            or receipt.get('configRevision') != definition.config_revision
            or receipt.get('scenarioRevision') != definition.scenario_revision):
        return None
    rows = receipt.get('demands')
    if type(rows) is not list or any(type(r) is not dict for r in rows):
        return None
    if len({r.get('demandId') for r in rows}) != len(rows):
        return None
    declared = {d.demand_id for d in definition.demands}
    if any(r.get('demandId') not in declared for r in rows):
        return None
    now = datetime.now(timezone.utc)
    facts = []
    for demand in definition.demands:
        row = next((r for r in rows if r.get('demandId') == demand.demand_id
                    and r.get('ueId') == demand.ue_id), {})
        state = row.get('state', 'unknown')
        state = {'planned':'pending','blocked':'failed','traffic-active':'success'}.get(state,state)
        state = state if state in {'success','failed','pending','unknown'} else 'unknown'
        session, path, sources = None, None, []
        for run in (snapshot.application_census.traffic_runs or ()) if snapshot.application_census else ():
            if (run.scenario_run_id != definition.scenario_run_id
                    or run.scenario_revision != definition.scenario_revision
                    or run.demand_id != demand.demand_id or run.ue_id != demand.ue_id
                    or run.service_id != demand.service_id or run.run_id not in row.get('trafficRunIds', [])
                    or run.application_instance_id != row.get('applicationInstanceId')):
                continue
            matches = [s for s in snapshot.sessions or () if s.key == run.session_key
                       and s.service_id == demand.service_id]
            proof = run.path_proof
            if (len(matches) == 1 and proof is not None and proof.via_user_plane is True
                    and proof.return_path_verified is True and proof.flow_id == run.flow_id
                    and proof.endpoint_revision == run.endpoint_revision
                    and proof.connection_epoch == run.connection_epoch
                    and all(e.freshness(now) == 'fresh' and e.completeness == 'complete'
                            for e in (run.evidence,proof.evidence,matches[0].evidence))):
                if session is not None and session != run.session_key:
                    session, path, sources = None, None, []
                    break
                session, path = run.session_key, True
                sources = [run.evidence,proof.evidence,matches[0].evidence]
        if state == 'success' and not sources:
            state = 'unknown'
        if not sources:
            # Persisted failure/pending is useful only with its original fresh
            # timestamp and evidence. Capturing again never renews that proof.
            try:
                observed, until = _instant(row['observedAt']), _instant(row['validUntil'])
                refs = row['evidenceRefs']
                if not (observed <= now < until and isinstance(refs,list) and refs):
                    raise ValueError('unavailable')
            except (KeyError,ValueError,RoundConflict,TypeError):
                state = 'unknown'
                observed, until, refs = snapshot.evidence.observed_at, snapshot.evidence.valid_until, []
        else:
            observed = max(e.observed_at for e in sources)
            until = min((e.valid_until for e in sources if e.valid_until is not None), default=None)
            refs = [r for e in sources for r in e.evidence_refs]
        scope = 'startup:'+definition.scenario_run_id+':'+demand.demand_id
        ev = Evidence('native-startup-join/v1',observed,until,snapshot.snapshot_revision,scope,
                      'complete' if refs else 'missing',tuple(dict.fromkeys(refs)))
        facts.append(DemandStartupObservation(definition.scenario_run_id,definition.scenario_revision,
            demand.ue_id,demand.demand_id,state,str(row.get('stage') or 'unobserved'),
            str(row.get('reason') or 'startup-evidence-unavailable'),session,path,ev))
    ev = snapshot.evidence
    census = Evidence('native-startup-join/v1',ev.observed_at,ev.valid_until,snapshot.snapshot_revision,
        'startup:'+definition.scenario_run_id,ev.completeness,ev.evidence_refs)
    return StartupCensus(definition.scenario_run_id,definition.scenario_revision,validated_scenario_digest,
                         tuple(facts),(),census)
