"""Pure bounded city demand discussion and system execution read model.

Callers resolve ownership and exact persisted linkage before calling this pure
assembler. Raw prompts, native receipts, tool arguments and model prose stay in
the private evidence journal; public readers share the same independent axes.
"""
from math import isfinite
import hashlib
import json
import re

SCHEMA = 'cityverse.discussion-view/v1'
ROLES = frozenset({'capacity_deployment', 'qos_policy', 'session_continuity'})
VERDICTS = frozenset({'feasible', 'infeasible', 'unknown'})
READ_TOOLS = frozenset({'inspect_capacity', 'inspect_deployment_options', 'inspect_service_quality',
                       'inspect_traffic_relationships', 'inspect_session_paths', 'inspect_continuity'})


def validate_discussion_binding(receipt, assessment=None):
    """Join a result to server-persisted input, not its self-claimed binding.

    The receipt transition persists the input before model dispatch. Compare
    against that independent side of the join, including each retry's own
    context rather than the latest attempt's context or current city catalog.
    """
    if type(receipt) is not dict or not receipt.get('rounds'):
        raise ValueError('discussion_binding_mismatch')
    current = receipt['rounds'][-1]
    if assessment is not None and assessment != current.get('assessment'):
        raise ValueError('discussion_binding_mismatch')
    rows = [current, *(current.get('attempts') or [])]
    for row in rows:
        saved = row.get('assessment')
        if saved is None:
            continue
        execution = row.get('executionContext') or {}
        context = execution.get('cityDecisionContext') or {}
        identity = context.get('identityAndVersion') or {}
        canonical = execution.get('canonicalIntent') or {}
        binding = saved.get('binding') or {}
        context_digest = hashlib.sha256(json.dumps(context, sort_keys=True, separators=(',', ':'),
            ensure_ascii=False, allow_nan=False).encode('utf-8')).hexdigest()
        expected = dict(roundId=current.get('decisionRoundId'), intentId=canonical.get('intentId'),
            intentRevision=canonical.get('revision', canonical.get('scenarioDemandRef', {}).get('revision')),
            observationId=identity.get('snapshotRevision'),
            contextDigest=context_digest)
        if (not all(value is not None for value in expected.values())
                or identity.get('scenarioRunId') != receipt.get('scenarioRunId')
                or identity.get('decisionRoundId') != expected['roundId']
                or identity.get('intentId') != expected['intentId']
                or identity.get('intentRevision') != expected['intentRevision']
                or (row.get('input') or {}).get('snapshotRevision') != expected['observationId']
                or any(binding.get(key) != value for key, value in expected.items())):
            raise ValueError('discussion_binding_mismatch')
        for message in saved.get('messages') or []:
            if (any(message.get(key) != expected[key] for key in ('roundId', 'observationId', 'contextDigest'))
                    or message.get('intentRevision') != expected['intentRevision']
                    or ((saved.get('usage') or {}).get('inputDigest') is not None
                        and message.get('inputDigest') != saved['usage']['inputDigest'])):
                raise ValueError('discussion_binding_mismatch')
        for trace in saved.get('toolTrace') or []:
            output = trace.get('result') or {}
            if (any(output.get(key) != expected[key] for key in ('observationId', 'contextDigest'))
                    or output.get('inputDigest') != (saved.get('usage') or {}).get('inputDigest')):
                raise ValueError('discussion_binding_mismatch')
    return current.get('assessment')


def identifier(value):
    return value if (type(value) is str and re.fullmatch(r'[A-Za-z0-9_.:/-]{1,256}', value)
                     and not re.search(r'(?i)(bearer|password|secret|access_token|api_key|sk-)', value)) else None


def _codes(values):
    return list(dict.fromkeys(v for v in (values if type(values) is list else [])[:128]
                             if identifier(v) is not None))


def _verdict(value):
    return value if type(value) is str and value in VERDICTS else 'unknown'


def _model_provenance(assessment):
    proven = assessment.get('modelProvenance')
    if type(proven) is not list:
        return []
    result = []
    for row in proven[:64]:
        if type(row) is not dict or row.get('role') not in ROLES:
            continue
        response = identifier(row.get('responseId'))
        phase = identifier(row.get('phase'))
        if response and phase:
            result.append(dict(responseId=response, role=row['role'], phase=phase,
                requestedModel=identifier(row.get('model')), reportedModel=identifier(row.get('reportedModel'))))
    return result


def _number(value, *, maximum):
    return value if type(value) in (int, float) and 0 <= value <= maximum else None


def _qos_readback(operation_id, record):
    """Check the authorized dispatch against its native installation receipt."""
    from backend.onprem.domain.evidence.measurements import _ambr_qer
    from backend.onprem.domain.evidence.measurements import session_qer_identity_preserved
    from backend.onprem.domain.intents.action_contracts import QER_IDENTITY_FIELDS

    try:
        dispatch = record['dispatch']
        proof = record['receipts'][-1]
        receipt = proof.get('nativeReceipt') or proof.get('nativeReceipts', {}).get(operation_id)
        request, before, installed = receipt['request'], receipt['before'], receipt['installed']
        if (request['action'] != 'update_qos' or request['operation_id'] != operation_id
                or type(request['owner_id']) is not str or not request['owner_id']
                or request != dispatch['request'] or receipt['state'] not in {'installation_confirmed', 'effect_verified'}
                or before['version'] != dispatch['before']['version'] or before['sessions'] != dispatch['before']['sessions']
                or before['version'] != request['expected_version']):
            return None
        session, = request['session_keys']
        if set(before['sessions']) != {session} or set(installed['sessions']) != {session}:
            return None
        old, new = before['sessions'][session], installed['sessions'][session]
        if (old['session_key'] != session or any(old.get(field) in ('', None) for field in QER_IDENTITY_FIELDS)
                or not session_qer_identity_preserved(before, installed)
                or new['owner_id'] != request['owner_id'] or new['operation_id'] != operation_id):
            return None
        number = str(new['sessionId'])
        start, confirmation, readback = (_number(value, maximum=1e12) for value in
            (receipt['started_at'], receipt['installation_confirmed_at'], installed['observed_at']))
        before_rate = _ambr_qer(old['qers'])['mbrKbps']
        installed_rate = _ambr_qer(new['qers'])['mbrKbps']
        if (not re.fullmatch(r'[1-9]|1[0-5]', number) or None in (start, confirmation, readback)
                or not start <= confirmation or not start - 1 <= readback <= confirmation + 1
                or installed_rate != request['parameters']['rates_kbps']):
            return None
        return session, dict(operationId=operation_id, pduSessionId=int(number), readbackAt=readback,
            beforeAmbrKbps=dict(before_rate), afterAmbrKbps=dict(installed_rate))
    except (AttributeError, IndexError, KeyError, RuntimeError, TypeError, ValueError):
        return None


def _receiver_comparison(verification, formal_operation_id, intent_id, session, readback_at):
    effect = verification.get('effect')
    if type(effect) is not dict:
        return None
    observation = identifier(verification.get('verificationObservationId'))
    observed = _number(effect.get('observed_at'), maximum=1e12)
    cohort = effect.get('session_keys')
    if (not observation or not intent_id or observed is None or observed < readback_at
            or verification.get('operationApplied') is not True or effect.get('owner_id') != intent_id
            or type(cohort) is not list or session not in cohort
            or effect.get('observation_id') != observation or effect.get('operation_id') != formal_operation_id
            or effect.get('source') != 'current-native-receiver' or effect.get('comparison_basis') != 'same_native_job'
            or any(effect.get(field) is not True for field in
                   ('comparison_eligible', 'same_membership', 'fresh_window', 'evaluation_protocol_verified'))):
        return None
    protocol = verification.get('measurementProtocol')
    if type(protocol) is not dict:
        return None
    baseline, after_trace = (protocol.get(name) for name in ('baseline_trace', 'native_trace'))
    if type(baseline) is not dict or type(after_trace) is not dict:
        return None
    baseline_closed = _number(baseline.get('phase_closed_at'), maximum=1e12)
    after_started = _number(after_trace.get('phase_started_at'), maximum=1e12)
    if baseline_closed is None or after_started is None or not baseline_closed <= readback_at <= after_started <= observed:
        return None
    journals = []
    for trace in (baseline, after_trace):
        witness = trace.get('journal_witness')
        opening = witness.get('opening') if type(witness) is dict and witness.get('verified') is True else None
        if (type(opening) is not dict or opening.get('verified') is not True or opening != witness.get('closing')
                or opening.get('operation_id') != formal_operation_id or not opening.get('other_operations_digest')):
            return None
        journals.append(opening['other_operations_digest'])
    if journals[0] != journals[1]:
        return None
    changes = effect.get('throughput_changes')
    if type(changes) is not list or len(changes) > 3000:
        return None
    rates = []
    for row in changes:
        if type(row) is not dict or row.get('session_key') != session or row.get('metric') not in ('ul_throughput', 'dl_throughput'):
            continue
        before, after = (_number(row.get(key), maximum=1e12) for key in ('before_bps', 'after_bps'))
        if before is None or after is None or any(rate['metric'] == row['metric'] for rate in rates):
            return None
        rates.append(dict(metric=row['metric'], beforeBps=before, afterBps=after))
    if not rates:
        return None
    return dict(observationId=observation, baselineClosedAt=baseline_closed, observedAt=observed,
        basis='same_native_job', rates=rates)


def _orphaned_gnb(row):
    """The gNB a failed deploy_gnb left behind (manual removal), read from the action receipt."""
    for proof in reversed((row.get('receipts') if type(row) is dict else None) or []):
        receipt = proof.get('nativeReceipt') if type(proof) is dict else None
        evidence = receipt.get('evidence') if type(receipt) is dict else None
        orphan = evidence.get('orphanedGnb') if type(evidence) is dict else None
        if (type(orphan) is dict and orphan.get('manualRemovalRequired') is True
                and identifier(orphan.get('facilityId')) and identifier(orphan.get('workload'))):
            return dict(facilityId=orphan['facilityId'], workload=orphan['workload'],
                        createdKinds=_codes(orphan.get('createdKinds')), manualRemovalRequired=True)
    return None


def _rate(value):
    return value if type(value) in (int, float) and value == value and abs(value) < 1e13 else None


def _per_ue_progress(current):
    """Per-UE before/after receiver rates of this round, as the progress assessment recorded them."""
    progress = current.get('progress')
    rows = []
    for row in ((progress.get('perUe') if type(progress) is dict else None) or [])[:256]:
        if type(row) is not dict:
            continue
        try:
            supi = json.loads(row.get('session_key'))[1]
        except (TypeError, ValueError, IndexError, KeyError):
            supi = None
        status = row.get('status')
        rows.append(dict(ueRef=identifier(supi), targetBps=_rate(row.get('target_bps')),
            status=status if status in {'improved', 'worse', 'unchanged', 'incomparable'} else 'incomparable',
            beforeBps=_rate(row.get('before_bps')), afterBps=_rate(row.get('after_bps')),
            deltaBps=_rate(row.get('delta_bps')),
            metBefore=row.get('met_before') if type(row.get('met_before')) is bool else None,
            metAfter=row.get('met_after') if type(row.get('met_after')) is bool else None))
    return rows


def _gnb_placements(current):
    """gNB facilities of the decision context with their serving state (deployed-not-serving = idle or orphaned)."""
    context = ((current.get('executionContext') or {}).get('cityDecisionContext') or {}) if type(current) is dict else {}
    options = ((context.get('derivedViews') or {}).get('placementOptions') or {}) if type(context) is dict else {}
    rows = []
    for row in (options.get('facilities') if type(options) is dict else None) or []:
        if (type(row) is dict and row.get('kind') == 'gnb' and identifier(row.get('facilityId'))
                and len(rows) < 64):
            count = row.get('servingUeCount')
            state = row.get('serviceState')
            rows.append(dict(facilityId=row['facilityId'],
                serviceState=state if state in {'deployed-serving', 'deployed-not-serving', 'not-deployed'} else 'unknown',
                servingUeCount=count if type(count) is int and count >= 0 else None))
    return rows


def _execution(current, complete):
    """Project the persisted dispatch plan and its native operation receipts."""
    empty = dict(executionAllowed=False, executionState='not_started', operationApplied=None,
        observedFulfilment='not_measured',
        systemAuthorization=dict(state='not_evaluated', proposalId=None, operationId=None, reasonCodes=[]),
        operations=[])
    authorization = current.get('authorization')
    prepared = current.get('managedPlan')
    if not complete:
        return empty
    if type(prepared) is dict and authorization is None:
        record = prepared
    elif prepared is None and type(authorization) is dict and authorization.get('state') in {'allowed','denied'}:
        record = authorization
        empty['systemAuthorization'] = dict(state=authorization['state'],
            proposalId=identifier(authorization.get('proposalId')),
            operationId=identifier(authorization.get('formalOperationId')),
            reasonCodes=_codes(authorization.get('reasonCodes')))
        if authorization['state'] == 'denied':
            return empty
    else:
        return empty
    proposal_id = identifier(record.get('proposalId'))
    operation_id = identifier(record.get('formalOperationId'))
    expected = record.get('operationIds')
    operations = current.get('operations')
    if (type(expected) is not list or not expected or len(expected) > 64
            or any(identifier(key) is None for key in expected) or len(set(expected)) != len(expected)
            or type(operations) is not dict or set(expected) != set(operations)
            or not proposal_id or not operation_id):
        empty['systemAuthorization']['state'] = 'not_evaluated'
        return empty
    states = []
    for key in expected:
        row = operations[key]
        state = row.get('state') if type(row) is dict else None
        if state not in {'pending', 'in-flight', 'succeeded', 'failed', 'unknown', 'not-executed'}:
            empty['systemAuthorization']['state'] = 'not_evaluated'
            return empty
        states.append(state)
    # A settled plan whose applied subset ran while other actions failed or never
    # ran is partially applied, not failed.
    partial = ('succeeded' in states and set(states) <= {'succeeded', 'failed', 'not-executed'}
               and set(states) != {'succeeded'})
    execution = ('unknown' if 'unknown' in states else 'partially_applied' if partial
                 else 'failed' if 'failed' in states else
                 'verifying' if all(state == 'succeeded' for state in states) else
                 'applying' if 'in-flight' in states or 'succeeded' in states else 'prepared' if prepared else 'authorized')
    verification = current.get('verification')
    observed = 'not_measured'
    applied = None
    if type(verification) is dict and (partial or all(state == 'succeeded' for state in states)):
        applied = verification.get('operationApplied') if type(verification.get('operationApplied')) is bool else None
        observed = verification.get('observedFulfilment')
        observed = observed if observed in {'met', 'not_met', 'unknown'} else 'unknown'
        # Installation and service quality are independent outcomes.
        execution = (('partially_applied' if partial else 'succeeded') if applied is True
                     else 'failed' if applied is False else 'unknown')
        if applied is not True and observed == 'met':
            observed = 'unknown'
    if prepared:
        empty['managedPlan'] = dict(proposalId=proposal_id, operationId=operation_id)
    empty.update(executionAllowed=True, executionState=execution, operationApplied=applied,
        observedFulfilment=observed, operations=[
            dict(operationId=key, state=state, **({'orphanedGnb': orphan} if (orphan := _orphaned_gnb(operations[key])) else {}))
            for key, state in zip(expected, states)])
    return empty


def project_discussion(receipt=None, *, assessment=None):
    """Project an already scoped receipt or exact formal-operation assessment."""
    receipt = receipt if type(receipt) is dict else {}
    rounds = receipt.get('rounds') or []
    current = rounds[-1] if rounds and type(rounds[-1]) is dict else {}
    assessment = assessment if type(assessment) is dict else current.get('assessment')
    complete = (type(assessment) is dict and assessment.get('schemaVersion') == 'cityverse.discussion-result/v1'
                and assessment.get('executionAllowed') is False
                and assessment.get('authorization') == 'deny-mutation')
    raw = assessment if complete else {}
    binding = raw.get('binding') if type(raw.get('binding')) is dict else {}
    decision = _verdict(raw.get('decision')) if complete else 'awaiting_observation'
    phase = receipt.get('phase')
    phase = phase if type(phase) is str and phase in {'awaiting-traffic', 'deciding', 'proposal-ready', 'decision-paused',
                               'decided', 'applying', 'verifying', 'awaiting-observation', 'ready-for-decision',
                               'waiting-user', 'paused', 'aborted', 'complete'} else ('discussion_proposal_only' if complete else 'awaiting-traffic')
    state = 'completed' if complete else 'running' if phase == 'deciding' else 'not_started'
    result = dict(schemaVersion=SCHEMA, scenarioRunId=identifier(receipt.get('scenarioRunId')),
        authorityRevision=receipt.get('authorityRevision') if type(receipt.get('authorityRevision')) is int
            and 0 <= receipt['authorityRevision'] <= 9007199254740991 else None,
        decisionRoundId=identifier(binding.get('roundId') or current.get('decisionRoundId')),
        attempt=current.get('attempt') if type(current.get('attempt')) is int and 1 <= current['attempt'] <= 100000 else None,
        discussionState=state, decisionState=decision, phase=phase,
        structuralResourceFeasibility=_verdict(raw.get('structuralResourceFeasibility')),
        predictedServiceFeasibility=_verdict(raw.get('predictedServiceFeasibility')),
        attentionRequired=decision != 'feasible', reasonCodes=_codes(raw.get('reasonCodes')),
        pauseReason=identifier(receipt.get('pauseReason') or receipt.get('blockReason')),
        binding={k: identifier(binding[k]) for k in ('roundId', 'intentId', 'observationId', 'contextDigest', 'profileVersion') if k in binding},
        messages=[], candidates=[], guards=[], attempts=[], toolTrace=[], roleDefinitions={})
    result.update(_execution(current, complete))
    progress = _per_ue_progress(current)
    if progress:
        result['perUeProgress'] = progress
    placements = _gnb_placements(current)
    if placements:
        result['placements'] = placements
    verification = current.get('verification') if type(current.get('verification')) is dict else {}
    result['modelProvenance'] = _model_provenance(raw)
    result['qosReadbacks'] = []
    if result['executionAllowed']:
        dispatch = current.get('managedPlan') or current['authorization']
        plan = dispatch.get('plan')
        intent_id = identifier(plan.get('intent_id')) if type(plan) is dict else None
        for row in result['operations']:
            if row['state'] != 'succeeded':
                continue
            readback = _qos_readback(row['operationId'], current['operations'][row['operationId']])
            if readback is None:
                continue
            session, public = readback
            public['receiverComparison'] = _receiver_comparison(
                verification, dispatch['formalOperationId'], intent_id, session, public['readbackAt'])
            result['qosReadbacks'].append(public)
    result['reasonCodes'] = _codes([*result['reasonCodes'],
        *result['systemAuthorization']['reasonCodes'], *_codes((current.get('managedPlanRejection') or {}).get('reasonCodes')),
        *_codes(verification.get('reasonCodes'))])
    result['attentionRequired'] = ((result['attentionRequired'] and not result.get('managedPlan'))
        or bool(current.get('managedPlanRejection'))
        or result['systemAuthorization']['state'] == 'denied'
        or result['executionState'] in {'failed', 'unknown'}
        or result['observedFulfilment'] in {'not_met', 'unknown'})
    revision = binding.get('intentRevision')
    if type(revision) is int and 0 < revision <= 9007199254740991 or identifier(revision) is not None:
        result['binding']['intentRevision'] = revision
    for message in (raw.get('messages') or [])[:36]:
        if type(message) is not dict or message.get('senderRole') not in ROLES:
            continue
        body = message.get('content') if type(message.get('content')) is dict else message
        item = {key: identifier(message.get(key)) for key in ('messageId', 'senderRole', 'phase', 'roundId',
            'observationId', 'contextDigest', 'inputDigest', 'modelResponseId')}
        item.update(assessment=_verdict(body.get('assessment')), reasonCodes=_codes(body.get('reasonCodes')),
                    requestedEvidenceRefs=_codes(body.get('requestedEvidenceRefs')))
        for key, ids in [('findings', ('findingId', 'domain', 'kind', 'reasonCode', 'proposalRef')),
                         ('objections', ('objectionId', 'findingId', 'proposalRef', 'reasonCode')),
                         ('responses', ('objectionId', 'resolution'))]:
            item[key] = [{**{k: identifier(row.get(k)) for k in ids}, 'evidenceRefs': _codes(row.get('evidenceRefs'))}
                         for row in (body.get(key) or [])[:64] if type(row) is dict]
        result['messages'].append(item)
    for candidate in (raw.get('candidates') or [])[:64]:
        if type(candidate) is dict:
            result['candidates'].append(dict(proposalId=identifier(candidate.get('proposal_id') or candidate.get('proposalId')),
                actionCount=len(candidate.get('actions') or []),
                actionKinds=_codes([row.get('kind') for row in candidate.get('actions', []) if type(row) is dict])))
    for row in (raw.get('guards') or [])[:64]:
        if type(row) is dict:
            result['guards'].append(dict(proposalId=identifier(row.get('proposalId')),
                feasibility=_verdict(row.get('feasibility')),
                structuralResourceFeasibility=_verdict(row.get('structuralResourceFeasibility')),
                predictedServiceFeasibility=_verdict(row.get('predictedServiceFeasibility')),
                reasonCodes=_codes(row.get('reasonCodes'))))
    for old in (current.get('attempts') or [])[-64:]:
        if type(old) is dict:
            previous = old.get('assessment') or {}
            result['attempts'].append(dict(attempt=old.get('attempt') if type(old.get('attempt')) is int else None,
                decisionState=_verdict(previous.get('decision')), reasonCodes=_codes(previous.get('reasonCodes'))))
    definitions = raw.get('roleDefinitions') if type(raw.get('roleDefinitions')) is dict else {}
    result['roleDefinitions'] = {key: identifier(definitions.get(key))
        for key in ('roleContractVersion', 'toolContractVersion') if key in definitions}
    result['roleDefinitions']['agents'] = []
    for agent in (definitions.get('agents') or [])[:3]:
        if type(agent) is dict and agent.get('key') in ROLES:
            result['roleDefinitions']['agents'].append(dict(name=identifier(agent.get('name')),
                key=agent['key'], allow_delegation=False,
                tools=[tool['name'] for tool in (agent.get('tools') or [])[:6]
                       if type(tool) is dict and tool.get('name') in READ_TOOLS]))
    for trace in (raw.get('toolTrace') or [])[:256]:
        if type(trace) is not dict or trace.get('role') not in ROLES or trace.get('tool') not in READ_TOOLS:
            continue
        output = trace.get('result') if type(trace.get('result')) is dict else {}
        item = {key: identifier(trace.get(key)) for key in ('role', 'phase', 'callId', 'tool', 'modelResponseId')}
        item.update({key: identifier(output.get(key)) for key in ('observationId', 'inputDigest', 'contextDigest')})
        item.update(status=output.get('status') if output.get('status') in {'available', 'unknown'} else 'unknown',
                    evidenceRefs=_codes(output.get('evidenceRefs')), reasonCodes=_codes(output.get('reasonCodes')),
                    sourcePaths=[path for path in (output.get('sourcePaths') or [])[:32]
                                 if type(path) is str and re.fullmatch(r'\$\.[A-Za-z0-9_.]{1,160}', path)])
        result['toolTrace'].append(item)
    usage = raw.get('usage') if type(raw.get('usage')) is dict else {}
    result['usage'] = {key: value for key, value in usage.items() if key in
        {'calls', 'modelCalls', 'toolReads', 'totalTokens', 'inputTokens', 'outputTokens', 'elapsedSeconds', 'messages', 'candidates'}
        and type(value) in (int, float) and isfinite(value) and value >= 0}
    for key in ('inputTokens', 'outputTokens', 'totalTokens'):
        if key in usage and usage[key] is None:
            result['usage'][key] = None
    if type(usage.get('usageKnown')) is bool:
        result['usage']['usageKnown'] = usage['usageKnown']
    if 'inputDigest' in usage:
        result['usage']['inputDigest'] = identifier(usage['inputDigest'])
    if current.get('managedPlanHold'):
        result['placementOutcome'] = 'no-op'
        result['attentionRequired'] = False
    elif current.get('managedPlanRejection'):
        result['placementOutcome'] = 'preflight-failed'
    if result.get('managedPlan') or result.get('placementOutcome'):
        result.pop('systemAuthorization')
    return result


def attach_admission(admission, view):
    """Keep the immutable admission decision intact; expose current state apart."""
    return dict(admission, orchestration=view)
