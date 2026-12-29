"""HTTP views of a city's persisted demand milestones and receiver counters."""
import json
import logging
import time

from backend.onprem.domain.evidence.topology import project_topology, unknown_nodes
from backend.onprem.domain.scenarios.connection_progress import project_connections
from backend.onprem.domain.scenarios.demand import SCENARIO_SLICES
from backend.onprem.domain.scenarios.decision_funnel import decision_funnel
from backend.onprem.domain.scenarios.decision_verification import verification
from backend.onprem.domain.scenarios.lifecycle import scenario_lifecycle, round_released

LOG = logging.getLogger('uvicorn.error.scenario_ai')


def scenario_for(slice_name, fallback=None):
    if slice_name not in SCENARIO_SLICES.values() and fallback:
        slice_name = fallback[1].access_slice
    return next((name for name, value in SCENARIO_SLICES.items() if value == slice_name), 'embb')


def cycle_counts(snapshot, context, default_maximum):
    """Lifecycle cycle fields from the real round: the runner's maxRounds and the decisions actually made / finished."""
    decisions = snapshot.get('aiDecisions', [])
    runner = getattr(getattr(context, 'intent_service', None), 'scenario_iteration_runner', None)
    attempted = snapshot.get('decisionCount', len(decisions))
    return dict(maximumCycles=max(getattr(runner, 'max_rounds', None) or default_maximum, attempted), cyclesAttempted=attempted,
                cyclesCompleted=sum(d.get('phase') in ('measured', 'completed') or d.get('measurementState') == 'no_active_demand'
                                    for d in decisions))


def public_receipt(receipt):
    """The SMF context reference belongs to recovery, not to the browser."""
    return dict(receipt, demands=[
        {k: v for k, v in row.items() if k != 'ambrSessionRef'} for row in receipt['demands']
    ])


def current_view(snapshot, context, summary, live_demands=None):
    stage = snapshot['stage']
    life = scenario_lifecycle(snapshot, {}, operations=[])
    if stage == 'running' and snapshot.get('aiDecisions'):
        # Direct rounds have no formal operations. Their runner opens the edit window at loop end.
        last = snapshot['aiDecisions'][-1]
        progress = 'failed' if last['phase'] == 'failed' else 'completed' if snapshot.get('editWindow') == 'open' else 'running'
        life.update(evaluationState=progress, orchestrationState=progress)
    can_start = stage == 'idle' or round_released(snapshot)
    control = {'queued': 'preparing_scenario', 'starting': 'starting_traffic', 'running': 'steady',
               'failed': 'recovery_required', 'cleaning': 'releasing_current'}.get(stage, 'idle')
    life.update(controlState='idle' if can_start else control, controlRevision=snapshot['sequence'], revision=snapshot['sequence'],
                canSubmit=can_start, userActionEligible=stage != 'cleaning')
    if stage in ('queued', 'starting'):
        life.update(scenarioState='preparing', resourceState='reserved')
    if stage == 'failed':
        life.update(scenarioState='failed', evaluationState='failed')
    if snapshot.get('roundId'):
        life.update(cycle_counts(snapshot, context, life['maximumCycles']))
    result = dict(snapshot, lifecycle=life, capabilities=dict(snapshot['capabilities'], start=can_start, reason=None))
    for key in ('initialInterfaces', 'initialUpfPlan', 'aiDecisions', 'aiEvents'):  # the plan holds raw UID and grant proof
        result.pop(key, None)
    if snapshot.get('aiDecisions'):
        from backend.onprem.domain.scenarios.decision_results import discussion
        result['orchestration'] = discussion(snapshot)
        try:
            result['decisionFunnel'] = decision_funnel(snapshot['aiDecisions'])
        except Exception:  # a statistic never takes the round view down
            LOG.warning('decision_funnel_failed round=%s', snapshot.get('roundId'), exc_info=True)
    if summary:
        result['viewSchema'] = 'cityverse.round-summary/v1'
    if not snapshot.get('roundId'):
        return result
    result['startupReceipt'] = public_receipt(snapshot['startupReceipt'])
    bootstrap = context.city_bootstrap
    cells = context.bootstrap_commission.compiled['city']['gnbs'] if context.bootstrap_commission else ()
    progress = project_connections(snapshot, bootstrap.current_residents(), context.kube_cache, 0, 1, cells=cells, live_demands=live_demands)
    rows = []
    for row in progress['ues']:
        binding = bootstrap.bindings.get(row['deviceId'])
        scenario = scenario_for(row['profileId'], binding)
        if row['podUid'] and binding:
            rows.append(dict(row, scenario=scenario, slice=SCENARIO_SLICES[scenario], supi=binding[1].supi,
                             generation=snapshot['generation']))
    counts = progress['counts']
    total = progress['requestedUes']
    stamp = next((s['observedAt'] for s in reversed(snapshot.get('recentIntervals', []))), None)
    result.update(perUe=rows, allocation=dict(total=total, baselineUes=total, events={}),
                  counts=dict(allocated=counts['allocated'], registered=counts['registered'],
                              pduEstablished=counts['pduEstablished'], trafficVerified=counts['receiverVerified']),
                  trafficCounts=dict(scope='selected-round-ues', selected=len(rows), requested=total,
                      registered=counts['registered'], pduEstablished=counts['pduEstablished'],
                      connectivityVerified=counts['receiverVerified'], observedAt=stamp,
                      observedTransmitting=counts['receiverVerified'] if stamp else None,
                      measurementScope='last-receiver-window' if stamp else 'unavailable'))
    return result


def page(rows, key, after, limit):
    pending = [row for row in rows if row['sequence'] > after]
    items = pending[:limit]
    return {key: items, 'nextCursor': items[-1]['sequence'] if items else after,
            'hasMore': len(pending) > limit, 'gap': False}


def city_view(value, observed):
    """Current receipt and the last decision-time resource snapshot. Keep model inputs out of the poll."""
    context = value.get('demandContext') or {}
    rows = []
    for row in (value.get('startupReceipt') or {}).get('demands', []):
        demand = {**context.get(row['demandId'], {}), **row}
        rows.append({k: demand.get(k) for k in (
            'demandId', 'ueId', 'state', 'position', 'actualGnbId', 'expectedGnbId', 'pduEstablished',
            'upfId', 'applicationSite', 'useCase', 'priority', 'qualityLevel', 'continuityRequirement',
            'direction', 'offeredBps')})
    city = dict(demands=rows, policy=value.get('decisionPolicy', 'ai'))
    if observed:
        core = observed.get('coreObservations') or {}
        city.update(decisionId=observed['id'], sites=core.get('siteBudgets', {}),
                    nfs=(core.get('controlPlane') or {}).get('nfs') or [])
        if observed.get('action') == 'scale_nf' and observed.get('readback'):
            result = observed['readback']
            city['scale'] = {k: result.get(k) for k in ('component', 'deployment', 'before', 'after')}
    return city


_REASONS = {
    'addresses_issue': '回應已觀測的目標差距', 'protects_service': '保護現有服務',
    'capacity_relief': '緩解資源不足', 'capacity_recovery': '回收閒置容量',
    'no_improvement': '沒有可確認的改善', 'no_authority': '沒有獲授權的候選操作',
    'insufficient_evidence': '可用證據不足', 'budget_exhausted': '已用完本輪預算',
    'protected_ue_risk': '可能影響受保護的 UE', 'continuity_risk': '有服務中斷風險',
    'quota_conflict': '共用配額衝突', 'invalid_proposal': '未通過提案驗證',
    'evidence_expired': '證據已過期', 'agent_failure': '角色未完成判斷',
}


def _decision_view(record, message, answer):
    """Render verified decisions."""
    role, phase = message.get('agent'), message.get('phase')
    abstained = (record.get('abstentions') or {}).get(role) or {}
    if abstained.get('phase') == phase:
        return dict(summary=_REASONS.get(abstained.get('code'), '本輪未提案'))
    if phase == 'brief':
        brief = record.get('brief') or {}
        return dict(issues=brief.get('issues'), summary=f"保護 {len(brief.get('protectedUeIds') or [])} 個 UE")
    if phase in ('propose', 'revise'):
        proposals = ((record.get('proposals') or {}).get(role) if phase == 'propose'
                     else ((record.get('revisions') or {}).get(role) or {}).get('proposals'))
        return dict(proposals=[dict(candidateId=p.get('candidateId'),
                                    rationale=f"共 {len(p.get('evidenceIds') or [])} 筆證據，影響 {len(p.get('affectedUeIds') or [])} 個 UE",
                                    expectedEffect='、'.join(p.get('targetIds') or []) or p.get('operationGoal', ''))
                               for p in proposals or []])
    from backend.onprem.api.scenarios.decision_history import review_rows
    votes = review_rows(record, phase or '', role, answer)
    return dict(reviews=[dict(r, reason=_REASONS.get(r.get('reasonCode'), '未確認')) for r in votes])


def agent_trace(d, live=None):
    """Project public decision steps and tool receipts."""
    def excerpt(text):
        text = str(text)
        return text if len(text) <= 480 else text[:479] + '…'

    steps = []
    record = live or d.get('negotiation') or {}
    structured = record.get('protocol') == 'brief-propose-review-revise-arbitrate/v2'
    for m in (record.get('messages') or [])[-8:]:
        if not isinstance(m, dict):
            continue
        answer = m.get('answer') if isinstance(m.get('answer'), dict) else {}
        if structured and (answer or m.get('error')):
            answer = _decision_view(record, m, answer)
        step = {k: m[k] for k in ('agent', 'phase', 'error', 'seconds', 'requests', 'model') if k in m}
        if step.get('error'):
            step['error'] = 'failed'
        step['running'] = bool(live and not m.get('attempts') and not m.get('error'))
        step['summary'] = excerpt(answer.get('summary') or '') if structured else ''
        calls = m.get('toolCalls') or []
        step['toolCount'] = len(calls)
        step['tools'] = [dict(name=t.get('name'), ms=t.get('ms'), failed=bool(t.get('error')),
                              blocked=t.get('error') in ('call_limit', 'invalid_arguments'))
                         for t in calls[:24] if isinstance(t, dict)]
        for group, keys in (('issues', ('ueId', 'metric', 'severity')),
                            ('proposals', ('candidateId', 'rationale', 'expectedEffect')),
                            ('reviews', ('candidateId', 'verdict', 'reason', 'reasonCode'))):
            if answer.get(group):
                if not structured:
                    keys = [k for k in keys if k not in ('rationale', 'expectedEffect', 'reason')]
                step[group] = [{k: excerpt(item[k]) for k in keys if k in item}
                               for item in answer[group][:20] if isinstance(item, dict)]
        steps.append(step)
    comparisons = [dict(ue=c['ue'], **{k: metric.get(k) for k in ('metric', 'before', 'after', 'target', 'metAfter')})
                   for c in (d.get('comparisons') or {}).values() for metric in c.get('metrics', [])]
    result = d.get('readback') or {}
    receipt = {k: result[k] for k in ('ueId', 'actualGnbId', 'applicationSite', 'slotId', 'site', 'state',
                                      'beforeAmbrKbps', 'afterAmbrKbps') if k in result}
    return dict(steps=steps, comparisons=comparisons, receipt=receipt, timedOut=bool(d.get('measurementTimedOut')),
                pending=next((s['phase'] for s in steps if s['running']), None))


def decision_source(d, live=None):
    """Report the models and protocol used for a decision."""
    pairs = {(p.get('requestedModel'), p.get('reportedModel')): None for p in d.get('provenance') or [] if isinstance(p, dict)}
    return dict(models=[dict(requested=requested, reported=reported) for requested, reported in pairs],
                protocol=(live or d.get('negotiation') or {}).get('protocol'))


def observation_view(value, context, after, limit, scenario, archived=None, quality_targets=None):
    scope = {k: value[k] for k in ('roundId', 'generation')}
    historical = round_released(value)
    def sample(row):
        binding = None if historical else context.city_bootstrap.bindings.get(row['ueId'])
        name = scenario_for(row['serviceId'], binding)
        downlink = row if row['direction'] == 'dl' else row.get('downlink') or {}
        legs = (row, downlink) if row['direction'] == 'bidirectional' else (row,)
        packets = sum(s['packets'] for s in legs) if all(s.get('packets') is not None for s in legs) else None
        lost = sum(s['lostPackets'] for s in legs) if all(s.get('lostPackets') is not None for s in legs) else None
        probe = row.get('applicationProbe') or {}
        count = probe.get('received', 0)
        rtt = probe.get('rttMs') or {}
        sent = probe.get('sent')
        # None means not measured (failed probe or an image without the late/unseen split), never zero.
        echo = dict(sent=sent, lost=sent - count, late=probe.get('late'), unseen=probe.get('unseen')) if sent else None
        job = [row.get(k) for k in ('demandId', 'nativeJobId', 'jobStartedAt', 'direction', 'pduSessionId')]
        return dict(**scope, id=f"{value['roundId']}:{row['sequence']}", sequence=row['sequence'],
            demandId=row['demandId'], ueId=row['ueId'], nativeJobId=row['nativeJobId'], scenario=name,
            slice=SCENARIO_SLICES[name], stage='traffic-active', source='receiver', quality='observed',
            startedAt=None, finishedAt=None, observedAt=row['observedAt'], sampleCount=max(1, count),
            receivedUplinkMbps=row['receivedMbps'] if row['direction'] != 'dl' else None,
            receivedDownlinkMbps=downlink.get('receivedMbps'),
            rttMs=rtt.get('mean'), rttP95Ms=rtt.get('p95') if count >= 20 else None, packets=packets, lostPackets=lost,
            lossPercent=100 * lost / packets if packets and lost is not None else None, echo=echo,
            policyRevision=value['policyRevision'],
            # Local comparison scope: never compute a delta across jobs, directions or sessions.
            comparisonFingerprint=None if any(v in (None, '') for v in job) else json.dumps(job), targets=None)
    samples = [sample(row) for row in value.get('recentIntervals', [])]
    latest = {s['demandId']: s for s in samples}
    selected = [sample(row) for row in archived] if archived is not None else [
        s for s in samples if scenario is None or s['scenario'] == scenario]
    measurements = page(selected, 'samples', after, limit)
    from backend.onprem.domain.scenarios.decision_results import discussion
    from backend.onprem.domain.scenarios.round_verdict import round_verdict
    from backend.onprem.domain.intents.intent_report import project
    decisions, changes = [], []
    from backend.onprem.storage.scenario.direct_rounds import DETAIL_DECISIONS, decision_detail
    runner = getattr(getattr(context, 'intent_service', None), 'scenario_iteration_runner', None)
    live = getattr(runner, 'negotiating', {})
    all_decisions = value.get('aiDecisions', [])
    observed = next((d for d in reversed(all_decisions) if 'accessOptions' in d), None)
    for position, d in enumerate(all_decisions):
        recent = position >= len(all_decisions) - DETAIL_DECISIONS
        refs = {k:d.get(k, [])[:6] for k in ('beforeSampleIds','afterSampleIds')}
        incident = d.get('humanHandoff')
        attribution = (d.get('negotiation') or {}).get('contributions')
        reason = (f"已暫停自動操作，請人工處理（{incident['operationId']}）。{incident['reason']}"
                  if incident else '決策失敗' if d.get('error') else d['reason'])
        decisions.append(dict(id=d['id'], cycle=d['cycle'], action=d['action'], reason=reason,
                              outcome=d.get('outcome', d['phase']), at=d['at'], improvementPercent=None,
                              beforeRef=None, afterRef=None, actionRef=d['id'], **refs,
                              phase=d['phase'], measurementState=d.get('measurementState'),
                              source=decision_source(d, live.get(d['id'])),
                              **(dict(winnerChanges=[role for role in ('service', 'ran', 'core')
                                                     if attribution.get(role, {}).get('changedWinner')]) if attribution else {}),
                              trace=agent_trace(d, live.get(d["id"])) if recent else None,
                              evidence=decision_detail(d, light=True) if recent else None,
                              **{k: d[k] for k in ('skipReason', 'insufficientSamples', 'decisionPolicy', 'applied',
                                                   'assessment', 'impact', 'verification', 'reconciliation',
                                                   'targetOutcome', 'peerRegressions', 'verificationState',
                                                   'pendingDemandIds', 'incomparableReason', 'compensation', 'humanHandoff') if k in d},
                              **({k: d.get(k) for k in ('accessOptions', 'gnbLoad')} if d is observed else {})))
        if d.get('choice') and d['action'] != 'hold':
            demand = d['choice'].get('demandId')
            sample = latest.get(demand) or {}
            status = verification(d)
            changes.append(dict(id=d['id'], kind='qer-policy' if d['action']=='update_qos' else d['action'],
                decisionId=d['id'], cycle=d['cycle'], scenario=sample.get('scenario'), requested=True,
                accepted=status['accepted'], installed=status['applied'], effectVerified=status['dataPlaneEffective'],
                serviceFulfilled=status['serviceFulfilled'],
                profileId=None, policyRevision=None, podChange='unknown', **refs))
    catalog = runner.catalog if runner else {}
    view = discussion(value)
    cache = context.kube_cache
    watched = cache and 'Pod' in cache.synced and 'Pod' not in cache.errors
    verdict = round_verdict(value, quality_targets or {})
    observation = dict(schemaVersion='cityverse.round-observability/v1', **scope, observedAt=value['observedAt'],
                       verdict=verdict, latestQos=list(latest.values()), decisions=decisions, changes=changes, actions=[], agent=None,
                       humanHandoff=value.get('humanHandoff'),
                       iterationControl=value.get('iterationControl') or dict(paused=False, revision=0),
                       **project(value.get('stage'), verdict, contract=value.get('intentContract'), observed_at=value['observedAt'],
                                 quality_targets=quality_targets, handoff=value.get('humanHandoff'),
                                 recovery=value.get('intentRecovery'), control=value.get('iterationControl')),
                       city=city_view(value, observed), orchestration=view,
                       capabilities=dict(podScaling='scale_nf' in catalog, qerPolicy=False),
                       nodeStates=(value.get('finalNodeStates') or unknown_nodes('no_saved_evidence')) if historical else
                       project_topology({'items': cache.list('Pod')},
                                        observed_at=time.time(), demands=value['startupReceipt']['demands'])
                       if watched else unknown_nodes('source_unavailable'))
    return dict(schemaVersion='cityverse.round-observation-view/v1', **scope, sequence=value['sequence'],
                observability=observation, measurements=measurements, orchestration=view)


def decision_evidence(snapshot, answer):
    cycle, action, call = (answer[key] for key in ('cycle', 'actionId', 'callId'))
    decision = next((d for d in snapshot.get('aiDecisions', ()) if
        (cycle is None or d['cycle'] == cycle) and
        (action is None or d['id'] == action) and (call is None or d['id'] == call)), None)
    if decision is None:
        answer['qer']['reason'] = 'action_not_found'
        return answer
    answer['cycle'] = decision['cycle']
    result = decision.get('readback') or {}
    answer['toolEvidence'] = [{k: decision.get(k) for k in (
        'id', 'action', 'phase', 'reason', 'applied', 'improved', 'readback', 'error', 'comparisons')}]
    from backend.onprem.storage.scenario.direct_rounds import decision_detail
    answer['toolEvidence'][0]['evidence'] = decision_detail(decision)
    answer['toolEvidence'][0].update({k: decision[k] for k in (
        'at', 'endedAt', 'phaseTimings', 'timingSettings', 'failedPhase', 'cancelledPhase',
        'operationStep', 'timeoutSource', 'impact', 'rollback', 'nfDeployment', 'agentId', 'delegation', 'authorizationReason', 'diagnostic', 'agentReviews', 'memory', 'guidance', 'assurance') if k in decision})
    if decision['action'] == 'update_qos' and result:
        def rates(key):
            return dict(ueCount=1, **{name: dict(min=result[key][direction], max=result[key][direction])
                for direction, name in (('ul', 'uplinkKbps'), ('dl', 'downlinkKbps'))})
        from datetime import datetime, timezone
        answer['qer'] = dict(status='observed', consistency='consistent', receiptId=decision['id'],
            observedAt=datetime.fromtimestamp(result['readbackAt'], timezone.utc).isoformat(),
            requested=dict(profileId='session-ambr', uplinkKbps=decision['choice']['uplinkKbps'],
                           downlinkKbps=decision['choice']['downlinkKbps']),
            before=rates('beforeAmbrKbps'), readback=rates('afterAmbrKbps'))
    from backend.onprem.domain.scenarios.decision_projection import public_receipt as public_decision
    return public_decision(answer)
