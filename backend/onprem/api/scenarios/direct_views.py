"""HTTP views of a city's persisted demand milestones and receiver counters."""
import json
import time

from backend.onprem.domain.evidence.topology import project_topology, unknown_nodes
from backend.onprem.domain.scenarios.connection_progress import project_connections
from backend.onprem.domain.scenarios.demand import SCENARIO_SLICES
from backend.onprem.domain.scenarios.lifecycle import scenario_lifecycle, round_released


def scenario_for(slice_name, fallback=None):
    if slice_name not in SCENARIO_SLICES.values() and fallback:
        slice_name = fallback[1].native_access_slice
    return next((name for name, value in SCENARIO_SLICES.items() if value == slice_name), 'web_browsing')


def public_receipt(receipt):
    """The SMF context reference belongs to recovery, not to the browser."""
    return dict(receipt, demands=[
        {k: v for k, v in row.items() if k != 'ambrSessionRef'} for row in receipt['demands']
    ])


def current_view(snapshot, context, summary, live_demands=None):
    stage = snapshot['stage']
    life = scenario_lifecycle(snapshot, {})
    can_start = stage == 'idle' or round_released(snapshot)
    control = {'queued': 'preparing_scenario', 'starting': 'starting_traffic', 'running': 'steady',
               'failed': 'recovery_required', 'cleaning': 'releasing_current'}.get(stage, 'idle')
    life.update(controlState='idle' if can_start else control, controlRevision=snapshot['sequence'], revision=snapshot['sequence'],
                canSubmit=can_start, userActionEligible=stage != 'cleaning')
    if stage in ('queued', 'starting'):
        life.update(scenarioState='preparing', resourceState='reserved')
    if stage == 'failed':
        life.update(scenarioState='failed', evaluationState='failed')
    result = dict(snapshot, lifecycle=life, capabilities=dict(snapshot['capabilities'], start=can_start, reason=None))
    for key in ('initialInterfaces', 'initialUpfPlan', 'aiDecisions', 'aiEvents'):  # the plan holds raw UID and grant proof
        result.pop(key, None)
    if snapshot.get('aiDecisions'):
        from backend.onprem.domain.scenarios.decision_results import discussion
        result['orchestration'] = discussion(snapshot)
    if summary:
        result['viewSchema'] = 'cityverse.round-summary/v1'
    if not snapshot.get('roundId'):
        return result
    result['startupReceipt'] = public_receipt(snapshot['startupReceipt'])
    bootstrap = context.city_bootstrap
    cells = context.bootstrap_commission.compiled['city']['gnbs'] if context.bootstrap_commission else ()
    progress = project_connections(snapshot, bootstrap.current_residents(), context.kube_cache, 0, 1, cells=cells, live_demands=live_demands)
    rows = []
    allocation = dict.fromkeys(snapshot['allocation']['events'], 0)
    for row in progress['ues']:
        binding = bootstrap.bindings.get(row['deviceId'])
        scenario = scenario_for(row['profileId'], binding)
        if scenario in allocation:
            allocation[scenario] += 1
        if row['podUid'] and binding:
            rows.append(dict(row, scenario=scenario, slice=SCENARIO_SLICES[scenario], supi=binding[1].supi,
                             generation=snapshot['generation']))
    counts = progress['counts']
    total = progress['requestedUes']
    stamp = next((s['observedAt'] for s in reversed(snapshot.get('recentIntervals', []))), None)
    result.update(perUe=rows, allocation=dict(total=total, baselineUes=total-sum(allocation.values()), events=allocation),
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


def observation_view(value, context, after, limit, scenario, archived=None):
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
    decisions, changes = [], []
    for d in value.get('aiDecisions', []):
        refs = {k:d.get(k, [])[:6] for k in ('beforeSampleIds','afterSampleIds')}
        decisions.append(dict(id=d['id'], cycle=d['cycle'], action=d['action'], reason=d.get('error') or d['reason'],
                              outcome=d.get('outcome', d['phase']), at=d['at'], improvementPercent=None,
                              beforeRef=None, afterRef=None, actionRef=d['id'], **refs))
        if d.get('choice') and d['action'] != 'hold':
            demand = d['choice'].get('demandId')
            sample = latest.get(demand) or {}
            changes.append(dict(id=d['id'], kind='qer-policy' if d['action']=='update_qos' else d['action'],
                decisionId=d['id'], cycle=d['cycle'], scenario=sample.get('scenario'), requested=True,
                accepted=d['applied'], installed=d['applied'], effectVerified=d['improved'],
                profileId=None, policyRevision=None, podChange='unknown', **refs))
    runner = getattr(getattr(context, 'intent_service', None), 'scenario_iteration_runner', None)
    catalog = runner.catalog if runner else {}
    view = discussion(value)
    observation = dict(schemaVersion='cityverse.round-observability/v1', **scope, observedAt=value['observedAt'],
                       latestQos=list(latest.values()), decisions=decisions, changes=changes, actions=[], agent=None,
                       orchestration=view,
                       capabilities=dict(podScaling='scale_nf' in catalog, qerPolicy=False),
                       nodeStates=(value.get('finalNodeStates') or unknown_nodes('no_saved_evidence')) if historical else
                       project_topology({'items': context.kube_cache.list('Pod') if context.kube_cache else []},
                                        observed_at=time.time(), demands=value['startupReceipt']['demands']))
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
    return answer
