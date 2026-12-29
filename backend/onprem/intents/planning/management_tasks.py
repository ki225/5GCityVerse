"""Runtime task plan for one managed decision: one subintent per demand, matched to registered agents.

Plans are plain serializable dicts. Every function is pure and returns a new plan.
"""

import hashlib
import json

from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.intents.quality_targets import LOSS_METRIC, RATE_METRIC, RTT_METRIC

_VIOLATIONS = {RTT_METRIC: 'rtt', LOSS_METRIC: 'loss', RATE_METRIC: 'throughput'}
_REVIEWS = {
    'rtt': ('qos', 'ran', 'core'),
    'loss': ('qos', 'ran', 'core'),
    'throughput': ('qos', 'resource'),
    'cost': ('resource',),
    'unverified': ('qos',),
}
_DOMAINS = ('qos', 'resource', 'ran', 'core')
_VERIFIED = ('met', 'violated')
_BINDINGS = ('actualGnbId', 'upfId', 'pduSessionId')


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:16]


def _agent(registry, **match):
    return next((a['id'] for a in registry.discover(**match)), None)


def _task(registry, kind, depends, *, demand=None, **match):
    agent = _agent(registry, **match)
    registered = next((a['id'] for a in registry.discover(include_disabled=True, **match)), None)
    return dict(kind=kind, demandId=demand, agentId=agent or registered, capability=match.get('capability'),
                dependsOn=list(depends), status='pending' if agent else 'blocked',
                reason=None if agent else 'agent_disabled' if registered else 'agent_missing')


def _finish(plan, tasks, summary=None):
    states = {t['status'] for t in tasks.values()}
    status = next((s for s in ('failed', 'canceled') if s in states), None)
    if status is None:
        status = ('blocked' if 'blocked' in states
                  else 'in_progress' if states & {'pending', 'running'}
                  else 'unverified' if 'unverified' in states else 'completed')
    return dict(plan, tasks=tasks, status=status, summary=summary or plan['summary'])


def build_plan(registry, *, scenario_run_id, scenario_revision, demands, assurance, agent_reviews,
               nf_deployment, eligible, action_authorized, previous=None, intent_id=None,
               objectives=(), config_revision=None):
    prefix = f'{scenario_run_id}@{scenario_revision}'
    same = bool(previous and previous['scenarioRunId'] == scenario_run_id
                and previous['scenarioRevision'] == scenario_revision
                and previous.get('intentId') == intent_id)
    old_tasks = previous['tasks'] if same else {}
    changes = [c for group in nf_deployment.get('options', {}).values() for c in group]
    can_save = any(c.get('deltaCost') is not None and c['deltaCost'] < 0 for c in changes)
    messages = {m['sender']: m for m in agent_reviews}
    tasks, subintents, leaves, blockers, replanned, reused = {}, [], [], set(), [], []

    def reuse(task_id, task, inputs, verified):
        task['inputDigest'] = _digest(inputs)
        old = old_tasks.get(task_id, {})
        task['reused'] = bool(verified and task['status'] == 'completed' and old.get('status') == 'completed'
                              and old.get('inputDigest') == task['inputDigest'])
        if task['reused']:
            reused.append(task_id)
        tasks[task_id] = task
        return task['reused']

    for key, demand in sorted(demands.items()):
        state = assurance.get('demands', {}).get(key, {})
        status = state.get('status', 'unknown')
        evidence = state.get('evidence') or {}
        verified = _verified(state)
        violations = sorted({_VIOLATIONS[v['metric']] for v in evidence.get('values', ())
                             if v.get('met') is False and v.get('metric') in _VIOLATIONS})
        if not verified:
            violations.append('unverified')
        elif status == 'met' and can_save:
            violations.append('cost')
        explicit = [g for g in objectives if g['demandId'] == key]
        affected = [dict(metric=g['metric'], priority=g['priority']) for g in explicit
                    if not verified or g['metric'] in violations]
        affected.sort(key=lambda g: -g['priority'])
        items = {domain: [i for i in messages.get(domain, {}).get('evidence', {}).get('items', ())
                          if i['id'] == key or (domain == 'resource' and i.get('kind') != 'Demand')]
                 for domain in _DOMAINS}
        flagged = {d for d in _DOMAINS
                   if any(i['id'] == key and i['assessment'] == 'infeasible' for i in items[d])}
        required = [d for d in _DOMAINS if d in flagged or any(d in _REVIEWS[v] for v in violations)]
        inputs = dict(targets=demand.get('qualityTargets', []), status=status,
                      sequence=evidence.get('sequence'), observedAt=evidence.get('observedAt'),
                      values=evidence.get('values'), bindings=[demand.get(k) for k in _BINDINGS],
                      objectives=explicit, configRevision=config_revision)

        observe = f'{prefix}/{key}/observe'
        task = _task(registry, 'observation', (), demand=key, capability='observe_network')
        if task['status'] == 'pending':
            task['status'] = 'completed' if verified else 'unverified'
        else:
            blockers.add(f"{task['reason']}:{task['agentId'] or 'observe_network'}")
        revision = registry.revision(task['agentId']) if task['agentId'] else None
        unchanged = reuse(observe, task, [inputs, revision], verified)
        ids = [observe]

        for domain in required:
            review_id = f'{prefix}/{key}/review/{domain}'
            task = _task(registry, 'review', (observe,), demand=key, domain=domain)
            message = messages.get(domain)
            if task['status'] == 'pending':
                if tasks[observe]['status'] == 'blocked':
                    task.update(status='blocked', reason='prerequisite_blocked')
                elif message:
                    mine = [i for i in items[domain] if i['id'] == key]
                    task.update(status='completed',
                                assessment=(mine[0] if mine else message)['assessment'])
                else:
                    task.update(status='blocked', reason='review_missing')
            if task['status'] == 'blocked' and task['reason'] != 'prerequisite_blocked':
                blockers.add(f"{task['reason']}:{task['agentId'] or domain}")
            revision = registry.revision(task['agentId']) if task['agentId'] else None
            unchanged = reuse(review_id, task, [inputs, items[domain], revision, task.get('assessment'),
                                                tasks[observe]['inputDigest']],
                              verified and task.get('assessment') != 'unknown') and unchanged
            ids.append(review_id)

        leaves.extend(ids[1:] or ids)
        if not unchanged:
            replanned.append(key)
        subintents.append(dict(
            id=f'{prefix}/{key}', demandId=key, serviceId=demand.get('serviceId'),
            targetIds=[dict(targetId=t['targetId'], direction=t.get('direction'))
                       for t in demand.get('qualityTargets', [])],
            evidenceStatus=status, evidenceSequence=evidence.get('sequence'),
            violations=violations, taskIds=ids, goals=affected,
            priority=affected[0]['priority'] if affected else None))

    subintents.sort(key=lambda s: ('unverified' not in s['violations'],
                                   not set(s['violations']) & set(_VIOLATIONS.values()),
                                   -(s['priority'] or 0)))
    uncertain = bool(unverified(demands, assurance))
    planner = f'{prefix}/plan'
    tasks[planner] = _task(registry, 'planner', leaves, capability='plan_actions')
    if tasks[planner]['status'] == 'blocked':
        blockers.add(f"{tasks[planner]['reason']}:{tasks[planner]['agentId'] or 'plan_actions'}")

    candidate = any(eligible.values())
    if candidate:
        scale = _task(registry, 'action', (planner,), capability='scale_nf')
        if scale['status'] == 'blocked':
            blockers.add(f"{scale['reason']}:{scale['agentId'] or 'scale_nf'}")
        if not action_authorized:
            blockers.add('not_authorized')
        verify = _task(registry, 'verification', (f'{prefix}/scale_nf',), capability='observe_network')
        if verify['status'] == 'blocked':
            blockers.add(f"{verify['reason']}:{verify['agentId'] or 'observe_network'}")
        if blockers or uncertain:
            scale.update(status='blocked', reason=scale['reason'] or 'prerequisite_blocked')
            verify.update(status='blocked', reason=verify['reason'] or 'prerequisite_blocked')
        tasks[f'{prefix}/scale_nf'] = scale
        tasks[f'{prefix}/verify'] = verify

    allowed = candidate and not blockers and not uncertain
    summary = (f'已拆解 {len(subintents)} 項需求，重新規劃 {len(replanned)} 項、沿用 {len(reused)} 項工作。'
               + ('可評估 NF 副本調整。' if allowed
                  else '必要的代理或授權無法使用，暫停 NF 副本調整。' if blockers
                  else '部分需求缺少有效量測，暫不調整 NF 副本。' if uncertain
                  else '目前沒有可執行的 NF 副本調整。'))
    plan = dict(
        schemaVersion='cityverse.management-plan/v1', scenarioRunId=scenario_run_id,
        scenarioRevision=scenario_revision, intentId=intent_id, subintents=subintents,
        action=dict(allowed=allowed, blockedBy=sorted(blockers)),
        replan=dict(demandIds=replanned, reusedTaskIds=reused,
                    removedDemandIds=sorted({s['demandId'] for s in previous['subintents']} - set(demands))
                    if same else []))
    return _finish(plan, tasks, summary)


def failed_choices(decisions):
    return sorted({(d['choice']['deployment'], d['choice']['replicas']) for d in decisions
                   if d.get('outcome') in ('failed', 'rolled_back', 'rollback_failed')
                   and (d.get('choice') or {}).get('kind') == 'scale_nf'})


def _failed_routes(decisions):
    """(site, demand) pairs whose path trial already failed to hold; another slot there is the same path."""
    failed = set(failed_choices(decisions))
    found = set()
    for d in decisions:
        choice = d.get('choice') or {}
        name, count = choice.get('deployment'), choice.get('replicas')
        if d.get('outcome') in ('failed', 'rolled_back', 'rollback_failed') and (name, count) in failed:
            for change in ((d.get('nfDeployment') or {}).get('options') or {}).get(name, ()):
                if change.get('replicas') == count:
                    found.update((change.get('siteId'), key) for key in change.get('projectedPaths', ()))
    return found


def drop_rolled_back_trials(options, decisions):
    """Local policy: a path trial that was rolled back, or failed to roll back, spends its site for this run.

    Another UE or slot there repeats the same path at the cost of another reconnect. Other sites and
    changes without projectedPaths stay listed.
    """
    spent = set()
    for d in decisions:
        choice = d.get('choice') or {}
        if d.get('outcome') in ('rolled_back', 'rollback_failed') and choice.get('kind') == 'scale_nf':
            tried = ((d.get('nfDeployment') or {}).get('options') or {}).get(choice.get('deployment'), ())
            spent.update(c.get('siteId') for c in tried
                         if c.get('replicas') == choice.get('replicas') and c.get('projectedPaths'))
    result = {name: [c for c in group if not (c.get('projectedPaths') and c.get('siteId') in spent)]
              for name, group in options.items()}
    return {name: group for name, group in result.items() if group}


def _verified(state):
    return (state.get('status') in _VERIFIED and bool(state.get('targets'))
            and all(t.get('status') in _VERIFIED for t in state['targets']))


def unverified(demands, assurance):
    return [k for k in demands if not _verified(assurance.get('demands', {}).get(k, {}))]


def bound_changes(goals, options, *, demands, assurance, decisions):
    if not goals['allowScaling'] or unverified(demands, assurance):
        return {}
    if policy := goals.get('qosPolicy'):
        if policy.get('allowPathTrial') is not True or decisions:
            return {}
        protected = policy['protectedDemandId']
        # This grant covers only a single new UPF trial for the still-breaching protected demand.
        return {name: kept for name, changes in options.items()
                if (kept := [c for c in changes if c.get('nfType') == 'UPF' and c.get('replicas') == 1
                             and c.get('deltaCost') is not None and protected in c.get('projectedPaths', {})])}
    tried = set(failed_choices(decisions))
    no_gain = _failed_routes(decisions)  # Local policy: never repeat a trial that did not hold.
    last = decisions[-1] if decisions else {}
    choice = last.get('choice') or {}
    settled = (choice.get('deployment') if last.get('applied') and not last.get('rollback')
               and choice.get('kind') == 'scale_nf'
               and all(assurance['demands'][k]['status'] == 'met' for k in demands) else None)
    result = {}
    for name, changes in options.items():
        kept = [c for c in changes if c.get('deltaCost') is not None and (name, c['replicas']) not in tried
                and (name != settled or c['deltaCost'] >= 0)
                and not any((c.get('siteId'), key) in no_gain for key in c.get('projectedPaths', ()))
                and (goals['allowReconnect'] or c['nfType'] != 'UPF' or not c['replicas'])]
        if goals['objective'] != 'quality':
            step = min((c['deltaCost'] for c in kept if c['deltaCost'] > 0), default=0)
            kept = [c for c in kept if c['deltaCost'] <= step]
        if kept:
            result[name] = kept
    # A permitted, untried path fix for a measured breach goes before any other change.
    routes = {name: paths for name, group in result.items() if (paths := [c for c in group if c.get('projectedPaths')])}
    return routes or result


def _find(plan, name):
    return f"{plan['scenarioRunId']}@{plan['scenarioRevision']}/{name}"


def _set(plan, updates):
    tasks = dict(plan['tasks'])
    for name, fields in updates.items():
        key = _find(plan, name)
        if key in tasks:
            tasks[key] = dict(tasks[key], **fields)
    return tasks


def decide(plan, registry, kind):
    active = {a['id'] for a in registry.discover()}
    needed = {t['agentId'] for t in plan['tasks'].values() if t['status'] != 'blocked'}
    scale = plan['tasks'].get(_find(plan, 'scale_nf'))
    if kind == 'hold':
        skipped = {n: dict(status='skipped', reason='hold') for n in ('scale_nf', 'verify')
                   if plan['tasks'].get(_find(plan, n), {}).get('status') == 'pending'}
        planned = plan['tasks'][_find(plan, 'plan')]['status'] == 'pending'
        return _finish(plan, _set(plan, dict(skipped, **({'plan': dict(status='completed')} if planned else {}))),
                       '決定維持現有 NF Pod。')
    if kind != 'scale_nf' or not plan['action']['allowed'] or not scale or not needed <= active:
        raise ApplicationError(409, 'policy.plan_blocked', '任務計畫不允許此調整，請確認必要代理均已啟用')
    return _finish(plan, _set(plan, {'plan': dict(status='completed'), 'scale_nf': dict(status='running')}),
                   '決定調整 NF 副本，執行中。')


def withhold(plan):
    skipped = dict(status='skipped', reason='hold')
    return _finish(plan, _set(plan, {'scale_nf': skipped, 'verify': skipped}),
                   '送出前量測已過期或不再支持原提案，未調整 NF 副本。')


def propose(plan):
    return _finish(plan, _set(plan, {'plan': dict(status='completed')}), '已提出 NF 副本調整，等待授權。')


def apply(plan, *, verifiable=True):
    return _finish(plan, _set(plan, {
        'scale_nf': dict(status='completed'),
        'verify': dict(status='running') if verifiable else dict(status='skipped', reason='no_measurement')}),
        '調整已套用，等待量測驗證。' if verifiable else '調整已套用，沒有可驗證的量測。')


def verify(plan, *, passed, rollback=None):
    summary = ('量測驗證通過。' if passed
               else '量測驗證未通過，已回復原 NF 副本。' if rollback == 'success'
               else '量測驗證未通過，回復原 NF 副本失敗。' if rollback == 'failed' else '量測驗證未通過。')
    return _finish(plan, _set(plan, {'verify': dict(status='completed') if passed else dict(
        status='failed', reason='rollback_failed' if rollback == 'failed' else 'effect_rejected')}), summary)


def fail(plan, reason, *, canceled=False):
    tasks, failed = dict(plan['tasks']), False
    for key, task in tasks.items():
        if task['status'] not in ('pending', 'running'):
            continue
        status = 'canceled' if canceled else 'blocked' if failed else 'failed'
        tasks[key] = dict(task, status=status, reason=reason)
        failed = True
    return _finish(plan, tasks, '任務已取消。' if canceled else '任務執行失敗。')
