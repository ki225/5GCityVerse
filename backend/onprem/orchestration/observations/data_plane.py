"""Local decision evidence. Interface counters cover a whole Pod, never an individual flow."""
import asyncio
import json
import time

from backend.onprem.core.struct_digest import digest
from backend.onprem.core.time_codec import COMMISSION_MAX_AGE_SECONDS, FUTURE_SKEW_SECONDS, seconds
from backend.onprem.domain.intents.quality_targets import RTT_METRIC, LOSS_METRIC, RATE_METRIC
from backend.onprem.runtime.resources.bootstrap_workloads import ready_pod
from backend.onprem.runtime.traffic.flow_state import flow_state, status_command


# Local policy: refresh before expiry, accounting for the next background pass.
EVIDENCE_INTERVAL_SECONDS = 10
UE_REFRESH_SECONDS = 15

# Keep gNB reads lightweight. The existing evidence container has only 64 MiB.
_READ = r"""
set -e
date +%s.%N
cat /proc/net/dev
sleep 1
printf '\0'
date +%s.%N
cat /proc/net/dev
printf '\0'
"""
_KERNEL = """
import sys, urllib.request
try:
    with urllib.request.urlopen('http://127.0.0.1:9081/v1/upf-state', timeout=2) as response:
        sys.stdout.buffer.write(response.read())
except OSError:
    pass
"""


def _counters(frame, interfaces):
    stamp, *lines = frame.splitlines()
    result = {}
    for line in lines:
        name, _, data = line.strip().partition(':')
        if name in interfaces:
            fields = data.split()
            result[name] = [int(fields[i]) for i in (0, 1, 2, 3, 8, 9, 10, 11)]
    return float(stamp), result


_FIELDS = ('rxBytes', 'rxPackets', 'rxErrors', 'rxDrops', 'txBytes', 'txPackets', 'txErrors', 'txDrops')


def _delta(reading, interfaces):
    elapsed = reading['seconds']
    if not 0 < elapsed <= 5 or not -1 <= time.time() - reading['observedAt'] <= 10:
        raise ValueError('Stale counter sampling')
    result = {}
    for name in interfaces:
        before, after = reading['start'][name], reading['end'][name]
        counts = [b - a for a, b in zip(before, after, strict=True)]
        if any(type(n) is not int or n < 0 for n in counts):
            raise ValueError('Interface counter reset')
        result[name] = dict(zip(_FIELDS, counts, strict=True))
    return dict(status='observed', scope='pod', observedAt=reading['observedAt'],
                seconds=round(elapsed, 3), interfaces=result)


def _installed(snapshot, uid, upf, row):
    # TS 29.244 §7.5.2.2: QER references describe installation, not which packets matched.
    policy = snapshot.get('policyEvidence') or {}
    stamp = seconds(snapshot.get('observedAt'), measurement=True)
    if (snapshot.get('available') is not True or snapshot.get('upf') != upf
            or not policy.get('available') or policy.get('podUid') != uid
            or not snapshot.get('epoch') or policy.get('epoch') != snapshot['epoch']
            or stamp is None or not -1 <= time.time() - stamp <= 10):
        return None
    sessions = [s for s in snapshot['sessions'] if s['ip'] == row['ueIp'] and s['upf'] == upf]
    if len(sessions) != 1 or any(s.get('ip') == row['ueIp'] for s in snapshot['residuals']):
        return None
    seid = sessions[0]['pfcpSeid']
    refs = {(str(p['seid']), p['id'], q) for p in snapshot['pdrs'] for q in p['qerIds']
            if str(p['seid']) == seid}
    qfis = sorted({q['qfi'] for q in snapshot['qers'] if q['pfcpSeid'] == seid
                   and type(q.get('qfi')) is int and 1 <= q['qfi'] <= 63 and q['pdrIds']
                   and all((seid, p, q['id']) in refs for p in q['pdrIds'])})
    if qfis:
        qos = snapshot.get('qosObservation') or {}
        return dict(source='upf-kernel', observedAt=stamp, installedQfis=qfis,
                    qosEnabled=qos.get('enabled') if qos.get('available') and qos.get('epoch') == snapshot['epoch'] else None)


async def _segment(cache, kind, key):
    interfaces = ('n3', 'n6') if kind == 'upf' else ('n3',)
    label = 'app.kubernetes.io/name' if kind == 'upf' else 'cityverse.io/cell-id'
    try:
        pod, = cache.list('Pod', {'cityverse.io/component': kind, label: key})
        name, uid = pod['metadata']['name'], pod['metadata']['uid']
        if not ready_pod(cache, 'Pod', name, uid):
            raise ValueError
        script = _READ + ('exec python -c "$1"' if kind == 'upf' else '')
        raw = await cache.client.run('exec', name, '-c', kind + '-evidence', '--',
                                     'sh', '-c', script, 'interface-read', _KERNEL, timeout=6)
        first, last, kernel = raw.split('\0')
        opened, before = _counters(first, interfaces)
        closed, after = _counters(last, interfaces)
        data = dict(start=before, end=after, seconds=closed-opened, observedAt=closed)
        if 'Pod' not in cache.synced or 'Pod' in cache.errors or not ready_pod(cache, 'Pod', name, uid):
            raise ValueError
        try:
            rules = json.loads(kernel) if kernel else {}
        except ValueError:
            rules = {}
        return _delta(data, interfaces), rules if isinstance(rules, dict) else {}, (name, uid)
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, IndexError, TimeoutError):
        return dict(status='unknown'), {}, None


def _signals(demand, targets, segments):
    sample = demand.get('latestInterval') or {}
    hints = []
    for kind, key in (('upf', 'upfId'), ('gnb', 'actualGnbId')):
        interfaces = segments[kind].get(demand.get(key), {}).get('interfaces', {})
        if any(i['rxDrops'] or i['txDrops'] for i in interfaces.values()):
            hints.append(kind + '_interface_drops')
        if any(i['rxErrors'] or i['txErrors'] for i in interfaces.values()):
            hints.append(kind + '_interface_errors')
    for leg in (sample, sample.get('downlink') or {}):
        if (leg.get('receiverWindow') or leg.get('receiverInterval') or {}).get('lost_packets'):
            hints.append(('dl' if leg.get('direction') == 'dl' else 'ul') + '_receiver_loss')
    for target in targets:
        if target['status'] == 'violated':
            hints.append({RTT_METRIC: 'rtt_high', LOSS_METRIC: 'probe_timeout',
                          RATE_METRIC: 'throughput_low'}.get(target['metric'], 'insufficient_evidence'))
    return sorted(set(hints))


def _watched(kube):
    return bool(kube and 'Pod' in kube.synced and 'Pod' not in kube.errors)


def _binding(row):
    """Digest of everything a cached read was joined on; any change invalidates it."""
    return digest([row.get(k) for k in ('podName', 'podUid', 'ueId', 'pduSessionId', 'sessionKey',
                                        'ueIp', 'upfId', 'actualGnbId')])


def record_flows(context, cache, rows, at, raw):
    """One status reply serves every demand of that UE Pod; only the sanitised views are kept."""
    for row in rows:
        previous = cache['ue'].get(row['demandId'])
        if previous and previous[1] >= at:
            continue  # A delayed reply must never overwrite a newer tc/status read.
        cache['ue'][row['demandId']] = (_binding(row), at, (row.get('podName'), row.get('podUid')),
                                        flow_state(context, row, raw))


def _tc_monitored(row):
    """The latency verifier already reads this Pod, and carries the status read with it."""
    return not row.get('latencyReleased') and any(
        t['role'] == 'ue' and t['uid'] == row.get('podUid') for t in row.get('latencyTargets') or ())


async def collect(context, rows, cache, limit):
    """One background sampling pass; `cache` keeps only parsed views, never raw kernel state."""
    kube = context.kube_cache
    if not _watched(kube):
        return

    async def segment(kind, field, key):
        async with limit:
            at = time.time()
            view, kernel, pod = await _segment(kube, kind, key)
        rules = {}
        for row in rows if kind == 'upf' else ():
            if row.get(field) != key:
                continue
            installed, reason = None, 'rules_unavailable'
            if kernel:
                try:
                    installed = _installed(kernel, pod[1], key, row)
                    reason = None if installed else 'rules_unproven'
                except (TypeError, ValueError, KeyError):
                    reason = 'rules_invalid'
            rules[row['demandId']] = _binding(row), installed, reason
        cache[kind][key] = at, pod, view, rules

    async def ue(name, group_rows):
        async with limit:
            at, raw = time.time(), ''
            # A slow Echo window can delay the next tc read past the evidence TTL.
            # Recheck after waiting for a slot so a concurrent tc read saves the extra exec.
            monitored = any(map(_tc_monitored, group_rows))
            refresh = COMMISSION_MAX_AGE_SECONDS - EVIDENCE_INTERVAL_SECONDS if monitored else UE_REFRESH_SECONDS
            entries = [cache['ue'].get(r['demandId']) for r in group_rows]
            if all(e and e[0] == _binding(r) and -FUTURE_SKEW_SECONDS <= at - e[1] < refresh
                   for e, r in zip(entries, group_rows)):
                return
            try:
                argv, timeout = status_command(context)
                raw = await kube.client.run('exec', name, '-c', 'ue', '--', *argv, timeout=timeout)
            except Exception:  # Recorded as unknown; the error text may hold identities.
                pass
        record_flows(context, cache, group_rows, at, raw)

    pods = {}
    for row in rows:
        pods.setdefault((row.get('podName'), row.get('podUid')), []).append(row)

    # The limit is FIFO, so creating the shared UPF/gNB reads first gives them priority.
    async with asyncio.TaskGroup() as group:
        for kind, field in (('upf', 'upfId'), ('gnb', 'actualGnbId')):
            for key in {r.get(field) for r in rows} - {None}:
                group.create_task(segment(kind, field, key))
        for (name, _), group_rows in pods.items():
            if any(r['state'] == 'traffic-active' for r in group_rows):
                group.create_task(ue(name, group_rows))


def _age(at, now):
    age = now - at
    return dict(freshness='fresh' if -FUTURE_SKEW_SECONDS <= age <= COMMISSION_MAX_AGE_SECONDS else 'stale',
                observedAt=at, ageSeconds=round(max(0, age), 3))


_UNSAMPLED = dict(freshness='unknown', observedAt=None, ageSeconds=None)


def _rejected(kube, pod, age):
    """Why a cached read cannot be used now; checked against the in-memory watch only."""
    if not _watched(kube):
        return 'pod_watch_unavailable'
    if age['freshness'] != 'fresh':
        return 'stale'
    try:
        return None if ready_pod(kube, 'Pod', *pod) else 'pod_changed'
    except RuntimeError:
        return 'pod_changed'


def _cached_segment(kube, entry, now):
    if not entry:
        return dict(status='unknown', reason='no_sample', **_UNSAMPLED)
    at, pod, view, _ = entry
    if view['status'] != 'observed':
        return dict(status='unknown', reason='read_failed', **_UNSAMPLED)
    age = _age(view.get('observedAt', at), now)
    reason = _rejected(kube, pod, age)
    return dict(status='unknown', reason=reason, **age) if reason else dict(view, reason=None, **age)


def _cached_flows(kube, entry, row, now):
    unknown = dict(status='unknown', source='ue-agent', sessionId=None, flows=None)
    if row is None or not entry:
        return dict(unknown, reason='not_active' if row is None else 'no_sample'), _UNSAMPLED
    binding, at, pod, flows = entry
    age = _age(at, now)
    reason = 'binding_changed' if binding != _binding(row) else _rejected(kube, pod, age)
    return (dict(unknown, reason=reason) if reason else dict(flows)), age


def _cached_rules(entry, segment, row, verified, now):
    if row is None:
        return None, dict(status='unknown', reason='not_active', **_UNSAMPLED)
    sample = entry and entry[3].get(row['demandId'])
    age = {k: segment.get(k, v) for k, v in _UNSAMPLED.items()}
    if segment.get('status') != 'observed':
        return None, dict(status='unknown', reason=segment.get('reason') or 'no_sample', **age)
    if not sample:
        return None, dict(status='unknown', reason='no_sample', **_UNSAMPLED)
    binding, installed, reason = sample
    if installed:
        age = _age(installed['observedAt'], now)
    if binding != _binding(row):
        reason = 'binding_changed'
    elif installed and age['freshness'] != 'fresh':
        reason = 'stale'
    elif installed and not verified:
        reason = 'ue_binding_unverified'
    return (None if reason else installed), dict(status='unknown' if reason else 'observed', reason=reason, **age)


def enrich(context, current, state):
    """Cached evidence only: no I/O and no waiting. Missing, stale or rebound evidence stays unknown."""
    kube, now = context.kube_cache, time.time()
    cache = context.round_coordinator.direct.evidence.get(current.get('roundId')) or dict(ue={}, upf={}, gnb={})
    demands = state['demands']
    rows = {r['demandId']: r for r in current['startupReceipt']['demands'] if r['state'] == 'traffic-active'}
    segments = state['dataPlane'] = {
        kind: {key: _cached_segment(kube, cache[kind].get(key), now)
               for key in {r.get(field) for r in rows.values()} - {None}}
        for kind, field in (('upf', 'upfId'), ('gnb', 'actualGnbId'))}
    for key, demand in demands.items():
        row = rows.get(key)
        flows, age = _cached_flows(kube, cache['ue'].get(key), row, now)
        demand['qosFlows'] = flows
        verified = bool(flows.get('sessionId')) and flows['sessionId'] == demand.get('pduSessionId')
        upf = row and row.get('upfId')
        demand['upfRules'], installation = _cached_rules(
            cache['upf'].get(upf), segments['upf'].get(upf, {}), row, verified, now)
        targets = state['assurance']['demands'].get(key, {}).get('targets', ())
        fresh = state['metadata']['metrics'][key]['status'] == 'fresh'
        signals = _signals(demand, targets, segments) if fresh else ['insufficient_evidence']
        demand['dataPlane'] = dict(
            signals=signals, measurementSequence=(demand.get('latestInterval') or {}).get('sequence'),
            ueFlow=dict(status=flows['status'], reason=flows.get('reason'), **age), installation=installation)
