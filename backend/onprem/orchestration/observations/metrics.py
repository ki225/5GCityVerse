import asyncio
import json
import time
from urllib.parse import quote

from backend.onprem.core.time_codec import seconds, COMMISSION_WINDOW
from backend.onprem.domain.capacity.pod_requests import resource_quantity
from backend.onprem.domain.scenarios.assurance import assurance
from backend.onprem.runtime.scenarios.nf_inventory import nf_costs


async def _single_node_usage(cache):
    # Local clusters may lack metrics-server. Never request extra permissions.
    nodes = cache.list('Node')
    if len(nodes) != 1 or 'Node' in cache.errors or 'Pod' in cache.errors:
        return {}
    node = quote(nodes[0]['metadata']['name'], safe='')
    path = f'/api/v1/nodes/{node}/proxy/stats/summary?only_cpu_and_memory=true'
    summary = await cache.client.run('get', '--raw', path, timeout=5)
    usage = {}
    for item in json.loads(summary)['pods']:
        ref = item['podRef']
        if ref['namespace'] != cache.namespace or not cache.get('Pod', ref['name'], uid=ref['uid']):
            continue
        cpu, memory = item.get('cpu') or {}, item.get('memory') or {}
        nano, size = cpu.get('usageNanoCores'), memory.get('workingSetBytes')
        if type(nano) is int and type(size) is int and min(nano, size) >= 0 and cpu.get('time'):
            usage[ref['name']] = (seconds(cpu['time']), (nano + 999999) // 1000000, size, ref['uid'])
    return usage


async def collect_usage(context, stop):
    cache = context.kube_cache
    path = '/apis/metrics.k8s.io/v1beta1/namespaces/' + quote(cache.namespace, safe='') + '/pods'
    while not stop.is_set():
        try:
            payload = await cache.client.run('get', '--raw', path, timeout=5)
            usage = {}
            for item in json.loads(payload)['items']:
                containers = [c['usage'] for c in item['containers']]
                if containers:
                    usage[item['metadata']['name']] = (
                        seconds(item['timestamp']), sum(resource_quantity(c['cpu'], cpu=True) for c in containers),
                        sum(resource_quantity(c['memory']) for c in containers))
            context.pod_usage = usage
        except (RuntimeError, ValueError, OSError, KeyError, TypeError):
            try:
                context.pod_usage = await _single_node_usage(cache)
            except (RuntimeError, ValueError, OSError, KeyError, TypeError):
                context.pod_usage = {}
        try:
            await asyncio.wait_for(stop.wait(), 15)
        except TimeoutError:
            pass


def resources(context):
    costs = nf_costs(context, {})
    cache = context.kube_cache
    synced = cache and 'Pod' in cache.synced and 'Pod' not in cache.errors
    pods = cache.list('Pod') if synced else []
    sites = []
    usage = getattr(context, 'pod_usage', {})
    now = time.time()
    for name, site in costs['sites'].items():
        members = [p for p in pods if p['metadata'].get('labels', {}).get('cityverse.io/site') == name]
        samples = [usage.get(p['metadata']['name']) for p in members]
        complete = samples and all(s and COMMISSION_WINDOW.contains_age(now - s[0]) for s in samples)
        restarts = sum(c.get('restartCount', 0) for p in members for c in p.get('status', {}).get('containerStatuses', []))
        sites.append(dict(site, id=name, restarts=restarts if synced else None,
                          cpuM=sum(s[1] for s in samples) if complete else None,
                          memoryMiB=round(sum(s[2] for s in samples) / 1048576, 1) if complete else None))
    return dict(sites=sites, totalCost=costs['totalCost'])


def summary(value, targets, now):
    rows = value.get('startupReceipt', {}).get('demands', [])
    outcomes = assurance(value, targets, now=now)['demands']
    statuses = [d['status'] for d in outcomes.values()]
    return dict(registered=len({d['ueId'] for d in rows if d.get('registered')}),
                participants=len({d['ueId'] for d in rows}),
                sessions=len({(d['ueId'], d.get('pduSessionId')) for d in rows if d.get('pduEstablished')}),
                met=statuses.count('met'), evaluated=statuses.count('met') + statuses.count('violated'))


def series(db, run, since, demand):
    rows = db.execute("""
        WITH samples AS (
          SELECT (julianday(json_extract(sample,'$.observedAt'))-2440587.5)*86400 AS t, sample
          FROM intent_traffic_window_archive WHERE round_id=? AND (? IS NULL OR demand_id=?)
        ), bounds AS (
          SELECT min(t) AS start, max(1.0,(max(t)-min(t))/159) AS step FROM samples WHERE t>=?
        ), legs AS (
          SELECT t, CAST((t-start)/step AS INTEGER) AS bucket,
            CASE WHEN sample->>'direction'!='dl' THEN sample->>'receivedMbps' END AS ul,
            CASE WHEN sample->>'direction'='dl' THEN sample->>'receivedMbps'
                 ELSE sample->>'$.downlink.receivedMbps' END AS dl,
            sample->>'$.applicationProbe.rttMs.mean' AS rtt, sample->>'$.applicationProbe.rttMs.p95' AS p95,
            (sample->>'lostPackets') + coalesce(sample->>'$.downlink.lostPackets',0) AS lost,
            (sample->>'packets') + coalesce(sample->>'$.downlink.packets',0) AS packets,
            sample->>'$.receiverInterval.jitter_ms' AS jitter
          FROM samples,bounds WHERE t>=?
        )
        SELECT round(avg(t),3) AS at, avg(ul) AS ul, avg(dl) AS dl, avg(rtt) AS rtt, avg(p95) AS p95,
               100.0*sum(lost)/nullif(sum(packets),0) AS loss, avg(jitter) AS jitter
        FROM legs GROUP BY bucket ORDER BY bucket
    """, (run, demand, demand, since, since))
    return [dict(row) for row in rows]

def capture(context, snapshot, stage):
    from backend.onprem.domain.evidence.topology import project_topology
    now = time.time()
    commission = context.bootstrap_commission
    city = commission.compiled['city'] if commission else {}
    stats = resources(context)
    cache = context.kube_cache
    rows = snapshot['startupReceipt']['demands']
    nodes = None
    if cache and 'Pod' in cache.synced and 'Pod' not in cache.errors:
        nodes = project_topology(dict(items=cache.list('Pod')), observed_at=now, demands=rows)
    occupancy = {r['id']: r for r in stats['sites']}
    placements = {s['name']: s['site'] for s in city.get('upfs', ())}
    frame = dict(at=now, stage=stage, cells=[
        dict(id=g['id'], position=g['position']) for g in city.get('gnbs', []) if g.get('position')],
        sites=[dict(id=key, tier=s['tier'], position=s['position'], maxNfPods=s.get('maxNfPods'),
                    usedNfPods=occupancy.get(key, {}).get('usedNfPods'))
               for key, s in city.get('sites', {}).items() if s.get('position')],
        routes=[dict(ueId=r['ueId'], gnb=r.get('actualGnbId'), upf=r.get('upfId'),
                     site=placements.get(r.get('upfId')), applicationSite=r.get('applicationSite'))
                for r in rows if r.get('pduEstablished')])
    return frame, stats, nodes
