"""Recompute each shared interface from the run's persisted participating UEs."""
import asyncio
import ipaddress
import time
from datetime import datetime, timezone
from types import SimpleNamespace

from backend.onprem.runtime.ue.direct_gnb import serving_topology
from dataclasses import replace

from backend.onprem.runtime.ue import latency_rules as rules
from backend.onprem.runtime.ue.latency_model import load_latency_model
from backend.onprem.runtime.ue.latency_reconcile import build_topology


def original_interface(dev, raw):
    observed = rules.parse_readback(raw).get(dev) or {}
    root = observed.get('root')
    if rules.root_owner(root) != 'own':
        return rules.InterfacePlan(dev)
    if root[0] == 'netem':
        return rules.InterfacePlan(dev, rules.Netem(round(root[2]), round(root[3]), root[4]))
    classes = []
    for minor, parameters in observed['classes'].items():
        matches = observed['filters'].get(minor, set())
        source = any(m.endswith('/ffffffff at 12') for m in matches)
        dst = next((m.split('/')[0] for m in matches if m.endswith('/ffffffff at 12' if source else '/ffffffff at 16')), None)
        protocol = next((m.split('/')[0] for m in matches if m.endswith('/00ff0000 at 8')), None)
        if dst is None:
            raise RuntimeError(f'tc {dev}: existing class {minor:x} has no destination filter')
        rule = rules.ClassRule(minor, str(ipaddress.IPv4Address(int(dst, 16))),
            int(protocol, 16) >> 16 if protocol else None,
            rules.Netem(round(parameters[0]), round(parameters[1]), parameters[2]), '', '', source)
        if matches != rules.expected_matches(rule):
            raise RuntimeError(f'tc {dev}: unsupported existing filter on class {minor:x}')
        classes.append(rule)
    return rules.InterfacePlan(dev, classes=tuple(classes))


def latency_status(context, current, inventory):
    commission = getattr(context, 'bootstrap_commission', None)
    if commission is None or not commission.count:
        return None
    try:
        model, enabled = load_latency_model(commission.compiled)
    except ValueError as error:
        return dict(enabled=None, reason=str(error)[:200])
    rows = [r for r in current.get('startupReceipt', {}).get('demands', ())
            if r.get('latencyTargets') and not r.get('latencyReleased')]
    ues, pods = [], {}
    if rows and enabled:
        _, ues = ScenarioLatency(context, None, None).plans(rows, inventory)
        uids = {p['metadata']['name']: p['metadata'].get('uid') for p in inventory['items']}
        for row in rows:
            for target in row['latencyTargets']:
                pod = pods.setdefault(target['pod'], dict(pod=target['pod'], role=target['role'],
                    container=target['container'], applied=True, reason=None))
                if uids.get(target['pod']) != target['uid']:
                    pod.update(applied=False, reason='pod_uid_mismatch')
                elif not row.get('latencyApplied'):
                    pod.update(applied=False, reason='unverified')
    return dict(enabled=enabled, model=model.as_config(),
                reconciledAt=max((r.get('latencyAppliedAt') for r in rows if r.get('latencyAppliedAt')), default=None),
                ues=ues, pods=list(pods.values()))


class ScenarioLatency:
    def __init__(self, context, store, run):
        self.context, self.store, self.run = context, store, run
        self.model, self.enabled = load_latency_model(context.bootstrap_commission.compiled)

    def plans(self, rows, inventory=None):
        positions = {r['ueId']: (r['position']['x'], r['position']['y']) for r in rows}
        if inventory is None:
            inventory = {'items': self.context.kube_cache.list('Pod')}
        city = SimpleNamespace(compiled=serving_topology(self.context), bindings=self.context.bootstrap_commission.bindings)
        topo = build_topology(city, inventory, positions)
        selected, services = {}, {}
        for row in rows:
            ue = row['ueId']
            if selected.setdefault(ue, row['upfId']) != row['upfId']:
                raise ValueError('Conflicting serving UPFs for ' + ue)
            site = row['applicationSite']
            point = city.compiled['city']['sites'][site]['position']
            services.setdefault(ue, []).append((row['demandId'], row['address'], site, tuple(point)))
        ues = tuple(replace(u, serving_upf_id=selected[u.ue_id], services=tuple(services[u.ue_id]))
                    for u in topo.ues if u.ue_id in selected)
        cells = {u.serving_gnb_id for u in ues}
        upfs = {u.serving_upf_id for u in ues}
        scoped = rules.Topology(ues, tuple(g for g in topo.gnbs if g.gnb_id in cells),
                                tuple(u for u in topo.upfs if u.upf_id in upfs))
        return rules.desired_state(self.model, scoped)

    def targets(self, row):
        if not self.enabled:
            return []
        plans, records = self.plans([row])
        if not records or records[0]['reason'] or any(not seg['pod'] for seg in records[0]['segments']):
            raise RuntimeError('Missing UE, gNB or UPF for latency model')
        return [dict(pod=plan.pod, uid=self.context.kube_cache.get('Pod', plan.pod)['metadata']['uid'],
                     role=plan.role, container=plan.container, dev=i.dev)
                for plan in plans.values() for i in plan.interfaces if i.mode != 'clear']

    async def verify(self, row, checked):
        cache = self.context.kube_cache
        if not cache.get('Pod', row['podName'], uid=row['podUid']):
            raise RuntimeError('UE Pod disappeared')
        targets = self.targets(row)
        changed = targets != row['latencyTargets']
        if changed:
            await asyncio.to_thread(self.store.update, self.run, demand=row['demandId'],
                                    latencyTargets=targets, latencyApplied=False)
            row.update(latencyTargets=targets, latencyApplied=False)
        await self.reconcile(targets, checked=None if changed else checked)
        return dict(latencyApplied=True, latencyAppliedAt=datetime.now(timezone.utc).isoformat())

    async def reconcile(self, targets, *, checked=None):
        async def interface(target):
            pod, dev = target['pod'], target['dev']
            async with self.context.resource_locks.hold(f'iface:{pod}:{dev}'):
                key = target['uid'] + '/' + dev
                if checked is not None and time.monotonic() - checked.get(key, -float('inf')) < 15:
                    return
                value = await asyncio.to_thread(self.store.current, self.run)
                rows = [r for r in value['startupReceipt']['demands'] if r.get('latencyTargets') and
                        not r.get('latencyReleased')]
                cache = self.context.kube_cache
                await cache.wait_for(lambda c: 'Pod' in c.synced, 10)
                if not cache.get('Pod', pod, uid=target['uid']):
                    if any(any(t['uid'] == target['uid'] and t['dev'] == dev for t in r['latencyTargets'])
                           for r in rows):
                        raise RuntimeError(f'Latency Pod/{pod} disappeared')
                    return
                plans, _ = self.plans(rows)
                plan = plans.get(pod) or rules.clear_plan(pod, target['container'], target['role'])
                part = replace(plan, interfaces=tuple(i for i in plan.interfaces if i.dev == dev))
                argv = ('exec', pod, '-c', part.container, '--', 'sh', '-c')
                raw = await cache.client.run(*argv, rules.read_script(part), timeout=5)
                baseline = value.get('initialInterfaces', {}).get(key)
                used = any(any(t['uid'] == target['uid'] and t['dev'] == dev for t in r['latencyTargets'])
                           for r in rows)
                if baseline is None:
                    if not used:
                        return
                    baseline = raw
                    await asyncio.to_thread(self.store.update, self.run, interfaceBaseline=(key, raw))
                if not used and raw == baseline:
                    return
                original = original_interface(dev, baseline)
                desired, = part.interfaces
                if used and desired.mode == 'clear':
                    raise RuntimeError(f'Missing active latency plan for {pod}/{dev}')
                if not used:
                    desired = original
                elif desired.classes and original.classes:
                    # Preserve baseline peers outside this run while the shared root is active.
                    merged = {rule.minor: rule for rule in (*original.classes, *desired.classes)}
                    desired = replace(desired, classes=tuple(merged.values()))
                part = replace(part, interfaces=(desired,))
                if not rules.compare(part, rules.parse_readback(raw))[0]:
                    raw = await cache.client.run(*argv, rules.apply_script(part), timeout=10)
                    synced, reason = rules.compare(part, rules.parse_readback(raw))
                    if not synced:
                        raise RuntimeError(f'tc {pod}/{dev}: {reason}')
                if checked is not None:
                    checked[key] = time.monotonic()
        results = await asyncio.gather(*(interface(t) for t in targets), return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException):
                raise result
