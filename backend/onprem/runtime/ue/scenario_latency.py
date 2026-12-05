"""Recompute each shared interface from the run's persisted participating UEs."""
import asyncio
import ipaddress
import logging
import time
from types import SimpleNamespace

from backend.onprem.runtime.traffic.scenario_job import ACTION_TIMEOUTS, retry_timeouts
from backend.onprem.runtime.resources.upf_slots import UpfSlots
from backend.onprem.runtime.ue.direct_gnb import serving_topology
from dataclasses import replace

from backend.onprem.runtime.ue import latency_rules as rules
from backend.onprem.runtime.ue.latency_model import load_latency_model
from backend.onprem.runtime.ue.latency_reconcile import build_topology

# At most this many tc kubectl commands (read or apply) run at once. A reconcile touches the gNB, UPF and UE Pods' interfaces
# together; at full width it held 5 of the 6 shared kubectl slots for about a minute and the UEs' sampling reads queued
# behind it (and the burst of execs slowed the host so they timed out).
TC_LANE_WIDTH = 2
LOG = logging.getLogger(__name__)
_lane = None


def tc_lane():
    global _lane
    loop = asyncio.get_running_loop()
    if _lane is None or _lane[0] is not loop:
        _lane = loop, asyncio.Semaphore(TC_LANE_WIDTH)
    return _lane[1]


def original_interface(dev, raw):
    observed = rules.parse_readback(raw).get(dev) or {}
    root = observed.get('root')
    if rules.root_owner(root) != 'own':
        return rules.InterfacePlan(dev)
    if root[0] == 'netem':
        return rules.InterfacePlan(dev, rules.Netem(round(root[2]), round(root[3]), root[4]))
    classes, default = [], None
    for minor, parameters in observed['classes'].items():
        if minor == rules.DEFAULT_MINOR and not observed['filters'].get(minor):
            default = rules.Netem(round(parameters[0]), round(parameters[1]), parameters[2])
            continue
        matches = observed['filters'].get(minor, set())
        dst = next((m.split('/')[0] for m in matches if m.endswith('/ffffffff at 16')), None)
        protocol = next((m.split('/')[0] for m in matches if m.endswith('/00ff0000 at 8')), None)
        if dst is None:
            raise RuntimeError(f'tc {dev}: existing class {minor:x} has no destination filter')
        rule = rules.ClassRule(minor, str(ipaddress.IPv4Address(int(dst, 16))),
            int(protocol, 16) >> 16 if protocol else None,
            rules.Netem(round(parameters[0]), round(parameters[1]), parameters[2]), '', '')
        if matches != rules.expected_matches(rule):
            raise RuntimeError(f'tc {dev}: unsupported existing filter on class {minor:x}')
        classes.append(rule)
    return rules.InterfacePlan(dev, classes=tuple(classes), default=default)


class ScenarioLatency:
    def __init__(self, context, store, run):
        self.context, self.store, self.run = context, store, run
        self.model, self.enabled = load_latency_model(context.bootstrap_commission.compiled)

    def plans(self, rows):
        positions = {r['ueId']: (r['position']['x'], r['position']['y']) for r in rows}
        inventory = {'items': self.context.kube_cache.list('Pod')}
        city = SimpleNamespace(compiled=serving_topology(self.context), bindings=self.context.bootstrap_commission.bindings)
        registry = getattr(self.context, 'upf_slots', None)
        topo = build_topology(city, inventory, positions, registry.deployed_ids() if isinstance(registry, UpfSlots) else ())
        selected = {r['ueId']: r for r in rows}
        ues = tuple(replace(u, serving_upf_id=selected[u.ue_id]['upfId']) for u in topo.ues if u.ue_id in selected)
        cells = {u.serving_gnb_id for u in ues}
        upfs = {u.serving_upf_id for u in ues}
        sites = self.context.bootstrap_commission.compiled['city'].get('sites') or {}
        central = self.context.bootstrap_commission.compiled['bootstrap']['centralSiteId']
        apps = []
        for r in rows:
            site = r.get('applicationSite') or central
            apps.append(rules.AppNode(r['demandId'], r['ueId'], r.get('address') if r.get('applicationReady') else None,
                                      site, tuple(sites[site]['position']) if 'position' in (sites.get(site) or {}) else None))
        scoped = rules.Topology(ues, tuple(g for g in topo.gnbs if g.gnb_id in cells),
                                tuple(u for u in topo.upfs if u.upf_id in upfs), tuple(apps))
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

    async def reconcile(self, targets):
        async def interface(target):
            pod, dev = target['pod'], target['dev']
            asked = time.monotonic()
            async with self.context.resource_locks.hold(f'iface:{pod}:{dev}'):
                if time.monotonic() - asked >= 2:
                    LOG.info('tc interface lock waited %.1fs [round=%s pod=%s dev=%s]', time.monotonic() - asked, self.run, pod, dev)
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
                async def read():
                    waited = time.monotonic()
                    async with tc_lane():
                        if time.monotonic() - waited >= 2:
                            LOG.info('tc lane waited %.1fs [round=%s pod=%s dev=%s]', time.monotonic() - waited, self.run, pod, dev)
                        return await retry_timeouts(
                            lambda limit: cache.client.run(*argv, rules.read_script(part), timeout=limit),
                            ACTION_TIMEOUTS, 'tc-read', f'round={self.run} pod={pod} dev={dev}')

                raw = await read()
                key = target['uid'] + '/' + dev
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
                if not used:
                    desired = original
                elif desired.classes and original.classes:
                    # Preserve baseline peers outside this run while the shared root is active.
                    merged = {rule.minor: rule for rule in (*original.classes, *desired.classes)}
                    desired = replace(desired, classes=tuple(merged.values()))
                part = replace(part, interfaces=(desired,))
                if not rules.compare(part, rules.parse_readback(raw))[0]:
                    attempts = []

                    async def apply(limit):
                        # The script converges on the plan, so a rerun is safe; after a timeout the first run may have
                        # finished remotely, so look again before applying.
                        if attempts:
                            seen = await cache.client.run(*argv, rules.read_script(part), timeout=limit)
                            if rules.compare(part, rules.parse_readback(seen))[0]:
                                return seen
                        attempts.append(limit)
                        return await cache.client.run(*argv, rules.apply_script(part), timeout=limit * 2)

                    async with tc_lane():
                        raw = await retry_timeouts(apply, ACTION_TIMEOUTS, 'tc-apply', f'round={self.run} pod={pod} dev={dev}')
                    synced, reason = rules.compare(part, rules.parse_readback(raw))
                    if not synced:
                        raise RuntimeError(f'tc {pod}/{dev}: {reason}')
        results = await asyncio.gather(*(interface(t) for t in targets), return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException):
                raise result
