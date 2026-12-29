"""Recompute each shared interface from the run's persisted participating UEs."""
import asyncio
import contextlib
import ipaddress
import time
from datetime import datetime, timezone
from types import SimpleNamespace

from dataclasses import replace

from backend.onprem.orchestration.observations.data_plane import record_flows
from backend.onprem.runtime.resources.kube_cache import KubectlError, failure_category
from backend.onprem.runtime.traffic.flow_state import status_command
from backend.onprem.runtime.ue import latency_rules as rules
from backend.onprem.runtime.ue.latency_model import load_latency_model
from backend.onprem.runtime.ue.latency_reconcile import build_topology

# At most this many tc kubectl commands (read or apply) run at once. A reconcile touches the gNB, UPF and UE Pods' interfaces
# together; at full width it held 5 of the 6 shared kubectl slots for about a minute and the UEs' sampling reads queued
# behind it (and the burst of execs slowed the host so they timed out).
TC_LANE_WIDTH = 2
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
    return rules.InterfacePlan(dev, classes=tuple(classes), default=default)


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


# Local policy: bound concurrent tc reads (one per Pod) across UEs. A queued read still needs fresh readback.


async def stream_read(client, streams, key, devs, status, timeout):
    """One fresh readback per request over a resident exec; the caller serialises each key.

    Any failed or partial reply discards the channel, so a late frame is never read as a new one.
    An exec that ended reports its own exit, so a failed tc command is never taken for a dropped link.
    """
    try:
        async with asyncio.timeout(timeout):
            if key not in streams:
                pod, _, container, _ = key
                body = '(set -u\nset -- $devs\n' + rules.READBACK + ') || exit 1\nprintf \'\\0\''
                if status:
                    body += f"\n{status} </dev/null 2>/dev/null\nprintf '\\0'"  # Never eat the next request.
                channel = contextlib.AsyncExitStack()
                proc = await channel.enter_async_context(client.process(
                    'exec', '-i', pod, '-c', container, '--', 'sh', '-c',
                    f'while IFS= read -r devs; do\n{body}\ndone', stdin=asyncio.subprocess.PIPE))
                streams[key] = channel, proc
            proc = streams[key][1]
            try:
                proc.stdin.write((' '.join(devs) + '\n').encode())
                await proc.stdin.drain()
                frames = [await proc.stdout.readuntil(b'\0') for _ in range(2 if status else 1)]
            except (ConnectionError, asyncio.IncompleteReadError):
                stderr = await proc.stderr.read()
                await proc.wait()
                client.check(proc, stderr)  # Raises with kubectl's own reason on a non-zero exit.
                raise KubectlError('unexpected EOF on kubectl exec stream') from None
            return b''.join(frames)[:-1].decode()
    except BaseException as error:  # Includes cancellation: a half-read frame must not survive.
        entry = streams.pop(key, None)
        if entry:
            await entry[0].aclose()
        if isinstance(error, TimeoutError):
            raise KubectlError(f'kubectl exec timed out after {timeout:g}s') from None
        raise


class ScenarioLatency:
    def __init__(self, context, store, run):
        self.context, self.store, self.run = context, store, run
        self.model, self.enabled = load_latency_model(context.bootstrap_commission.compiled)

    def plans(self, rows, inventory=None):
        positions = {r['ueId']: (r['position']['x'], r['position']['y']) for r in rows}
        if inventory is None:
            inventory = {'items': self.context.kube_cache.list('Pod')}
        city = SimpleNamespace(compiled=self.context.bootstrap_commission.compiled, bindings=self.context.bootstrap_commission.bindings)
        registry = getattr(self.context, 'upf_slots', None)
        topo = build_topology(city, inventory, positions, registry.deployed_ids() if registry else ())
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
        async def pod_interfaces(pod, uid, container, role, devs):
            requested = time.monotonic()
            # One lock per Pod: waiters reuse the holder's readback instead of queuing their own exec.
            async with self.context.resource_locks.hold(f'iface:{pod}'):
                stale = []
                for dev in devs:
                    if checked is not None and uid + '/' + dev in checked:
                        at, verified = checked[uid + '/' + dev]
                        if verified is True and time.monotonic() - at < 15:
                            continue
                        # A shared UPF read can have 20 waiters. All requests already in
                        # flight at failure must fail closed together, not retry serially.
                        if verified is not True and requested <= at:
                            # Share only a category, without retaining stderr or a traceback.
                            if verified == 'timeout':
                                raise KubectlError('Concurrent latency read timed out')
                            if verified == 'connection':
                                raise KubectlError('Concurrent latency read failed: connection reset')
                            raise RuntimeError(f'Concurrent latency read failed for {pod}/{dev}: {verified}')
                    stale.append(dev)
                if not stale:
                    return
                value = await asyncio.to_thread(self.store.current, self.run)
                rows = [r for r in value['startupReceipt']['demands'] if r.get('latencyTargets') and
                        not r.get('latencyReleased')]
                used = {t['dev'] for r in rows for t in r['latencyTargets'] if t['uid'] == uid}
                cache = self.context.kube_cache
                await cache.wait_for(lambda c: 'Pod' in c.synced, 10)
                if not cache.get('Pod', pod, uid=uid):
                    if used.intersection(stale):
                        raise RuntimeError(f'Latency Pod/{pod} disappeared')
                    return
                plans, _ = self.plans(rows)
                plan = plans.get(pod) or rules.clear_plan(pod, container, role)
                interfaces = {i.dev: i for i in plan.interfaces}
                part = replace(plan, interfaces=tuple(interfaces[dev] for dev in stale))
                argv = ('exec', pod, '-c', part.container, '--', 'sh', '-c')
                # While a run samples evidence, its UE status rides on this exec, NUL-framed after the
                # unchanged tc bytes. `exit 0`: a failed status read never fails the tc read.
                # Cold exec during startup and cleanup can take as long as the following tc write.
                # Keep the tighter deadline for recurring telemetry.
                timeout = 10 if checked is None else 5
                script, status_rows, status_call = rules.read_script(part), [], None
                direct = getattr(getattr(self.context, 'round_coordinator', None), 'direct', None)
                evidence = direct.evidence.get(self.run) if role == 'ue' and direct else None
                if evidence is not None:
                    status_rows = [r for r in value['startupReceipt']['demands']
                                   if r.get('podName') == pod and r.get('podUid') == uid]
                if status_rows:
                    command, seconds = status_command(self.context)
                    status_call = ' '.join(command)
                    script += f"printf '\\0'\n{status_call} 2>/dev/null\nexit 0\n"
                    timeout += seconds
                try:
                    async with tc_lane():
                        observed = time.time()
                        streams = getattr(direct, 'tc_streams', None)
                        if checked is None or streams is None:
                            reply = await cache.client.run(*argv, script, timeout=timeout)
                        else:  # Periodic monitor reads reuse one exec instead of spawning kubectl each time.
                            reply = await stream_read(cache.client, streams, (pod, uid, part.container, status_call),
                                                      [i.dev for i in part.interfaces], status_call, timeout)
                        output, _, status = reply.partition('\0')
                    if status_rows:
                        record_flows(self.context, evidence, status_rows, observed, status)
                    raws = rules.split_readback(output)
                    if not raws.keys() >= set(stale):
                        raise RuntimeError(f'tc {pod}: incomplete readback')
                except (RuntimeError, TimeoutError, OSError) as error:
                    if checked is not None:
                        for dev in stale:
                            checked[uid + '/' + dev] = (time.monotonic(), failure_category(error))
                    raise

                async def interface(desired):
                    dev, key = desired.dev, uid + '/' + desired.dev
                    raw = raws[dev]
                    baseline = value.get('initialInterfaces', {}).get(key)
                    if baseline is None:
                        if dev not in used:
                            return
                        baseline = raw
                        await asyncio.to_thread(self.store.update, self.run, interfaceBaseline=(key, raw))
                    if dev not in used and raw == baseline:
                        return
                    original = original_interface(dev, baseline)
                    if dev in used and desired.mode == 'clear':
                        raise RuntimeError(f'Missing active latency plan for {pod}/{dev}')
                    if dev not in used:
                        desired = original
                    elif desired.classes and original.classes:
                        # Preserve baseline peers outside this run while the shared root is active.
                        merged = {rule.minor: rule for rule in (*original.classes, *desired.classes)}
                        desired = replace(desired, classes=tuple(merged.values()))
                    one = replace(part, interfaces=(desired,))
                    if not rules.compare(one, rules.parse_readback(raw))[0]:
                        async with tc_lane():
                            raw = await cache.client.run(*argv, rules.apply_script(one), timeout=10)
                        synced, reason = rules.compare(one, rules.parse_readback(raw))
                        if not synced:
                            raise RuntimeError(f'tc {pod}/{dev}: {reason}')
                    if checked is not None:
                        checked[key] = (time.monotonic(), True)

                # Writes stay per device and concurrent, so the Pod lock is not held for their sum.
                await raise_first(interface(i) for i in part.interfaces)

        async def raise_first(operations):
            # Let every sibling finish before the caller releases its lock or reports failure.
            for result in await asyncio.gather(*operations, return_exceptions=True):
                if isinstance(result, BaseException):
                    raise result

        groups = {}
        for t in targets:
            groups.setdefault((t['pod'], t['uid'], t['container'], t['role']), {})[t['dev']] = None
        await raise_first(pod_interfaces(*group, tuple(devs)) for group, devs in groups.items())
