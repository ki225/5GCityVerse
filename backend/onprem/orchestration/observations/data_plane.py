"""Local decision evidence. Interface counters cover a whole Pod, never an individual flow."""
import asyncio
import contextlib
import json
import logging
import shlex
import time

from backend.onprem.core.struct_digest import digest
from backend.onprem.core.time_codec import COMMISSION_MAX_AGE_SECONDS, FUTURE_SKEW_SECONDS, seconds
from backend.onprem.domain.intents.quality_targets import RTT_METRIC, LOSS_METRIC, RATE_METRIC
from backend.onprem.runtime.resources.bootstrap_workloads import ready_pod
from backend.onprem.runtime.traffic.flow_state import flow_state, status_command
from backend.onprem.runtime.resources.upf_control import SmfUpfClient


# Local policy: refresh before expiry, accounting for the next background pass.
EVIDENCE_INTERVAL_SECONDS = 10
UE_REFRESH_SECONDS = 15
# Local policy: at most one SMF view read per active UPF in this period (10 s passes make it about 20 s).
SMF_REFRESH_SECONDS = 15

# Local policy thresholds over the ~1 s sampling window, not 3GPP.
HOST_STALL_RATIO = 0.2
HOST_BUSY_RATIO = 0.9
# Local states of a UPF's N4 control that block a route trial away from it.
N4_FAULTS = ('suspect', 'association_lost', 'recovering')

# Keep gNB reads lightweight. The existing evidence container has only 64 MiB.
# /proc/stat and PSI are node-wide, not this sidecar's or the UPF's cgroup. PSI may be disabled.
# Shell builtins only, so reading them spawns no process; only the UPF read defines a non-empty body.
_HOST_CPU = r"""
host_cpu() {
  if read -r line 2>/dev/null </proc/stat; then printf '%s\n' "$line"; fi
  while read -r line; do printf '%s\n' "$line"; done 2>/dev/null </proc/pressure/cpu || true
}
"""
_NO_HOST_CPU = """
host_cpu() { :; }
"""
_READ = r"""
set -e
date +%s.%N
cat /proc/net/dev
host_cpu
sleep 1
printf '\0'
date +%s.%N
cat /proc/net/dev
host_cpu
printf '\0'
"""
# Resident gNB sampler: one window per request line. The status test keeps `set -e` effective in the subshell.
_LOOP = 'while IFS= read -r _; do\n(' + _READ + ')\n[ $? -eq 0 ] || exit 1\ndone'
# UPF only: runs the shell window above between two read-only rtnetlink dumps (the image has no tc).
# Counts drops of a tc police action on n3/n6 egress: a configured limiter discarding packets, which is
# NOT evidence that the UPF (CPU, gtp5g) is saturated. Anything unproven is omitted (local rules).
_UPF = r"""
import json, socket, struct, subprocess, sys, time, urllib.request

EGRESS = 0xfffffff3  # TC_H_MAKE(TC_H_CLSACT, TC_H_MIN_EGRESS)
# classifier: (action attribute, legacy police attribute, volatile attributes)
KINDS = {b'matchall\0': (2, None, (4, 5)), b'u32\0': (7, 6, (9, 10)),
         b'flower\0': (3, None, ()), b'basic\0': (3, 4, (5, 6))}

def attrs(data):
    found = {}
    while data:
        size, kind = struct.unpack_from('=HH', data)
        if not 4 <= size <= len(data):
            raise ValueError
        found[kind & 0x3fff] = data[4:size]
        data = data[(size + 3) & ~3:]
    return found

def dump(index):
    with socket.socket(socket.AF_NETLINK, socket.SOCK_RAW, 0) as link:  # NETLINK_ROUTE
        link.bind((0, 0))
        port, found, until = link.getsockname()[0], [], time.monotonic() + .25
        # RTM_GETTFILTER, NLM_F_REQUEST | NLM_F_DUMP; nlmsghdr then tcmsg.
        link.sendto(struct.pack('=IHHIIBxxxiIII', 36, 46, 0x301, 1, 0, 0, index, 0, EGRESS, 0), (0, 0))
        while len(found) <= 64:
            link.settimeout(max(.001, until - time.monotonic()))
            data, _, flags, sender = link.recvmsg(65536)
            if flags & socket.MSG_TRUNC or sender[0] or not data or time.monotonic() > until:
                raise ValueError
            while data:
                size, kind, flags, seq, pid = struct.unpack_from('=IHHII', data)
                if not 16 <= size <= len(data) or seq != 1 or pid != port or flags & 0x10:  # DUMP_INTR
                    raise ValueError
                if kind == 3 and struct.unpack_from('=i', data, 16)[0] == 0:  # NLMSG_DONE
                    return found
                if kind != 44:  # RTM_NEWTFILTER; NLMSG_ERROR and anything else reject.
                    raise ValueError
                found.append(data[16:size])
                data = data[(size + 3) & ~3:]
        raise ValueError

def ipv4_ceiling(messages, info, top, actions, settings):
    # Linux UAPI pkt_cls.h tc_police and pkt_sched.h tc_ratespec (bytes/s).
    # Only a single chain-0, software matchall/drop policer covers all IPv4 egress.
    if (top[1] != b'matchall\0' or socket.ntohs(info & 65535) != 0x0800
            or top.get(11, bytes(4)) != bytes(4) or len(actions) != 1
            or sum(2 in attrs(msg[20:]) for msg in messages) != 1
            or settings.keys() - {1, 5, 8} or settings.get(5, bytes(4)) != bytes(4)):
        return None
    options = attrs(top[2])
    if options.keys() - {2, 3, 4, 5} or options.get(3, bytes(4)) not in (bytes(4), struct.pack('=I', 8)):
        return None
    if len(settings[1]) != 56 or (8 in settings and len(settings[8]) != 8):
        return None
    action, rate = struct.unpack_from('=4xi20xI', settings[1])
    if 8 in settings:
        rate, = struct.unpack('=Q', settings[8])
    return rate * 8 if action == 2 and rate else None

def police(index):
    found = []
    messages = dump(index)
    if not messages:
        return ()  # A successful empty dump, distinct from unsupported or ambiguous filters.
    for message in messages:
        _, seen, handle, parent, info = struct.unpack_from('=BxxxiIII', message)
        if seen != index or parent != EGRESS:
            raise ValueError
        top = attrs(message[20:])
        slot, legacy, volatile = KINDS[top[1]]
        options = attrs(top.get(2, b''))
        if legacy in options:
            raise ValueError
        match = sorted((k, v) for k, v in options.items() if k != slot and k not in volatile)
        actions = attrs(options.get(slot, b''))
        for order, action in actions.items():
            action = attrs(action)
            if action[1] != b'police\0':
                continue
            settings, stats = attrs(action[2]), attrs(action[4])
            age = struct.unpack_from('=Q', settings.pop(6))[0]  # TCA_POLICE_TM.install, USER_HZ ago
            settings.pop(7, None)
            settings[1]  # TCA_POLICE_TBF holds the action index; it must be present.
            # gnet_stats_queue.drops; TCA_STATS_PKT64 supersedes the 32-bit gnet_stats_basic.packets.
            drops = struct.unpack_from('=5I', stats[3])[2]
            packets = struct.unpack_from('=Q', stats[8])[0] if 8 in stats else struct.unpack_from('=QI', stats[1])[1]
            binding = index, handle, info, top.get(11), top[1], match, order, sorted(settings.items())
            ceiling = ipv4_ceiling(messages, info, top, actions, settings)
            found.append((binding, age, drops, packets, ceiling))
    # Several actions may see the same packet, so a sum would be a guess.
    return found[0] if len(found) == 1 else None

def sample():
    found = {}
    for name in ('n3', 'n6'):
        try:
            index = socket.if_nametoindex(name)
            began = time.monotonic()
            found[name] = police(index), began, time.monotonic()
        except Exception:
            pass
    return found

def emit():
    first = sample()
    window = subprocess.run(['sh', '-c', sys.argv[1]], stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, check=True).stdout
    last, result = sample(), {}
    for name in first.keys() & last.keys():
        (old, _, read), (new, began, _) = first[name], last[name]
        if old == new == ():
            result[name] = dict(egressFilterAbsent=True)
            continue
        if not old or not new or old[0] != new[0]:
            continue
        # A recreated action is younger than the gap between reads; a surviving one has aged by at least it.
        if old[1] <= 4 or new[1] < old[1] + (began - read) * 100 - 2:
            continue
        drops, packets = new[2] - old[2], new[3] - old[3]
        if 0 <= drops <= packets:
            result[name] = dict(policeDrops=drops, policePackets=packets)
            if new[4] and old[4] == new[4]:
                result[name]['ipv4EgressCeilingBps'] = new[4]
    sys.stdout.buffer.write(window + json.dumps(result).encode() + b'\0')
    try:
        with urllib.request.urlopen('http://127.0.0.1:9081/v1/upf-state', timeout=2) as response:
            sys.stdout.buffer.write(response.read())
    except OSError:
        pass

if sys.argv[2:]:  # Resident: one reply per request line, the last frame NUL-terminated too.
    while sys.stdin.buffer.readline():
        emit()
        sys.stdout.buffer.write(b'\0')
        sys.stdout.buffer.flush()
else:
    emit()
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
        row = result[name] = dict(zip(_FIELDS, counts, strict=True))
        row.update(rxBps=round(row['rxBytes'] * 8 / elapsed), txBps=round(row['txBytes'] * 8 / elapsed))
    return dict(status='observed', scope='pod', source='proc-net-dev', observedAt=reading['observedAt'],
                seconds=round(elapsed, 3), interfaces=result)


def _host(first, last, elapsed):
    """Node CPU over the interface window; a counter that is absent stays absent, never zero."""
    def parse(frame):
        found = {}
        for fields in map(str.split, frame.splitlines()):
            if fields[:1] == ['cpu'] and len(fields) >= 9:
                found['cpu'] = [int(v) for v in fields[1:9]]
            elif fields[:1] == ['some']:
                found['stallUs'] = int(fields[-1].removeprefix('total='))
        return found

    before, after, view = parse(first), parse(last), {}
    if 'cpu' in before and 'cpu' in after:
        ticks = [max(0, b - a) for a, b in zip(before['cpu'], after['cpu'])]  # iowait may step back.
        total = sum(ticks)
        if total:
            view.update(cpuBusyRatio=round(1 - (ticks[3] + ticks[4]) / total, 3),
                        softirqRatio=round(ticks[6] / total, 3), stealRatio=round(ticks[7] / total, 3))
    if 'stallUs' in before and 'stallUs' in after and after['stallUs'] >= before['stallUs']:
        view['cpuStallRatio'] = round(min(1, (after['stallUs'] - before['stallUs']) / 1e6 / elapsed), 3)
    return dict(view, status='observed' if view else 'unknown', scope='host', source='proc-stat-psi')


def _add_police(interfaces, frames):
    """Optional egress limiter deltas; a bad frame leaves the interface counters untouched."""
    try:
        found, = map(json.loads, frames)
        for name, row in interfaces.items():
            if found.get(name, {}).get('egressFilterAbsent') is True and len(found[name]) == 1:
                row['egressFilterAbsent'] = True
                continue
            counts = {k: found.get(name, {}).get(k) for k in ('policeDrops', 'policePackets')}
            if (all(type(n) is int and n >= 0 for n in counts.values())
                    and counts['policeDrops'] <= counts['policePackets']):
                row.update(counts)
                limit = found[name].get('ipv4EgressCeilingBps')
                if type(limit) is int and 0 < limit <= 2**53 - 1:
                    row['ipv4EgressCeilingBps'] = limit
    except (ValueError, TypeError, AttributeError):
        pass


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
    qers = [q for q in snapshot['qers'] if q['pfcpSeid'] == seid
            and type(q.get('qfi')) is int and 1 <= q['qfi'] <= 63 and q['pdrIds']
            and all((seid, p, q['id']) in refs for p in q['pdrIds'])]
    qfis = sorted({q['qfi'] for q in qers})
    if qfis:
        qos = snapshot.get('qosObservation') or {}
        # Configured MBR/GBR (TS 29.244 §8.2.8, §8.2.9), not measured rates; gtp5g dumps no QER packet counters.
        rates = [dict(qerId=q['id'], qfi=q['qfi'], mbrKbps=q.get('mbrKbps'), gbrKbps=q.get('gbrKbps'))
                 for q in sorted(qers, key=lambda q: (q['qfi'], q['id']))]
        return dict(source='upf-kernel', observedAt=stamp, installedQfis=qfis, qerRates=rates,
                    qosEnabled=qos.get('enabled') if qos.get('available') and qos.get('epoch') == snapshot['epoch'] else None)


async def close_streams(cache, keep=()):
    """Close the resident sampling execs of one evidence cache, except those still in `keep`."""
    streams = cache.get('streams', {})
    await asyncio.gather(*(streams.pop(k)[0].aclose() for k in list(streams) if k not in keep))


async def _request(client, streams, key, args, count, timeout):
    """One request, `count` NUL-framed replies, over a resident exec.

    Any failure or cancellation discards the channel, so a late frame is never read as a new one.
    """
    try:
        async with asyncio.timeout(timeout):
            if key not in streams:
                channel = contextlib.AsyncExitStack()
                proc = await channel.enter_async_context(client.process(*args, stdin=asyncio.subprocess.PIPE))
                streams[key] = channel, proc
            proc = streams[key][1]
            proc.stdin.write(b'\n')
            await proc.stdin.drain()
            return [(await proc.stdout.readuntil(b'\0'))[:-1].decode() for _ in range(count)]
    except BaseException:
        entry = streams.pop(key, None)
        if entry:
            await entry[0].aclose()
        raise


async def _segment(cache, kind, key, streams):
    """One window read over a resident exec that the caller owns in `streams`."""
    interfaces = ('n3', 'n6') if kind == 'upf' else ('n3',)
    label = 'app.kubernetes.io/name' if kind == 'upf' else 'cityverse.io/cell-id'
    try:
        pod, = cache.list('Pod', {'cityverse.io/component': kind, label: key})
        name, uid = pod['metadata']['name'], pod['metadata']['uid']
        if not ready_pod(cache, 'Pod', name, uid):
            raise ValueError
        command = (('python', '-c', _UPF, _HOST_CPU + _READ) if kind == 'upf'
                   else ('sh', '-c', _NO_HOST_CPU + _LOOP))
        resident = ('resident',) if kind == 'upf' else ()
        frames = await _request(cache.client, streams, (kind, name, uid),
                                ('exec', '-i', name, '-c', kind + '-evidence', '--', *command, *resident),
                                4 if kind == 'upf' else 2, 6)
        if kind != 'upf':
            frames.append('')  # No kernel frame.
        first, last, *police, kernel = frames
        opened, before = _counters(first, interfaces)
        closed, after = _counters(last, interfaces)
        data = dict(start=before, end=after, seconds=closed-opened, observedAt=closed)
        if 'Pod' not in cache.synced or 'Pod' in cache.errors or not ready_pod(cache, 'Pod', name, uid):
            raise ValueError
        try:
            rules = json.loads(kernel) if kernel else {}
        except ValueError:
            rules = {}
        view = _delta(data, interfaces)
        if kind == 'upf':
            view['host'] = _host(first, last, data['seconds'])
            _add_police(view['interfaces'], police)
        return view, rules if isinstance(rules, dict) else {}, (name, uid)
    except (OSError, EOFError, asyncio.LimitOverrunError, RuntimeError, ValueError, TypeError, KeyError,
            IndexError, TimeoutError):
        return dict(status='unknown'), {}, None


def _signals(demand, targets, segments):
    sample = demand.get('latestInterval') or {}
    hints = []
    for kind, key in (('upf', 'upfId'), ('gnb', 'actualGnbId')):
        interfaces = segments[kind].get(demand.get(key), {}).get('interfaces', {})
        if any(i['rxDrops'] or i['txDrops'] for i in interfaces.values()):
            hints.append(kind + '_interface_drops')
        if any(i.get('policeDrops') for i in interfaces.values()):
            hints.append(kind + '_egress_limited')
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


def _bottleneck(signals, upf, gnb):
    """Local heuristic, not 3GPP: co-occurrence in one window, not proof of cause."""
    signals = [s for s in signals if not s.startswith('upf_n4_')]  # Control state locates no user-plane loss.
    if 'insufficient_evidence' in signals:
        return None
    host = upf.get('host') or {}
    found = []
    if (host.get('cpuStallRatio', 0) >= HOST_STALL_RATIO
            or host.get('cpuBusyRatio', 0) >= HOST_BUSY_RATIO):
        found.append('host_contention')
    if 'upf_egress_limited' in signals:
        found.append('upf_egress_limited')
    if any(s.endswith(('_interface_drops', '_interface_errors')) for s in signals):
        found.append('interface_stress')
    if found:
        kind = '+'.join(found)
    elif not signals:
        return None
    else:
        # Unread evidence cannot rule a location out.
        complete = host.get('status') == 'observed' and gnb.get('status') == 'observed'
        kind = 'unlocalized_path' if complete else 'insufficient_evidence'
    return dict({k: host[k] for k in ('cpuStallRatio', 'cpuBusyRatio') if k in host},
                classification=kind, basis='local-heuristic')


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


def _upf_uid(kube, key):
    pods = kube.list('Pod', {'cityverse.io/component': 'upf', 'app.kubernetes.io/name': key})
    if len(pods) != 1 or pods[0]['metadata'].get('deletionTimestamp'):
        return None
    return pods[0]['metadata']['uid']


def _n4_health(prior, epoch, at, associated):
    """Classify the SMF's N4 association flag (TS 29.244 §6.2.6) over consecutive reads.

    Local thresholds, not 3GPP: heartbeats (TS 29.244 §6.2.2) are not observed here, and a restored
    association does not prove that traffic is restored.
    """
    if not (prior and prior['epoch'] == epoch and 0 <= at - prior['at'] <= COMMISSION_MAX_AGE_SECONDS):
        prior = None
    elif at - prior['at'] < SMF_REFRESH_SECONDS:  # An extra early read neither advances nor resets the series.
        if prior['associated'] == associated:
            return prior
        return dict(prior, at=at, associated=associated, streak=1,
                    health=('suspect' if not associated else 'recovering' if prior['lost'] else 'associated'))
    streak = prior['streak'] + 1 if prior and prior['associated'] == associated else 1
    lost = bool(prior and prior['lost'])
    if not associated:
        health, lost = ('association_lost', True) if streak >= 2 else ('suspect', lost)
    elif lost and streak < 2:
        health = 'recovering'
    else:
        health, lost = 'associated', False
    return dict(epoch=epoch, at=at, associated=associated, streak=streak, lost=lost, health=health)


async def _smf_view(context, cache, key, *, force=False):
    """The SMF's session count and N4 state of one UPF; SUPIs never leave this function.

    `force` skips the read budget once, for a caller that has just changed a session binding.
    """
    entry = cache.setdefault(key, {})
    at = time.time()
    if not force and 0 <= at - entry.get('triedAt', 0) < SMF_REFRESH_SECONDS:
        return
    entry['triedAt'] = at  # Claimed before the await, so concurrent samplers do not repeat the read.
    uid, state = None, dict(reason='read_failed')
    epoch = n4 = None
    try:
        uid = _upf_uid(context.kube_cache, key)
        smf = context.city_observation_configuration.sessions
        if key not in smf['targets']:
            state = dict(reason='not_configured')
        else:
            client = SmfUpfClient(smf['smfOrigin'], timeout=min(smf['requestTimeoutSeconds'], 5))
            view = await asyncio.to_thread(client.upf_view, key)  # Rejects another target's view.
            # TS 29.244 §6.2.6: N4 association. The count is the SMF's list, not a capacity measure.
            state = dict(reason=None if view['complete'] else 'census_incomplete',
                         sessionCount=len({(s['supi'], s['sessionId']) for s in view['sessions']})
                         if view['complete'] else None,
                         registered=view['registered'], pfcpAssociated=view['pfcp_associated'],
                         accepting=view['accepting'], servicesComplete=view.get('services_complete'),
                         n4Health='unknown', n4Samples=0)
            # Both boot epochs are the SMF process's, so they survive a lost association.
            if (uid and view['complete'] and view['registered']
                    and view.get('boot_epoch') and view.get('smf_boot_epoch')):
                n4 = _n4_health(entry.get('n4'), (uid, view['smf_boot_epoch'], view['boot_epoch']),
                                at, view['pfcp_associated'])
                state.update(n4Health=n4['health'], n4Samples=n4['streak'])
            # Local retirement evidence. Two independent reads of the same UPF and SMF
            # incarnation are required. Even one inconclusive inventory breaks the series.
            if (entry['triedAt'] == at and uid and state['sessionCount'] == 0
                    and view['registered'] and view['pfcp_associated']
                    and view.get('boot_epoch') and view.get('smf_boot_epoch')
                    and all(view.get(k) == [] for k in (
                        'inflight_session_keys', 'active_session_keys', 'active_pfcp_seids'))):
                epoch = uid, view['smf_boot_epoch'], view['boot_epoch']
                prior = entry.get('sample')
                if not (prior and entry.get('idleEpoch') == epoch
                        and SMF_REFRESH_SECONDS <= at - prior[0] <= COMMISSION_MAX_AGE_SECONDS):
                    entry['idleSince'] = at
                state['idleObservedSeconds'] = round(at - entry['idleSince'], 3)
    except Exception:  # Recorded as unknown; a failure must not cancel the other samplers.
        pass
    if entry['triedAt'] != at:  # A newer read was claimed meanwhile; never overwrite it with an older one.
        return
    entry['idleEpoch'] = epoch
    entry['n4'] = n4  # An inconclusive read breaks the series.
    entry['sample'] = at, uid, state


def _cached_smf_view(kube, entry, key, now):
    unknown = dict(status='unknown', source='native-smf', n4Health='unknown', n4Samples=0)
    if not entry or 'sample' not in entry:
        return dict(unknown, reason='no_sample', **_UNSAMPLED)
    at, uid, state = entry['sample']
    age = _age(at, now)
    if 'registered' not in state:
        return dict(unknown, reason=state['reason'], **age)
    if not _watched(kube):
        reason = 'pod_watch_unavailable'
    elif age['freshness'] != 'fresh':
        reason = 'stale'
    else:
        reason = None if uid and _upf_uid(kube, key) == uid else 'pod_changed'
    return dict(unknown, reason=reason, **age) if reason else dict(unknown, status='observed', **state, **age)


async def collect_core(context, rows, cache):
    """One shared Prometheus sample per negotiation round pass, never per model/tool call."""
    from backend.onprem.runtime.observability.core_reads import (
        PrometheusReads, core_observations, link_loads, prometheus_url)
    from backend.onprem.runtime.ue.access_options import tc_context

    if not rows:
        cache.pop("core", None)
        return
    at = time.time()
    if at - cache.get("coreAttempt", 0) < EVIDENCE_INTERVAL_SECONDS:
        return
    cache["coreAttempt"] = at
    try:
        url = await prometheus_url(context)
        if not url:
            return
        reads = PrometheusReads(url)
        commission = context.bootstrap_commission
        demands = {r["demandId"]: r for r in rows}
        subjects, peers, delays = tc_context(commission.compiled, getattr(commission, "bindings", ()), demands)
        async with asyncio.TaskGroup() as group:
            observed = group.create_task(core_observations(context, demands, reads=reads))
            if subjects:
                links = group.create_task(link_loads(reads, subjects, peers=peers, delays=delays))
        core, usage = observed.result()
        if "error" in core:
            core["error"] = "core_readings_unavailable"
        if "partialErrors" in core:
            core["partialErrors"] = sorted(core["partialErrors"])
        if (core.get("controlPlane") or {}).get("error"):
            core["controlPlane"] = {"available": False}
        cache["core"] = (at, {k: _binding(r) for k, r in demands.items()}, core, usage,
                         links.result() if subjects else {})
    except Exception as error:
        logging.getLogger(__name__).warning("Core sampling failed: %s", type(error).__name__)


def cached_core(context, snapshot):
    """Discard Prometheus values when an observed session changed or the snapshot expired."""
    import copy
    entry = getattr(context.round_coordinator.direct, "evidence", {}).get(snapshot["roundId"], {}).get("core")
    if entry:
        at, bindings, core, usage, links = entry
        age = _age(at, time.time())
        rows = {r["demandId"]: r for r in snapshot["startupReceipt"]["demands"]}
        if age["freshness"] == "fresh" and all(k in rows and _binding(rows[k]) == v for k, v in bindings.items()):
            return dict(copy.deepcopy(core), **age), usage, links
    return dict(available=False), {}, {}


async def collect(context, rows, cache, limit):
    """One background sampling pass; `cache` keeps only parsed views, never raw kernel state.

    `cache['streams']` holds the resident execs across passes; the caller ends them with `close_streams`.
    """
    kube = context.kube_cache
    if not _watched(kube):
        await close_streams(cache)
        return
    streams = cache.setdefault('streams', {})

    async def segment(kind, field, key):
        async with limit:
            at = time.time()
            view, kernel, pod = await _segment(kube, kind, key, streams)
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
            # The latency verifier already carries this read. Never queue a second
            # exec behind it or stall other Pods waiting for an interface lock.
            if monitored and context.resource_locks.locked(f'iface:{name}'):
                return
            if not kube.get('Pod', name, uid=group_rows[0]['podUid']):
                return
            try:
                argv, timeout = status_command(context)
                loop = f'while IFS= read -r _; do\n{shlex.join(argv)} </dev/null 2>/dev/null || exit 1\nprintf \'\\0\'\ndone'
                uid = group_rows[0]['podUid']
                raw, = await _request(kube.client, streams, ('ue', name, uid),
                                      ('exec', '-i', name, '-c', 'ue', '--', 'sh', '-c', loop), 1, timeout)
            except Exception:  # Recorded as unknown; the error text may hold identities.
                pass
        record_flows(context, cache, group_rows, at, raw)

    pods = {}
    for row in rows:
        pods.setdefault((row.get('podName'), row.get('podUid')), []).append(row)

    # A channel stays only while its Pod instance is still a target of this pass.
    live = {(kind, p['metadata']['name'], p['metadata']['uid'])
            for kind, field, label in (('upf', 'upfId', 'app.kubernetes.io/name'),
                                       ('gnb', 'actualGnbId', 'cityverse.io/cell-id'))
            for key in {r.get(field) for r in rows} - {None}
            for p in kube.list('Pod', {'cityverse.io/component': kind, label: key})}
    live.update(('ue', name, group_rows[0].get('podUid')) for (name, _), group_rows in pods.items()
                if any(r['state'] == 'traffic-active' for r in group_rows))
    await close_streams(cache, live)

    # The limit is FIFO, so creating the shared UPF/gNB reads first gives them priority.
    async with asyncio.TaskGroup() as group:
        for kind, field in (('upf', 'upfId'), ('gnb', 'actualGnbId')):
            for key in sorted({r.get(field) for r in rows} - {None}):
                group.create_task(segment(kind, field, key))
        # Also sample warm spares, once per serving SMF read period. Never exec into them.
        upfs = {r.get('upfId') for r in rows}
        if rows:
            upfs.update(p['metadata'].get('labels', {}).get('app.kubernetes.io/name')
                        for p in kube.list('Pod', {'cityverse.io/component': 'upf'})
                        if not p['metadata'].get('deletionTimestamp') and p.get('status', {}).get('phase') == 'Running')
        for key in upfs - {None}:
            group.create_task(_smf_view(context, cache.setdefault('smf', {}), key))
        for (name, _), group_rows in pods.items():
            if any(r['state'] == 'traffic-active' for r in group_rows):
                group.create_task(ue(name, group_rows))


async def collect_paths(context, cache, names, covered, limit):
    """One background pass for new-session choice; `covered` UPF windows are already read by a round sampler."""
    kube = context.kube_cache
    if not _watched(kube):
        await close_streams(cache)
        return
    wanted = set(names) - covered
    await close_streams(cache, {('upf', p['metadata']['name'], p['metadata']['uid']) for key in wanted
                                for p in kube.list('Pod', {'cityverse.io/component': 'upf',
                                                           'app.kubernetes.io/name': key})})

    async def segment(key):
        async with limit:
            at = time.time()
            view, _, pod = await _segment(kube, 'upf', key, cache['streams'])
        cache['upf'][key] = at, pod, view, {}

    async with asyncio.TaskGroup() as group:
        for key in wanted:
            group.create_task(segment(key))
        for key in names:
            group.create_task(_smf_view(context, cache['smf'], key))  # Shares the rounds' SMF read budget.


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


def pod_sample(pod, usage, now):
    """Local rule: a usage sample counts only if fresh and attributable to this Pod instance."""
    meta = pod['metadata']
    sample = usage.get(meta['name'])
    if not sample or _age(sample[0], now)['freshness'] != 'fresh':
        return None
    created = seconds(meta.get('creationTimestamp'), measurement=True)
    if created is not None and sample[0] < created:
        return None
    # Kubelet samples carry the Pod UID; metrics.k8s.io has none, so it needs the creation time.
    proven = sample[3] == meta.get('uid') if len(sample) > 3 else created is not None
    return sample if proven else None


def _upf_resources(kube, usage, key, now):
    """Whole-Pod usage already collected by metrics.collect_usage; no I/O here.

    Not the UPF process: gtp5g forwarding in kernel softirq may not be charged to the Pod.
    """
    unknown = dict(status='unknown', scope='pod', source='pod-metrics')
    if not _watched(kube):
        return dict(unknown, reason='pod_watch_unavailable')
    pods = kube.list('Pod', {'cityverse.io/component': 'upf', 'app.kubernetes.io/name': key})
    if len(pods) != 1 or pods[0]['metadata'].get('deletionTimestamp'):
        return dict(unknown, reason='pod_changed')
    sample = pod_sample(pods[0], usage, now)
    if not sample:
        return dict(unknown, reason='no_usable_sample')
    return dict(unknown, status='observed', cpuM=sample[1], memoryBytes=sample[2], **_age(sample[0], now))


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


def cached_segments(kube, cache, now, rows):
    return {
        kind: {key: _cached_segment(kube, cache[kind].get(key), now)
               for key in {r.get(field) for r in rows} - {None}}
        for kind, field in (('upf', 'upfId'), ('gnb', 'actualGnbId'))}


def closing_summary(context, rows, cache):
    """Local reporting: allow-listed last cached reads of a closing round; no I/O, unavailable stays null."""
    kube, now, cache = context.kube_cache, time.time(), cache or dict(ue={}, upf={})
    rows = [r for r in rows if r.get('upfId')]
    upfs, demands, segments = [], [], {}
    for key in sorted({r['upfId'] for r in rows}):
        segment = segments[key] = _cached_segment(kube, cache['upf'].get(key), now)
        usage = _upf_resources(kube, getattr(context, 'pod_usage', {}), key, now)
        seen, used = segment['status'] == 'observed', usage['status'] == 'observed'
        upfs.append(dict(
            upf=key, observedAt=segment['observedAt'] if seen else None, reason=segment.get('reason'),
            seconds=segment.get('seconds'), cpuM=usage.get('cpuM'), memoryBytes=usage.get('memoryBytes'),
            resourceAt=usage['observedAt'] if used else None, resourceReason=usage.get('reason'),
            interfaces=[dict(name=name, rxBps=i['rxBps'], txBps=i['txBps'], drops=i['rxDrops'] + i['txDrops'],
                             errors=i['rxErrors'] + i['txErrors'], policeDrops=i.get('policeDrops'),
                             ceilingBps=i.get('ipv4EgressCeilingBps'))
                        for name, i in segment['interfaces'].items()] if seen else []))
    for row in rows:
        demand, upf = row['demandId'], row['upfId']
        active = row if row['state'] == 'traffic-active' else None
        flows, age = _cached_flows(kube, cache['ue'].get(demand), active, now)
        session = row.get('pduSessionId')
        rules, installation = _cached_rules(cache['upf'].get(upf), segments[upf], active,
                                            bool(flows.get('sessionId')) and flows['sessionId'] == session, now)
        seen = flows['status'] == 'observed'
        # QFI (TS 23.501 §5.7.1): UE uplink packet counts are cumulative; installed QERs
        # (TS 29.244 §7.5.2.5) do not show which packets matched.
        demands.append(dict(
            demandId=demand, upf=upf, sessionId=int(session) if str(session).isdecimal() else None,
            flowAt=age['observedAt'] if seen else None, flowReason=flows.get('reason'),
            flows=[{k: f[k] for k in ('qfi', 'fiveQi', 'uplinkPackets')} for f in flows['flows']] if seen else [],
            rulesAt=rules['observedAt'] if rules else None, rulesReason=installation['reason'],
            installedQfis=rules['installedQfis'] if rules else []))
    return dict(capturedAt=now, upfs=upfs, demands=demands)


def spare_views(context, current):
    """These UPFs have no demand in this round. They may still be serving other sessions."""
    cache = context.round_coordinator.direct.evidence.get(current.get('roundId')) or {}
    serving = {r.get('upfId') for r in current['startupReceipt']['demands']}
    kube, now = context.kube_cache, time.time()
    return {key: _cached_smf_view(kube, entry, key, now) for key, entry in cache.get('smf', {}).items()
            if key not in serving and _upf_uid(kube, key)}


def enrich(context, current, state):
    """Cached evidence only: no I/O and no waiting. Missing, stale or rebound evidence stays unknown."""
    kube, now = context.kube_cache, time.time()
    cache = context.round_coordinator.direct.evidence.get(current.get('roundId')) or dict(ue={}, upf={}, gnb={})
    demands = state['demands']
    rows = {r['demandId']: r for r in current['startupReceipt']['demands'] if r['state'] == 'traffic-active'}
    segments = state['dataPlane'] = cached_segments(kube, cache, now, rows.values())
    segments['unassignedUpfs'] = spare_views(context, current)
    for key, segment in segments['upf'].items():
        segment['upfResources'] = _upf_resources(kube, getattr(context, 'pod_usage', {}), key, now)
        segment['smfView'] = _cached_smf_view(kube, cache.get('smf', {}).get(key), key, now)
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
        health = segments['upf'].get(upf, {}).get('smfView', {}).get('n4Health')
        if health in N4_FAULTS:  # SMF evidence, independent of how fresh the traffic measurement is.
            signals = sorted(signals + ['upf_n4_' + health])
        demand['dataPlane'] = dict(
            signals=signals, measurementSequence=(demand.get('latestInterval') or {}).get('sequence'),
            bottleneck=_bottleneck(signals, segments['upf'].get(upf, {}),
                                   segments['gnb'].get(demand.get('actualGnbId'), {})),
            ueFlow=dict(status=flows['status'], reason=flows.get('reason'), **age), installation=installation)
