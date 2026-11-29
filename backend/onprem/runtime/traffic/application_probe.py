"""Read lease-bound echo, RTT and loss evidence for an application probe."""
from __future__ import annotations
import asyncio
from collections import deque
from copy import deepcopy
import hashlib
import json
import math
import re
import time

from backend.onprem.domain.intents.policy_errors import PolicyBlocked

DEFINITION = 'udp-application-echo-roundtrip-v1'
PROFILE_FIELDS = {'port', 'count', 'intervalMs', 'responseTimeoutMs', 'lateGraceMs'}
# Retained sampler windows are bounded by packets, not only by window count.
MAX_RETAINED_PROBE_PACKETS = 12_000
MAX_RETAINED_PROBE_WINDOWS = 128
_BINDING = re.compile(r'[a-f0-9]{64}')


class _NullLock:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


_NO_LOCK = _NullLock()


def retained_probe_windows(count):
    return max(1, min(MAX_RETAINED_PROBE_WINDOWS, MAX_RETAINED_PROBE_PACKETS // count))


def valid_probe_binding(value):
    return type(value) is str and _BINDING.fullmatch(value) is not None


def validate_profile(profile, timeout=10):
    bounds = {'port': (1, 65535), 'count': (2, 1000), 'intervalMs': (5, 200),
              'responseTimeoutMs': (10, 1000), 'lateGraceMs': (0, 1000)}
    if (type(profile) is not dict or set(profile) != PROFILE_FIELDS
            or any(type(profile[k]) is not int or not lo <= profile[k] <= hi
                   for k, (lo, hi) in bounds.items())
            or (profile['count']-1)*profile['intervalMs'] + profile['responseTimeoutMs']
                + profile['lateGraceMs'] >= timeout*1000):
        raise ValueError('Bounded application probe profile required')
    return profile


def validate_receipt(value, reservation, profile, *, binding, request_start, request_end):
    encoded = json.dumps(reservation, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
    if not valid_probe_binding(binding) or type(value) is not dict or value.get('probeBinding') != binding:
        raise PolicyBlocked('Application probe binding not echoed')
    times = ('windowStart', 'windowEnd', 'receiveDeadline', 'observedAt')
    counters = ('sent', 'receivedUnique', 'receivedOnTime', 'lost', 'duplicates', 'outOfOrder', 'late')
    if (type(value) is not dict or value.get('schemaVersion') != 'cityverse.application-probe/v1'
            or value.get('measurementDefinitionRef') != DEFINITION or value.get('status') != 'observed'
            or value.get('source') != 'native-udp-application-echo'
            or value.get('reservationDigest') != hashlib.sha256(encoded).hexdigest()
            or value.get('profile') != profile
            or any(type(value.get(k)) not in (int, float) or not math.isfinite(value[k]) for k in times)
            or not request_start <= value['windowStart'] <= value['windowEnd'] <= value['receiveDeadline'] <= value['observedAt'] <= request_end
            or any(type(value.get(k)) is not int or value[k] < 0 for k in counters)
            or value['sent'] != profile['count']
            or value['receivedUnique'] != value['receivedOnTime'] + value['late']
            or value['lost'] != value['sent'] - value['receivedOnTime']
            or value['outOfOrder'] > value['receivedUnique']
            or value['receivedUnique'] > value['sent']
            or type(value.get('lossRatio')) not in (int, float)
            or not math.isclose(value['lossRatio'], value['lost']/value['sent'], abs_tol=1e-12)):
        raise PolicyBlocked('Invalid application probe receipt')
    process = value.get('process', {})
    if (process.get('boot_id') != reservation.get('selectedBootId')
            or type(process.get('pid')) is not int or process['pid'] < 1
            or process.get('processGroup') != str(process['pid'])
            or type(process.get('starttime')) is not str or not process['starttime'].isdigit()):
        raise PolicyBlocked('Application probe workload incarnation unavailable')
    clock_identity = ':'.join((process['boot_id'], reservation.get('selectedNetns', ''), str(process['pid']), process['starttime']))
    if (value.get('closedCohort') is not True or value.get('senderClockDomain') !=
            'traffic-manager-process:' + hashlib.sha256(clock_identity.encode()).hexdigest()):
        raise PolicyBlocked('Application probe closed cohort clock unavailable')
    samples = value.get('samples')
    if (type(samples) is not list or len(samples) != value['sent']
            or any(type(row) is not dict or row.get('sequence') != i
                   or type(row.get('sentAt')) not in (int, float)
                   or not value['windowStart'] <= row['sentAt'] <= value['windowEnd']
                   for i, row in enumerate(samples))):
        raise PolicyBlocked('Application probe packet cohort unavailable')
    successful = []
    late = 0
    for sample in samples:
        reply = sample.get('repliedAt')
        expected_deadline = sample['sentAt'] + profile['responseTimeoutMs']/1000
        if (type(sample.get('responseDeadline')) not in (int, float)
                or not math.isclose(sample['responseDeadline'], expected_deadline, abs_tol=1e-6)
                or type(sample.get('late')) is not bool):
            raise PolicyBlocked('Application probe response deadline unavailable')
        if reply is not None:
            if (type(reply) not in (int, float) or not math.isfinite(reply)
                    or not sample['sentAt'] <= reply <= value['receiveDeadline']
                    or sample['late'] != (reply > sample['responseDeadline'])):
                raise PolicyBlocked('Application probe response sample invalid')
            if sample['late']:
                late += 1
            else:
                successful.append((reply-sample['sentAt'])*1000)
        elif sample['late']:
            raise PolicyBlocked('Missing reply cannot be late')
    if late != value['late'] or len(successful) != value['receivedOnTime']:
        raise PolicyBlocked('Application probe packet counters differ from cohort')
    rtt = value.get('rttMs')
    if value['receivedOnTime'] == 0:
        if rtt is not None:
            raise PolicyBlocked('RTT without received application replies')
    elif (type(rtt) is not dict or set(rtt) != {'mean', 'p50', 'p95', 'p99', 'min', 'max'}
            or any(type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in rtt.values())
            or not rtt['min'] <= rtt['p50'] <= rtt['p95'] <= rtt['p99'] <= rtt['max'] <= profile['responseTimeoutMs']
            or not rtt['min'] <= rtt['mean'] <= rtt['max']):
        raise PolicyBlocked('Invalid application RTT statistics')
    if successful:
        successful.sort()
        expected = dict(mean=sum(successful)/len(successful), min=successful[0], max=successful[-1],
            **{name: successful[math.ceil(percent*len(successful)/100)-1]
               for name, percent in (('p50',50),('p95',95),('p99',99))})
        if any(not math.isclose(rtt[k], v, abs_tol=.001) for k, v in expected.items()):
            raise PolicyBlocked('Application RTT statistics differ from samples')
    receiver = value.get('receiverCohort')
    if (type(receiver) is not dict or receiver.get('expectedPackets') != value['sent']
            or type(receiver.get('clockDomain')) is not str or not receiver['clockDomain']
            or any(type(receiver.get(k)) not in (int,float) or not math.isfinite(receiver[k]) for k in ('openedAt','closedAt'))
            or receiver['openedAt'] > receiver['closedAt']
            or type(receiver.get('packets')) is not list or len(receiver['packets']) > value['sent']
            or value.get('forwardMeasurementDefinitionRef') != 'udp-application-echo-forward-closed-cohort-v1'):
        raise PolicyBlocked('Application receiver cohort unavailable')
    sequences = set()
    for packet in receiver['packets']:
        if (type(packet.get('sequence')) is not int or not 0 <= packet['sequence'] < value['sent']
                or packet['sequence'] in sequences
                or type(packet.get('receivedAt')) not in (int,float)
                or not receiver['openedAt'] <= packet['receivedAt'] <= receiver['closedAt']
                or type(packet.get('duplicates')) is not int or packet['duplicates'] < 0):
            raise PolicyBlocked('Application receiver packet cohort invalid')
        sequences.add(packet['sequence'])
    forward = value.get('forwardLossRatio')
    if (type(forward) not in (int,float) or not math.isfinite(forward)
            or not math.isclose(forward, (value['sent']-len(sequences))/value['sent'], abs_tol=1e-12)):
        raise PolicyBlocked('Application forward loss differs from receiver cohort')
    value = deepcopy(value)
    value['status'] = 'valid'
    value['evidenceRef'] = 'application-probe:' + hashlib.sha256(json.dumps(value, sort_keys=True,
        separators=(',', ':'), allow_nan=False).encode()).hexdigest()
    return compact_receipt(value)


def compact_receipt(value):
    """Validated receipt without per-packet dicts: summary + a sequence-indexed timeline.

    The timeline keeps only what continuity assurance reads (sender sentAt, receiver
    receivedAt or None); RTT/loss verdicts use the validated summary counters alone.
    """
    receiver = value['receiverCohort']
    received = [None] * value['sent']
    for packet in receiver['packets']:
        received[packet['sequence']] = packet['receivedAt']
    row = {k: v for k, v in value.items() if k not in ('samples', 'receiverCohort')}
    row['receiverCohort'] = {k: v for k, v in receiver.items() if k != 'packets'}
    row['receiverCohort']['receivedPackets'] = len(receiver['packets'])
    row['packetTimeline'] = dict(sentAt=[sample['sentAt'] for sample in value['samples']], receivedAt=received)
    return row


async def collect_application_probes(execution, snapshot, *, deadline=None, demand_ids=None, binding=None):
    """binding: this round's probe binding; every later probe of the selected jobs sends it."""
    deadline = min(deadline or float('inf'), time.monotonic()+10)
    rows, issues, samplers = [], [], []
    handles = dict(execution._continuous_jobs)
    routes = execution.hooks.service_routes()
    def sample(running):
        job, claim = running.job, running.claim.data
        binding, route = job['binding'], job.get('serviceRoute') or {}
        base = dict(nativeJobId=claim['job_id'], binding=deepcopy(binding),
            serviceRoute=deepcopy(route), receiverPodUid=job['receiver_uid'],
            direction=job['direction'], demandId=job.get('demandId') or (job.get('roundFence') or {}).get('demandId'), flowId=job.get('flowId'),
            measurementDefinitionRef=DEFINITION, observedAt=time.time())
        if not route:
            return {**base, 'status': 'not_configured', 'reason': 'application-route-not-configured'}
        with running.collector.lock if hasattr(running, 'collector') else _NO_LOCK:
            probe_binding = getattr(running, 'application_probe_binding', None)
        if not valid_probe_binding(probe_binding):
            return {**base, 'status': 'not_configured', 'reason': 'probe-binding-not-set'}
        try:
            endpoint = routes.endpoint(route['application_instance_id'])
            profile = endpoint.get('application_probe')
            if profile is None:
                return {**base, 'status': 'not_configured', 'reason': 'application-echo-not-configured'}
            if (endpoint.get('pod_uid') != job['receiver_uid'] or endpoint.get('address') != job['endpoint']
                    or endpoint.get('endpoint_revision') != route['endpoint_revision']):
                raise PolicyBlocked('Application probe endpoint changed')
            running._verify()
            reservation = claim.get('manager', {}).get('reservation')
            if reservation is None:
                return {**base, 'status': 'not_configured', 'reason': 'managed-probe-not-configured'}
            pod = running.capability.pod(job['ue_pod'], binding['podUid'])
            measured = running._manager_transport().application_probe(pod,
                reservation=reservation, profile={k: profile[k] for k in PROFILE_FIELDS}, binding=probe_binding,
                timeout=min(10, max(.001, getattr(running, '_application_probe_deadline', float('inf'))-time.monotonic())))
            running._verify()
            closing = routes.endpoint(route['application_instance_id'])
            if closing.get('application_probe') != profile:
                raise PolicyBlocked('Application probe listener changed')
            return {**base, **measured, 'desiredIntervalMs': profile['intervalMs']}
        except Exception as error:
            return {**base, 'status': 'unavailable', 'reason': 'application-probe-unavailable',
                    'errorClass': type(error).__name__, 'observedAt': time.time()}
    if handles:
        selected = [handle for handle in handles.values() if demand_ids is None
                    or (handle.job.get('demandId') or (handle.job.get('roundFence') or {}).get('demandId')) in demand_ids]
        async def read_or_start(handle):
            # Opt-in happens only for selected commissioned demands. Thereafter
            # sampling is part of the existing native reader's lifecycle and
            # keeps running between AI rounds, until that lease is stopped.
            if binding is not None:
                if not valid_probe_binding(binding):
                    raise PolicyBlocked('Invalid application probe binding')
                with handle.collector.lock if hasattr(handle, 'collector') else _NO_LOCK:
                    handle.application_probe_binding = binding
            existing = getattr(handle, 'application_probe_samples', None)
            if existing is not None:
                with handle.collector.lock:
                    return _sampler_rows(handle)
            handle._application_probe_deadline = deadline
            first = await asyncio.to_thread(sample, handle)
            if first['status'] != 'valid' or not hasattr(handle, 'collector'):
                return [first]
            started_at = first['windowStart']
            epoch = 'application-probe-sampler:' + hashlib.sha256(json.dumps(
                [first['nativeJobId'], first['process'], started_at],sort_keys=True).encode()).hexdigest()
            handle.application_probe_sampler_identity = dict(samplerEpoch=epoch, samplerStartedAt=started_at)
            handle.application_probe_sampler_sequence = 1
            first.update(handle.application_probe_sampler_identity, samplerSequence=1)
            handle.application_probe_samples = deque([first], maxlen=retained_probe_windows(first['sent']))
            handle._application_probe_deadline = float('inf')
            def on_native_read():
                if handle.stop_event.is_set():
                    return
                with handle.collector.lock:
                    handle.application_probe_sampler_sequence += 1
                    sequence = handle.application_probe_sampler_sequence
                measured = sample(handle)
                if handle.stop_event.is_set():
                    return
                with handle.collector.lock:
                    measured.update(handle.application_probe_sampler_identity, samplerSequence=sequence)
                    handle.application_probe_samples.append(measured)
            handle.application_probe_sampler = on_native_read
            with handle.collector.lock:
                return _sampler_rows(handle)
        def _sampler_rows(handle):
            # Retained rows are never mutated after append; a shallow copy per row suffices.
            retained = [dict(row) for row in handle.application_probe_samples]
            first_sequence = retained[0]['samplerSequence']
            bounds = dict(handle.application_probe_sampler_identity,
                samplerFirstRetainedSequence=first_sequence,
                samplerRetentionFloor=first_sequence,
                samplerLastSequence=handle.application_probe_sampler_sequence,
                samplerDroppedCount=first_sequence-1,
                samplerStopped=handle.stop_event.is_set())
            samplers.append(dict(**{key:retained[0].get(key) for key in
                ('nativeJobId','demandId','flowId','serviceRoute','receiverPodUid','binding')}, **bounds))
            return [{**row, **bounds} for row in retained]
        batches = await asyncio.gather(*(read_or_start(handle) for handle in selected))
        rows = [row for batch in batches for row in batch]
    if execution._continuous_stopping or any(execution._continuous_jobs.get(k) is not v for k, v in handles.items()):
        return dict(schemaVersion='cityverse.application-probes/v1', status='unavailable', rows=[],
                    issues=['application-probe-workload-changed'])
    for row in rows:
        if row['status'] != 'valid':
            issues.append(dict(nativeJobId=row['nativeJobId'], status=row['status'], reason=row['reason'],
                **{k:v for k,v in row.items() if k.startswith('sampler')}))
    return dict(schemaVersion='cityverse.application-probes/v1', status='observed' if rows else 'not_configured',
                rows=rows, issues=issues, samplers=samplers)

from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
import subprocess
from datetime import datetime, timezone
import ipaddress
import shlex

from backend.onprem.domain.evidence.sessions import canonical_session_key


def rtt_command(bindings, fanout=64):
    """Fixed 3-packet probe; one compact summary line per bounded TUN target."""
    if not isinstance(bindings, dict) or not 1 <= len(bindings) <= 100 or type(fanout) is not int or not 1 <= fanout <= 64:
        raise EvidenceIntegrityFault("rtt.invalid_bindings")
    script = ["set -eu"]
    for index, (supi, row) in enumerate(bindings.items()):
        interface, source_ip, endpoint = row[0], row[1], row[2]
        try:
            identity_valid = isinstance(supi, str) and (re.fullmatch(r'imsi-[0-9]{15}', supi) is not None
                                                       or canonical_session_key(supi).token == supi)
        except ValueError:
            identity_valid = False
        if (not identity_valid
                or not isinstance(interface, str) or re.fullmatch(r"(?:ueTun|uesimtun)[0-9]{1,3}", interface) is None):
            raise EvidenceIntegrityFault("rtt.invalid_identity")
        try:
            if str(ipaddress.IPv4Address(endpoint)) != endpoint:
                raise ValueError
            if str(ipaddress.IPv4Address(source_ip)) != source_ip:
                raise ValueError
        except (ValueError, TypeError):
            raise EvidenceIntegrityFault("rtt.invalid_endpoint") from None
        # Parse only numeric packet/mean fields. No arbitrary command, file,
        # endpoint, raw ping output or container log can escape this renderer.
        script.append("(local_ip=$(ip -o -4 addr show dev " + shlex.quote(interface)
            + " 2>/dev/null | awk '{split($4,a,\"/\");print a[1]}'); reply=''; if [ \"$local_ip\" = "
            + shlex.quote(source_ip) + " ]; then reply=$(LC_ALL=C ping -n -q -I " + shlex.quote(interface)
            + " -c 3 -i 0.2 -W 1 -w 2 " + shlex.quote(endpoint) + " 2>/dev/null || true); fi; "
            + "printf '%s\\n' \"$reply\" | awk -v supi=" + shlex.quote(supi) + " -v tun=" + shlex.quote(interface)
            + " 'BEGIN {tx=0;rx=0;mean=\"-\"} /packets transmitted/ {tx=$1;rx=$4} /min\\/avg\\/max/ {split($4,r,\"/\");mean=r[2]} "
            + "END {printf \"%s\\t%s\\t%d\\t%d\\t%s\\n\",supi,tun,tx,rx,mean}') &")
        if (index + 1) % fanout == 0:
            script.append("wait")
    script.append("wait")
    return ["sh", "-c", "\n".join(script)]


def _stamp(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat()


def _run(driver, args, deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("rtt.deadline")
    result = driver.runner(["kubectl", "--context", driver.context, "--namespace", driver.namespace, *args],
        text=True, capture_output=True, timeout=remaining, check=False)
    if result.returncode != 0 or not isinstance(result.stdout, str) or len(result.stdout.encode()) > 4 * 1024 * 1024:
        raise EvidenceUnavailable("rtt.read_unavailable")
    return result.stdout


def _epoch(pod, driver, owner_supis):
    meta, status = pod.get("metadata", {}), pod.get("status", {})
    if (meta.get("namespace") != driver.namespace or meta.get("deletionTimestamp")
            or meta.get("labels", {}).get("cityverse.io/managed-by") != "onprem-ue-controller"
            or status.get("phase") != "Running" or not isinstance(meta.get("uid"), str)):
        raise EvidenceConflict("rtt.pod_identity")
    owned = json.loads(meta.get("annotations", {}).get("cityverse.io/supis", "null"))
    if not isinstance(owned, list) or not set(owner_supis) <= set(owned):
        raise EvidenceConflict("rtt.pod_cohort")
    containers = [c for c in status.get("containerStatuses", []) if c.get("name") == "ue"]
    if len(containers) != 1 or containers[0].get("ready") is not True or not containers[0].get("containerID"):
        raise EvidenceConflict("rtt.container_identity")
    c = containers[0]
    return meta["uid"], c["containerID"], c.get("restartCount"), tuple(owned)

from concurrent.futures import ThreadPoolExecutor, as_completed
from backend.onprem.domain.evidence.sessions import session_rows, session_identity, IDENTITY_FIELDS
from backend.onprem.domain.evidence.identity import cohort_fingerprint
from backend.onprem.domain.evidence.measurements import parse_rtt
from backend.onprem.core.settings import ENDPOINTS

def collect_rtt(driver, snapshot, *, cancelled=lambda: False, deadline=None, read_transport=None):
    """At most eight Pods concurrently; Pod-internal probes have a two-second cap.

    Existing native generation/lease guards are supplied by the caller. Each
    command independently pins Pod UID/container/restart before and after.
    Cooperative cancellation skips undispatched Pods and drains bounded execs.
    """
    start = time.time()
    deadline = min(time.monotonic() + 12, deadline if deadline is not None else float("inf"))
    base = {"source": "native-ue-tun-icmp", "statistic": "mean", "startedAt": _stamp(start),
            "finishedAt": None, "relation": "adjacent-probe-window", "sameTrafficWindow": False,
            "roundId": snapshot.get("roundId"), "generation": snapshot.get("generation"), "rows": []}
    base["cohortSha256"] = cohort_fingerprint(snapshot)
    owners = session_rows(snapshot)
    if driver is None or not callable(getattr(driver, "runner", None)) or not 1 <= len(owners) <= 100:
        return {**base, "status": "unsupported", "reason": "rtt.driver_not_configured", "finishedAt": _stamp(time.time())}
    try:
        if cancelled() or time.monotonic() >= deadline:
            return {**base, "status": "timeout", "reason": "rtt.cancelled_or_deadline", "finishedAt": _stamp(time.time())}
        inventory = json.loads(_run(driver, ["get", "pods", "-o", "json"], deadline)).get("items", [])
        pods = {p.get("metadata", {}).get("uid"): p for p in inventory}
        groups = {}
        for owner in owners:
            if owner.get("podUid") not in pods or owner.get("slice") not in ENDPOINTS:
                raise EvidenceConflict("rtt.owner_missing")
            if pods[owner["podUid"]].get("metadata", {}).get("labels", {}).get("cityverse.io/generation") != str(snapshot.get("generation")):
                raise EvidenceConflict("rtt.foreign_generation")
            groups.setdefault(owner["podUid"], []).append(owner)
        def sample(uid, rows):
            if cancelled() or time.monotonic() >= deadline:
                raise TimeoutError("rtt.cancelled_or_deadline")
            pod = pods[uid]
            name = pod["metadata"]["name"]
            bindings = {session_identity(r): (r["tun"], r["ueIp"], ENDPOINTS[r["slice"]]) for r in rows}
            owner_supis = {r['supi'] for r in rows}
            pinned = _epoch(pod, driver, owner_supis)
            fresh = json.loads(_run(driver, ["get", "pod", name, "-o", "json"], deadline))
            if _epoch(fresh, driver, owner_supis) != pinned:
                raise EvidenceUnavailable("rtt.pod_changed")
            if cancelled():
                raise TimeoutError("rtt.cancelled")
            started = time.time()
            if read_transport is not None:
                output = read_transport.execute("rtt", pod, timeout=min(8, deadline-time.monotonic()), bindings=bindings, fanout=64)
            else:
                output = _run(driver, ["exec", name, "-c", "ue", "--", *rtt_command(bindings)], deadline)
            finished = time.time()
            measured = parse_rtt(output, bindings)
            fresh = json.loads(_run(driver, ["get", "pod", name, "-o", "json"], deadline))
            if _epoch(fresh, driver, owner_supis) != pinned or cancelled():
                raise EvidenceUnavailable("rtt.pod_changed_or_cancelled")
            return [{**{k: r.get(k) for k in ("supi", "scenario", "slice", "sessionId", "podUid", "ueIp", "tun", "upf", "upfEpoch")},
                **{k: r[k] for k in IDENTITY_FIELDS if k in r},
                **measured[session_identity(r)], "startedAt": _stamp(started), "finishedAt": _stamp(finished)} for r in rows]
        with ThreadPoolExecutor(max_workers=min(8, len(groups))) as pool:
            futures = [pool.submit(sample, uid, rows) for uid, rows in groups.items()]
            for future in as_completed(futures):
                base["rows"].extend(future.result())
        return {**base, "status": "observed", "reason": None, "finishedAt": _stamp(time.time())}
    except (TimeoutError, subprocess.TimeoutExpired):
        return {**base, "rows": [], "status": "timeout", "reason": "rtt.cancelled_or_deadline", "finishedAt": _stamp(time.time())}
    except Exception:
        if cancelled() or time.monotonic() >= deadline:
            return {**base, "rows": [], "status": "timeout", "reason": "rtt.cancelled_or_deadline", "finishedAt": _stamp(time.time())}
        return {**base, "rows": [], "status": "missing", "reason": "rtt.probe_unavailable", "finishedAt": _stamp(time.time())}
