"""Lease-bound application echo observations with explicit packet semantics.

This is an adjacent active probe at the same application endpoint, not an ICMP
sample or a claim about loss in the separate iperf workload. Missing commissioned
echo listeners stay not_configured. No traffic producer is created or restarted.
"""
from __future__ import annotations
import asyncio
from collections import deque
from copy import deepcopy
import hashlib
import json
import math
import time

from backend.onprem.policy.errors import PolicyBlocked

DEFINITION = 'udp-application-echo-roundtrip-v1'
PROFILE_FIELDS = {'port', 'count', 'intervalMs', 'responseTimeoutMs', 'lateGraceMs'}


def validate_profile(profile, timeout=10):
    bounds = {'port': (1, 65535), 'count': (2, 32), 'intervalMs': (10, 200),
              'responseTimeoutMs': (10, 1000), 'lateGraceMs': (0, 1000)}
    if (type(profile) is not dict or set(profile) != PROFILE_FIELDS
            or any(type(profile[k]) is not int or not lo <= profile[k] <= hi
                   for k, (lo, hi) in bounds.items())
            or (profile['count']-1)*profile['intervalMs'] + profile['responseTimeoutMs']
                + profile['lateGraceMs'] >= timeout*1000):
        raise ValueError('Bounded application probe profile required')
    return profile


def validate_receipt(value, reservation, profile, *, request_start, request_end):
    encoded = json.dumps(reservation, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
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
    return value


async def collect_application_probes(execution, snapshot, *, deadline=None, demand_ids=None):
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
                reservation=reservation, profile={k: profile[k] for k in PROFILE_FIELDS},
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
            handle.application_probe_samples = deque([first], maxlen=128)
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
            retained = list(deepcopy(handle.application_probe_samples))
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
