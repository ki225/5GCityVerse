"""Validate batch control receipts and reduce the corresponding accounting evidence."""
from __future__ import annotations
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS
import math
import re
from backend.onprem.domain.intents.policy_errors import PolicyBlocked
from backend.onprem.domain.evidence.measurements import receiver_summary, sender_summary
from backend.onprem.domain.scenarios.batch_contracts import BatchBlocked
from backend.onprem.domain.scenarios.batch_contracts import LEGACY_PROFILE
from backend.onprem.domain.scenarios.batch_contracts import SHARD_DURATION_SECONDS
from backend.onprem.domain.scenarios.batch_contracts import SHARD_PROFILE
from backend.onprem.domain.scenarios.batch_contracts import SHARD_SERVER_CHILD_TIMEOUT_SECONDS
from backend.onprem.domain.scenarios.batch_contracts import _UUID
from backend.onprem.domain.scenarios.batch_contracts import _profile
from backend.onprem.domain.scenarios.batch_contracts import validate_receiver_contract

def validate_socket_pair(job, client, server):
    """Validate the two ends of one NAT-traversing flow, never infer its peer."""
    if not isinstance(client, dict) or not isinstance(server, dict):
        raise BatchBlocked('batch.worker_result_invalid', 'Non-object actual iperf report')
    connected = client.get('start', {}).get('connected', [])
    test = client.get('start', {}).get('test_start', {})
    peer = server.get('start', {}).get('connected', [])
    if (len(connected) != 1 or connected[0].get('local_host') != job.ue_ip
            or connected[0].get('remote_host') != job.endpoint
            or connected[0].get('remote_port') != job.port
            or test.get('protocol') != 'UDP' or test.get('reverse') != int(job.direction == 'dl')):
        raise BatchBlocked('batch.client_socket_identity_mismatch', 'Actual traffic binding or direction mismatch')
    if (len(peer) != 1 or peer[0].get('local_host') != job.endpoint
            or peer[0].get('remote_host') != job.receiver_peer or peer[0].get('local_port') != job.port):
        raise BatchBlocked('batch.receiver_socket_identity_mismatch', 'Actual receiver socket identity mismatch')
    cookie = client.get('start', {}).get('cookie')
    if (not isinstance(cookie, str) or re.fullmatch(r'[A-Za-z0-9]{36}', cookie) is None
            or server.get('start', {}).get('cookie') != cookie):
        raise BatchBlocked('batch.iperf_cookie_mismatch', 'Client and receiver do not identify the same iperf session')


def _accounting_clock_present(report):
    return isinstance(report, dict) and isinstance(report.get('start'), dict) and 'accounting_timestamp' in report['start']


def detached_accounting_interval(job, client, server, client_start, client_finish,
                                 server_start, server_finish, *, reservation=None):
    """Conservative overlap of local iperf accounting phases, not packet timing.

    iperf 3.21 records its JSON timestamp on connection, before test init.
    A local phase of duration d therefore starts in [L, F-d], where L is
    connection time and F its own wrapper finish. Its guaranteed interval is
    [F-d, L+d]. Explicit local summaries avoid legacy UDP sum's peer duration.
    Instrumented v2 reports instead return a bracketed CLOCK_BOOTTIME interval;
    their caller must validate the same boot and supply its observation clock.
    """
    starts, finishes, clock_modes = [], [], set()
    for report, begin, end, sending in ((client, client_start, client_finish, job.direction == 'ul'),
                                       (server, server_start, server_finish, job.direction == 'dl')):
        has_clock = _accounting_clock_present(report)
        phase_clock = report['start']['accounting_timestamp'] if has_clock else None
        clock_modes.add(has_clock)
        if (any(type(t) not in (int, float) or not math.isfinite(t) for t in (begin, end))
                or not has_clock and begin >= end or not isinstance(report, dict) or report.get('error')):
            raise BatchBlocked('batch.worker_timestamp_invalid', 'Invalid detached local wrapper')
        header = report.get('start')
        if not isinstance(header, dict):
            raise BatchBlocked('batch.worker_timestamp_invalid', 'Missing detached local report start')
        setup = header.get('test_start')
        if not isinstance(setup, dict):
            raise BatchBlocked('batch.window_unverified', 'Missing detached local accounting configuration')
        if (setup.get('protocol') != 'UDP' or type(setup.get('num_streams')) is not int
                or setup['num_streams'] != 1 or type(setup.get('omit')) is not int or setup['omit'] != 0
                or type(setup.get('reverse')) is not int or setup['reverse'] != int(job.direction == 'dl')
                or type(setup.get('bidir')) is not int or setup['bidir'] != 0):
            raise BatchBlocked('batch.window_unverified', 'Detached local accounting configuration differs')
        timestamp = header.get('timestamp')
        if not isinstance(timestamp, dict):
            raise BatchBlocked('batch.worker_timestamp_invalid', 'Missing detached local connection clock')
        seconds, millis = timestamp.get('timesecs'), timestamp.get('timemillisecs')
        if (type(seconds) is not int or type(millis) is not int or millis < 0
                or millis // 1000 != seconds
                or not has_clock and (millis / 1000 > end
                    or math.nextafter((millis + 1) / 1000, math.inf) < begin)):
            raise BatchBlocked('batch.worker_timestamp_invalid', 'Detached connection clock is outside its own wrapper')
        totals = report.get('end')
        summary = totals.get('sum_sent' if sending else 'sum_received') if isinstance(totals, dict) else None
        if not isinstance(summary, dict) or summary.get('sender') is not sending:
            raise BatchBlocked('batch.window_unverified', 'Missing explicit local accounting duration')
        duration = summary.get('seconds')
        if (type(duration) not in (int, float) or not math.isfinite(duration) or not 17 <= duration <= 20
                or type(summary.get('start')) not in (int, float) or summary['start'] != 0
                or type(summary.get('end')) not in (int, float) or summary['end'] != duration):
            raise BatchBlocked('batch.window_unverified', 'Invalid explicit local accounting duration')
        # iperf_time.c truncates each clock endpoint to microseconds before
        # subtraction, so elapsed may overstate the phase by <1us. Bash v2
        # EPOCHREALTIME likewise has six fractional digits. Shrink, never
        # expand, the guaranteed interval; nextafter covers float rounding.
        lower = math.nextafter(millis / 1000, -math.inf)
        upper = math.nextafter(end + .000001, math.inf)
        duration_lower = math.nextafter(math.nextafter(duration, 0) - .000001, 0)
        if has_clock:
            # The pinned instrumented binary brackets the SAME monotonic
            # start_time used by this local summary with boot-clock reads.
            # A connection timestamp and a delayed wrapper reap are not the
            # accounting origin. Unknown/malformed phase clocks fail closed.
            if (not isinstance(phase_clock, dict)
                    or set(phase_clock) != {'schema', 'clock', 'before_usec', 'after_usec'}
                    or phase_clock.get('schema') != 'cityverse.iperf-accounting/v2'
                    or phase_clock.get('clock') != 'CLOCK_BOOTTIME'):
                raise BatchBlocked('batch.worker_timestamp_invalid', 'Invalid local accounting clock schema')
            before, after = phase_clock['before_usec'], phase_clock['after_usec']
            if (any(type(t) not in (int, float) or not math.isfinite(t) or t < 0
                    or t > 2**53 or int(t) != t for t in (before, after))
                    or before > after):
                raise BatchBlocked('batch.worker_timestamp_invalid', 'Invalid local accounting clock bracket')
            lower = math.nextafter(before / 1_000_000, -math.inf)
            upper = math.nextafter((after + 1) / 1_000_000, math.inf)
            if reservation is not None:
                deadline = reservation['clientChildDeadline' if report is client else 'serverChildDeadline']
                if (before / 1_000_000 < reservation['createdMonotonic']
                        or (after + 1) / 1_000_000 + duration > deadline):
                    raise BatchBlocked('batch.worker_timestamp_invalid', 'Local accounting is outside its immutable boot deadline')
            starts.append(math.nextafter(upper, math.inf))
            finishes.append(math.nextafter(lower + duration_lower, -math.inf))
            continue
        if lower > upper - duration_lower:
            raise BatchBlocked('batch.window_unverified', 'Detached local accounting exceeds its wrapper envelope')
        starts.append(math.nextafter(max(begin, upper - duration_lower), math.inf))
        finishes.append(math.nextafter(min(end, lower + duration_lower), -math.inf))
    if len(clock_modes) != 1:
        raise BatchBlocked('batch.worker_timestamp_invalid', 'Mixed local accounting clock domains')
    return max(starts), min(finishes)


def reduce_evidence(jobs, records, *, now, maximum_age=EVIDENCE_MAX_AGE_SECONDS, profile=LEGACY_PROFILE,
                    receiver_contract=None, observer_boottime=None):
    """Verify every actual client+receiver record, never fill missing samples.

    Records contain worker wall-clock start/end timestamps, not host exec
    launch times. Caller additionally needs native and resource ownership
    guards before/after execution; this reducer alone is not a live gate.
    """
    if receiver_contract is not None and profile != SHARD_PROFILE:
        raise PolicyBlocked('Detached receiver contract requires the shard profile')
    if _profile(profile):
        if maximum_age!=EVIDENCE_MAX_AGE_SECONDS:raise PolicyBlocked('Fixed commissioning freshness required')
        return reduce_baseline(jobs,records,now=now)
    sharded = profile == SHARD_PROFILE
    duration = SHARD_DURATION_SECONDS if sharded else 5
    # The fixed shard host lifetime leaves a bounded wrapper tail for
    # collecting the actual iperf JSON.  This bound
    # never extends the measured traffic interval or the 25-second age gate.
    worker_window_max = 46 if sharded else 32
    # A receiver is armed before both readiness phases and the common release.
    # Its successful wrapper lifetime is independently capped by the generated
    # server child timeout; do not reject that admitted tail using the shorter
    # client collection bound.
    receiver_window_max = SHARD_SERVER_CHILD_TIMEOUT_SECONDS if sharded else 32
    reservation = None
    if receiver_contract is not None:
        if not sharded:
            raise PolicyBlocked('Detached receiver contract requires the shard profile')
        reservation = validate_receiver_contract(receiver_contract, jobs)
        receiver_window_max = reservation['serverChildDeadline'] - reservation['createdMonotonic']
    if any(j.duration != duration for j in jobs):
        raise PolicyBlocked('Batch job duration does not match its profile')
    if not jobs or len(jobs) > 100 or len({j.key for j in jobs}) != len(jobs):
        raise PolicyBlocked("Invalid batch job set")
    if set(records) != {j.key for j in jobs}:
        raise PolicyBlocked("Missing or extra actual batch measurements")
    if type(now) not in (int, float) or not math.isfinite(now):
        raise PolicyBlocked("Invalid observation clock")
    use_phase_clock = False
    if receiver_contract is not None:
        modes = {(_accounting_clock_present(row.get('client')), _accounting_clock_present(row.get('server')))
                 for row in records.values() if isinstance(row, dict)}
        if len(modes) != 1 or next(iter(modes)) not in {(False, False), (True, True)}:
            raise BatchBlocked('batch.worker_timestamp_invalid', 'Mixed batch accounting clock domains')
        use_phase_clock = next(iter(modes)) == (True, True)
        if use_phase_clock and (type(observer_boottime) not in (int, float)
                or not math.isfinite(observer_boottime) or observer_boottime < reservation['createdMonotonic']):
            raise BatchBlocked('batch.worker_timestamp_invalid', 'Missing coherent collector boot clock')
    samples, starts, finishes = [], [], []
    for job in jobs:
        record = records[job.key]
        if (record.get('job') != job or type(record.get('clientExit')) is not int
                or type(record.get('serverExit')) is not int
                or record['clientExit'] != 0 or record['serverExit'] != 0):
            raise BatchBlocked('batch.worker_failed', "Batch worker failed or identity changed")
        start, finish = record.get('startedAt'), record.get('finishedAt')
        if any(type(t) not in (int, float) or not math.isfinite(t) for t in (start, finish)):
            raise BatchBlocked('batch.worker_timestamp_invalid', "Missing actual worker timestamps")
        # The wrapper may remain runnable after iperf has completed while a
        # CPU-throttled Pod serializes JSON collection and process reaping.
        # Bound that lifecycle by the worker timeout, but never count it as
        # traffic.  The common window below is derived from iperf's own start
        # timestamp and measured sender/receiver durations.
        if not use_phase_clock and (not duration-1 <= finish-start <= worker_window_max
                or not 0 <= now-finish < maximum_age or start > now):
            raise BatchBlocked('batch.window_unverified', "Incomplete, future or stale batch window")
        receiver_start, receiver_finish = record.get('receiverStartedAt'), record.get('receiverFinishedAt')
        if any(type(t) not in (int, float) or not math.isfinite(t) for t in (receiver_start, receiver_finish)):
            raise BatchBlocked('batch.receiver_timestamp_invalid', 'Missing actual receiver worker timestamps')
        if not use_phase_clock and (not duration-1 <= receiver_finish-receiver_start <= receiver_window_max
                or not 0 <= now-receiver_finish < maximum_age
                or receiver_start > start + 1
                or receiver_contract is None and (receiver_finish < finish - 1 or receiver_finish > finish + 3)):
            raise BatchBlocked('batch.receiver_timestamp_invalid', 'Receiver window is stale or does not cover client measurement')
        # Detached receipts prove each local accounting interval against its
        # own wrapper below. Process reaping/JSON tails need not finish together;
        # their difference is not evidence that UDP measurement was truncated.
        client, server = record['client'], record['server']
        if not isinstance(client, dict) or not isinstance(server, dict):
            raise PolicyBlocked('Non-object actual iperf report')
        if client.get('error') or server.get('error'):
            raise PolicyBlocked("Actual iperf process reported failure")
        validate_socket_pair(job, client, server)
        timestamp = client.get('start', {}).get('timestamp')
        if not isinstance(timestamp, dict):
            raise BatchBlocked('batch.worker_timestamp_invalid', 'Missing actual iperf start timestamp')
        seconds, milliseconds = timestamp.get('timesecs'), timestamp.get('timemillisecs')
        if (type(seconds) is not int or type(milliseconds) is not int or milliseconds < 0
                or milliseconds // 1000 != seconds):
            raise BatchBlocked('batch.worker_timestamp_invalid', 'Invalid actual iperf start timestamp')
        iperf_start = milliseconds / 1000
        # The wrapper records immediately before exec.  iperf's timestamp must
        # therefore be inside that exact process lifetime.  This rejects mixed
        # clocks and prevents an unrelated report from supplying the window.
        if receiver_contract is None and not start <= iperf_start <= finish:
            raise BatchBlocked('batch.worker_timestamp_invalid', 'Actual iperf start is outside its worker lifetime')
        received = receiver_summary(server if job.direction == 'ul' else client, allow_zero=True)
        sent = sender_summary(client if job.direction == 'ul' else server)
        if not duration-1 <= received['seconds'] <= duration+2 or not duration-1 <= sent['seconds'] <= duration+2:
            raise BatchBlocked('batch.window_unverified', "Truncated actual measurement duration")
        if not 0.8 * job.offered_kbps * 1000 <= sent['bits_per_second'] <= 1.2 * job.offered_kbps * 1000:
            raise BatchBlocked('batch.offered_load_mismatch', "Actual offered workload differs from calibration")
        effective_start = max(iperf_start, receiver_start)
        # Both summaries describe the same actual UDP interval.  Taking the
        # shorter duration is conservative for asymmetric report tails and
        # prevents wrapper wall time from manufacturing overlap.
        effective_finish = min(finish, receiver_finish,
                               iperf_start + sent['seconds'], iperf_start + received['seconds'])
        if receiver_contract is not None:
            effective_start, effective_finish = detached_accounting_interval(
                job, client, server, start, finish, receiver_start, receiver_finish, reservation=reservation)
        if effective_finish <= effective_start:
            raise BatchBlocked('batch.window_unverified', 'Actual iperf interval is empty')
        starts.append(effective_start)
        finishes.append(effective_finish)
        display_start = now - (observer_boottime - effective_start) if use_phase_clock else effective_start
        display_finish = now - (observer_boottime - effective_finish) if use_phase_clock else effective_finish
        samples.append({'job': job, 'startedAt': display_start if use_phase_clock else start,
                        'finishedAt': display_finish if use_phase_clock else min(finish, receiver_finish),
                        'effectiveStartedAt': display_start,
                        'effectiveFinishedAt': display_finish,
                        'iperfStartedAt': iperf_start,
                        'receiverStartedAt': receiver_start, 'receiverFinishedAt': receiver_finish,
                        'receivedMbps': received['bits_per_second'] / 1_000_000,
                        'offeredObservedMbps': sent['bits_per_second'] / 1_000_000,
                        'packets': received['packets'], 'lostPackets': received['lost_packets'],
                        'client': client, 'server': server})
        if receiver_contract is not None:
            samples[-1]['receiverContractDigest'] = receiver_contract.sha256
            samples[-1]['clientFinishedAt'] = finish
    observer = observer_boottime if use_phase_clock else now
    if (min(finishes) - max(starts) < (8 if sharded else 4)
            or not 0 <= observer - min(finishes) < maximum_age):
        raise BatchBlocked('batch.window_unverified', "Batch windows did not overlap or remain jointly fresh")
    return tuple(samples)


class AccountingObservation:
    """Persist the exact clock pair used to project kernel accounting into UTC."""

    SCHEMA = 'cityverse.accounting-observation/v1'
    FIELDS = frozenset(('schemaVersion', 'clockSource', 'clockBootId', 'observerNow', 'observerBoottime'))

    @classmethod
    def valid(cls, value, *, boot_id=None):
        return (isinstance(value, dict) and set(value) == cls.FIELDS
            and value.get('schemaVersion') == cls.SCHEMA and value.get('clockSource') == 'CLOCK_BOOTTIME'
            and isinstance(value.get('clockBootId'), str) and re.fullmatch(_UUID, value['clockBootId']) is not None
            and (boot_id is None or value['clockBootId'] == boot_id)
            and all(type(value.get(k)) in (int, float) and math.isfinite(value[k]) and value[k] >= 0
                    for k in ('observerNow', 'observerBoottime')))

from backend.onprem.core.time_codec import OPEN_UPPER_WINDOW, age_fresh

PORTS={'u00-ul':5201,'u00-dl':5203,'u01-ul':5202,'u01-dl':5204}

def need(value):
    if not value:raise PolicyBlocked('commissioning.batch_profile_or_evidence_invalid')

def number(value):
    return type(value) in (int,float) and math.isfinite(value)

def validate_jobs(jobs,*,partial=False):
    need(isinstance(jobs,(list,tuple)) and len(jobs)<=4)
    need(len({j.key for j in jobs})==len(jobs))
    if not partial:need({j.key for j in jobs}==set(PORTS))
    for j in jobs:
        need(j.key in PORTS and j.port==PORTS[j.key] and j.direction==j.key[-2:]
             and j.duration==10 and j.offered_kbps==4000 and j.endpoint=='172.22.61.20'
             and j.receiver_peer=='172.22.61.10' and j.upf_name=='upf-embb')
    if not partial:
        target=[j for j in jobs if j.key.startswith('u00')]
        control=[j for j in jobs if j.key.startswith('u01')]
        for pair in (target,control):
            need(len({(j.supi,j.ue_uid,j.ue_ip,j.tun,j.session_id,j.pfcp_seid,j.sm_context_ref,j.upf_epoch) for j in pair})==1)
        need(target[0].supi!=control[0].supi and target[0].ue_ip!=control[0].ue_ip
             and target[0].sm_context_ref!=control[0].sm_context_ref
             and target[0].pfcp_seid!=control[0].pfcp_seid
             and len({(j.generation,j.receiver_uid,j.upf_epoch) for j in jobs})==1)

def _raw_bounds(raw,job,outer_start,outer_end,now):
    start=raw.get('start',{});test=start.get('test_start',{});stamp=start.get('timestamp',{})
    need(start.get('version')=='iperf 3.21')
    expected={'protocol':'UDP','reverse':int(job.direction=='dl'),'duration':10,'num_streams':1,
              'omit':0,'target_bitrate':4000000,'bidir':0,'gso':0,'gro':0}
    need(all(type(test.get(k)) is type(v) and test[k]==v for k,v in expected.items()))
    ms=stamp.get('timemillisecs');sec=stamp.get('timesecs')
    need(type(ms) is int and type(sec) is int and ms>=0 and sec==ms//1000)
    summary=raw.get('end',{}).get('sum',{})
    need(all(number(summary.get(k)) for k in ('start','end','seconds')) and summary['start']==0
         and 10<=summary['seconds']<=11 and abs(summary['end']-summary['seconds'])<1e-6)
    intervals=raw.get('intervals');need(isinstance(intervals,list) and 1<=len(intervals)<=20)
    previous=0.
    for interval in intervals:
        row=interval.get('sum',{})
        need(all(number(row.get(k)) for k in ('start','end','seconds','bytes','bits_per_second'))
             and abs(row['start']-previous)<1e-6 and row['seconds']>0
             and abs(row['end']-row['start']-row['seconds'])<1e-6
             and row['bytes']>0 and row['bits_per_second']>0 and row.get('omitted') is False)
        previous=row['end']
    need(previous>=10 and abs(previous-summary['end'])<1e-6)
    begin=ms/1000;end=begin+summary['end']
    need(outer_start-.001<=begin and end<=outer_end+.002 and age_fresh(now-end, OPEN_UPPER_WINDOW))
    return begin,end

def reduce_baseline(jobs,records,*,now):
    validate_jobs(jobs);need(number(now) and isinstance(records,dict) and set(records)==set(PORTS))
    result=[];cookies=set()
    for job in jobs:
        row=records[job.key]
        need(row.get('job')==job and type(row.get('clientExit')) is int and row['clientExit']==0
             and type(row.get('serverExit')) is int and row['serverExit']==0)
        times=[row.get(k) for k in ('startedAt','finishedAt','receiverStartedAt','receiverFinishedAt')]
        need(all(number(v) for v in times));start,end,rs,re=times
        need(10<=end-start<=14 and 10<=re-rs<=32 and rs<=start+1 and end-1<=re<=end+3
             and age_fresh(now-end, OPEN_UPPER_WINDOW) and age_fresh(now-re, OPEN_UPPER_WINDOW))
        client,server=row['client'],row['server'];validate_socket_pair(job,client,server)
        cookie=client['start']['cookie'];need(cookie not in cookies);cookies.add(cookie)
        cb,ce=_raw_bounds(client,job,start,end,now);sb,se=_raw_bounds(server,job,rs,re,now)
        begin,finish=max(cb,sb),min(ce,se)
        need(finish-begin>=10)
        received=receiver_summary(server if job.direction=='ul' else client)
        sent=sender_summary(client if job.direction=='ul' else server)
        need(all(10<=r['seconds']<=11 for r in (received,sent))
             and 3_200_000<=sent['bits_per_second']<=4_800_000 and received['bits_per_second']>=3_000_000)
        result.append({'job':job,'startedAt':begin,'finishedAt':finish,
            'receiverStartedAt':rs,'receiverFinishedAt':re,'receivedMbps':received['bits_per_second']/1e6,
            'offeredObservedMbps':sent['bits_per_second']/1e6,'packets':received['packets'],
            'lostPackets':received['lost_packets'],'client':client,'server':server})
    need(min(r['finishedAt'] for r in result)-max(r['startedAt'] for r in result)>=9)
    return tuple(result)

from dataclasses import dataclass
from backend.onprem.core.json_codec import canonical_json as encoded
from backend.onprem.core.json_codec import text_sha256 as digest
@dataclass(frozen=True)
class _ExpectedControlBinding:
    action_id: object
    diagnostics_dict: bool
    has_reference: bool
    inline: bool
    reference: object
    binding: str | None
    reservation_valid: bool
    binding_error: tuple | None
    reservation_error: tuple | None

def binding(snapshot, action):
    return digest(encoded({'roundId':snapshot['roundId'],'generation':snapshot['generation'],
                           'actionId':action['id'],'token':action['token'],'jobs':action['jobs'],
                           **({key: action[key] for key in ('shardIndex', 'shardCount') if key in action})}))

DETACHED_RESERVATION_JSON_MAX = 49152  # Encodes within the worker's 64 KiB base64 argv cap.

CONTROL_FIELDS = ('roundId', 'generation', 'stage', 'executionOutcome', 'fleetLease', 'trafficMode', 'allocation',
                  'serviceRequirements', 'resolvedRequirements', 'populationRevision', 'populationPending')

CONTROL_ACTION_FIELDS = ('id', 'kind', 'mode', 'token', 'jobs', 'stage', 'cleanupVerified',
                         'shardIndex', 'shardCount', 'workload', 'offeredBySupi',
                         'aggregateKbps', 'bindings', 'executionMode', 'detachedReservation')


RELEASE = ('trafficStopped', 'policiesAbsent', 'rulesRestored', 'uesReleased', 'podsAbsent')

def released(snapshot):
    return (snapshot.get('stage') == 'completed' and snapshot.get('cleanupStatus') == 'verified'
            and isinstance(snapshot.get('releaseProof'), dict)
            and all(snapshot['releaseProof'].get(key) is True for key in RELEASE))

from backend.onprem.core.errors import ContractError

SOURCE='baseline-reservation-no-hold-no-dispatch/v1'

PENDING=('receipts','pending_action','pending_traffic_start','traffic_started','traffic_admission_receipt',
 'prepared_session_admissions','pending_restoration','pending_release','pending_traffic_release',
 'native_restoration_complete','traffic_round_id','round_id')

def require(condition,code):
    if not condition:raise ContractError(code)

def validate_operation(operation):
    require(operation.get('kind')=='reconcile' and operation.get('status')=='recovery_required'
        and operation.get('pending_session_preparation') is True
        and bool(operation.get('expected_traffic_request_id'))
        and not any(operation.get(k) for k in PENDING),'baseline_recovery_dispatch_or_operation_changed')
