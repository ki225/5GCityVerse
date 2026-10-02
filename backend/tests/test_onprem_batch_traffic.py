"""Pure batch contract tests; none of these fabricate a live UE capability."""
import base64
import json
import threading
from dataclasses import replace
import pytest

from backend.onprem_batch_traffic import BatchTraffic, WORKER_SCRIPT, build_jobs, reduce_evidence, worker_command, parse_worker_output
from backend.onprem_policy import PolicyBlocked


def test_cleanup_eight_way_fanout_is_bounded_and_drains_every_identity():
    barrier = threading.Barrier(8, timeout=5)
    lock = threading.Lock()
    observed, active, peak = [], 0, 0
    identities = {(f'pod-{i:02d}', f'uid-{i:02d}') for i in range(16)}
    token = 'a' * 32
    def execute(pod, uid, argv, timeout):
        nonlocal active, peak
        assert argv == worker_command('cancel', token) and timeout == 38
        with lock:
            active += 1
            peak = max(peak, active)
        try:
            barrier.wait()
            with lock:
                observed.append((pod, uid))
            if pod == 'pod-00':
                raise OSError('owned cleanup failure')
        finally:
            with lock:
                active -= 1
    batch = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda jobs: True)
    assert batch._cancel_all(identities, token) == [('pod-00', 'uid-00')]
    assert peak == 8 and active == 0
    assert set(observed) == identities and len(observed) == 16


def test_cleanup_fanout_still_checks_ownership_before_each_transport():
    calls = []
    identities = {(f'pod-{i}', f'uid-{i}') for i in range(8)}
    batch = BatchTraffic(execute=lambda *args: calls.append(args), fence=lambda: False,
                         native_guard=lambda jobs: True)
    assert set(batch._cancel_all(identities, 'a' * 32)) == identities
    assert calls == []


def test_cleanup_speedup_does_not_relax_final_fifteen_second_freshness():
    jobs = build_jobs([binding()])
    records = {job.key: evidence(job) for job in jobs}
    oldest_finish = min(min(r['finishedAt'], r['receiverFinishedAt']) for r in records.values())
    with pytest.raises(PolicyBlocked):
        reduce_evidence(jobs, records, now=oldest_finish + 15)


def test_cancel_grace_is_skipped_only_for_proven_absent_groups():
    cancel = WORKER_SCRIPT.split('if [[ $role == cancel ]]; then', 1)[1].split('for dependency in', 1)[0]
    assert 'if ! group_absent "$pid"; then needs_grace=1; break; fi' in cancel
    assert 'if (( needs_grace )); then sleep 2.2; fi' in cancel
    before, after = cancel.split('if (( needs_grace )); then sleep 2.2; fi')
    assert 'kill -TERM -- "-$pid"' in before
    assert '$(start_time "$pid") == "$started"' in after
    assert 'group_absent "$pid" || exit 4' in after
    assert after.index('group_absent "$pid" || exit 4') < after.index('mkdir "$directory/closed"')


def binding(index=0):
    return dict(slice='embb', ip=f'10.101.0.{index+1}', supi=f'imsi-{208930100000001+index}',
                generation=18, pod='cv-ue-g18-0', podUid='00000000-0000-0000-0000-000000000001',
                receiverPod='n6-embb-abcde-abcde', receiverUid='00000000-0000-0000-0000-000000000002',
                tun=f'uesimtun{index}',sessionId='1',pfcpSeid=str(index+1),
                smContextRef=f'urn:uuid:00000000-0000-0000-0000-{index+1:012d}',
                dnn='internet',sst=1,sd='000001',upf='upf-embb',
                upfEpoch='00000000-0000-0000-0000-000000000001:net:[4026532325]:6:00000000-0000-0000-0000-000000000002')


def evidence(job):
    sender = dict(sender=True, bits_per_second=job.offered_kbps*1000, seconds=5, bytes=125000, packets=100)
    receiver = dict(sender=False, bits_per_second=job.offered_kbps*1000, seconds=5, bytes=125000,
                    packets=100, lost_packets=0)
    cookie=job.key.replace('-','').ljust(36,'x')
    client = dict(start=dict(cookie=cookie,connected=[dict(local_host=job.ue_ip, remote_host=job.endpoint,
                                             remote_port=job.port)],
                             test_start=dict(protocol='UDP', reverse=int(job.direction=='dl'))), end={})
    server = dict(start=dict(cookie=cookie,connected=[dict(local_host=job.endpoint, remote_host=job.receiver_peer,
                                             local_port=job.port)]), end={})
    (client if job.direction == 'ul' else server)['end']['sum_sent'] = sender
    (server if job.direction == 'ul' else client)['end']['sum_received'] = receiver
    return dict(job=job, clientExit=0, serverExit=0, startedAt=100, finishedAt=105,
                receiverStartedAt=99, receiverFinishedAt=105.1, client=client, server=server)


@pytest.mark.parametrize('direction', ['ul', 'dl'])
def test_actual_gen12_snat_socket_pair_and_honest_nonbatch_rejection(direction):
    from pathlib import Path
    from backend.onprem_batch_traffic import validate_socket_pair
    data=json.loads((Path(__file__).parent/'fixtures/batch_actual_gen12_snat.json').read_text())
    actual=next(m for m in data['measurements'] if m['direction']==direction)
    job=replace(next(j for j in build_jobs([binding()],aggregate_kbps=4000) if j.direction==direction),
                ue_ip='10.101.0.2',port=5201)
    validate_socket_pair(job, actual['client'], actual['server'])
    assert actual['server']['start']['connected'][0]['remote_host']=='172.22.61.10'
    record=dict(job=job,clientExit=0,serverExit=0,**{k:actual[k] for k in ('startedAt','finishedAt','client','server')})
    # Historical sequential 10s trials are not relabeled as overlapping 5s batches.
    with pytest.raises(PolicyBlocked, match='batch window'):
        reduce_evidence((job,),{job.key:record},now=actual['finishedAt']+.1)


@pytest.mark.parametrize('side,field,value', [('server','remote_host','172.22.62.10'),
    ('server','remote_host','10.101.0.1'),('client','local_host','10.101.0.2'),
    ('client','remote_port',5300),('server','local_port',5300)])
def test_snat_never_weakens_original_socket_identity(side,field,value):
    job=build_jobs([binding()])[0]; record=evidence(job)
    record[side]['start']['connected'][0][field]=value
    with pytest.raises(PolicyBlocked):reduce_evidence((job,),{job.key:record},now=106)


def test_receiver_cookie_cannot_be_swapped_between_valid_socket_pairs():
    job=build_jobs([binding()])[0]; record=evidence(job)
    record['server']['start']['cookie']='a'*36
    with pytest.raises(PolicyBlocked,match='same iperf session'):
        reduce_evidence((job,),{job.key:record},now=106)


@pytest.mark.parametrize('ahead',[0,.69,1])
def test_bounded_clock_catchup_preserves_remote_timestamps(ahead):
    now=[105.1-ahead]; mono=[0.0]
    def sleep(delay):mono[0]+=delay;now[0]=105.1-ahead+mono[0]
    batch=BatchTraffic(execute=lambda *a:None,fence=lambda:True,native_guard=lambda _:True,
                       clock=lambda:now[0],monotonic=lambda:mono[0],sleep=sleep)
    job=build_jobs([binding()])[0]; record=evidence(job)
    before=json.dumps({k:v for k,v in record.items() if k!='job'},sort_keys=True)
    batch._catch_up({job.key:record})
    assert mono[0] <= 1.000000001
    assert json.dumps({k:v for k,v in record.items() if k!='job'},sort_keys=True)==before
    assert reduce_evidence((job,),{job.key:record},now=now[0])


@pytest.mark.parametrize('value',[106.100001,float('nan'),float('inf'),-1])
def test_clock_catchup_rejects_overbudget_and_invalid_values(value):
    batch=BatchTraffic(execute=lambda *a:None,fence=lambda:True,native_guard=lambda _:True,clock=lambda:105.1)
    with pytest.raises(PolicyBlocked):batch._catch_up({'x':{'finishedAt':value,'receiverFinishedAt':value}})


@pytest.mark.parametrize('mode',['frozen','backward','cancel','forward_stale'])
def test_catchup_hard_monotonic_budget_cancel_and_age(mode):
    now=[104.5];mono=[0.0];cancel=[False]
    def sleep(delay):
        mono[0]+=delay
        if mode=='backward':now[0]-=delay
        if mode=='forward_stale':now[0]=130
        if mode=='cancel':cancel[0]=True
    batch=BatchTraffic(execute=lambda *a:None,fence=lambda:True,native_guard=lambda _:True,
                       clock=lambda:now[0],monotonic=lambda:mono[0],sleep=sleep,cancelled=lambda:cancel[0])
    job=build_jobs([binding()])[0];record=evidence(job)
    if mode=='forward_stale':
        batch._catch_up({job.key:record})
        with pytest.raises(PolicyBlocked):reduce_evidence((job,),{job.key:record},now=now[0])
    else:
        with pytest.raises(PolicyBlocked):batch._catch_up({job.key:record})
    assert mono[0] <= 1.000000001


def test_fifty_unique_bidirectional_ports_bounded_integer_rates():
    jobs = build_jobs([binding(i) for i in range(50)])
    assert len(jobs) == 100
    assert len({j.port for j in jobs}) == 100
    assert {j.offered_kbps for j in jobs} == {200}
    assert sum(j.offered_kbps for j in jobs if j.direction == 'ul') == 10000


@pytest.mark.parametrize('field,value', [('ip','10.102.0.1'), ('tun','uesimtun0; touch /tmp/x'),
    ('generation',True), ('pod','cv-ue-g19-0'), ('receiverPod','n6-urllc-abc-ab'),
    ('podUid','replacement'), ('slice','unknown')])
def test_rejects_malformed_or_cross_slice_binding(field,value):
    value_binding = binding()
    value_binding[field] = value
    with pytest.raises(PolicyBlocked):
        build_jobs([value_binding])


@pytest.mark.parametrize('count',[0,51])
def test_population_bounds(count):
    with pytest.raises(PolicyBlocked):
        build_jobs([binding(i) for i in range(count)])


def test_duplicate_identity_and_rate_bounds():
    with pytest.raises(PolicyBlocked):
        build_jobs([binding(),binding()])
    for rate in (0,10001,True,1.5):
        with pytest.raises(PolicyBlocked):
            build_jobs([binding()],aggregate_kbps=rate)


def test_requires_every_real_direction_and_preserves_json():
    jobs = build_jobs([binding()])
    records = {j.key:evidence(j) for j in jobs}
    assert len(reduce_evidence(jobs,records,now=106)) == 2
    del records[jobs[0].key]
    with pytest.raises(PolicyBlocked):
        reduce_evidence(jobs,records,now=106)


def test_reverse_dl_below_original_bitrate_floor_still_fails():
    job = next(j for j in build_jobs([binding()], aggregate_kbps=400) if j.direction == 'dl')
    record = evidence(job)
    record['client']['start']['test_start'].update(blksize=1200, duration=5)
    record['server']['end']['sum_sent'].update(bits_per_second=314874.48, seconds=5.030576,
                                               bytes=198000, packets=166)
    record['client']['end']['sum_received'].update(bits_per_second=318647.92, seconds=5.001131,
                                                   bytes=199200, packets=166, lost_packets=0)
    with pytest.raises(PolicyBlocked, match='offered workload'):
        reduce_evidence((job,), {job.key: record}, now=106)


def test_genuine_low_reverse_dl_bytes_still_fail_offered_load():
    job = next(j for j in build_jobs([binding()], aggregate_kbps=400) if j.direction == 'dl')
    record = evidence(job)
    record['client']['start']['test_start'].update(blksize=1200, duration=5)
    record['server']['end']['sum_sent'].update(bits_per_second=287582.55, seconds=5.107403,
                                               bytes=183600, packets=154)
    record['client']['end']['sum_received'].update(bits_per_second=293916.27, seconds=5.030004,
                                                   bytes=184800, packets=154, lost_packets=0)
    with pytest.raises(PolicyBlocked, match='offered workload'):
        reduce_evidence((job,), {job.key: record}, now=106)


@pytest.mark.parametrize('mutation', ['failed','stale','future','nonoverlap','wrongport','badload','nan'])
def test_any_failed_inconsistent_or_stale_sample_invalidates_batch(mutation):
    jobs = build_jobs([binding()])
    records = {j.key:evidence(j) for j in jobs}
    record = records[jobs[0].key]
    now = 106
    if mutation == 'failed': record['serverExit'] = 1
    elif mutation == 'stale': now = 120
    elif mutation == 'future': record['startedAt'],record['finishedAt'] = 110,115
    elif mutation == 'nonoverlap': record['startedAt'],record['finishedAt'] = 98,103
    elif mutation == 'wrongport': record['client']['start']['connected'][0]['remote_port'] += 1
    elif mutation == 'badload': record['client']['end']['sum_sent']['bits_per_second'] *= 2
    elif mutation == 'nan': record['finishedAt'] = float('nan')
    with pytest.raises(PolicyBlocked):
        reduce_evidence(jobs,records,now=now)


def test_heterogeneous_comparison_profile_fits_budget_without_starvation():
    bindings = [binding(i) for i in range(50)]
    rates = {b['supi']:40 for b in bindings}
    rates[bindings[0]['supi']] = rates[bindings[1]['supi']] = 4000
    jobs = build_jobs(bindings,offered_by_supi=rates)
    assert sum(j.offered_kbps for j in jobs if j.direction=='ul') == 9920
    assert jobs[0].offered_kbps == 4000
    rates[bindings[2]['supi']] = 5000
    with pytest.raises(PolicyBlocked): build_jobs(bindings,offered_by_supi=rates)


def test_worker_output_requires_exact_complete_unique_records():
    encoded = base64.b64encode(b'{}').decode()
    line = f'BATCHv1\tu00-ul\t100\t105\t0\t{encoded}'
    assert parse_worker_output(line,{'u00-ul'})['u00-ul']['exit'] == 0
    for value in (line+'\n'+line, line.replace('u00-ul','foreign'), 'garbage'):
        with pytest.raises(PolicyBlocked): parse_worker_output(value,{'u00-ul'})


def test_worker_token_and_command_mode_cannot_be_shell_input():
    jobs = build_jobs([binding()])
    for token in ('../escape', 'a'*32+';x', ''):
        with pytest.raises(PolicyBlocked): worker_command('client',token,jobs)
    with pytest.raises(PolicyBlocked): worker_command('eval','a'*32,jobs)
    args = worker_command('client','a'*32,jobs,epoch=105)
    assert args[:2] == ['bash','-c'] and args[-3:-1] == ['a'*32,'105']


def test_coordinator_uses_group_execs_fences_and_exact_cleanup():
    bindings = [binding(i) for i in range(2)]
    jobs = build_jobs(bindings)
    calls, fences = [], []
    def execute(pod,uid,args,timeout):
        role = args[4]
        calls.append((pod,uid,role))
        if role in ('ready', 'client_ready'): return 'READY\n'
        if role == 'release': return 'RELEASED\n'
        if role == 'cancel': return ''
        lines = []
        for job in jobs:
            record = evidence(job)
            report = record['client' if role=='client' else 'server']
            encoded = base64.b64encode(json.dumps(report).encode()).decode()
            lines.append(f'BATCHv1\t{job.key}\t100\t105\t0\t{encoded}')
        return '\n'.join(lines)
    def fence():
        fences.append(True)
        return True
    result = BatchTraffic(execute=execute,fence=fence,native_guard=lambda _:True,clock=lambda:106).sample(
        bindings,token='a'*32,reserve=lambda *_:True)
    assert len(result['samples']) == 4 and result['cleanupVerified'] is True
    assert result['observedAt'] == 105
    assert [c[2] for c in calls].count('client') == 1
    assert [c[2] for c in calls].count('server') == 1
    assert [c[2] for c in calls].count('cancel') == 4
    assert len(fences) >= len(calls)


def test_release_transport_budget_uses_child_absolute_deadline_slack():
    jobs = build_jobs([binding()])
    mono, release_timeouts = [100.0], []
    def execute(pod, uid, args, timeout):
        role = args[4]
        if role in ('ready', 'client_ready'): return 'READY\n'
        if role == 'release':
            release_timeouts.append(timeout)
            assert timeout > 3.5
            return 'RELEASED\n'
        if role == 'cancel': return ''
        lines = []
        for job in jobs:
            record = evidence(job)
            report = record['client' if role == 'client' else 'server']
            encoded = base64.b64encode(json.dumps(report).encode()).decode()
            lines.append(f'BATCHv1\t{job.key}\t100\t105\t0\t{encoded}')
        return '\n'.join(lines)
    worker = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda _: True,
                          clock=lambda: 106, monotonic=lambda: mono[0])
    result = worker.sample([binding()], token='a'*32, reserve=lambda *_: True)
    assert result['cleanupVerified'] is True
    assert release_timeouts and 3.5 < max(release_timeouts) < 4.1


def test_worker_release_requires_epoch_lead_without_extending_child_lifetime():
    assert 'epoch >= now + 2' in WORKER_SCRIPT
    assert 'timeout --signal=TERM --kill-after=2 30 bash' in WORKER_SCRIPT


def test_release_not_dispatched_after_child_budget_expires(monkeypatch):
    from types import SimpleNamespace
    import time as real_time
    import backend.onprem_batch_traffic as module
    calls, mono = [], [100.0]
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: mono[0], time=real_time.time,
                                                        sleep=real_time.sleep))
    def execute(pod, uid, args, timeout):
        role = args[4]
        calls.append(role)
        if role == 'ready': return 'READY\n'
        if role == 'client_ready': return 'READY\n'
        if role == 'cancel': return ''
        if role == 'release': pytest.fail('release must not dispatch after child budget')
        return ''
    def clock():
        mono[0] = 118.0
        return 106
    failures = []
    worker = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda _: True,
                          failure_reporter=lambda token, phase, code, exits: failures.append((phase, code, exits)) or True,
                          clock=clock)
    with pytest.raises(PolicyBlocked):
        worker.sample([binding()], token='a'*32, reserve=lambda *_: True)
    assert 'release' not in calls
    assert failures[-1][0] == 'client_measurement'
    assert failures[-1][1] == 'batch.receiver_readiness_failed'


def test_failed_release_is_not_reported_as_success():
    calls = []
    def execute(pod, uid, args, timeout):
        role = args[4]
        calls.append(role)
        if role in ('ready', 'client_ready'): return 'READY\n'
        if role == 'release': return 'PENDING\n'
        if role == 'cancel': return ''
        return ''
    worker = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda _: True,
                          clock=lambda: 106)
    with pytest.raises(PolicyBlocked, match='release'):
        worker.sample([binding()], token='a'*32, reserve=lambda *_: True)
    assert 'release' in calls


def test_fence_rejection_starts_no_worker():
    calls = []
    worker = BatchTraffic(execute=lambda *a:calls.append(a),fence=lambda:False,native_guard=lambda _:True)
    with pytest.raises(PolicyBlocked): worker.sample([binding()],token='a'*32,reserve=lambda *_:True)
    assert not calls


@pytest.mark.parametrize('role', ['ready', 'client_ready'])
def test_four_readiness_probes_share_one_parallel_budget(monkeypatch, role):
    from concurrent.futures import Future
    from threading import Barrier, Lock
    from types import SimpleNamespace
    import backend.onprem_batch_traffic as module
    mono, seen = [100.0], []
    lock = Lock()
    # Four 2.1s probes would consume 8.4s serially. A synchronized fixture
    # proves they all enter concurrently, consuming one 2.1s virtual wave.
    barrier = Barrier(4, action=lambda: mono.__setitem__(0, 102.1), timeout=2)
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: mono[0]))
    groups = {(f'n6-{i}', f'uid-{i}'): [i] for i in range(4)}
    workers = {identity: Future() for identity in groups}
    def run(identity, actual_role, group, *, deadline):
        with lock: seen.append((identity, actual_role, group, deadline))
        barrier.wait()
        return 'READY'
    batch = BatchTraffic(execute=lambda *_: None, fence=lambda: True, native_guard=lambda _: True)
    batch._wait_ready(groups, workers, run, role, 108)
    assert len(seen) == 4 and mono[0] == 102.1
    assert all(row[3] == 108 and row[1] == role for row in seen)
    assert all(row[2] == (groups[row[0]] if role == 'client_ready' else ()) for row in seen)


@pytest.mark.parametrize('role', ['client', 'server'])
def test_worker_wait_error_keeps_exact_owner_and_original_error_without_secret(monkeypatch, role):
    from types import SimpleNamespace
    import backend.onprem_batch_traffic as module
    mono = [100.0]
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: mono[0]))
    original = TimeoutError('SECRET remote command output')
    original.transport_diagnostic = {'existing': 'preserved'}
    class Pending:
        def result(self, *, timeout):
            assert timeout == 3.0
            mono[0] = 103.0
            raise original
    with pytest.raises(TimeoutError) as caught:
        BatchTraffic._worker_output(Pending(), ('pod', 'uid'), role, {'u0-ul', 'u0-dl'}, 103.0)
    assert caught.value is original
    assert original.transport_diagnostic == {'existing': 'preserved'}
    assert original.worker_diagnostic == {
        'kind': 'worker_result', 'role': role, 'pod': 'pod', 'podUid': 'uid',
        'jobKeys': ['u0-dl', 'u0-ul'], 'substage': 'wait', 'errorCategory': 'timeout',
        'elapsedSeconds': 3.0, 'budgetSeconds': 3.0,
    }
    assert 'SECRET' not in json.dumps(original.worker_diagnostic)


def test_worker_parse_error_is_not_misreported_as_wait_timeout():
    from concurrent.futures import Future
    import time
    future = Future()
    future.set_result('SECRET malformed worker output')
    with pytest.raises(PolicyBlocked) as caught:
        BatchTraffic._worker_output(future, ('pod', 'uid'), 'client', {'u0-ul'}, time.monotonic()+2)
    diagnostic = caught.value.worker_diagnostic
    assert diagnostic['substage'] == 'parse'
    assert diagnostic['errorCategory'] == 'blocked'
    assert 'SECRET' not in json.dumps(diagnostic)


def test_worker_diagnostic_is_reported_before_both_cleanup_sweeps():
    original = TimeoutError('SECRET')
    calls, failures = [], []
    def execute(pod, uid, args, timeout):
        role = args[4]
        calls.append(role)
        if role in ('ready', 'client_ready'): return 'READY'
        if role == 'release': return 'RELEASED'
        if role == 'client': raise original
        return ''
    def failure(token, phase, code, exits):
        assert 'cancel' not in calls
        failures.append((phase, code, exits))
        return True
    batch = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda _: True,
                         failure_reporter=failure, clock=lambda: 106)
    with pytest.raises(TimeoutError):
        batch.sample([binding()], token='a'*32, reserve=lambda *_: True)
    assert calls.count('cancel') == 4
    assert failures[0][:2] == ('client_measurement', 'batch.worker_failed')
    assert failures[0][2][0]['errorCategory'] == 'timeout'


def test_readiness_rejects_late_ready_even_if_transport_ignores_deadline(monkeypatch):
    from concurrent.futures import Future
    from types import SimpleNamespace
    import backend.onprem_batch_traffic as module
    mono = [100.0]
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: mono[0]))
    def run(*_, **kwargs):
        assert kwargs['deadline'] == 108
        mono[0] = 108
        return 'READY'
    batch = BatchTraffic(execute=lambda *_: None, fence=lambda: True, native_guard=lambda _: True)
    with pytest.raises(PolicyBlocked, match='expired|deadline'):
        batch._wait_ready({('pod', 'uid'): []}, {('pod', 'uid'): Future()}, run, 'ready', 108)


def test_cancelled_readiness_does_not_dispatch():
    from concurrent.futures import Future
    import time
    calls = []
    batch = BatchTraffic(execute=lambda *_: None, fence=lambda: True, native_guard=lambda _: True,
                         cancelled=lambda: True)
    with pytest.raises(PolicyBlocked, match='cancelled'):
        batch._wait_ready({('pod', 'uid'): []}, {('pod', 'uid'): Future()},
                          lambda *a, **k: calls.append(a), 'ready', time.monotonic()+8)
    assert calls == []


def test_readiness_failure_still_runs_both_exact_cleanup_sweeps():
    calls = []
    def execute(pod, uid, args, timeout):
        calls.append((pod, uid, args[4], args[5]))
        if args[4] == 'ready': raise PolicyBlocked('readiness identity changed')
        return ''
    batch = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda _: True)
    with pytest.raises(PolicyBlocked, match='identity changed'):
        batch.sample([binding()], token='a'*32, reserve=lambda *_: True)
    assert len([c for c in calls if c[2] == 'cancel']) == 4
    assert not any(c[2] in ('client', 'release') for c in calls)
    assert all(c[3] == 'a'*32 for c in calls)


@pytest.mark.parametrize('start,finish', [(None,105),(99,None),(float('nan'),105),(99,float('nan')),(80,85),(106,111)])
def test_missing_stale_or_invalid_server_timestamps_fail(start,finish):
    jobs = build_jobs([binding()])
    records = {j.key:evidence(j) for j in jobs}
    records[jobs[0].key].update(receiverStartedAt=start,receiverFinishedAt=finish)
    with pytest.raises(PolicyBlocked): reduce_evidence(jobs,records,now=106)


def test_durable_reservation_precedes_every_remote_operation():
    calls=[]
    worker=BatchTraffic(execute=lambda *a:calls.append(a),fence=lambda:True,native_guard=lambda _:True)
    with pytest.raises(PolicyBlocked): worker.sample([binding()],token='a'*32,reserve=lambda *_:False)
    assert not calls


def test_recovery_only_cancels_exact_journaled_token_and_identities():
    calls=[]
    worker=BatchTraffic(execute=lambda *a:calls.append(a),fence=lambda:True,native_guard=lambda _:False)
    assert worker.recover([binding()],token='b'*32)['cleanupVerified']
    assert len(calls)==2
    assert all(call[2][4:6]==['cancel','b'*32] for call in calls)


def test_plan_rejects_pod_uid_epoch_conflict_and_duplicate_tun():
    first,second=binding(),binding(1)
    second['podUid']='00000000-0000-0000-0000-000000000003'
    with pytest.raises(PolicyBlocked): build_jobs([first,second])
    second=binding(1)
    second['tun']=first['tun']
    with pytest.raises(PolicyBlocked): build_jobs([first,second])


@pytest.mark.parametrize('field,value', [('sessionId','0'),('sessionId',1),('sessionId','256'),
    ('pfcpSeid','0'),('pfcpSeid',str(2**64)),('smContextRef','short-ref'),
    ('dnn','other'),('sst',2),('sd','000004'),('upf','upf-urllc'),('upfEpoch','unverified')])
def test_native_pdu_identity_is_mandatory(field,value):
    item=binding();item[field]=value
    with pytest.raises(PolicyBlocked): build_jobs([item])


def test_same_ip_tun_reconnect_cannot_replace_expected_pdu_identity():
    jobs=build_jobs([binding()]);records={j.key:evidence(j) for j in jobs}
    records[jobs[0].key]['job']=replace(jobs[0],session_id='99')
    with pytest.raises(PolicyBlocked): reduce_evidence(jobs,records,now=106)


def test_same_nas_session_and_ip_cannot_hide_changed_pfcp_seid():
    jobs=build_jobs([binding()]);records={j.key:evidence(j) for j in jobs}
    records[jobs[0].key]['job']=replace(jobs[0],pfcp_seid='99')
    with pytest.raises(PolicyBlocked): reduce_evidence(jobs,records,now=106)


def test_actual_pilot34_serialized_epoch_is_preserved_exactly():
    # Actual failed pilot public snapshot, not an invented normalized netns ABI.
    item=binding()
    item.update(ip='10.101.0.4',podUid='346a0a75-7ae1-478d-bc1d-1da220a85bdc',
                sessionId='1',pfcpSeid='2',
                smContextRef='urn:uuid:af8136d9-743f-487c-9425-b7f65dd196dd',
                upfEpoch='866c449f-301f-4d96-a589-6b16dd7d9248:net:[4026532325]:6:90131656-5f8b-4452-a612-e55e42372740')
    jobs=build_jobs([item])
    assert {j.upf_epoch for j in jobs} == {item['upfEpoch']}
    for invalid in (item['upfEpoch'].replace('net:[4026532325]','4026532325'),
                    item['upfEpoch'].replace('net:[4026532325]','net:[0]'),
                    item['upfEpoch'].replace(':6:',':0:')):
        item['upfEpoch']=invalid
        with pytest.raises(PolicyBlocked): build_jobs([item])
