"""Parallel cleanup and durable diagnostics do not relax measurement guards."""
import base64
import json
import threading
import time

import pytest

from backend.onprem.scenarios.batch_traffic import BatchTraffic, BatchBlocked, build_jobs
from backend.onprem.tests.test_onprem_batch_traffic import binding, evidence


def test_parallel_cancel_is_bounded_drains_errors_and_fences_every_identity():
    lock = threading.Lock()
    state = dict(active=0, maximum=0, fences=0)
    finished = []
    def fence():
        with lock:
            state['fences'] += 1
        return True
    def execute(pod, uid, argv, timeout):
        assert argv[4:6] == ['cancel', 'a'*32] and timeout == 38
        with lock:
            state['active'] += 1
            state['maximum'] = max(state['maximum'], state['active'])
        time.sleep(.04 if pod != 'p0' else .12)
        with lock:
            state['active'] -= 1
            finished.append(pod)
        if pod == 'p1':
            raise RuntimeError('one failed Pod')
    worker = BatchTraffic(execute=execute, fence=fence, native_guard=lambda _: True)
    identities = [(f'p{i}', f'uid{i}') for i in range(8)]
    assert worker._cancel_all(identities + identities, 'a'*32) == [('p1', 'uid1')]
    assert sorted(finished) == [f'p{i}' for i in range(8)]
    assert state == dict(active=0, maximum=8, fences=8)


def test_parallel_cancel_fence_failure_never_executes_but_drains():
    calls = []
    worker = BatchTraffic(execute=lambda *a: calls.append(a), fence=lambda: False, native_guard=lambda _: True)
    assert len(worker._cancel_all([(str(i),str(i)) for i in range(8)], 'a'*32)) == 8
    assert calls == []


def test_final_freshness_failure_keeps_original_raw_before_cancel_and_numeric_times():
    jobs = build_jobs([binding()])
    now, events, checkpoints = [106.0], [], []
    def execute(pod, uid, argv, timeout):
        role = argv[4]
        events.append(role)
        if role in ('ready', 'client_ready'): return 'READY'
        if role == 'release': return 'RELEASED'
        if role == 'cancel':
            now[0] = 121
            return ''
        return '\n'.join('BATCHv1\t%s\t100\t105\t0\t%s' % (j.key, base64.b64encode(
            json.dumps(evidence(j)['client' if role == 'client' else 'server']).encode()).decode()) for j in jobs)
    def diagnostic(token, phase, records, numbers):
        events.append('diagnostic:' + phase)
        checkpoints.append((phase, json.loads(json.dumps({k:{n:v for n,v in r.items() if n!='job'} for k,r in records.items()})), numbers))
        return True
    worker = BatchTraffic(execute=execute, fence=lambda:True, native_guard=lambda _:True,
                          clock=lambda:now[0], diagnostic_reporter=diagnostic)
    with pytest.raises(BatchBlocked) as error:
        worker.sample([binding()], token='a'*32, reserve=lambda *_:True)
    assert error.value.code == 'batch.window_unverified'
    assert events.index('diagnostic:native_postflight') < events.index('cancel')
    assert checkpoints[0][1] == checkpoints[-1][1]
    assert checkpoints[-1][2]['observerNow'] == 121
    assert checkpoints[-1][2]['finishedAtMin'] == 105


def test_diagnostic_failure_still_cleans_and_keeps_causal_failure():
    events=[]
    def execute(pod, uid, argv, timeout):
        events.append(argv[4])
        if argv[4]=='ready': return 'READY'
        if argv[4]=='cancel': return ''
        raise BatchBlocked('batch.worker_failed','causal worker failure')
    worker=BatchTraffic(execute=execute,fence=lambda:True,native_guard=lambda _:True,
                        diagnostic_reporter=lambda *_:False, failure_reporter=lambda *_:False)
    with pytest.raises(BatchBlocked) as error:
        worker.sample([binding()],token='a'*32,reserve=lambda *_:True)
    assert error.value.code in {'batch.worker_failed','batch.receiver_readiness_failed'}
    assert error.value.diagnostic_persistence_failed is True
    assert events.count('cancel')==4
