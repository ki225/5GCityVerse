"""Deterministic offline concurrency tests; no native commands are executed."""
import base64
from copy import deepcopy
import json
import threading

import pytest
import backend.onprem.scenarios.batch_traffic as module
from backend.onprem.tests.test_onprem_batch_traffic import binding, evidence


def fixture(monkeypatch, *, native_fail=False, cleanup_fail=False,
            checkpoint_fail=False, stale=False, observer_fail=False):
    bindings = [binding()]
    jobs = module.build_jobs(bindings)
    checkpoint = threading.Event()
    native_enter = threading.Event()
    cleanup_enter = threading.Event()
    native_done = threading.Event()
    events, cancel_calls, raw_copies, reducers, threads = [], [], [], [], []
    clock = [106.0]
    native_calls = [0]
    original = RuntimeError('native causal failure')
    original_reduce = module.reduce_evidence

    def execute(pod, uid, argv, timeout):
        role = argv[4]
        if role in ('ready', 'client_ready'):
            return 'READY'
        if role == 'release':
            return 'RELEASED'
        if role == 'cancel':
            cancel_calls.append((pod, uid))
            if not checkpoint_fail:
                assert checkpoint.is_set()
                cleanup_enter.set()
                assert native_enter.wait(3)
            if cleanup_fail:
                raise OSError('cancel failed')
            return ''
        lines = []
        for job in jobs:
            report = evidence(job)['client' if role == 'client' else 'server']
            encoded = base64.b64encode(json.dumps(report).encode()).decode()
            lines.append(f'BATCHv1\t{job.key}\t100\t105\t0\t{encoded}')
        return '\n'.join(lines)

    def native(_):
        native_calls[0] += 1
        if native_calls[0] == 1:
            return True
        native_enter.set()
        assert cleanup_enter.wait(3), 'native and exact cleanup must overlap'
        if stale:
            clock[0] = 120
        native_done.set()
        if native_fail:
            raise original
        return True

    def receipt(token, phase, records, diagnostics):
        if phase == 'native_postflight':
            assert len(records) == 2 and all('server' in r for r in records.values())
            raw_copies.append(deepcopy(records))
            if checkpoint_fail:
                return False
            checkpoint.set()
        return True

    def observer(event, at):
        events.append(event)
        threads.append(threading.current_thread())
        if observer_fail:
            raise RuntimeError('observer failed')

    def reducer(*args, **kwargs):
        assert native_done.is_set() and events[-1] == 'sweep2_end'
        assert args[1] == raw_copies[0]
        reducers.append(kwargs['now'])
        return original_reduce(*args, **kwargs)

    monkeypatch.setattr(module, 'reduce_evidence', reducer)
    batch = module.BatchTraffic(execute=execute, fence=lambda: True,
        native_guard=native, diagnostic_reporter=receipt,
        cleanup_observer=observer, clock=lambda: clock[0])
    return batch, bindings, events, cancel_calls, reducers, threads, original


def run(case):
    batch, bindings, *_ = case
    return batch.sample(bindings, token='a'*32, reserve=lambda *_: True)


def closed(case):
    _, _, events, calls, _, threads, _ = case
    assert events == ['sweep1_begin', 'sweep1_end', 'workers_joined', 'sweep2_begin', 'sweep2_end']
    assert len(calls) == 4 and len(set(calls)) == 2
    assert all(t is threading.current_thread() or not t.is_alive() for t in threads)


def test_paired_durable_raw_before_overlap_reducers_after_both_no_orphan(monkeypatch):
    case = fixture(monkeypatch)
    assert run(case)['cleanupVerified'] is True
    assert case[4] == [106, 106]
    closed(case)


@pytest.mark.parametrize('cleanup_fail,observer_fail', [(True, False), (False, True), (True, True)])
def test_native_failure_priority_retains_cleanup_doubt(monkeypatch, cleanup_fail, observer_fail):
    case = fixture(monkeypatch, native_fail=True, cleanup_fail=cleanup_fail, observer_fail=observer_fail)
    with pytest.raises(RuntimeError) as caught:
        run(case)
    assert caught.value is case[-1] and caught.value.cleanup_errors
    assert case[4] == []
    closed(case)


def test_cleanup_failure_blocks_reducer(monkeypatch):
    case = fixture(monkeypatch, cleanup_fail=True)
    with pytest.raises(module.BatchBlocked) as caught:
        run(case)
    assert caught.value.code == 'batch.cleanup_unverified'
    assert case[4] == []
    closed(case)


def test_first_immutable_checkpoint_failure_only_synchronous_fallback(monkeypatch):
    case = fixture(monkeypatch, checkpoint_fail=True)
    with pytest.raises(module.BatchBlocked) as caught:
        run(case)
    assert caught.value.code == 'batch.failure_persistence_failed'
    assert case[4] == []
    closed(case)
    assert all(t is threading.current_thread() for t in case[5])


def test_parallelism_does_not_accept_fifteen_second_evidence(monkeypatch):
    case = fixture(monkeypatch, stale=True)
    with pytest.raises(module.BatchBlocked) as caught:
        run(case)
    assert caught.value.code == 'batch.window_unverified'
    assert case[4] == [120]
    closed(case)


def test_cleanup_submission_failure_falls_back_once_and_preserves_cause(monkeypatch):
    case = fixture(monkeypatch, checkpoint_fail=True)
    # Permit durable checkpoint, but no native postflight will be reached.
    case[0].diagnostic_reporter = lambda *args: True
    real_pool = module.ThreadPoolExecutor
    original = OSError('thread submission unavailable')
    class Pool(real_pool):
        def submit(self, fn, *args, **kwargs):
            if self._max_workers == 1:
                raise original
            return super().submit(fn, *args, **kwargs)
    monkeypatch.setattr(module, 'ThreadPoolExecutor', Pool)
    with pytest.raises(OSError) as caught:
        run(case)
    assert caught.value is original
    closed(case)
    assert all(t is threading.current_thread() for t in case[5])


def test_real_worker_join_precedes_second_sweep_even_join_reports_error(monkeypatch):
    case = fixture(monkeypatch, native_fail=True)
    real_pool = module.ThreadPoolExecutor
    worker_joined = threading.Event()
    class Pool(real_pool):
        def shutdown(self, wait=True, *, cancel_futures=False):
            super().shutdown(wait=wait, cancel_futures=cancel_futures)
            if self._max_workers == 2:
                assert wait is True
                worker_joined.set()
                raise OSError('join receipt failed after actual join')
    monkeypatch.setattr(module, 'ThreadPoolExecutor', Pool)
    original_observer = case[0].cleanup_observer
    def observer(event, at):
        if event == 'sweep2_begin':
            assert worker_joined.is_set()
        original_observer(event, at)
    case[0].cleanup_observer = observer
    with pytest.raises(RuntimeError) as caught:
        run(case)
    assert caught.value is case[-1]
    assert 'workers_join_failed' in caught.value.cleanup_errors
    assert case[2] == ['sweep1_begin','sweep1_end','sweep2_begin','sweep2_end']
    assert len(case[3]) == 4
    assert all(not t.is_alive() for t in case[5])


def test_v2_keeps_sequential_native_reduce_cleanup_and_unmutated_raw(monkeypatch):
    from backend.onprem.tests.test_onprem_batch_commissioning import fixture as v2_fixture
    jobs, records = v2_fixture()
    events, saved = [], []
    native_calls = [0]
    real_reduce = module.reduce_evidence
    def execute(pod, uid, argv, timeout):
        role = argv[4]
        if role in ('ready','client_ready'): return 'READY'
        if role == 'release': return 'RELEASED'
        if role == 'cancel':
            assert events[:2] == ['native', 'reduce']
            return ''
        lines = []
        for job in jobs:
            row = records[job.key]
            report = row['client' if role == 'client' else 'server']
            encoded = base64.b64encode(json.dumps(report).encode()).decode()
            lines.append(f'BATCHv1\t{job.key}\t100\t110.3\t0\t{encoded}')
        return '\n'.join(lines)
    def native(_):
        native_calls[0] += 1
        if native_calls[0] == 2:
            assert not events
            events.append('native')
        return True
    def receipt(token, phase, raw, diagnostics):
        if phase == 'native_postflight': saved.append(deepcopy(raw))
        return True
    def reducer(*args, **kwargs):
        assert args[1] == saved[0]
        events.append('reduce')
        return real_reduce(*args, **kwargs)
    def observer(event, at):
        assert threading.current_thread() is threading.main_thread()
        events.append(event)
    monkeypatch.setattr(module, 'reduce_evidence', reducer)
    batch = module.BatchTraffic(execute=execute, fence=lambda: True, native_guard=native,
        diagnostic_reporter=receipt, failure_reporter=lambda *args: True,
        cleanup_observer=observer, clock=lambda: 111)
    result = batch.sample([binding(0),binding(1)], token='a'*32,
        reserve=lambda *args: True, aggregate_kbps=8000, profile=module.COMMISSIONING_PROFILE)
    assert result['cleanupVerified'] is True
    assert events == ['native','reduce','sweep1_begin','sweep1_end','workers_joined',
                      'sweep2_begin','sweep2_end','reduce']
