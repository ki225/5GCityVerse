"""Concurrent readers share native work, without caching or renewing evidence."""
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event, Lock

import pytest

from backend.onprem.evidence import collector as module
from backend.onprem.runtime.ue import EvidenceUnavailable


def collector(capture):
    value = module.NativeCollector.__new__(module.NativeCollector)
    value._observation_lock, value._observation_flights = Lock(), {}
    value._observe = capture
    return value


@pytest.mark.parametrize('failure', [False, True])
def test_concurrent_same_capture_runs_once_and_never_reuses_finished_result(monkeypatch, failure):
    entered, joined, release = Event(), Event(), Event()
    calls = []
    source = {'observedAt': '2000-01-01T00:00:00+00:00', 'sources': {'ue': {'uid': 'original'}}}
    def capture(generation, *, release_only):
        calls.append((generation, release_only))
        entered.set()
        assert release.wait(2)
        if failure: raise EvidenceUnavailable('synthetic native failure')
        return source
    real_wait = module.wait
    def observed_wait(*args, **kwargs):
        joined.set()
        return real_wait(*args, **kwargs)
    monkeypatch.setattr(module, 'wait', observed_wait)
    value = collector(capture)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(value.observe, 98)
        assert entered.wait(2)
        second = pool.submit(value.observe, 98)
        assert joined.wait(2)
        release.set()
        if failure:
            for future in (first, second):
                with pytest.raises(EvidenceUnavailable, match='synthetic native failure'):
                    future.result(timeout=2)
        else:
            a, b = first.result(timeout=2), second.result(timeout=2)
            assert a == b == source
            a['sources']['ue']['uid'] = 'mutated'
            assert b['sources']['ue']['uid'] == source['sources']['ue']['uid'] == 'original'
    assert calls == [(98, False)] and not value._observation_flights
    if failure:
        with pytest.raises(EvidenceUnavailable): value.observe(98)
    else:
        assert value.observe(98) == source
    assert calls == [(98, False), (98, False)]


def test_generation_and_release_mode_are_separate_native_captures():
    calls, capture_lock = [], Lock()
    all_entered, release = Event(), Event()
    def capture(generation, *, release_only):
        with capture_lock:
            calls.append((generation, release_only))
            if len(calls) == 3: all_entered.set()
        assert release.wait(2)
        return {'generation': generation, 'releaseOnly': release_only}
    value = collector(capture)
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [pool.submit(value.observe, 98), pool.submit(value.observe, 99),
                   pool.submit(value.observe_release, 98)]
        assert all_entered.wait(2)
        release.set()
        assert [f.result(timeout=2) for f in futures] == [
            {'generation': 98, 'releaseOnly': False}, {'generation': 99, 'releaseOnly': False},
            {'generation': 98, 'releaseOnly': True}]
    assert set(calls) == {(98, False), (99, False), (98, True)}


@pytest.mark.parametrize('late_completed', [False, True])
def test_waiter_deadline_cannot_cancel_leader_or_accept_late_result(monkeypatch, late_completed):
    clock = [100.]
    monkeypatch.setattr(module.time, 'monotonic', lambda: clock[0])
    value = collector(lambda *_a, **_kw: pytest.fail('must join the active capture'))
    flight = Future()
    value._observation_flights[(98, False)] = flight
    def wait(*args, **kwargs):
        assert kwargs['timeout'] == 12
        clock[0] = 112.01
        if late_completed:
            flight.set_result({'observedAt': 'original-clock'})
            return {flight}, set()
        return set(), {flight}
    monkeypatch.setattr(module, 'wait', wait)
    with pytest.raises(EvidenceUnavailable, match='wait exceeded deadline'):
        value.observe(98)
    assert not flight.cancelled()


@pytest.mark.parametrize('generation', [None, True, '98', -1, 1.5])
def test_invalid_generation_never_dispatches_or_joins(generation):
    value = collector(lambda *_a, **_kw: pytest.fail('no native call for invalid generation'))
    with pytest.raises(EvidenceUnavailable, match='No matching durable generation'):
        value.observe(generation)
