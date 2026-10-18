"""Native snapshot contention must not create unbounded obsolete work."""
import time

import pytest

from backend.onprem.integrations import upf
from test.subsystems.onprem.test_onprem_upf import Reader


def test_busy_reader_returns_unavailable_within_original_budget_without_touching_kernel():
    reader = Reader()
    def forbidden():
        raise AssertionError('must not touch kernel while another reader owns the lock')
    reader.identity = forbidden
    collector = upf.UpfCollector('upf-embb', reader, max_snapshot_seconds=.03)
    collector.lock.acquire()
    start = time.monotonic()
    try:
        result = collector.collect()
        assert .02 <= time.monotonic() - start < .5
        assert collector.lock.locked()  # Must not release someone else's lock.
        assert result['available'] is False and result['observedAt'] is None
        assert result['sessions'] == result['pdrs'] == result['qers'] == []
        assert result['qosObservation']['available'] is False
        assert result['errors'] == ['Kernel snapshot collector is busy; observation budget expired']
    finally:
        collector.lock.release()


@pytest.mark.parametrize('lock_delay,expected_calls', [(.04, ['identity', 'dump']), (.06, [])])
def test_queue_time_counts_toward_snapshot_and_expired_work_stops(monkeypatch, lock_delay, expected_calls):
    clock, calls = [100.], []
    monkeypatch.setattr(upf.time, 'monotonic', lambda: clock[0])
    reader = Reader()
    old_identity, old_dump = reader.identity, reader.dump
    def identity():
        calls.append('identity'); clock[0] += .006
        return old_identity()
    def dump():
        calls.append('dump'); clock[0] += .006
        return old_dump()
    reader.identity, reader.dump = identity, dump
    collector = upf.UpfCollector('upf-embb', reader, max_snapshot_seconds=.05)
    class DelayedLock:
        released = False
        def acquire(self, *, timeout):
            assert 0 < timeout <= .05
            clock[0] += lock_delay
            return True
        def release(self): self.released = True
    collector.lock = DelayedLock()
    result = collector.collect()
    assert calls == expected_calls and collector.lock.released
    assert result['available'] is False and result['observedAt'] is None
    assert result['sessions'] == result['qers'] == []
    assert result['errors'] == ['Kernel observation exceeded freshness budget']


def test_unexpected_reader_failure_releases_lock_without_promoting_evidence():
    reader = Reader()
    def unexpected(): raise RuntimeError('synthetic unexpected failure')
    reader.identity = unexpected
    collector = upf.UpfCollector('upf-embb', reader)
    with pytest.raises(RuntimeError, match='synthetic unexpected failure'):
        collector.collect()
    assert collector.lock.acquire(blocking=False)
    collector.lock.release()


def test_ordinary_raw_identity_rules_and_qos_shape_are_unchanged(monkeypatch):
    monkeypatch.setattr(upf, 'utc', lambda: '2026-10-17T00:00:00+00:00')
    reader = Reader()
    collector = upf.UpfCollector('upf-embb', reader)
    first = collector.collect()
    assert first['available'] is True
    assert collector.collect() == first
