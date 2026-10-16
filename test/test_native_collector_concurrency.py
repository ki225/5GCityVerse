"""Native RAN and TUN reads share the bounded capture window."""
from threading import Barrier, Lock

import pytest

from backend.onprem.tests.test_onprem_collector import fixture_collector
from backend.onprem.runtime.ue import EvidenceUnavailable


@pytest.mark.parametrize('fail', [False, True])
def test_ran_and_tun_reads_overlap_and_drain_on_failure(tmp_path, fail):
    collector, _, _, _ = fixture_collector(tmp_path)
    barrier, lock, done = Barrier(2), Lock(), []
    original = collector.prober.probe_many
    def ran(_):
        barrier.wait(timeout=2)
        with lock:
            done.append('ran')
        return {}
    def probe(*args, **kwargs):
        barrier.wait(timeout=2)
        try:
            if fail:
                raise EvidenceUnavailable('fixture unavailable')
            return original(*args, **kwargs)
        finally:
            with lock:
                done.append('probe')
    collector._gnb = ran
    collector.prober.probe_many = probe
    if fail:
        with pytest.raises(EvidenceUnavailable, match='ue_tun_probes'):
            collector.observe(1)
    else:
        result = collector.observe(1)
        assert len(result['ues']) == 1 and result['captureDurationMs'] < 12000
    assert set(done) == {'ran', 'probe'}
