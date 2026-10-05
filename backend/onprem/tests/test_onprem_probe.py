from backend.onprem.evidence.probe import fresh_probe_epoch


def test_probe_epoch_allows_bounded_cross_host_clock_skew():
    assert fresh_probe_epoch(101.5, 99.5, 100.0)
    assert fresh_probe_epoch(104.0, 99.5, 100.0)
    assert fresh_probe_epoch(105.0, 99.5, 100.0)
    assert not fresh_probe_epoch(105.1, 99.5, 100.0)
    assert not fresh_probe_epoch(84.9, 84.0, 100.0)
