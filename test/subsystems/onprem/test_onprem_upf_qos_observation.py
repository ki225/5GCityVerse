"""Actual proc read and stable snapshot requirements; no live kernel claims."""
import io
from pathlib import Path

import pytest

from backend.onprem.integrations.upf import KernelReader, ObservationError, UpfCollector
from test.subsystems.onprem.test_onprem_upf import Reader


@pytest.mark.parametrize('raw,expected', [(b'QoS Enable: 1\n', 'QoS Enable: 1'),
                                          (b'QoS Enable: 0', 'QoS Enable: 0')])
def test_proc_read_is_read_only_bounded(monkeypatch, raw, expected):
    def open_proc(path, mode):
        assert path.as_posix() == '/proc/gtp5g/qos' and mode == 'rb'
        return io.BytesIO(raw)
    monkeypatch.setattr(Path, 'open', open_proc)
    assert KernelReader().qos_readback() == expected


@pytest.mark.parametrize('raw', [b'', b'1', b'QoS Enable: 2\n', b'QoS Enable: 1\nextra',
                               b'QoS Enable: 1\n' * 10, b'\xff'])
def test_proc_malformed_rejected(monkeypatch, raw):
    monkeypatch.setattr(Path, 'open', lambda *args: io.BytesIO(raw))
    with pytest.raises(ObservationError):
        KernelReader().qos_readback()


@pytest.mark.parametrize('enabled', [False, True])
def test_observation_is_tied_to_stable_snapshot(enabled):
    reader = Reader()
    reader.qos_readback = lambda: f'QoS Enable: {int(enabled)}'
    result = UpfCollector('upf-embb', reader).collect()
    qos = result['qosObservation']
    assert result['available'] and qos['available']
    assert qos['enabled'] is enabled
    assert qos['observedAt'] == result['observedAt'] and qos['epoch'] == result['epoch']


@pytest.mark.parametrize('failure', ['missing', 'denied', 'malformed', 'changed'])
def test_unavailable_does_not_fabricate_enabled_or_hide_sessions(failure):
    reader = Reader()
    if failure == 'denied':
        def deny():
            raise PermissionError('denied')
        reader.qos_readback = deny
    elif failure == 'malformed':
        reader.qos_readback = lambda: 'enabled'
    elif failure == 'changed':
        values = iter(['QoS Enable: 1', 'QoS Enable: 0'])
        reader.qos_readback = lambda: next(values)
    result = UpfCollector('upf-embb', reader).collect()
    assert result['available'] and result['sessions']
    qos = result['qosObservation']
    assert not qos['available'] and qos['errors']
    assert all(qos[k] is None for k in ('readback', 'enabled', 'observedAt', 'epoch'))


def test_changed_kernel_identity_cannot_publish_qos():
    reader = Reader()
    reader.qos_readback = lambda: 'QoS Enable: 1'
    original = reader.identity
    identities = iter([original(), {**original(), 'netns': 'net:[99]'}])
    reader.identity = lambda: next(identities)
    result = UpfCollector('upf-embb', reader).collect()
    assert not result['available'] and not result['qosObservation']['available']
