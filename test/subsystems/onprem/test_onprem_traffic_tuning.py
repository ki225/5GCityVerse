import socket

import pytest

from backend.onprem.policy.errors import PolicyBlocked
from backend.onprem.traffic.tuning import (
    DEFAULT_TUNING, tuning_from_environment, validate_tuning,
    verify_host_socket_tuning, verify_report_tuning)


@pytest.mark.parametrize('size', [0, 65536, 212992, 1048576])
@pytest.mark.parametrize('gsro', [True, False])
def test_tuning_accepts_bounded_explicit_settings(size, gsro):
    assert validate_tuning({'udpGsro': gsro, 'socketBufferBytes': size}) == {
        'udpGsro': gsro, 'socketBufferBytes': size}


@pytest.mark.parametrize('size', [True, False, None, '1048576', 1., -1, 1, 65535, 1048577, 4194304])
def test_tuning_rejects_invalid_or_excessive_buffer(size):
    with pytest.raises(PolicyBlocked):
        validate_tuning({'udpGsro': True, 'socketBufferBytes': size})


@pytest.mark.parametrize('value', [None, {}, {'udpGsro': 1, 'socketBufferBytes': 0},
    {'udpGsro': 'true', 'socketBufferBytes': 0}, {**DEFAULT_TUNING, 'extra': 1}])
def test_tuning_rejects_ambiguous_schema(value):
    with pytest.raises(PolicyBlocked): validate_tuning(value)


def test_environment_defaults_and_ab_controls():
    assert tuning_from_environment({}) == DEFAULT_TUNING == {
        'udpGsro': False, 'socketBufferBytes': 1048576}
    assert tuning_from_environment({'CITYVERSE_ONPREM_TRAFFIC_UDP_GSRO': 'true'}) == {
        'udpGsro': True, 'socketBufferBytes': 1048576}
    assert tuning_from_environment({'CITYVERSE_ONPREM_TRAFFIC_UDP_GSRO': 'false',
        'CITYVERSE_ONPREM_TRAFFIC_SOCKET_BUFFER_BYTES': '0'}) == {'udpGsro': False, 'socketBufferBytes': 0}


@pytest.mark.parametrize('env', [
    {'CITYVERSE_ONPREM_TRAFFIC_UDP_GSRO': 'TRUE'},
    {'CITYVERSE_ONPREM_TRAFFIC_UDP_GSRO': '1'},
    {'CITYVERSE_ONPREM_TRAFFIC_SOCKET_BUFFER_BYTES': '1M'},
    {'CITYVERSE_ONPREM_TRAFFIC_SOCKET_BUFFER_BYTES': ' 1048576'},
    {'CITYVERSE_ONPREM_TRAFFIC_SOCKET_BUFFER_BYTES': '１２３'},
    {'CITYVERSE_ONPREM_TRAFFIC_SOCKET_BUFFER_BYTES': '-1'}])
def test_environment_rejects_implicit_or_malformed_configuration(env):
    with pytest.raises(PolicyBlocked): tuning_from_environment(env)


@pytest.mark.parametrize('fault', [None, 'clamped', 'unsupported', 'gro_unknown'])
def test_host_socket_probe_does_not_bind_or_send_and_fails_closed(monkeypatch, fault):
    calls = []
    class Probe:
        def __enter__(self): return self
        def __exit__(self, *args): calls.append('closed')
        def setsockopt(self, level, option, value):
            calls.append((level, option, value))
            if fault == 'unsupported' and option == 103: raise OSError('unsupported')
        def getsockopt(self, level, option):
            return (1048576 if fault == 'clamped' else 2097152) if level == socket.SOL_SOCKET else (
                1200 if option == 103 else 0 if fault == 'gro_unknown' else 1)
    monkeypatch.setattr(socket, 'socket', lambda *args: Probe())
    if fault:
        with pytest.raises(PolicyBlocked): verify_host_socket_tuning({**DEFAULT_TUNING, 'udpGsro': True})
    else:
        verify_host_socket_tuning({**DEFAULT_TUNING, 'udpGsro': True})
        assert len(calls) == 5
    assert calls[-1] == 'closed'


def test_default_buffer_probe_does_not_request_udp_offload(monkeypatch):
    calls = []
    class Probe:
        def __enter__(self): return self
        def __exit__(self, *args): calls.append('closed')
        def setsockopt(self, level, option, value):
            assert level == socket.SOL_SOCKET and option in (socket.SO_SNDBUF, socket.SO_RCVBUF)
            assert value == 1048576
            calls.append(option)
        def getsockopt(self, level, option):
            assert level == socket.SOL_SOCKET
            return 2097152
    monkeypatch.setattr(socket, 'socket', lambda *args: Probe())
    verify_host_socket_tuning(tuning_from_environment({}))
    assert calls == [socket.SO_SNDBUF, socket.SO_RCVBUF, 'closed']


@pytest.mark.parametrize('fault', [None, 'missing', 'wrong_request', 'clamped', 'bool', 'string'])
def test_report_requires_actual_unclamped_socket_buffers(fault):
    report = {'start': {'sock_bufsize': 1048576, 'sndbuf_actual': 2097152, 'rcvbuf_actual': 2097152}}
    if fault == 'missing': del report['start']['rcvbuf_actual']
    elif fault == 'wrong_request': report['start']['sock_bufsize'] = 0
    elif fault == 'clamped': report['start']['sndbuf_actual'] = 425984
    elif fault == 'bool': report['start']['sndbuf_actual'] = True
    elif fault == 'string': report['start']['sndbuf_actual'] = '2097152'
    if fault:
        with pytest.raises(PolicyBlocked): verify_report_tuning(report, DEFAULT_TUNING)
    else: verify_report_tuning(report, DEFAULT_TUNING)


def test_ab_disabled_buffers_do_not_require_explicit_buffer_json():
    verify_report_tuning({}, {'udpGsro': False, 'socketBufferBytes': 0})
