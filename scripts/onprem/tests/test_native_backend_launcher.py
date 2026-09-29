"""Offline launcher tests: no live subprocess or Kubernetes mutation."""
import hashlib
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

spec = importlib.util.spec_from_file_location('native_launcher', Path(__file__).parents[1] / 'start_native_backend.py')
launcher = importlib.util.module_from_spec(spec)
spec.loader.exec_module(launcher)


def setup(monkeypatch, tmp_path):
    monkeypatch.setattr(launcher, 'LAB', tmp_path)
    (tmp_path / 'bin').mkdir()
    (tmp_path / 'bin/kubectl.exe').write_bytes(b'test fixture')
    (tmp_path / 'bin/kubectl.exe.sha256').write_text(hashlib.sha256(b'test fixture').hexdigest())
    for filename in ('kubeconfig', 'groups.json', 'python.exe'):
        (tmp_path / filename).write_text('fixture')
    args = ['--kubeconfig', str(tmp_path / 'kubeconfig'), '--credentials', str(tmp_path / 'groups.json'), '--python', str(tmp_path / 'python.exe'), '--check-only']
    services = {'items': [{'metadata': {'name': service}, 'spec': {'ports': [{'port': remote}]}} for service, remote, _ in {**launcher.FORWARDS, **launcher.POLICY_FORWARDS}.values()]}
    calls = []
    def get(command, **kwargs):
        calls.append(command)
        if any(str(part).endswith('pfcp_preflight.py') for part in command):
            return json.dumps({'associations': {name: {'uid': name} for name in ('upf-embb','upf-urllc','upf-mmtc','upf-v2x')}})
        return json.dumps(services)
    monkeypatch.setattr(launcher.subprocess, 'check_output', get)
    monkeypatch.setattr(launcher.subprocess, 'Popen', lambda *a, **k: pytest.fail('check-only may not start any process'))
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def bind(self, address): assert address[0] == '127.0.0.1'
    monkeypatch.setattr(launcher.socket, 'socket', Socket)
    return args, calls, services


def test_checks_explicit_context_service_ports_without_launch(monkeypatch, tmp_path):
    args, calls, _ = setup(monkeypatch, tmp_path)
    launcher.main(args)
    assert calls[0][1:5] == ['--kubeconfig', str(tmp_path / 'kubeconfig'), '--context', 'cityverse-kubeadm-lab']
    assert calls[0][-4:] == ['get', 'services', '-o', 'json']


def test_checksum_mismatch_prevents_any_api_call(monkeypatch, tmp_path):
    args, calls, _ = setup(monkeypatch, tmp_path)
    (tmp_path / 'bin/kubectl.exe').write_bytes(b'corrupt')
    with pytest.raises(SystemExit, match='checksum mismatch'): launcher.main(args)
    assert calls == []


def test_missing_pfcp_association_prevents_launch(monkeypatch, tmp_path):
    args, _, services = setup(monkeypatch, tmp_path)
    def get(command, **kwargs):
        if any(str(part).endswith('pfcp_preflight.py') for part in command):
            return json.dumps({'associations': {}})
        return json.dumps(services)
    monkeypatch.setattr(launcher.subprocess, 'check_output', get)
    with pytest.raises(RuntimeError, match='four'):
        launcher.main(args)


def test_absent_service_stops_without_launch(monkeypatch, tmp_path):
    args, _, services = setup(monkeypatch, tmp_path)
    services['items'].pop(0)
    with pytest.raises(SystemExit, match='service/port absent'): launcher.main(args)


def test_unbounded_or_invalid_attempt_timeout_is_rejected(monkeypatch, tmp_path):
    args, calls, _ = setup(monkeypatch, tmp_path)
    with pytest.raises(SystemExit): launcher.main(args + ['--ue-timeout-seconds', '0'])
    assert calls == []


def test_policy_forwards_use_actual_service_ports_and_require_both(monkeypatch, tmp_path):
    args, _, services = setup(monkeypatch, tmp_path)
    assert launcher.POLICY_FORWARDS['pcf'] == ('cityverse-free5gc-pcf-service', 8080, 18082)
    assert launcher.POLICY_FORWARDS['callback'] == ('cityverse-af-callback', 9082, 19092)
    launcher.main(args + ['--policy-forwards', '--enable-traffic'])
    services['items'].pop()
    with pytest.raises(SystemExit, match='cityverse-af-callback:9082'):
        launcher.main(args + ['--policy-forwards'])


@pytest.mark.parametrize('enabled', [False, True])
def test_traffic_flag_explicit_no_secret_or_policy_mutation(monkeypatch, tmp_path, enabled):
    args, _, _ = setup(monkeypatch, tmp_path)
    captured = []
    def start(command, **kwargs):
        captured.append((command, kwargs['env']))
        raise KeyboardInterrupt  # bounded test, no real child process
    monkeypatch.setattr(launcher.subprocess, 'Popen', start)
    launcher.main([arg for arg in args if arg != '--check-only'] + (['--enable-traffic', '--policy-forwards'] if enabled else []))
    command, env = captured[0]
    assert env['CITYVERSE_ONPREM_TRAFFIC_ENABLED'] == str(enabled).lower()
    assert env['CITYVERSE_ONPREM_UE_MUTATIONS_ENABLED'] == 'false'
    assert command[-5:-3] == ['port-forward', '--address']
    assert '127.0.0.1' in command
    assert not any('token' in part.lower() or '/admin/' in part for part in command)
