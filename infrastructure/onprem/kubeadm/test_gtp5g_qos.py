import io
from types import SimpleNamespace
from pathlib import Path
from unittest.mock import patch
import pytest
import gtp5g_qos as qos
import kvm_lab


@pytest.mark.parametrize('raw,value', [(b'QoS Enable: 0\n', 0), (b'QoS Enable: 1\n', 1)])
def test_real_read_contract(monkeypatch, raw, value):
    monkeypatch.setattr(qos.socket, 'gethostname', lambda: 'cv5g-upf')
    monkeypatch.setattr(Path, 'read_text', lambda p, **kw: '0.10.1' if p == qos.MODULE else 'boot-id')
    monkeypatch.setattr(Path, 'open', lambda p, mode: io.BytesIO(raw))
    assert qos.observe()['value'] == value


def test_wrong_node_and_module_rejected(monkeypatch):
    monkeypatch.setattr(qos.socket, 'gethostname', lambda: 'other-node')
    with pytest.raises(RuntimeError, match='restricted'):
        qos.observe()
    monkeypatch.setattr(qos.socket, 'gethostname', lambda: 'cv5g-upf')
    monkeypatch.setattr(Path, 'read_text', lambda p, **kw: '0.9.14')
    with pytest.raises(RuntimeError, match='0.10.1'):
        qos.observe()


@pytest.mark.parametrize('raw', [b'1', b'QoS Enable: 2\n', b'QoS Enable: 1\nextra', b'x'*65])
def test_malformed_readback_rejected(monkeypatch, raw):
    monkeypatch.setattr(qos.socket, 'gethostname', lambda: 'cv5g-upf')
    monkeypatch.setattr(Path, 'read_text', lambda p, **kw: '0.10.1')
    monkeypatch.setattr(Path, 'open', lambda p, mode: io.BytesIO(raw))
    with pytest.raises(RuntimeError, match='Malformed'):
        qos.observe()


def test_write_exact_and_readback_required(monkeypatch):
    seen = []
    class Writer(io.BytesIO):
        def write(self, value):
            seen.append(value)
            return len(value)
    def opening(path, mode, **kwargs):
        assert path == qos.QOS and mode == 'wb' and kwargs == {'buffering': 0}
        return Writer()
    monkeypatch.setattr(Path, 'open', opening)
    before = dict(node='cv5g-upf', moduleVersion='0.10.1', bootId='a', value=0)
    monkeypatch.setattr(qos, 'observe', lambda: before if not seen else {**before, 'value': 1})
    assert qos.set_value(1, 0)['changed'] and seen == [b'1']


@pytest.mark.parametrize('state,code', [('active', 0), ('activating', 3), ('failed', 3), ('unknown', 4)])
def test_boot_refuses_running_or_unknown_kubelet(monkeypatch, state, code):
    monkeypatch.setattr(qos.subprocess, 'run', lambda *a, **k: type('P', (), dict(returncode=code, stdout=state))())
    monkeypatch.setattr(qos, 'observe', lambda: pytest.fail('must refuse before proc access'))
    with pytest.raises(RuntimeError, match='not running'):
        qos.set_value(1, 0, boot=True)


def test_live_compare_before_write_does_not_accept_changed_expected_state(monkeypatch):
    monkeypatch.setattr(qos, 'observe', lambda: {'value': 1})
    monkeypatch.setattr(Path, 'open', lambda *a, **k: pytest.fail('Unexpected proc write'))
    with pytest.raises(RuntimeError, match='compare-before-write'):
        qos.set_value(1, 0)


@pytest.mark.parametrize('links', ['[{"ifname":"upfgtp"}]', '{}', 'broken'])
def test_boot_namespace_scan_fails_closed(monkeypatch, links):
    monkeypatch.setattr(Path, 'iterdir', lambda p: iter([Path('/proc/1')]))
    monkeypatch.setattr(Path, 'glob', lambda p, pattern: iter([]))
    monkeypatch.setattr(qos, 'os', SimpleNamespace(stat=lambda p: SimpleNamespace(st_ino=9)))
    monkeypatch.setattr(qos.subprocess, 'run', lambda *a, **kw: type('P', (), {'stdout': links})())
    with pytest.raises((RuntimeError, ValueError)):
        qos.assert_no_gtp5g_devices()


def test_boot_scan_deduplicates_but_includes_named_namespaces(monkeypatch):
    monkeypatch.setattr(Path, 'iterdir', lambda p: iter([Path('/proc/1'), Path('/proc/2')]))
    monkeypatch.setattr(Path, 'glob', lambda p, pattern: iter([Path('/run/netns/foreign')]))
    monkeypatch.setattr(qos, 'os', SimpleNamespace(stat=lambda p: SimpleNamespace(st_ino=10 if 'foreign' in str(p) else 9)))
    calls = []
    def run(argv, **kwargs):
        calls.append(argv)
        assert kwargs['check'] is True and kwargs['timeout'] == 5
        return type('P', (), {'stdout': '[]'})()
    monkeypatch.setattr(qos.subprocess, 'run', run)
    qos.assert_no_gtp5g_devices()
    assert len(calls) == 2
    assert calls[1][1] == '--net=' + str(Path('/run/netns/foreign'))


def test_boot_never_writes_if_existing_device(monkeypatch):
    monkeypatch.setattr(qos.subprocess, 'run', lambda *a, **kw: type('P', (), {'returncode': 3, 'stdout': 'inactive'})())
    monkeypatch.setattr(qos, 'observe', lambda: {'value': 0})
    monkeypatch.setattr(qos, 'assert_no_gtp5g_devices', lambda: (_ for _ in ()).throw(RuntimeError('existing device')))
    monkeypatch.setattr(Path, 'open', lambda *a, **kw: pytest.fail('must not write'))
    with pytest.raises(RuntimeError, match='existing device'):
        qos.set_value(1, 0, boot=True)


def test_persistence_does_not_start_or_write_live_switch():
    calls = []
    def ssh(node, cmd):
        calls.append((node, cmd))
        return '0.10.1' if '/sys/module/gtp5g/version' in cmd else ''
    with patch.object(kvm_lab, 'ssh_node', side_effect=ssh):
        kvm_lab.configure_qos_persistence()
    assert len(calls) == 5 and all(node == 13 for node, _ in calls)
    assert calls[-1][1] == 'sudo systemctl enable cityverse-gtp5g-qos.service'
    assert all('--now' not in cmd and 'systemctl start' not in cmd for _, cmd in calls)
    unit = Path(__file__).with_name('cityverse-gtp5g-qos.service').read_text()
    assert 'RequiredBy=kubelet.service' in unit and 'Before=kubelet.service' in unit
    assert 'After=systemd-modules-load.service' in unit and '--value 1 --expected 0 --boot' in unit


def test_fresh_node_defers_required_boot_gate_until_module_exists():
    with patch.object(kvm_lab, 'ssh_node', return_value='') as ssh:
        assert kvm_lab.configure_qos_persistence() is False
    assert ssh.call_count == 1  # No required kubelet dependency before module installation.


def test_builder_installs_gate_only_after_successful_module_verification():
    calls = []
    installed = [False]
    def ssh(node, command):
        calls.append(command)
        if 'make install' in command:
            installed[0] = True
        if 'rev-parse' in command:
            return kvm_lab.GTP5G_COMMIT
        if 'modinfo -F version' in command or '/sys/module/gtp5g/version' in command:
            return '0.10.1' if installed[0] else ''
        if '/proc/gtp5g/qos' in command:
            return 'QoS Enable: 0'
        return ''
    def gate():
        assert installed[0] and calls[-1] == 'cat /proc/gtp5g/qos'
        calls.append('INSTALL_BOOT_GATE')
    with patch.object(kvm_lab, 'ssh_node', side_effect=ssh), patch.object(kvm_lab, 'configure_qos_persistence', side_effect=gate):
        kvm_lab.build_gtp5g()
    assert calls.index('INSTALL_BOOT_GATE') > next(i for i,c in enumerate(calls) if 'make install' in c)
