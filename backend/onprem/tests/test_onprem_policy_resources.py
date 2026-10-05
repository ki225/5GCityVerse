"""Lifecycle simulations only, never a native capture/effect commissioning gate."""
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import sys
import time

import pytest

from backend.onprem.evidence.capture_contract import canonical, sign_intent
from backend.onprem.policy.policy import PolicyBlocked, PolicyJournal
from backend.onprem.policy.policy_resources import CaptureResources, FixedKubernetesCapture, WORKER, CONTAINER
from backend.onprem.tests.test_onprem_capture_journal import setup


class Channel:
    def __init__(self):
        self.frames, self.sent, self.done, self.clean = [], [], False, True

    def send(self, value, *, timeout=5):
        assert 0 < timeout <= 5
        self.sent.append(deepcopy(value))

    def receive(self, timeout):
        assert 0 < timeout <= 5
        if not self.frames:
            raise EOFError()
        return self.frames.pop(0)

    def exited(self):
        return self.done

    def clean_eof(self):
        return self.done and not self.frames and self.clean


class Transport:
    image = 'worker@sha256:' + 'b' * 64

    def __init__(self, intent, clock):
        self.intent, self.clock = intent, clock
        self.channel, self.launches = Channel(), 0
        self.uid, self.container = intent['upfPodUid'], 'containerd://owned'
        self.present = True
        self.process_value = {'pid': 42, 'startTicks': 123, 'bootId': intent['upfEpoch'].split(':')[0]}
        self.claim_process = deepcopy(self.process_value)
        self.advance = lambda: None
        self.native_value = {'schemaVersion': 'cityverse.upf/v1', 'source': 'gtp5g-netlink',
            'upf': 'upf-embb', 'errors': [], 'residuals': [],
            'available': True, 'epoch': intent['upfEpoch'], 'netns': f"net:[{intent['netns']}]",
            'sessions': [{'pfcpSeid': intent[role]['seid'], 'ip': intent[role]['ip'],
                         'uplinkTeid': intent[role]['ulTeid'], 'downlinkTeid': intent[role]['dlTeid']}
                         for role in ('target', 'control')]}

    def pod_identity(self):
        return {'podUid': self.uid, 'containerID': self.container, 'image': self.image, 'observedAt': self.clock()}

    def native(self):
        return {'observedAt': datetime.fromtimestamp(self.clock(), timezone.utc).isoformat(),
                **deepcopy(self.native_value)}

    def launch(self):
        self.launches += 1
        return self.channel

    def process(self, expected):
        self.advance()
        return {'present': self.present, 'workerMatch': True, **self.process_value, 'observedAt': self.clock()}

    def status(self, envelope):
        intent = envelope['intent']
        return {'schema': 'cityverse.capture-status/v1', 'actionId': intent['actionId'],
                'roundId': intent['roundId'], 'token': hashlib.sha256(canonical(envelope)).hexdigest(),
                'intentSha256': hashlib.sha256(canonical(intent)).hexdigest(),
                'process': deepcopy(self.claim_process), 'state': 'sealed' if self.channel.done else 'claimed',
                'observedAt': self.clock(), 'policyEffectClaimed': False}


def rig(tmp_path, enabled=True):
    journal, other, inventory, intent = setup(tmp_path)
    clock = [100.0]
    transport = Transport(intent, lambda: clock[0])
    transport.advance = lambda: clock.__setitem__(0, clock[0]+.001)
    envelope = sign_intent(intent, key=b'k' * 32, key_id='local', now=100)
    token = hashlib.sha256(canonical(envelope)).hexdigest()
    def frame(kind, sequence):
        result = {'schema': 'cityverse.capture-worker/v1', 'actionId': 'a', 'token': token,
                  'type': kind, 'sequence': sequence, 'policyEffectClaimed': False}
        if kind == 'ready':
            result.update(process=deepcopy(transport.process_value), startedAt=100, deadline=150)
        if kind == 'sealed':
            result.update(socketsClosed=True, windows=windows(), observation={
                'source': 'native-af-packet', 'actionId': 'a', 'upfPodUid': intent['upfPodUid'],
                'upfEpoch': intent['upfEpoch'], 'netns': intent['netns'],
                'expectedReceiverPodUid': intent['receiverPodUid'], 'kernelDrops': {'n3': 0, 'n4': 0, 'n6': 0}})
        return result
    transport.channel.frames = [frame('ready', 1)]
    resources = CaptureResources(journal=journal, inventory=inventory, transport=transport,
        keys={'local': b'k'*32}, enabled=enabled, clock=lambda: clock[0])
    return resources, journal, other, envelope, transport, clock, frame


def windows():
    return [{'role': role, 'direction': direction, 'startedAt': 100, 'finishedAt': 110}
            for role in ('target', 'control') for direction in ('ul', 'dl')]


def test_default_off_and_effect_unavailable(tmp_path):
    r, j, _, envelope, transport, _, _ = rig(tmp_path, False)
    with pytest.raises(PolicyBlocked, match='disabled'):
        r.prepare(envelope)
    assert transport.launches == 0
    with pytest.raises(PolicyBlocked, match='Unknown owned action'): j.get('capture:a')
    for method in (r.baseline, r.effect_windows):
        with pytest.raises(PolicyBlocked, match='unavailable'):
            method()


def test_claim_committed_before_remote_exec_and_double_guard_never_relaunch(tmp_path):
    r, j, _, envelope, transport, _, _ = rig(tmp_path)
    launch = transport.launch
    def guarded_launch():
        assert PolicyJournal(j.path).get('capture:a')['state'] == 'capture_claimed'
        return launch()
    transport.launch = guarded_launch
    assert r.prepare(envelope)['state'] == 'capture_ready'
    assert transport.channel.sent[0] == {'type': 'arm', 'envelope': envelope}
    with pytest.raises(PolicyBlocked, match='not_launchable'):
        r.prepare(envelope)
    assert transport.launches == 1


@pytest.mark.parametrize('field', ['pod', 'epoch', 'teid', 'stale', 'signature'])
def test_preclaim_wrong_identity_does_not_launch(tmp_path, field):
    r, j, _, envelope, t, _, _ = rig(tmp_path)
    if field == 'pod': t.uid = 'wrong'
    if field == 'epoch': t.native_value['epoch'] = 'wrong'
    if field == 'teid': t.native_value['sessions'][0]['uplinkTeid'] += 1
    if field == 'stale': t.native_value['observedAt'] = 1
    if field == 'signature': envelope['signature'] = '0'*64
    with pytest.raises(Exception): r.prepare(envelope)
    assert t.launches == 0
    with pytest.raises(PolicyBlocked, match='Unknown owned action'): j.get('capture:a')


@pytest.mark.parametrize('failure', ['eof', 'wrong_token', 'wrong_process', 'failed'])
def test_remote_uncertainty_persists_never_rearms(tmp_path, failure):
    r, j, _, envelope, t, clock, frame = rig(tmp_path)
    if failure == 'eof': t.channel.frames = []
    if failure == 'wrong_token': t.channel.frames[0]['token'] = '0'*64
    if failure == 'wrong_process': t.process_value['startTicks'] += 1
    if failure == 'failed': t.channel.frames = [frame('failed', 1)]
    with pytest.raises(PolicyBlocked): r.prepare(envelope)
    assert j.get('capture:a')['state'] == 'capture_unknown'
    clock[0] = 101
    with pytest.raises(PolicyBlocked): r.prepare(envelope)
    assert t.launches == 1


def test_sealed_not_closure_and_eof_not_process_absence(tmp_path):
    r, j, _, envelope, t, clock, frame = rig(tmp_path)
    r.prepare(envelope)
    clock[0] = 101
    t.channel.frames = [frame('pfcp_accepted', 2)]
    r.checkpoint('capture:a')
    clock[0] = 115
    t.channel.frames = [frame('sealed', 3)]
    r.seal('capture:a', windows())
    assert j.get('capture:a')['state'] == 'capture_sealed'
    t.channel.done = True
    with pytest.raises(PolicyBlocked, match='closure_unknown'): r.reconcile_closed('capture:a')
    t.present = False
    clock[0] = 116
    assert r.reconcile_closed('capture:a')['state'] == 'released'


def test_restart_status_recovers_identity_without_rearming(tmp_path):
    r, j, _, envelope, t, _, _ = rig(tmp_path)
    r.prepare(envelope)
    fresh = CaptureResources(journal=j, inventory=r.inventory, transport=t, keys=r.keys,
                             enabled=True, clock=r.clock)
    with pytest.raises(PolicyBlocked, match='closure_unknown'):
        fresh.reconcile_closed('capture:a')
    assert j.get('capture:a')['state'] == 'capture_unknown'
    t.present, t.channel.done = False, True
    assert fresh.reconcile_closed('capture:a')['state'] == 'released'
    assert j.get('capture:a')['evidenceValidity'] is False
    assert t.launches == 1


def test_seal_before_pfcp_quarantines_without_send(tmp_path):
    r, j, _, envelope, t, _, _ = rig(tmp_path)
    r.prepare(envelope)
    with pytest.raises(PolicyBlocked): r.seal('capture:a', [])
    assert j.get('capture:a')['state'] == 'capture_unknown'
    assert len(t.channel.sent) == 1


def test_container_changed_blocks_closure(tmp_path):
    r, j, _, envelope, t, _, _ = rig(tmp_path)
    r.prepare(envelope)
    t.container = 'replacement'
    t.present, t.channel.done = False, True
    with pytest.raises(PolicyBlocked): r.reconcile_closed('capture:a')
    assert j.get('capture:a')['state'] != 'released'


def test_fixed_transport_argv_no_caller_command_or_remote_path(tmp_path, monkeypatch):
    from backend.onprem.policy import policy_resources as module
    calls = []
    monkeypatch.setattr(module, 'ExecChannel', lambda argv: calls.append(argv))
    transport = FixedKubernetesCapture(kubectl=str(tmp_path/'kubectl.exe'),
        kubeconfig=str(tmp_path/'config'), context='cityverse-kubeadm-lab', pod='upf-embb-abc',
        image=Transport.image)
    transport.launch()
    assert calls[0][-len(WORKER):] == list(WORKER)
    assert calls[0][-len(WORKER)-4:-len(WORKER)] == ['upf-embb-abc', '-c', CONTAINER, '--']
    assert calls[0][calls[0].index('--namespace')+1] == 'free5gc-onprem'


def test_cancel_is_one_shot_not_release(tmp_path):
    r, j, _, envelope, t, clock, _ = rig(tmp_path)
    r.prepare(envelope)
    clock[0] = 101
    assert r.cancel('capture:a')['state'] == 'capture_unknown'
    assert t.channel.sent[-1]['type'] == 'cancel'
    with pytest.raises(PolicyBlocked): r.cancel('capture:a')
    assert len(t.channel.sent) == 2
    t.present, t.channel.done = False, True
    clock[0] = 102
    assert r.reconcile_closed('capture:a')['state'] == 'released'


def test_closure_cannot_use_observation_before_disconnect(tmp_path):
    r, j, _, envelope, t, clock, _ = rig(tmp_path)
    r.prepare(envelope)
    clock[0] = 110
    r.cancel('capture:a')
    t.process = lambda _: {'present': False, 'bootId': t.process_value['bootId'], 'observedAt': 105}
    t.channel.done = True
    with pytest.raises(PolicyBlocked): r.reconcile_closed('capture:a')
    assert j.get('capture:a')['state'] == 'capture_unknown'


def test_fixed_remote_python_readers_compile_without_nul_or_caller_code():
    from backend.onprem.policy.policy_resources import PROCESS_READ, NATIVE_READ
    for script in (PROCESS_READ, NATIVE_READ):
        assert '\x00' not in script
        compile(script, '<fixed-read>', 'exec')


@pytest.mark.parametrize('fault', ['uid', 'epoch', 'receiver', 'drops', 'windows', 'sockets'])
def test_sealed_wrong_identity_is_retained_but_quarantined(tmp_path, fault):
    r, j, _, envelope, t, clock, frame = rig(tmp_path)
    r.prepare(envelope)
    clock[0] = 101
    t.channel.frames = [frame('pfcp_accepted', 2)]
    r.checkpoint('capture:a')
    clock[0] = 115
    sealed = frame('sealed', 3)
    if fault == 'uid': sealed['observation']['upfPodUid'] = 'wrong'
    if fault == 'epoch': sealed['observation']['upfEpoch'] = 'wrong'
    if fault == 'receiver': sealed['observation']['expectedReceiverPodUid'] = 'wrong'
    if fault == 'drops': sealed['observation']['kernelDrops']['n6'] = 1
    if fault == 'windows': sealed['windows'][0]['finishedAt'] = 111
    if fault == 'sockets': sealed['socketsClosed'] = False
    t.channel.frames = [sealed]
    with pytest.raises(PolicyBlocked): r.seal('capture:a', windows())
    saved = j.get('capture:a')
    assert saved['state'] == 'capture_unknown'
    assert saved['checkpoints'][-1]['frame'] == sealed


def test_launch_exception_is_unknown_not_safe_to_retry(tmp_path):
    r, j, _, envelope, t, _, _ = rig(tmp_path)
    def failed_launch():
        t.launches += 1
        raise OSError('untrusted remote text must not escape')
    t.launch = failed_launch
    with pytest.raises(PolicyBlocked, match='^capture.prepare_unknown$'): r.prepare(envelope)
    with pytest.raises(PolicyBlocked): r.prepare(envelope)
    assert t.launches == 1 and j.get('capture:a')['state'] == 'capture_unknown'


@pytest.mark.parametrize('key,value', [
    ('netns', 55), ('netns', 'net:[055]'), ('source', 'mock'), ('upf', 'upf-v2x'),
    ('errors', ['partial']), ('observedAt', 100), ('observedAt', '1970-01-01T00:01:40'),
    ('observedAt', '1970-01-01T00:00:01Z'), ('observedAt', '1970-01-01T00:01:41Z'),
    ('residuals', [{'reason': 'foreign'}])])
def test_actual_exporter_shape_is_strict_and_never_redated(tmp_path, key, value):
    r, j, _, envelope, t, _, _ = rig(tmp_path)
    t.native_value[key] = value
    with pytest.raises(PolicyBlocked): r.prepare(envelope)
    assert t.launches == 0
    with pytest.raises(PolicyBlocked, match='Unknown owned action'): j.get('capture:a')


@pytest.mark.parametrize('suffix,exitcode', [('partial', 0), ('{"extra":true}\n', 0),
                                            ('x' * 100, 0), ('', 7), ('', 0)])
def test_real_pipe_terminal_protocol_not_just_process_exit(suffix, exitcode):
    from backend.onprem.policy.policy_resources import ExecChannel
    script = ('import sys;sys.stdout.buffer.write(b\'{"type":"sealed"}\\n\');sys.stdout.buffer.flush();'
              f'sys.stdout.buffer.write({suffix.encode()!r});sys.stdout.buffer.flush();sys.exit({exitcode})')
    channel = ExecChannel([sys.executable, '-c', script])
    try:
        try:
            channel.receive(3)
        except PolicyBlocked:
            pass  # Sticky truncation may be observed before the queued prefix.
        channel.process.wait(timeout=3)
        assert channel.exited()
        assert channel.clean_eof() is (suffix == '' and exitcode == 0)
    finally:
        channel.process.stdin.close()
        channel.process.stdout.close()


def test_real_pipe_stalled_writer_is_bounded_and_cannot_resend():
    from backend.onprem.policy.policy_resources import ExecChannel
    channel = ExecChannel([sys.executable, '-c', 'import time;time.sleep(2)'])
    started = time.monotonic()
    try:
        # Exceed anonymous-pipe capacity without exceeding fixed control limit.
        with pytest.raises(PolicyBlocked):
            for _ in range(20): channel.send({'data': 'x'*15000}, timeout=.05)
        assert time.monotonic() - started < 1
        with pytest.raises(PolicyBlocked): channel.send({'type': 'retry'}, timeout=.05)
    finally:
        channel.process.wait(timeout=4)
        channel.reader.join(timeout=1)
        channel.process.stdin.close()
        channel.process.stdout.close()


@pytest.mark.parametrize('mode', ['cancel', 'nonzero', 'malformed', 'lost_ready'])
def test_invalid_evidence_physical_cleanup_keeps_parent_unknown(tmp_path, mode):
    from backend.onprem.policy.policy_safety import policy_inventory_clear
    r, j, _, envelope, t, clock, _ = rig(tmp_path)
    if mode == 'lost_ready':
        t.channel.frames = []
        with pytest.raises(PolicyBlocked): r.prepare(envelope)
        assert not j.get('capture:a').get('process')
    else:
        r.prepare(envelope)
        if mode == 'cancel':
            r.cancel('capture:a')
        t.channel.clean = False
    j.transition('a', {'create_inflight'}, 'outcome_unknown')
    clock[0] = 151  # Read-only status recovery AFTER arm expiry is permitted.
    t.present, t.channel.done = False, True
    closed = r.reconcile_closed('capture:a')
    assert closed['state'] == 'released' and closed['evidenceValidity'] is False
    assert closed['closureProof']['observedAt'] > closed['uncertaintyAt']
    assert j.get('a')['state'] == 'outcome_unknown'
    assert not policy_inventory_clear(r.inventory)
    assert t.launches == 1
    if mode == 'lost_ready': assert closed['checkpoints'] == []  # Never invent ready.


@pytest.mark.parametrize('fault', ['alive', 'pid_reuse', 'pod', 'container', 'image', 'missing',
                                  'tampered_process', 'wrong_token', 'stale', 'partial'])
def test_status_recovery_unknown_identity_never_releases(tmp_path, fault):
    r, j, _, envelope, t, clock, _ = rig(tmp_path)
    r.prepare(envelope)
    clock[0] = 160
    t.present, t.channel.done = False, True
    if fault == 'alive': t.present = True
    if fault == 'pid_reuse':
        t.present = True
        t.process_value['startTicks'] += 1
    if fault == 'pod': t.uid = 'replaced'
    if fault == 'container': t.container = 'replaced'
    if fault == 'image': t.image = 'replaced@sha256:' + 'c'*64
    status = t.status
    def changed(envelope):
        if fault == 'missing': raise PolicyBlocked('capture.claim_missing')
        value = status(envelope)
        if fault == 'tampered_process': value['process']['startTicks'] += 1
        if fault == 'wrong_token': value['token'] = '0'*64
        if fault == 'stale': value['observedAt'] = 100
        if fault == 'partial': value.pop('process')
        return value
    t.status = changed
    restarted = CaptureResources(journal=j, inventory=r.inventory, transport=t, keys=r.keys,
                                  enabled=True, clock=r.clock)
    with pytest.raises(PolicyBlocked): restarted.reconcile_closed('capture:a')
    assert j.get('capture:a')['state'] == 'capture_unknown'
    assert t.launches == 1


def test_execution_fence_durable_before_launch_and_cannot_be_rebound(tmp_path):
    r, j, _, envelope, t, _, _ = rig(tmp_path)
    launch = t.launch
    def checked():
        saved = PolicyJournal(j.path).get('capture:a')
        assert saved['executionFence']['containerID'] == t.container
        assert saved['state'] == 'capture_claimed'
        return launch()
    t.launch = checked
    r.prepare(envelope)
    fence = t.pod_identity()
    fence['containerID'] = 'replaced'
    with pytest.raises(PolicyBlocked): j.bind_capture_execution(r.inventory, 'capture:a', fence, now=r.clock())


def test_fixed_status_exec_forwards_stdin_without_arm(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from backend.onprem.policy import policy_resources as module
    calls = []
    envelope = {'signed': 'synthetic-request'}
    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        # Model kubectl's documented stdin gate, not an unconditional response.
        command = argv[argv.index('exec')+1:]
        assert '-i' in command[:command.index('--')]
        request = json.loads(kwargs['input'])
        assert request == {'type': 'status', 'envelope': envelope}
        assert command[command.index('--')+1:] == [*WORKER, '--status']
        return SimpleNamespace(stdout=canonical({'state': 'unknown'}) + b'\n')
    monkeypatch.setattr(module.subprocess, 'run', run)
    transport = FixedKubernetesCapture(kubectl=str(tmp_path/'kubectl.exe'),
        kubeconfig=str(tmp_path/'config'), context='cityverse-kubeadm-lab', pod='upf-embb-abc',
        image=Transport.image)
    assert transport.status(envelope) == {'state': 'unknown'}
    assert len(calls) == 1 and calls[0][1]['timeout'] == 5
