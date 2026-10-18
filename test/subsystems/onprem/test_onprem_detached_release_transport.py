"""Exact release dispatch and caller fences; no live mutation in these tests."""
import asyncio
import base64
from copy import deepcopy
import hashlib
import subprocess

import pytest

from backend.onprem.policy.errors import PolicyBlocked
from backend.onprem.traffic.transports import cri_release as subject
from backend.onprem.traffic.worker import command
from backend.onprem.runtime.errors import RoundRuntimeBlocked
from test.subsystems.onprem.test_onprem_detached_read_transport import selected_reservation, valid_local_configuration
from test.subsystems.onprem.test_onprem_round_batch import rig


def client_reservation():
    jobs, value, _ = selected_reservation(True)
    selected = next(r for r in value['roles'] if r['role'] == 'client')
    value.update(selectedRole='client', selectedPodUid=selected['podUid'],
                 selectedBootId=selected['bootId'], selectedNetns=selected['netns'])
    return jobs, value, selected


@pytest.mark.parametrize('fault', [None, 'action', 'epoch', 'float_epoch', 'cid', 'server',
    'argv', 'timeout', 'maximum', 'nonzero', 'framing', 'extra_line', 'oversized', 'timeout_error'])
def test_release_dispatch_is_exact_bounded_and_never_retried(fault):
    _, value, selected = client_reservation()
    calls = []
    wire = b'RELEASEDv1 exact-test-placeholder\n'
    def runner(argv, **kwargs):
        calls.append((argv, kwargs))
        if fault == 'timeout_error':
            raise subprocess.TimeoutExpired(argv, 5, output=b'private')
        raw = wire + b'\n\n'
        if fault == 'framing': raw = wire
        if fault == 'extra_line': raw = wire + b'INJECT\n\n\n'
        if fault == 'oversized': raw = b'RELEASEDv1 ' + b'x'*1100 + b'\n\n\n'
        return subprocess.CompletedProcess(argv, 1 if fault == 'nonzero' else 0, raw, b'')
    kwargs = dict(action='release', container_id=selected['containerID'],
                  argv=command('release', value, epoch=7), reservation=value,
                  epoch=7, timeout=5, maximum=1024)
    if fault == 'action': kwargs['action'] = 'start'
    if fault == 'epoch': kwargs['epoch'] = 0
    if fault == 'float_epoch': kwargs['epoch'] = 7.0
    if fault == 'cid': kwargs['container_id'] = 'containerd://'+'f'*64
    if fault == 'server':
        _, value, selected = selected_reservation(True)
        kwargs.update(reservation=value, container_id=selected['containerID'],
                      argv=command('release', value, epoch=7))
    if fault == 'argv': kwargs['argv'] = ['bash', '-c', 'untrusted']
    if fault == 'timeout': kwargs['timeout'] = 6
    if fault == 'maximum': kwargs['maximum'] = 2048
    if fault:
        with pytest.raises((PolicyBlocked, subprocess.TimeoutExpired)) as caught:
            subject.LocalCriReleaseTransport(runner).execute(**kwargs)
        assert 'private' not in str(caught.value)
        assert len(calls) == int(fault in {'nonzero','framing','extra_line','oversized','timeout_error'})
    else:
        assert subject.LocalCriReleaseTransport(runner).execute(**kwargs) == wire.decode()
        assert len(calls) == 1
        assert calls[0][0][8:] == kwargs['argv']
        assert calls[0][1] == dict(capture_output=True,text=False,timeout=5,check=False,shell=False)


@pytest.mark.parametrize('fault', [None, 'restart', 'owner', 'wrong_receipt', 'timeout'])
def test_provider_release_retains_postflight_and_exact_receipt_fences(rig, monkeypatch, fault):
    jobs, value, selected = client_reservation()
    base = deepcopy(value)
    for key in ['selectedRole','selectedPodUid','selectedBootId','selectedNetns']: base.pop(key)
    record = dict(executionMode='detached-shard-v1', detachedReservation=base,
                  shardIndex=2, shardCount=5, token=base['token'])
    snap = dict(roundId=base['roundId'],generation=base['generation'])
    calls = []
    owned = [True]
    monkeypatch.setattr(rig.provider, '_owned', lambda _: owned[0])
    def pod(*args):
        calls.append('pod')
        return {'status':{'containerStatuses':[dict(name='traffic',ready=True,
            containerID=selected['containerID'],
            restartCount=int(fault=='restart' and calls.count('pod')==2))]}}
    monkeypatch.setattr(rig.provider,'_pod',pod)
    def runner(argv, **kwargs):
        calls.append('cri')
        if fault == 'timeout': raise subprocess.TimeoutExpired(argv,5)
        if fault == 'owner': owned[0] = False
        digest = hashlib.sha256(base64.b64decode(argv[-2])).hexdigest()
        epoch = 8 if fault=='wrong_receipt' else 7
        wire = f'RELEASEDv1 {base["token"]} {digest} {epoch}\n'.encode()
        return subprocess.CompletedProcess(argv,0,wire+b'\n\n',b'')
    rig.provider.detached_release_transport = subject.LocalCriReleaseTransport(runner)
    rig.traffic._run = lambda *a,**kw: pytest.fail('No kubectl fallback for release')
    call = lambda: rig.provider._detached_control('release',record,jobs,snap,role='client',
        name=selected['pod'],uid=selected['podUid'],epoch=7)
    if fault:
        with pytest.raises(RoundRuntimeBlocked): call()
    else: assert call()['releaseEpoch'] == 7
    assert calls == (['pod','cri'] if fault=='timeout' else ['pod','cri','pod'])


