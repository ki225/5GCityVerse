"""Readonly historical ownership lookup, not packet/effect/absence proof."""
from copy import deepcopy
import hashlib
import hmac
import os

import pytest

from backend.onprem.evidence.capture_contract import canonical, verify_intent, verify_status_intent
from backend.onprem.evidence.capture_worker import ClaimStore, run_status
from backend.onprem.policy.policy_observer import CaptureBlocked
from backend.onprem.tests.test_onprem_capture_worker import setup, KEY, PROCESS, Channel


def envelope():
    return setup()[0].inputs[0]['envelope']


def test_historical_status_original_timestamps_retained_arm_still_expired():
    signed = envelope(); original = deepcopy(signed)
    assert verify_status_intent(signed, keys={'capture-v2': KEY}, now=1000) == signed['intent']
    assert signed == original
    with pytest.raises(ValueError): verify_intent(signed, keys={'capture-v2': KEY}, now=1000)


@pytest.mark.parametrize('case', ['future', 'hmac', 'duration', 'native_order', 'epoch', 'nonfinite'])
def test_status_relaxes_no_identity_auth_duration_or_clock_fence(case):
    signed = envelope(); now = 1000
    if case == 'future': now = 99
    elif case == 'hmac': signed['signature'] = '0' * 64
    else:
        if case == 'duration': signed['intent']['expiresAt'] = 161
        if case == 'native_order': signed['intent']['nativeObservedAt'] = 101
        if case == 'epoch': signed['intent']['upfEpoch'] = 'foreign'
        if case == 'nonfinite': now = float('nan')
        body = {k: signed[k] for k in ('keyId', 'intent')}
        signed['signature'] = hmac.new(KEY, canonical(body), hashlib.sha256).hexdigest()
    with pytest.raises(ValueError): verify_status_intent(signed, keys={'capture-v2': KEY}, now=now)


@pytest.mark.skipif(os.name != 'posix', reason='actual Linux dirfd/nofollow ownership store')
def test_lost_ready_status_reads_durable_process_without_writes(tmp_path):
    os.chmod(tmp_path, 0o700)
    signed = envelope(); intent = signed['intent']; token = hashlib.sha256(canonical(signed)).hexdigest()
    store = ClaimStore(tmp_path)
    name = store.claim(intent, token, PROCESS, KEY, now=lambda: 100)
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    channel = Channel({'type': 'status', 'envelope': signed}, None)
    assert run_status(channel, store, {'capture-v2': KEY}, clock=lambda: 1000, monotonic=lambda: 0) == 0
    frame = channel.frames[0]
    assert frame['process'] == PROCESS and frame['state'] == 'claimed'
    assert frame['observedAt'] == 1000 and frame['policyEffectClaimed'] is False
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before
    store.terminal(name, 'unknown')
    assert store.status(intent, token, KEY)['state'] == 'unknown'
    store.close()


@pytest.mark.skipif(os.name != 'posix', reason='actual Linux dirfd/nofollow ownership store')
@pytest.mark.parametrize('case', ['missing', 'partial', 'symlink', 'foreign_token', 'process_corrupt'])
def test_missing_partial_tampered_claim_never_recreated(tmp_path, case):
    os.chmod(tmp_path, 0o700)
    signed = envelope(); intent = signed['intent']; token = hashlib.sha256(canonical(signed)).hexdigest()
    store = ClaimStore(tmp_path)
    if case != 'missing':
        name = store.claim(intent, token, PROCESS, KEY, now=lambda: 100); path = tmp_path / (name + '.claim')
        if case == 'partial': path.write_bytes(b'{')
        if case == 'symlink':
            path.unlink(); path.symlink_to(tmp_path / 'nonexistent')
        if case == 'process_corrupt':
            import json
            value = json.loads(path.read_bytes()); value['process']['pid'] = 999
            path.write_bytes(canonical(value))
        if case == 'foreign_token': token = 'f' * 64
    names = set(os.listdir(tmp_path))
    with pytest.raises((CaptureBlocked, OSError, ValueError)): store.status(intent, token, KEY)
    assert set(os.listdir(tmp_path)) == names
    store.close()


@pytest.mark.skipif(os.name != 'posix', reason='actual Linux flock contention')
def test_actual_contended_status_lock_has_deadline_and_no_late_arm(tmp_path):
    import time
    os.chmod(tmp_path, 0o700)
    first, second = ClaimStore(tmp_path), ClaimStore(tmp_path)
    initial_names = set(os.listdir(tmp_path))
    signed = envelope(); intent = signed['intent']; token = hashlib.sha256(canonical(signed)).hexdigest()
    first.fcntl.flock(first.fd, first.fcntl.LOCK_EX)
    started = time.monotonic()
    try:
        with pytest.raises(CaptureBlocked, match='lock_timeout'): second.status(intent, token, KEY)
        assert 1.9 <= time.monotonic() - started < 3
    finally:
        first.fcntl.flock(first.fd, first.fcntl.LOCK_UN)
    with pytest.raises(CaptureBlocked, match='expired'):
        second.claim(intent, token, PROCESS, KEY, now=lambda: 151)
    assert set(os.listdir(tmp_path)) == initial_names
    first.close(); second.close()
