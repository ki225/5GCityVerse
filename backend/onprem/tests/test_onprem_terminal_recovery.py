"""Fixtures model reviewed operator grants; no live recovery is performed."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import hashlib
import json
from threading import Barrier, Lock
import time

import pytest

from backend.onprem.runtime.kubeadm import TERMINAL_SHUTDOWN, terminal_intent_digest
from backend.onprem.runtime.ue import EvidenceUnavailable, timestamp
from backend.onprem.tests.test_onprem_terminal_shutdown import rig


def legacy_rig(monkeypatch):
    driver, pod, states, auth, evidence, calls = rig(monkeypatch)
    original = driver.kubectl
    def old_parser(*args, **kwargs):
        result = original(*args, **kwargs)
        if args[0] == 'patch':
            raise json.JSONDecodeError('Non-JSON default kubectl output', 'pod/name patched', 0)
        return result
    driver.kubectl = old_parser
    with pytest.raises(json.JSONDecodeError):
        driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    driver.kubectl = original
    intent = json.loads(pod['metadata']['annotations'][TERMINAL_SHUTDOWN])
    receipt = {'schemaVersion': 'cityverse.terminal-recovery/v1', 'approvalId': 'reviewed-test',
               'approvedAt': 100.5, 'expiresAt': 150, 'intentDigest': terminal_intent_digest(intent),
               **{k: intent[k] for k in ('podUid', 'containerID', 'process', 'roundId', 'generation')},
               'audit': {'reason': 'kubectl_patch_non_json_pre_dispatch', 'sourceSha256': 'a'*64,
                         'helperIdentity': 'isolated-test', 'reviewed': True}}
    auth['preDispatchRecovery'] = receipt
    return driver, pod, states, auth, evidence, calls, intent


def test_recovery_claim_preserves_legacy_no_replay_and_new_stop_bound(monkeypatch):
    driver, pod, _, auth, evidence, calls, intent = legacy_rig(monkeypatch)
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 110)
    for source in evidence['sources'].values(): source['observedAt'] = timestamp(109)
    assert driver.retire_terminal_owned_pod(pod, evidence, lambda: auth) == 'signal_outcome_unverified'
    updated = json.loads(pod['metadata']['annotations'][TERMINAL_SHUTDOWN])
    assert {k: updated[k] for k in intent} == intent
    assert updated['recoveryDispatchClaim']['claimedAt'] == 110
    with pytest.raises(EvidenceUnavailable, match='unknown'):
        driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    assert len([c for c in calls if 'kill -TERM 1' in c[-1]]) == 1
    container = pod['status']['containerStatuses'][0]
    container['state'] = {'terminated': {'exitCode': 0, 'containerID': container['containerID'], 'finishedAt': timestamp(105)}}
    with pytest.raises(EvidenceUnavailable, match='unknown'):
        driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    container['state']['terminated']['finishedAt'] = timestamp(111)
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 112)
    assert driver.retire_terminal_owned_pod(pod, evidence, lambda: auth) == 'termination_observed_waiting_native'
    with pytest.raises(EvidenceUnavailable, match='post-event'):
        driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)


@pytest.mark.parametrize('change', ['missing', 'digest', 'pod', 'process', 'round', 'expired', 'audit', 'native', 'nas'])
def test_recovery_scope_mismatch_never_claims_or_signals(monkeypatch, change):
    driver, pod, states, auth, evidence, calls, intent = legacy_rig(monkeypatch)
    receipt = auth['preDispatchRecovery']
    if change == 'missing': auth.pop('preDispatchRecovery')
    elif change == 'digest': receipt['intentDigest'] = 'b'*64
    elif change == 'pod': receipt['podUid'] = 'replacement'
    elif change == 'process': receipt['process'] = {**receipt['process'], 'startTicks': 999}
    elif change == 'round': receipt['roundId'] = 'new'
    elif change == 'expired': receipt['expiresAt'] = 100
    elif change == 'audit': receipt['audit']['reviewed'] = False
    elif change == 'native': evidence['ues'] = [{'supi': auth['supis'][0], 'amf': {'registered': True}}]
    elif change == 'nas': states[auth['supis'][0]]['mm-state'] = 'MM-REGISTERED/NORMAL-SERVICE'
    with pytest.raises(EvidenceUnavailable):
        driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    assert json.loads(pod['metadata']['annotations'][TERMINAL_SHUTDOWN]) == intent
    assert not any('kill -TERM 1' in c[-1] for c in calls)


def test_competing_recovery_cas_only_one_signal(monkeypatch):
    driver, pod, _, auth, evidence, calls, _ = legacy_rig(monkeypatch)
    original = driver.kubectl
    barrier, lock = Barrier(2), Lock()
    def kube(*args, **kwargs):
        if args[0] != 'patch': return original(*args, **kwargs)
        patch = json.loads(args[-1])
        barrier.wait(timeout=5)
        with lock:
            assert patch[0]['path'] == '/metadata/uid' and patch[1]['path'] == '/metadata/resourceVersion'
            assert patch[2]['path'] == '/metadata/annotations/cityverse.io~1terminal-shutdown'
            if patch[2]['value'] != pod['metadata']['annotations'][TERMINAL_SHUTDOWN]:
                raise EvidenceUnavailable('Kubernetes JSONpatch test conflict')
            return original(*args, **kwargs)
    driver.kubectl = kube
    def attempt():
        try:
            return driver.retire_terminal_owned_pod(deepcopy(pod), evidence, lambda: auth)
        except EvidenceUnavailable:
            return 'blocked'
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: attempt(), range(2)))
    assert sorted(results) == ['blocked', 'signal_outcome_unverified']
    assert len([c for c in calls if 'kill -TERM 1' in c[-1]]) == 1


@pytest.mark.parametrize('change', ['authority', 'container', 'annotation'])
def test_recovery_final_nas_read_cannot_cross_fence(monkeypatch, change):
    driver, pod, states, auth, evidence, calls, _ = legacy_rig(monkeypatch)
    def nas(name, supis):
        stored = json.loads(pod['metadata']['annotations'][TERMINAL_SHUTDOWN])
        if 'recoveryDispatchClaim' in stored:
            if change == 'authority': auth['executionOutcome'] = 'passed'
            elif change == 'container': pod['status']['containerStatuses'][0]['containerID'] = 'containerd://'+'b'*64
            else:
                stored['recoveryDispatchClaim']['approvalId'] = 'changed'
                pod['metadata']['annotations'][TERMINAL_SHUTDOWN] = json.dumps(stored)
        return deepcopy(states)
    driver.ue_states = nas
    with pytest.raises(EvidenceUnavailable):
        driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    assert 'recoveryDispatchClaim' in json.loads(pod['metadata']['annotations'][TERMINAL_SHUTDOWN])
    assert not any('kill -TERM 1' in c[-1] for c in calls)


def test_startup_receipt_pin_is_required_and_loaded_once(tmp_path):
    from backend.onprem.api.server import load_terminal_recovery_receipt
    from backend.onprem.scenarios.round_runtime import RoundRuntimeBlocked
    assert load_terminal_recovery_receipt({}) is None
    now = time.time()
    receipt = {'schemaVersion': 'cityverse.terminal-recovery/v1', 'approvalId': 'test',
               'approvedAt': now-1, 'expiresAt': now+60, 'intentDigest': 'a'*64,
               'generation': 1, 'podUid': 'uid', 'containerID': 'container', 'roundId': 'round', 'process': {},
               'audit': {'reason': 'kubectl_patch_non_json_pre_dispatch', 'sourceSha256': 'b'*64,
                         'helperIdentity': 'test', 'reviewed': True}}
    path = tmp_path / 'operator.json'
    path.write_text(json.dumps(receipt))
    env = {'CITYVERSE_ONPREM_TERMINAL_RECOVERY_FILE': str(path),
           'CITYVERSE_ONPREM_TERMINAL_RECOVERY_SHA256': hashlib.sha256(path.read_bytes()).hexdigest()}
    loaded = load_terminal_recovery_receipt(env)
    assert loaded == receipt
    path.write_text('{}')
    with pytest.raises(RoundRuntimeBlocked): load_terminal_recovery_receipt(env)
    assert loaded == receipt
    with pytest.raises(RoundRuntimeBlocked): load_terminal_recovery_receipt({'CITYVERSE_ONPREM_TERMINAL_RECOVERY_FILE': str(path)})
    with pytest.raises(RoundRuntimeBlocked): load_terminal_recovery_receipt({**env, 'CITYVERSE_ONPREM_TERMINAL_RECOVERY_FILE': 'relative'})
