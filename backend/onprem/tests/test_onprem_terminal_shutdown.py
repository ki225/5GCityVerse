from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from backend.onprem.runtime.kubeadm import KubeadmDriver, TERMINAL_SHUTDOWN, PROCESS_READ
from backend.onprem.runtime.ue import EvidenceUnavailable, timestamp


def rig(monkeypatch):
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 100.5)
    driver = KubeadmDriver('kubeadm-test')
    supis = ['imsi-208930100000001', 'imsi-208930100000002']
    pod = driver.pod_manifest(1, 0, {'slice': 'embb', 'supis': supis, 'credentialGroup': 0})
    pod['metadata'].update(uid='uid', resourceVersion='1')
    container = {'name': 'ue', 'containerID': 'containerd://'+'a'*64, 'restartCount': 0,
                 'state': {'running': {'startedAt': timestamp(90)}}}
    pod['status'] = {'phase': 'Running', 'containerStatuses': [container]}
    states = {supis[0]: {'mm-state': 'MM-NULL', 'has-emergency': False},
              supis[1]: {'mm-state': 'MM-DEREGISTERED/NO-CELL-AVAILABLE', 'rm-state': 'RM-DEREGISTERED',
                         '5u-state': '5U3-ROAMING-NOT-ALLOWED', 'cm-state': 'CM-IDLE', 'has-emergency': False}}
    auth = {'roundId': 'round', 'generation': 1, 'podUid': 'uid', 'supis': supis,
            'executionOutcome': 'failed', 'stage': 'cleaning'}
    evidence = {'ues': [], 'sources': {n: {'available': True, 'observedAt': timestamp(100)} for n in ('amf', 'smf', 'upf')}}
    calls = []
    def kube(*args, body=None):
        calls.append(args)
        if args[0] == 'patch':
            patch = json.loads(args[-1])
            assert patch[0] == {'op': 'test', 'path': '/metadata/uid', 'value': 'uid'}
            assert patch[1]['path'] == '/metadata/resourceVersion'
            pod['metadata']['annotations'][TERMINAL_SHUTDOWN] = patch[-1]['value']
            pod['metadata']['resourceVersion'] = '2'
        return deepcopy(pod)
    driver.kubectl = kube
    driver.ue_states = lambda name, values: deepcopy(states)
    def runner(args, **kwargs):
        calls.append(args)
        if args[-1] == PROCESS_READ:
            return SimpleNamespace(returncode=0, stdout='/ueransim/nr-ue\n123\n940dcbb0-c55e-44a3-96e5-7a8c7091e955\n0000000180004002\n')
        assert 'kill -TERM 1' in args[-1] and 'KILL' not in args[-1]
        return SimpleNamespace(returncode=137, stdout='')  # ACK is not proof.
    driver.runner = runner
    return driver, pod, states, auth, evidence, calls


def test_once_reserved_term_and_restart_reconciliation(monkeypatch):
    driver, pod, _, auth, evidence, calls = rig(monkeypatch)
    assert driver.retire_terminal_owned_pod(deepcopy(pod), evidence, lambda: auth) == 'signal_outcome_unverified'
    assert len([c for c in calls if 'kill -TERM 1' in c[-1]]) == 1
    # Repeated/new controller invocation reads durable annotation, never resends.
    with pytest.raises(EvidenceUnavailable, match='unknown'):
        driver.retire_terminal_owned_pod(deepcopy(pod), evidence, lambda: auth)
    assert len([c for c in calls if 'kill -TERM 1' in c[-1]]) == 1
    container = pod['status']['containerStatuses'][0]
    container['state'] = {'terminated': {'exitCode': 0, 'containerID': container['containerID'], 'finishedAt': timestamp(101)}}
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 103)
    assert driver.retire_terminal_owned_pod(deepcopy(pod), evidence, lambda: auth) == 'termination_observed_waiting_native'
    with pytest.raises(EvidenceUnavailable, match='post-event'):
        driver.retire_terminal_owned_pod(deepcopy(pod), evidence, lambda: auth)
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 105)
    for source in evidence['sources'].values(): source['observedAt'] = timestamp(104)
    assert driver.retire_terminal_owned_pod(deepcopy(pod), evidence, lambda: auth) == 'delete_requested'
    assert any(c[0] == 'delete' for c in calls)


def limited_rig(monkeypatch):
    result = rig(monkeypatch)
    driver, pod, states, auth, evidence, calls = result
    states[auth['supis'][1]].update({'mm-state': 'MM-DEREGISTERED/LIMITED-SERVICE',
                                   '5u-state': '5U1-UPDATED', 'sim-inserted': True})
    auth['executionOutcome'] = 'cancelled'
    return result


def test_cancelled_limited_branch_separate_once_intent_and_poststop_proof(monkeypatch):
    driver, pod, states, auth, evidence, calls = limited_rig(monkeypatch)
    assert driver.retire_terminal_owned_pod(deepcopy(pod), evidence, lambda: auth) == 'signal_outcome_unverified'
    intent = json.loads(pod['metadata']['annotations'][TERMINAL_SHUTDOWN])
    assert intent['deniedSupis'] == [] and intent['limitedServiceSupis'] == [auth['supis'][1]]
    with pytest.raises(EvidenceUnavailable, match='unknown'):
        driver.retire_terminal_owned_pod(deepcopy(pod), evidence, lambda: auth)
    assert len([c for c in calls if 'kill -TERM 1' in c[-1]]) == 1
    container = pod['status']['containerStatuses'][0]
    container['state'] = {'terminated': {'exitCode': 0, 'containerID': container['containerID'], 'finishedAt': timestamp(101)}}
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 103)
    assert driver.retire_terminal_owned_pod(pod, evidence, lambda: auth) == 'termination_observed_waiting_native'
    with pytest.raises(EvidenceUnavailable, match='post-event'):
        driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 105)
    for source in evidence['sources'].values(): source['observedAt'] = timestamp(104)
    assert driver.retire_terminal_owned_pod(pod, evidence, lambda: auth) == 'delete_requested'


@pytest.mark.parametrize('change', ['passed', 'active', 'registered', 'initiated', 'normal', 'emergency',
    'pdu', 'smf', 'future', 'stale', 'sim_missing', 'population', 'generation'])
def test_limited_branch_unsafe_conditions_never_signal(monkeypatch, change):
    driver, pod, states, auth, evidence, calls = limited_rig(monkeypatch)
    s = states[auth['supis'][1]]
    if change == 'passed': auth['executionOutcome'] = 'passed'
    elif change == 'active': auth['stage'] = 'registering'
    elif change == 'registered': s['rm-state'] = 'RM-REGISTERED'
    elif change == 'initiated': s['mm-state'] = 'MM-REGISTERED-INITIATED'
    elif change == 'normal': s['mm-state'] = 'MM-DEREGISTERED/NORMAL-SERVICE'
    elif change == 'emergency': s['has-emergency'] = True
    elif change == 'pdu': evidence['ues'] = [{'supi': auth['supis'][1], 'upf': {'pfcpSeid': '22'}}]
    elif change == 'smf': evidence['ues'] = [{'supi': auth['supis'][1], 'smf': {'sessionCount': 1}}]
    elif change == 'future': evidence['sources']['amf']['observedAt'] = timestamp(110)
    elif change == 'stale': evidence['sources']['smf']['observedAt'] = timestamp(80)
    elif change == 'sim_missing': s.pop('sim-inserted')
    elif change == 'population': states.pop(auth['supis'][0])
    elif change == 'generation': auth['generation'] = 2
    with pytest.raises(EvidenceUnavailable): driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    assert not any(c[0] == 'patch' or 'kill -TERM 1' in c[-1] or c[0] == 'delete' for c in calls)


def test_limited_native_expiry_during_final_nas_keeps_claim_no_signal(monkeypatch):
    driver, pod, states, auth, evidence, calls = limited_rig(monkeypatch)
    reads = []
    def nas(*args):
        reads.append(1)
        if len(reads) == 2: monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 117)
        return deepcopy(states)
    driver.ue_states = nas
    with pytest.raises(EvidenceUnavailable): driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    assert TERMINAL_SHUTDOWN in pod['metadata']['annotations']
    assert not any('kill -TERM 1' in c[-1] for c in calls)


@pytest.mark.parametrize('limited', [False, True])
@pytest.mark.parametrize('change', ['removed', 'replaced', 'malformed', 'duplicate_key'])
def test_final_nas_read_cannot_erase_or_replace_durable_signal_claim(monkeypatch, limited, change):
    driver, pod, states, auth, evidence, calls = (limited_rig if limited else rig)(monkeypatch)
    reads = []
    def nas(*args):
        reads.append(1)
        if len(reads) == 2:
            if change == 'removed': pod['metadata']['annotations'].pop(TERMINAL_SHUTDOWN)
            elif change == 'malformed': pod['metadata']['annotations'][TERMINAL_SHUTDOWN] = '{invalid'
            elif change == 'duplicate_key':
                raw = pod['metadata']['annotations'][TERMINAL_SHUTDOWN]
                pod['metadata']['annotations'][TERMINAL_SHUTDOWN] = raw[:-1] + ', "version": 1}'
            else:
                value = json.loads(pod['metadata']['annotations'][TERMINAL_SHUTDOWN])
                value['reservedAt'] += 1
                pod['metadata']['annotations'][TERMINAL_SHUTDOWN] = json.dumps(value)
        return deepcopy(states)
    driver.ue_states = nas
    with pytest.raises(EvidenceUnavailable, match='reservation (changed|malformed)'):
        driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    assert not any('kill -TERM 1' in c[-1] for c in calls)
    assert len([c for c in calls if c[0] == 'patch']) == 1  # No repair/reset/re-arm.


@pytest.mark.parametrize('change', ['uid', 'generation', 'allocation', 'restart', 'never', 'image', 'shared',
                                  'registered', 'emergency', 'searching', 'native', 'stale', 'successful', 'stage'])
def test_unsafe_conditions_never_reserve_or_signal(monkeypatch, change):
    driver, pod, states, auth, evidence, calls = rig(monkeypatch)
    expected = deepcopy(pod)
    if change == 'uid': pod['metadata']['uid'] = 'new'
    elif change == 'generation': auth['generation'] = 2
    elif change == 'allocation': pod['metadata']['annotations']['cityverse.io/supis'] = '[]'
    elif change == 'restart': pod['status']['containerStatuses'][0]['restartCount'] = 1
    elif change == 'never': pod['spec']['restartPolicy'] = 'Always'
    elif change == 'image': pod['spec']['containers'][0]['image'] = 'foreign'
    elif change == 'shared': pod['spec']['shareProcessNamespace'] = True
    elif change == 'registered': states[auth['supis'][0]]['mm-state'] = 'MM-REGISTERED/NORMAL-SERVICE'
    elif change == 'emergency': states[auth['supis'][1]]['has-emergency'] = True
    elif change == 'searching': states[auth['supis'][1]]['5u-state'] = '5U2-NOT-UPDATED'
    elif change == 'native': evidence['ues'] = [{'supi': auth['supis'][0], 'smf': {'sessionCount': 1}}]
    elif change == 'stale': evidence['sources']['upf']['observedAt'] = timestamp(80)
    elif change == 'successful': auth['executionOutcome'] = 'passed'
    elif change == 'stage': auth['stage'] = 'registering'
    with pytest.raises(EvidenceUnavailable):
        driver.retire_terminal_owned_pod(expected, evidence, lambda: auth)
    assert not any(c[0] == 'patch' or 'kill -TERM 1' in c[-1] or c[0] == 'delete' for c in calls)


@pytest.mark.parametrize('output', [
    '/other\n123\n940dcbb0-c55e-44a3-96e5-7a8c7091e955\n0000000180004002',
    '/ueransim/nr-ue\n0\n940dcbb0-c55e-44a3-96e5-7a8c7091e955\n0000000180004002',
    '/ueransim/nr-ue\n123\n940dcbb0-c55e-44a3-96e5-7a8c7091e955\n0000000000000000'])
def test_process_identity_or_handler_rejected(monkeypatch, output):
    driver, pod, _, auth, evidence, calls = rig(monkeypatch)
    driver.runner = lambda *a, **k: SimpleNamespace(returncode=0, stdout=output)
    with pytest.raises(EvidenceUnavailable):
        driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    assert not any(c[0] == 'patch' for c in calls)


def test_generation_changed_after_reservation_no_signal(monkeypatch):
    driver, pod, _, auth, evidence, calls = rig(monkeypatch)
    def authority():
        return {**auth, 'generation': 2} if TERMINAL_SHUTDOWN in pod['metadata']['annotations'] else auth
    with pytest.raises(EvidenceUnavailable, match='authority'):
        driver.retire_terminal_owned_pod(pod, evidence, authority)
    assert TERMINAL_SHUTDOWN in pod['metadata']['annotations']
    assert not any('kill -TERM 1' in c[-1] for c in calls)


def test_second_precision_finish_cannot_refresh_pre_exit_native(monkeypatch):
    driver, pod, _, auth, evidence, calls = rig(monkeypatch)
    driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    container = pod['status']['containerStatuses'][0]
    container['state'] = {'terminated': {'exitCode': 0, 'containerID': container['containerID'], 'finishedAt': timestamp(100)}}
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 101)
    for source in evidence['sources'].values(): source['observedAt'] = timestamp(100.6)
    assert driver.retire_terminal_owned_pod(pod, evidence, lambda: auth) == 'termination_observed_waiting_native'
    with pytest.raises(EvidenceUnavailable, match='post-event'):
        driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    assert not any(c[0] == 'delete' for c in calls)


def test_patch_default_text_reproduces_post_write_parser_failure():
    writes = []
    def transport(args, **kwargs):
        writes.append(args)
        return SimpleNamespace(returncode=0, stdout='pod/local-output-test patched\n')
    driver = KubeadmDriver('kubeadm-test', runner=transport)
    with pytest.raises(json.JSONDecodeError):
        driver.kubectl('patch', 'pod', 'local-output-test', '--type=json', '-p', '[]')
    assert len(writes) == 1  # Successful remote write is not rolled back by parsing.


def test_both_shutdown_patches_use_real_json_parser_contract(monkeypatch):
    driver, pod, _, auth, evidence, calls = rig(monkeypatch)
    simulated_kube, simulated_exec = driver.kubectl, driver.runner
    patch_formats = []
    def transport(args, **kwargs):
        if 'patch' not in args:
            return simulated_exec(args, **kwargs)
        result = simulated_kube(*args[args.index('patch'):])
        is_json = '-o' in args and args[args.index('-o')+1] == 'json'
        patch_formats.append(is_json)
        return SimpleNamespace(returncode=0, stdout=json.dumps(result) if is_json else 'pod/cv-ue-g1-0 patched\n')
    driver.runner = transport
    def kube(*args, **kwargs):
        if args[0] == 'patch': return KubeadmDriver.kubectl(driver, *args, **kwargs)
        return simulated_kube(*args, **kwargs)
    driver.kubectl = kube
    assert driver.retire_terminal_owned_pod(pod, evidence, lambda: auth) == 'signal_outcome_unverified'
    container = pod['status']['containerStatuses'][0]
    container['state'] = {'terminated': {'exitCode': 0, 'containerID': container['containerID'], 'finishedAt': timestamp(101)}}
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 102)
    assert driver.retire_terminal_owned_pod(pod, evidence, lambda: auth) == 'termination_observed_waiting_native'
    assert patch_formats == [True, True]
    assert len([c for c in calls if 'kill -TERM 1' in c[-1]]) == 1


@pytest.mark.parametrize('change', ['container', 'exit', 'oldfinish', 'restart'])
def test_invalid_termination_never_deletes(monkeypatch, change):
    driver, pod, _, auth, evidence, calls = rig(monkeypatch)
    driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    container = pod['status']['containerStatuses'][0]
    ended = {'exitCode': 0, 'containerID': container['containerID'], 'finishedAt': timestamp(101)}
    container['state'] = {'terminated': ended}
    if change == 'container': ended['containerID'] = 'containerd://'+'b'*64
    elif change == 'exit': ended['exitCode'] = True
    elif change == 'oldfinish': ended['finishedAt'] = timestamp(99)
    elif change == 'restart': container['restartCount'] = 1
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 103)
    for source in evidence['sources'].values(): source['observedAt'] = timestamp(102)
    with pytest.raises(EvidenceUnavailable):
        driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)
    assert not any(c[0] == 'delete' for c in calls)


def test_ordinary_retirement_routes_only_with_internal_authorizer(monkeypatch):
    driver, pod, _, auth, evidence, calls = rig(monkeypatch)
    with pytest.raises(EvidenceUnavailable, match='registration state'):
        driver.retire_owned_pod(pod, evidence)
    driver.terminal_authorizer = lambda actual: auth
    assert driver.retire_owned_pod(pod, evidence) == 'signal_outcome_unverified'
    assert TERMINAL_SHUTDOWN in pod['metadata']['annotations']
    driver.terminal_authorizer = lambda actual: {**auth, 'executionOutcome': 'passed'}
    with pytest.raises(EvidenceUnavailable, match='authority'):
        driver.retire_owned_pod(pod, evidence)
    assert len([c for c in calls if 'kill -TERM 1' in c[-1]]) == 1


def authority_rig(tmp_path):
    from backend.onprem.runtime.ue import GenerationStore, shards
    from backend.onprem.api.server import terminal_cleanup_authorizer
    store = GenerationStore(tmp_path / 'ue.sqlite')
    counts = {'embb': 2, 'urllc': 0, 'mmtc': 0, 'v2x': 0}
    old, _ = store.request(counts)
    stop, _ = store.request(dict.fromkeys(counts, 0))
    driver = KubeadmDriver('kubeadm-test')
    pod = driver.pod_manifest(old['generation'], 0, shards(old['allocation'], driver.batch_size)[0])
    pod['metadata']['uid'] = 'owned'
    snapshot = {'roundId': 'failed-round', 'generation': old['generation'], 'stage': 'cleaning',
                'executionOutcome': 'failed', 'actions': [
                    {'kind': 'ue_allocation', 'accepted': True, 'generation': old['generation'], 'counts': counts},
                    {'kind': 'ue_stop', 'accepted': True, 'generation': stop['generation']}]}
    ledger = SimpleNamespace(current=lambda: deepcopy(snapshot))
    controller = SimpleNamespace(store=store, driver=driver)
    return terminal_cleanup_authorizer(controller, ledger), pod, snapshot, store, ledger


def test_durable_authorizer_preserves_failed_result(tmp_path):
    authorize, pod, snapshot, _, _ = authority_rig(tmp_path)
    before = deepcopy(snapshot)
    grant = authorize(pod)
    assert grant['podUid'] == 'owned' and grant['supis'] == json.loads(pod['metadata']['annotations']['cityverse.io/supis'])
    assert snapshot == before and grant['executionOutcome'] == 'failed'


@pytest.mark.parametrize('change', ['successful', 'active', 'newround', 'allocation', 'slice', 'stop', 'historical', 'newzero'])
def test_durable_authorizer_rejects_foreign_or_current_state(tmp_path, change):
    authorize, pod, snapshot, store, ledger = authority_rig(tmp_path)
    if change == 'successful': snapshot['executionOutcome'] = 'passed'
    elif change == 'active': snapshot['stage'] = 'registering'
    elif change == 'newround':
        original = ledger.current
        reads = []
        def read():
            reads.append(1)
            return original() if len(reads) == 1 else {**original(), 'roundId': 'replacement'}
        ledger.current = read
    elif change == 'allocation': pod['metadata']['annotations']['cityverse.io/supis'] = '["imsi-208930100000999"]'
    elif change == 'slice': pod['metadata']['labels']['cityverse.io/slice'] = 'v2x'
    elif change == 'stop': snapshot['actions'][1]['accepted'] = False
    elif change == 'historical': snapshot['actions'][0]['counts']['embb'] = 3
    elif change == 'newzero':
        store.request({'embb': 1, 'urllc': 0, 'mmtc': 0, 'v2x': 0})
        store.request({'embb': 0, 'urllc': 0, 'mmtc': 0, 'v2x': 0})
    with pytest.raises(EvidenceUnavailable):
        authorize(pod)
