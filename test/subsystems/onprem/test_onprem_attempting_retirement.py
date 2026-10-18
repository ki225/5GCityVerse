import json
from copy import deepcopy
from types import SimpleNamespace

import pytest

from backend.onprem.runtime.kubeadm import KubeadmDriver
from backend.onprem.runtime.ue import BASE_IMSI, EvidenceUnavailable, timestamp


def attempting_state(**overrides):
    state = {
        'mm-state': 'MM-DEREGISTERED/ATTEMPTING-REGISTRATION',
        '5u-state': '5U2-NOT-UPDATED',
        'rm-state': 'RM-DEREGISTERED',
        'cm-state': 'CM-IDLE',
        'sim-inserted': True,
        'has-emergency': False,
    }
    state.update(overrides)
    return state


def driver_with_states(monkeypatch, states):
    driver = KubeadmDriver('onprem-test')
    monkeypatch.setattr(driver, 'ue_states', lambda *_: states)
    return driver


def test_exact_attempting_tuple_is_terminal_retirement_eligible(monkeypatch):
    supi = f'imsi-{BASE_IMSI}'
    driver = driver_with_states(monkeypatch, {supi: attempting_state()})

    states, denied = driver._terminal_denied_states('cv-ue-g1-0', [supi])

    assert states[supi]['mm-state'] == 'MM-DEREGISTERED/ATTEMPTING-REGISTRATION'
    assert denied == [supi]


def test_mixed_attempting_and_mm_null_population_is_eligible(monkeypatch):
    supis = [f'imsi-{BASE_IMSI + index}' for index in range(25)]
    states = {supi: attempting_state() for supi in supis[:23]}
    states.update({supi: {'mm-state': 'MM-NULL', 'has-emergency': False} for supi in supis[23:]})
    driver = driver_with_states(monkeypatch, states)

    _, denied = driver._terminal_denied_states('cv-ue-g1-0', supis)

    assert denied == supis[:23]


def test_existing_rejected_and_limited_terminal_states_are_retained(monkeypatch):
    rejected = f'imsi-{BASE_IMSI}'
    limited = f'imsi-{BASE_IMSI + 1}'
    states = {
        rejected: attempting_state(**{'5u-state': '5U3-ROAMING-NOT-ALLOWED',
                                      'mm-state': 'MM-DEREGISTERED/NO-CELL-AVAILABLE',
                                      'sim-inserted': False}),
        limited: attempting_state(**{'5u-state': '5U1-UPDATED',
                                     'mm-state': 'MM-DEREGISTERED/LIMITED-SERVICE'}),
    }
    driver = driver_with_states(monkeypatch, states)

    _, denied = driver._terminal_denied_states('cv-ue-g1-0', [rejected, limited])

    assert denied == [rejected, limited]


@pytest.mark.parametrize('field,value', [
    ('rm-state', 'RM-REGISTERED'),
    ('cm-state', 'CM-CONNECTED'),
    ('mm-state', 'MM-DEREGISTERED/NORMAL-SERVICE'),
    ('5u-state', '5U1-UPDATED'),
    ('sim-inserted', False),
    ('sim-inserted', None),
])
def test_unsafe_attempting_tuple_variants_are_denied(monkeypatch, field, value):
    supi = f'imsi-{BASE_IMSI}'
    driver = driver_with_states(monkeypatch, {supi: attempting_state(**{field: value})})

    with pytest.raises(EvidenceUnavailable, match='normal sibling deregistration'):
        driver._terminal_denied_states('cv-ue-g1-0', [supi])


@pytest.mark.parametrize('emergency', [True, None])
def test_attempting_tuple_requires_emergency_absent(monkeypatch, emergency):
    supi = f'imsi-{BASE_IMSI}'
    driver = driver_with_states(monkeypatch, {supi: attempting_state(**{'has-emergency': emergency})})

    with pytest.raises(EvidenceUnavailable, match='emergency state'):
        driver._terminal_denied_states('cv-ue-g1-0', [supi])


def test_missing_attempting_population_is_denied(monkeypatch):
    supi = f'imsi-{BASE_IMSI}'
    driver = driver_with_states(monkeypatch, {})

    with pytest.raises(EvidenceUnavailable, match='exact NAS population missing'):
        driver._terminal_denied_states('cv-ue-g1-0', [supi])


def test_attempting_registration_is_not_quiescent():
    assert KubeadmDriver.ue_quiescent(attempting_state()) is False


@pytest.mark.parametrize('native', [
    {'amf': {'registered': True}},
    {'smf': {'sessionCount': 1}},
    {'upf': {'pfcpSeid': '1'}},
])
def test_actual_terminal_retirement_keeps_native_context_from_signal(monkeypatch, native):
    supi = f'imsi-{BASE_IMSI}'
    pod = {
        'metadata': {
            'name': 'cv-ue-g1-0',
            'uid': 'uid1',
            'resourceVersion': '10',
            'labels': {
                'cityverse.io/managed-by': 'onprem-ue-controller',
                'cityverse.io/generation': '1',
            },
            'annotations': {'cityverse.io/supis': json.dumps([supi])},
        },
        'spec': {
            'restartPolicy': 'Never',
            'containers': [{
                'name': 'ue',
                'image': KubeadmDriver('onprem-test').image,
                'command': ['/ueransim/nr-ue', '-c', '/run/ue/config.yaml', '-t', '500', '-n', '1'],
            }],
        },
        'status': {'containerStatuses': [{
            'name': 'ue',
            'restartCount': 0,
            'containerID': 'containerd://' + 'a' * 64,
            'state': {'running': {'startedAt': timestamp(1000)}},
        }]},
    }
    calls = []

    def runner(args, **kwargs):
        calls.append(args)
        if 'get' in args and 'pod' in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps(deepcopy(pod)))
        raise AssertionError(f'unexpected command: {args}')

    driver = KubeadmDriver('onprem-test', runner=runner)
    monkeypatch.setattr(driver, 'ue_states', lambda *_: {supi: attempting_state()})
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 1001.0)
    evidence = {'ues': [{'supi': supi, **native}],
                'sources': {source: {'available': True, 'observedAt': timestamp(1001.0)}
                            for source in ('amf', 'smf', 'upf')}}
    auth = {'executionOutcome': 'failed', 'stage': 'cleaning', 'roundId': 'round-1',
            'generation': 1, 'podUid': 'uid1', 'supis': [supi]}

    with pytest.raises(EvidenceUnavailable, match='native resource remains'):
        driver.retire_terminal_owned_pod(pod, evidence, lambda: auth)

    assert not any('patch' in call or ('exec' in call and 'kill -TERM 1' in call[-1]) for call in calls)
