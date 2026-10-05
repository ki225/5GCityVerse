"""Pure request/schema regressions, not official API or native effect proof."""
from copy import deepcopy
import hashlib
import hmac

import pytest

from backend.onprem.evidence.capture_contract import canonical, sign_intent
from backend.onprem.policy.n5_profile_v2 import build_v2_n5_request, CALLBACK_ORIGIN
from backend.onprem.policy.policy import PolicyBlocked
from backend.onprem.tests.test_onprem_capture_contract_v2 import fixture
from backend.onprem.tests.test_onprem_capture_contract import intent as v1_intent


KEYS = {'test': b'k' * 32}


def inputs():
    intent, _ = fixture()
    target = intent['target']
    binding = {'supi': target['supi'], 'ip': target['ip'], 'dnn': 'internet', 'sst': 1, 'sd': '000001',
               'smContextRef': target['smContextRef'], 'podUid': target['uePodUid'], 'tun': target['tun'],
               'generation': intent['generation']}
    envelope = sign_intent(intent, key=KEYS['test'], key_id='test', now=100)
    callback = CALLBACK_ORIGIN + '/notifications/' + intent['actionId'] + '/' + 'a' * 64
    return envelope, binding, callback


def build(envelope, binding, callback, now=100):
    return build_v2_n5_request(envelope, binding, keys=KEYS, now=now, callback_uri=callback)


def resign_raw(envelope):
    body = {'keyId': envelope['keyId'], 'intent': envelope['intent']}
    envelope['signature'] = hmac.new(KEYS['test'], canonical(body), hashlib.sha256).hexdigest()


def test_two_distinct_single_signed_descriptions_explicit_requested_rates():
    envelope, binding, callback = inputs()
    before = deepcopy((envelope, binding))
    body = build(envelope, binding, callback)
    req = body['ascReqData']
    assert set(body) == {'ascReqData'}
    assert req['supi'] == binding['supi'] and req['ueIpv4'] == binding['ip']
    assert req['sliceInfo'] == {'sst': 1, 'sd': '000001'}
    assert req['notifUri'] == callback and req['dnn'] == 'internet'
    component = req['medComponents']['1']
    assert component['medType'] == 'AUDIO'
    assert all(component[k] == '1 Mbps' for k in ('marBwUl', 'marBwDl', 'mirBwUl', 'mirBwDl'))
    sub = component['medSubComps']
    assert sub == {
        '1': {'fNum': 1, 'fStatus': 'ENABLED', 'fDescs': [envelope['intent']['targetFlowDescriptions']['ul']]},
        '2': {'fNum': 2, 'fStatus': 'ENABLED', 'fDescs': [envelope['intent']['targetFlowDescriptions']['dl']]}}
    assert (envelope, binding) == before
    assert body == build(envelope, binding, callback)
    sub['1']['fDescs'].append('mutated')
    assert len(build(envelope, binding, callback)['ascReqData']['medComponents']['1']['medSubComps']['1']['fDescs']) == 1
    assert not any(k in body for k in ('installed', 'effectVerified', 'capabilityEnabled'))


@pytest.mark.parametrize('key,value', [('supi', 'imsi-208930100000099'), ('ip', '10.101.0.9'),
    ('generation', True), ('generation', 8), ('sst', True), ('sst', 2), ('sd', '000002'),
    ('dnn', 'other'), ('podUid', 'other'), ('tun', 'uesimtun9'), ('smContextRef', 'other')])
def test_exact_native_target_only(key, value):
    envelope, binding, callback = inputs()
    binding[key] = value
    with pytest.raises(PolicyBlocked): build(envelope, binding, callback)


@pytest.mark.parametrize('fault', ['profile', 'direction', 'receiver', 'rate', 'control_port', 'signature'])
def test_even_signed_unsupported_profile_fields_rejected(fault):
    envelope, binding, callback = inputs()
    intent = envelope['intent']
    if fault == 'profile': intent['profileId'] = 'arbitrary'
    if fault == 'direction': intent['targetFlowDescriptions']['ul'] = intent['targetFlowDescriptions']['dl']
    if fault == 'receiver': intent['targetFlowDescriptions']['ul'] = intent['targetFlowDescriptions']['ul'].replace('172.22.61.20', '172.22.62.20')
    if fault == 'rate': intent['uplinkMbps'] = 2
    if fault == 'control_port': intent['control']['receiverPorts']['dl'] = 5203
    resign_raw(envelope)
    if fault == 'signature': envelope['signature'] = '0'*64
    with pytest.raises(ValueError): build(envelope, binding, callback)


@pytest.mark.parametrize('callback', [None, 'http://evil:9082/notifications/action1/'+'a'*64,
    CALLBACK_ORIGIN+'/notifications/wrong/'+'a'*64,
    CALLBACK_ORIGIN+'/notifications/action1/'+'a'*64+'?x=1',
    CALLBACK_ORIGIN+'/notifications/action1/'+'a'*64+'#fragment',
    'http://user@cityverse-af-callback:9082/notifications/action1/'+'a'*64,
    CALLBACK_ORIGIN+'/notifications/action1/short'])
def test_callback_only_registered_action_shaped_fixed_origin(callback):
    envelope, binding, _ = inputs()
    with pytest.raises(PolicyBlocked): build(envelope, binding, callback)


@pytest.mark.parametrize('now', [99, 116, 160, 200])
def test_expired_or_stale_intent_is_not_retimed(now):
    envelope, binding, callback = inputs()
    with pytest.raises(ValueError): build(envelope, binding, callback, now)


def test_v1_rejected_here_without_altering_existing_builder():
    envelope, binding, callback = inputs()
    envelope = sign_intent(v1_intent(), key=KEYS['test'], key_id='test', now=100)
    with pytest.raises(PolicyBlocked, match='v2_profile_required'): build(envelope, binding, callback)
