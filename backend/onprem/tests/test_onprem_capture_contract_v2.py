"""Synthetic v2 contract regressions; not native policy commissioning evidence."""
from copy import deepcopy

import pytest

from backend.onprem.evidence.capture_contract import (SCHEMA_BIDIR, PROFILE_BIDIR, PORTS_BIDIR,
    CaptureContractError, exact_flow_counts, sign_intent, verify_intent,
    target_flow_descriptions, validate_intent)
from backend.onprem.tests.test_onprem_capture_contract import intent, observation


def fixture():
    original = intent()
    raw = observation(original)
    value = deepcopy(original)
    value.update(schemaVersion=SCHEMA_BIDIR, profileId=PROFILE_BIDIR,
                 targetFlowDescriptions=target_flow_descriptions(value['target']['ip']))
    for role in ('target', 'control'):
        value[role].pop('receiverPort')
        value[role]['receiverPorts'] = deepcopy(PORTS_BIDIR[role])
    raw.update(finishedAt=115, nativeObservedAt=115)
    raw['nativeFence'].update(observedAt=115, target=deepcopy(value['target']), control=deepcopy(value['control']))
    raw['windows'] = []
    for receipt in raw['socketReceipts']:
        role, direction = receipt['role'], receipt['direction']
        port = PORTS_BIDIR[role][direction]
        receipt.update(binding=deepcopy(value[role]), startedAt=105, finishedAt=115)
        raw['windows'].append({'role': role, 'direction': direction, 'startedAt': 105, 'finishedAt': 115})
        for side in ('client', 'server'):
            start = receipt[side]['start']
            start['timestamp'] = {'timesecs': 105, 'timemillisecs': 105000}
            start['test_start'].update(target_bitrate=4000000, bidir=0, gso=0, gro=0)
            start['connected'][0]['remote_port' if side == 'client' else 'local_port'] = port
    for packet in raw['packets']:
        port = PORTS_BIDIR[packet['role']][packet['direction']]
        packet['timestamp'] = 106
        packet['receiverPort'] = port
        packet['destinationPort' if packet['direction'] == 'ul' else 'sourcePort'] = port
    return value, raw


def test_v2_four_flow_counts_exact_sockets_and_no_effect_or_native_claim():
    value, raw = fixture()
    before = deepcopy(raw)
    signed = sign_intent(value, key=b'x' * 32, key_id='fixture', now=101)
    assert verify_intent(signed, keys={'fixture': b'x' * 32}, now=102) == value
    result = exact_flow_counts(value, raw, now=116)
    assert result['schemaVersion'] == 'cityverse.policy-flow-counts/v2'
    assert result['profileId'] == PROFILE_BIDIR
    assert result['actualCommonOverlapSeconds'] == 10
    assert result['minimumCommonOverlapSeconds'] == 9
    assert result['policyEffectClaimed'] is False and raw == before
    assert all(n == 1 for roles in result['counts'].values() for counts in roles.values() for n in counts.values())


def move_last_flow(value, raw, delta):
    window = raw['windows'][-1]
    window.update(startedAt=105 + delta, finishedAt=115 + delta)
    receipt = raw['socketReceipts'][-1]
    receipt.update(startedAt=105 + delta, finishedAt=115 + delta)
    for side in ('client', 'server'):
        millis = int((105 + delta) * 1000)
        receipt[side]['start']['timestamp'] = {'timesecs': millis // 1000, 'timemillisecs': millis}
    for packet in raw['packets']:
        if (packet['role'], packet['direction']) == (window['role'], window['direction']):
            packet['timestamp'] = 106 + delta
    raw['finishedAt'] = raw['nativeObservedAt'] = raw['nativeFence']['observedAt'] = 115 + delta


def test_exact_nine_second_common_overlap_passes_without_tolerance_relaxation():
    value, raw = fixture()
    move_last_flow(value, raw, 1)
    assert exact_flow_counts(value, raw, now=117)['actualCommonOverlapSeconds'] == 9
    value, raw = fixture()
    move_last_flow(value, raw, 1.000001)
    with pytest.raises(CaptureContractError, match='common overlap'):
        exact_flow_counts(value, raw, now=117)


@pytest.mark.parametrize('fault', ['schema', 'old_port', 'swapped_ports', 'bool_port', 'extra_port',
    'wrong_ul_classifier', 'wrong_dl_classifier', 'control_classifier', 'missing_classifier'])
def test_v2_intent_ports_and_two_target_classifiers_are_immutable(fault):
    value, _ = fixture()
    if fault == 'schema': value['schemaVersion'] = 'cityverse.policy-capture-intent/v1'
    elif fault == 'old_port': value['target']['receiverPort'] = 5201
    elif fault == 'swapped_ports': value['target']['receiverPorts'] = {'ul': 5203, 'dl': 5201}
    elif fault == 'bool_port': value['target']['receiverPorts']['ul'] = True
    elif fault == 'extra_port': value['target']['receiverPorts']['other'] = 5205
    elif fault == 'wrong_ul_classifier': value['targetFlowDescriptions']['ul'] += ' 9999'
    elif fault == 'wrong_dl_classifier': value['targetFlowDescriptions']['dl'] = value['targetFlowDescriptions']['ul']
    elif fault == 'control_classifier': value['targetFlowDescriptions'] = target_flow_descriptions(value['control']['ip'])
    elif fault == 'missing_classifier': value.pop('targetFlowDescriptions')
    with pytest.raises(CaptureContractError): validate_intent(value, now=101)


@pytest.mark.parametrize('fault', ['missing_window', 'duplicate_window', 'sequential', 'short_raw',
    'wrong_role', 'wrong_direction', 'wrong_service', 'wrong_nat', 'wrong_cookie', 'replayed_cookie',
    'foreign_action', 'foreign_generation', 'foreign_pdu', 'foreign_teid', 'fabricated_n6_ip'])
def test_v2_full_identity_cannot_be_inferred_from_ports(fault):
    value, raw = fixture()
    receipt = raw['socketReceipts'][0]
    if fault == 'missing_window': raw['windows'].pop()
    elif fault == 'duplicate_window': raw['windows'][-1] = deepcopy(raw['windows'][0])
    elif fault == 'sequential': move_last_flow(value, raw, 10)
    elif fault == 'short_raw': receipt['client']['end']['sum'].update(seconds=9, end=9)
    elif fault == 'wrong_role': receipt['role'] = 'control'
    elif fault == 'wrong_direction': receipt['direction'] = 'dl'
    elif fault == 'wrong_service': receipt['server']['start']['connected'][0]['local_port'] = 5203
    elif fault == 'wrong_nat': raw['packets'][1]['sourcePort'] += 1
    elif fault == 'wrong_cookie': receipt['server']['start']['cookie'] = 'foreign-cookie-00000'
    elif fault == 'replayed_cookie':
        for side in ('client', 'server'):
            raw['socketReceipts'][1][side]['start']['cookie'] = receipt[side]['start']['cookie']
    elif fault == 'foreign_action': raw['actionId'] = 'other'
    elif fault == 'foreign_generation': raw['generation'] += 1
    elif fault == 'foreign_pdu': receipt['binding']['seid'] = '999'
    elif fault == 'foreign_teid': raw['packets'][0]['teid'] += 1
    elif fault == 'fabricated_n6_ip': raw['packets'][1]['ueIp'] = value['target']['ip']
    with pytest.raises(CaptureContractError): exact_flow_counts(value, raw, now=126)


@pytest.mark.parametrize('side', ['client', 'server'])
@pytest.mark.parametrize('field,bad', [('version', None), ('version', 'iperf 3.20'),
    ('target_bitrate', 1000000), ('target_bitrate', True), ('bidir', 1), ('gso', 1), ('gro', 1),
    ('duration', 5), ('omit', 1), ('num_streams', 2)])
def test_v2_requires_pinned_fixed_concurrent_traffic_profile(side, field, bad):
    value, raw = fixture()
    start = raw['socketReceipts'][0][side]['start']
    (start if field == 'version' else start['test_start'])[field] = bad
    with pytest.raises(CaptureContractError): exact_flow_counts(value, raw, now=116)


def test_v2_observed_nat_port_translation_is_joined_not_assumed():
    value, raw = fixture()
    raw['socketReceipts'][0]['server']['start']['connected'][0]['remote_port'] = 49001
    raw['packets'][1]['sourcePort'] = 49001
    assert exact_flow_counts(value, raw, now=116)['counts']['ul']['target']['n6'] == 1


def test_v2_window_list_order_does_not_change_identity():
    value, raw = fixture()
    raw['windows'].reverse()
    assert exact_flow_counts(value, raw, now=116)['actualCommonOverlapSeconds'] == 10
