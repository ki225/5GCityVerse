"""Synthetic source-shaped v2 wire fixtures; NOT native commissioning proof."""
import struct

import pytest

from backend.onprem.policy.policy_observer import CaptureBlocked, Observation, pfcp, tlvs
from backend.onprem.tests.test_onprem_policy_observer import CREATE, ACCEPT, reg, n4, replace_ie, data_packet

PROFILE = 'audio-1mbps-embb-bidir10s-v2'


def ie(kind, raw):
    return struct.pack('!HH', kind, len(raw)) + raw


def synthetic_create(reverse=False, swap_precedence=False):
    """Retain official v1 tunnel encoding; synthesize two independent PCCs."""
    original = tlvs(CREATE[16:])
    chunks = [ie(57, original[57][0])]
    groups = []
    for flow, base, qid, qfi in [
        ('permit out 17 from 10.101.0.2 to 172.22.61.20 5201', 17, 31, 9),
        ('permit out 17 from 172.22.61.20 5203 to 10.101.0.2', 29, 47, 12),
    ]:
        group = []
        precedence = 23 if qid == 31 else 24
        if swap_precedence:
            precedence = 47 - precedence
        for index, raw in enumerate(original[1]):
            raw = replace_ie(raw, [(29, 0)], lambda _: precedence.to_bytes(4, 'big'))
            raw = replace_ie(raw, [(56, 0)], lambda _: (base + index).to_bytes(2, 'big'))
            raw = replace_ie(raw, [(108, 0)], lambda _: (base + index + 100).to_bytes(4, 'big'))
            raw = replace_ie(raw, [(109, 0)], lambda _: qid.to_bytes(4, 'big'))
            encoded = flow.encode()
            raw = replace_ie(raw, [(2, 0), (23, 0)], lambda _: b'\x01\x00' + len(encoded).to_bytes(2, 'big') + encoded)
            group.append(ie(1, raw))
        for index, raw in enumerate(original[3]):
            raw = replace_ie(raw, [(108, 0)], lambda _: (base + index + 100).to_bytes(4, 'big'))
            group.append(ie(3, raw))
        raw = replace_ie(original[7][0], [(109, 0)], lambda _: qid.to_bytes(4, 'big'))
        raw = replace_ie(raw, [(124, 0)], lambda _: bytes([qfi]))
        ul = flow.startswith('permit out 17 from 10.101.0.2 ')
        mbr = (1024, 1000) if ul else (1000, 1024)
        gbr = (1024, 0) if ul else (0, 1024)
        raw = replace_ie(raw, [(26, 0)], lambda _: b''.join(v.to_bytes(5, 'big') for v in mbr))
        raw = replace_ie(raw, [(27, 0)], lambda _: b''.join(v.to_bytes(5, 'big') for v in gbr))
        group.append(ie(7, raw))
        groups.extend(group)
    body = b''.join(chunks + (list(reversed(groups)) if reverse else groups))
    return CREATE[:2] + (len(body) + 12).to_bytes(2, 'big') + CREATE[4:16] + body


def observe(wire):
    value = reg(); value['profileId'] = PROFILE
    obs = Observation(value, 100)
    obs.consume('n4', n4(wire), 101)
    obs.consume('n4', n4(ACCEPT, True), 102)
    return obs


@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize('swap_precedence', [False, True])
def test_v2_dynamic_two_pcc_wire_checkpoint_not_effect(reverse, swap_precedence):
    obs = observe(synthetic_create(reverse, swap_precedence))
    checkpoint = obs.accepted_transactions()[0]
    assert checkpoint['newPdrIds'] == [17, 18, 29, 30]
    assert checkpoint['newQerIds'] == [31, 47]
    assert checkpoint['profileCommissioned'] is False
    assert checkpoint['policyEffectClaimed'] is False
    assert 'classifier' not in checkpoint
    groups = {g['direction']: g for g in checkpoint['classifiers']}
    assert groups['ul']['qerId'] == 31 and groups['ul']['qfi'] == 9
    assert groups['ul']['pdrIds'] == [17, 18] and groups['ul']['farIds'] == [117, 118]
    assert groups['dl']['qerId'] == 47 and groups['dl']['receiverPort'] == 5203
    assert groups['ul']['precedence'] == (24 if swap_precedence else 23)
    assert groups['dl']['precedence'] == (23 if swap_precedence else 24)
    rates = {q['id']: q for q in checkpoint['qers']}
    assert rates[31]['mbrKbps'] == {'ul': 1024, 'dl': 1000}
    assert rates[31]['gbrKbps'] == {'ul': 1024, 'dl': 0}
    assert rates[47]['mbrKbps'] == {'ul': 1000, 'dl': 1024}
    assert rates[47]['gbrKbps'] == {'ul': 0, 'dl': 1024}
    sealed = obs.finish(120, dict(n3=0, n4=0, n6=0))
    assert sealed['pfcpTransactions'] == [checkpoint]
    assert checkpoint['cpSeid'] == pfcp(synthetic_create(), profile_id=PROFILE)['cpSeid']
    assert checkpoint['responseSeid'] == pfcp(ACCEPT)['seid'] == checkpoint['cpSeid']
    assert checkpoint['requestN4'] == {'sourceIp': '172.22.4.10', 'destinationIp': '172.22.4.21',
                                     'sourcePort': 8805, 'destinationPort': 8805}
    assert checkpoint['responseN4'] == {'sourceIp': '172.22.4.21', 'destinationIp': '172.22.4.10',
                                      'sourcePort': 8805, 'destinationPort': 8805}


@pytest.mark.parametrize('case', ['response_seid', 'response_source', 'foreign_peer', 'response_sequence', 'same_time'])
def test_v2_original_wire_correlation_rejects_mismatches(case):
    value = reg(); value['profileId'] = PROFILE
    obs = Observation(value, 100)
    obs.consume('n4', n4(synthetic_create()), 101)
    response = ACCEPT
    if case == 'response_seid': response = response[:4] + (999).to_bytes(8, 'big') + response[12:]
    if case == 'response_sequence': response = response[:12] + (999).to_bytes(3, 'big') + response[15:]
    frame = n4(response, case != 'response_source')
    if case == 'foreign_peer': frame = frame.replace(bytes([172, 22, 4, 21]), bytes([172, 22, 4, 22]))
    with pytest.raises(CaptureBlocked):
        obs.consume('n4', frame, 101 if case == 'same_time' else 102)
        obs.finish(115, {'n3': 0, 'n4': 0, 'n6': 0})


def test_v1_receipt_schema_does_not_gain_v2_correlation_fields():
    obs = Observation(reg(), 100)
    obs.consume('n4', n4(CREATE), 101)
    obs.consume('n4', n4(ACCEPT, True), 102)
    assert not {'cpSeid', 'responseSeid', 'requestN4', 'responseN4'} & obs.accepted_transactions()[0].keys()


@pytest.mark.parametrize('values', [
    (23, 23, 23, 23), (24, 24, 24, 24), (25, 25, 25, 25),
    (23, 23, 25, 25), (24, 24, 25, 25),
    (23, 24, 24, 24), (23, 23, 24, 23),
])
def test_v2_precedence_requires_two_exact_consistent_pairs(values):
    wire = synthetic_create()
    body = wire[16:]
    for index, value in enumerate(values):
        body = replace_ie(body, [(1, index), (29, 0)],
                          lambda _, value=value: value.to_bytes(4, 'big'))
    changed = wire[:2] + (len(body) + 12).to_bytes(2, 'big') + wire[4:16] + body
    with pytest.raises(CaptureBlocked, match='precedence'):
        observe(changed).accepted_transactions()


def test_profiles_do_not_accept_each_others_rule_cardinality():
    with pytest.raises(CaptureBlocked): pfcp(synthetic_create())
    with pytest.raises(CaptureBlocked): observe(CREATE).accepted_transactions()


@pytest.mark.parametrize('interface', ['n3', 'n6'])
@pytest.mark.parametrize('role', ['target', 'control'])
@pytest.mark.parametrize('direction', ['ul', 'dl'])
def test_v2_four_ports_and_direction_are_not_interchangeable(interface, role, direction):
    old = 5201 if role == 'target' else 5202
    port = old + (2 if direction == 'dl' else 0)
    frame = data_packet(interface, role, direction)
    # Synthetic fixture contains this service port once, in the inner UDP header.
    assert frame.count(old.to_bytes(2, 'big')) == 1
    frame = frame.replace(old.to_bytes(2, 'big'), port.to_bytes(2, 'big'))
    value = reg(); value['profileId'] = PROFILE
    obs = Observation(value, 100, per_packet=True)
    obs.consume(interface, frame, 101)
    assert obs.packet_metadata[0]['receiverPort'] == port
    assert obs.packet_metadata[0]['direction'] == direction
    wrong_port = old if direction == 'dl' else old + 2
    wrong = frame.replace(port.to_bytes(2, 'big'), wrong_port.to_bytes(2, 'big'))
    with pytest.raises(CaptureBlocked): Observation(value, 100).consume(interface, wrong, 101)


@pytest.mark.parametrize('case', ['shared_qer', 'same_qfi', 'duplicate_pdr', 'wrong_flow',
    'wrong_far', 'control_teid', 'control_dl', 'rate', 'gate'])
def test_v2_source_shape_mutations_rejected(case):
    wire = synthetic_create(); body = wire[16:]
    mutations = {
        'shared_qer': ([(1, 2), (109, 0)], lambda _: (31).to_bytes(4, 'big')),
        'same_qfi': ([(7, 1), (124, 0)], lambda _: b'\x09'),
        'duplicate_pdr': ([(1, 2), (56, 0)], lambda _: (17).to_bytes(2, 'big')),
        'wrong_flow': ([(1, 2), (2, 0), (23, 0)], lambda raw: raw.replace(b'5203', b'5204')),
        'wrong_far': ([(1, 2), (108, 0)], lambda _: (117).to_bytes(4, 'big')),
        'control_teid': ([(1, 2), (2, 0), (21, 0)], lambda raw: raw[:1] + (2).to_bytes(4, 'big') + raw[5:]),
        'control_dl': ([(3, 3), (4, 0), (84, 0)], lambda raw: raw[:2] + (27).to_bytes(4, 'big') + raw[6:]),
        'rate': ([(7, 1), (26, 0)], lambda _: bytes(10)),
        'gate': ([(7, 1), (25, 0)], lambda _: b'\x01'),
    }
    path, change = mutations[case]
    body = replace_ie(body, path, change)
    wire = wire[:2] + (len(body) + 12).to_bytes(2, 'big') + wire[4:16] + body
    with pytest.raises(CaptureBlocked): observe(wire).accepted_transactions()


@pytest.mark.parametrize('qid_index', [0, 1])
@pytest.mark.parametrize('kind', [26, 27])
@pytest.mark.parametrize('rates', [(1024, 1024), (0, 0), (1000, 1024), (1024, 1000)])
def test_v2_rates_exactly_bound_to_classifier_direction(qid_index, kind, rates):
    expected = {(0, 26): (1024, 1000), (0, 27): (1024, 0),
                (1, 26): (1000, 1024), (1, 27): (0, 1024)}
    if rates == expected[qid_index, kind]:
        return
    wire = synthetic_create()
    body = replace_ie(wire[16:], [(7, qid_index), (kind, 0)],
                      lambda _: b''.join(v.to_bytes(5, 'big') for v in rates))
    changed = wire[:2] + (len(body) + 12).to_bytes(2, 'big') + wire[4:16] + body
    with pytest.raises(CaptureBlocked): observe(changed).accepted_transactions()
