"""Synthetic contract fixtures only; no capture or physical provenance claim."""
from copy import deepcopy

import pytest

from backend.onprem.evidence.capture_contract import (SCHEMA, PROFILE, CaptureContractError,
    exact_flow_counts, sign_intent, validate_intent, verify_intent)


def intent():
    def ue(index):
        return {'supi': f'imsi-20893010000000{index}', 'ip': f'10.101.0.{index}', 'sessionId': '1',
            'smContextRef': f'urn:uuid:00000000-0000-0000-0000-{index:012}',
            'uePodUid': '00000000-0000-0000-0000-000000000004', 'tun': f'uesimtun{index-1}',
            'seid': str(index), 'ulTeid': index, 'dlTeid': index + 10, 'receiverPort': 5200 + index}
    return {'schemaVersion': SCHEMA, 'profileId': PROFILE, 'actionId': 'action1', 'roundId': 'round1',
        'generation': 7, 'sourcePolicyRevision': 0, 'targetPolicyRevision': 1, 'sourceSequence': 9,
        'issuedAt': 100, 'expiresAt': 160, 'nativeObservedAt': 99,
        'upfPodUid': '00000000-0000-0000-0000-000000000001',
        'upfEpoch': '00000000-0000-0000-0000-000000000002:net:[55]:6:00000000-0000-0000-0000-000000000003',
        'netns': 55, 'receiverPodUid': '00000000-0000-0000-0000-000000000005',
        'target': ue(1), 'control': ue(2)}


def test_free_ran_ue_tun_can_be_bound_in_signed_capture_intent():
    value = intent()
    value['target']['tun'] = 'ueTun0'
    value['control']['tun'] = 'ueTun1'
    assert validate_intent(value, now=101) == value


def observation(registered):
    packets, receipts = [], []
    for direction, stamp in [('ul', 106), ('dl', 116)]:
        for role in ('target', 'control'):
            owner = registered[role]
            ephemeral = 40000 + len(receipts)
            cookie = 'synthetic-cookie-' + str(len(receipts))
            receipts.append({'role': role, 'direction': direction, 'binding': deepcopy(owner),
                'receiverPodUid': registered['receiverPodUid'], 'startedAt': stamp - 1, 'finishedAt': stamp + 9,
                'clientExitCode': 0, 'serverExitCode': 0,
                'client': {'start': {'cookie': cookie, 'test_start': {'protocol': 'UDP', 'reverse': int(direction == 'dl')},
                    'connected': [{'local_host': owner['ip'], 'local_port': ephemeral,
                                   'remote_host': '172.22.61.20', 'remote_port': owner['receiverPort']}]}},
                'server': {'start': {'cookie': cookie, 'connected': [{'local_host': '172.22.61.20',
                    'local_port': owner['receiverPort'], 'remote_host': '172.22.61.10', 'remote_port': ephemeral}]}}})
            for side in ('client', 'server'):
                receipts[-1][side]['start'].update(version='iperf 3.21', timestamp={'timesecs': stamp - 1, 'timemillisecs': (stamp - 1) * 1000},
                    test_start={'protocol': 'UDP', 'reverse': int(direction == 'dl'), 'duration': 10, 'num_streams': 1, 'omit': 0})
                receipts[-1][side]['end'] = {'sum': {'start': 0, 'end': 10, 'seconds': 10}}
            for interface in ('n3', 'n6'):
                address = owner['ip'] if interface == 'n3' else '172.22.61.10'
                source, destination = (address, '172.22.61.20') if direction == 'ul' else ('172.22.61.20', address)
                packets.append({'captureIndex': len(packets), 'timestamp': stamp, 'interface': interface,
                    'role': role, 'direction': direction, 'protocol': 'UDP', 'ueIp': owner['ip'] if interface == 'n3' else None,
                    'sourceIp': source, 'destinationIp': destination,
                    'sourcePort': ephemeral if direction == 'ul' else owner['receiverPort'],
                    'destinationPort': owner['receiverPort'] if direction == 'ul' else ephemeral,
                    'receiverIp': '172.22.61.20', 'receiverPort': owner['receiverPort'],
                    'teid': owner['ulTeid' if direction == 'ul' else 'dlTeid'] if interface == 'n3' else None,
                    'qfi': 1 if interface == 'n3' else None})
    return {**{k: registered[k] for k in ('actionId', 'roundId', 'generation', 'upfPodUid', 'upfEpoch', 'netns', 'receiverPodUid')},
        'policyRevision': 1, 'source': 'native-af-packet', 'timestampSource': 'SCM_TIMESTAMPNS',
        'startedAt': 100, 'finishedAt': 125, 'nativeObservedAt': 125, 'kernelDrops': {'n3': 0, 'n4': 0, 'n6': 0},
        'nativeFence': {'observedAt': 125, **{k: deepcopy(registered[k]) for k in ('upfPodUid', 'upfEpoch', 'netns', 'receiverPodUid', 'target', 'control')}},
        'windows': [{'direction': 'ul', 'startedAt': 105, 'finishedAt': 115},
                    {'direction': 'dl', 'startedAt': 115, 'finishedAt': 125}], 'socketReceipts': receipts, 'packets': packets}


def test_signed_trusted_intent_roundtrip_without_echoing_key():
    value = intent()
    signed = sign_intent(value, key=b'x' * 32, key_id='operator-v1', now=101)
    assert verify_intent(signed, keys={'operator-v1': b'x' * 32}, now=102) == value
    assert 'key' not in signed and 'x' * 32 not in str(signed)
    signed['intent']['target']['ip'] = '10.101.0.99'
    with pytest.raises(CaptureContractError, match='authentication'):
        verify_intent(signed, keys={'operator-v1': b'x' * 32}, now=102)


@pytest.mark.parametrize('change', [{'expiresAt': 161}, {'expiresAt': 119}, {'nativeObservedAt': 84},
    {'generation': True}, {'targetPolicyRevision': 3}, {'netns': 56}, {'upfPodUid': 'unknown'},
    {'profileId': 'five-second-profile'}, {'arbitraryInterface': 'eth0'}])
def test_invalid_or_incomplete_intent_fails_closed(change):
    with pytest.raises(CaptureContractError):
        validate_intent({**intent(), **change}, now=101)


@pytest.mark.parametrize('now', [99, 115, 160, 1000])
def test_future_stale_arm_or_expired_intent_rejected(now):
    with pytest.raises(CaptureContractError):
        validate_intent(intent(), now=now)


def test_complete_distinct_physical_control_required():
    for field in ('supi', 'ip', 'smContextRef', 'seid', 'ulTeid', 'dlTeid'):
        value = intent(); value['control'][field] = value['target'][field]
        with pytest.raises(CaptureContractError): validate_intent(value, now=101)
    value = intent(); del value['control']['dlTeid']
    with pytest.raises(CaptureContractError): validate_intent(value, now=101)


def test_exact_counts_derive_only_from_actual_metadata_and_preserve_no_payloads():
    value = intent(); raw = observation(value); original = deepcopy(raw)
    result = exact_flow_counts(value, raw, now=126)
    assert raw == original
    assert result['packetMetadataCount'] == 8 and len(result['packetMetadataSha256']) == 64
    assert result['policyEffectClaimed'] is False
    assert all(n == 1 for roles in result['counts'].values() for interfaces in roles.values() for n in interfaces.values())
    assert not {'packets', 'payload', 'bins'} & result.keys()


@pytest.mark.parametrize('fault', ['dropped', 'missing_drops', 'bool_drops', 'epoch', 'revision', 'receiver',
    'stale', 'future', 'native_stale', 'five_seconds', 'overlap', 'missing_flow', 'duplicate_index',
    'wrong_ip', 'wrong_port', 'wrong_teid', 'wrong_direction', 'payload', 'snat_hidden_ip',
    'timestamp_before', 'timestamp_after', 'too_many', 'bins_instead'])
def test_malformed_foreign_incomplete_or_unprovable_observations_fail(fault):
    value = intent(); raw = observation(value)
    if fault == 'dropped': raw['kernelDrops']['n3'] = 1
    elif fault == 'missing_drops': raw['kernelDrops'].pop('n4')
    elif fault == 'bool_drops': raw['kernelDrops']['n3'] = False
    elif fault == 'epoch': raw['upfEpoch'] = 'changed'
    elif fault == 'revision': raw['policyRevision'] = 2
    elif fault == 'receiver': raw['receiverPodUid'] = 'changed'
    elif fault == 'stale': raw['finishedAt'] = 110
    elif fault == 'future': raw['finishedAt'] = 127
    elif fault == 'native_stale': raw['nativeObservedAt'] = 100
    elif fault == 'five_seconds': raw['windows'][0]['finishedAt'] = 110
    elif fault == 'overlap': raw['windows'][1].update(startedAt=114, finishedAt=124)
    elif fault == 'missing_flow': raw['packets'].pop()
    elif fault == 'duplicate_index': raw['packets'][1]['captureIndex'] = 0
    elif fault == 'wrong_ip': raw['packets'][0]['ueIp'] = '10.101.0.99'
    elif fault == 'wrong_port': raw['packets'][0]['receiverPort'] = 5202
    elif fault == 'wrong_teid': raw['packets'][0]['teid'] = 99
    elif fault == 'wrong_direction': raw['packets'][0]['direction'] = 'dl'
    elif fault == 'payload': raw['packets'][0]['payload'] = 'never-export'
    elif fault == 'snat_hidden_ip': raw['packets'][1]['ueIp'] = value['target']['ip']
    elif fault == 'timestamp_before': raw['packets'][0]['timestamp'] = 99
    elif fault == 'timestamp_after': raw['packets'][-1]['timestamp'] = 126
    elif fault == 'too_many': raw['packets'] = [raw['packets'][0]] * 100001
    elif fault == 'bins_instead': raw.pop('packets'); raw['bins'] = [{'count': 8}]
    with pytest.raises(CaptureContractError): exact_flow_counts(value, raw, now=126)


def test_exact_half_open_window_boundary_not_reconstructed_from_bins():
    value = intent(); raw = observation(value)
    # UL at the exact end must not enter its ten-second phase, even if it
    # shares a coarse 100ms bucket with another packet.
    raw['packets'][0]['timestamp'] = 115
    raw['packets'].sort(key=lambda p: (p['timestamp'], p['captureIndex']))
    for index, packet in enumerate(raw['packets']): packet['captureIndex'] = index
    with pytest.raises(CaptureContractError, match='Missing target/control'):
        exact_flow_counts(value, raw, now=126)


@pytest.mark.parametrize('fault', ['missing', 'duplicate', 'cookie', 'replay', 'uid', 'binding',
    'client_ip', 'server_ip', 'service_port', 'ephemeral', 'multiple', 'direction', 'coverage',
    'foreign_n6_port', 'foreign_n3_port', 'bool_port', 'unpaired_error'])
def test_paired_socket_identity_rejects_foreign_or_ambiguous_flows(fault):
    value = intent(); raw = observation(value); receipt = raw['socketReceipts'][0]
    client = receipt['client']['start']; server = receipt['server']['start']
    if fault == 'missing': raw['socketReceipts'].pop()
    elif fault == 'duplicate': raw['socketReceipts'][1] = deepcopy(receipt)
    elif fault == 'cookie': server['cookie'] = 'different-cookie-000'
    elif fault == 'replay':
        raw['socketReceipts'][1]['client']['start']['cookie'] = client['cookie']
        raw['socketReceipts'][1]['server']['start']['cookie'] = client['cookie']
    elif fault == 'uid': receipt['receiverPodUid'] = value['upfPodUid']
    elif fault == 'binding': receipt['binding']['seid'] = '999'
    elif fault == 'client_ip': client['connected'][0]['local_host'] = value['control']['ip']
    elif fault == 'server_ip': server['connected'][0]['remote_host'] = value['target']['ip']
    elif fault == 'service_port': server['connected'][0]['local_port'] = 5202
    elif fault == 'ephemeral': server['connected'][0]['remote_port'] = 5201
    elif fault == 'multiple': client['connected'].append(deepcopy(client['connected'][0]))
    elif fault == 'direction': client['test_start']['reverse'] = 1
    elif fault == 'coverage': receipt['startedAt'] = 106
    elif fault == 'foreign_n6_port': raw['packets'][1]['sourcePort'] += 1
    elif fault == 'foreign_n3_port': raw['packets'][0]['sourcePort'] += 1
    elif fault == 'bool_port': raw['packets'][0]['sourcePort'] = True
    elif fault == 'unpaired_error': receipt['server']['error'] = 'fixture failure'
    with pytest.raises(CaptureContractError): exact_flow_counts(value, raw, now=126)


def test_observed_nat_port_translation_is_not_assumed_equal_to_client_port():
    value = intent(); raw = observation(value)
    raw['socketReceipts'][0]['server']['start']['connected'][0]['remote_port'] = 49000
    raw['packets'][1]['sourcePort'] = 49000
    result = exact_flow_counts(value, raw, now=126)
    assert result['counts']['ul']['target']['n6'] == 1
    assert len(result['socketReceiptSha256']) == 64
    assert 'synthetic-cookie' not in str(result)


def test_target_and_control_cannot_share_service_port_even_with_different_ephemeral_ports():
    value = intent(); value['control']['receiverPort'] = 5201
    with pytest.raises(CaptureContractError): validate_intent(value, now=101)


@pytest.mark.parametrize('address', [174391297, True, '010.101.0.1', '10.101.0.1 ', b'10.101.0.1'])
def test_ipv4_must_be_canonical_text(address):
    value = intent(); value['target']['ip'] = address
    with pytest.raises(CaptureContractError): validate_intent(value, now=101)


@pytest.mark.parametrize('fault', ['redated', 'seconds_only', 'seconds_mismatch', 'no_end', 'short',
    'inconsistent', 'configured_short', 'process_failed', 'process_unknown', 'raw_future',
    'native_midcapture', 'native_uid', 'native_session', 'native_missing'])
def test_raw_completion_and_postcapture_native_fence_are_required(fault):
    value = intent(); raw = observation(value); receipt = raw['socketReceipts'][0]
    source = receipt['server']
    if fault == 'redated': source['start']['timestamp'] = {'timesecs': 1, 'timemillisecs': 1000}
    elif fault == 'seconds_only': source['start']['timestamp'].pop('timemillisecs')
    elif fault == 'seconds_mismatch': source['start']['timestamp']['timesecs'] = 1
    elif fault == 'no_end': source.pop('end')
    elif fault == 'short': source['end']['sum'].update(end=5, seconds=5)
    elif fault == 'inconsistent': source['end']['sum']['seconds'] = 10.5
    elif fault == 'configured_short': source['start']['test_start']['duration'] = 5
    elif fault == 'process_failed': receipt['clientExitCode'] = 1
    elif fault == 'process_unknown': receipt.pop('serverExitCode')
    elif fault == 'raw_future': source['start']['timestamp'] = {'timesecs': 106, 'timemillisecs': 106000}
    elif fault == 'native_midcapture': raw['nativeObservedAt'] = raw['nativeFence']['observedAt'] = 112
    elif fault == 'native_uid': raw['nativeFence']['upfPodUid'] = value['receiverPodUid']
    elif fault == 'native_session': raw['nativeFence']['target']['seid'] = '999'
    elif fault == 'native_missing': raw.pop('nativeFence')
    with pytest.raises(CaptureContractError): exact_flow_counts(value, raw, now=126)


def test_native_fence_can_be_observed_after_capture_without_refreshing_capture_time():
    value = intent(); raw = observation(value)
    raw['nativeObservedAt'] = raw['nativeFence']['observedAt'] = 125.5
    result = exact_flow_counts(value, raw, now=126)
    assert result['finishedAt'] == 125


@pytest.mark.parametrize('side', ['client', 'server'])
@pytest.mark.parametrize('version', [None, 'iperf 3.20', 'untrusted other iperf', 'iperf 3.21 '])
def test_paired_raw_version_must_be_pinned_on_both_ends(side, version):
    value = intent(); raw = observation(value)
    start = raw['socketReceipts'][0][side]['start']
    if version is None: start.pop('version')
    else: start['version'] = version
    with pytest.raises(CaptureContractError, match='Pinned iperf'):
        exact_flow_counts(value, raw, now=126)
