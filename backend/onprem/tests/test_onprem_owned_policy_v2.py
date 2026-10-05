"""Synthetic original-worker/native shapes, never physical commissioning proof."""
from copy import deepcopy
from datetime import datetime, timezone

import pytest

from backend.onprem.policy.owned_policy_v2 import join_v2_owned_delta
from backend.onprem.policy.policy import PolicyBlocked
from backend.onprem.tests.test_onprem_capture_contract_v2 import fixture as contract_fixture
from backend.onprem.tests.test_onprem_policy_observer_v2 import observe, synthetic_create


def iso(n):
    return datetime.fromtimestamp(n, timezone.utc).isoformat()


def fixture():
    intent, _ = contract_fixture()
    target, control = deepcopy(intent['control']), deepcopy(intent['target'])
    target.update(ulTeid=6, dlTeid=28, receiverPorts={'ul': 5201, 'dl': 5203})
    control.update(ulTeid=2, dlTeid=27, receiverPorts={'ul': 5202, 'dl': 5204})
    intent.update(target=target, control=control)
    from backend.onprem.evidence.capture_contract import target_flow_descriptions
    intent['targetFlowDescriptions'] = target_flow_descriptions(target['ip'])
    tx = observe(synthetic_create()).accepted_transactions()[0]
    # The producer fixture follows the independently source-reviewed clean
    # two-PCC precedence set. Preserve whichever direction ordering it emits.
    binding = {'supi': target['supi'], 'ip': target['ip'], 'podUid': target['uePodUid'],
               'tun': target['tun'], 'smContextRef': target['smContextRef'], 'generation': 7}
    snapshot = {'generation': 7, 'policyRevision': 0, 'sequence': 9}
    policy = {'id': intent['actionId'], 'roundId': intent['roundId'], 'state': 'accepted',
              'uri': 'http://cityverse-free5gc-pcf-service:8080/npcf-policyauthorization/v1/app-sessions/observed-id',
              'binding': binding, 'snapshot': snapshot, 'request': {'ascReqData': {'fixture': 'exact-original'}}}
    from backend.onprem.evidence.capture_contract import sign_intent
    from backend.onprem.policy.n5_profile_v2 import build_v2_n5_request
    envelope = sign_intent(intent, key=b'x' * 32, key_id='test', now=100)
    policy['request'] = build_v2_n5_request(envelope,
        {**binding, 'dnn': 'internet', 'sst': 1, 'sd': '000001'}, keys={'test': b'x' * 32}, now=100,
        callback_uri='http://cityverse-af-callback:9082/notifications/action1/' + 'a' * 64)
    execution = {'podUid': intent['upfPodUid'], 'containerID': 'containerd://original',
                 'image': 'image@sha256:' + 'a' * 64, 'observedAt': 100}
    process = {'pid': 7, 'startTicks': 123, 'bootId': intent['upfEpoch'].split(':')[0]}
    obs = {'source': 'native-af-packet', 'actionId': intent['actionId'], 'upfPodUid': intent['upfPodUid'],
           'upfEpoch': intent['upfEpoch'], 'netns': intent['netns'], 'expectedReceiverPodUid': intent['receiverPodUid'],
           'startedAt': 100, 'finishedAt': 115, 'kernelDrops': {'n3': 0, 'n4': 0, 'n6': 0}, 'pfcpTransactions': [tx]}
    frames = []
    for sequence, kind, extra in [(1, 'ready', {'process': process}), (2, 'pfcp_accepted', {'transaction': tx}),
                                  (3, 'sealed', {'observation': obs, 'socketsClosed': True})]:
        frames.append({'frame': {'schema': 'cityverse.capture-worker/v1', 'sequence': sequence, 'type': kind,
           'actionId': intent['actionId'], 'token': 'a' * 64, 'policyEffectClaimed': False, **extra}})
    capture = {'kind': 'capture_ownership', 'policyActionId': policy['id'], 'intent': intent,
               'state': 'capture_sealed', 'envelopeDigest': 'a' * 64, 'executionFence': execution,
               'process': process, 'checkpoints': frames, 'parentFence': {'binding': binding, 'snapshot': snapshot}}
    frames[-1]['frame']['windows'] = [{'role': role, 'direction': direction, 'startedAt': 105, 'finishedAt': 115}
         for role in ('target', 'control') for direction in ('ul', 'dl')]
    baseline = {'schemaVersion': 'cityverse.upf/v1', 'source': 'gtp5g-netlink', 'available': True,
        'errors': [], 'upf': 'upf-embb', 'moduleVersion': '0.10.1', 'epoch': intent['upfEpoch'],
        'netns': 'net:[55]', 'interfaceIndex': 6, 'observedAt': iso(99), 'sessions': [], 'pdrs': [],
        'qers': [], 'residuals': [], 'policyEvidence': {'available': True, 'requiresKubernetesUidFence': True,
        'selectedPdrClaimed': False, 'podUidSource': 'configured-downward-api-unattested',
        'podUid': intent['upfPodUid'], 'epoch': intent['upfEpoch'], 'netns': 'net:[55]',
        'interfaceIndex': 6, 'observedAt': iso(99), 'fars': []}}
    for role in ('target', 'control'):
        owner = intent[role]; seid = int(owner['seid'])
        baseline['sessions'].append({'pfcpSeid': owner['seid'], 'ip': owner['ip'],
              'uplinkTeid': owner['ulTeid'], 'downlinkTeid': owner['dlTeid'], 'observedAt': iso(99)})
        for index, ul in enumerate((True, False), 1):
            baseline['pdrs'].append({'id': index, 'seid': seid, 'farId': index, 'ip': owner['ip'], 'qerIds': [1],
                'ulTeid': owner['ulTeid'] if ul else None, 'upfAddress': '172.22.31.10' if ul else None})
            baseline['policyEvidence']['fars'].append({'id': index, 'seid': seid, 'pfcpSeid': str(seid),
                'relatedPdrIds': [index], 'action': 2, 'dlTeid': None if ul else owner['dlTeid'],
                'gnbAddress': None if ul else '172.22.31.20', 'description': None if ul else 256, 'port': None if ul else 2152})
        baseline['qers'].append({'id': 1, 'seid': seid, 'pfcpSeid': str(seid), 'pdrIds': [1, 2], 'gate': 0,
            'qfi': 1, 'mbrKbps': {'ul': 100000, 'dl': 100000}, 'gbrKbps': {'ul': 0, 'dl': 0},
            'netns': 'net:[55]', 'interfaceIndex': 6, 'observedAt': iso(99)})
    current = deepcopy(baseline)
    current['observedAt'] = current['policyEvidence']['observedAt'] = iso(116)
    current['sessions'] = [deepcopy(baseline['sessions'][1])]
    current['residuals'] = [{'pfcpSeid': target['seid'], 'ip': target['ip'], 'reason': 'incomplete_or_ambiguous_pdr_pair'}]
    for row in current['qers']: row['observedAt'] = iso(116)
    for p in tx['pdrs']:
        ul = p['sourceInterface'] == 0
        current['pdrs'].append({'id': p['id'], 'seid': 2, 'farId': p['farId'], 'ip': target['ip'],
            'qerIds': [p['qerId']], 'ulTeid': target['ulTeid'] if ul else None,
            'upfAddress': '172.22.31.10' if ul else None})
    for q in tx['qers']:
        current['qers'].append({**deepcopy(q), 'seid': 2, 'pfcpSeid': '2',
            'pdrIds': sorted(p['id'] for p in tx['pdrs'] if p['qerId'] == q['id']),
            'netns': 'net:[55]', 'interfaceIndex': 6, 'observedAt': iso(116)})
    for f in tx['fars']:
        dl = f['destinationInterface'] == 0
        current['policyEvidence']['fars'].append({'id': f['id'], 'seid': 2, 'pfcpSeid': '2', 'action': 2,
            'relatedPdrIds': sorted(p['id'] for p in tx['pdrs'] if p['farId'] == f['id']),
            'dlTeid': target['dlTeid'] if dl else None, 'gnbAddress': '172.22.31.20' if dl else None,
            'description': 256 if dl else None, 'port': 2152 if dl else None})
    readback = {'actionId': policy['id'], 'uri': policy['uri'], 'status': 200,
                'body': deepcopy(policy['request']), 'observedAt': 116}
    fences = {'before': execution, 'after': {**execution, 'observedAt': 116}}
    return [policy, capture, baseline, current, readback, fences]


def test_consistent_delta_is_not_physical_provenance_or_effect():
    args = fixture(); original = deepcopy(args)
    result = join_v2_owned_delta(*args, now=117)
    assert result['ownedDeltaMatched'] is True and result['provenanceRequired'] is True
    assert result['acceptedResponseCorrelationRevalidated'] is True
    assert all(result[k] is False for k in ('physicalProvenanceVerified', 'kernelClassifierReadback',
                                           'selectedPdrClaimed', 'effectVerified', 'profileCommissioned'))
    assert args == original and result['observedAt'] == iso(116)


@pytest.mark.parametrize('case', ['epoch', 'rate', 'extra_pdr', 'extra_qer', 'extra_far', 'qer_association',
    'target_control', 'far_teid', 'no_opt_in', 'self_uid', 'container', 'stale', 'predated', 'early',
    'released_invalid', 'wrong_get', 'wrong_frame', 'wrong_receipt', 'control_changed', 'baseline_changed',
    'wrong_profile', 'bool_rate', 'window_short', 'window_before_accepted', 'baseline_policy', 'bad_precedence'])
def test_negative_scope_and_original_evidence(case):
    a = fixture(); p, c, b, n, r, k = a
    if case == 'epoch': n['epoch'] += ':changed'
    elif case == 'rate': n['qers'][-1]['mbrKbps']['dl'] = 1000
    elif case.startswith('extra_'):
        rows = n['policyEvidence']['fars'] if case == 'extra_far' else n[case[6:] + 's']
        row = deepcopy(rows[-1]); row['id'] = 999; rows.append(row)
    elif case == 'qer_association': n['pdrs'][-1]['qerIds'] = [31]
    elif case == 'target_control': n['pdrs'][-1]['ip'] = c['intent']['control']['ip']
    elif case == 'far_teid': n['policyEvidence']['fars'][-1]['dlTeid'] = 27
    elif case == 'no_opt_in': n.pop('policyEvidence')
    elif case == 'self_uid': n['policyEvidence']['podUid'] = c['intent']['receiverPodUid']
    elif case == 'container': k['after']['containerID'] = 'replacement'
    elif case == 'stale': n['observedAt'] = iso(100)
    elif case == 'predated': n['observedAt'] = n['policyEvidence']['observedAt'] = iso(114)
    elif case == 'early': c['state'] = 'capture_pfcp_accepted'
    elif case == 'released_invalid': c.update(state='released', evidenceValidity=False)
    elif case == 'wrong_get': r['body'] = {'ascReqData': {}}
    elif case == 'wrong_frame': c['checkpoints'][-1]['frame']['token'] = 'b' * 64
    elif case == 'wrong_receipt': c['checkpoints'][-1]['frame']['observation']['pfcpTransactions'] = []
    elif case == 'control_changed': n['sessions'][0]['uplinkTeid'] = 555
    elif case == 'baseline_changed': n['qers'][0]['gate'] = 1
    elif case == 'wrong_profile': p['request']['ascReqData']['medComponents']['1']['mirBwUl'] = '2 Mbps'
    elif case == 'bool_rate': n['qers'][-1]['gbrKbps']['ul'] = False
    elif case == 'window_short': c['checkpoints'][-1]['frame']['windows'][0]['finishedAt'] = 110
    elif case == 'window_before_accepted': c['checkpoints'][-1]['frame']['windows'][0]['startedAt'] = 101
    elif case == 'baseline_policy': b['qers'][0]['qfi'] = 9
    elif case == 'bad_precedence': c['checkpoints'][1]['frame']['transaction']['classifiers'][0]['precedence'] = 99
    with pytest.raises(PolicyBlocked): join_v2_owned_delta(*a, now=117)


@pytest.mark.parametrize('case', ['missing_cp', 'missing_peer', 'response_seid', 'cp_zero', 'cp_overflow',
    'request_reversed', 'response_reversed', 'foreign_peer', 'wrong_port', 'sequence', 'bool_sequence',
    'response_early', 'request_future', 'request_nan', 'consistent_ifindex', 'orphan_qer', 'orphan_far',
    'foreign_seid', 'missing_qer', 'snapshot_generation'])
def test_correlation_and_clean_baseline_fail_closed(case):
    a = fixture(); p, c, b, n, _, _ = a
    tx = c['checkpoints'][1]['frame']['transaction']
    if case == 'missing_cp': tx.pop('cpSeid')
    elif case == 'missing_peer': tx.pop('requestN4')
    elif case == 'response_seid': tx['responseSeid'] = '999'
    elif case == 'cp_zero': tx['cpSeid'] = tx['responseSeid'] = '0'
    elif case == 'cp_overflow': tx['cpSeid'] = tx['responseSeid'] = str(2**64)
    elif case == 'request_reversed': tx['requestN4'] = deepcopy(tx['responseN4'])
    elif case == 'response_reversed': tx['responseN4'] = deepcopy(tx['requestN4'])
    elif case == 'foreign_peer': tx['responseN4']['sourceIp'] = '172.22.4.22'
    elif case == 'wrong_port': tx['requestN4']['sourcePort'] = 8806
    elif case == 'sequence': tx['responseSequence'] += 1
    elif case == 'bool_sequence': tx['sequence'] = tx['responseSequence'] = True
    elif case == 'response_early': tx['responseAt'] = 100
    elif case == 'request_future': tx['requestAt'] = 120
    elif case == 'request_nan': tx['requestAt'] = float('nan')
    elif case == 'consistent_ifindex':
        for value in (b, n):
            value['interfaceIndex'] = value['policyEvidence']['interfaceIndex'] = 7
            for q in value['qers']: q['interfaceIndex'] = 7
    elif case in ('orphan_qer', 'foreign_seid'):
        for value in (b, n):
            q = deepcopy(value['qers'][0]); q.update(id=998, pdrIds=[])
            if case == 'foreign_seid': q.update(seid=999, pfcpSeid='999')
            value['qers'].append(q)
    elif case == 'orphan_far':
        for value in (b, n):
            f = deepcopy(value['policyEvidence']['fars'][0]); f.update(id=998, relatedPdrIds=[])
            value['policyEvidence']['fars'].append(f)
    elif case == 'missing_qer':
        for value in (b, n): value['qers'] = [q for q in value['qers'] if not (q['seid'] == 1 and q['id'] == 1)]
    elif case == 'snapshot_generation': p['snapshot']['generation'] = 8
    with pytest.raises(PolicyBlocked): join_v2_owned_delta(*a, now=117)
