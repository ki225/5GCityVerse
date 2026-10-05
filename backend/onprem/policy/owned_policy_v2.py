"""UNWIRED consistency join for the uncommissioned directional v2 profile.

Inputs are original trusted-producer journal/exporter records, not public HTTP
proofs. This pure function cannot authenticate their physical provenance. It
does not certify installed classifiers, selected PDRs, or traffic effects.
The native exporter has no SDF/precedence readback; those fields remain decoded
PFCP metadata. A transport/closure gate and a fresh native pilot are mandatory.
"""
from copy import deepcopy
from datetime import datetime
import math
import re

from backend.onprem.evidence.capture_contract import PROFILE_BIDIR, validate_intent, canonical
from backend.onprem.policy.policy import PolicyBlocked


def need(value, code):
    if not value:
        raise PolicyBlocked('owned_v2.' + code)


def stamp(value):
    if type(value) in (int, float) and math.isfinite(value):
        return value
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
            need(parsed.tzinfo is not None, 'timezone')
            return parsed.timestamp()
        except ValueError:
            pass
    raise PolicyBlocked('owned_v2.clock')


def integer(value, maximum=2**32):
    return type(value) is int and 0 < value < maximum


def indexed(rows, *, native=False):
    need(isinstance(rows, list), 'rows')
    result = {}
    for row in rows:
        need(isinstance(row, dict) and integer(row.get('id')), 'id')
        if native:
            need(integer(row.get('seid'), 2**64), 'seid')
        key = (row['seid'], row['id']) if native else row['id']
        need(key not in result, 'duplicate_id')
        result[key] = row
    return result


def stable(row):
    return {k: v for k, v in row.items() if k != 'observedAt'}


def native_tables(value, intent, *, now, historical=False):
    need(value.get('schemaVersion') == 'cityverse.upf/v1'
         and value.get('source') == 'gtp5g-netlink' and value.get('available') is True
         and value.get('errors') == [] and value.get('upf') == 'upf-embb'
         and value.get('moduleVersion') == '0.10.1', 'native_source')
    netns = f"net:[{intent['netns']}]"
    need(value.get('epoch') == intent['upfEpoch'] and value.get('netns') == netns
         and integer(value.get('interfaceIndex'))
         and value['interfaceIndex'] == int(intent['upfEpoch'].split(':')[3]), 'native_epoch')
    observed = stamp(value.get('observedAt'))
    if historical:
        need(observed == intent['nativeObservedAt'] and 0 <= intent['issuedAt'] - observed <= 15,
             'baseline_clock')
    else:
        need(0 <= now - observed <= 15, 'native_stale')
    far = value.get('policyEvidence', {})
    need(far.get('available') is True and far.get('requiresKubernetesUidFence') is True
         and far.get('selectedPdrClaimed') is False
         and far.get('podUidSource') == 'configured-downward-api-unattested'
         and far.get('podUid') == intent['upfPodUid']
         and all(far.get(k) == value.get(k) for k in ('epoch', 'netns', 'interfaceIndex', 'observedAt')),
         'far_opt_in_required')
    tables = {name: indexed(rows, native=True) for name, rows in
              (('pdrs', value.get('pdrs')), ('qers', value.get('qers')), ('fars', far.get('fars')))}
    for row in tables['pdrs'].values():
        need(integer(row['id'], 2**16) and integer(row.get('farId'))
             and isinstance(row.get('qerIds'), list) and row['qerIds']
             and all(integer(q) for q in row['qerIds'])
             and len(set(row['qerIds'])) == len(row['qerIds']), 'native_pdr_ids')
        need((row['seid'], row['farId']) in tables['fars']
             and all((row['seid'], q) in tables['qers'] for q in row['qerIds']), 'native_forward_links')
    for key, qer in tables['qers'].items():
        need(qer.get('pfcpSeid') == str(key[0]) and qer.get('netns') == netns
             and qer.get('interfaceIndex') == value['interfaceIndex']
             and qer.get('observedAt') == value['observedAt'], 'qer_identity')
        need(qer.get('pdrIds') == sorted(p['id'] for p in tables['pdrs'].values()
             if p['seid'] == key[0] and qer['id'] in p.get('qerIds', [])), 'qer_links')
    for key, row in tables['fars'].items():
        need(row.get('pfcpSeid') == str(key[0])
             and row.get('relatedPdrIds') == sorted(p['id'] for p in tables['pdrs'].values()
                 if p['seid'] == key[0] and p.get('farId') == row['id']), 'far_links')
    return tables, observed


def transaction_delta(tx, intent):
    """Revalidate decoded metadata; schema/source labels alone are not proof."""
    target = intent['target']
    cp = tx.get('cpSeid')
    need(isinstance(cp, str) and re.fullmatch('[1-9][0-9]*', cp)
         and int(cp) < 2**64 and tx.get('responseSeid') == cp, 'response_seid')
    request_peer = {'sourceIp': '172.22.4.10', 'destinationIp': '172.22.4.21',
                    'sourcePort': 8805, 'destinationPort': 8805}
    response_peer = {**request_peer, 'sourceIp': '172.22.4.21', 'destinationIp': '172.22.4.10'}
    need(canonical(tx.get('requestN4')) == canonical(request_peer)
         and canonical(tx.get('responseN4')) == canonical(response_peer), 'n4_peer')
    need(intent['issuedAt'] <= stamp(tx.get('requestAt')) < stamp(tx.get('responseAt')) <= intent['expiresAt'],
         'response_clock')
    need(tx.get('operation') == 'SESSION_MODIFICATION' and tx.get('cause') == 1
         and type(tx['cause']) is int and integer(tx.get('sequence'), 2**24)
         and type(tx.get('responseSequence')) is int and tx['responseSequence'] == tx['sequence']
         and tx.get('seid') == target['seid'] and tx.get('profileId') == PROFILE_BIDIR
         and tx.get('policyEffectClaimed') is False and tx.get('profileCommissioned') is False,
         'transaction')
    pdrs, qers, fars = (indexed(tx.get(name)) for name in ('pdrs', 'qers', 'fars'))
    need((len(pdrs), len(qers), len(fars)) == (4, 2, 4)
         and tx.get('newPdrIds') == sorted(pdrs) and tx.get('newQerIds') == sorted(qers), 'cardinality')
    need(all(integer(i, 2**16) for i in pdrs)
         and all(type(i) is int for i in tx['newPdrIds'] + tx['newQerIds']), 'pfcp_id_width')
    groups = tx.get('classifiers')
    need(isinstance(groups, list) and len(groups) == 2
         and {g.get('direction') for g in groups} == {'ul', 'dl'}, 'classifiers')
    seen_p, seen_f, seen_q, seen_qfi, precedences = set(), set(), set(), set(), set()
    for group in groups:
        direction = group['direction']
        flow = intent['targetFlowDescriptions'][direction].replace('permit in ', 'permit out ', 1)
        need(group.get('flowDescription') == flow and group.get('ueIp') == target['ip']
             and group.get('receiverIp') == '172.22.61.20' and group.get('protocol') == 'UDP'
             and type(group.get('receiverPort')) is int
             and group['receiverPort'] == target['receiverPorts'][direction], 'classifier_binding')
        qid = group.get('qerId'); need(integer(qid) and qid in qers and qid not in seen_q, 'qer_group')
        q = qers[qid]
        expected_mbr = {'ul': 1024, 'dl': 1000} if direction == 'ul' else {'ul': 1000, 'dl': 1024}
        expected_gbr = {'ul': 1024, 'dl': 0} if direction == 'ul' else {'ul': 0, 'dl': 1024}
        need(type(q.get('gate')) is int and q['gate'] == 0 and integer(q.get('qfi'), 64)
             and type(group.get('qfi')) is int and group['qfi'] == q['qfi'] and q['qfi'] not in seen_qfi, 'qfi_gate')
        for name, rates in (('mbrKbps', expected_mbr), ('gbrKbps', expected_gbr)):
            need(q.get(name) == rates and all(type(v) is int for v in q[name].values()), 'rates')
        ids, far_ids = group.get('pdrIds'), group.get('farIds')
        need(isinstance(ids, list) and len(ids) == 2 and all(integer(i) and i in pdrs for i in ids)
             and len(set(ids)) == 2 and not seen_p.intersection(ids), 'pdr_group')
        pair = [pdrs[i] for i in ids]
        need({p.get('sourceInterface') for p in pair} == {0, 1}
             and all(type(p['sourceInterface']) is int for p in pair)
             and integer(pair[0].get('precedence')) and pair[0]['precedence'] == pair[1].get('precedence'),
             'pdr_direction_precedence')
        need(type(group.get('precedence')) is int and group['precedence'] == pair[0]['precedence'], 'group_precedence')
        precedences.add(group['precedence'])
        linked = []
        for p in pair:
            need(type(p.get('qerId')) is int and p['qerId'] == qid and p.get('flow') == flow and p.get('ip') == target['ip']
                 and p.get('networkInstance') == 'internet' and integer(p.get('farId'))
                 and p['farId'] in fars and p['farId'] not in seen_f, 'pdr_binding')
            f = fars[p['farId']]; ul = p['sourceInterface'] == 0
            need(f.get('action') == 2 and type(f['action']) is int and f.get('networkInstance') == 'internet'
                 and type(f.get('destinationInterface')) is int and f['destinationInterface'] == (1 if ul else 0), 'far_direction')
            need(canonical(p.get('fteid')) == canonical({'teid': target['ulTeid'], 'ip': '172.22.31.10'} if ul else None)
                 and canonical(f.get('outerHeaderCreation')) == canonical(None if ul else {'teid': target['dlTeid'], 'ip': '172.22.31.20'}), 'tunnel')
            linked.append(f['id']); seen_f.add(f['id'])
        need(far_ids == sorted(linked) and all(type(i) is int for i in far_ids), 'far_group')
        seen_p.update(ids); seen_q.add(qid); seen_qfi.add(q['qfi'])
    need(precedences == {23, 24}, 'clean_baseline_precedence')
    return pdrs, qers, fars


def join_v2_owned_delta(policy_record, capture_record, baseline_upf, current_upf,
                        official_readback, k8s_fences, *, now):
    """Return internal delta consistency ONLY, never installed/effect proof.

    Historical baseline/checkpoints retain original times. Only current native,
    official GET and post K8s fence must meet the 15-second observation budget.
    Signed-envelope authentication is performed by CaptureResources, not this
    pure join; callers must not expose this as a public proof-submission API.
    """
    try:
        return _join(policy_record, capture_record, baseline_upf, current_upf,
                     official_readback, k8s_fences, now=stamp(now))
    except (KeyError, TypeError, ValueError, AttributeError, IndexError):
        raise PolicyBlocked('owned_v2.malformed') from None


def _join(policy, capture, baseline, current, readback, fences, *, now):
    intent = capture['intent']
    validate_intent(intent, now=intent['issuedAt'], arming=False)
    need(intent['profileId'] == PROFILE_BIDIR and intent['issuedAt'] <= now, 'profile')
    need(capture.get('kind') == 'capture_ownership' and capture.get('policyActionId') == policy.get('id') == intent['actionId']
         and capture.get('state') in {'capture_sealed', 'released'}
         and (capture['state'] != 'released' or capture.get('evidenceValidity') is True)
         and re.fullmatch('[a-f0-9]{64}', capture.get('envelopeDigest', '')), 'capture_state')
    need(policy.get('roundId') == intent['roundId'] and policy.get('state') == 'accepted', 'policy_state')
    need(policy.get('binding') == capture['parentFence']['binding']
         and policy.get('snapshot') == capture['parentFence']['snapshot'], 'parent_fence')
    binding = policy['binding']; snapshot = policy['snapshot']
    need(all(binding.get(k) == intent['target'][v] for k, v in
         (('supi', 'supi'), ('ip', 'ip'), ('podUid', 'uePodUid'), ('tun', 'tun'), ('smContextRef', 'smContextRef')))
         and binding.get('generation') == intent['generation']
         and type(snapshot.get('generation')) is int and snapshot['generation'] == intent['generation']
         and snapshot.get('policyRevision') == intent['sourcePolicyRevision']
         and snapshot.get('sequence') == intent['sourceSequence'], 'parent_binding')
    request = policy['request']['ascReqData']
    component = {'medCompN': 1, 'medType': 'AUDIO', 'marBwUl': '1 Mbps', 'marBwDl': '1 Mbps',
                 'mirBwUl': '1 Mbps', 'mirBwDl': '1 Mbps', 'medSubComps': {
                 '1': {'fNum': 1, 'fStatus': 'ENABLED', 'fDescs': [intent['targetFlowDescriptions']['ul']]},
                 '2': {'fNum': 2, 'fStatus': 'ENABLED', 'fDescs': [intent['targetFlowDescriptions']['dl']]}}}
    need(request.get('supi') == intent['target']['supi'] and request.get('ueIpv4') == intent['target']['ip']
         and request.get('dnn') == 'internet' and canonical(request.get('sliceInfo')) == canonical({'sst': 1, 'sd': '000001'})
         and canonical(request.get('medComponents')) == canonical({'1': component}), 'request_profile')
    checkpoints = capture['checkpoints']; need(len(checkpoints) == 3, 'checkpoint_count')
    frames = [c['frame'] for c in checkpoints]
    for seq, (frame, kind) in enumerate(zip(frames, ('ready', 'pfcp_accepted', 'sealed')), 1):
        need(frame.get('schema') == 'cityverse.capture-worker/v1' and frame.get('type') == kind
             and type(frame.get('sequence')) is int and frame['sequence'] == seq
             and frame.get('actionId') == intent['actionId'] and frame.get('token') == capture['envelopeDigest']
             and frame.get('policyEffectClaimed') is False, 'frame_binding')
    need(frames[0].get('process') == capture.get('process') and capture.get('process'), 'process')
    observation = frames[2]['observation']; tx = frames[1]['transaction']
    need(frames[2].get('socketsClosed') is True and observation.get('pfcpTransactions') == [tx]
         and observation.get('source') == 'native-af-packet'
         and observation.get('actionId') == intent['actionId']
         and all(observation.get(k) == intent[k] for k in ('upfPodUid', 'upfEpoch', 'netns'))
         and observation.get('expectedReceiverPodUid') == intent['receiverPodUid']
         and canonical(observation.get('kernelDrops')) == canonical({'n3': 0, 'n4': 0, 'n6': 0}), 'sealed_identity')
    start, finish = stamp(observation['startedAt']), stamp(observation['finishedAt'])
    need(intent['issuedAt'] <= start <= stamp(tx['requestAt']) < stamp(tx['responseAt']) <= finish <= intent['expiresAt'], 'transaction_clock')
    windows = frames[2].get('windows')
    need(isinstance(windows, list) and len(windows) == 4
         and {(w.get('role'), w.get('direction')) for w in windows} ==
         {('target', 'ul'), ('target', 'dl'), ('control', 'ul'), ('control', 'dl')}, 'sealed_windows')
    need(all(stamp(tx['responseAt']) <= stamp(w['startedAt']) < stamp(w['finishedAt']) <= finish
         and 10 <= stamp(w['finishedAt']) - stamp(w['startedAt']) <= 11 for w in windows)
         and min(stamp(w['finishedAt']) for w in windows) - max(stamp(w['startedAt']) for w in windows) >= 9,
         'sealed_window_clock')
    before, btime = native_tables(baseline, intent, now=now, historical=True)
    after, atime = native_tables(current, intent, now=now)
    need(atime >= finish and current['interfaceIndex'] == baseline['interfaceIndex'], 'post_native_fence')
    expected = capture['executionFence']
    for name in ('before', 'after'):
        fence = fences[name]
        need(all(fence.get(k) == expected.get(k) and expected.get(k) for k in ('podUid', 'containerID', 'image'))
             and fence['podUid'] == intent['upfPodUid'], 'kubernetes_identity')
    need(btime <= stamp(fences['before']['observedAt']) <= start
         and atime <= stamp(fences['after']['observedAt']) <= now
         and now - stamp(fences['after']['observedAt']) <= 15, 'kubernetes_clock')
    need(readback.get('actionId') == policy['id'] and readback.get('uri') == policy.get('uri')
         and isinstance(policy.get('uri'), str) and readback.get('status') == 200
         and readback.get('body', {}).get('ascReqData') == policy['request']['ascReqData']
         and finish <= stamp(readback.get('observedAt')) <= now
         and now - stamp(readback['observedAt']) <= 15, 'official_readback')
    pdrs, qers, fars = transaction_delta(tx, intent)
    seid = int(intent['target']['seid'])
    for name, delta in (('pdrs', pdrs), ('qers', qers), ('fars', fars)):
        need(set(after[name]) == set(before[name]) | {(seid, key) for key in delta}
             and not set(before[name]).intersection((seid, key) for key in delta), 'unowned_extra_' + name)
        need(all(canonical(stable(row)) == canonical(stable(after[name][key])) for key, row in before[name].items()), 'baseline_changed_' + name)
    for identifier, p in pdrs.items():
        row = after['pdrs'][seid, identifier]
        ul = p['sourceInterface'] == 0
        need(row.get('ip') == intent['target']['ip'] and row.get('farId') == p['farId']
             and row.get('qerIds') == [p['qerId']]
             and row.get('ulTeid') == (intent['target']['ulTeid'] if ul else None)
             and row.get('upfAddress') == ('172.22.31.10' if ul else None), 'native_pdr')
    for identifier, q in qers.items():
        need(all(canonical(after['qers'][seid, identifier].get(k)) == canonical(q[k]) for k in ('gate', 'qfi', 'mbrKbps', 'gbrKbps')), 'native_qer')
    for identifier, f in fars.items():
        row = after['fars'][seid, identifier]; dl = f['destinationInterface'] == 0
        need(row.get('action') == 2 and all(row.get(k) == v for k, v in {
            'dlTeid': intent['target']['dlTeid'] if dl else None,
            'gnbAddress': '172.22.31.20' if dl else None,
            'description': 256 if dl else None, 'port': 2152 if dl else None}.items()), 'native_far')
    baseline_sessions = {s['pfcpSeid']: s for s in baseline['sessions']}
    need(len(baseline_sessions) == len(baseline['sessions']) == 2 and baseline.get('residuals') == [], 'baseline_sessions')
    for role in ('target', 'control'):
        owner = intent[role]; row = baseline_sessions[owner['seid']]
        need(row.get('ip') == owner['ip'] and row.get('uplinkTeid') == owner['ulTeid']
             and row.get('downlinkTeid') == owner['dlTeid'], 'session_binding')
        owned_pdrs = [p for (s, _), p in before['pdrs'].items() if s == int(owner['seid'])]
        need(len(owned_pdrs) == 2 and all(p.get('ip') == owner['ip'] for p in owned_pdrs)
             and sorted(p.get('ulTeid') or 0 for p in owned_pdrs) == [0, owner['ulTeid']], 'baseline_not_clean')
    need({s for s, _ in before['pdrs']} == {int(intent[r]['seid']) for r in ('target', 'control')}
         and all(type(q.get('qfi')) is int and q['qfi'] in (0, 1) for q in before['qers'].values()),
         'baseline_not_clean')
    owners = {int(intent[r]['seid']) for r in ('target', 'control')}
    need({s for s, _ in before['qers']} == owners and {s for s, _ in before['fars']} == owners
         and all(q['pdrIds'] for q in before['qers'].values())
         and all(f['relatedPdrIds'] for f in before['fars'].values())
         and all(1 <= sum(s == owner for s, _ in before['qers']) <= 2 for owner in owners)
         and all(sum(s == owner for s, _ in before['fars']) == 2 for owner in owners), 'baseline_orphan')
    need(len(current['sessions']) == 1 and stable(current['sessions'][0]) == stable(baseline_sessions[intent['control']['seid']])
         and current.get('residuals') == [{'pfcpSeid': intent['target']['seid'], 'ip': intent['target']['ip'],
              'reason': 'incomplete_or_ambiguous_pdr_pair'}], 'control_or_residual')
    return {'schemaVersion': 'cityverse.owned-policy-delta/v2', 'actionId': policy['id'],
        'roundId': intent['roundId'], 'generation': intent['generation'],
        'policyRevision': intent['targetPolicyRevision'], 'observedAt': current['observedAt'],
        'ownedDeltaMatched': True, 'provenanceRequired': True, 'physicalProvenanceVerified': False,
        # Internal metadata consistency, NOT physical capture provenance.
        'acceptedResponseCorrelationRevalidated': True,
        'kernelClassifierReadback': False, 'selectedPdrClaimed': False, 'effectVerified': False,
        'profileCommissioned': False, 'classifiers': deepcopy(tx['classifiers'])}
