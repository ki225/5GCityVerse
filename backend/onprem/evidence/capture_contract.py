"""Pure contracts for a future trusted policy-capture registry, not a service.

Only a trusted backend holding its HMAC key may issue an intent from durable
native journal records. A future authenticated registry must also enforce
single-use action ownership and revision fencing. This module has no I/O,
captures no packets, and cannot prove provenance of input metadata by itself.
Counts are derived from per-packet metadata, NEVER expanded from time bins.

The v1 phased profile is unchanged. Opt-in v2 is a NEW uncommissioned profile:
four concurrent requested-10s, configured-4Mbps jobs; target UL/DL 5201/5203,
control UL/DL 5202/5204. Four actual flow windows (10..11s each) require >=9s
common overlap and paired pinned-iperf timestamp/duration coverage. Configured
load is not measured delivery or policy effect; a fresh official native gate
must prove the new classifier/rule shape before any capability is advertised.
The pure functions cannot prevent replay across calls: durable single-use
capture ownership remains the trusted journal/worker's mandatory responsibility.
"""
from copy import deepcopy
import hashlib
import hmac
import ipaddress
import json
import math
import re


SCHEMA = 'cityverse.policy-capture-intent/v1'
PROFILE = 'audio-1mbps-embb-10s-v1'
SCHEMA_BIDIR = 'cityverse.policy-capture-intent/v2'
PROFILE_BIDIR = 'audio-1mbps-embb-bidir10s-v2'
PORTS_BIDIR = {'target': {'ul': 5201, 'dl': 5203}, 'control': {'ul': 5202, 'dl': 5204}}
UUID = r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}'


class CaptureContractError(ValueError):
    pass


def need(condition, message):
    if not condition:
        raise CaptureContractError(message)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def number(value):
    return type(value) in (int, float) and math.isfinite(value)


def text(value, pattern):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def bidirectional(value):
    return value.get('profileId') == PROFILE_BIDIR


def receiver_port(intent, role, direction):
    row = intent[role]
    return row['receiverPorts'][direction] if bidirectional(intent) else row['receiverPort']


def target_flow_descriptions(target_ip):
    """Two fixed target classifiers; control flows never enter this policy."""
    return {'ul': f'permit in 17 from {target_ip} to 172.22.61.20 5201',
            'dl': f'permit out 17 from 172.22.61.20 5203 to {target_ip}'}


def validate_intent(value, *, now, arming=True):
    return _validate_intent(value, now=now, arming=arming, historical_status=False)


def _validate_intent(value, *, now, arming, historical_status):
    need(isinstance(value, dict), 'Intent schema mismatch')
    v2 = bidirectional(value)
    fields = {
        'schemaVersion', 'profileId', 'actionId', 'roundId', 'generation', 'sourcePolicyRevision',
        'targetPolicyRevision', 'sourceSequence', 'issuedAt', 'expiresAt', 'nativeObservedAt',
        'upfPodUid', 'upfEpoch', 'netns', 'receiverPodUid', 'target', 'control'}
    need(set(value) == fields | ({'targetFlowDescriptions'} if v2 else set()), 'Intent schema mismatch')
    need((value['schemaVersion'], value['profileId']) ==
         ((SCHEMA_BIDIR, PROFILE_BIDIR) if v2 else (SCHEMA, PROFILE)), 'Unverified capture profile')
    need(all(text(value[k], r'[A-Za-z0-9_-]{1,100}') for k in ('actionId', 'roundId')), 'Action/round identity invalid')
    need(all(type(value[k]) is int and value[k] >= 0 for k in
             ('generation', 'sourcePolicyRevision', 'targetPolicyRevision', 'sourceSequence'))
         and value['generation'] > 0 and value['targetPolicyRevision'] == value['sourcePolicyRevision'] + 1,
         'Generation/revision fence invalid')
    need(all(number(v) for v in (now, value['issuedAt'], value['expiresAt'], value['nativeObservedAt'])), 'Clock invalid')
    need(0 <= value['issuedAt'] - value['nativeObservedAt'] <= 15
         and 20 <= value['expiresAt'] - value['issuedAt'] <= 60
         and value['issuedAt'] <= now and (historical_status or now < value['expiresAt']), 'Intent stale, future or expired')
    if arming:
        need(0 <= now - value['nativeObservedAt'] <= 15 and now + 20 <= value['expiresAt'], 'Native arm observation stale or insufficient capture lifetime')
    need(all(text(value[k], UUID) for k in ('upfPodUid', 'receiverPodUid')), 'Physical Pod UID invalid')
    need(type(value['netns']) is int and value['netns'] > 0
         and text(value['upfEpoch'], UUID + r':net:\[' + str(value['netns']) + r'\]:[1-9][0-9]*:' + UUID), 'Native epoch/netns mismatch')
    for role, port in (('target', 5201), ('control', 5202)):
        row = value[role]
        need(isinstance(row, dict) and set(row) == {'supi', 'ip', 'sessionId', 'smContextRef', 'uePodUid', 'tun', 'seid', 'ulTeid', 'dlTeid',
             'receiverPorts' if v2 else 'receiverPort'}, 'UE physical binding schema mismatch')
        need(text(row['supi'], r'imsi-[0-9]{15}') and text(row['smContextRef'], 'urn:uuid:' + UUID)
             and text(row['uePodUid'], UUID) and text(row['tun'], r'(?:uesimtun|ueTun)[0-9]+'), 'UE identity invalid')
        try:
            valid_ip = (type(row['ip']) is str and str(ipaddress.IPv4Address(row['ip'])) == row['ip']
                        and ipaddress.IPv4Address(row['ip']) in ipaddress.IPv4Network('10.101.0.0/21'))
        except (ValueError, TypeError, ipaddress.AddressValueError):
            valid_ip = False
        need(valid_ip, 'Only fixed eMBB UE addresses are admitted')
        need(text(row['sessionId'], r'[1-9][0-9]*') and int(row['sessionId']) <= 255
             and text(row['seid'], r'[1-9][0-9]*') and int(row['seid']) < 2**64, 'Session identity invalid')
        need(all(type(row[k]) is int and 0 < row[k] < 2**32 for k in ('ulTeid', 'dlTeid')), 'TEID invalid')
        if v2:
            need(isinstance(row['receiverPorts'], dict) and set(row['receiverPorts']) == {'ul', 'dl'}
                 and all(type(row['receiverPorts'][d]) is int and row['receiverPorts'][d] == PORTS_BIDIR[role][d]
                         for d in ('ul', 'dl')), 'Fixed direction receiver ports invalid')
        else:
            need(type(row['receiverPort']) is int and row['receiverPort'] == port, 'Fixed receiver port invalid')
    target, control = value['target'], value['control']
    need(all(target[k] != control[k] for k in ('supi', 'ip', 'smContextRef', 'seid', 'ulTeid', 'dlTeid'))
         and (target['uePodUid'], target['tun']) != (control['uePodUid'], control['tun']), 'Target and control are not disjoint')
    if v2:
        need(value['targetFlowDescriptions'] == target_flow_descriptions(target['ip']), 'Fixed target direction classifiers mismatch')
    return deepcopy(value)


def sign_intent(intent, *, key, key_id, now):
    """Trusted journal producer helper, NOT an untrusted HTTP signing route."""
    need(type(key) is bytes and len(key) >= 32 and text(key_id, r'[A-Za-z0-9_-]{1,64}'), 'Registry key configuration invalid')
    body = {'keyId': key_id, 'intent': validate_intent(intent, now=now)}
    return {**body, 'signature': hmac.new(key, canonical(body), hashlib.sha256).hexdigest()}


def verify_intent(envelope, *, keys, now):
    _authenticate_intent(envelope, keys=keys)
    return validate_intent(envelope['intent'], now=now)


def verify_status_intent(envelope, *, keys, now):
    """Authenticate historical ownership for READONLY status, never arm.

    Retains original timestamps, duration and all physical/schema fences;
    only expiry/current native freshness are inapplicable to a status read.
    Future-issued envelopes remain rejected using the actual caller clock.
    """
    _authenticate_intent(envelope, keys=keys)
    return _validate_intent(envelope['intent'], now=now, arming=False, historical_status=True)


def _authenticate_intent(envelope, *, keys):
    need(isinstance(envelope, dict) and set(envelope) == {'keyId', 'intent', 'signature'}, 'Signed intent schema mismatch')
    key_id = envelope['keyId']
    need(text(key_id, r'[A-Za-z0-9_-]{1,64}') and key_id in keys, 'Unknown registry key')
    key = keys[key_id]
    need(type(key) is bytes and len(key) >= 32 and text(envelope['signature'], r'[a-f0-9]{64}'), 'Registry authentication invalid')
    expected = hmac.new(key, canonical({'keyId': key_id, 'intent': envelope['intent']}), hashlib.sha256).hexdigest()
    need(hmac.compare_digest(expected, envelope['signature']), 'Registry authentication invalid')


def paired_sockets(intent, receipts, windows, *, now):
    """Post-capture trusted journal receipts; ephemeral/NAT ports are observed.

    The producer must authenticate these raw client/server records and fence
    both Pod UIDs. This pure join does not establish that physical provenance.
    """
    need(isinstance(receipts, list) and len(receipts) == 4, 'Four trusted paired socket receipts required')
    result, cookies, tuples = {}, set(), set()
    for receipt in receipts:
        need(isinstance(receipt, dict) and set(receipt) == {'role', 'direction', 'binding', 'receiverPodUid',
            'startedAt', 'finishedAt', 'clientExitCode', 'serverExitCode', 'client', 'server'}, 'Socket receipt schema mismatch')
        role, direction = receipt['role'], receipt['direction']
        need(role in ('target', 'control') and direction in ('ul', 'dl') and (role, direction) not in result, 'Duplicate/foreign socket receipt')
        owner = intent[role]
        need(canonical(receipt['binding']) == canonical(owner) and receipt['receiverPodUid'] == intent['receiverPodUid'], 'Socket receipt physical ownership changed')
        window = (next(w for w in windows if w['role'] == role and w['direction'] == direction)
                  if bidirectional(intent) else windows[0 if direction == 'ul' else 1])
        start, end = receipt['startedAt'], receipt['finishedAt']
        need(number(start) and number(end) and start <= window['startedAt'] < window['finishedAt'] <= end
             and 10 <= end - start <= 14 and 0 <= now - end <= 15, 'Socket receipt does not cover fresh receiver phase')
        client, server = receipt['client'], receipt['server']
        need(all(type(receipt[k]) is int and receipt[k] == 0 for k in ('clientExitCode', 'serverExitCode')), 'Worker completion unsuccessful or unknown')
        need(isinstance(client, dict) and isinstance(server, dict) and not client.get('error') and not server.get('error'), 'Raw socket records missing/failed')
        cs, ss = client.get('start'), server.get('start')
        need(isinstance(cs, dict) and isinstance(ss, dict), 'Actual iperf start records missing')
        for raw in (client, server):
            raw_start = raw['start']
            need(raw_start.get('version') == 'iperf 3.21', 'Pinned iperf 3.21 raw version required')
            test = raw_start.get('test_start')
            need(isinstance(test, dict) and test.get('protocol') == 'UDP'
                 and type(test.get('reverse')) is int and test['reverse'] == int(direction == 'dl')
                 and type(test.get('duration')) is int and test['duration'] == 10
                 and type(test.get('num_streams')) is int and test['num_streams'] == 1
                 and type(test.get('omit')) is int and test['omit'] == 0, 'Raw fixed ten-second test configuration mismatch')
            if bidirectional(intent):
                need(all(type(test.get(k)) is int and test[k] == v for k, v in
                         {'target_bitrate': 4000000, 'bidir': 0, 'gso': 0, 'gro': 0}.items()),
                     'Fixed concurrent offered-load configuration mismatch')
            # Pinned iperf 3.21 on_connect emits wall-clock timemillisecs plus
            # timesecs, NOT an exact UDP stream-start timestamp. These bounds
            # reject stale/re-dated JSON; they do not prove continuous offered
            # load throughout the window. The future native gate must establish
            # that separately. 1ms is quantization, NOT clock-skew license.
            # https://github.com/esnet/iperf/blob/3.21/src/iperf_api.c
            stamp = raw_start.get('timestamp')
            need(isinstance(stamp, dict) and type(stamp.get('timemillisecs')) is int
                 and type(stamp.get('timesecs')) is int and stamp['timemillisecs'] >= 0
                 and stamp['timesecs'] == stamp['timemillisecs'] // 1000, 'Raw millisecond timestamp missing or inconsistent')
            raw_time = stamp['timemillisecs'] / 1000
            ending = raw.get('end')
            summary = ending.get('sum') if isinstance(ending, dict) else None
            need(isinstance(summary, dict) and all(number(summary.get(k)) for k in ('start', 'end', 'seconds'))
                 and summary['start'] == 0 and 10 <= summary['seconds'] <= 11
                 and abs(summary['end'] - summary['start'] - summary['seconds']) < 1e-6,
                 'Raw completion duration missing or inconsistent')
            raw_end = raw_time + summary['end']
            need(start - .001 <= raw_time <= window['startedAt'] + .001
                 and window['finishedAt'] <= raw_end + .001 <= end + .002
                 and 0 <= now - raw_end <= 15, 'Raw timestamps do not cover fresh phase; wrapper cannot re-date output')
        cookie = cs.get('cookie')
        need(text(cookie, r'[A-Za-z0-9_./=+-]{16,128}') and cookie == ss.get('cookie') and cookie not in cookies, 'Actual client/server cookies mismatch or replay')
        cookies.add(cookie)
        cc, sc = cs.get('connected'), ss.get('connected')
        need(isinstance(cc, list) and isinstance(sc, list) and len(cc) == len(sc) == 1
             and isinstance(cc[0], dict) and isinstance(sc[0], dict), 'Socket connection ambiguity')
        cc, sc = cc[0], sc[0]
        test = cs.get('test_start', {})
        need(test.get('protocol') == 'UDP' and type(test.get('reverse')) is int
             and test['reverse'] == int(direction == 'dl'), 'Raw socket protocol/direction mismatch')
        port = receiver_port(intent, role, direction)
        need(cc.get('local_host') == owner['ip'] and cc.get('remote_host') == '172.22.61.20'
             and type(cc.get('remote_port')) is int and cc['remote_port'] == port
             and sc.get('local_host') == '172.22.61.20' and sc.get('remote_host') == '172.22.61.10'
             and type(sc.get('local_port')) is int and sc['local_port'] == port, 'Actual socket addresses/service port differ')
        client_port, nat_port = cc.get('local_port'), sc.get('remote_port')
        reserved_ports = (5201, 5202, 5203, 5204) if bidirectional(intent) else (5201, 5202)
        need(all(type(p) is int and 1024 <= p <= 65535 and p not in reserved_ports for p in (client_port, nat_port)), 'Actual client/NAT port invalid or ambiguous')
        flows = {}
        for interface, address, ephemeral in (('n3', owner['ip'], client_port), ('n6', '172.22.61.10', nat_port)):
            flow = (address, ephemeral, '172.22.61.20', port) if direction == 'ul' else ('172.22.61.20', port, address, ephemeral)
            need((interface, *flow) not in tuples, 'Ambiguous actual five-tuple')
            tuples.add((interface, *flow))
            flows[interface] = flow
        result[(role, direction)] = {'flows': flows, 'cookieSha256': hashlib.sha256(cookie.encode()).hexdigest(),
            'startedAt': start, 'finishedAt': end, 'binding': deepcopy(owner), 'receiverPodUid': receipt['receiverPodUid']}
    return result


def exact_flow_counts(intent, observation, *, now):
    """Reduce actual packet metadata into versioned fixed-profile flow windows.

    Metadata arrives from a future authenticated native observer. Validating it
    here is not a replacement for that transport/provenance or native PFCP/FAR
    proof. The result claims counts only, never an installed/effective policy.
    """
    intent = validate_intent(intent, now=now, arming=False)
    need(isinstance(observation, dict) and set(observation) == {'actionId', 'roundId', 'generation',
        'policyRevision', 'upfPodUid', 'upfEpoch', 'netns', 'receiverPodUid', 'source', 'timestampSource',
        'startedAt', 'finishedAt', 'nativeObservedAt', 'nativeFence', 'kernelDrops', 'windows', 'socketReceipts', 'packets'}, 'Observation schema mismatch')
    need(observation['source'] == 'native-af-packet' and observation['timestampSource'] == 'SCM_TIMESTAMPNS', 'Native timestamp source required')
    for field in ('actionId', 'roundId', 'generation', 'upfPodUid', 'upfEpoch', 'netns', 'receiverPodUid'):
        need(type(observation[field]) is type(intent[field]) and observation[field] == intent[field], 'Observation ownership changed')
    need(type(observation['policyRevision']) is int and observation['policyRevision'] == intent['targetPolicyRevision'], 'Policy revision changed')
    start, end, native = (observation[k] for k in ('startedAt', 'finishedAt', 'nativeObservedAt'))
    need(all(number(v) for v in (start, end, native)) and intent['issuedAt'] <= start < end <= intent['expiresAt']
         and end - start <= 60 and 0 <= now - end <= 15 and end <= native <= now
         and 0 <= now - native <= 15, 'Capture/native completion is stale or outside intent')
    fence = observation['nativeFence']
    need(isinstance(fence, dict) and set(fence) == {'observedAt', 'upfPodUid', 'upfEpoch', 'netns', 'receiverPodUid', 'target', 'control'}
         and number(fence['observedAt']) and fence['observedAt'] == native, 'Post-capture native fence missing')
    need(all(canonical(fence[k]) == canonical(intent[k]) for k in
             ('upfPodUid', 'upfEpoch', 'netns', 'receiverPodUid', 'target', 'control')), 'Post-capture physical identity changed')
    drops = observation['kernelDrops']
    need(isinstance(drops, dict) and set(drops) == {'n3', 'n4', 'n6'} and all(type(v) is int and v == 0 for v in drops.values()), 'Kernel drops unavailable or nonzero')
    windows = observation['windows']
    if bidirectional(intent):
        need(isinstance(windows, list) and len(windows) == 4, 'Four concurrent flow windows required')
        keys = set()
        for window in windows:
            need(isinstance(window, dict) and set(window) == {'role', 'direction', 'startedAt', 'finishedAt'}
                 and window['role'] in ('target', 'control') and window['direction'] in ('ul', 'dl')
                 and (window['role'], window['direction']) not in keys
                 and all(number(window[k]) for k in ('startedAt', 'finishedAt'))
                 and start <= window['startedAt'] < window['finishedAt'] <= end
                 and 10 <= window['finishedAt'] - window['startedAt'] <= 11, 'Concurrent flow window invalid')
            keys.add((window['role'], window['direction']))
        need(min(w['finishedAt'] for w in windows) - max(w['startedAt'] for w in windows) >= 9.0,
             'Four-flow common overlap below nine seconds')
    else:
        need(isinstance(windows, list) and len(windows) == 2, 'Two exact receiver phases required')
    for direction, window in ([] if bidirectional(intent) else zip(('ul', 'dl'), windows)):
        need(isinstance(window, dict) and set(window) == {'direction', 'startedAt', 'finishedAt'}
             and window['direction'] == direction and all(number(window[k]) for k in ('startedAt', 'finishedAt'))
             and start <= window['startedAt'] < window['finishedAt'] <= end
             and abs(window['finishedAt'] - window['startedAt'] - 10) < 1e-6, 'Exact ten-second UL then DL windows required')
    if not bidirectional(intent):
        need(windows[0]['finishedAt'] <= windows[1]['startedAt'], 'Traffic phases overlap')
    sockets = paired_sockets(intent, observation['socketReceipts'], windows, now=now)
    packets = observation['packets']
    need(isinstance(packets, list) and 1 <= len(packets) <= 100000, 'Packet metadata bound exceeded or empty')
    counts = {d: {r: {'n3': 0, 'n6': 0} for r in ('target', 'control')} for d in ('ul', 'dl')}
    previous_index = -1
    previous_stamp = {'n3': start, 'n6': start}
    for packet in packets:
        need(isinstance(packet, dict) and set(packet) == {'captureIndex', 'timestamp', 'interface', 'role', 'direction',
            'protocol', 'ueIp', 'sourceIp', 'sourcePort', 'destinationIp', 'destinationPort', 'receiverIp', 'receiverPort', 'teid', 'qfi'}, 'Only actual bounded packet metadata is allowed')
        need(type(packet['captureIndex']) is int and packet['captureIndex'] > previous_index
             and number(packet['timestamp']) and start <= packet['timestamp'] <= end, 'Packet lineage/timestamp is duplicate or out of capture')
        previous_index = packet['captureIndex']
        role, direction, interface = packet['role'], packet['direction'], packet['interface']
        need(role in ('target', 'control') and direction in ('ul', 'dl') and interface in ('n3', 'n6'), 'Foreign flow metadata')
        need(packet['timestamp'] >= previous_stamp[interface], 'Per-interface packet timestamps regressed')
        previous_stamp[interface] = packet['timestamp']
        owner = intent[role]
        port = receiver_port(intent, role, direction)
        need(packet['protocol'] == 'UDP' and packet['receiverIp'] == '172.22.61.20'
             and type(packet['receiverPort']) is int and packet['receiverPort'] == port, 'Packet flow does not match registered identity')
        endpoint = owner['ip'] if interface == 'n3' else '172.22.61.10'
        expected_ips = (endpoint, '172.22.61.20') if direction == 'ul' else ('172.22.61.20', endpoint)
        need((packet['sourceIp'], packet['destinationIp']) == expected_ips, 'Actual inner/N6 addressing differs from fixed topology')
        need(type(packet['sourcePort']) is int and type(packet['destinationPort']) is int
             and (packet['sourceIp'], packet['sourcePort'], packet['destinationIp'], packet['destinationPort'])
             == sockets[(role, direction)]['flows'][interface], 'Packet differs from trusted paired actual five-tuple')
        if interface == 'n3':
            need(packet['ueIp'] == owner['ip'] and type(packet['teid']) is int and packet['teid'] == owner['ulTeid' if direction == 'ul' else 'dlTeid']
                 and type(packet['qfi']) is int and 1 <= packet['qfi'] <= 63, 'Native tunnel metadata mismatch')
        else:
            need(packet['ueIp'] is None and packet['teid'] is None and packet['qfi'] is None, 'N6 must not fabricate UE-IP/GTP metadata hidden by SNAT')
        window = (next(w for w in windows if w['role'] == role and w['direction'] == direction)
                  if bidirectional(intent) else windows[0 if direction == 'ul' else 1])
        if window['startedAt'] <= packet['timestamp'] < window['finishedAt']:
            counts[direction][role][interface] += 1
    need(all(value > 0 for roles in counts.values() for interfaces in roles.values() for value in interfaces.values()), 'Missing target/control N3/N6 phase evidence')
    return {'schemaVersion': 'cityverse.policy-flow-counts/v2' if bidirectional(intent) else 'cityverse.policy-flow-counts/v1',
            **({'profileId': PROFILE_BIDIR, 'minimumCommonOverlapSeconds': 9.0,
                'actualCommonOverlapSeconds': min(w['finishedAt'] for w in windows) - max(w['startedAt'] for w in windows)}
               if bidirectional(intent) else {}), 'actionId': intent['actionId'],
            'roundId': intent['roundId'], 'generation': intent['generation'], 'policyRevision': intent['targetPolicyRevision'],
            'upfPodUid': intent['upfPodUid'], 'upfEpoch': intent['upfEpoch'], 'netns': intent['netns'],
            'receiverPodUid': intent['receiverPodUid'], 'source': 'exact-native-packet-metadata',
            'startedAt': start, 'finishedAt': end, 'windows': deepcopy(windows), 'counts': counts,
            'nativeObservedAt': native, 'nativeFenceSha256': hashlib.sha256(canonical(fence)).hexdigest(),
            'kernelDrops': deepcopy(drops), 'packetMetadataCount': len(packets),
            'packetMetadataSha256': hashlib.sha256(canonical(packets)).hexdigest(),
            'socketReceiptSha256': hashlib.sha256(canonical([
                {'role': role, 'direction': direction, **sockets[(role, direction)]}
                for direction in ('ul', 'dl') for role in ('target', 'control')])).hexdigest(),
            'intentSha256': hashlib.sha256(canonical(intent)).hexdigest(), 'policyEffectClaimed': False}
