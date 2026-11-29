"""Pure native session identities, vendor joins and complete cohort fences."""
from __future__ import annotations

"""Product functions grouped by responsibility; composed by orchestration.composition.bootstrap."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceError, EvidenceIntegrityFault
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, EVIDENCE_WINDOW, FUTURE_SKEW_SECONDS, FreshnessWindow, age_fresh, is_fresh
from collections import defaultdict
from copy import deepcopy
import ipaddress
import json
import re
import time


def check_freshness(value,*,now,maximum_age):
    from backend.onprem.core.errors import EvidenceUnavailable
    from backend.onprem.core.time_codec import seconds
    value=value if type(value) in (int,float) else seconds(value)
    if not age_fresh(now-value, FreshnessWindow(maximum_age, FUTURE_SKEW_SECONDS)):
        raise EvidenceUnavailable('Native device source stale')


def ueransim_census_fence(census,*,now,maximum_age,network_scope):
    """Compare native state, while validating read timestamps separately.

    Native SMF refreshes each row's observed_at on every inventory read.
    That timestamp is freshness evidence, not a session/configuration
    version. All other native fields (including future fields) stay fenced.
    Row order is not part of a complete inventory's identity.
    """
    check_freshness(census['observed_at'],now=now,maximum_age=maximum_age)
    rows=[]
    for row in census['sessions']:
        if 'observed_at' in row:
            check_freshness(row['observed_at'],now=now,maximum_age=maximum_age)
        rows.append({key:value for key,value in row.items() if key!='observed_at'})
    return (census['smf_boot_epoch'],census['census_revision'],
            sorted(rows,key=lambda row:row['session_key']))


def free_ran_census_fence(census,*,now,maximum_age,network_scope):
    """Stable complete control-plane identity; source clocks stay separate."""
    from backend.onprem.core.errors import EvidenceUnavailable
    fields = ('session_key', 'networkScope', 'supi', 'sessionId', 'smContextRef',
              'establishedEpoch', 'smf_boot_epoch', 'upf_id', 'upf_node_ip',
              'pfcpSeid', 'upfEpoch', 'dnn', 'sst', 'sd', 'created_at')
    if (census.get('source') != 'native-smf-active-sessions' or census.get('complete') is not True
            or census.get('network_scope') != network_scope or not census.get('smf_boot_epoch')):
        raise EvidenceUnavailable('FreeRAN complete native census scope unavailable')
    check_freshness(census['observed_at'],now=now,maximum_age=maximum_age)
    rows = []
    for row in census.get('sessions', ()):
        if any(k not in row for k in fields):
            raise EvidenceIntegrityFault('FreeRAN native census identity is incomplete')
        if 'observed_at' in row:check_freshness(row['observed_at'],now=now,maximum_age=maximum_age)
        rows.append({k:row[k] for k in fields})
    if len({r['session_key'] for r in rows}) != len(rows):
        raise EvidenceIntegrityFault('FreeRAN native census session identity is duplicated')
    return (census['network_scope'], census['smf_boot_epoch'], census.get('census_revision'),
            sorted(rows, key=lambda r:r['session_key']))


def probe_inputs(current, pods, native, *, release_only, endpoints=None):
    """Join owned Pods and SMF targets without waiting for kernel dumps."""
    owned, rows = {}, {}
    for pod in pods:
        meta = pod.get('metadata', {})
        if meta.get('labels', {}).get('cityverse.io/managed-by') != 'onprem-ue-controller':
            continue
        supis = json.loads(meta.get('annotations', {}).get('cityverse.io/supis', '[]'))
        if (not isinstance(supis, list) or not 1 <= len(supis) <= 250
                or any(not isinstance(supi, str) or not re.fullmatch(r'imsi-[0-9]{15}', supi) for supi in supis)):
            raise EvidenceIntegrityFault('Owned UE Pod has malformed SUPI allocation')
        for supi in supis:
            if supi in owned:
                raise EvidenceIntegrityFault('A SUPI is owned by multiple UE Pods')
            owned[supi] = pod
    for item in native['ues']:
        row = deepcopy(item)
        supi = row['supi']
        if supi not in rows:
            rows[supi] = row
            continue
        previous = rows[supi]
        if (not release_only or previous.get('amf', {}).get('registered') is row.get('amf', {}).get('registered')
                or {previous.get('amf', {}).get('registered'), row.get('amf', {}).get('registered')} != {True, False}):
            raise EvidenceIntegrityFault('Duplicate native OAM identity')
        active, residual = (previous, row) if previous['amf']['registered'] else (row, previous)
        rows[supi] = {**active, 'smf': residual.get('smf', active.get('smf', {}))}
    batches = defaultdict(list)
    allocated = {item['supi']: item['slice'] for item in current['allocation']}
    for supi in set(rows) | set(owned):
        row = rows.setdefault(supi, {'supi': supi})
        pod = owned.get(supi)
        row['generation'] = int(pod['metadata']['labels']['cityverse.io/generation']) if pod else -1
        smf = row.get('smf', {})
        if not release_only and pod and smf.get('established') is True and supi in allocated:
            endpoint = (endpoints or {}).get(allocated[supi])
            if not isinstance(endpoint, str) or not endpoint.strip():
                raise EvidenceIntegrityFault('Explicit application probe endpoint is not commissioned')
            batches[pod['metadata']['name']].append(
                {'supi': supi, 'smf': deepcopy(smf), 'endpoint': endpoint})
    return owned, rows, batches


def validate_subscriber_records(expected, tables, groups):
    from backend.onprem.core.settings import SLICES
    snssais = {(item['sst'], item['sd']) for item in SLICES.values()}
    for supi, index in expected.items():
        if any((len(tables[key][supi]) != 1 for key in ('auth', 'am', 'smf'))) or len(tables['sm'][supi]) != 4:
            raise EvidenceIntegrityFault('Subscriber pool lacks unique complete four-slice records')
        auth, am, smf = (tables[key][supi][0] for key in ('auth', 'am', 'smf'))
        group = groups[index // 250]
        if auth.get('encPermanentKey', '').lower() != group['key'].lower() or auth.get('encOpcKey', '').lower() != group['opc'].lower() or auth.get('authenticationMethod') != '5G_AKA':
            raise EvidenceIntegrityFault('Subscriber credential verification failed')
        if am.get('servingPlmnId') != '20893' or {(item['sst'], item['sd']) for item in am.get('nssai', {}).get('singleNssais', [])} != snssais:
            raise EvidenceConflict('Subscriber allowed slices do not match')
        sessions = tables['sm'][supi]
        if {(item['singleNssai']['sst'], item['singleNssai']['sd']) for item in sessions} != snssais or any((item.get('servingPlmnId') != '20893' or 'internet' not in item.get('dnnConfigurations', {}) for item in sessions)):
            raise EvidenceConflict('Subscriber session slice/DNN verification failed')
        selected = smf.get('subscribedSnssaiInfos', {})
        if smf.get('servingPlmnId') != '20893' or any((not any((item.get('dnn') == 'internet' for item in selected.get(f'{sst:02d}{sd}', {}).get('dnnInfos', []))) for sst, sd in snssais)):
            raise EvidenceConflict('Subscriber SMF selection verification failed')


def sctp_associations(raw):
    """Linux /proc/net/sctp/assocs, not LISTEN endpoints; ST3=ESTABLISHED."""
    lines=raw.splitlines()
    if not lines or lines[0].split()[:16]!=['ASSOC','SOCK','STY','SST','ST','HBKT','ASSOC-ID','TX_QUEUE','RX_QUEUE','UID','INODE','LPORT','RPORT','LADDRS','<->','RADDRS']:
        raise EvidenceIntegrityFault('SCTP association schema unavailable')
    result=[]
    for line in lines[1:]:
        if not line.strip():continue
        values=line.split();split=values.index('<->')
        if split<14 or len(values[split+1:])<12:raise EvidenceIntegrityFault('SCTP association row malformed')
        local=[str(ipaddress.IPv4Address(x.removeprefix('*'))) for x in values[13:split]]
        remote=[str(ipaddress.IPv4Address(x.removeprefix('*'))) for x in values[split+1:-11]]
        result.append({'state':int(values[4]),'id':int(values[6]),'localPort':int(values[11]),
                       'remotePort':int(values[12]),'local':local,'remote':remote})
    return result


def current_ngap_peer(config,status,amfs,info,gnb_sctp,amf_sctp):
    """Positive current NG Setup context AND matching two-ended kernel SCTP."""
    from backend.onprem.core.errors import EvidenceUnavailable
    if not isinstance(status,dict) or set(status)!={'is-ngap-up'} or status['is-ngap-up'] is not True or not isinstance(amfs,list) or len(amfs)!=1:
        raise EvidenceUnavailable('Current AMF context unavailable')
    peer_id=amfs[0].get('id');peers=config.get('amfConfigs')
    if type(peer_id) is not int or peer_id<0 or not isinstance(peers,list) or len(peers)!=1:
        raise EvidenceUnavailable('Unique configured AMF unavailable')
    peer=peers[0];local=str(ipaddress.IPv4Address(config['ngapIp']));remote=str(ipaddress.IPv4Address(peer['address']))
    port=peer['port']
    if type(port) is not int or not 1<=port<=65535 or type(info.get('id')) is not int or info['id']!=peer_id or info.get('state')!='CONNECTED' or info.get('address')!=f'{remote}:{port}':
        raise EvidenceConflict('Current NG Setup peer mismatch')
    association=info.get('association',{});aid=association.get('id')
    # UERANSIM v3.2.7 handleAssociationSetup stores amfId here, NOT ascId.
    # Bind that application ID to its context, and kernel association by the
    # unique reciprocal address/port tuple; these numeric domains are distinct.
    if type(aid) is not int or aid!=peer_id or any(type(association.get(k)) is not int or association[k]<=0 for k in ('rx-num','tx-num')):
        raise EvidenceUnavailable('Current NG Setup association unavailable')
    matches=[x for x in sctp_associations(gnb_sctp) if x['state']==3
             and x['local']==[local] and x['remote']==[remote] and x['remotePort']==port]
    if len(matches)!=1:raise EvidenceUnavailable('gNB kernel association unavailable')
    gnb=matches[0]
    matches=[x for x in sctp_associations(amf_sctp) if x['state']==3 and x['local']==[remote]
             and x['remote']==[local] and x['localPort']==port and x['remotePort']==gnb['localPort']]
    if len(matches)!=1:raise EvidenceUnavailable('AMF kernel association unavailable')
    return {'address':remote,'port':port,'gnbAddress':local,'gnbPort':gnb['localPort'],
            'amfContextId':peer_id,'gnbAssociationId':gnb['id'],'amfAssociationId':matches[0]['id'],'ngSetupState':'CONNECTED'}


def join_ueransim_sessions(device, ps_list, bindings, interfaces, *, pod_uid, container_id, process_epoch):
    """Join actual `nr-cli ps-list`, SMF bindings and actual per-PDU TUN proof.

    Callers must fence all three native reads to the same Pod/container/process.
    A native pending row is never an established-session proof. No allocation
    order is used: two retries may legitimately produce different PDU IDs.
    """
    from backend.onprem.core.errors import ContractError
    from backend.onprem.domain.intents.device_contracts import DeviceSessionReadback
    from backend.onprem.domain.intents.device_contracts import NativeSessionInterface
    from backend.onprem.domain.intents.contracts import SessionBinding
    from backend.onprem.domain.intents.contracts import required
    for value in (pod_uid, container_id, process_epoch):
        required(value, 'native_device_incarnation')
    if not isinstance(ps_list, dict) or len(ps_list) != len(device.sessions):
        raise ContractError('native_device_session_coverage_incomplete')
    bindings, interfaces = tuple(bindings), tuple(interfaces)
    if any(type(s) is not SessionBinding or (s.key.network_scope, s.key.supi) != (device.network_scope, device.supi) for s in bindings):
        raise ContractError('foreign_native_device_binding')
    if len({s.key.pdu_session_id for s in bindings}) != len(bindings):
        raise ContractError('duplicate_native_device_binding')
    if any(type(i) is not NativeSessionInterface for i in interfaces) or len({i.pdu_session_id for i in interfaces}) != len(interfaces):
        raise ContractError('duplicate_or_untyped_native_interface')
    if len({i.interface for i in interfaces}) != len(interfaces) or len({i.address for i in interfaces}) != len(interfaces):
        raise ContractError('native_session_paths_not_distinct')
    expected = {(s.dnn, s.snssai): s for s in device.sessions}
    result, consumed = [], set()
    for name, row in ps_list.items():
        match = re.fullmatch(r'PDU Session([1-9]|1[0-5])', name)
        if not match or not isinstance(row, dict) or row.get('state') != 'PS-ACTIVE' or row.get('session-type') != 'IPv4':
            raise ContractError('native_device_session_not_active')
        pdu = int(match[1])
        slice_value = row.get('s-nssai', {})
        if not isinstance(slice_value, dict):
            raise ContractError('native_device_snssai_missing')
        # UERANSIM ToJson(octet/octet3) emits hex strings, not JSON integers.
        # Explicit integer values also support an already-normalized native reader.
        def octet_value(value, size):
            if isinstance(value, str) and re.fullmatch(r'0x[0-9a-fA-F]{'+str(size*2)+r'}', value):
                value = int(value, 16)
            if type(value) is not int or not 0 <= value < 1 << (8*size):
                raise ContractError('native_device_snssai_missing')
            return value
        sst, sd = octet_value(slice_value.get('sst'), 1), octet_value(slice_value.get('sd'), 3)
        snssai = f'{sst}-{sd:06x}'
        spec = expected.get((row.get('apn'), snssai))
        if spec is None or spec.session_id in consumed:
            raise ContractError('native_device_session_classification_mismatch')
        native = [s for s in bindings if s.key.pdu_session_id == pdu]
        paths = [i for i in interfaces if i.pdu_session_id == pdu]
        if len(native) != 1 or len(paths) != 1:
            raise ContractError('native_device_smf_or_interface_missing')
        binding, path = native[0], paths[0]
        if (binding.s_nssai, binding.dnn, binding.service_type, binding.region) != (spec.snssai, spec.dnn, spec.service_type, spec.region):
            raise ContractError('native_device_session_binding_mismatch')
        if spec.applications and binding.flows and set(spec.applications) != {f.application_id for f in binding.flows}:
            raise ContractError('native_device_application_classification_mismatch')
        if row.get('address') != path.address:
            raise ContractError('native_device_session_address_mismatch')
        consumed.add(spec.session_id)
        result.append((spec.session_id, binding, path))
    if len(bindings) != len(result) or len(interfaces) != len(result):
        raise ContractError('native_device_unmapped_session')
    return DeviceSessionReadback(device, pod_uid, container_id, process_epoch, tuple(result))


def verify_bindings(allocation, observations):
    from backend.onprem.core.errors import EvidenceUnavailable
    from backend.onprem.core.time_codec import seconds
    from backend.onprem.core.time_codec import timestamp
    bindings = []
    for item in allocation:
        access = item.get('spatialAccess')
        if not access:
            raise EvidenceIntegrityFault('Spatial UE allocation lacks commissioned gNB binding')
        matches = [r for r in observations.values() if item['supi'] in r['supis']]
        if len(matches) != 1 or matches[0]['gnbId'] != access['gnbId']:
            raise EvidenceConflict('Native UE serving gNB does not match spatial allocation')
        proof = matches[0]
        if not access.get('gnbPodUid') or proof.get('podUid') != access['gnbPodUid']:
            raise EvidenceUnavailable('Native serving gNB incarnation differs from pinned allocation')
        if not is_fresh(seconds(proof.get('observedAt')), time.time(), EVIDENCE_WINDOW):
            raise EvidenceUnavailable('Native UE serving gNB observation expired')
        bindings.append({'supi': item['supi'], 'demandGroupId': access['groupId'], 'gnbId': proof['gnbId'],
                         'servingCellId': proof['cellId'], 'gnbPodUid': proof['podUid'], 'observedAt': proof['observedAt']})
    return {'source': 'native-free-ran-ue-context+reciprocal-ngap-sctp', 'observedAt': timestamp(), 'bindings': bindings}

from uuid import UUID


V2 = 'cityverse.current-state/v2'


IDENTITY_FIELDS = ('sessionKey', 'deviceId', 'supi', 'pduSessionId', 'sessionId',
                   'establishedEpoch', 'smContextRef', 'podUid', 'generation',
                   'snssai', 'dnn', 'upf', 'nativeUpfId', 'upfEpoch', 'ueIp', 'tun', 'slice', 'containerId', 'processEpoch')


def canonical_session_key(value):
    from backend.onprem.core.errors import ContractError
    from backend.onprem.domain.intents.contracts import SessionKey
    try:
        parts = json.loads(value)
        if not isinstance(parts, list) or len(parts) != 4:
            raise ValueError
        key = SessionKey(*parts)
        if key.token != value:
            raise ValueError
        return key
    except (TypeError, ValueError, ContractError):
        raise ContractError('current_session_key_not_canonical') from None


def session_identity(row):
    return row['sessionKey'] if 'sessionKey' in row else row['supi']


def session_rows(snapshot):
    """Malformed v2 never falls back to legacy per-device summaries."""
    from backend.onprem.core.errors import ContractError
    if not isinstance(snapshot, dict):
        raise ContractError('current_snapshot_object_required')
    schema = snapshot.get('schemaVersion')
    if schema != V2:
        if schema not in (None, 'cityverse.current-state/v1'):
            raise ContractError('current_schema_unsupported')
        rows = snapshot.get('perUe', [])
        if not isinstance(rows, list):
            raise ContractError('legacy_current_per_ue_list_required')
        return rows
    rows, devices = snapshot.get('perSession'), snapshot.get('devices')
    if not isinstance(rows, list) or not isinstance(devices, list) or len(devices) > 100 or len(rows) > 1500:
        raise ContractError('v2_current_session_and_device_lists_required')
    generation = snapshot.get('generation')
    revision = snapshot.get('populationRevision', 0)
    if type(revision) is not int or revision < 0:
        raise ContractError('v2_current_population_revision_invalid')
    if type(generation) is not int or generation < 0:
        raise ContractError('v2_current_generation_missing')
    identities, supis, declared = {}, set(), set()
    for device in devices:
        if (not isinstance(device, dict) or any(not isinstance(device.get(k), str) or not device[k]
                for k in ('deviceId', 'supi', 'podUid', 'containerId', 'processEpoch')) or device.get('generation') != generation
                or device.get('processEpoch', '').lower() in {'unknown', 'none', 'null'}
                or not isinstance(device.get('sessionKeys'), list)):
            raise ContractError('v2_current_device_identity_missing')
        if device['deviceId'] in identities or device['supi'] in supis:
            raise ContractError('v2_current_duplicate_device')
        keys = device['sessionKeys']
        if len(keys) > 15 or any(not isinstance(k, str) or len(k) > 2048 for k in keys) or len(set(keys)) != len(keys) or declared.intersection(keys):
            raise ContractError('v2_current_duplicate_session')
        identities[device['deviceId']] = device
        supis.add(device['supi']); declared.update(keys)
    seen, tun_owners, addresses, scopes = set(), set(), set(), {}
    for row in rows:
        if not isinstance(row, dict):
            raise ContractError('v2_current_session_identity_missing')
        key = canonical_session_key(row.get('sessionKey'))
        device = identities.get(row.get('deviceId'), {})
        if (row.get('sessionKey') in seen or row.get('sessionKey') not in device.get('sessionKeys', [])
                or row.get('supi') != key.supi or row.get('supi') != device.get('supi')
                or type(row.get('pduSessionId')) is not int or row['pduSessionId'] != key.pdu_session_id
                or type(row.get('sessionId')) is not int or row['sessionId'] != key.pdu_session_id
                or row.get('establishedEpoch') != key.established_epoch
                or row.get('generation') != generation or row.get('podUid') != device.get('podUid')
                or any(row.get(k) != device.get(k) for k in ('containerId', 'processEpoch'))
                or any(not isinstance(row.get(k), str) or not row[k].strip() or row[k].lower() in {'unknown', 'none', 'null'}
                       for k in ('smContextRef', 'upfEpoch', 'dnn', 'snssai', 'upf', 'nativeUpfId', 'slice', 'tun', 'ueIp'))):
            raise ContractError('v2_current_session_identity_missing')
        if row.get('networkScope', key.network_scope) != key.network_scope:
            raise ContractError('v2_current_session_scope_mismatch')
        try:
            if str(UUID(row['nativeUpfId'])) != row['nativeUpfId']:
                raise ValueError
        except ValueError:
            raise ContractError('v2_current_native_upf_uuid_invalid') from None
        if (device.get('networkScope', key.network_scope) != key.network_scope
                or scopes.setdefault(row['deviceId'], key.network_scope) != key.network_scope):
            raise ContractError('v2_current_session_scope_mismatch')
        match = re.fullmatch(r'([1-9][0-9]{0,2})-([0-9a-f]{6})', row['snssai'])
        if match is None or int(match[1]) > 255:
            raise ContractError('v2_current_session_snssai_invalid')
        if row.get('sst', int(match[1])) != int(match[1]) or row.get('sd', match[2]) not in (match[2], int(match[2], 16)):
            raise ContractError('v2_current_session_snssai_invalid')
        if not re.fullmatch(r'(?:ueTun|uesimtun)[0-9]{1,3}', row['tun']):
            raise ContractError('v2_current_session_tun_invalid')
        try:
            if str(ipaddress.IPv4Address(row['ueIp'])) != row['ueIp']:
                raise ValueError
        except ValueError:
            raise ContractError('v2_current_session_ip_invalid') from None
        if (row['podUid'], row['tun']) in tun_owners or (row['podUid'], row['ueIp']) in addresses:
            raise ContractError('v2_duplicate_tun_or_source_ip_not_supported')
        if row.get('ip', row['ueIp']) != row['ueIp'] or row.get('interface', row['tun']) != row['tun']:
            raise ContractError('v2_current_session_alias_mismatch')
        tun_owners.add((row['podUid'], row['tun'])); addresses.add((row['podUid'], row['ueIp']))
        seen.add(row['sessionKey'])
    if seen != declared:
        raise ContractError('v2_current_session_coverage_incomplete')
    return rows

import hashlib
import math


from backend.onprem.core.time_codec import seconds
from backend.onprem.domain.scenarios.demand import SCENARIO_SLICES

SCHEMA = 'cityverse.native-session-bindings/v1'
SOURCE = 'native-free-ran-ue-typed-cohort/v1'
NATIVE = 'native-free-ran-ue-single-session/v2'
FLAGS = ('amf_registered', 'smf_active', 'pfcp_kernel_verified', 'tun_present', 'connectivity_verified')
FIELDS = set(IDENTITY_FIELDS) | {'sst', 'sd', 'pfcpSeid', 'proof', 'scenario', 'logicalSessionId',
    'service_type', 'region', 'sourceLocation', 'demandGroupId', 'servingCellId', 'nonceDigest'}
PROOF_FIELDS = {'source', 'observedAt', 'sessionKey', *FLAGS, 'mm_registration_source',
    'smfBootEpoch', 'upfEpoch', 'podUid', 'containerId', 'processEpoch', 'spatialRan', 'gnbSearchEndpoint', 'gnbPodUid'}
SPATIAL_FIELDS = {'source', 'supi', 'demandGroupId', 'gnbId', 'servingCellId', 'gnbPodUid', 'gnbSearchEndpoint',
    'gnbN3Address', 'pdr_far_gnb_verified', 'observedAt', 'vendor', 'gnbIncarnation', 'amfIncarnation', 'peer'}
WRAPPER_FIELDS = {'schemaVersion', 'source', 'roundId', 'generation', 'populationRevision', 'observedAt', 'validUntil',
    'openedAt', 'closedAt', 'openingCensusDigest', 'closingCensusDigest', 'deviceCount', 'sessionCount',
    'cohortDigest', 'allocationDigest', 'heldAllocationRef', 'bindingsDigest', 'bindings'}


def validate_session_bindings(snapshot, *, now):
    """Unknown/expired proof stays unknown, even when legacy-looking rows exist."""
    def need(value):
        if not value:
            raise ValueError('Incomplete typed display proof')
    def digest(value):
        return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()
    def sealed(value):
        return isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value)
    def fresh(value):
        stamp = value if type(value) in (int, float) else seconds(value)
        need(math.isfinite(stamp) and is_fresh(stamp, now, EVIDENCE_WINDOW))
        return stamp
    try:
        value = snapshot.get('nativeSessionBindings')
        need(isinstance(value, dict) and set(value) == WRAPPER_FIELDS)
        need(value['schemaVersion'] == SCHEMA and value['source'] == SOURCE and snapshot.get('schemaVersion') == V2)
        need(value['roundId'] == snapshot['roundId'] and type(value['generation']) is int
             and value['generation'] == snapshot['generation'] and type(value['populationRevision']) is int
             and value['populationRevision'] >= 0 and value['populationRevision'] == snapshot.get('populationRevision', 0))
        count = snapshot['allocation']['total']
        need(type(count) is int and 1 <= count <= 100 and type(value['deviceCount']) is int
             and type(value['sessionCount']) is int and value['deviceCount'] == value['sessionCount'] == count)
        observed = fresh(value['observedAt'])
        until = seconds(value['validUntil'])
        need(math.isfinite(until) and 0 < until - now and abs(until - observed - EVIDENCE_MAX_AGE_SECONDS) < .001)
        opened, closed = fresh(value['openedAt']), fresh(value['closedAt'])
        need(opened <= closed <= observed + 1)
        need(all(sealed(value[k]) for k in ('openingCensusDigest', 'closingCensusDigest', 'cohortDigest',
            'allocationDigest', 'heldAllocationRef', 'bindingsDigest')))
        need(value['openingCensusDigest'] == value['closingCensusDigest'])
        bindings = value['bindings']
        need(isinstance(bindings, list) and len(bindings) == count and len(json.dumps(bindings)) <= 1024 * 1024)
        need(digest(bindings) == value['bindingsDigest'])
        native = {r['sessionKey']: r for r in session_rows(snapshot)}
        need(len(native) == count == len(snapshot['devices']))
        need([r['sessionKey'] for r in bindings] == sorted(native))
        need(len({r['deviceId'] for r in bindings}) == len({r['supi'] for r in bindings})
             == len({r['podUid'] for r in bindings}) == count)
        scenarios = {r['supi']: r.get('scenario') for r in snapshot['perUe']}
        need(len(scenarios) == count and set(scenarios) == {r['supi'] for r in bindings})
        for row in bindings:
            need(set(row) <= FIELDS and set(IDENTITY_FIELDS) <= set(row) and sealed(row.get('nonceDigest')))
            actual = native[row['sessionKey']]
            need(all(row.get(k) == actual.get(k) for k in (*IDENTITY_FIELDS, 'pfcpSeid')))
            need(row.get('scenario') in SCENARIO_SLICES and row.get('scenario') == scenarios.get(row['supi']))
            need(isinstance(row.get('pfcpSeid'), str) and 0 < len(row['pfcpSeid']) <= 256)
            need(all(row.get(k) == actual.get(k) for k in ('sourceLocation', 'demandGroupId', 'servingCellId')))
            proof = row['proof']
            need(isinstance(proof, dict) and set(proof) <= PROOF_FIELDS and proof.get('source') == NATIVE)
            fresh(proof.get('observedAt'))
            need(all(proof.get(k) is True for k in FLAGS) and proof.get('sessionKey') == row['sessionKey'])
            need(all(proof.get(k) == row[k] for k in ('podUid', 'containerId', 'processEpoch', 'upfEpoch')))
            need(isinstance(proof.get('smfBootEpoch'), str) and proof['smfBootEpoch'].lower() not in ('', 'unknown', 'none', 'null'))
            spatial = proof.get('spatialRan')
            need(isinstance(spatial, dict) and set(spatial) <= SPATIAL_FIELDS and spatial.get('source') == NATIVE
                 and spatial.get('supi') == row['supi'] and spatial.get('vendor') == 'free-ran-ue'
                 and spatial.get('pdr_far_gnb_verified') is True and spatial.get('gnbPodUid') == proof.get('gnbPodUid'))
            fresh(spatial.get('observedAt'))
            for k in ('gnbIncarnation', 'amfIncarnation'):
                need(isinstance(spatial.get(k), dict) and set(spatial[k]) <= {'podUid', 'containerId', 'imageId', 'restartCount'})
            peer = spatial.get('peer')
            need(isinstance(peer, dict) and set(peer) <= {'address', 'port', 'gnbAddress', 'gnbPort',
                'gnbAssociationId', 'amfAssociationId', 'sctpEstablished'} and peer.get('sctpEstablished') is True)
            need(proof.get('mm_registration_source') == 'native-amf-current-registration+free-ran-gnb-api')
            # No unbounded arbitrary nested objects are forwarded through the display API.
            location = row.get('sourceLocation', {})
            need(isinstance(location, dict) and set(location) <= {'type', 'position', 'buildingId'})
            if location:
                need(location.get('type') == 'point' and set(location.get('position', {})) == {'x', 'y'})
                from backend.onprem.domain.city.projections import city_values
                from backend.onprem.domain.city.definitions import position
                city=city_values()
                # A historical geography pin cannot authorize today's model.
                context=snapshot.get('cityDefinitionRef')
                need(context=={'cityId':city['cityId'],'revision':city['configRevision']})
                position(location['position'], city['coordinates'])
        return deepcopy(value)
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError, RecursionError, EvidenceError):
        return None
