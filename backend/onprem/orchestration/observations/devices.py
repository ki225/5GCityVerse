from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceError, EvidenceIntegrityFault, EvidenceUnavailable

from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS
from copy import deepcopy

import ipaddress

import json

import re

import time

import yaml

from backend.onprem.domain.intents.contracts import SessionBinding, SessionKey

from backend.onprem.domain.intents.device_contracts import (
    DeviceAllocation,
    NativeSessionInterface,
    DEVICE_SPATIAL_FIELDS,
)
from backend.onprem.domain.evidence.sessions import join_ueransim_sessions
from backend.onprem.runtime.ue.devices import validate_device_spatial_context

from backend.onprem.core.settings import SLICES
from backend.onprem.domain.city.population import shards
from backend.onprem.core.time_codec import seconds, timestamp

from backend.onprem.runtime.sources.ueransim import read_probe_batch


from backend.onprem.domain.intents.device_contracts import DeviceSessionReadback


from backend.onprem.domain.evidence.identity import UERANSIM_SOURCE, FREE_RAN_SOURCE

def select_owned_devices(store, generation, device_ids=None):
    """Select one sealed generation and exact optional device subset for any driver."""
    current = store.current()
    if (not current or current['generation'] != generation
            or any('device' not in row for row in current['allocation'])):
        raise EvidenceUnavailable('Native device generation missing')
    selected = current['allocation']
    if device_ids is not None:
        requested = set(device_ids)
        selected = [row for row in selected if row['device']['device_id'] in requested]
        if {row['device']['device_id'] for row in selected} != requested:
            raise EvidenceConflict('Population subset contains an unowned device')
    elif not selected:
        raise EvidenceUnavailable('Native device population missing')
    return current, selected


def prepare_ueransim_capture(self, generation, device_ids=None):
    started = self.clock()
    current, selected = select_owned_devices(self.store, generation, device_ids)
    allocation_digest = self._digest(current['allocation'])
    scope, upfs = self._registered_scope()
    opening = self._census(scope)
    amf_reader = getattr(self.oam, 'collect_registered_devices', None)
    native = amf_reader() if callable(amf_reader) else self.oam.collect()
    required_sources = ('amf',) if callable(amf_reader) else ('amf', 'smf')
    if any((native.get('sources', {}).get(name, {}).get('available') is not True for name in required_sources)):
        raise EvidenceUnavailable('Native AMF/SMF source unavailable')
    for name in required_sources:
        self._fresh(native['sources'][name]['observedAt'])
    amf = {}
    for row in native['ues']:
        if row['supi'] in amf:
            raise EvidenceIntegrityFault('Native AMF registration ambiguous')
        amf[row['supi']] = row['amf']
    subscribers = self.subscribers.collect()
    self._fresh(subscribers['observedAt'])
    if subscribers.get('verifiedCount') != 1000 or subscribers.get('credentialsMatched') is not True:
        raise EvidenceUnavailable('Native subscriber commissioning unavailable')
    dumps = self._dumps(upfs, scope, opening)
    for target, dump in dumps.items():
        if dump.get('source') != 'gtp5g-netlink' or dump.get('available') is not True or dump.get('errors') != [] or (not dump.get('epoch')) or (not isinstance(dump.get('sessions'), list)):
            raise EvidenceUnavailable('Native complete UPF sources unavailable')
        self._fresh(dump['observedAt'])
    all_pods = self.driver.read_pods().get('items', [])
    gnb = self.gnb_reader(all_pods)
    device_rows, session_rows, pod_fences = ([], [], [])
    spatial_bindings, spatial_ran_fences = ([], {})
    for index, unit in enumerate(shards(selected, self.driver.batch_size)):
        index = unit.get('podIndex', index)
        device = DeviceAllocation.from_dict(unit['device'])
        ran = gnb.get(device.access_slice, {})
        if ran.get('ngapAssociated') is not True:
            raise EvidenceUnavailable('Native device access gNB association missing')
        # This producer already closes the current owner/process cut. Keep its
        # clock as provenance, not a second elapsed-age admission deadline.
        endpoint = self.driver.device_profile.gnb_search_endpoint
        if ran.get('gnbSearchEndpoint') != endpoint or not ran.get('gnbPodIp') or (not ran.get('podUid')):
            raise EvidenceConflict('Native device commissioned gNB endpoint proof mismatch')
        spatial = validate_device_spatial_context({k: unit[k] for k in DEVICE_SPATIAL_FIELDS if k in unit}, self.driver.device_profile)
        if spatial:
            if spatial['spatialAccess']['gnbPodUid'] != ran['podUid'] or ran.get('source') != 'native-ngap-sctp/v2' or ran.get('available') is not True or (ran.get('sourceRevision') != self.driver.device_profile.source_revision) or (ran.get('imageDigest') != self.driver.device_profile.image_digest) or (not ran.get('processEpoch')) or (not ran.get('n3NetworkPolicy')):
                raise EvidenceUnavailable('Native spatial gNB incarnation or profile differs from frozen context')
            spatial_ran_fences[device.access_slice] = deepcopy(ran)
        expected = self.driver.pod_manifest(generation, index, unit)
        name = expected['metadata']['name']
        actual = self.driver.read_pod(name)
        identity = self._pod(actual, expected, unit.get('deviceBornAt', current['created']))
        probes = read_probe_batch(lambda *args: self._exec(name, *args), [('addresses', ['python', '-c', 'import json,socket,sys;print(json.dumps(sorted({r[4][0] for r in socket.getaddrinfo(sys.argv[1],4997,socket.AF_INET,socket.SOCK_DGRAM)})))', endpoint]), ('configured', ['python', '-c', "import json;print(json.dumps(json.load(open('/run/ue/config.yaml')).get('gnbSearchList'))) "]), ('process', ['sh', '-c', "readlink /proc/1/exe; awk '{print $22}' /proc/1/stat; cat /proc/sys/kernel/random/boot_id"]), ('node', ['/ueransim/nr-cli', '--dump']), ('status', ['/ueransim/nr-cli', device.supi, '--exec', 'status']), ('ps', ['/ueransim/nr-cli', device.supi, '--exec', 'ps-list']), ('interfaces', ['ip', '-j', '-4', 'address', 'show'])], timeout=10, outer_timeout=12)
        addresses = json.loads(probes['addresses'])
        configured = json.loads(probes['configured'])
        if addresses != [ran['gnbPodIp']] or configured != addresses:
            raise EvidenceConflict('Native UE search destination differs from commissioned isolated gNB')
        process = probes['process'].splitlines()
        if len(process) != 3 or process[0] != '/ueransim/nr-ue' or (not process[1].isdigit()) or (not re.fullmatch('[0-9a-f-]{36}', process[2])):
            raise EvidenceUnavailable('Native device process incarnation unavailable')
        process_epoch = process[2] + ':' + process[1]
        node = probes['node'].strip()
        if node != device.supi:
            raise EvidenceIntegrityFault('Multiple or foreign UE processes in device Pod')
        status = yaml.safe_load(probes['status'])
        if status.get('mm-state') != 'MM-REGISTERED/NORMAL-SERVICE':
            raise EvidenceUnavailable('Native UE MM registration not established')
        if amf.get(device.supi, {}).get('registered') is not True:
            raise EvidenceUnavailable('Native AMF registration not established')
        ps = yaml.safe_load(probes['ps'])
        interfaces = json.loads(probes['interfaces'])
        paths = []
        for label, row in ps.items():
            match = re.fullmatch('PDU Session([1-9]|1[0-5])', label)
            if not match:
                raise EvidenceIntegrityFault('Native PDU list malformed')
            ip = str(ipaddress.IPv4Address(row['address']))
            matching = [r['ifname'] for r in interfaces if re.fullmatch('uesimtun[0-9]{1,3}', r.get('ifname', '')) and any((a.get('family') == 'inet' and a.get('local') == ip for a in r.get('addr_info', [])))]
            if len(matching) != 1:
                raise EvidenceIntegrityFault('Native PDU TUN/IP ambiguous')
            paths.append(NativeSessionInterface(int(match[1]), matching[0], ip))
        native_rows = [r for r in opening['sessions'] if r['supi'] == device.supi]
        bindings = []
        ping_probes = []
        for row in native_rows:
            target_rows = [(target, cfg) for target, cfg in upfs.items() if cfg['native_node_ip'] == row['upf_node_ip']]
            if len(target_rows) != 1:
                raise EvidenceIntegrityFault('Native UPF target not commissioned')
            target, configuration = target_rows[0]
            if configuration.get('native_upf_id') != row['upf_id']:
                raise EvidenceUnavailable('Native UPF UUID changed')
            dump = dumps[target]
            self._fresh(dump['observedAt'])
            path = [p for p in paths if p.pdu_session_id == row['sessionId']]
            kernel = [s for s in dump['sessions'] if str(s.get('pfcpSeid')) == str(row['pfcpSeid'])]
            if len(path) != 1 or len(kernel) != 1 or kernel[0].get('ip') != path[0].address or (kernel[0].get('evidence') != 'kernel-installed-pdr-far') or (dump.get('epoch') != row['upfEpoch']) or (dump.get('source') != 'gtp5g-netlink') or (dump.get('available') is not True) or (dump.get('errors') != []) or (not identity['created'] <= row['created_at'] <= self.clock()):
                raise EvidenceUnavailable('Native SMF/PFCP/kernel/TUN path proof mismatch')
            if spatial:
                native_n3 = {str(ipaddress.IPv4Address(p['address'])) for p in ran['n3NetworkPolicy'].values()}
                if kernel[0].get('gnbAddress') not in native_n3:
                    raise EvidenceConflict('Installed PDU downlink FAR does not reach commissioned spatial gNB')
            snssai = f"{row['sst']}-{row['sd']}"
            specs = [s for s in device.sessions if (s.dnn, s.snssai) == (row['dnn'], snssai)]
            if len(specs) != 1:
                raise EvidenceIntegrityFault('Native device session not in sealed configuration')
            spec = specs[0]
            ping_probes.append((str(row['sessionId']), ['ping', '-n', '-I', path[0].interface, '-I', path[0].address, '-c', '1', '-W', '2', self.endpoints[target]]))
            bindings.append(SessionBinding(SessionKey(self.scope, device.supi, row['sessionId'], row['smContextRef']), snssai, row['dnn'], self.smf_id, target, configuration['slice_instance_id'], spec.region, spec.service_type, f"{opening['smf_boot_epoch']}:{row['upfEpoch']}:{row['pfcpSeid']}", ()))
        readback = join_ueransim_sessions(device, ps, bindings, paths, pod_uid=identity['podUid'], container_id=identity['containerId'], process_epoch=process_epoch)
        read_probe_batch(lambda *args: self._exec(name, *args), ping_probes, timeout=10, outer_timeout=12)
        summary = readback.per_device() | {'generation': generation, 'gnbSearchEndpoint': endpoint, 'gnbPodUid': ran['podUid'], 'gnbPodIp': ran['gnbPodIp']}
        if spatial:
            summary.update({k: deepcopy(spatial[k]) for k in ('demandGroupId', 'sourceLocation', 'servingCellId')})
        device_rows.append(summary)
        for row in readback.per_session():
            native_row = next((r for r in native_rows if r['sessionId'] == row['pduSessionId']))
            slice_names = [key for key, s in SLICES.items() if (s['sst'], s['sd']) == (row['sst'], f"{row['sd']:06x}")]
            if len(slice_names) != 1:
                raise EvidenceIntegrityFault('Native slice traffic binding uncommissioned')
            row.update(generation=generation, slice=slice_names[0], upfEpoch=native_row['upfEpoch'], nativeUpfId=native_row['upf_id'], containerId=identity['containerId'], processEpoch=process_epoch)
            row['proof'] = {'source': UERANSIM_SOURCE, 'observedAt': timestamp(self.clock()), 'sessionKey': row['sessionKey'], 'amf_registered': True, 'smf_active': True, 'pfcp_kernel_verified': True, 'tun_present': True, 'connectivity_verified': True, 'smfBootEpoch': opening['smf_boot_epoch'], 'upfEpoch': row['upfEpoch'], 'podUid': identity['podUid'], 'gnbSearchEndpoint': endpoint, 'gnbPodUid': ran['podUid'], 'gnbPodIp': ran['gnbPodIp'], 'containerId': identity['containerId'], 'processEpoch': process_epoch}
            if spatial:
                kernel_session = next((s for s in dumps[next((t for t, c in upfs.items() if c['native_upf_id'] == native_row['upf_id']))]['sessions'] if str(s.get('pfcpSeid')) == str(native_row['pfcpSeid'])))
                proof = {'source': 'native-ueransim-single-commissioned-gnb/v1', 'supi': device.supi, 'demandGroupId': spatial['demandGroupId'], 'gnbId': spatial['spatialAccess']['gnbId'], 'servingCellId': spatial['servingCellId'], 'gnbPodUid': ran['podUid'], 'gnbSearchEndpoint': endpoint, 'gnbN3Address': kernel_session['gnbAddress'], 'pdr_far_gnb_verified': True, 'observedAt': timestamp(self.clock())}
                row.update({k: deepcopy(spatial[k]) for k in ('demandGroupId', 'sourceLocation', 'servingCellId')})
                row['proof']['spatialRan'] = proof
                if not any((p['supi'] == device.supi for p in spatial_bindings)):
                    spatial_bindings.append(deepcopy(proof))
            session_rows.append(row)
        pod_fences.append((name, expected, identity, process, unit.get('deviceBornAt', current['created'])))

    def finish():
        closing = self._census(scope)
        if self._census_fence(closing) != self._census_fence(opening):
            raise EvidenceUnavailable('Native SMF census changed during device observation')
        upf_epochs = lambda census: sorted(((u['upf_id'], u['node_ip'], u['upf_epoch']) for u in census['upfs']))
        if upf_epochs(closing) != upf_epochs(opening):
            raise EvidenceUnavailable('Native UPF incarnation changed during device observation')
        if spatial_ran_fences:
            native_closing = self.gnb_reader(self.driver.read_pods().get('items', []))
            fields = ('podUid', 'gnbPodIp', 'gnbSearchEndpoint', 'n3NetworkPolicy', 'processEpoch', 'sourceRevision', 'imageDigest', 'ngapAssociated', 'available', 'source')
            for group, opening_ran in spatial_ran_fences.items():
                current_ran = native_closing.get(group, {})
                self._fresh(current_ran.get('observedAt'))
                if any((current_ran.get(k) != opening_ran.get(k) for k in fields)):
                    raise EvidenceUnavailable('Native spatial gNB changed during device observation')
        for name, expected, identity, process, born in pod_fences:
            if self._pod(self.driver.read_pod(name), expected, born) != identity or read_probe_batch(lambda *args: self._exec(name, *args), [('process', ['sh', '-c', "readlink /proc/1/exe; awk '{print $22}' /proc/1/stat; cat /proc/sys/kernel/random/boot_id"])], timeout=10, outer_timeout=12)['process'].splitlines() != process:
                raise EvidenceUnavailable('Native device Pod/process changed during observation')
        latest = self.store.current()
        if not latest or latest['generation'] != generation or self._digest(latest['allocation']) != allocation_digest:
            raise EvidenceUnavailable('Native device generation changed during observation')
        if self.clock() - started > self.maximum_age:
            raise EvidenceUnavailable('Native device observation exceeded freshness deadline')
        for name in required_sources:
            self._fresh(native['sources'][name]['observedAt'])
        self._fresh(subscribers['observedAt'])
        for dump in dumps.values():
            self._fresh(dump['observedAt'])
        sources = deepcopy(native['sources'])
        if scope is not None:
            scope.finish()
        if callable(amf_reader):
            sources['smf'] = {'available': True, 'source': opening['source'], 'observedAt': timestamp(opening['observed_at']), 'inventoryComplete': True, 'bootEpoch': opening['smf_boot_epoch'], 'contextCount': len(opening['sessions'])}
        observed = timestamp(self.clock())
        sources.update(ue={'available': True, 'source': UERANSIM_SOURCE, 'observedAt': observed}, upf={'available': True, 'source': 'gtp5g-netlink', 'observedAt': min((d['observedAt'] for d in dumps.values()))}, traffic={'available': True, 'source': 'native-pdu-source-ip-bound-icmp', 'observedAt': observed})
        if scope is not None:
            sources['upfRegistry'] = {'available': True, 'source': 'cityverse.commissioned-upfs/v1', 'observedAt': timestamp(min(scope.snapshot.observed_at, *[b.observed_at for b in scope.snapshot.observation_bindings()])), 'revision': scope.revision, 'registeredTargets': sorted(scope.rows)}
        result = {'schemaVersion': 'cityverse.current-state/v2', 'source': UERANSIM_SOURCE, 'generation': generation, 'populationRevision': current.get('populationRevision', 0), 'observedAt': observed, 'devices': device_rows, 'perUe': device_rows, 'perSession': session_rows, 'sources': sources, 'subscriberPool': subscribers, 'gnb': gnb, 'ues': []}
        if spatial_bindings:
            result['spatialRan'] = {'source': 'native-ueransim-single-commissioned-gnb/v1', 'generation': generation, 'observedAt': observed, 'bindings': spatial_bindings}
        return result
    return finish

def prepare_free_ran_capture(self, generation, device_ids=None):
    began = time.monotonic()
    profile = self.driver.device_profile
    if self.driver.backend != 'free-ran-ue' or profile.driver != 'free-ran-ue' or profile.maximum_sessions != 1:
        raise EvidenceIntegrityFault('FreeRAN exact single-PDU commissioned profile required')
    current, selected = select_owned_devices(self.store, generation, device_ids)
    allocation_digest = self._digest(current['allocation'])
    if len(selected) > 100:
        raise EvidenceIntegrityFault('FreeRAN native device observation exceeds 100-device scope')
    registered = getattr(self.oam, 'collect_registered_devices', None)
    required = ('amf',) if callable(registered) else ('amf', 'smf')
    serving_ids = set()
    for unit in selected:
        spatial = validate_device_spatial_context({k: unit[k] for k in DEVICE_SPATIAL_FIELDS if k in unit}, profile)
        if not spatial:
            raise EvidenceIntegrityFault('FreeRAN device requires commissioned geographic binding')
        serving_ids.add(spatial['spatialAccess']['gnbId'])
    health_reads = []

    def read_ran():
        self._native_checkpoint()
        pods = self.driver.read_pods().get('items', [])
        full_reader = getattr(self.gnb_reader, 'read_selected_with_health', None)
        if serving_ids and callable(full_reader):
            selected, health = full_reader(pods, serving_ids)
            health_reads.append(deepcopy(health))
            return selected
        selected_reader = getattr(self.gnb_reader, 'read_selected', None)
        return selected_reader(pods, serving_ids) if serving_ids and callable(selected_reader) else self.gnb_reader(pods)

    def read_paths():
        scope, upfs = self._registered_scope()
        opening = self._census(scope)
        return (scope, upfs, opening, self._dumps(upfs, scope, opening))
    paths, native, pool, ran_open = self._native_map(lambda read: read(), (read_paths, registered if callable(registered) else self.oam.collect, self.subscribers.collect, read_ran))
    scope, upfs, opening, dumps = paths
    for name in required:
        if native.get('sources', {}).get(name, {}).get('available') is not True:
            raise EvidenceUnavailable('FreeRAN AMF registration source unavailable')
        self._fresh(native['sources'][name]['observedAt'])
    self._fresh(pool['observedAt'])
    if pool.get('verifiedCount') != 1000 or pool.get('credentialsMatched') is not True:
        raise EvidenceUnavailable('FreeRAN subscriber commissioning unavailable')
    for dump in dumps.values():
        if dump.get('source') != 'gtp5g-netlink' or dump.get('available') is not True or dump.get('errors') != [] or (not dump.get('epoch')):
            raise EvidenceUnavailable('FreeRAN complete native kernel evidence unavailable')
        self._fresh(dump['observedAt'])
    devices, rows, attachments, fences, ran_fences = ([], [], [], [], {})

    def read_device(item):
        fallback, unit = item
        device = DeviceAllocation.from_dict(unit['device'])
        if len(device.sessions) != 1:
            raise EvidenceIntegrityFault('FreeRAN multiple PDU device unsupported')
        spatial = validate_device_spatial_context({k: unit[k] for k in DEVICE_SPATIAL_FIELDS if k in unit}, profile)
        if not spatial:
            raise EvidenceIntegrityFault('FreeRAN device requires commissioned geographic binding')
        access = spatial['spatialAccess']
        candidates = ran_open.get(device.access_slice, {}).get('spatialReadouts', ())
        matches = [r for r in candidates if r.get('gnbId') == access['gnbId']]
        if len(matches) != 1:
            raise EvidenceUnavailable('FreeRAN exact commissioned serving gNB unavailable')
        ran = matches[0]
        self._fresh(ran['observedAt'])
        if ran.get('source') != 'commissioned-native-ngap/v1' or ran.get('endpoint') != access['endpoint'] or ran.get('podUid') != access['gnbPodUid'] or (ran.get('cellId') != access['cellId']) or (ran.get('driverVendor') != 'free-ran-ue') or (ran.get('imageDigest') != profile.image_digest) or (ran.get('sourceRevision') != profile.source_revision) or (not ran.get('gnbIncarnation')) or (not ran.get('amfIncarnation')):
            raise EvidenceConflict('FreeRAN native attachment, vendor, UID or profile differs')
        if device.supi not in ran.get('supis', ()) or ran.get('ngapAssociated') is not True or ran.get('peer', {}).get('sctpEstablished') is not True:
            raise EvidenceUnavailable('FreeRAN native attachment pending')
        registrations = [r for r in native['ues'] if r.get('supi') == device.supi]
        if len(registrations) > 1:
            raise EvidenceUnavailable('FreeRAN current AMF registration missing or ambiguous')
        if not registrations or registrations[0].get('amf', {}).get('registered') is not True:
            raise EvidenceUnavailable('FreeRAN current AMF registration pending')
        expected = self.driver.pod_manifest(generation, unit.get('podIndex', fallback), unit)
        name = expected['metadata']['name']
        identity = self._pod(self.driver.read_pod(name), expected, unit.get('deviceBornAt', current['created']))
        probes = self._read_probes(name, [('process', PROCESS_PROBE), ('argv', ARGV_PROBE), ('interfaces', INTERFACES_PROBE)], timeout=10)
        process = probes['process'].splitlines()
        argv = probes['argv'].splitlines()
        if len(process) != 3 or process[0].rsplit('/', 1)[-1] != 'free-ran-ue' or (not process[1].isdigit()) or (not re.fullmatch('[0-9a-f-]{36}', process[2])) or (len(argv) != 8) or (argv[0].rsplit('/', 1)[-1] != 'free-ran-ue') or (argv[1:] != ['ue', '-c', '/run/fru/ue.json', '-n', '1', '-p', '1']):
            raise EvidenceUnavailable('FreeRAN native single-UE process incarnation differs')
        epoch = process[2] + ':' + process[1]
        sessions = [r for r in opening['sessions'] if r['supi'] == device.supi]
        if len(sessions) != 1:
            raise EvidenceUnavailable('FreeRAN exact native single-PDU census required')
        session = sessions[0]
        spec = device.sessions[0]
        if session['dnn'] != spec.dnn or f"{session['sst']}-{session['sd']}" != spec.snssai:
            raise EvidenceConflict('FreeRAN native PDU differs from commissioned launch demand')
        targets = [(target, cfg) for target, cfg in upfs.items() if cfg['native_node_ip'] == session['upf_node_ip'] and cfg['native_upf_id'] == session['upf_id']]
        if len(targets) != 1:
            raise EvidenceIntegrityFault('FreeRAN selected native UPF is not commissioned')
        target, cfg = targets[0]
        dump = dumps[target]
        kernel = [r for r in dump.get('sessions', ()) if str(r.get('pfcpSeid')) == str(session['pfcpSeid'])]
        if len(kernel) != 1 or kernel[0].get('evidence') != 'kernel-installed-pdr-far' or dump['epoch'] != session['upfEpoch'] or (kernel[0].get('gnbAddress') not in ran.get('nativeAddresses', ())) or (not identity['created'] <= session['created_at'] <= self.clock()):
            raise EvidenceUnavailable('FreeRAN installed PFCP/FAR/serving-gNB evidence mismatch')
        address = str(ipaddress.IPv4Address(kernel[0]['ip']))
        interfaces = [r['ifname'] for r in json.loads(probes['interfaces']) if re.fullmatch('ueTun[0-9]+', r.get('ifname', '')) and any((a.get('family') == 'inet' and a.get('local') == address for a in r.get('addr_info', ())))]
        if len(interfaces) != 1:
            raise EvidenceUnavailable('FreeRAN exact native TUN/IP binding unavailable')
        interface = NativeSessionInterface(session['sessionId'], interfaces[0], address)
        key = SessionKey(self.scope, device.supi, session['sessionId'], session['smContextRef'])
        binding = SessionBinding(key, spec.snssai, spec.dnn, self.smf_id, target, cfg['slice_instance_id'], spec.region, spec.service_type, f"{opening['smf_boot_epoch']}:{dump['epoch']}:{session['pfcpSeid']}", ())
        readback = DeviceSessionReadback(device, identity['podUid'], identity['containerId'], epoch, ((spec.session_id, binding, interface),))
        self._read_probes(name, [('ping', ['ping', '-n', '-I', interface.interface, '-I', address, '-c', '1', '-W', '2', self._connectivity_endpoint(target, cfg)])], timeout=10)
        attachment = dict(source=FREE_RAN_SOURCE, supi=device.supi, demandGroupId=spatial['demandGroupId'], gnbId=access['gnbId'], servingCellId=access['cellId'], gnbPodUid=ran['podUid'], gnbSearchEndpoint=ran['endpoint'], gnbN3Address=kernel[0]['gnbAddress'], pdr_far_gnb_verified=True, observedAt=timestamp(self.clock()), vendor='free-ran-ue', gnbIncarnation=deepcopy(ran['gnbIncarnation']), amfIncarnation=deepcopy(ran['amfIncarnation']), peer=deepcopy(ran['peer']))
        common = {k: deepcopy(spatial[k]) for k in ('sourceLocation', 'demandGroupId', 'servingCellId')}
        summary = readback.per_device() | dict(generation=generation, gnbSearchEndpoint=ran['endpoint'], gnbPodUid=ran['podUid']) | common
        row = readback.per_session()[0]
        row.update(generation=generation, slice=device.access_slice, upfEpoch=session['upfEpoch'], nativeUpfId=session['upf_id'], pfcpSeid=session['pfcpSeid'], containerId=identity['containerId'], processEpoch=epoch, **common)
        row['proof'] = dict(source=FREE_RAN_SOURCE, observedAt=timestamp(self.clock()), sessionKey=key.token, amf_registered=True, mm_registration_source='native-amf-current-registration+free-ran-gnb-api', smf_active=True, pfcp_kernel_verified=True, tun_present=True, connectivity_verified=True, gnbSearchEndpoint=ran['endpoint'], gnbPodUid=ran['podUid'], spatialRan=attachment, smfBootEpoch=opening['smf_boot_epoch'], upfEpoch=session['upfEpoch'], podUid=identity['podUid'], containerId=identity['containerId'], processEpoch=epoch)
        return (summary, row, attachment, (name, expected, identity, process, unit.get('deviceBornAt', current['created'])), access['gnbId'], self._ran_fence(ran))
    units = tuple(enumerate(shards(selected, self.driver.batch_size)))
    results = self._native_map(read_device, units)
    for summary, row, attachment, fence, gnb_id, ran_fence in results:
        if gnb_id in ran_fences and ran_fences[gnb_id] != ran_fence:
            raise EvidenceUnavailable('FreeRAN gNB opening fence differs between devices')
        devices.append(summary)
        rows.append(row)
        attachments.append(attachment)
        fences.append(fence)
        ran_fences[gnb_id] = ran_fence
    if len(devices) != len(selected) or len(rows) != len(selected) or len({r['deviceId'] for r in devices}) != len(selected) or (len({r['sessionKey'] for r in rows}) != len(selected)):
        raise EvidenceUnavailable('FreeRAN complete unique native device/PDU coverage required')

    def finish():
        closing = self._census(scope)
        if self._census_fence(opening) != self._census_fence(closing):
            raise EvidenceUnavailable('FreeRAN SMF census changed during observation')
        def check_device(fence):
            name, expected, identity, process, born = fence
            current_identity = self._pod(self.driver.read_pod(name), expected, born)
            current_process = self._read_probes(name, [('process', PROCESS_PROBE)], timeout=10)['process'] if getattr(self, 'device_read_transport', None) is not None else self._exec(name, *PROCESS_PROBE)
            if current_identity != identity or current_process.splitlines() != process:
                raise EvidenceUnavailable('FreeRAN native UE process changed during observation')

        # All opening reads and the caller's capture barrier have finished.
        # Independent closing fences share the existing four read seats and
        # original deadline; map_native_reads drains every worker on failure.
        ran_close, _, _ = self._native_map(lambda read: read(), (
            read_ran,
            lambda: self._native_map(check_device, tuple(fences)),
            lambda: scope.finish() if scope is not None else None))
        if health_reads and (len(health_reads) != 2 or health_reads[0]['registryRevision'] != health_reads[1]['registryRevision']):
            raise EvidenceUnavailable('FreeRAN commissioned RAN registry changed during observation')
        if health_reads:

            def health_fence(health):
                return sorted(((name, p['gnbId'], self._ran_fence(p)) for name, row in health['slices'].items() for p in row.get('spatialReadouts', ())))
            if health_fence(health_reads[0]) != health_fence(health_reads[1]):
                raise EvidenceUnavailable('FreeRAN commissioned RAN incarnation changed during observation')
        closing_by_id = {r['gnbId']: r for v in ran_close.values() for r in v.get('spatialReadouts', ())}
        for key in ran_fences:
            if key in closing_by_id:
                self._fresh(closing_by_id[key].get('observedAt'))
        if any((key not in closing_by_id or self._ran_fence(closing_by_id[key]) != value for key, value in ran_fences.items())):
            raise EvidenceUnavailable('FreeRAN gNB incarnation or contexts changed during observation')

        latest = self.store.current()
        if latest['generation'] != generation or self._digest(latest['allocation']) != allocation_digest:
            raise EvidenceUnavailable('FreeRAN allocation changed during native observation')
        self._native_checkpoint()
        if time.monotonic() - began > self.maximum_age:
            raise EvidenceUnavailable('FreeRAN native device observation exceeded freshness deadline')
        for name in required:
            self._fresh(native['sources'][name]['observedAt'])
        self._fresh(pool['observedAt'])
        self._fresh(opening['observed_at'])
        self._fresh(closing['observed_at'])
        for dump in dumps.values():
            self._fresh(dump['observedAt'])
        observed = timestamp(self.clock())
        closing_clocks = [closing['observed_at'], *[seconds(r['observedAt']) for rows in ran_close.values() for r in rows.get('spatialReadouts', ())]]
        if health_reads:
            closing_clocks.extend((seconds(r['observedAt']) for row in health_reads[-1]['slices'].values() for r in row.get('spatialReadouts', ())))
        sources = deepcopy(native['sources'])
        sources.update(ue=dict(available=True, source=FREE_RAN_SOURCE, observedAt=observed), smf=dict(available=True, source=closing['source'], observedAt=timestamp(closing['observed_at'])), upf=dict(available=True, source='gtp5g-netlink', observedAt=min((d['observedAt'] for d in dumps.values()))), traffic=dict(available=True, source='native-pdu-source-ip-bound-icmp', observedAt=observed))
        return dict(schemaVersion='cityverse.current-state/v2', source=FREE_RAN_SOURCE, generation=generation, populationRevision=current.get('populationRevision', 0), observationFence=dict(source='native-free-ran-ue-cohort-fence/v1', generation=generation, allocationDigest=allocation_digest, deviceCount=len(devices), sessionCount=len(rows), openedAt=opening['observed_at'], closedAt=closing['observed_at'], closingSourceAt=min(closing_clocks), openingCensusDigest=self._digest(self._census_fence(opening)), closingCensusDigest=self._digest(self._census_fence(closing))), observedAt=observed, devices=devices, perUe=devices, perSession=rows, sources=sources, subscriberPool=pool, gnb=ran_open, ues=[], **{'ranHealth': health_reads[-1]} if health_reads else {}, spatialRan=dict(source=FREE_RAN_SOURCE, generation=generation, observedAt=observed, bindings=attachments))
    return finish

from backend.onprem.runtime.sources.free_ran import PROCESS_PROBE, ARGV_PROBE, INTERFACES_PROBE

from functools import partial

from backend.onprem.core.json_codec import canonical_sha256




from backend.onprem.core.errors import ContractError



from backend.onprem.runtime.sources.capture_timing import map_native_reads, native_checkpoint, _native_cancel

from backend.onprem.runtime.sources.free_ran import read_device_probes

from backend.onprem.domain.evidence.sessions import check_freshness

class DeviceObservation:
    def _fresh(self, value):
        self._native_checkpoint()
        check_freshness(value,now=self.clock(),maximum_age=self.maximum_age)


    def _pod(self,actual,expected,created):
        from backend.onprem.domain.evidence.identity import device_pod_identity
        return device_pod_identity(actual,expected,created,namespace=self.driver.namespace,now=self.clock())

    def __init__(self, driver, store, native_api, *, network_scope, smf_id,
                 upf_bindings, native_oam, subscribers, gnb_reader, upf_reader,
                 endpoints, clock=time.time, maximum_age_seconds=EVIDENCE_MAX_AGE_SECONDS,current_upfs=None,read_transport=None):
        self.driver,self.store,self.api=driver,store,native_api
        self.scope,self.smf_id=network_scope,smf_id
        self.upfs=dict(upf_bindings)
        self.oam,self.subscribers=native_oam,subscribers
        self.gnb_reader,self.upf_reader=gnb_reader,upf_reader
        self.endpoints=dict(endpoints)
        self.clock,self.maximum_age=clock,maximum_age_seconds
        self.current_upfs=current_upfs
        from backend.onprem.domain.evidence.sessions import ueransim_census_fence, free_ran_census_fence
        from types import SimpleNamespace
        vendor=getattr(driver,'backend',getattr(driver.device_profile,'driver','ueransim'))
        self.strategy=(SimpleNamespace(prepare=prepare_free_ran_capture,census_fence=free_ran_census_fence)
            if vendor=='free-ran-ue' else SimpleNamespace(prepare=prepare_ueransim_capture,census_fence=ueransim_census_fence))
        if vendor=='free-ran-ue':
            from backend.onprem.runtime.sources.cri import configured_ue_read_transport
            import os
            self.device_read_transport=read_transport or configured_ue_read_transport(os.environ,driver,device_endpoints=self.endpoints.values())

        if not network_scope or not smf_id or not self.upfs or getattr(driver,'device_profile',None) is None:
            raise ValueError('Explicit commissioned device driver and native scope required')
        for address in self.endpoints.values():
            ipaddress.IPv4Address(address)


    _digest=staticmethod(partial(canonical_sha256,strict=False))


    def _exec(self, pod, *args):
        return execute_device_probe(self, pod, *args)


    def _census(self,upf_scope=None):
        self._native_checkpoint()
        value=self.api.active_inventory()
        if (value.get('source')!='native-smf-active-sessions' or value.get('complete') is not True
            or value.get('network_scope')!=self.scope or not value.get('smf_boot_epoch')
            or type(value.get('census_revision')) is not int or not isinstance(value.get('sessions'),list)
            or len(value['sessions'])>4096 or not isinstance(value.get('upfs'),list)):
            raise EvidenceUnavailable('Complete native device SMF census unavailable')
        self._fresh(value['observed_at'])
        if upf_scope is not None:upf_scope.validate_census(value)
        seen=set()
        for native in value['sessions']:
            if 'observed_at' in native:
                self._fresh(native['observed_at'])
            key=SessionKey(self.scope,native['supi'],native['sessionId'],native['smContextRef'])
            if (native.get('session_key')!=key.token or key.token in seen or native.get('networkScope')!=self.scope
                or native.get('establishedEpoch')!=key.established_epoch
                or native.get('smf_boot_epoch')!=value['smf_boot_epoch']):
                raise EvidenceIntegrityFault('Native device census identity malformed')
            seen.add(key.token)
        return value

    def _registered_scope(self):
        self._native_checkpoint()
        scope=self.current_upfs.proof() if self.current_upfs is not None else None
        return scope,scope.bindings() if scope is not None else self.upfs

    def _dumps(self,upfs,scope,census):
        def read(target):
            return target,(self.upf_reader(target,upf_scope=scope) if scope is not None else self.upf_reader(target))
        dumps=dict(self._native_map(read,tuple(upfs)))
        if scope is not None:scope.validate_kernels(census,dumps)
        return dumps


    def observe(self,generation,*,before_closing=None):
        token=_native_cancel.set(getattr(before_closing,'cancel_event',_native_cancel.get()))
        def failure(error):
            from backend.onprem.domain.intents.effect_evidence import capture_native_failure
            import logging
            # Fixed bounded metadata is available even when the private file sink
            # is not configured. No exception message or native response is logged.
            def record(event):
                logging.getLogger(__name__).warning('native_device_read_failure %s',json.dumps(
                    {'capturedAt':getattr(self,'clock',time.time)(),'failure':event},sort_keys=True,allow_nan=False))
                sink=getattr(self,'failure_sink',None)
                if callable(sink):sink(event)
            capture_native_failure(record,'native_device_observe',error)
        try:
            if self.current_upfs is not None:
                from backend.onprem.runtime.sources.observation_scope import read_consistently
                from backend.onprem.domain.evidence.intent_observations import authority_projection
                def authority():
                    value=self.store.current()
                    if not value or value.get('generation')!=generation:
                        raise ContractError('native_consistency_authority_changed')
                    return authority_projection(value)
                def on_retry(error):
                    failure(error)
                return read_consistently(lambda:self._observe(generation,**({'before_closing':before_closing} if before_closing else {})),authority,
                    maximum_seconds=self.maximum_age,on_retry=on_retry)
            return self._observe(generation,**({'before_closing':before_closing} if before_closing else {}))
        except EvidenceError as error:
            failure(error)
            raise
        except Exception as error:
            failure(error)
            raise EvidenceUnavailable('Native device session observation unavailable') from error
        finally:
            _native_cancel.reset(token)

    def observe_population(self,delta,device_ids):
        """Fresh native proof for an exact subset authorized by current journal.

        Known pending devices remain owned, not adopted into the published
        cohort. Arbitrary caller-selected identities cannot use this port.
        """
        from backend.onprem.storage.ue.population import PopulationTransitionJournal
        from backend.onprem.domain.intents.device_contracts import HeldPopulationDelta
        record = PopulationTransitionJournal(self.store).read_owned(delta)
        if (type(delta) is not HeldPopulationDelta or not record or not record.get('delta')
                or record['delta']['delta_id']!=delta.delta_id or record['generation']!=delta.generation):
            raise EvidenceUnavailable('Population observation lacks current journal authority')
        known={r['device']['device_id'] for r in record['births']+record['delta']['added_records']}
        if not set(device_ids)<=known:
            raise EvidenceConflict('Population observation contains foreign devices')
        empty_barrier=None
        if not device_ids and not record['births'] and record['delta']['state']=='committed':
            empty_barrier=self.population_inventory(delta)
            if any(empty_barrier['native_absent'].get(r['supi']) is not True
                   or f"cv-ue-g{delta.generation}-{r['podIndex']}" in empty_barrier['pods'] for r in record['tombstones']):
                raise EvidenceUnavailable('Owned empty population still has native residuals')
        value=self._observe(delta.generation,set(device_ids))
        if empty_barrier is not None:
            self._fresh(empty_barrier['observedAt'])
            value['nativeEmptyPopulation']={'source':'native-owned-empty-population/v1',
                'generation':delta.generation,'populationRevision':record['revision'],
                'observedAt':empty_barrier['observedAt'],
                'tombstones':[{'deviceId':r['device']['device_id'],'supi':r['supi'],'podIndex':r['podIndex'],
                    'nativeAbsent':True,'podAbsent':True} for r in record['tombstones']]}
        value['populationRevision']=record['revision']
        return value

    def population_inventory(self,delta):
        """Read-only departure barrier: actual AMF + complete SMF/kernel + Pod.

        A missing Pod alone is never a released PDU. Kernel rows without an IP
        cannot discharge a removed member's identity and fail closed.
        """
        from backend.onprem.storage.ue.population import PopulationTransitionJournal
        record = PopulationTransitionJournal(self.store).read_owned(delta)
        if not record or not record.get('delta') or record['delta']['delta_id']!=delta.delta_id:
            raise EvidenceUnavailable('Population inventory authority changed')
        scope,upfs=self._registered_scope()
        opening=self._census(scope)
        amf_reader=getattr(self.oam,'collect_registered_devices',None)
        native=amf_reader() if callable(amf_reader) else self.oam.collect()
        required_sources=('amf',) if callable(amf_reader) else ('amf','smf')
        for name in required_sources:
            source=native.get('sources',{}).get(name,{})
            if source.get('available') is not True:
                raise EvidenceUnavailable('Population native absence source unavailable')
            self._fresh(source['observedAt'])
        dumps=self._dumps(upfs,scope,opening)
        for dump in dumps.values():
            if (dump.get('source')!='gtp5g-netlink' or dump.get('available') is not True
                    or dump.get('errors')!=[] or not dump.get('epoch') or not isinstance(dump.get('sessions'),list)
                    or any(not row.get('ip') for row in dump['sessions'])):
                raise EvidenceUnavailable('Population complete attributed kernel inventory unavailable')
            self._fresh(dump['observedAt'])
        pods=self.driver.read_pods().get('items',[])
        by_name={p['metadata']['name']:p for p in pods}
        baseline=record.get('baseline_snapshot',{})
        removed={r['supi']:r for r in record['tombstones']+list(delta.removed_records)}
        absent={}
        for supi,row in removed.items():
            owned_ips={r['ueIp'] for r in row.get('nativeBirth',{}).get('sessions',[])}
            if not owned_ips:
                owned_ips={r['ueIp'] for r in baseline.get('perSession',[]) if r.get('supi')==supi}
            if len(owned_ips)!=len(row['device']['sessions']):
                raise EvidenceConflict('Population departing member lacks original native binding proof')
            in_amf=any(r.get('supi')==supi and r.get('amf',{}).get('registered') is True for r in native['ues'])
            in_smf=any(r['supi']==supi for r in opening['sessions'])
            in_kernel=any(r.get('ip') in owned_ips for dump in dumps.values() for r in dump['sessions'])
            absent[supi]=not (in_amf or in_smf or in_kernel)
        closing=self._census(scope)
        if self._census_fence(opening)!=self._census_fence(closing):
            raise EvidenceUnavailable('Population native census changed during departure observation')
        if self.store.current()['generation']!=delta.generation:
            raise EvidenceUnavailable('Population generation changed during departure observation')
        clocks=[opening['observed_at'],closing['observed_at']]
        clocks.extend(native['sources'][name]['observedAt'] for name in required_sources)
        clocks.extend(dump['observedAt'] for dump in dumps.values())
        for value in clocks:self._fresh(value)
        oldest=min(value if type(value) in (int,float) else seconds(value) for value in clocks)
        if scope is not None:scope.finish()
        return {'observedAt':timestamp(oldest),'pods':by_name,'native_absent':absent}

    def population_launch_evidence(self,delta):
        """Actual prelaunch guards, independent of pending PDU readiness."""
        from backend.onprem.storage.ue.population import PopulationTransitionJournal
        record = PopulationTransitionJournal(self.store).read_owned(delta)
        if not record or not record.get('delta') or record['delta']['delta_id']!=delta.delta_id:
            raise EvidenceUnavailable('Population launch authority changed')
        scope,upfs=self._registered_scope()
        census=self._census(scope)
        amf_reader=getattr(self.oam,'collect_registered_devices',None)
        native=amf_reader() if callable(amf_reader) else self.oam.collect()
        required_sources=('amf',) if callable(amf_reader) else ('amf','smf')
        sources=deepcopy(native.get('sources',{}))
        for name in required_sources:
            if sources.get(name,{}).get('available') is not True:
                raise EvidenceUnavailable('Population native prelaunch source unavailable')
            self._fresh(sources[name]['observedAt'])
        pool=self.subscribers.collect()
        self._fresh(pool['observedAt'])
        if pool.get('verifiedCount')!=1000 or pool.get('credentialsMatched') is not True:
            raise EvidenceIntegrityFault('Population subscriber pool not commissioned')
        pods=self.driver.read_pods().get('items',[])
        gnb=self.gnb_reader(pods)
        dumps=list(self._dumps(upfs,scope,census).values())
        for dump in dumps:
            if (dump.get('source')!='gtp5g-netlink' or dump.get('available') is not True
                    or dump.get('errors')!=[] or not dump.get('epoch')):
                raise EvidenceUnavailable('Population native kernel prelaunch source unavailable')
            self._fresh(dump['observedAt'])
        closing=self._census(scope)
        if self._census_fence(census)!=self._census_fence(closing):
            raise EvidenceUnavailable('Population native prelaunch census changed')
        observed=timestamp(self.clock())
        if callable(amf_reader):
            sources['smf']={'available':True,'source':census['source'],'observedAt':timestamp(census['observed_at']),
                'inventoryComplete':True,'bootEpoch':census['smf_boot_epoch'],'contextCount':len(census['sessions'])}
        sources.update(ue={'available':True,'source':'native-kubernetes-pod-list','observedAt':observed},
                       upf={'available':True,'source':'gtp5g-netlink','observedAt':min(d['observedAt'] for d in dumps)})
        if scope is not None:scope.finish()
        return {'generation':delta.generation,'observedAt':observed,'sources':sources,
                'subscriberPool':pool,'gnb':gnb,'ues':[]}


    _native_map=staticmethod(map_native_reads)
    _native_checkpoint=staticmethod(native_checkpoint)

    def _census_fence(self,census):
        return self.strategy.census_fence(census,now=self.clock(),maximum_age=self.maximum_age,network_scope=self.scope)

    def _observe(self,generation,device_ids=None,*,before_closing=None):
        finish=self.strategy.prepare(self,generation,device_ids)
        if before_closing is not None:
            before_closing()
        return finish()

    def _read_probes(self,pod,probes,*,timeout=10):
        return read_device_probes(self,pod,probes,timeout=timeout)

    def _connectivity_endpoint(self,target,binding):
        """Resolve only explicit commissioned target/collector/slice aliases.

        Registered UPFs use resource IDs, while the fixed DN probes may be
        configured by slice. A binding supplies that association; target name
        prefixes and other endpoint entries never grant an association.
        """
        keys={target}
        keys.update(binding[key] for key in ('collector_target','slice_instance_id')
                    if isinstance(binding.get(key),str) and binding[key])
        addresses={self.endpoints[key] for key in keys if key in self.endpoints}
        if not addresses:
            raise EvidenceIntegrityFault('Native connectivity endpoint has no commissioned UPF binding')
        if len(addresses)!=1:
            raise EvidenceIntegrityFault('Native connectivity endpoint binding is ambiguous')
        return next(iter(addresses))

    def _ran_fence(self,ran):
        return self._digest({k:v for k,v in ran.items() if k not in ('observedAt','spatialReadouts')})

from backend.onprem.runtime.sources.free_ran import execute_device_probe
