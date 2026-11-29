"""Decode commissioned RAN identities and slice readouts."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceIntegrityFault
from concurrent.futures import ThreadPoolExecutor
import base64
import ipaddress
import json
import re
import time
import yaml
def read_free_ran_gnb(self, pods):
    """Project the formally observed shared RAN by its declared services."""
    native = commissioned_readouts(self.driver)
    result = {}
    for name in sorted({s for proof in native.values() for s in proof['serviceIds']}):
        rows = [proof for proof in native.values() if name in proof['serviceIds']]
        if len(rows) != 1:
            from backend.onprem.core.errors import EvidenceUnavailable
            raise EvidenceUnavailable('Unique current serving gNB required')
        result[name] = dict(rows[0], spatialReadouts=rows,
            ueCount=len({s for proof in rows for s in proof['supis']}))
    return result

def read_commissioned_ngap_group(driver, configuration, stations, *, deadline):
    """Bracket all station and AMF reads with exact Pod and process identities."""
    from backend.onprem.runtime.ue.registration_evidence import (
        RegistrationEvidenceTransport,
        bounded_native_reads,
    )
    from backend.onprem.runtime.ue.kubernetes import KubeadmReadKind
    from backend.onprem.domain.evidence.sessions import sctp_associations
    from backend.onprem.core.errors import EvidenceUnavailable
    from backend.onprem.domain.evidence.identity import canonical_fru_imsi
    if not stations:
        return []
    transport = RegistrationEvidenceTransport(driver, configuration)
    targets = (configuration.amf, *(target for target, _ in stations))
    opening = transport.pods(deadline=deadline)
    def identities(pods):
        return {t.logical_id: transport.identity(pods.get(t.pod_name, {}), t) for t in targets}
    opened = identities(opening)
    if len(opened) != len(targets) or len({row[0] for row in opened.values()}) != len(targets):
        raise EvidenceIntegrityFault('Distinct commissioned RAN Pod identities required')
    def processes():
        values = bounded_native_reads(targets, lambda t: transport.process(t, deadline=deadline), deadline, transport.budget)
        return {t.logical_id: epoch for t, epoch in zip(targets, values)}
    epochs = processes()
    def command(target, path):
        return transport.run(KubeadmReadKind.NATIVE_PROBE,
            ['exec', target.pod_name, '-c', target.container, '--', 'cat', path], deadline=deadline)
    def read_station(row):
        target, expected = row
        gnb_id, gnb_name = configuration.gnb_scope(target)
        document = json.loads(command(target, '/etc/cityverse/gnb.json'))
        if (type(document) is not dict or set(document) != {'gnb', 'logger'}
                or type(document['gnb']) is not dict or type(document['logger']) is not dict
                or set(document['logger']) != {'level'}
                or type(document['logger']['level']) is not str or not document['logger']['level']):
            raise ValueError('Current gNB native configuration wrapper invalid')
        config = document['gnb']
        info, _, received = transport.read(target, deadline=deadline)
        info = info['gnbInfo']
        if (config != expected or info['gnbId'] != gnb_id
                or info['gnbName'] != gnb_name or info['plmnId'] != configuration.plmn
                or slice_set(info['snssaiList']) != slice_set(expected['snssaiList'])
                or type(info['ranUeList']) is not list):
            raise ValueError('Current gNB native configuration differs')
        supis = ['imsi-' + canonical_fru_imsi(row.get('imsi')) for row in info['ranUeList']]
        if len(supis) != len(set(supis)):
            raise ValueError('Duplicate current gNB contexts')
        local = str(ipaddress.IPv4Address(expected['ranN2Ip']))
        remote = str(ipaddress.IPv4Address(expected['amfN2Ip']))
        local_port, remote_port = expected['ranN2Port'], expected['amfN2Port']
        if any(type(p) is not int or not 1 <= p <= 65535 for p in (local_port, remote_port)):
            raise ValueError('Explicit commissioned N2 ports required')
        gnb = [r for r in sctp_associations(command(target, '/proc/net/sctp/assocs'))
            if r['state'] == 3 and r['local'] == [local] and r['remote'] == [remote]
            and r['localPort'] == local_port and r['remotePort'] == remote_port]
        if len(gnb) != 1:
            raise ValueError('Current reciprocal N2 association unavailable')
        return target, dict(source='commissioned-native-ngap/v1', observedAt=received,
            gnbTarget=target.logical_id, amfTarget=configuration.amf.logical_id,
            gnbIdentity=opened[target.logical_id], amfIdentity=opened[configuration.amf.logical_id],
            gnbProcess=epochs[target.logical_id], amfProcess=epochs[configuration.amf.logical_id],
            supis=sorted(supis),
            peer=dict(gnbAddress=local, address=remote, gnbPort=local_port, port=remote_port,
                gnbAssociationId=gnb[0]['id'],
                sctpEstablished=True))
    try:
        proofs = bounded_native_reads(stations, read_station, deadline, transport.budget)
        amf_associations = sctp_associations(command(configuration.amf, '/proc/net/sctp/assocs'))
        for _, proof in proofs:
            peer = proof['peer']
            matches = [r for r in amf_associations if r['state'] == 3
                and r['local'] == [peer['address']] and r['remote'] == [peer['gnbAddress']]
                and r['localPort'] == peer['port'] and r['remotePort'] == peer['gnbPort']]
            if len(matches) != 1:
                raise ValueError('Current reciprocal N2 association unavailable')
            peer['amfAssociationId'] = matches[0]['id']
        closing = transport.pods(deadline=deadline)
        if (transport.membership(closing) != transport.membership(opening)
                or opened != identities(closing) or epochs != processes()):
            raise ValueError('Current RAN incarnation changed')
        combined = [supi for _, proof in proofs for supi in proof['supis']]
        if len(set(combined)) != len(combined):
            raise ValueError('Multiple serving gNBs for a single UE')
        transport.budget(deadline)
        return list(proofs)
    except (KeyError, TypeError, ValueError) as error:
        raise EvidenceUnavailable('Current commissioned reciprocal NGAP proof unavailable') from error


def commissioned_readouts(driver, *, deadline=None):
    """Native access gates consume the formal deployment source, never a registry."""
    from backend.onprem.runtime.sources.bootstrap_population_reader import CommissionedPopulationSourceReader
    from backend.onprem.runtime.scenarios.engine import remaining_timeout
    source = getattr(driver, 'city_ran_source', None)
    if type(source) is not CommissionedPopulationSourceReader:
        raise EvidenceIntegrityFault('not_configured:formal_city_ran_source_required')
    controller = getattr(source.context, 'ue_controller', None)
    if ((source.driver is not driver and getattr(controller, 'driver', None) is not driver)
            or (source.config.context, source.config.namespace) != (driver.context, driver.namespace)):
        raise EvidenceIntegrityFault('not_configured:foreign_formal_city_ran_source')
    end = time.monotonic() + remaining_timeout(30) if deadline is None else deadline
    return source.read_ran(deadline=end)


def read_gnb(self, pods):
    from backend.onprem.core.errors import EvidenceUnavailable
    from backend.onprem.core.settings import SLICES
    from backend.onprem.domain.evidence.sessions import current_ngap_peer
    from backend.onprem.core.time_codec import seconds
    from backend.onprem.core.time_codec import timestamp
    if getattr(self.driver, 'device_profile', None) is not None:
        from backend.onprem.runtime.sources.ueransim import NativeDeviceRanReader
        from backend.onprem.runtime.sources.free_ran import FreeRanDeviceRanReader
        reader = getattr(self.driver, 'device_ran_reader', None)
        expected = FreeRanDeviceRanReader if self.driver.device_profile.driver == 'free-ran-ue' else NativeDeviceRanReader
        if not isinstance(reader, expected) or reader.driver is not self.driver:
            raise EvidenceUnavailable('Commissioned isolated RAN prelaunch reader unavailable')
        return reader(pods)
    if getattr(self.driver, 'backend', None) == 'free-ran-ue':
        return self._gnb_free_ran(pods)
    started = timestamp()
    deadline = time.monotonic() + 10
    unavailable = lambda: {'ngapAssociated': False, 'available': False, 'source': 'native-ngap-sctp/v2', 'reason': 'current_ngap_peer_unavailable', 'observedAt': started}

    def need(ok):
        if not ok:
            raise EvidenceUnavailable('Current RAN identity unavailable')

    def run(args):
        remaining = deadline - time.monotonic()
        need(remaining > 0)
        result = self.runner(['kubectl', '--context', self.driver.context, '--namespace', self.driver.namespace, *args], text=True, capture_output=True, timeout=min(5, remaining), check=False)
        need(result.returncode == 0 and len(result.stdout.encode()) <= 1024 * 1024 and (time.monotonic() < deadline))
        return result.stdout

    def select(values, app):
        rows = [p for p in values if p.get('metadata', {}).get('labels', {}).get('app.kubernetes.io/name') == app]
        need(len(rows) == 1)
        return rows[0]

    def identity(pod, container):
        meta, status = (pod['metadata'], pod['status'])
        need(meta['namespace'] == self.driver.namespace and isinstance(meta.get('uid'), str) and meta['uid'] and (not meta.get('deletionTimestamp')) and (status['phase'] == 'Running'))
        cs = [c for c in status['containerStatuses'] if c['name'] == container]
        need(len(cs) == 1)
        c = cs[0]
        need(c.get('ready') is True and type(c.get('restartCount')) is int and (c['restartCount'] >= 0) and isinstance(c.get('containerID'), str) and c['containerID'] and c.get('imageID') and (seconds(c['state']['running']['startedAt']) <= seconds(started)))
        return {'podUid': meta['uid'], 'containerId': c['containerID'], 'imageId': c['imageID'], 'restartCount': c['restartCount'], 'startedAt': c['state']['running']['startedAt']}
    try:
        amf = select(pods, 'free5gc-amf')
        amf_id = identity(amf, 'amf')
    except Exception:
        return {name: unavailable() for name in SLICES}

    def collect_one(name):
        try:
            app = 'gnb-' + name
            pod = select(pods, app)
            ident = identity(pod, app)
            prefix = ['exec', pod['metadata']['name'], '-c', app, '--']
            script = 'set -eu\nenc(){ base64 | tr -d \'\\n\'; }\nnode=$(/ueransim/nr-cli --dump)\nstatus=$(/ueransim/nr-cli "$node" --exec status)\namfs=$(/ueransim/nr-cli "$node" --exec amf-list)\nid=$(printf \'%s\\n\' "$amfs" | awk \'/^- id:/ {print $3; exit}\')\n[ -n "$id" ]\ninfo=$(/ueransim/nr-cli "$node" --exec "amf-info $id")\nprintf \'%s\\t\' "$node"\ncat /etc/cityverse/gnb.yaml | enc; printf \'\\t\'\nprintf \'%s\' "$status" | enc; printf \'\\t\'\nprintf \'%s\' "$amfs" | enc; printf \'\\t\'\nprintf \'%s\' "$info" | enc; printf \'\\t\'\ncat /proc/net/sctp/assocs | enc; printf \'\\n\'\n'
            fields = run(prefix + ['sh', '-c', script]).strip().split('\t')
            need(len(fields) == 6)
            node = fields[0]
            need(bool(re.fullmatch('[A-Za-z0-9_.:-]{1,128}', node)))
            decoded = [base64.b64decode(value, validate=True).decode() for value in fields[1:]]
            config, status, amfs, info = map(yaml.safe_load, decoded[:4])
            sctp = decoded[4]
            need(isinstance(amfs, list) and len(amfs) == 1 and (type(amfs[0].get('id')) is int))
            return (name, {'config': config, 'status': status, 'amfs': amfs, 'info': info, 'sctp': sctp, 'identity': ident})
        except Exception:
            return (name, None)
    with ThreadPoolExecutor(max_workers=4) as executor:
        facts = dict(executor.map(collect_one, SLICES))
    try:
        amf_sctp = run(['exec', amf['metadata']['name'], '-c', 'amf', '--', 'cat', '/proc/net/sctp/assocs'])
        after = json.loads(run(['get', 'pods', '-o', 'json']))['items']
        need(identity(select(after, 'free5gc-amf'), 'amf') == amf_id)
        result = {}
        for name, values in facts.items():
            try:
                need(values is not None and identity(select(after, 'gnb-' + name), 'gnb-' + name) == values['identity'])
                peer = current_ngap_peer(values['config'], values['status'], values['amfs'], values['info'], values['sctp'], amf_sctp)
                result[name] = {'ngapAssociated': True, 'available': True, 'source': 'native-ngap-sctp/v2', 'reason': None, 'observedAt': started, 'podUid': values['identity']['podUid'], 'gnbIncarnation': values['identity'], 'amfIncarnation': amf_id, 'peer': peer}
            except Exception:
                result[name] = unavailable()
        return result
    except Exception:
        return {name: unavailable() for name in SLICES}

def slice_set(rows):
    if type(rows) is not list or not 1 <= len(rows) <= 1024:
        raise ValueError('complete S-NSSAI list required')
    result = []
    for row in rows:
        if (type(row) is not dict or set(row) != {'sst', 'sd'}
                or type(row['sst']) is not str or not re.fullmatch(r'(?:0|[1-9][0-9]{0,2})', row['sst'])
                or int(row['sst']) > 255 or type(row['sd']) is not str
                or not re.fullmatch(r'[0-9a-f]{6}', row['sd'])):
            raise ValueError('native S-NSSAI representation unsupported')
        result.append((row['sst'], row['sd']))
    if len(result) != len(set(result)):
        raise ValueError('duplicate native S-NSSAI')
    return set(result)
