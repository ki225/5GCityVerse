"""Operations for one commissioned UE and one run-scoped receiver."""
import asyncio
import ipaddress
import json
import logging

from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.city.definitions import Position
from backend.onprem.domain.city.startup import deployed_gnb_cells, distance, selected_gnb
from backend.onprem.domain.evidence.registration import BINARY, SOCKET
from backend.onprem.runtime.resources.application_readback import application_manifest
from backend.onprem.runtime.resources.bootstrap_workloads import ready_pod
from backend.onprem.runtime.resources.kube_cache import KubectlError
from backend.onprem.runtime.resources.upf_slots import UpfSlots
from backend.onprem.runtime.ue.direct_gnb import serving_topology
from backend.onprem.runtime.traffic.scenario_job import ACTION_TIMEOUTS, context_text, echo_profile, retry_timeouts

LOG = logging.getLogger(__name__)

# Escalating limits for idempotent kubectl calls (create tolerates AlreadyExists, get / exec reads change nothing).
WRITE_TIMEOUTS = (20, 30, 45)


def labels(run, demand):
    return {'cityverse.io/scenario-run': digest(run)[:40], 'cityverse.io/demand': digest(demand)[:40]}


class DemandResources:
    def __init__(self, context, run, demand, participant, row, config):
        self.context, self.run, self.demand = context, run, demand
        self.row, self.catalog, self.smf = row, config['applications'], config['sessions']
        registry = getattr(context, 'upf_slots', None)
        if isinstance(registry, UpfSlots):
            # Deployed slots are SMF targets of the scenario's PDU sessions as long as they exist.
            self.smf = dict(self.smf, targets=registry.smf_targets(self.smf['targets']))
        self.cache = context.kube_cache
        self.client = self.cache.client
        self.commission = context.bootstrap_commission
        self.topology = serving_topology(context)
        self.cells = deployed_gnb_cells(self.topology)
        self.explicit_gnb = getattr(participant, 'serving_gnb_id', None)
        self.target = selected_gnb(self.commission.city.definition.bootstrap, self.cells, participant.position)
        if self.explicit_gnb:
            # An operator-chosen gNB replaces the access-mode rule; it must still be a deployed cell.
            self.target = next((c for c in self.cells if c['id'] == self.explicit_gnb), None)
            if self.target is None:
                raise ValueError(f'Serving gNB {self.explicit_gnb} is not deployed')

    def pod(self):
        r = self.row
        pod = self.cache.get('Pod', r['podName'], uid=r['podUid'])
        if not pod or pod['metadata'].get('deletionTimestamp') or pod.get('status', {}).get('phase') != 'Running':
            raise RuntimeError(f"Registered UE Pod/{r['podName']} is no longer running")
        return pod

    async def placement(self):
        ue = self.demand.ue_id
        resident = self.context.city_bootstrap.residents.get(ue, {})
        cell = self.target
        if self.demand.service_id not in cell['serviceIds']:
            raise RuntimeError(f"Target gNB {cell['id']} does not support {self.demand.service_id}")
        registered = resident.get('state') == 'registered'
        if not registered and not resident.get('reattachFromUid'):
            raise RuntimeError(f'{ue} has no registered resident')
        await self.cache.wait_for(lambda c: 'Pod' in c.synced, 10)
        name, uid = resident['podName'], resident['podUid']
        pod = self.cache.get('Pod', name)
        actual = None
        if registered:
            self.row.update(podName=name, podUid=uid)
            actual = self.serving_gnb(self.pod())
        else:
            # Retry the original deletion, or replace a different pending target.
            uid = resident['reattachFromUid']
            if pod and self.serving_gnb(pod) != cell['id']:
                uid = pod['metadata']['uid']
        # A UE left on another gNB (e.g. an earlier operator choice) is not an error in either
        # access mode: expectedGnbId != actualGnbId makes the startup reattach it to `cell`.
        city = self.topology['city']
        links = [link for link in city['n3Links'] if link['direction'] == 'uplink'
                 and link['sourceId'] == cell['workload']]
        if not links:
            raise ValueError(f"No N3 route from {cell['id']}")
        def rank(link):
            site = city['sites'][link['computeSiteId']]
            return distance(Position(*cell['position']), Position(*site['position']))[0], link['targetId']
        upf = min(links, key=rank)['targetId']
        return dict(podName=name, podUid=uid, registered=registered,
                    expectedGnbId=cell['id'], actualGnbId=actual, upfId=upf)

    def serving_gnb(self, pod):
        endpoint = json.loads(pod['metadata']['annotations']['cityverse.io/spatial-access'])['endpoint']
        for cell in self.cells:
            if cell['workload'] == endpoint:
                return cell['id']
        raise ValueError(f'Unknown serving endpoint {endpoint}')

    async def reattach(self):
        cell = self.target
        resident = await self.context.city_bootstrap.reattach(self.demand.ue_id, cell, self.row['podUid'])
        pod = self.cache.get('Pod', resident['podName'], uid=resident['podUid'])
        actual = self.serving_gnb(pod) if pod else None
        if actual != cell['id'] or resident['podUid'] == self.row['podUid']:
            raise RuntimeError(f"{self.demand.ue_id} replacement Pod is missing or on another gNB")
        return dict(podName=resident['podName'], podUid=resident['podUid'],
                    registered=True, actualGnbId=actual)

    def resident_readback(self):
        resident = self.context.city_bootstrap.residents.get(self.demand.ue_id, {})
        name, uid = resident.get('podName'), resident.get('podUid')
        pod = ready_pod(self.cache, 'Pod', name, uid) if uid and resident.get('state') == 'registered' else None
        return dict(registered=bool(pod), actualGnbId=self.serving_gnb(pod) if pod else None,
                    podName=name, podUid=uid)

    async def control(self, action, document=None):
        self.pod()
        profile = self.commission.registration
        raw = await self.client.run('exec', '-i', self.row['podName'], '-c', 'ue', '--', BINARY,
                                     'ue-control', action, '--socket', SOCKET, '--timeout-ms',
                                     str(profile.control_timeout_ms), document=document,
                                     timeout=profile.control_timeout_ms / 1000 + 1)
        return json.loads(raw)

    async def select_upf(self):
        # A single commissioned UPF is the SMF's only candidate. For a choice of
        # UPFs, install the selector for this upcoming PDU before NAS.
        if len(self.smf['targets']) == 1 and self.row['upfId'] in self.smf['targets']:
            return {}
        if self.row['upfId'] not in self.smf['targets']:
            raise ValueError(f"No configured SMF target for {self.row['upfId']}")
        return await self._session_target(await self.control('status'))

    async def _session_target(self, reported):
        from backend.onprem.runtime.resources.upf_control import SmfUpfClient
        client = SmfUpfClient(self.smf['smfOrigin'], timeout=self.smf['requestTimeoutSeconds'])
        request = dict(supi=reported['supi'], pduSessionId=reported['nextPduSessionId'])
        if reported['sessionState'] == 'absent':
            planned = self.row['upfId']
            request['target'] = self.smf['targets'][planned].get('native_upf_id') or planned
        elif reported['sessionState'] != 'active':
            return {}
        result = await asyncio.to_thread(client.select_session, request)
        for name, spec in self.smf['targets'].items():
            if name == result['name'] or spec.get('native_upf_id') == result['upfId']:
                return dict(upfId=name)
        raise ValueError(f"Unconfigured serving UPF {result['name']} for {reported['supi']}")

    async def session(self):
        profile = self.commission.registration
        identity = next(b for b in self.commission.bindings if b.ue_id == self.demand.ue_id)
        city = self.commission.city
        service = next(s for s in city.profile(city.definition.service_catalog_ref, 'services').services
                       if s.id == self.demand.service_id)
        reported = await self.control('status')
        if reported['supi'] != identity.supi or reported['registrationState'] != 'registered':
            raise RuntimeError(f"{self.demand.ue_id} registration is {reported['registrationState']}")
        reused = reported['sessionState'] == 'active'
        if reported['sessionState'] == 'absent':
            await self.control('activate', dict(supi=identity.supi, incarnation=reported['incarnation'],
                operationId=self.row.get('sessionOperationId') or 'pdu-' + self.row['jobId'], expectedRevision=reported['revision'],
                expectedPduSessionId=reported['nextPduSessionId'], timeoutMilliseconds=profile.activation_timeout_ms,
                dnn=service.dnn, sst=service.sst, sd=service.sd or ''))
            reported = await self.control('status')
        async with asyncio.timeout(profile.activation_timeout_ms / 1000):
            while reported['sessionState'] == 'pending':
                await asyncio.sleep(.25)
                reported = await self.control('status')
        if (reported['sessionState'] != 'active' or reported['supi'] != identity.supi
                or (reported['dnn'], reported['sst'], reported['sd'].upper()) !=
                   (service.dnn, service.sst, (service.sd or '').upper())):
            raise RuntimeError(f"PDU for {service.id}: {reported['sessionState']} {reported.get('reason') or reported['dnn']}")
        try:  # a session reused from an earlier round (or a restarted backend) may still hold an AMBR an update_qos set
            from backend.onprem.runtime.resources.ambr_overrides import overrides_for
            failures = await overrides_for(self.context).restore(
                lambda ue: identity.supi, ue=self.demand.ue_id)
            for failure in failures:
                LOG.warning('AMBR restore failed %s: %s', self.tag(), failure)
        except Exception as error:
            LOG.warning('AMBR restore skipped %s: %s', self.tag(), error)
        address = str(ipaddress.IPv4Address(reported['ueIp']))
        interfaces = json.loads(await retry_timeouts(
            lambda limit: self.client.run('exec', self.row['podName'], '-c', 'ue', '--', 'ip', '-j', 'address', 'show',
                                          timeout=limit), WRITE_TIMEOUTS, 'exec-address', self.tag()))
        tun = next((i['ifname'] for i in interfaces if any(a.get('local') == address for a in i['addr_info'])), None)
        if not tun:
            raise RuntimeError(f'No UE interface for PDU address {address}')
        serving = await self._session_target(reported) if len(self.smf['targets']) > 1 else {}
        return dict(**serving, pduEstablished=True, reusedPdu=reused, ueIp=address, tun=tun,
                    pduSessionId=reported['nextPduSessionId'], sessionKey=dict(ueId=self.demand.ue_id,
                    pduSessionId=reported['nextPduSessionId'], generation=reported['incarnation']))

    def tag(self, **extra):
        return context_text(self.run, self.row, app=self.row.get('applicationInstanceId'), **extra)

    def template(self):
        base = self.catalog['slots'][self.row['slotId']]
        name = self.row['applicationInstanceId']
        return dict(base, pod_name=name, service_name=name), self.catalog['templates'][base['template_id']]

    async def create(self, kind):
        slot, template = self.template()
        name = self.row['applicationInstanceId']
        doc = application_manifest(slot, template, target=name, owner_id=self.run, operation_id=self.row['jobId'],
                                   node_id=self.row.get('applicationNode') or slot['node_ids'][0], namespace=self.cache.namespace, kind=kind)
        if kind == 'Pod':
            # A TCP readiness connection is an incomplete iperf control handshake.
            # Adapt already commissioned templates when rendering the round Pod.
            listeners = {v['container']: v['port'] for v in template['direction_listeners'].values()}
            for container in doc['spec']['containers']:
                probe = container.get('readinessProbe', {})
                port = listeners.get(container['name'])
                if port and probe.get('tcpSocket', {}).get('port') == port:
                    del probe['tcpSocket']
                    script = (f"awk '$2 ~ /:{port:04X}$/ && $4 == \"0A\" {{ok=1}} END {{exit !ok}}' "
                              "/proc/net/tcp*")
                    probe['exec'] = {'command': ['sh', '-c', script]}
        owned = labels(self.run, self.demand.demand_id)
        doc['metadata']['labels'].update(owned)
        site = self.row.get('applicationSite') or self.commission.compiled['bootstrap']['centralSiteId']
        doc['metadata']['labels']['cityverse.io/site'] = site
        try:
            # A timed-out create may still have gone through; the retry then meets AlreadyExists and reads the object.
            obj = json.loads(await retry_timeouts(
                lambda limit: self.client.run('create', '-f', '-', '-o', 'json', document=doc, timeout=limit),
                WRITE_TIMEOUTS, 'create', self.tag(kind=kind)))
        except KubectlError as error:
            if 'AlreadyExists' not in str(error):
                raise
            obj = json.loads(await retry_timeouts(
                lambda limit: self.client.run('get', kind, name, '-o', 'json', timeout=limit), WRITE_TIMEOUTS, 'get', self.tag(kind=kind)))
        return {'application' + kind + 'Uid': obj['metadata']['uid']}

    async def ready(self):
        name, uid = self.row['applicationInstanceId'], self.row['applicationPodUid']
        async def wait(predicate, seconds, detail):
            try:
                return await self.cache.wait_for(predicate, seconds)
            except TimeoutError:
                raise TimeoutError(f'{name}: {detail} after {seconds}s') from None
        pod = await wait(lambda c: ready_pod(c, 'Pod', name, uid), 25, f'Pod {uid} is not Ready')
        def endpoint(c):
            subsets = (c.get('Endpoints', name) or {}).get('subsets', ())
            return next((a['ip'] for s in subsets for a in s.get('addresses', ())
                         if a.get('targetRef', {}).get('uid') == uid), None)
        pod_ip = await wait(endpoint, 15, f'Endpoints has no address for Pod {uid}')
        await wait(lambda c: c.get('Service', name, uid=self.row['applicationServiceUid']), 10, 'Service missing')
        _, template = self.template()
        # Scenario traffic addresses the selected endpoint directly, preserving its N6 peer.
        address = pod_ip
        if template.get('endpoint_interface'):
            networks = json.loads(pod['metadata']['annotations']['k8s.v1.cni.cncf.io/network-status'])
            pod_ip = address = next(n['ips'][0] for n in networks if n.get('interface') == template['endpoint_interface'])
        listener = template['direction_listeners'][self.row['direction']]
        return dict(applicationReady=True, applicationSite=pod['metadata'].get('labels', {}).get('cityverse.io/site'),
                    applicationNode=pod['spec'].get('nodeName'), address=str(ipaddress.IPv4Address(address)), probeAddress=pod_ip,
                    port=listener['port'], listener=listener['container'],
                    echoProfile=echo_profile(template))

    async def probe(self):
        await retry_timeouts(
            lambda limit: self.client.run('exec', self.row['podName'], '-c', 'ue', '--', 'ping', '-n', '-c', '1',
                                          '-W', '3', '-I', self.row['tun'], self.row['probeAddress'], timeout=limit),
            ACTION_TIMEOUTS, 'exec-probe', self.tag())
        return dict(probeVerified=True)
