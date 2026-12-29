"""Operations for one commissioned UE and one run-scoped receiver."""
import asyncio
import ipaddress
import logging
import json
from contextlib import contextmanager
from http.client import HTTPException
from urllib.error import HTTPError

from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.city.profiles import DIRECTIONAL_RECEIVER_INTERVAL_SECONDS
from backend.onprem.domain.city.startup import deployed_gnb_cells
from backend.onprem.domain.evidence.registration import BINARY, SOCKET, nssai_authorization_ready
from backend.onprem.runtime.resources.application_readback import application_manifest, combine_echo_readiness
from backend.onprem.runtime.resources.bootstrap_workloads import ready_pod
from backend.onprem.runtime.resources.kube_cache import KubectlError
from backend.onprem.runtime.ue.direct_gnb import available_cells
from backend.onprem.runtime.resources.upf_control import SmfUpfClient
from backend.onprem.runtime.ue.service_paths import balanced_link, serving_link
from backend.onprem.runtime.traffic.scenario_job import context_text, echo_profile, retry_timeouts
from backend.onprem.runtime.resources.upf_slots import UpfSlots

LOG = logging.getLogger(__name__)
WRITE_TIMEOUTS = (20, 30, 45)


UPF_VIEW_SECONDS = 5  # Local freshness bound, not a 3GPP timer.


def labels(run, demand):
    return {'cityverse.io/scenario-run': digest(run)[:40], 'cityverse.io/demand': digest(demand)[:40]}


class DemandResources:
    def __init__(self, context, run, demand, participant, row, config, services=None, *, peers=None, views=None, rates=None,
                 limits=None, prefer=False):
        # The round shares reservations only when startup placement or NF scaling is authorized.
        # `prefer`: keep the nominal path while it is proven usable, instead of balancing.
        self.prefer, self.rejected, self.activated = prefer, set(), False
        self.rates = rates
        self.limits = limits
        # `views` holds the round's in-flight UPF reads, so concurrent starters share one per UPF.
        self.context, self.run, self.demand, self.peers = context, run, demand, peers
        self.views = {} if views is None else views
        self.row, self.catalog, self.smf = row, config['applications'], config['sessions']
        registry = getattr(context, 'upf_slots', None)
        if isinstance(registry, UpfSlots):
            # Deployed slots are SMF targets of the scenario's PDU sessions as long as they exist.
            self.smf = dict(self.smf, targets=registry.smf_targets(self.smf['targets']))
        self.cache = context.kube_cache
        self.client = self.cache.client
        self.commission = context.bootstrap_commission
        self.topology = self.commission.compiled
        self.cells = deployed_gnb_cells(self.topology)
        self.position = participant.position
        self.services = services or {demand.service_id}
        self.eligible = available_cells(context, self.topology, self.position, self.services)
        chosen = getattr(participant, 'serving_gnb_id', None)
        self.target = next((c for c in self.eligible if chosen is None or c['id'] == chosen), None)

    def pod(self):
        r = self.row
        pod = self.cache.get('Pod', r['podName'], uid=r['podUid'])
        if not pod or pod['metadata'].get('deletionTimestamp') or pod.get('status', {}).get('phase') != 'Running':
            raise RuntimeError(f"Registered UE Pod/{r['podName']} is no longer running")
        return pod

    def tag(self, **extra):
        return context_text(self.run, self.row, app=self.row.get('applicationInstanceId'), **extra)

    async def placement(self):
        ue = self.demand.ue_id
        resident = self.context.city_bootstrap.residents.get(ue, {})
        policy = self.commission.city.definition.bootstrap
        cell = next((c for c in available_cells(self.context, self.topology, self.position, self.services)
                     if self.target and c['id'] == self.target['id']), None)
        if not cell:
            raise RuntimeError('Target gNB is no longer available')
        self.target = cell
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
        if policy.access_mode == 'fixed-logical-association' and actual != cell['id']:
            raise RuntimeError(f"{ue} is not registered on its fixed gNB {cell['id']}")
        link = serving_link(self.topology, cell)
        if not link:
            raise ValueError(f"No N3 route from {cell['id']}")
        # A new placement voids an earlier attempt's reservation; select_upf decides again.
        selection = {} if self.peers is None else dict(upfSelection=None)
        # Local review record: keep the first serving gNB; a retry may no longer have the original Pod.
        previous = self.row.get('previousGnbId') or (actual if registered else resident.get('servingGnbId'))
        return dict(podName=name, podUid=uid, registered=registered, previousGnbId=previous,
                    expectedGnbId=cell['id'], actualGnbId=actual, upfId=link['targetId'], **selection)

    def _decide(self, upf, preferred, reason, candidates=()):
        """Write the choice to the live row at once, so concurrent starters count it."""
        # Session counts only: no hard UPF capacity is known.
        selection = dict(reason=reason, selectedUpfId=upf, preferredUpfId=preferred,
                         candidates=list(candidates), capacity='unproven')
        self.row.update(upfId=upf, upfSelection=selection)
        return dict(upfId=upf, upfSelection=selection)

    async def _balance(self):
        """UPF for a PDU session not yet established; raises when none is proven usable."""
        ue, prior = self.demand.ue_id, self.row.get('upfSelection')
        cell = next((c for c in available_cells(self.context, self.topology, self.position, self.services)
                     if c['id'] == self.row.get('actualGnbId')), None)
        if not cell:
            raise RuntimeError(f'No proven UPF for {ue}: serving gNB is no longer available')
        uplinks = [link['targetId'] for link in self.topology['city']['n3Links']
                   if link['direction'] == 'uplink' and link['sourceId'] == cell['workload']
                   and link['targetId'] in self.smf['targets'] and link['targetId'] in cell.get('readyUpfs', ())]

        def reserved():
            # Only decided or established rows: a bare placement is still speculative.
            return {r['ueId']: r['upfId'] for r in self.peers
                    if r is not self.row and r.get('upfId') and r.get('state') not in ('failed', 'cancelled')
                    and (r.get('upfSelection') or r.get('pduEstablished'))}

        wanted = self._wanted()
        views = dict(zip(uplinks, await asyncio.gather(*map(self._upf_view, uplinks))))
        # TS 23.501 §6.3.3: the UPF must serve this DNN and S-NSSAI.
        # TS 29.244 §6.2.6: it needs an established PFCP (N4) association before it can take a session.
        blocked = {}
        for name, v in views.items():
            missing = ['census'] if not v else [k for k in ('complete', 'registered', 'pfcp_associated',
                                                            'accepting', 'services_complete') if not v[k]]
            if not missing and wanted not in {(s['sst'], s['sd'].upper(), s['dnn']) for s in v['services']}:
                missing = ['DNN/S-NSSAI']
            if name in self.rejected:  # Local policy: a retry never returns to a link the SMF refused.
                missing = ['refused by SMF']
            if missing:
                blocked[name] = 'no ' + ', '.join(missing) if name not in self.rejected else missing[0]
        views = {name: v for name, v in views.items() if name not in blocked}
        # No await from here to _decide(): reading and reserving the load is atomic in this event loop.
        taken = reserved()
        bound = taken.get(ue)
        if not views or bound and bound not in views:
            for name in uplinks:  # A retry reads again.
                self.views.pop(name, None)
            self.row['upfSelection'] = None
            detail = '; '.join(f'{name}: {why}' for name, why in blocked.items()) or 'no Pod-ready uplink'
            if bound:
                detail = f'UE session is bound to {bound}; {detail}'
            raise RuntimeError(f'No proven UPF for {ue}: {detail}')
        nominal = serving_link(self.topology, cell)['targetId']
        # A retry keeps the reservation other starters have already counted, only while still proven.
        if prior and prior['selectedUpfId'] in views and bound in (None, prior['selectedUpfId']):
            return dict(upfId=prior['selectedUpfId'], upfSelection=prior)
        if bound:
            return self._decide(bound, nominal, 'ue_session_binding')
        if self.prefer and nominal in views:
            return self._decide(nominal, nominal, 'preferred')
        if len(uplinks) == 1:
            return self._decide(uplinks[0], nominal, 'single_option')
        round_supis = {b.supi for b in self.commission.bindings if b.ue_id == ue or b.ue_id in taken}
        loads = {name: sum(upf == name for upf in taken.values())
                 + len({(s['supi'], s['sessionId']) for s in view['sessions'] if s['supi'] not in round_supis})
                 for name, view in views.items()}
        # Local planning weights are configured bps, never a claim about measured spare capacity.
        rates = getattr(self, 'rates', None)
        weights = None
        if rates and not any(s['supi'] not in round_supis for v in views.values() for s in v['sessions']):
            weights = {name: [sum(rates[key][leg] for key, upf in taken.items() if upf == name)
                              for leg in (0, 1)] for name in views}
        estimates = {}
        if weights and self.limits:
            for name in views:
                estimates[name] = self.limits(name, [k for k, v in taken.items() if v == name], ue)
        link, candidates = balanced_link(self.topology, cell, self.row.get('applicationSite'), loads,
                                         weights, rates[ue] if weights else None, estimates)
        reason = 'preferred_unusable' if self.prefer else 'least_offered' if weights else 'least_sessions'
        return self._decide(link['targetId'], nominal, reason, candidates)

    def _wanted(self):
        city = self.commission.city
        service = next(s for s in city.profile(city.definition.service_catalog_ref, 'services').services
                       if s.id == self.demand.service_id)
        return service.sst, (service.sd or '').upper(), service.dnn

    async def proven_move(self, group, target):
        """Fresh, uncached SMF proof for moving this UE's sessions to `target`; anything unknown is False."""
        source, ue = self.row['upfId'], self.demand.ue_id
        started = asyncio.get_running_loop().time()
        old, new = await asyncio.gather(self._read_upf(source), self._read_upf(target))
        # A retry can delay the other read or span an SMF restart.
        if (not old or not new or asyncio.get_running_loop().time() - started > UPF_VIEW_SECONDS
                or not old.get('smf_boot_epoch') or old['smf_boot_epoch'] != new.get('smf_boot_epoch')):
            return False
        supi = next(b.supi for b in self.commission.bindings if b.ue_id == ue)
        serving = {(s['supi'], str(s['sessionId']), s.get('sst'), str(s.get('sd')).upper(), s.get('dnn'))
                   for s in old['sessions']}
        offered = {(s['sst'], s['sd'].upper(), s['dnn']) for s in new['services']}
        # TS 29.244 §6.2.6: both UPFs need an established N4 (PFCP) association.
        # TS 23.502 §4.3.2.2.1: each PDU Session to be moved is the one the SMF holds on the source.
        # TS 23.501 §6.3.3: the target must serve the DNN and S-NSSAI.
        # `accepting` is the CityVerse SMF's local drain switch; only the target must accept.
        return (all(v[k] for v in (old, new) for k in ('complete', 'registered', 'pfcp_associated'))
                and new['accepting'] and new['services_complete']
                and all((supi, str(o.row.get('pduSessionId')), *o._wanted()) in serving
                        and o._wanted() in offered for o in group))

    async def _upf_view(self, name):
        task, now = self.views.get(name), asyncio.get_running_loop().time()
        # Local policy: a round shares one successful read for UPF_VIEW_SECONDS; a failed one is not kept.
        if not task or task[1].done() and (now - task[0] > UPF_VIEW_SECONDS or task[1].cancelled()
                                           or task[1].exception() or not task[1].result()):
            task = self.views[name] = now, asyncio.create_task(self._read_upf(name))
        return await asyncio.shield(task[1])

    async def _read_upf(self, name):
        """A complete view of one UPF, or None; the SMF refuses a census that changes while being read."""
        client = SmfUpfClient(self.smf['smfOrigin'], timeout=self.smf['requestTimeoutSeconds'])
        for attempt in range(3):
            try:
                view = await asyncio.to_thread(client.upf_view, name)
                if view['complete']:
                    return view
            except (OSError, ValueError, HTTPException):
                pass
            if attempt < 2:
                await asyncio.sleep(.3)
        return None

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

    async def reconnect(self):
        profile = self.commission.registration
        binding = next(b for b in self.commission.bindings if b.ue_id == self.demand.ue_id)
        previous = await self.control('status')
        if previous['supi'] != binding.supi or previous['registrationState'] != 'registered':
            raise RuntimeError('UE registration unavailable before UPF change')
        if previous['sessionState'] == 'absent':
            return
        ack = await self.control('reconnect', dict(incarnation=previous['incarnation'],
                                                   expectedRevision=previous['revision']))
        if ack.get('accepted') is not True:
            raise RuntimeError('Native UE rejected reconnect')
        async with asyncio.timeout((profile.stop_timeout_ms + profile.registration_timeout_ms) / 1000):
            while True:
                await asyncio.sleep(.25)
                try:
                    state = await self.control('status')
                except KubectlError:
                    continue
                if state['incarnation'] != previous['incarnation']:
                    break
        if (state['supi'] != binding.supi or state['sessionState'] != 'absent'
                or not nssai_authorization_ready(state, services=profile.services(binding.supi))):
            raise RuntimeError('UE did not re-register on its commissioned slices')

    async def select_upf(self):
        # A single commissioned UPF is the SMF's only candidate. For a choice of
        # UPFs, install the native selector for this upcoming PDU before NAS.
        single = len(self.smf['targets']) == 1
        if self.row['upfId'] not in self.smf['targets']:
            raise ValueError(f"No configured SMF target for {self.row['upfId']}")
        if single and self.peers is None:
            return {}
        native = await self.control('status')
        if self.peers is None or native['sessionState'] not in ('absent', 'active'):
            return await self._session_target(native)
        # Local policy: an existing PDU session keeps its UPF; only a new session is balanced.
        if native['sessionState'] == 'active':
            if single:
                return {}
            preferred = self.row['upfId']
            actual = await self._session_target(native)
            return self._decide(actual['upfId'], preferred, 'active_session')
        return await self._new_session_target(native)

    async def _new_session_target(self, native):
        decision = await self._balance()
        if len(self.smf['targets']) == 1:
            return decision
        try:  # The SMF keeps the final decision.
            return dict(decision, **await self._session_target(native))
        except Exception as error:
            upf = decision['upfId']
            # Local policy: a 4xx or another UPF is a refusal; other errors only force a fresh proof.
            if isinstance(error, RuntimeError) or isinstance(error, HTTPError) and error.code < 500:
                self.rejected.add(upf)
            self.views.pop(upf, None)
            self.row['upfSelection'] = None
            raise

    async def _session_target(self, native):
        client = SmfUpfClient(self.smf['smfOrigin'], timeout=self.smf['requestTimeoutSeconds'])
        request = dict(supi=native['supi'], pduSessionId=native['nextPduSessionId'])
        if native['sessionState'] == 'absent':
            planned = self.row['upfId']
            request['target'] = self.smf['targets'][planned].get('native_upf_id') or planned
        elif native['sessionState'] != 'active':
            return {}
        result = await asyncio.to_thread(client.select_session, request)
        for name, spec in self.smf['targets'].items():
            if name == result['name'] or spec.get('native_upf_id') == result['upfId']:
                if native['sessionState'] == 'absent' and name != planned:
                    raise RuntimeError(f"SMF selected {name} instead of {planned} for {self.demand.ue_id}")
                return dict(upfId=name)
        raise ValueError(f"Unconfigured serving UPF {result['name']} for {self.demand.ue_id}")

    @contextmanager
    def session_binding(self):
        """The caller holds the UE lock through activation and the binding journal write."""
        try:
            yield self.session
        finally:
            self.context.city_bootstrap.establishing.pop(self.demand.ue_id, None)

    async def session(self):
        profile = self.commission.registration
        identity = next(b for b in self.commission.bindings if b.ue_id == self.demand.ue_id)
        city = self.commission.city
        service = next(s for s in city.profile(city.definition.service_catalog_ref, 'services').services
                       if s.id == self.demand.service_id)
        native = await self.control('status')
        if native['supi'] != identity.supi or native['registrationState'] != 'registered':
            raise RuntimeError(f"{self.demand.ue_id} registration is {native['registrationState']}")
        # TS 23.502 §4.3.2.2.1 step 1: the UE selects the PDU Session ID before requesting establishment.
        self.context.city_bootstrap.establishing[self.demand.ue_id] = (self.row['podUid'], str(native['nextPduSessionId']))
        # Local FRU operation ID survives a lost activation reply. Retrying the same
        # establishment does not turn it into a session that predates this demand.
        operation = self.row.get('sessionOperationId') or 'pdu-' + self.row['jobId']
        requested = native['sessionState'] == 'absent'
        decision = {}
        if requested:
            if self.peers is not None:
                if self.activated:  # An earlier attempt left no session: prove and pin again.
                    self.views.pop(self.row['upfId'], None)
                    decision = await self._new_session_target(native)
                self.activated = True
            # 3GPP TS 23.502 §4.3.2.2.1: UE-requested PDU Session Establishment.
            await self.control('activate', dict(supi=identity.supi, incarnation=native['incarnation'],
                operationId=operation, expectedRevision=native['revision'],
                expectedPduSessionId=native['nextPduSessionId'], timeoutMilliseconds=profile.activation_timeout_ms,
                dnn=service.dnn, sst=service.sst, sd=service.sd or ''))
            native = await self.control('status')
        async with asyncio.timeout(profile.activation_timeout_ms / 1000):
            while native['sessionState'] == 'pending':
                await asyncio.sleep(.25)
                native = await self.control('status')
        if (native['sessionState'] != 'active' or native['supi'] != identity.supi
                or (native['dnn'], native['sst'], native['sd'].upper()) !=
                   (service.dnn, service.sst, (service.sd or '').upper())):
            raise RuntimeError(f"PDU for {service.id}: {native['sessionState']} {native.get('reason') or native['dnn']}")
        address = str(ipaddress.IPv4Address(native['ueIp']))
        interfaces = json.loads(await self.client.run('exec', self.row['podName'], '-c', 'ue',
                                                      '--', 'ip', '-j', 'address', 'show'))
        tun = next((i['ifname'] for i in interfaces if any(a.get('local') == address for a in i['addr_info'])), None)
        if not tun:
            raise RuntimeError(f'No UE interface for PDU address {address}')
        serving = await self._session_target(native) if len(self.smf['targets']) > 1 else {}
        if serving and serving['upfId'] != self.row['upfId']:
            raise RuntimeError(f"PDU for {service.id} is on {serving['upfId']}, not {self.row['upfId']}")
        reused = not requested and native.get('operationId') != operation
        return dict(decision | serving, pduEstablished=True, reusedPdu=reused, ueIp=address, tun=tun,
                    pduSessionId=native['nextPduSessionId'], sessionKey=dict(ueId=self.demand.ue_id,
                    pduSessionId=native['nextPduSessionId'], generation=native['incarnation']))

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
            combine_echo_readiness(doc['spec']['containers'], template)
            for container in doc['spec']['containers']:
                probe = container.get('readinessProbe', {})
                port = listeners.get(container['name'])
                if port and container['command'][-2:] == ['-i', '5']:
                    container['command'][-1] = str(DIRECTIONAL_RECEIVER_INTERVAL_SECONDS)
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

    async def replace_receiver(self):
        # A dead UE cannot close its iperf session, so this demand's server stays busy.
        name, uid = self.row['applicationInstanceId'], self.row['applicationPodUid']
        raw = await self.client.run('get', 'Pod', name, '--ignore-not-found', '-o', 'json')
        if raw.strip():
            meta = json.loads(raw)['metadata']
            owned = labels(self.run, self.demand.demand_id)
            if meta['uid'] != uid or not owned.items() <= meta.get('labels', {}).items():
                raise RuntimeError(f'Pod/{name} is not the receiver owned by this round')
            await self.client.run('delete', '--raw', f'/api/v1/namespaces/{self.cache.namespace}/pods/{name}',
                                  '-f', '-', document={'preconditions': {'uid': uid}, 'gracePeriodSeconds': 1})
        await self.cache.wait_for(lambda c: 'Pod' in c.synced and not c.get('Pod', name, uid=uid), 30)
        return await self.create('Pod')

    async def ready(self, targets=(), new=False):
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
        listeners, direction = template['direction_listeners'], self.row['direction']
        both = direction == 'bidirectional'
        listener = listeners['ul' if both else direction]
        downlink = dict(dlPort=listeners['dl']['port'], dlListener=listeners['dl']['container']) if both else {}
        return dict(**downlink, applicationReady=True, applicationSite=pod['metadata'].get('labels', {}).get('cityverse.io/site'),
                    applicationNode=pod['spec'].get('nodeName'), address=str(ipaddress.IPv4Address(address)), probeAddress=pod_ip,
                    port=listener['port'], listener=listener['container'],
                    echoProfile=self.row.get('echoProfile') or echo_profile(template, targets, new))

    async def probe(self):
        # Local verification only (as are the traffic tests): ping is not a 3GPP procedure or continuity proof.
        await self.client.run('exec', self.row['podName'], '-c', 'ue', '--', 'ping', '-n', '-c', '1',
                              '-W', '3', '-I', self.row['tun'], self.row['probeAddress'], timeout=5)
        return dict(probeVerified=True)
