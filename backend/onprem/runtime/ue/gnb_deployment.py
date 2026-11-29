"""Deploy a commissioned gNB and verify its topology."""
from backend.onprem.core.errors import EvidenceIntegrityFault
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace
import time

from backend.onprem.domain.city.startup import deployed_gnb_cells
from backend.onprem.runtime.ue import latency_reconcile

COMMISSION = 'cityverse.io/gnb-commission'
OPERATION = 'cityverse.io/gnb-operation'
OWNER = 'cityverse.io/gnb-owner'
FACILITY = 'cityverse.io/cell-id'


def planned_cells(compiled):
    cells = compiled['city']['gnbs']
    active = deployed_gnb_cells(compiled)
    bootstrap = compiled['bootstrap']
    site = bootstrap['centralSiteId']
    links = {(r['fromId'], r['toId']) for r in compiled['compiledCity']['connectivity']
             if r['interface'] == 'N3' and r['reachable']}
    candidates = sorted((c for c in cells if 'networkIndex' not in c
                         and (c['id'], site) in links and (site, c['id']) in links), key=lambda c: c['id'])
    ids = {c['networkIndex'] for c in active}
    hosts = {c['n3Host'] for c in active}
    indexes = (i for i in range(1, 201) if i not in ids)
    addresses = (i for i in range(31, 231) if i not in hosts)
    return {c['id']: dict(c, networkIndex=i, n3Host=h) for c, i, h in zip(candidates, indexes, addresses)}


def with_cells(compiled, cells):
    """An observation overlay. The bootstrap commission and its digest stay immutable."""
    values = deepcopy(compiled)
    bootstrap, city = values['bootstrap'], values['city']
    cells = {c['id']: c for c in cells}
    city['gnbs'] = [cells.get(c['id'], c) for c in city['gnbs']]
    bootstrap['additionalGnbIds'] = [*bootstrap.get('additionalGnbIds', []), *sorted(cells)]
    transport = bootstrap['upf']
    for cell in cells.values():
        for up in (True, False):
            src, dst = (cell['workload'], transport['name']) if up else (transport['name'], cell['workload'])
            city['n3Links'].append(dict(sourceId=src, targetId=dst, plane='N3', interface='n3',
                direction='uplink' if up else 'downlink', cellId=cell['id'], computeSiteId=bootstrap['centralSiteId'],
                tier='central', peerIp=transport['n3Subnet'] + '.' + ('10' if up else str(cell['n3Host']))))
    return values


def ready(pod):
    meta, status = pod.get('metadata', {}), pod.get('status', {})
    return (bool(meta.get('uid')) and not meta.get('deletionTimestamp') and status.get('phase') == 'Running'
            and any(c.get('type') == 'Ready' and c.get('status') == 'True' for c in status.get('conditions', [])))


class GnbTopology:
    def __init__(self, commission):
        self.commission = commission
        self.candidates = planned_cells(commission.compiled)

    def observed(self, pods, *, deadline=None):
        if deadline is None:
            deadline = time.monotonic() + 15
        result = {}
        for p in pods.get('items', ()):
            m = p.get('metadata', {})
            annotations, labels = m.get('annotations', {}), m.get('labels', {})
            cell = self.candidates.get(labels.get(FACILITY))
            if (cell and ready(p) and annotations.get(COMMISSION) == self.commission.digest
                    and labels.get('app.kubernetes.io/name') == cell['workload']
                    and labels.get('cityverse.io/component') == 'gnb'
                    and annotations.get(OPERATION) and annotations.get(OWNER)):
                self.verify_pod(cell, p, deadline)
                if cell['id'] in result:
                    raise EvidenceIntegrityFault('Ambiguous dynamic gNB Pod identity')
                result[cell['id']] = (cell, p)
        return result

    def __call__(self, pods, positions):
        values = with_cells(self.commission.compiled, [c for c, _ in self.observed(pods).values()])
        return latency_reconcile.build_topology(SimpleNamespace(compiled=values, bindings=self.commission.bindings),
                                                pods, positions)

    def owns_latency_plan(self, plan):
        if plan.role != 'gnb' or not any(cell['workload'] == plan.container for cell in self.candidates.values()):
            return False
        pod = self.read_pod(plan.pod)
        return any(cell['workload'] == plan.container and p['metadata']['name'] == plan.pod
                   for cell, p in self.observed({'items': [pod]}).values())

    def evidence_config(self, config, pods):
        from backend.onprem.domain.evidence.registration import RegistrationGnbScope
        existing = {t.logical_id for t in config.gnb_targets}
        extra = list(config.additional_gnbs)
        for cell, pod in self.observed(pods).values():
            if cell['id'] in existing:
                continue
            target = replace(config.gnb, logical_id=cell['id'], container=cell['workload'],
                             pod_name=pod['metadata']['name'])
            extra.append(RegistrationGnbScope(target, protocol_id(cell), 'cv-fru-' + cell['workload'].removeprefix('gnb-')))
        return replace(config, additional_gnbs=tuple(extra))


def protocol_id(cell):
    # Bootstrap indexes use "00035" + decimal index. Give dynamically created
    # cells a disjoint, six-hex-digit identity across the full 200-slot range.
    return f"{0x100000 + cell['networkIndex']:06x}"

from backend.onprem.core.errors import EvidenceConflict, EvidenceUnavailable
from contextvars import ContextVar
from functools import cache
import hashlib
import json

from backend.onprem.runtime.ue.kubernetes import KubeadmDriver, KubeadmReadKind
from backend.onprem.core.native_dispatch import KubeadmMutationKind
from infrastructure.onprem.city_compiler.deployment.ran_configuration import configuration

_active = ContextVar('managed_gnb_create', default=None)


class _EndpointsPending(EvidenceUnavailable):
    pass


class OrphanedGnb(EvidenceIntegrityFault):
    """The gNB objects exist but the action did not finish (latency apply, readiness, authority).

    Automatic removal is refused by design, so the gNB stays and an operator must remove it.
    `receipt_evidence` is merged into the failed action's receipt.
    """
    def __init__(self, facility_id, workload, created, cause):
        reason = (str(cause) or type(cause).__name__)[:160]
        super().__init__(f'orphaned-gnb:{facility_id}:{workload}: created but not serving ({reason}); '
                         'automatic removal is refused, manual removal required')
        self.receipt_evidence = {'orphanedGnb': dict(facilityId=facility_id, workload=workload,
            createdKinds=list(created), manualRemovalRequired=True, reason=reason)}


def verify_dispatch(commission, mutation):
    active = _active.get()
    if (active is None or active[0] is not mutation or active[1] != commission.digest
            or (commission.context, commission.namespace) != (mutation.context, mutation.namespace)):
        raise EvidenceConflict('Exact managed gNB dispatch required')
    active[2]()


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def manifests(commission, cell, templates, owner, operation):
    values = commission.compiled
    bootstrap = values['bootstrap']
    source = deployed_gnb_cells(values)[0]['workload']
    work = cell['workload']
    cm, service, deploy = (deepcopy(templates[k, n]) for k, n in
                            [('ConfigMap', source+'-config'), ('Service', source), ('Deployment', source)])
    for doc, name in ((cm, work+'-config'), (service, work), (deploy, work)):
        meta = doc['metadata']
        if meta['namespace'] != commission.namespace:
            raise EvidenceConflict('Foreign commissioned RAN namespace')
        meta['name'] = name
        meta.setdefault('annotations', {}).update({COMMISSION: commission.digest, OWNER: owner, OPERATION: operation})
    values = dict(values, city=dict(values['city'], gnbs=[cell]))
    config = configuration(values, cell['id'])
    config['gnb']['gnbId'] = protocol_id(cell)
    cm['data'] = {'gnb.json': _json(config)}
    service['spec']['selector']['app.kubernetes.io/name'] = work
    deploy['metadata']['labels'].update({FACILITY: cell['id'], 'cityverse.io/site': cell['id']})
    template = deploy['spec']['template']
    deploy['spec']['selector']['matchLabels']['app.kubernetes.io/name'] = work
    template['metadata']['labels'].update(deploy['metadata']['labels'])
    template['metadata']['labels']['app.kubernetes.io/name'] = work
    for meta in (template['metadata'], deploy['metadata']):
        meta['annotations'].update({'cityverse.io/map-object': cell['id'],
            'cityverse.io/position-m': _json(cell['position']), COMMISSION: commission.digest,
            OWNER: owner, OPERATION: operation})
    annotations = template['metadata']['annotations']
    annotations['checksum/config'] = hashlib.sha256(cm['data']['gnb.json'].encode()).hexdigest()
    transport = bootstrap['upf']
    annotations['k8s.v1.cni.cncf.io/networks'] = _json([
        dict(name='n2', interface='n2', ips=[config['gnb']['ranN2Ip']+'/24']),
        dict(name=transport['n3Network'], interface='n3', ips=[config['gnb']['ranN3Ip']+'/24'])])
    (container,) = [c for c in template['spec']['containers'] if c['name'] == source]
    container['name'] = work
    (volume,) = [v for v in template['spec']['volumes'] if v['name'] == 'config']
    volume['configMap']['name'] = cm['metadata']['name']
    return cm, service, deploy


def _contains(observed, desired):
    if isinstance(desired, dict):
        return isinstance(observed, dict) and all(k in observed and _contains(observed[k], v) for k,v in desired.items())
    if isinstance(desired, list):
        return isinstance(observed, list) and len(observed) == len(desired) and all(
            _contains(a,b) for a,b in zip(observed,desired))
    return observed == desired


class DeploymentPort:
    def __init__(self, driver, commission, topology, templates):
        self.driver, self.commission = driver, commission
        self.topology, self.templates = topology, templates
        self.topology.verify_pod = self._verify_pod
        self.topology.read_pod = self.driver.read_pod

    def _argv(self, *args):
        return ['kubectl', '--context', self.driver.context, '--namespace', self.driver.namespace, *args]

    def _get(self, kind, name, deadline):
        remaining = deadline-time.monotonic()
        if remaining <= 0:
            raise EvidenceUnavailable('gNB readiness deadline expired')
        result = self.driver.read_runner(KubeadmReadKind.METADATA)(
            self._argv('get',kind,name,'--ignore-not-found=true','-o','json'), text=True,
            capture_output=True, timeout=min(remaining,8), check=False)
        return self.driver._kubectl_result(result)

    def _verify_pod(self, cell, pod, deadline):
        def owner(meta, kind):
            refs = [r for r in meta.get('ownerReferences', ()) if r.get('controller') is True]
            if len(refs) != 1 or refs[0].get('kind') != kind or not refs[0].get('uid') or not refs[0].get('name'):
                raise EvidenceUnavailable('Missing managed gNB controller identity')
            return refs[0]

        def read_owner(meta, kind):
            ref = owner(meta, kind)
            obj = self._get(kind, ref['name'], deadline)
            actual = obj.get('metadata', {})
            if (actual.get('namespace') != self.commission.namespace or actual.get('name') != ref['name']
                    or actual.get('uid') != ref['uid'] or actual.get('deletionTimestamp')):
                raise EvidenceUnavailable('Managed gNB controller incarnation changed')
            return obj

        meta = pod['metadata']
        rs = read_owner(meta, 'ReplicaSet')
        deploy = read_owner(rs['metadata'], 'Deployment')
        if deploy['metadata']['name'] != cell['workload'] or deploy['spec'].get('replicas') != 1:
            raise EvidenceConflict('Unexpected gNB Deployment')
        ann = meta['annotations']
        expected, service, workload = manifests(self.commission, cell, self.templates(), ann[OWNER], ann[OPERATION])
        config = self._get('ConfigMap', expected['metadata']['name'], deadline)
        live_service = self._get('Service', cell['workload'], deadline)
        endpoints = self._get('Endpoints', cell['workload'], deadline)
        addresses = [a for subset in endpoints.get('subsets', ()) for a in subset.get('addresses', ())]
        if (not _contains(live_service, service) or live_service['metadata'].get('deletionTimestamp')
                or live_service['spec']['selector'] != service['spec']['selector']
                or endpoints.get('metadata', {}).get('deletionTimestamp')
                or any(a.get('targetRef', {}).get('kind') != 'Pod'
                                        or a['targetRef'].get('uid') != meta['uid'] for a in addresses)):
            raise EvidenceUnavailable('Managed gNB Service does not resolve to the ready Pod')
        if not addresses:
            raise _EndpointsPending('Managed gNB Service has no ready endpoint yet')
        template = workload['spec']['template']
        if (not _contains(deploy, workload) or not _contains(rs['spec']['template'], template)
                or not _contains(config, expected) or not _contains(pod, template)):
            raise EvidenceConflict('Managed gNB configuration or Pod template drifted')

    def __call__(self, *, facility_id, owner_id, operation_id, timeout_seconds, guard=None):
        if not callable(guard) or not owner_id or not operation_id or not 0 < timeout_seconds <= 600:
            raise EvidenceConflict('Current managed gNB action authority required')
        cell = self.topology.candidates.get(facility_id)
        if cell is None:
            raise EvidenceConflict('No undeployed commissioned gNB transport at this facility')
        deadline = time.monotonic()+timeout_seconds
        guard()
        templates = self.templates()
        docs = manifests(self.commission, cell, templates, owner_id, operation_id)
        self._admit(cell, docs, deadline)
        created = []   # kinds this call created: from the first one on, a failure leaves a gNB behind
        try:
            for doc in docs:
                guard()
                kind, name = doc['kind'], doc['metadata']['name']
                observed = self._get(kind,name,deadline)
                if not observed:
                    body = _json(doc)
                    args = self._argv('create','-f','-','-o','json')
                    target = dict(bootstrapCommissionDigest=self.commission.digest, facilityId=facility_id,
                                  operationId=operation_id, ownerId=owner_id, kind=kind, name=name)
                    mutation = self.driver._prepare_mutation(KubeadmMutationKind.GNB_CREATE,target,args,input_text=body)
                    token = _active.set((mutation,self.commission.digest,guard))
                    try:
                        result = self.driver._dispatch_prepared(mutation,input=body,text=True,capture_output=True,
                                                                timeout=max(0.001,deadline-time.monotonic()),check=False)
                    except BaseException:
                        created.append(kind+'?')   # the create may have reached the API server
                        raise
                    finally:
                        _active.reset(token)
                    # Also covers an AlreadyExists race: only an exact operation-owned object may be reused.
                    observed = self._get(kind,name,deadline)
                    if not observed and result.returncode:
                        raise EvidenceUnavailable('gNB '+kind+' create failed')
                    if observed:
                        created.append(kind)
                if observed.get('metadata',{}).get('deletionTimestamp') or not _contains(observed,doc):
                    raise EvidenceConflict('gNB '+kind+' ownership or specification differs')
            while time.monotonic() < deadline:
                guard()
                try:
                    row = self.topology.observed(self.driver.read_pods(), deadline=deadline).get(facility_id)
                except _EndpointsPending:
                    row = None
                if row and row[1]['metadata']['annotations'].get(OPERATION) == operation_id:
                    uid = row[1]['metadata']['uid']
                    snapshot = latency_reconcile.reconcile_topology(self.driver,self.commission)
                    if snapshot and snapshot.get('enabled'):
                        status = snapshot['pods'].get(row[1]['metadata']['name'],{})
                        if not status.get('applied') or status.get('podUid') != uid:
                            raise EvidenceUnavailable('gNB latency reconcile lacks applied Pod UID')
                    return dict(state='ready',facility_id=facility_id,workload=cell['workload'],pod_uid=uid,
                                evidence_ref='pod:'+uid,latency_enabled=bool(snapshot and snapshot.get('enabled')))
                time.sleep(min(0.25, max(0,deadline-time.monotonic())))
            raise EvidenceUnavailable('gNB readiness deadline expired')
        except Exception as error:
            if created:
                raise OrphanedGnb(facility_id, cell['workload'], created, error) from error
            raise

    def _admit(self, cell, docs, deadline):
        values = self.commission.compiled
        active = len(deployed_gnb_cells(values))
        pods = self.driver.read_pods()['items']
        resident = {p['metadata'].get('labels', {}).get('app.kubernetes.io/name') for p in pods}
        # A config-only partial operation or an orphaned workload still consumes a slot.
        for candidate in self.topology.candidates.values():
            name = candidate['workload']
            if (candidate['id'] == cell['id'] or name in resident or self._get('ConfigMap', name+'-config', deadline)
                    or self._get('Deployment', name, deadline) or self._get('Service', name, deadline)):
                active += 1
        reserve = values['city']['hostEnvelope']['ranReserve']
        cost = values['compiledCity']['ranResources']
        if any(int(cost[k])*active > int(reserve[k]) for k in ('cpuMillicores','memoryBytes')):
            raise EvidenceConflict('gNB deployment exceeds commissioned RAN reserve')
        key = 'k8s.v1.cni.cncf.io/networks'
        wanted = json.loads(docs[-1]['spec']['template']['metadata']['annotations'][key])
        reserved = {ip.split('/')[0] for attachment in wanted for ip in attachment['ips']}
        for pod in pods:
            m = pod['metadata']
            if m.get('labels',{}).get('app.kubernetes.io/name') == cell['workload']:
                if not all(m.get('annotations',{}).get(k) == docs[-1]['metadata']['annotations'][k]
                           for k in (COMMISSION,OWNER,OPERATION)):
                    raise EvidenceConflict('Foreign Pod at requested gNB workload')
                continue
            annotations = m.get('annotations',{})
            for field in (key,'k8s.v1.cni.cncf.io/network-status'):
                raw = annotations.get(field,'[]')
                if not raw.lstrip().startswith('['):
                    continue
                if any(ip.split('/')[0] in reserved for row in json.loads(raw)
                       for ip in row.get('ips',[])):
                    raise EvidenceConflict('gNB transport address already in use')


def install_context_gnb_port(context, *, plan_reader=None):
    driver = getattr(getattr(context,'ue_controller',None),'driver',None)
    commission = getattr(context,'bootstrap_commission',None)
    deployment = getattr(context,'city_deployment_configuration',None)
    if (not isinstance(driver,KubeadmDriver) or driver._final_mutation_guard is None or commission is None
            or deployment is None or not callable(plan_reader)):
        return False
    if not isinstance(getattr(commission, 'compiled', None), dict):
        return False
    topology = GnbTopology(commission)
    if not topology.candidates:
        return False

    @cache
    def templates():
        # Cache only the three immutable, commission-pinned bootstrap RAN documents.
        selected = deployed_gnb_cells(commission.compiled)[0]['workload']
        names = {('ConfigMap', selected + '-config'), ('Service', selected), ('Deployment', selected)}
        _, _, creates, retained = plan_reader(deployment)
        docs = [doc for _,doc in creates] + [doc for doc,_ in retained]
        return {key: doc for doc in docs if (key := (doc['kind'],doc['metadata']['name'])) in names}

    driver.gnb_topology = driver.latency_topology_source = topology
    context.deploy_gnb_at_facility = DeploymentPort(driver,commission,topology,templates)
    return True
