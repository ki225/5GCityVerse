"""Desired-state reconcile of the segmented latency actuator over kubectl exec.

Every tc change is one typed NETWORK_LATENCY mutation (kubectl exec into the Pod's own network
namespace, since the N3/N6 ipvlan slaves cannot be shaped from the host
master) that owns no allocation state. Reads use the NATIVE_PROBE read port.

reconcile(): live Pods + topology source (default: compiled city) + scenario
positions -> latency_rules.desired_state -> per Pod (one lock per Pod, Pods in
parallel): read tc state, compare, re-apply only on drift. A Pod whose UID and
plan equal the last applied result is not re-read (cache); a restarted Pod has a
new UID, so its lost rules are found ('missing') and replayed. A root qdisc
outside the feature's handle namespace is foreign: never touched, applied=False.
A missing tc/netem never raises: the Pod record says applied=False and why.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import re
import threading
import time

from backend.onprem.core.errors import EvidenceUnavailable
from backend.onprem.runtime.ue import latency_model as lm
from backend.onprem.runtime.ue import latency_rules as lr

# Per exec; override per driver with latency_read_timeout / latency_apply_timeout.
READ_TIMEOUT_S = 5
APPLY_TIMEOUT_S = 8
_POD_LOCKS = {}
_LOCKS_GUARD = threading.Lock()
_STATE_LOCK = threading.Lock()
_POD = re.compile(r'cv-ue-g[1-9][0-9]*-([0-9]+)')


def pod_index(pod_name):
    match = _POD.fullmatch(pod_name or '')
    return int(match.group(1)) if match else None


def _kubectl_exec(context, namespace, plan, script):
    return ('kubectl', '--context', context, '--namespace', namespace, 'exec', plan.pod, '-c', plan.container,
            '--', 'sh', '-c', script)


def apply_argv(context, namespace, plan):
    return _kubectl_exec(context, namespace, plan, lr.apply_script(plan))


def read_argv(context, namespace, plan):
    return _kubectl_exec(context, namespace, plan, lr.read_script(plan))


WORKLOAD_LABEL = 'app.kubernetes.io/name'   # the project's Pod identity label (gNB/UPF workload name)
UE_OWNER_ANNOTATION = 'cityverse.io/ue-lifecycle-owner'


def _live_pod(pods, name):
    found = [p for p in (pods or {}).get('items', ()) if (p.get('metadata') or {}).get('name') == name]
    return found[0] if len(found) == 1 else None


def _owned_by_workload(pod, names, *, controller_required=False):
    """The Pod's own identity says it belongs to one of the workloads: exact label, never a name prefix.

    A controller ownerReference, when present, must agree: a ReplicaSet named <workload>-<hash>
    or a StatefulSet named <workload>. A gNB is always created as a Deployment (helm bootstrap and
    gnb_deployment alike), so its Pod always has a ReplicaSet controller: for it a missing controller
    ownerReference is refused (controller_required).
    """
    meta = pod.get('metadata') or {}
    workload = (meta.get('labels') or {}).get(WORKLOAD_LABEL)
    if workload not in names:
        return False
    for ref in meta.get('ownerReferences') or ():
        if ref.get('controller') is True:
            owner = ref.get('name') or ''
            return (owner.rsplit('-', 1)[0] if ref.get('kind') == 'ReplicaSet' else owner) == workload                 and ref.get('kind') in ('ReplicaSet', 'StatefulSet', 'Deployment')
    return not controller_required


def exact_target(commission, mutation, source=None, *, placed_upf_owner=None, pods=None):
    """Final-guard check: a managed role's Pod of this commission and argv regenerated exactly from the plan.

    source: the driver's injected topology source; its workloads(role) are accepted too (new gNB/UPF).
    pods: the live Pod list. Ownership is read from the Pod (label / ownerReference / annotation),
    never from its name; without it nothing is accepted.
    """
    try:
        target = json.loads(mutation.target_json)
        if set(target) != {'bootstrapCommissionDigest', 'plan'} or mutation.input_text is not None:
            return False
        plan = lr.plan_from_json(target['plan'])
        if lr.plan_to_json(plan) != target['plan']:
            return False
        live = _live_pod(pods, plan.pod)
        if plan.role == 'ue':
            index = pod_index(plan.pod)
            owned = (plan.container == 'ue' and index is not None and index < len(commission.bindings)
                     and live is not None
                     and ((live.get('metadata') or {}).get('annotations') or {}).get(UE_OWNER_ANNOTATION) == 'resident-population')
        else:
            names = set(CompiledTopology(commission).workloads(plan.role))
            extra = getattr(source, 'workloads', None)
            if callable(extra):
                names |= set(extra(plan.role))
            owned = live is not None and _owned_by_workload(live, names, controller_required=plan.role == 'gnb')
            owns_dynamic = getattr(source, 'owns_latency_plan', None)
            if not owned and callable(owns_dynamic):
                owned = owns_dynamic(plan)
            if not owned and plan.role == 'upf' and placed_upf_owner:
                owned = placed_upf_owner(plan)
        return (owned and target['bootstrapCommissionDigest'] == commission.digest
                and (mutation.context, mutation.namespace) == (commission.context, commission.namespace)
                and mutation.argv == apply_argv(commission.context, commission.namespace, plan))
    except (KeyError, TypeError, ValueError):
        return False


def live_scenario_positions(context):
    """{ue_id: (x, y)} of the live scenario definition (positionSource=scenario); {} when none is live."""
    try:
        from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
        ledger = context.round_ledger
        schedule = ScenarioScheduleRepository(ledger.database, initialize=False)
        participants = schedule.current_participants(ledger.queries.live_snapshot())
        return {p.ue_id: (p.position.x, p.position.y) for p in participants}
    except Exception:
        return {}


def _running(pod):
    meta = pod.get('metadata') or {}
    return meta.get('deletionTimestamp') is None and (pod.get('status') or {}).get('phase') == 'Running'


def _single(pods, predicate):
    found = [p for p in pods if predicate(p)]
    return found[0] if len(found) == 1 else None


def _container(pod, preferred):
    names = [c.get('name') for c in (pod.get('spec') or {}).get('containers', ())]
    return preferred if preferred in names else (names[0] if names else None)


def build_topology(commission, pods, positions):
    """Topology from the compiled city (gNB/UPF positions, N3 links, site tiers), live Pods and scenario positions."""
    from backend.onprem.domain.city.startup import deployed_gnb_cells
    city = commission.compiled['city']
    sites = city.get('sites') or {}
    links = city.get('n3Links') or []
    items = [p for p in (pods or {}).get('items', ()) if _running(p)]
    app = lambda p: ((p.get('metadata') or {}).get('labels') or {}).get('app.kubernetes.io/name')
    upfs = {}
    for link in links:
        if link.get('direction') == 'uplink' and link['targetId'] not in upfs:
            site = sites.get(link.get('computeSiteId')) or {}
            if 'position' not in site or 'tier' not in site:
                continue
            pod = _single(items, lambda p, name=link['targetId']: app(p) == name)
            upfs[link['targetId']] = lr.UpfNode(link['targetId'], pod and pod['metadata']['name'],
                pod and _container(pod, link['targetId']), site['tier'], tuple(site['position']), link['peerIp'])
    gnbs, workloads = [], {}
    for cell in deployed_gnb_cells(commission.compiled):
        workload = cell['workload']
        workloads[workload] = cell['id']
        up = [l for l in links if l.get('direction') == 'uplink' and l['sourceId'] == workload]
        down = [l for l in links if l.get('direction') == 'downlink' and l['targetId'] == workload]
        if len(up) != 1 or len(down) != 1:
            continue
        pod = _single(items, lambda p: app(p) == workload)
        gnbs.append(lr.GnbNode(cell['id'], pod and pod['metadata']['name'], pod and _container(pod, workload),
                               tuple(cell['position']), down[0]['peerIp'], up[0]['targetId']))
    by_supi = {b.supi: b.ue_id for b in commission.bindings}
    ues = []
    for pod in items:
        annotations = pod['metadata'].get('annotations') or {}
        if annotations.get('cityverse.io/ue-lifecycle-owner') != 'resident-population':
            continue
        try:
            (supi,) = json.loads(annotations.get('cityverse.io/supis', '[]'))
            endpoint = json.loads(annotations['cityverse.io/spatial-access'])['endpoint']
        except (KeyError, TypeError, ValueError):
            supi, endpoint = None, None
        ue_id = by_supi.get(supi)
        if ue_id is None:
            continue
        ues.append(lr.UeNode(ue_id, pod['metadata']['name'], (pod.get('status') or {}).get('podIP'),
                             positions.get(ue_id), workloads.get(endpoint)))
    return lr.Topology(tuple(ues), tuple(gnbs), tuple(upfs.values()))


class CompiledTopology:
    """Default topology source: the commissioned compiled city (deployed gNBs, N3 links, sites).

    A topology source is any callable (pods, positions) -> latency_rules.Topology
    with workloads(role) -> pod-name prefixes the final guard may accept. deploy_gnb /
    deploy_upf inject one that also knows the newly deployed workloads.
    """

    def __init__(self, commission):
        self.commission = commission

    def __call__(self, pods, positions):
        return build_topology(self.commission, pods, positions)

    def workloads(self, role):
        from backend.onprem.domain.city.startup import deployed_gnb_cells
        if role == 'gnb':
            return {c['workload'] for c in deployed_gnb_cells(self.commission.compiled)}
        return {l['targetId'] for l in self.commission.compiled['city'].get('n3Links') or ()
                if l.get('direction') == 'uplink'}


def _state_json(state):
    return {dev: dict(present=s['present'], root=list(s['root']) if s['root'] else None,
                      classes={f'{lr.HTB_HANDLE}{m:x}': list(v) for m, v in sorted(s['classes'].items())},
                      filters={f'{lr.HTB_HANDLE}{m:x}': sorted(v) for m, v in sorted(s['filters'].items())})
            for dev, s in state.items()}


def _reason(result, fallback):
    return ((result.stderr or '').strip() or fallback)[-200:]


def _pod_lock(name):
    with _LOCKS_GUARD:
        return _POD_LOCKS.setdefault(name, threading.Lock())


class LatencyReconciler:
    def __init__(self, driver, commission, *, model, positions=None, topology_source=None,
                 read_timeout=READ_TIMEOUT_S, apply_timeout=APPLY_TIMEOUT_S, max_workers=8):
        self.driver, self.commission, self.model = driver, commission, model
        self.positions = positions if positions is not None else {}
        self.topology_source = topology_source or CompiledTopology(commission)
        self.read_timeout, self.apply_timeout, self.max_workers = read_timeout, apply_timeout, max_workers

    def _read(self, plan):
        from backend.onprem.runtime.ue.kubernetes import KubeadmReadKind
        result = self.driver.read_runner(KubeadmReadKind.NATIVE_PROBE)(
            list(read_argv(self.driver.context, self.driver.namespace, plan)),
            input=None, text=True, capture_output=True, timeout=self.read_timeout, check=False)
        if result.returncode:
            raise EvidenceUnavailable(_reason(result, 'tc readback failed'))
        return lr.parse_readback(result.stdout)

    def _apply(self, plan):
        from backend.onprem.core.native_dispatch import KubeadmMutationKind
        target = dict(bootstrapCommissionDigest=self.commission.digest, plan=lr.plan_to_json(plan))
        mutation = self.driver._prepare_mutation(KubeadmMutationKind.NETWORK_LATENCY, target,
                                                 apply_argv(self.driver.context, self.driver.namespace, plan))
        return self.driver._write_runner(mutation, input=None, text=True, capture_output=True,
                                         timeout=self.apply_timeout, check=False)

    def _pod(self, plan, uid, *, fresh, verify, cache):
        digest = lr.plan_digest(plan)
        record = dict(pod=plan.pod, podUid=uid, role=plan.role, container=plan.container, planSha256=digest,
                      desired=lr.plan_to_json(plan)['interfaces'], drift=None, action=None, applied=False, reason=None)
        if not fresh and not verify and uid is not None and cache.get(plan.pod) == (uid, digest):
            return dict(record, action='cached', applied=True)  # same Pod incarnation, same plan, last result applied
        with _pod_lock(plan.pod):  # one Pod at a time; other Pods proceed in parallel
            drift = 'fresh-session' if fresh else None
            try:
                if not fresh:
                    state = self._read(plan)
                    in_sync, drift = lr.compare(plan, state)
                    if in_sync:
                        return dict(record, action='in-sync', applied=True, observed=_state_json(state))
                    if drift == 'foreign':
                        return dict(record, drift=drift, action='foreign', observed=_state_json(state),
                                    reason='foreign-qdisc: ' + json.dumps(lr.foreign_roots(state), sort_keys=True))
                    if drift == 'device-absent' and plan.role == 'ue':
                        return dict(record, drift=drift, action='skipped', observed=_state_json(state),
                                    reason='ueTun0 absent: no PDU session')
                result = self._apply(plan)
            except Exception as error:
                return dict(record, drift=drift, action='failed', reason=(str(error) or type(error).__name__)[:200])
        state = lr.parse_readback(result.stdout)
        in_sync, after = lr.compare(plan, state)
        if 'foreign-qdisc' in (result.stderr or '') or after == 'foreign':
            return dict(record, drift='foreign', action='foreign', observed=_state_json(state),
                        reason='foreign-qdisc: ' + json.dumps(lr.foreign_roots(state), sort_keys=True))
        action = 'replayed' if drift == 'missing' else 'applied'
        if result.returncode or not in_sync:
            return dict(record, drift=drift, action=action, observed=_state_json(state),
                        reason=_reason(result, 'tc readback differs from plan (' + str(after) + ')'))
        return dict(record, drift=drift, action=action, applied=True, observed=_state_json(state))

    def _run(self, plans, uids, *, fresh_pods=(), verify=False, clear=False):
        cache = dict(getattr(self.driver, 'latency_cache', None) or {})
        jobs = sorted(plans, key=lambda p: (p.role, p.pod))
        with ThreadPoolExecutor(max_workers=max(1, min(self.max_workers, len(jobs) or 1))) as pool:
            futures = {p.pod: pool.submit(self._pod, p, uids.get(p.pod), fresh=p.pod in fresh_pods and not clear,
                                          verify=verify, cache=cache) for p in jobs}
            return {name: future.result() for name, future in futures.items()}

    def _store(self, records, ues, plans_known, *, enabled):
        with _STATE_LOCK:
            previous = dict((getattr(self.driver, 'latency_results', None) or {}).get('pods') or {})
            if plans_known is not None:
                previous = {k: v for k, v in previous.items() if k in plans_known}
            pods = {**previous, **records}
            snapshot = dict(enabled=enabled, model=self.model.as_config(), reconciledAt=time.time(),
                            ues=ues, pods=pods)
            cache = dict(getattr(self.driver, 'latency_cache', None) or {})
            for name, record in records.items():
                if record['applied'] and record['podUid'] is not None and record['action'] != 'cached':
                    cache[name] = (record['podUid'], record['planSha256'])
                elif not record['applied']:
                    cache.pop(name, None)
            self.driver.latency_cache = {k: v for k, v in cache.items() if k in pods}
            self.driver.latency_results = snapshot
            return snapshot

    def reconcile(self, *, fresh_pods=(), ue_pods=None, verify=False):
        """Bring the selected Pods to the desired state; returns and stores the snapshot.

        ue_pods=None reconciles every UE Pod; otherwise only the named UE Pods
        (gNB and UPF Pods are always all reconciled, since their rules depend on
        every UE and gNB). verify=True re-reads every Pod instead of trusting the
        Pod-UID cache.
        """
        pods = self.driver.read_pods()
        uids = {p['metadata']['name']: p['metadata'].get('uid') for p in (pods or {}).get('items', ())}
        topology = self.topology_source(pods, self.positions)
        placed = getattr(self.driver, 'latency_placed_upfs', None)
        if placed:
            topology = placed.topology(self.commission, topology, pods)
        plans, ues = lr.desired_state(self.model, topology)
        selected = [p for p in plans.values()
                    if p.role != 'ue' or ue_pods is None or p.pod in ue_pods or p.pod in fresh_pods]
        records = self._run(selected, uids, fresh_pods=fresh_pods, verify=verify)
        return self._store(records, ues, set(plans), enabled=True)

    def clear_known(self):
        """Remove only rules this process recorded as applied (switch turned off); no-op without a record."""
        last = getattr(self.driver, 'latency_results', None) or {}
        known = [r for r in (last.get('pods') or {}).values() if r.get('action') not in (None, 'foreign', 'skipped')]
        if not last.get('enabled'):
            known = [r for r in known if not r.get('applied')]
        if not known:
            return None
        plans = [lr.clear_plan(r['pod'], r['container'], r['role']) for r in known]
        records = self._run(plans, {r['pod']: r.get('podUid') for r in known}, clear=True)
        return self._store(records, [], None, enabled=False)


def reconciler_for(driver, commission, topology_source=None):
    """(reconciler, enabled) from the compiled model, the bound position reader and topology source."""
    model, enabled = lm.load_latency_model(commission.compiled)
    reader = getattr(driver, 'latency_position_reader', None)
    positions = {}
    if callable(reader):
        try:
            positions = reader() or {}
        except Exception:
            positions = {}
    source = topology_source or getattr(driver, 'latency_topology_source', None)
    return LatencyReconciler(driver, commission, model=model, positions=positions, topology_source=source,
                             read_timeout=getattr(driver, 'latency_read_timeout', READ_TIMEOUT_S),
                             apply_timeout=getattr(driver, 'latency_apply_timeout', APPLY_TIMEOUT_S)), enabled


def reconcile_after_activation(driver, commission, name, supi):
    """Hook after every PDU session activation (bootstrap scenario start and reattach_ue). Never raises."""
    try:
        reconciler, _ = reconciler_for(driver, commission)
        snapshot = reconciler.reconcile(fresh_pods=(name,), ue_pods=(name,))
    except Exception as error:
        return dict(applied=False, mode='segmented', reason=(str(error) or type(error).__name__)[:200])
    ue = next((u for u in snapshot['ues'] if u['pod'] == name), None)
    pods = snapshot['pods']
    path = [name] + sorted(p for p, r in pods.items() if r['role'] != 'ue')
    applied = all(pods.get(p, {}).get('applied') for p in path) and ue is not None and ue['reason'] is None
    reasons = [f"{p}: {pods[p]['reason']}" for p in path if p in pods and pods[p].get('reason')]
    return dict(mode='segmented', applied=applied, supi=supi, ueId=ue and ue['ueId'],
                servingGnbId=ue and ue['servingGnbId'], rttMs=ue and ue['rttMs'],
                reason=(ue and ue['reason']) or ('; '.join(reasons)[:200] if reasons else None))


def clear_after_activation(driver, commission):
    """Switch off (latencyModel absent/disabled): remove the rules this feature applied earlier. Never raises."""
    try:
        reconciler, _ = reconciler_for(driver, commission)
        return reconciler.clear_known()
    except Exception as error:
        return dict(enabled=False, reason=(str(error) or type(error).__name__)[:200])


def reconcile_topology(driver, commission, topology_source=None):
    """Public full reconcile (verify every Pod). Call after deploy_gnb/deploy_upf once the new Pod is Ready,
    or periodically to replay rules lost by a Pod restart; topology_source is remembered for later activations."""
    if topology_source is not None:
        driver.latency_topology_source = topology_source
    reconciler, enabled = reconciler_for(driver, commission)
    if not enabled:
        return reconciler.clear_known()
    return reconciler.reconcile(verify=True)
