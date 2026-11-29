from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from dataclasses import dataclass
import subprocess
import time
from threading import Condition, Event, Lock, Thread


@dataclass(frozen=True)
class ResidentBatchNativeBinding:
    """Invocation-local native source and host pins, never dispatch authority."""
    reader: object
    roster: tuple
    population_revisions: tuple
    source_fence: tuple
    node: dict | None = None
    host_pods: dict | None = None
    pod_watch: object = None
    host_watch: object = None


class ResidentBatchPodWatch:
    """Shared Pod readiness hints. The executor still reads each claim's Pod independently."""

    def __init__(self, driver, names, *, version=None):
        self.driver = driver
        self.names = frozenset(names)
        self.version = version
        self.pods = {}
        self.lock = Lock()

    @staticmethod
    def _metadata(pod):
        meta = pod.get('metadata') if type(pod) is dict else None
        if type(meta) is not dict or type(meta.get('resourceVersion')) is not str or not meta['resourceVersion']:
            raise EvidenceUnavailable('Pod watch resource version unavailable')
        return meta

    def _record(self, pod, meta, pods, *, deleted=False):
        name, uid = meta.get('name'), meta.get('uid')
        if (meta.get('namespace') != self.driver.namespace or type(name) is not str or not name
                or type(uid) is not str or not uid):
            raise EvidenceConflict('Pod watch crossed its namespace or identity boundary')
        if name not in self.names:
            return
        if deleted:
            if name in pods and pods[name][0] == uid:
                pods.pop(name)
            return
        labels, spec = meta.get('labels', {}), pod.get('spec', {})
        if type(labels) is not dict or type(spec) is not dict:
            raise EvidenceIntegrityFault('Resident Pod watch record malformed')
        pods[name] = (uid, labels.get('cityverse.io/deployment-claim'), spec.get('nodeName'),
                      meta.get('deletionTimestamp') is not None)

    def _list(self, timeout):
        value = self.driver._read_kubectl('get', 'pods', '--chunk-size=0', '-o', 'json', timeout=timeout,
                                         max_response_bytes=8 * 1024 * 1024)
        meta = self._metadata(value)
        items = value.get('items')
        remaining = meta.get('remainingItemCount', 0)
        if (value.get('kind') != 'PodList' or type(items) is not list or meta.get('continue', '') not in ('', None)
                or type(remaining) is not int or remaining != 0):
            raise EvidenceUnavailable('Complete namespace Pod list unavailable for watch')
        pods, names = {}, set()
        for pod in items:
            pod_meta = self._metadata(pod)
            self._record(pod, pod_meta, pods)
            if pod_meta['name'] in names:
                raise EvidenceIntegrityFault('Duplicate resident Pod in watch list')
            names.add(pod_meta['name'])
        self.version, self.pods = meta['resourceVersion'], pods

    def _update(self, timeout):
        pods, version = self.pods.copy(), self.version
        for event in self.driver.read_pod_watch(version, timeout=timeout):
            kind = event.get('type') if type(event) is dict else None
            if type(kind) is not str or kind not in {'ADDED', 'MODIFIED', 'DELETED', 'BOOKMARK'}:
                # An expired resourceVersion (410) is delivered as an ERROR event.
                # Discard the entire partial window and relist from a live version.
                raise EvidenceUnavailable('Pod watch continuity unavailable')
            pod = event.get('object')
            meta = self._metadata(pod)
            if kind != 'BOOKMARK':
                self._record(pod, meta, pods, deleted=kind == 'DELETED')
            version = meta['resourceVersion']
        self.version, self.pods = version, pods

    def ready(self, targets, *, deadline):
        """Return hints only while the cursor is valid and the caller's deadline remains."""
        if not targets or not self.lock.acquire(timeout=max(0., deadline - time.monotonic())):
            return frozenset()
        try:
            recovered = False
            while time.monotonic() < deadline:
                remaining = deadline - time.monotonic()
                try:
                    if self.version is None:
                        self._list(remaining)
                    else:
                        ready = self._matched(targets)
                        if len(ready) == len(targets):
                            return ready
                        self._update(remaining)
                    ready = self._matched(targets)
                    if len(ready) == len(targets) and time.monotonic() < deadline:
                        return ready
                except (ValueError, EvidenceUnavailable, OSError, subprocess.TimeoutExpired):
                    self.version, self.pods = None, {}
                    if recovered:
                        break
                    recovered = True
            return frozenset()
        finally:
            self.lock.release()

    def _matched(self, targets):
        ready = set()
        for ue_id, (name, claim_id, node, uid) in targets.items():
            pod = self.pods.get(name)
            if pod is not None and pod[1:] == (claim_id, node, False) and (uid is None or uid == pod[0]):
                ready.add(ue_id)
        return frozenset(ready)


class ResidentBatchHostWatch:
    """Batch-local host inventory with a resumable, Node-scoped Pod cursor."""

    def __init__(self, driver, node_name):
        self.driver, self.node_name = driver, node_name
        self.version = None
        self.pods = {}
        self.lock = Lock()
        self.published = Condition()
        self.stop = Event()
        self.worker = None
        self.current = None
        self.failure = None
        self.inventory = None

    def start(self, read_list, *, deadline):
        if self.worker is not None:
            return
        self.worker = Thread(target=self._run, args=(read_list, deadline), daemon=True,
                             name='resident-batch-host-watch')
        self.worker.start()

    def _run(self, read_list, opening_deadline):
        deadline = opening_deadline
        while not self.stop.is_set():
            try:
                raw = self.snapshot(lambda: read_list(deadline), deadline=deadline)
            except (EvidenceConflict, EvidenceIntegrityFault) as error:
                with self.published:
                    self.current = None
                    self.failure = error
                    self.published.notify_all()
                return
            except (EvidenceUnavailable, ValueError, OSError, subprocess.TimeoutExpired):
                with self.published:
                    self.current = None
                    self.published.notify_all()
                self.stop.wait(.25)
            else:
                with self.published:
                    self.current = raw
                    self.published.notify_all()
            deadline = time.monotonic() + 2.5

    def read_published(self, *, deadline, wait=True):
        with self.published:
            if self.current is None and wait:
                self.published.wait_for(lambda: self.current is not None or self.failure is not None or self.stop.is_set(),
                                        timeout=max(0, deadline - time.monotonic()))
            if self.failure is not None:
                raise self.failure
            if self.current is None or self.stop.is_set():
                raise EvidenceUnavailable('Batch host observation is unavailable')
            return self.current

    def close(self):
        self.stop.set()
        with self.published:
            self.published.notify_all()
        if self.worker is not None:
            self.worker.join()

    def snapshot(self, read_list, *, deadline, refresh=False):
        from backend.onprem.runtime.resources.native_city_census import _census_list, _census_pod
        with self.lock:
            if self.version is not None and not refresh:
                try:
                    return self._advance(deadline)
                except (EvidenceUnavailable, ValueError, OSError, subprocess.TimeoutExpired):
                    self.version, self.pods = None, {}
                    self.inventory = None
                    with self.published:
                        self.current = None
                        self.published.notify_all()
            raw = read_list()
            _census_list(raw, 'Pod', lambda pod: _census_pod(pod, node_name=self.node_name))
            self.version = raw['metadata']['resourceVersion']
            self.pods = {pod['metadata']['uid']: pod for pod in raw['items']}
            self.inventory = raw
            return raw

    def _advance(self, deadline):
        from backend.onprem.runtime.resources.native_city_census import _census_list, _census_pod
        version, pods = self.version, self.pods.copy()
        changed = False
        timeout = min(2.5, deadline - time.monotonic())
        for event in self.driver.read_pod_watch(version, timeout=timeout, node_name=self.node_name):
            if type(event) is not dict or event.get('type') not in {'ADDED', 'MODIFIED', 'DELETED', 'BOOKMARK'}:
                raise EvidenceUnavailable('Host Pod watch continuity unavailable')
            kind, pod = event['type'], event.get('object')
            meta = ResidentBatchPodWatch._metadata(pod)
            version = meta['resourceVersion']
            if kind == 'BOOKMARK':
                continue
            uid = meta.get('uid')
            spec = pod.get('spec')
            if (not isinstance(uid, str) or not uid or type(spec) is not dict
                    or spec.get('nodeName') != self.node_name):
                raise EvidenceIntegrityFault('Unexpected host Pod watch identity')
            if kind == 'DELETED':
                pods.pop(uid, None)
            else:
                pods[uid] = pod
            changed = True
        # An empty window makes no freshness claim. Scheduler-bound CREATE
        # still goes through Kubernetes resource admission and scheduling.
        if not changed:
            self.version = version
            return self.inventory
        snapshot = {'kind': 'PodList', 'metadata': {'resourceVersion': version}, 'items': list(pods.values())}
        _census_list(snapshot, 'Pod', lambda pod: _census_pod(pod, node_name=self.node_name))
        self.version, self.pods = version, pods
        self.inventory = snapshot
        return snapshot
