"""Direct bootstrap of the rendered city and its commissioned residents."""
import asyncio
import json
import logging
import time
from collections import defaultdict
from datetime import datetime, timezone
from http.client import HTTPException

from backend.onprem.domain.city.startup import commission_serving_gnb, public_registration, with_sessions
from backend.onprem.domain.evidence.registration import ue_control_unready, ue_exited
from backend.onprem.runtime.resources.bootstrap_workloads import BootstrapWorkloads, WORKLOADS, owned_by, ready_pod
from backend.onprem.runtime.resources.upf_control import SmfUpfClient
from backend.onprem.storage.core.connection import OperationalError, SQLITE_BUSY, SQLITE_LOCKED


# Local policy: one SMF session census per period, however many readers; an older one is unknown.
CENSUS_INTERVAL_SECONDS = 5
CENSUS_MAX_AGE_SECONDS = 15


def now():
    return datetime.now(timezone.utc).isoformat()


class CityBootstrap:
    def __init__(self, context):
        self.context = context
        self.repository = context.resident_population
        self.commission = context.bootstrap_commission
        self.targets = {}
        self.residents = {}
        self.documents = defaultdict(list)
        self.ran = set()
        self.born = (None, {})
        self.components = {}
        self.bindings = {}
        self.establishing = {}
        self.releasing = {}  # UE ID -> old Pod UID, only while reattach() is running; never persisted.
        self.revisions = dict(populationRevision=0, allocationRevision=0)
        self.infrastructure_task = self.workloads = None
        self.census = self.census_task = None  # (read start, journal sessions, replacements, SMF census)
        self.ue_tasks = {}
        self.error = None
        self.completed = False
        self.stage = 'bootstrap'
        self.observed = None
        self.admission = dict(configured=False, reasonCode='infrastructure.not_configured')
        self.slots = asyncio.Semaphore(10)

    def configure(self, creates, timeout, phase):
        self.timeout = timeout
        self.phase = phase
        self.workloads = BootstrapWorkloads(self.context.kube_cache)
        self.components = {c['name']: c for c in self.commission.compiled['compiledCity']['coreComponents']}
        bootstrap = self.commission.compiled.get('bootstrap', {})
        self.gnb_configs = dict(bootstrap.get('gnbConfigurations', {}))
        if bootstrap.get('gnbConfiguration'):
            self.gnb_configs[bootstrap['selectedGnbId']] = bootstrap['gnbConfiguration']
        self.bindings = {b.ue_id: (i, b) for i, b in enumerate(self.commission.bindings)}
        for item, doc in creates:
            target = item['bootstrapTarget']
            self.documents[target].append(doc)
            if item['bootstrapKind'] == 'ran':
                self.ran.add(target)

    async def open(self):
        if self.workloads:
            self.revisions, self.targets, self.residents = await asyncio.to_thread(
                self.repository.registration_results, self.commission.digest)
            configured = self.context.round_coordinator is not None
            self.admission = dict(configured=configured, reasonCode=None if configured else 'scenario.city_runtime_unavailable')
            self.observed = max((r['readyAt'] for r in (*self.targets.values(), *self.residents.values())
                                 if r.get('readyAt')), default=None)
            if self.bindings:
                self.census_task = asyncio.create_task(self._sample_census())
            if direct := getattr(self.context.round_coordinator, 'direct', None):
                direct.start_paths()

    async def close(self):
        if direct := getattr(self.context.round_coordinator, 'direct', None):
            await direct.close_paths()
        tasks = list(self.ue_tasks.values())
        if self.census_task:
            tasks.append(self.census_task)
        if self.infrastructure_task:
            tasks.append(self.infrastructure_task)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.ue_tasks.clear()

    @property
    def busy(self):
        return bool(self.ue_tasks) or self.infrastructure_task_running

    def _target(self, target):
        row = self.targets.get(target, {})
        if row.get('state') == 'ready':
            cache = self.context.kube_cache
            try:
                ready = ready_pod(cache, row['kind'], row['name'], row['uid'], pod_uid=row['podUid'])
            except RuntimeError as error:
                return dict(row, id=target, targetId=target, state='failed', reason=str(error), readyAt=None)
            if not ready:
                row = dict(row, state='pending', readyAt=None, reason='Waiting for current workload Pod')
        dependencies = ['amf'] if target in self.ran else list(self.components.get(target, {}).get('dependsOn', ()))
        return {'id': target, 'targetId': target, 'evidenceRef': 'render:' + target,
                'dependencies': dependencies, 'resumable': row.get('state') != 'ready',
                'state': 'absent', 'readyAt': None, **row}

    def _resident(self, ue):
        row = self.residents.get(ue, {})
        if row.get('state') == 'registered':
            pod = self.context.kube_cache.get('Pod', row['podName'], uid=row['podUid'])
            if (not pod or pod['metadata'].get('deletionTimestamp') or pod.get('status', {}).get('phase') != 'Running'
                    or ue_exited(pod)):
                row = dict(row, state='unknown', reason='Registered Pod is no longer running')
            elif ue_control_unready(pod):
                row = dict(row, state='unknown', reason='UE control endpoint is not ready')
            elif self._replaced(row.get('servingGnbId'), row.get('readyAt')):
                row = dict(row, state='unknown', readyAt=None, reason='AMF or serving gNB was replaced or restarted')
        return {'ueId': ue, 'state': 'absent', 'position': None, 'evidenceRef': 'roster:' + ue, **public_registration(row)}

    def _replaced(self, gnb_id, since):
        """True only if every live Pod of the AMF, or of the serving gNB, was created or restarted after `since`."""
        if not since:
            return False
        version = self.context.kube_cache.version
        cached_version, ages = self.born
        if cached_version != version:
            ages = {}
            self.born = (version, ages)  # Callers on other threads keep their own version's dict.
        cell = next((c for c in self.commission.compiled['city']['gnbs'] if c['id'] == gnb_id), None)
        for target, fallback in (('amf', None), (gnb_id, cell and cell['workload'])):
            doc = next((d for d in self.documents.get(target, ()) if d['kind'] in WORKLOADS), None)
            kind, name = (doc['kind'], doc['metadata']['name']) if doc else ('Deployment', fallback)
            if not name:
                continue
            if (kind, name) not in ages:
                ages[kind, name] = self._oldest_pod(kind, name, 'amf' if target == 'amf' else name)
            born = ages[kind, name]
            if born and born > datetime.fromisoformat(since):
                return True
        return False

    def _oldest_pod(self, kind, name, container):
        """Start of the workload's oldest live cached Pod or restarted `container`; None proves nothing."""
        cache = self.context.kube_cache
        workload = cache.get(kind, name)
        if not workload:
            return None
        if kind == 'Pod':
            pods = [workload]
        else:
            uid = workload['metadata']['uid']
            owners = ([rs['metadata']['uid'] for rs in cache.list('ReplicaSet') if owned_by(rs, uid)]
                      if kind == 'Deployment' else [uid])
            pods = [p for p in cache.list('Pod') if any(owned_by(p, owner) for owner in owners)]
        ages = []
        for pod in pods:
            status = pod.get('status', {})
            if pod['metadata'].get('deletionTimestamp') or status.get('phase') in ('Failed', 'Succeeded'):
                continue
            # Local choice: a restarted main container counts as a new instance, even in the same Pod.
            started = next((c.get('state', {}).get('running', {}).get('startedAt')
                            for c in status.get('containerStatuses', ())
                            if c['name'] == container and c.get('restartCount', 0) > 0), None)
            age = started or pod['metadata'].get('creationTimestamp')
            if not age:
                return None  # One replica of unknown age could predate `since`.
            ages.append(datetime.fromisoformat(age))
        return min(ages, default=None)

    def current_residents(self):
        return {ue: self._resident(ue) for ue in self.residents}

    def resident_state(self, ue):
        """Recorded registration checked against the cached Pod identity and UE container."""
        return self._resident(ue)['state']

    def _journal(self):
        service = getattr(self.context, 'scenario_service', None)
        return service.control.store.network_status() if service else {}

    def _census_sample(self):
        """Blocking. Read the SMF even when no current Pod claims a session: its predecessor may have left one."""
        at, releasing = time.monotonic(), self.releasing.copy()
        # Journal before census: a binding written in between then differs from it and voids the sample.
        sessions = self._journal().get('sessions', {})
        try:
            origin = self.context.city_observation_configuration.sessions['smfOrigin']
            census = SmfUpfClient(origin, timeout=1).session_inventory()
        except (AttributeError, KeyError, TypeError, ValueError, OSError, HTTPException) as error:
            logging.getLogger(__name__).debug('bootstrap.session_census_unavailable code=%s', type(error).__name__)
            census = None
        return at, sessions, releasing, census

    async def _sample_census(self):
        try:
            while True:
                try:
                    self.census = await asyncio.to_thread(self._census_sample)
                except Exception as error:  # Unknown until the next pass; the error text may hold identities.
                    self.census = None
                    logging.getLogger(__name__).warning('bootstrap.session_census_failed code=%s', type(error).__name__)
                await asyncio.sleep(CENSUS_INTERVAL_SECONDS)
        finally:
            self.census = None

    def session_census(self, journal, releasing):
        """The background SMF census; None once old, or outdated by a session or replacement change."""
        if not self.census:
            return None
        at, sessions, replacing, census = self.census
        if (time.monotonic() - at > CENSUS_MAX_AGE_SECONDS or sessions != journal.get('sessions', {})
                or not replacing.items() <= releasing.items()):
            return None
        return census

    def live_demands(self, value):
        """Blocking: SMF-confirmed demand IDs, including released rounds. None on census failure."""
        rows = [r for r in (value.get('startupReceipt') or {}).get('demands', ())
                if r.get('pduEstablished') and r.get('podUid') and r.get('pduSessionId') and r['ueId'] in self.bindings]
        if not rows:
            return set()
        try:
            census = self.session_census(self._journal(), self.releasing.copy())
        except OperationalError:
            census = None
        if census is None:
            return None
        # Local choice: match the demand's own (SUPI, PDU Session ID); another session of the UE proves nothing.
        return {r['demandId'] for r in rows
                if (self.bindings[r['ueId']][1].supi, str(r['pduSessionId'])) in census}

    def snapshot(self, sessions=None, census=None, establishing=None, releasing=None):
        """`sessions` is the binding journal and `census` the SMF one; callers read both off the event loop."""
        c = self.commission
        targets = [self._target(key) for key in self.documents]
        rows, residuals = with_sessions([self._resident(ue) for ue in self.bindings], sessions or {}, census,
                                        {ue: binding.supi for ue, (_, binding) in self.bindings.items()}, establishing,
                                        releasing)
        infra = bool(targets) and all(t['state'] == 'ready' for t in targets)
        counts = {state + 'Ues': sum(r['state'] == state for r in rows)
                  for state in ('absent', 'registered', 'failed', 'pending', 'unknown')}
        webui_ready = any(t['id'] == 'webui' and t['state'] == 'ready' for t in targets)
        endpoints = self.context.kube_cache.get('Endpoints', 'webui-service') if self.workloads else None
        web_ready = (webui_ready
                     and any(s.get('addresses') for s in (endpoints or {}).get('subsets', [])))
        complete = infra and counts['registeredUes'] == len(rows)
        failures = [r.get('reason') for r in targets + rows if r['state'] == 'failed']
        error = self.error or next(iter(failures), None)
        if not self.workloads:
            state, reason = 'blocked', 'bootstrap-prerequisite-missing'
        elif self.busy:
            state, reason = 'starting', 'bootstrap-in-progress'
        elif error:
            state, reason = 'failed', 'bootstrap-operation-failed'
        elif complete:
            state, reason = 'ready', 'await-scenario-demand' if rows else 'no-ues'
        elif self.targets:
            state, reason = 'partial', 'bootstrap-incomplete'
        else:
            state, reason = 'absent', 'await-initial-bootstrap'
        return dict(state=state, stage=None if state == 'ready' else self.stage if self.busy else 'bootstrap',
            gateReason=reason, message=error or reason, retryable=state in ('absent', 'failed', 'partial'),
            **({'error': dict(code=reason, detail=error or reason, retryable=state == 'failed')}
               if state in ('failed', 'blocked') else {}),
            bootstrapPhase=getattr(self, 'phase', None), infrastructureReady=infra, webConsoleReady=web_ready,
            cityId=c.city.definition.city_id if c else None, configDigest=c.city.config_digest if c else None,
            configRevision=c.city.config_revision if c else None, commissionDigest=c.digest if c else None,
            snapshotRevision=f'{self.context.kube_cache.version if self.workloads else 0}-{self.revisions["populationRevision"]}',
            observedAt=datetime.fromisoformat(self.observed).timestamp() if self.observed else None, expectedUes=len(rows), **counts, **self.revisions,
            mode='registration-only' if rows else 'infrastructure-only',
            registrationStage=('complete' if complete else 'incomplete') if rows else 'not-applicable',
            aiAdjustmentEligible=False, applicationTrafficEligible=False,
            scenarioAdmission=dict(self.admission), protocolEvidenceComplete=complete,
            evidenceScope='full-bootstrap' if complete else 'infrastructure-only',
            pduSessionCount=0, existingPduSessionCount=None if census is None and rows else
                sum(r.get('sessionState') == 'active' for r in rows),
            residualPduSessions=residuals,
            applicationJobCount=0, applicationServerCount=0, targets=targets, perUe=rows,
            evidenceRefs=[t['evidenceRef'] for t in targets if t['state'] == 'ready'])

    def network_evidence(self):
        # Capture in-flight IDs before reading the journal so a concurrent commit is visible in at least one.
        establishing = self.establishing.copy()
        network = self._journal()
        releasing = self.releasing.copy()
        return network, self.session_census(network, releasing), establishing, releasing

    async def session_evidence(self):
        try:
            network, census, establishing, releasing = await asyncio.to_thread(self.network_evidence)
        except OperationalError as error:
            # Local choice: enrichment is optional. The low byte is the primary result code of an extended code.
            if getattr(error, 'sqlite_errorcode', 0) & 255 not in (SQLITE_BUSY, SQLITE_LOCKED):
                raise
            logging.getLogger(__name__).warning(
                'bootstrap.session_journal_locked; live PDU Session state unknown')
            return {}, None, {}, {}
        return network.get('sessions', {}), census, establishing, releasing

    async def status(self):
        result = self.snapshot(*await self.session_evidence())
        self.completed = result['state'] == 'ready'
        return result

    async def start(self, ue_ids=None):
        selection = frozenset(ue_ids) if ue_ids is not None else None
        if not self.workloads:
            return self.snapshot(*await self.session_evidence()), 503
        if selection and selection - self.bindings.keys():
            return dict(self.snapshot(*await self.session_evidence()), message='Unknown UE IDs: ' + ', '.join(sorted(selection - self.bindings.keys()))), 400
        self.completed = False
        if selection:
            for ue in ue_ids:
                if ue not in self.ue_tasks:
                    previous = self.residents.get(ue, {})
                    if previous.get('state') != 'registered':
                        self.residents[ue] = dict(previous, ueId=ue, state='pending', evidenceRef='roster:' + ue)
                    self.ue_tasks[ue] = asyncio.create_task(self._register(ue))
            self.stage = 'ue'
        elif not self.infrastructure_task_running:
            self.stage, self.error = 'core', None
            self.targets.clear()
            self.infrastructure_task = asyncio.create_task(self._execute_infrastructure())
        return self.snapshot(*await self.session_evidence()), 202

    @property
    def infrastructure_task_running(self):
        return self.infrastructure_task is not None and not self.infrastructure_task.done()

    async def _execute_infrastructure(self):
        try:
            async with self.context.resource_locks.hold('bootstrap'):
                await self._infrastructure()
        except Exception as error:
            self.error = str(error) or type(error).__name__
        finally:
            self.observed = now()

    async def _deploy(self, target):
        self.targets[target] = dict(state='pending', readyAt=None)
        try:
            ran = target in self.ran
            probe = (self.gnb_configs.get(target, {}).get('gnb') if ran
                     else self.components.get(target, {}).get('readinessProbe'))
            workload, pod, source = await self.workloads.target(self.documents[target], probe, ran, self.timeout)
            meta, p = workload['metadata'], pod['metadata']
            row = dict(state='ready', readyAt=now(), kind=workload['kind'], name=meta['name'], uid=meta['uid'],
                       podName=p['name'], podUid=p['uid'], probe=source, evidenceRef=f'{source}:{p["uid"]}')
        except Exception as error:
            row = dict(state='failed', readyAt=None, reason=f'{target}: {error}')
        self.targets[target] = row
        await self._persist(self.repository.save_target, self.commission.digest, target, row)
        if recorder := getattr(self.context, 'recorder', None):
            recorder.add('bootstrap', 'target_' + row['state'], resource=target,
                         level='error' if row['state'] == 'failed' else 'info')
        self.observed = now()
        if row['state'] == 'failed':
            raise RuntimeError(row['reason'])

    async def _infrastructure(self):
        await self._deploy('mongodb')
        await self._deploy('nrf')

        async def deploy_amf_and_ran():
            await self._deploy('amf')
            self.stage = 'gnb'
            await self._parallel_targets(self.ran)

        others = self.documents.keys() - self.ran - {'mongodb', 'nrf', 'amf'}
        results = await asyncio.gather(self._parallel_targets(others), deploy_amf_and_ran(),
                                       return_exceptions=True)
        for result in results:
            if isinstance(result, Exception):
                raise result

    async def _parallel_targets(self, targets):
        results = await asyncio.gather(*(self._deploy(key) for key in sorted(targets)), return_exceptions=True)
        for result in results:
            if isinstance(result, Exception):
                raise result

    def _manifest(self, ue, cell=None):
        index, binding = self.bindings[ue]
        if cell is None:
            cell = commission_serving_gnb(self.commission, ue)
        driver = self.context.resident_renderer
        if driver is None:
            raise RuntimeError('Resident UE driver is not configured')
        manifest = driver.pod_manifest(1, index, dict(slice=binding.access_slice,
            credentialGroup=binding.credential_group, supis=[binding.supi],
            spatialAccess={'endpoint': cell['workload']}))
        if cell['id'] in self.documents:
            ran, = [d for d in self.documents[cell['id']] if d['kind'] in WORKLOADS]
        else:
            ran = self.context.kube_cache.get('Deployment', cell['workload'])
            if not ran:
                raise RuntimeError(f"Serving gNB Deployment/{cell['workload']} is missing")
        spec = ran['spec'] if ran['kind'] == 'Pod' else ran['spec']['template']['spec']
        manifest['spec'].pop('nodeSelector', None)
        for key in ('nodeName', 'nodeSelector'):
            if key in spec:
                manifest['spec'][key] = spec[key]
        return manifest

    @staticmethod
    async def _persist(method, *args):
        # A SQLite transaction in a worker thread survives task cancellation.
        write = asyncio.create_task(asyncio.to_thread(method, *args))
        try:
            return await asyncio.shield(write)
        except asyncio.CancelledError:
            await write
            raise

    async def _record(self, ue, binding, row):
        try:
            revisions = await self._persist(self.repository.record_registration, binding.resident(),
                                            self.commission.digest, row)
            if revisions['populationRevision'] >= self.revisions['populationRevision']:
                self.revisions = revisions
        except Exception as error:
            row.update(state='failed', reason=f'Resident database write failed: {error}', readyAt=None)
        self.residents[ue] = row
        if recorder := getattr(self.context, 'recorder', None):
            recorder.add('ue', 'registration_' + row['state'], ue=ue, resource=row.get('gnbId'),
                         level='error' if row['state'] == 'failed' else 'info')
        self.observed = now()

    async def reattach(self, ue, cell, old_uid):
        """Called under the scenario worker's UE lock, including on retry after replacement."""
        # Local monitoring marker (not 3GPP): dropped on success, failure and cancellation alike.
        self.releasing[ue] = old_uid
        try:
            return await self._replace_ue(ue, cell, old_uid)
        finally:
            self.releasing.pop(ue, None)

    async def _replace_ue(self, ue, cell, old_uid):
        # Local mechanism: replace the UE Pod (not defined by 3GPP, and not a handover). The new UE then
        # performs registration per 3GPP TS 23.502 §4.2.2.2.2; the old PDU Session is not carried over.
        _, binding = self.bindings[ue]
        previous = self.residents.get(ue, {})
        manifest = self._manifest(ue, cell)
        name = manifest['metadata']['name']
        cells = self.commission.compiled['city']['gnbs']
        pod = self.context.kube_cache.get('Pod', name, uid=old_uid)
        access = (pod or {}).get('metadata', {}).get('annotations', {}).get('cityverse.io/spatial-access')
        endpoint = json.loads(access).get('endpoint') if access else None
        original_id = previous.get('servingGnbId')
        original = next((c for c in cells if c['workload'] == endpoint), None)
        if original is None:
            original = next((c for c in cells if c['id'] == original_id), None)
        if original is None:
            original = commission_serving_gnb(self.commission, ue)
        row = dict(ueId=ue, podName=name, podUid=old_uid, reattachFromUid=old_uid,
                   targetGnbId=cell['id'], servingGnbId=original['id'], state='pending', readyAt=None,
                   evidenceRef='registration:' + ue, sliceAuthorizationVerified=False)
        try:
            await self._record(ue, binding, row)
        except asyncio.CancelledError:
            if previous:
                await self._record(ue, binding, previous)
            raise
        if row['state'] == 'failed':
            raise RuntimeError(row['reason'])

        async def register(target, document, **options):
            details = await self.workloads.registration(document, binding, self.commission.registration, **options)
            result = dict(ueId=ue, **details, state='registered', readyAt=now(), servingGnbId=target['id'],
                          sliceAuthorizationVerified=True)
            await self._record(ue, binding, result)
            if result['state'] != 'registered':
                raise RuntimeError(result['reason'])
            return result

        async def restore(failed_uid):
            failures = []
            for target in ([cell, original] if original['id'] != cell['id'] else [cell]):
                try:
                    return await register(target, self._manifest(ue, target), recover=True, replace_uid=failed_uid)
                except Exception as error:
                    failures.append(f"{target['id']} {getattr(error, 'operation_step', '')}: "
                                    f"{str(error) or type(error).__name__}")
            pod = self.context.kube_cache.get('Pod', name)
            reason = 'UE recovery failed: ' + ' | '.join(failures)
            await self._record(ue, binding, dict(row, podUid=pod['metadata']['uid'] if pod else None,
                                                state='failed', reason=reason))
            raise RuntimeError(reason)

        try:
            return await register(cell, manifest, replace_uid=old_uid)
        except (Exception, asyncio.CancelledError) as error:
            # Keep the caller's UE lock until repair and the resident DB write finish,
            # even when the action deadline or round end interrupts replacement.
            failed_uid = (getattr(error, 'registration_uid', None)
                          if getattr(error, 'operation_step', '').startswith('ue-nas-registration') else None)
            recovery = asyncio.create_task(restore(failed_uid))
            interrupted = error
            while not recovery.done():
                try:
                    await asyncio.shield(recovery)
                except asyncio.CancelledError as cancel:
                    cancel.operation_step = getattr(error, 'operation_step', 'ue-recovery')
                    cancel.add_note(f"During recovery from {type(error).__name__}: {error}")
                    interrupted = cancel
                except Exception:
                    break
            try:
                repaired = recovery.result()
            except Exception as failure:
                interrupted.add_note(str(failure))
                raise interrupted from failure
            # Local policy: a timeout whose recovery reached the intended replacement is a success.
            if (interrupted is error and isinstance(error, TimeoutError) and not asyncio.current_task().cancelling()
                    and repaired['servingGnbId'] == cell['id'] and repaired['podUid'] != old_uid):
                return repaired
            interrupted.add_note(f"UE recovered on {repaired['servingGnbId']} Pod/{name}/{repaired['podUid']}")
            raise interrupted

    def _stale_uid(self, previous, cell, manifest):
        """UID of a UE Pod to replace because its AMF or gNB was replaced or restarted, else None."""
        pod = self.context.kube_cache.get('Pod', manifest['metadata']['name'])
        if not pod:
            return None
        meta, key = pod['metadata'], 'cityverse.io/spatial-access'
        since = previous.get('readyAt')
        if ((since and meta['uid'] != previous.get('podUid'))
                or meta.get('annotations', {}).get(key) != manifest['metadata']['annotations'][key]
                # A failed attempt leaves no readyAt: the UE Pod's own age bounds its registration.
                or not self._replaced(cell['id'], since or meta.get('creationTimestamp'))):
            return None
        if any(self._target(target)['state'] != 'ready' for target in ('amf', cell['id'])):
            raise RuntimeError(f"AMF or {cell['id']} was replaced and is not verified ready; "
                               'start the infrastructure first')
        # Local mechanism: replace the UE Pod on the same cell (not a handover); the new UE then performs
        # registration per 3GPP TS 23.502 §4.2.2.2.2.
        return meta['uid']

    async def _register(self, ue):
        _, binding = self.bindings[ue]
        row = dict(ueId=ue, state='failed', readyAt=None, evidenceRef='registration:' + ue,
                   sliceAuthorizationVerified=False)
        try:
            async with self.slots, self.context.resource_locks.hold('ue:' + ue, timeout=None):
                try:
                    previous = self.residents.get(ue, {})
                    target = previous.get('servingGnbId') or previous.get('targetGnbId')
                    cell = (next(c for c in self.commission.compiled['city']['gnbs'] if c['id'] == target)
                            if target else commission_serving_gnb(self.commission, ue))
                    row.update(targetGnbId=cell['id'])
                    manifest = self._manifest(ue, cell)
                    replace_uid = previous.get('reattachFromUid') or self._stale_uid(previous, cell, manifest)
                    details = await self.workloads.registration(
                        manifest, binding, self.commission.registration, replace_uid=replace_uid)
                    row.update(details, state='registered', readyAt=now(), servingGnbId=cell['id'],
                               sliceAuthorizationVerified=True)
                except Exception as error:
                    row['reason'] = str(error) or type(error).__name__
                await self._record(ue, binding, row)
        except TimeoutError as error:
            row['reason'] = str(error)
            await self._record(ue, binding, row)
        finally:
            self.ue_tasks.pop(ue, None)
            if not self.busy:
                self.completed = self.snapshot()['state'] == 'ready'
