"""Scenario-owned stop/rebind/start, with durable uncertain-outcome fences.

This is explicit disruption of one existing session's two traffic directions,
not PDU migration. Population and offered demand are never changed here.
"""
from backend.onprem.core.time_codec import NO_SKEW_WINDOW, age_fresh
import asyncio
from copy import deepcopy
import json
from pathlib import Path
import time

from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.runtime.scenarios.engine import remaining_timeout
from backend.onprem.runtime.traffic.continuous_job_control import ContinuousClaim
from backend.onprem.runtime.traffic.continuous import NativeContinuousJob
from backend.onprem.domain.intents.contracts import spaced_json_digest as digest
from backend.onprem.intents.application.execution import ScenarioTransitionToken


def key(job):
    return job['binding'].get('sessionKey') or job['binding']['sessionId'], job['direction']


def claim_matches(stored, expected):
    """Producer seals a compact fence; full cohort remains in this journal."""
    compact = stored.get('roundFence') or {}
    full = expected.get('roundFence') or {}
    return (all(compact.get(k) == full.get(k) for k in ('roundId','generation','populationRevision'))
        and digest({k:v for k,v in stored.items() if k not in {'scenarioTransition','roundFence'}})
        == digest({k:v for k,v in expected.items() if k not in {'scenarioTransition','roundFence'}}))


class ScenarioFlowRuntime:
    def __init__(self, resources, registry, journal):
        self.resources, self.registry, self.journal = resources, registry, journal

    def configured(self):
        return bool(getattr(self.resources.traffic_execution, 'continuous_directory', None)
            and callable(getattr(self.resources.traffic_execution, 'continuous_server_stream_factory', None))
            and callable(getattr(self.resources.traffic, 'start_continuous', None)))

    def available(self):
        if not self.configured():
            return False
        groups = {}
        for k, running in self.resources.traffic_execution._continuous_jobs.items():
            if running.claim.data.get('state') != 'running':
                continue
            with running.collector.lock:
                current = all(running.collector.intervals.get(role)
                    and running.collector.intervals[role][-1].get('source_clock_verified')
                    and age_fresh(time.time() - running.collector.intervals[role][-1]['source_end'], NO_SKEW_WINDOW)
                    for role in ('client','server'))
            if current:
                groups.setdefault(k[0], set()).add(k[1])
        return any(directions == {'ul','dl'} for directions in groups.values())

    async def lock(self):
        timeout = remaining_timeout(60)
        await asyncio.wait_for(self.resources.traffic_execution._continuous_lock.acquire(), timeout)
        if (getattr(self.resources.traffic_execution, '_continuous_reservations', None)
                or getattr(self.resources.traffic_execution, '_continuous_stopping', False)):
            self.resources.traffic_execution._continuous_lock.release()
            raise ActuationBlocked('Scenario transition awaits exact continuous launch or stop recovery')

    def check(self, record):
        binding = record['authority']['binding']
        attachment_reader = getattr(self.registry, 'current_scenario_attachment_reader', None)
        attachment = attachment_reader(binding['roundId']) if callable(attachment_reader) else None
        if not attachment:
            raise ActuationBlocked('Scenario transition durable attachment is unavailable')
        actual_binding = attachment['binding']
        actual_binding = json.loads(actual_binding) if isinstance(actual_binding, str) else actual_binding
        if (attachment.get('intent_id') != record['authority']['intent_id']
                or attachment.get('owner') != record['authority']['browser_owner'] or actual_binding != binding):
            raise ActuationBlocked('Scenario transition durable attachment owner changed')
        snapshot = self.registry.current_snapshot_reader()
        if (any(snapshot.get(k) != binding[k] for k in ('roundId', 'generation', 'requestId'))
                or snapshot.get('populationRevision') != record['population_revision']):
            raise ActuationBlocked('Scenario transition original population or ownership changed')
        for job in record['old_jobs']:
            if not self.resources._owns_round_fence(job['roundFence']):
                raise ActuationBlocked('Scenario transition native session or traffic owner changed')
            path = self.registry.session(job['binding']['sessionKey'])
            if (path['upf_epoch'] != job['binding']['upfEpoch']
                    or str(path['pfcp_seid']) != str(job['binding']['pfcpSeid'])):
                raise ActuationBlocked('Scenario transition exact native PDU changed')
        remaining_timeout(60)
        return snapshot

    async def old_jobs(self, request):
        selected = [(k, job) for k, job in self.resources.traffic_execution._continuous_jobs.items() if k[0] in request.session_keys]
        if len(selected) != 2 or {k[1] for k, _ in selected} != {'ul', 'dl'}:
            raise ActuationBlocked('Two existing scenario-owned directional jobs required')
        result = []
        for _, running in sorted(selected):
            await asyncio.to_thread(running._verify)
            if running.claim.data.get('state') != 'running':
                raise ActuationBlocked('Scenario transition existing native job is not running')
            # A restored producer retains its prior journal descriptor in its
            # claim. A NEW operation uses the same native job payload with its
            # own new phase grant; never rewrite the original claim identity.
            result.append(deepcopy({k:v for k,v in running.job.items() if k != 'scenarioTransition'}))
        return result

    @staticmethod
    def lease(job):
        route = job.get('serviceRoute')
        if not route:
            return None
        operation = job.get('flowOperationId', route['operation_id'])
        flow_id = ':'.join((operation, route['binding_id'], route['version'], str(job['port']), job['direction']))
        value = {**route, 'flow_operation_id': operation}
        if route.get('direction_ports'):
            value.update(flow_direction=job['direction'], flow_port=job['port'],
                flow_container=route['direction_containers'][job['direction']])
        return flow_id, value

    def guard(self, job):
        def verify(binding):
            if not self.resources._owns_round_fence(job['roundFence']):
                return False
            try:
                native = self.registry.session(binding['sessionKey'])
                if (native['upf_epoch'] != binding['upfEpoch'] or str(native['pfcp_seid']) != str(binding['pfcpSeid'])):
                    return False
                self.resources.traffic.pod(job['ue_pod'], binding['podUid'])
            except Exception:
                return False
            route = job.get('serviceRoute')
            if route:
                try:
                    actual = self.registry.for_session(self.registry.current_snapshot_reader(), binding)
                    return all(actual.get(k) == route.get(k) for k in ('binding_id','version','application_pod_uid',
                        'endpoint_revision','upf_epoch','path_revision','pfcp_seid','direction_ports','direction_containers'))
                except Exception:
                    return False
            return True
        return verify

    async def stop_jobs(self, record, jobs, claims, *, field):
        deadline = time.monotonic() + remaining_timeout(60)
        for job in jobs:
            self.check(record)
            running = self.resources.traffic_execution._continuous_jobs.get(key(job))
            expected = claims.get(job['direction'])
            if expected is None:
                if record.get('launching_field') == field and record.get('launching_direction') == job['direction']:
                    raise ActuationBlocked('Uncertain scenario launch has no recoverable native claim')
                continue  # This direction has no dispatched command in this journal.
            if running is None or str(running.claim.path) != expected:
                running = await asyncio.to_thread(NativeContinuousJob.resume_for_stop, self.resources.traffic, expected)
            if running.claim.data.get('state') != 'stopped':
                await asyncio.to_thread(running.stop, deadline=deadline)
            if running.claim.data.get('state') != 'stopped':
                raise ActuationBlocked('Native scenario job absence unverified')
            current = self.resources.traffic_execution._continuous_jobs.get(key(job))
            if current is not None and str(current.claim.path) == expected:
                self.resources.traffic_execution._continuous_jobs.pop(key(job))
            self.resources.traffic_execution._continuous_cursors.pop(key(job), None)
            lease = self.lease(job)
            if lease:
                await asyncio.to_thread(self.registry.release_flow, *lease)
                self.resources.traffic_execution._continuous_flow_leases.pop(lease[0], None)

    async def start_jobs(self, record, jobs, *, field, phase):
        claims = dict(record.get(field, {}))
        for job in jobs:
            self.check(record)
            if job['direction'] in claims:
                raise ActuationBlocked('Uncertain native launch must be recovered before another start')
            lease = self.lease(job)
            if lease:
                await asyncio.to_thread(self.registry.acquire_flow, *lease)
                self.resources.traffic_execution._continuous_flow_leases[lease[0]] = lease[1]
            self.journal.save(record['transition_id'], phase, **{field: claims}, launching_direction=job['direction'], launching_field=field)
            try:
                launch = {**job, 'scenarioTransition': ScenarioTransitionToken(self.journal, record['transition_id'], phase, record['scope'])}
                running = await asyncio.to_thread(self.resources.traffic.start_continuous, launch,
                    guard=self.guard(job), claim_directory=self.resources.traffic_execution.continuous_directory,
                    deadline=time.monotonic() + remaining_timeout(60), interval_seconds=job['duration'],
                    server_stream=self.resources.traffic_execution.continuous_server_stream_factory(job) if job.get('serviceRoute') else None)
            except BaseException:
                # The producer commits its claim before native launch. Locate
                # that exact immutable job; never dispatch the same job again.
                paths = list(Path(self.resources.traffic_execution.continuous_directory).glob('*.json'))
                if len(paths) <= 2000:
                    matches = []
                    for path in paths:
                        claim = ContinuousClaim.resume(path)
                        candidate = claim.data.get('job', {})
                        fields = ('binding','receiver_uid','endpoint','port','direction','offered_mbps','serviceRoute','flowOperationId')
                        if claim.data.get('state') != 'stopped' and all(digest(candidate.get(k)) == digest(job.get(k)) for k in fields):
                            matches.append(str(path))
                    if len(matches) == 1:
                        claims[job['direction']] = matches[0]
                self.journal.save(record['transition_id'], 'unknown', **{field: claims})
                raise
            claims[job['direction']] = str(running.claim.path)
            self.resources.traffic_execution._continuous_jobs[key(job)] = running
            self.journal.save(record['transition_id'], phase, **{field: claims}, launching_direction=None)
        return claims

    async def native_proof(self, record, jobs):
        while True:
            snapshot = self.check(record)
            proofs = []
            for job in jobs:
                running = self.resources.traffic_execution._continuous_jobs.get(key(job))
                if running is None or digest({k:v for k,v in running.job.items() if k != 'scenarioTransition'}) != digest(job):
                    raise ActuationBlocked('Scenario transition job identity changed')
                await asyncio.to_thread(running._verify)
                with running.collector.lock:
                    starts = deepcopy(running.collector.starts)
                    processes = deepcopy(running.collector.native_processes)
                    intervals = deepcopy(running.collector.intervals)
                    failure = running.collector.failure
                if failure:
                    raise ActuationBlocked('Scenario transition native stream unavailable')
                if any(intervals.get(role) and (not isinstance(intervals[role][-1].get('source_end'), (int,float))
                        or not age_fresh(time.time() - intervals[role][-1]['source_end'], NO_SKEW_WINDOW)) for role in ('client','server')):
                    raise ActuationBlocked('Scenario transition native interval is stale or future-dated')
                if (set(starts) != {'client','server'} or set(processes) != {'client','server'}
                        or starts['client'].get('cookie') != starts['server'].get('cookie')
                        or not all(intervals.get(role) and intervals[role][-1].get('source_clock_verified') for role in ('client','server'))):
                    break
                route = job.get('serviceRoute')
                actual = (self.registry.for_session(snapshot, job['binding']) if route else
                    dict(self.registry.session(job['binding']['sessionKey'], job['endpoint']),
                        endpoint=job['endpoint'], receiver_pod_uid=job['receiver_uid'], port=job['port']))
                if route and any(digest(actual.get(k)) != digest(route.get(k)) for k in ('binding_id','version','endpoint_revision','application_pod_uid',
                        'upf_epoch','path_revision','pfcp_seid','pdr_ids','far_ids')):
                    raise ActuationBlocked('Scenario transition actual native path differs')
                proofs.append(dict(job_id=running.claim.data['job_id'], cookie=starts['client']['cookie'],
                    direction=job['direction'], offered_mbps=job['offered_mbps'], processes=processes,
                    route=actual, sender=intervals['client' if job['direction']=='ul' else 'server'][-1],
                    receiver=intervals['server' if job['direction']=='ul' else 'client'][-1]))
            if len(proofs) == len(jobs):
                return dict(schema='cityverse.scenario-transition-native/v1', flow_owner='scenario',
                    installation_verified=True, path_verified=all(p['route'] is not None for p in proofs),
                    comparison_verdict='unknown', sla_verdict='unknown', population_revision=record['population_revision'],
                    session_keys=record['request']['session_keys'], directions=proofs, observed_at=time.time())
            await asyncio.sleep(min(.1, remaining_timeout(.1)))

    def resolve_locked(self, job):
        fence = job['roundFence']
        record = self.journal.for_session(fence['roundId'], fence['generation'], key(job)[0])
        if not record:
            return job
        if record['phase'] != 'applied':
            raise ActuationBlocked('Scenario transition requires native outcome recovery; traffic owner retained')
        self.check(record)
        old = next(j for j in record['old_jobs'] if j['direction'] == job['direction'])
        if digest(job['binding']) != digest(old['binding']) or job['offered_mbps'] != old['offered_mbps']:
            raise ActuationBlocked('Scenario transition cannot change the existing UE or offered demand')
        selected = [j for j in record['new_jobs'] if j['direction'] == job['direction']]
        if len(selected) != 1:
            raise ActuationBlocked('Scenario transition direction override unavailable')
        running = self.resources.traffic_execution._continuous_jobs.get(key(selected[0]))
        if (running is None or str(running.claim.path) != record['new_claims'].get(job['direction'])
                or running.claim.data.get('state') != 'running'):
            raise ActuationBlocked('Scenario restart requires explicit native claim recovery, not another launch')
        return deepcopy(selected[0])

    async def prepare_sample(self, job):
        await self.resources.traffic_execution._continuous_lock.acquire()
        try:
            job = self.resolve_locked(job)
            lease = self.lease(job)
            if lease:
                await asyncio.to_thread(self.registry.acquire_flow, *lease)
                self.resources.traffic_execution._continuous_flow_leases[lease[0]] = lease[1]
            return job, lease
        finally:
            self.resources.traffic_execution._continuous_lock.release()

    def cancellation_phase(self, snapshot, phase):
        if snapshot is None:
            return
        records=self.journal.records()
        for record in records:
            binding = record['authority']['binding']
            if (binding['roundId'], binding['generation']) == (snapshot['roundId'], snapshot['generation']):
                if record['phase'] != 'cancelled':
                    self.journal.save(record['transition_id'], phase,
                                      native_scenario_stop_verified=phase == 'cancelled')

    def begin_cancel(self, snapshot):
        self.cancellation_phase(snapshot, 'cancelling')

    def cancelled(self, snapshot):
        self.cancellation_phase(snapshot, 'cancelled')

    async def apply(self, request, before, authority):
        await self.lock()
        record = None
        try:
            prior = self.journal.read(self.journal.key(request))
            if prior:
                if digest(prior['request']) != digest(request.to_dict()) or prior['authority'] != authority.__dict__:
                    raise ActuationBlocked('Scenario transition idempotency scope changed')
                if prior['phase'] != 'applied':
                    raise ActuationBlocked('Scenario transition uncertain outcome requires recovery')
                return {'scenario_transition': await self.native_proof(prior, prior['new_jobs'])}
            old_jobs = await self.old_jobs(request)
            snapshot = self.registry.current_snapshot_reader()
            old_claims = {j['direction']: str(self.resources.traffic_execution._continuous_jobs[key(j)].claim.path) for j in old_jobs}
            before = {**before, 'population_revision': snapshot['populationRevision'], 'scenario_jobs': {
                j['direction']: dict(claim_path=old_claims[j['direction']],
                    starts=deepcopy(self.resources.traffic_execution._continuous_jobs[key(j)].collector.starts)) for j in old_jobs}}
            record, _ = self.journal.claim(request, authority, old_jobs, before)
            # Preserve the actual old process/clock/path evidence before any
            # native stop; later cross-job effects need both original proofs.
            old_native = await self.native_proof(record, old_jobs)
            record = self.journal.save(record['transition_id'], 'stopping_old', old_claims=old_claims,
                population_revision=snapshot['populationRevision'], before_native=old_native)
            await self.stop_jobs(record, old_jobs, old_claims, field='old_claims')
            self.journal.save(record['transition_id'], 'binding')
            self.check(record)
            self.registry.bind(request)
            route = self.registry.for_session(self.registry.current_snapshot_reader(), {'sessionKey': request.session_keys[0]})
            new_jobs = []
            for job in old_jobs:
                new_jobs.append({**job, 'serviceRoute': route, 'endpoint': route['address'],
                    'receiver_uid': route['application_pod_uid'], 'receiver_pod': route['receiver_pod'],
                    'port': route['direction_ports'][job['direction']],
                    'flowOperationId': job.get('flowOperationId', 'scenario:' + authority.binding['roundId'] + ':' + authority.binding['requestId'])})
            record = self.journal.save(record['transition_id'], 'starting_new', new_jobs=new_jobs)
            claims = await self.start_jobs(record, new_jobs, field='new_claims', phase='starting_new')
            record = self.journal.save(record['transition_id'], 'verifying_new', new_claims=claims)
            proof = await self.native_proof(record, new_jobs)
            if {p['cookie'] for p in proof['directions']} & {v.get('cookie') for j in old_jobs
                    for v in before.get('scenario_jobs', {}).get(j['direction'], {}).get('starts', {}).values()}:
                raise ActuationBlocked('Scenario transition did not establish new native flow cookies')
            self.journal.save(record['transition_id'], 'applied', receipt=proof)
            return {'scenario_transition': proof}
        except BaseException:
            if record:
                current = self.journal.read(record['transition_id'])
                if current['phase'] != 'applied':
                    self.journal.save(record['transition_id'], 'unknown', failed_phase=current['phase'])
            raise
        finally:
            self.resources.traffic_execution._continuous_lock.release()

    async def readback(self, request, record):
        await self.lock()
        try:
            if record['phase'] != 'applied':
                return dict(installation_verified=False, path_verified=False, recovery_required=record['phase'] != 'restored', phase=record['phase'])
            return await self.native_proof(record, record['new_jobs'])
        finally:
            self.resources.traffic_execution._continuous_lock.release()

    async def restore(self, request, before):
        await self.lock()
        try:
            record = self.journal.read(self.journal.key(request))
            if not record:
                raise ActuationBlocked('Scenario transition recovery journal unavailable')
            if record['request']['owner_id'] != request.owner_id or record['request']['operation_id'] != request.operation_id:
                raise ActuationBlocked('Scenario transition recovery ownership changed')
            if record['phase'] == 'restored':
                return record['restoration']
            self.check(record)
            self.journal.save(record['transition_id'], 'stopping_new')
            await self.stop_jobs(record, record['new_jobs'], record['new_claims'], field='new_claims')
            if record.get('restoration_claims'):
                await self.stop_jobs(record, record['restoration_jobs'], record['restoration_claims'], field='restoration_claims')
            # Reconcile any interrupted old stop using its original exact claim.
            await self.stop_jobs(record, record['old_jobs'], record['old_claims'], field='old_claims')
            current = self.registry.read(request.target_id)
            if (current is not None and digest(current) != digest(record['before'].get('binding'))
                    and current.get('operation_id') != request.operation_id + ':restore'):
                self.registry.restore_binding(request, before)
            jobs = deepcopy(record['old_jobs'])
            for job in jobs:
                if job.get('serviceRoute'):
                    job['serviceRoute'] = self.registry.for_session(self.registry.current_snapshot_reader(), job['binding'])
            record = self.journal.save(record['transition_id'], 'starting_baseline', restoration_jobs=jobs, restoration_claims={})
            claims = await self.start_jobs(record, jobs, field='restoration_claims', phase='starting_baseline')
            record = self.journal.save(record['transition_id'], 'verifying_baseline', restoration_claims=claims)
            proof = await self.native_proof(record, jobs)
            restoration = dict(restored=True, source='scenario-owned-native-flow-restoration/v1', native=proof,
                flow_owner='scenario', comparison_verdict='unknown')
            self.journal.save(record['transition_id'], 'restored', restoration=restoration)
            return restoration
        except BaseException:
            if 'record' in locals() and record:
                self.journal.save(record['transition_id'], 'unknown')
            raise
        finally:
            self.resources.traffic_execution._continuous_lock.release()

    async def restoration_state(self, record):
        await self.lock()
        try:
            proof = await self.native_proof(record, record['restoration_jobs'])
            return dict(restored=True, source='scenario-owned-native-flow-restoration-read/v1', native=proof)
        except (ActuationBlocked, KeyError):
            return dict(restored=False, recovery_required=True)
        finally:
            self.resources.traffic_execution._continuous_lock.release()

    def recovery_authorized(self, request, record):
        try:
            if (digest(record['request']) != digest(request.to_dict())
                    or record['authority']['intent_id'] != request.owner_id
                    or record['authority']['operation_id'] != request.operation_id
                    or record['scope'] != digest([record['authority']['binding'], list(request.session_keys)])
                    or record['phase'] not in {'unknown','applied','stopping_old','binding','starting_new','verifying_new',
                        'stopping_new','starting_baseline','verifying_baseline','restored'}):
                return False
            if not self.journal.owns_slot(record['scope'],record['transition_id']):
                return False
            self.check(record)
            field = record.get('launching_field')
            if field and record.get('launching_direction') and record['launching_direction'] not in record.get(field, {}):
                return False  # Unknown write has no independent recoverable claim.
            current = self.registry.read(request.target_id)
            if current and digest(current) != digest(record['before'].get('binding')):
                expected_version = str(int(record['request']['expected_version']) + 1) if record['request']['expected_version'] != 'absent' else '1'
                if current['operation_id'] == request.operation_id + ':restore':
                    expected_version = str(int(expected_version) + 1)
                if (current['owner_id'] != request.owner_id or current['operation_id'] not in
                        {request.operation_id, request.operation_id + ':restore'} or current['version'] != expected_version):
                    return False
                endpoint = self.registry.endpoint(current['application_instance_id'])
                if any(endpoint.get(k) != current.get(v) for k,v in (('pod_uid','application_pod_uid'),
                        ('endpoint_revision','endpoint_revision'),('address','address'))):
                    return False
            directory = Path(self.resources.traffic_execution.continuous_directory).resolve()
            for job_field, claim_field in (('old_jobs','old_claims'),('new_jobs','new_claims'),('restoration_jobs','restoration_claims')):
                for direction, raw in record.get(claim_field, {}).items():
                    path = Path(raw)
                    if path.is_symlink() or not path.resolve().is_relative_to(directory):
                        return False
                    claim = ContinuousClaim.resume(path)
                    jobs = [j for j in record.get(job_field, ()) if j['direction'] == direction]
                    stored = claim.data.get('job',{})
                    if len(jobs) != 1 or not claim_matches(stored, jobs[0]):
                        return False
                    lease = self.lease(jobs[0])
                    if lease:
                        row=self.registry.journal.flow_lease(lease[0])
                        if claim.data.get('state') != 'stopped' and (row is None or digest(row) != digest(lease[1])):
                            return False
                        if row is not None and digest(row) != digest(lease[1]):
                            return False
            return bool(record['old_claims'])
        except Exception:
            return False
