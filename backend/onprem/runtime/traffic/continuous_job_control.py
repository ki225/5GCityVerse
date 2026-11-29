"""Admit and control the owned continuous traffic job."""
from __future__ import annotations
from backend.onprem.domain.city.profiles import DIRECTIONAL_RECEIVER_INTERVAL_SECONDS
from backend.onprem.runtime.scenarios.engine import bounded_workers
from backend.onprem.core.errors import RoundRuntimeBlocked
from copy import deepcopy
import asyncio
import math
import time


class _ContinuousJobControlMixin:
    def configure_continuous(self, directory, *, server_stream_factory=None):
        """Private composition hook; provisioned listeners must supply native reads."""
        if not directory or (server_stream_factory is not None and not callable(server_stream_factory)):
            raise ValueError('Continuous ownership directory and trusted stream factory required')
        self.continuous_directory = str(directory)
        self.continuous_server_stream_factory = server_stream_factory

    async def _ensure_continuous_job(self, job, *, guard, opening_observation_seconds=None, on_launched=None):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        key = (job['binding'].get('sessionKey') or job['binding']['sessionId'], job['direction'])
        # Registry mutation is short. A reservation survives an unknown launch;
        # only exact owned stop/recovery may retire it.
        async with self._continuous_lock:
            locks = self._continuous_job_locks
            lock = locks.setdefault(key, asyncio.Lock())
        async with lock:
            remaining_timeout(15)
            if callable(self.hooks.request_cancel_check()):
                self.hooks.request_cancel_check()()
            transition = self.hooks.flow_transitions()
            async with self._continuous_lock:
                if transition is not None:
                    job = transition.resolve_locked(job)
                self._assert_demand_traffic_open(job, require_reader=True)
                running = self._continuous_jobs.get(key)
                fields = ('binding', 'receiver_uid', 'endpoint', 'port', 'direction', 'offered_mbps', 'serviceRoute', 'roundFence')
                if running is not None:
                    if any(running.job.get(k) != job.get(k) for k in fields):
                        raise RoundRuntimeBlocked('Continuous flow identity or offered demand changed; owner retained')
                    return running
                # A route read carries fresh observation clocks. Those clocks
                # must never make an already-owned native job look like a new
                # launch after process restart.
                read_hook = getattr(self.hooks, 'round_reader', None)
                reader = read_hook() if callable(read_hook) else None
                current = reader() if callable(reader) else {}
                if current.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1':
                    for claim in self._city_claim_records(current):
                        old = claim.data['identity']
                        if (old.get('session_key') == key[0] and old.get('direction') == key[1]
                                and claim.data.get('state') != 'stopped'):
                            raise RoundRuntimeBlocked('Existing durable workload requires readback; native relaunch forbidden')
                reservations = self._continuous_reservations
                if key in reservations or self._continuous_stopping:
                    raise RoundRuntimeBlocked('Continuous launch outcome unknown; owner retained')
                listener = (job['receiver_uid'], job['endpoint'], job['port'])
                for other in [r.job for r in self._continuous_jobs.values()] + list(reservations.values()):
                    if (other['receiver_uid'], other['endpoint'], other['port']) == listener:
                        raise RoundRuntimeBlocked('Continuous directions require commissioned distinct listeners or native bidir')
                reservations[key] = deepcopy(job)
            try:
                factory = self.continuous_server_stream_factory
                server_stream = factory(job) if callable(factory) else None
                from backend.onprem.runtime.scenarios.engine import drain_task
                async def launch_owned():
                    def start():
                        claim = self._claim_city_launch(job)
                        try:
                            # The durable in-flight row owns the entire gap to
                            # transport entry. Drain cannot complete across it.
                            self._assert_demand_traffic_open(job,require_reader=True)
                        except BaseException:
                            if claim is not None:
                                claim[0].finish_city_native_dispatch(claim[1],'no-dispatch-'+claim[1])
                            raise
                        authority_budget = 15
                        launch_options = {}
                        if opening_observation_seconds is not None:
                            authority_budget += opening_observation_seconds
                            launch_options['transport_timeout'] = 15
                        # Commissioned listeners run independently, so both
                        # processes must report at the same interval.
                        interval = (DIRECTIONAL_RECEIVER_INTERVAL_SECONDS if job.get('serviceRoute')
                                    else min(30, job['duration'] + 1))
                        running = self.traffic.start_continuous(job, guard=guard,
                            claim_directory=self.continuous_directory,
                            deadline=time.monotonic()+remaining_timeout(authority_budget),
                            interval_seconds=interval, server_stream=server_stream, **launch_options)
                        return claim, running
                    claim, running = await asyncio.to_thread(start)
                    recording_error = None
                    if on_launched is not None:
                        # The launch is sent; its owner is recorded before the process readback below.
                        # A failed recording never skips the readback or the registration: the job is
                        # real and stays owned. The recording error is raised once both are done.
                        try:
                            await on_launched(running)
                        except Exception as error:
                            recording_error = error
                    await asyncio.to_thread(self._finish_city_launch, claim, running)
                    async with self._continuous_lock:
                        self._continuous_jobs[key] = running
                        reservations.pop(key, None)
                    if recording_error is not None:
                        raise recording_error
                    return running
                return await drain_task(asyncio.create_task(launch_owned()))
            except BaseException:
                # Do not retry a launch whose process outcome is not established.
                raise

    def _continuous_report(self, job, running, *, cutoff=None, not_before=None, commit=True):
        key = (job['binding'].get('sessionKey') or job['binding']['sessionId'], job['direction'])
        result = None
        with running.collector.lock:
            if running.collector.failure:
                raise RoundRuntimeBlocked('Continuous native stream unavailable; owner retained')
            if getattr(running.collector,'pending_reads',None):
                return None
            rx_role = 'server' if job['direction'] == 'ul' else 'client'
            tx_role = 'client' if rx_role == 'server' else 'server'
            after = self._continuous_cursors.get(key, -1)
            receivers = [r for r in running.collector.intervals[rx_role] if r['source_end'] > after
                        and (cutoff is None or r.get('source_end_upper', r['source_end']) <= cutoff)
                        and (not_before is None or r.get('source_start_lower', r['source_start']) >= not_before)]
            senders = [r for r in running.collector.intervals[tx_role]
                       if (cutoff is None or r.get('source_end_upper', r['source_end']) <= cutoff)
                       and (not_before is None or r.get('source_start_lower', r['source_start']) >= not_before)]
            if receivers and senders:
                receiver = deepcopy(receivers[-1])
                # Match sequence interval without rewriting either endpoint's clock.
                matches = [s for s in senders if abs(s['relative_start'] - receiver['relative_start']) <= .1
                           and abs(s['relative_end'] - receiver['relative_end']) <= .1]
                if len(matches) == 1:
                    sender = deepcopy(matches[0])
                    if not receiver['source_clock_verified'] or not sender['source_clock_verified']:
                        raise RoundRuntimeBlocked('Continuous actual accounting clock is not verified; owner retained')
                    if commit:
                        self._continuous_cursors[key] = receiver['source_end']
                    result = {'binding': job['binding'], 'receiverPodUid': job['receiver_uid'],
                        'endpoint': job['endpoint'], 'port': job['port'], 'direction': job['direction'],
                        'startedAt': receiver['source_start'], 'finishedAt': receiver['source_end'],
                        'durationSeconds': job['duration'], 'offeredTargetMbps': job['offered_mbps'],
                        'receivedMbps': receiver['bits_per_second']/1_000_000,
                        'offeredObservedMbps': sender['bits_per_second']/1_000_000,
                        'receivedBytes': receiver['bytes'], 'packets': receiver['packets'],
                        'lostPackets': receiver['lost_packets'], 'source': 'native-iperf3-receiver',
                        'flow_id': receiver['cookie']+':'+job['direction'],
                        'nativeJobId': receiver['job_id'], 'continuous': True,
                        'receiverInterval': receiver, 'senderInterval': sender,
                        'nativeProcesses': deepcopy(running.collector.native_processes),
                        'nativeToolEvidence': deepcopy(running.probes),
                        **({'serviceRoute': job['serviceRoute']} if job.get('serviceRoute') else {})}
        return result

    async def _continuous_workers(self, values, operation, *, check_budget=True):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        def before_each():
            if check_budget:
                remaining_timeout(15)
            if callable(self.hooks.request_cancel_check()):
                self.hooks.request_cancel_check()()
        return await bounded_workers(values, operation, concurrency=self.concurrency,
                                     before_each=before_each)

    async def capture_continuous_windows(self, jobs, *, not_before, deadline, expected_handles=None,
                                         with_routes=False, city_observer=None):
        """Capture whole native intervals once, then close their exact cohort."""
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope, remaining_timeout
        # One 15s queue allowance precedes the controller's separate 15s native
        # capture scope. No source timestamp or coherent proof is extended.
        seconds = 15+max((job['duration']+10 for job in jobs), default=15)
        if jobs and all(job.get('roundFence',{}).get('schemaVersion') == 'cityverse.city-scenario-runtime/v1'
                        for job in jobs):
            budget = self.hooks.city_observation_budget
            observation = budget() if callable(budget) else None
            if type(observation) not in (int,float) or not math.isfinite(observation) or observation <= 0:
                raise RoundRuntimeBlocked('Formal city observation budget unavailable')
            # The stream window and complete native city closure are distinct
            # phases. The explicit caller deadline remains the outer bound.
            seconds += observation
        local = NativeDeadline.at(time.time()+seconds)
        with deadline_scope(deadline), deadline_scope(local):
            lock = self._continuous_capture_lock
            timeout = remaining_timeout(15)
            await asyncio.wait_for(self._continuous_lock.acquire(), timeout)
            try:
                remaining_timeout(15)
                if self.hooks.campaign_pause() is not None or self._continuous_stopping:
                    raise RoundRuntimeBlocked('Continuous capture admission owner changed')
                self._nf_campaign_samples = self._nf_campaign_samples+1
            finally:
                self._continuous_lock.release()
            try:
                timeout = remaining_timeout(15)
                await asyncio.wait_for(lock.acquire(), timeout)
                try:
                    return await self._capture_continuous_windows(jobs, not_before=not_before, deadline=deadline,
                        expected_handles=expected_handles, **({'with_routes': True} if with_routes else {}),
                        **({'city_observer': city_observer} if city_observer is not None else {}))
                finally:
                    lock.release()
            finally:
                self._nf_campaign_samples -= 1

    async def stop_continuous(self, *, deadline, snapshot=None):
        from backend.onprem.runtime.scenarios.engine import drain_task
        return await drain_task(asyncio.create_task(
            self._stop_continuous_serial(deadline=deadline, snapshot=snapshot)))

import json
import threading
import uuid
import hashlib
import os
import weakref
from pathlib import Path
from backend.onprem.domain.intents.policy_errors import PolicyBlocked
from backend.onprem.runtime.traffic.interval_evidence import SCHEMA


_claim_locks = weakref.WeakValueDictionary()


_claim_locks_guard = threading.Lock()


def _shared_claim_lock(path):
    key=str(path.resolve())
    with _claim_locks_guard:
        lock=_claim_locks.get(key)
        if lock is None:
            lock=threading.Lock();_claim_locks[key]=lock
        return lock


class ContinuousClaim:
    """Exclusive persistent claim; transport loss must retain remote ownership."""
    def __init__(self, directory, identity, *, job_id=None):
        # A deterministic scope claim prevents a retry/restart duplicating a
        # remote job after the API/exec transport returned an unknown outcome.
        scope = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
        self.path = Path(directory) / (scope + '.json')
        self.lock = _shared_claim_lock(self.path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.data = {'schema': SCHEMA, 'job_id': job_id or uuid.uuid4().hex, 'state': 'reserved',
                     'identity': deepcopy(identity), 'processes': {}}
        with self.lock:
            with self.path.open('x', encoding='utf-8') as stream:
                json.dump(self.data, stream)
                stream.flush()
                os.fsync(stream.fileno())

    def update(self, state, *, processes=None):
        with self.lock:
            latest=self._latest()
            # Native receipt publication preserves the state read under this
            # same cross-instance lock, never a caller's earlier cached state.
            if state is None:
                state = latest['state']
            if latest['state']=='stopped':
                if processes and any(latest.get('processes',{}).get(role)!=value for role,value in processes.items()):
                    raise PolicyBlocked('Late native receipt contradicts stopped ownership')
                self.data=latest
                return
            if latest['state']=='unknown' and state in ('starting','running'):state='unknown'
            latest['state'] = state
            if processes is not None:
                known=latest.setdefault('processes',{})
                if any(role in known and known[role]!=value for role,value in processes.items()):
                    raise PolicyBlocked('Native process receipt identity changed')
                known.update(deepcopy(processes))
            self.data=latest
            self._persist()

    def _latest(self):
        latest=json.loads(self.path.read_text(encoding='utf-8'))
        if (latest.get('job_id')!=self.data.get('job_id') or latest.get('identity')!=self.data.get('identity')):
            raise PolicyBlocked('Continuous claim owner changed')
        for key in ('job','dispatch','manager'):
            if key not in latest and key in self.data:latest[key]=deepcopy(self.data[key])
        return latest

    def _persist(self):
        temporary = self.path.with_suffix('.tmp')
        with temporary.open('w', encoding='utf-8') as stream:
            json.dump(self.data, stream, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(self.path)
        if os.name!='nt':
            descriptor = os.open(self.path.parent, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
            try: os.fsync(descriptor)
            finally: os.close(descriptor)

    def mark_dispatched(self, role):
        with self.lock:
            self.data=self._latest()
            dispatch = self.data.get('dispatch')
            if (self.data.get('state')!='starting' or role not in {'client','server'} or not isinstance(dispatch,dict)
                    or dispatch.get('schema')!='cityverse.continuous-dispatch/v1'
                    or dispatch.get('roles',{}).get(role) is not False):
                raise PolicyBlocked('Continuous role dispatch authority unavailable')
            dispatch['roles'][role] = True
            self._persist()  # This durable fence must precede Popen.

    @classmethod
    def resume(cls, path):
        value = cls.__new__(cls)
        value.path = Path(path)
        value.lock = _shared_claim_lock(value.path)
        # Windows readers without delete-sharing block an atomic replace.
        # Join the same claim mutex; never turn a local read race into a remote
        # restart, or retry an uncertain native dispatch.
        with value.lock:
            value.data = json.loads(value.path.read_text(encoding='utf-8'))
        if value.data.get('schema') != SCHEMA:
            raise PolicyBlocked('Unknown continuous ownership claim')
        # Resuming a claim grants read/cancel ownership only, never another start.
        return value


def recover_legacy_preclient_dispatch(claim, snapshot, claims):
    """Recognize only the old constructor's post-server scoped-command timeout.

    A committed claim excludes capability probes (which precede its creation).
    Its only scoped command before returning is the server readiness check,
    which precedes client Popen. All peer constructors must have both native
    receipts and be stopped, excluding another worker as the timeout source.
    Unknown launches outside this narrow persisted witness remain blocked.
    """
    data=claim.data;job=data.get('job',{});fence=data.get('identity',{}).get('round_fence',{})
    if (data.get('dispatch') is not None or data.get('state')!='unknown'
            or job.get('serviceRoute') or set(data.get('processes',{}))!={'server'}
            or not snapshot or snapshot.get('stage')!='cleaning'
            or fence.get('roundId')!=snapshot.get('roundId') or fence.get('generation')!=snapshot.get('generation')
            or fence.get('populationRevision')!=snapshot.get('populationRevision',0)):
        return False
    scoped=[c for c in claims if c.data.get('identity',{}).get('round_fence',{}).get('roundId')==snapshot['roundId']
            and c.data.get('identity',{}).get('round_fence',{}).get('generation')==snapshot['generation']]
    if (len(scoped)<2 or sum(c.data.get('state')!='stopped' for c in scoped)!=1
            or any(c.path!=claim.path and set(c.data.get('processes',{}))!={'client','server'} for c in scoped)):
        return False
    failed=[a for a in snapshot.get('actions',[]) if a.get('kind')=='traffic_window' and a.get('failureDiagnostics')]
    if not failed:return False
    action=failed[-1];diagnostics=action['failureDiagnostics'];jobs=action.get('jobs',[])
    if (not diagnostics or any(d.get('phase')!='continuous_prepare' or d.get('reasonCode')!='traffic.command_timeout'
            or d.get('receiverWindow',{}).get('commandStage')!='scoped_command'
            or d.get('receiverWindow',{}).get('timedOut') is not True for d in diagnostics)):
        return False
    fields=('binding','receiver_uid','endpoint','port','direction','ue_pod','receiver_pod','offered_mbps')
    if (len(jobs)!=len(scoped) or len(diagnostics)!=len(jobs)
            or {(d.get('direction'),d.get('port')) for d in diagnostics}!={(j.get('direction'),j.get('port')) for j in jobs}
            or any(sum(all(row.get(k)==c.data.get('job',{}).get(k) for k in fields) for row in jobs)!=1 for c in scoped)
            or sum(all(row.get(k)==job.get(k) for k in fields) for row in jobs)!=1):
        return False
    # Persist only dispatch provenance, never a successful stop or new PID.
    with claim.lock:
        data=claim._latest()
        if data.get('dispatch') is not None or data.get('state')!='unknown' or set(data.get('processes',{}))!={'server'}:
            return False
        claim.data=data
        data['dispatch']={'schema':'cityverse.continuous-dispatch/v1','roles':{'server':True,'client':False},
                          'legacyWitness':{'reason':'pre_client_readiness_command_timeout','actionId':action['id']}}
        claim._persist()
    return True
