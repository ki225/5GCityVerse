"""Compile and execute the reserved workload for an owned native traffic round."""
from __future__ import annotations
from dataclasses import dataclass
from typing import Callable


@dataclass(frozen=True)
class TrafficExecutionHooks:
    """Round-owned ports. Reader getters retain the current wired provider."""
    round_fence: Callable
    round_fence_matches: Callable
    owns_round_fence: Callable
    guard_reason: Callable
    guard_clock_readback: Callable
    closing_cache_refresh_eligible: Callable
    closing_native_status: Callable
    closing_round_owner: Callable
    continuous_native_status: Callable
    status: Callable
    round_reader: Callable
    service_routes: Callable
    request_cancel_check: Callable
    flow_transitions: Callable
    population_reader: Callable
    campaign_sample: Callable
    campaign_pause: Callable
    native_dispatch_authority: Callable | None = None
    city_observation_budget: Callable | None = None

from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, seconds
from backend.onprem.domain.city.profiles import DIRECTIONAL_RECEIVER_INTERVAL_SECONDS
from backend.onprem.domain.evidence.identity import cohort_fingerprint
from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS, V2, session_identity, session_rows
from backend.onprem.domain.evidence.measurements import fresh, validate_window
from backend.onprem.core.errors import RoundRuntimeBlocked
from backend.onprem.runtime.clients.errors import native_window_reason
from contextvars import ContextVar
from copy import deepcopy
import asyncio
import json
import logging
import math
import time
import hashlib
from backend.onprem.runtime.traffic.continuous_job_control import _ContinuousJobControlMixin
from backend.onprem.runtime.traffic.city_traffic_drain import _CityTrafficDrainMixin




_continuous_sample_refresh=ContextVar('continuous_sample_refresh',default=None)


_continuous_prepare=ContextVar('continuous_prepare',default=False)


class NativeTrafficExecution(
    _ContinuousJobControlMixin,
    _CityTrafficDrainMixin,
):
    def __init__(self, controller, traffic, *, concurrency, hooks: TrafficExecutionHooks):
        self.controller, self.traffic = controller, traffic
        self.concurrency, self.hooks = concurrency, hooks
        self.continuous_directory = None
        self.continuous_server_stream_factory = None
        self._continuous_jobs = {}
        self._continuous_cursors = {}
        self._continuous_flow_leases = {}
        self._continuous_job_locks = {}
        self._continuous_reservations = {}
        self._continuous_lock = asyncio.Lock()
        self._continuous_capture_lock = asyncio.Lock()
        self._continuous_stopping = False
        self._continuous_capture_diagnostic = {}
        self._nf_campaign_samples = 0


    async def sample(self, job, *, closing_capture=None):
        return await self.hooks.campaign_sample(job, closing_capture)

    def _city_authority(self, snapshot):
        if snapshot.get('allocationMode') != 'continuous':
            return None
        getter = getattr(self.hooks,'native_dispatch_authority',None)
        authority = getter() if callable(getter) else None
        if authority is None:
            raise RoundRuntimeBlocked('Continuous native dispatch authority is unavailable')
        return authority

    @staticmethod
    def _city_command_id(job):
        identity = {key:job.get(key) for key in ('binding','direction','port','receiver_uid','endpoint','serviceRoute','flowOperationId')}
        fence = job.get('roundFence') or {}
        identity['roundFence'] = {key:fence.get(key) for key in ('roundId','generation')}
        return 'city-traffic-' + hashlib.sha256(json.dumps(identity,sort_keys=True,allow_nan=False).encode()).hexdigest()[:48]

    def _claim_city_launch(self, job):
        reader = getattr(self.hooks,'round_reader',lambda:None)()
        snapshot = reader() if callable(reader) else {}
        authority = self._city_authority(snapshot)
        if authority is None:
            return None
        self._assert_demand_traffic_open(job, require_reader=True)
        command_id = self._city_command_id(job)
        claimed = authority.claim_city_native_dispatch(snapshot['roundId'],snapshot['allocationId'],
            snapshot['demandId'],snapshot['generation'],command_id,'traffic_launch',snapshot['sequence'],
            **({'traffic_members':job.get('ownedTrafficMembers')}
               if snapshot.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1' else {}))
        if not claimed['dispatch_permitted']:
            raise RoundRuntimeBlocked('Native traffic launch already claimed; exact readback required')
        return authority, command_id

    def _finish_city_launch(self, claim, running):
        if claim is None:
            return
        roles = {'client'} if running.job.get('serviceRoute') else {'client','server'}
        # Process identities are emitted by the remote wrapper, not inferred
        # from local kubectl transport completion or a running journal label.
        deadline = time.monotonic()+2
        while time.monotonic() < deadline:
            with running.collector.lock:
                processes = deepcopy(running.collector.native_processes)
            if roles <= set(processes):
                break
            time.sleep(.01)
        if running.claim.data.get('state') != 'running' or not roles <= set(processes):
            raise RoundRuntimeBlocked('Native producer process readback unavailable; dispatch retained')
        if running.claim.data.get('manager') is not None:
            running.confirm_managed(absent=False, deadline=time.monotonic()+5)
        else:
            for role in roles:
                self._read_city_process(running.job,role,processes[role],absent=False)
        running.claim.update('running', processes=processes)
        proof = hashlib.sha256(json.dumps({'job_id':running.claim.data['job_id'],'processes':processes},sort_keys=True).encode()).hexdigest()
        claim[0].finish_city_native_dispatch(claim[1],'native-process-'+proof)

    def _read_city_process(self, job, role, native, *, absent):
        pid, start, boot = native.get('pid'), native.get('starttime'), native.get('boot_id')
        if not str(pid).isdigit() or not str(start).isdigit() or not isinstance(boot,str) or not boot:
            raise RoundRuntimeBlocked('Exact native PID/starttime/boot identity required')
        pod = job['ue_pod'] if role == 'client' else job['receiver_pod']
        uid = job['binding']['podUid'] if role == 'client' else job['receiver_uid']
        self.traffic.pod(pod,uid)
        script = ('set -euo pipefail; test "$(cat /proc/sys/kernel/random/boot_id)" = "$3"; '
                  'if test -r "/proc/$1/stat"; then value=$(cat "/proc/$1/stat"); value=${value##*) }; '
                  'set -- $value; actual=${20}; ' +
                  ('test "$actual" != "' + str(start) + '"; ' if absent else 'test "$actual" = "' + str(start) + '"; ') +
                  ('else :; fi; ' if absent else 'else exit 1; fi; ') + 'printf CITY_PROCESS_VERIFIED')
        result = self.traffic._run(['exec',pod,'-c','traffic','--','bash','-c',script,'cityverse',str(pid),str(start),boot],timeout=5)
        if result.strip() != 'CITY_PROCESS_VERIFIED':
            raise RoundRuntimeBlocked('Native process identity readback is unavailable')

    def _assert_demand_traffic_open(self, job, *, require_reader=False):
        """Read the durable drain fence before any new traffic-side lease/write."""
        reader = getattr(self.hooks, 'round_reader', lambda: None)()
        if not callable(reader):
            if require_reader and job.get('roundFence') is not None:
                raise RoundRuntimeBlocked('Continuous round ownership reader is unavailable')
            return
        current = reader()
        if not isinstance(current, dict):
            raise RoundRuntimeBlocked('Continuous round ownership reader is unavailable')
        if current.get('allocationMode') == 'continuous' or any(
                field in current for field in ('allocationId', 'demandId')):
            from backend.onprem.domain.scenarios.lifecycle import continuous_drain_marker
            fence = job.get('roundFence') or {}
            if (current.get('allocationMode') != 'continuous'
                    or current.get('roundId') != fence.get('roundId')
                    or current.get('generation') != fence.get('generation')
                    or continuous_drain_marker(current) is not None):
                raise RoundRuntimeBlocked('Continuous demand traffic is draining or ownership changed')

    async def _sample_without_nf_campaign(self, job, *, closing_capture=None):
        # A stopped demand must not acquire a new route lease while the later
        # producer gate rejects its launch. The producer gate reads again.
        self._assert_demand_traffic_open(job, require_reader=self.continuous_directory is not None)
        reader = self.hooks.round_reader()
        snapshot = reader() if callable(reader) else {}
        if snapshot.get('allocationMode') == 'continuous' and self.continuous_directory is None:
            raise RoundRuntimeBlocked('Continuous city demand requires durable streaming producer ownership')
        transition = self.hooks.flow_transitions()
        transition_lease = None
        if transition is not None:
            job, transition_lease = await transition.prepare_sample(job)
        fence = job.get("roundFence")
        if not self.hooks.owns_round_fence(fence):
            raise RoundRuntimeBlocked("Traffic job no longer owns the immutable round lease")
        route = job.get('serviceRoute')
        args = {key: value for key, value in job.items() if key not in {"roundFence", "serviceRoute", "flowOperationId"}}
        flow_id = None
        if transition_lease:
            flow_id, lease_route = transition_lease
        elif route:
            flow_operation = job.get('flowOperationId', route['operation_id'])
            flow_id = ':'.join((flow_operation, route['binding_id'], route['version'], str(job['port']), job['direction']))
            lease_route = {**route, 'flow_operation_id': flow_operation}
            if route.get('direction_ports'):
                lease_route.update(flow_direction=job['direction'], flow_port=job['port'],
                    flow_container=route['direction_containers'][job['direction']])
            await asyncio.to_thread(self.hooks.service_routes().acquire_flow, flow_id, lease_route)
        loop = asyncio.get_running_loop()
        shared = {} if closing_capture is None else closing_capture
        def guard(binding, *, closing=False):
            reader = self.hooks.population_reader()
            population = reader() if callable(reader) else None
            status = population if population is not None else self.hooks.status()
            readback = {}
            guard.last_reason = self.hooks.guard_reason(binding,fence,status=status,readback=readback)
            guard.last_readback = (readback if 'checkedAt' in readback else
                dict(self.hooks.guard_clock_readback(status,time.time()),**readback))
            decision_status = status
            attempt=_continuous_sample_refresh.get()
            ordinary=not closing and attempt is not None and (not attempt['attempted'] or 'value' in attempt)
            if (closing or ordinary) and guard.last_reason == 'source_not_fresh':
                if ordinary:attempt['attempted']=True
                if self.hooks.closing_cache_refresh_eligible(status,binding,fence):
                    guard.last_readback['refreshAttempted'] = True
                    try:
                        if ordinary and 'value' in attempt:fresh_status=attempt['value']
                        else:
                            capture=(self.hooks.continuous_native_status(binding,fence) if ordinary else
                                self.hooks.closing_native_status(binding,fence,shared))
                            fresh_status = asyncio.run_coroutine_threadsafe(capture, loop).result()
                            if ordinary:attempt['value']=fresh_status
                        native = {}
                        guard.last_reason = self.hooks.guard_reason(binding,fence,status=fresh_status,readback=native)
                        native = native or self.hooks.guard_clock_readback(fresh_status,time.time())
                        guard.last_readback['finalDecisionAt'] = native['checkedAt']
                        guard.last_readback['nativeClockValue'] = native['cachedClockValue']
                        guard.last_readback['nativeAge'] = native['cachedAge']
                        decision_status = fresh_status
                        guard.last_readback['refreshResult'] = guard.last_reason
                    except Exception:
                        guard.last_reason = 'native_read_unavailable'
                        guard.last_readback['refreshResult'] = 'native_read_unavailable'
                        guard.last_readback['finalDecisionAt'] = time.time()
                else:
                    guard.last_readback['refreshResult'] = 'ineligible'
                if ordinary:
                    # Keep the initial cache rejection separate from the native verdict.
                    logging.getLogger(__name__).warning('traffic.native_cache_refresh %s',json.dumps({
                        'initialGuardReason':'source_not_fresh','refreshAttempted':guard.last_readback['refreshAttempted'],
                        'finalGuardReason':guard.last_reason,'checkedAt':guard.last_readback['checkedAt'],
                        'finalDecisionAt':guard.last_readback['finalDecisionAt']},sort_keys=True,allow_nan=False))

            if guard.last_reason != 'verified':
                return False
            if route:
                try:
                    current = self.hooks.service_routes().for_session(self.hooks.round_reader()(), binding)
                    matched = all(current.get(k) == route.get(k) for k in ('binding_id', 'version', 'endpoint_revision',
                        'application_pod_uid', 'upf_epoch', 'path_revision', 'pfcp_seid'))
                    if not matched:
                        guard.last_reason = 'route_changed'
                        return False
                except Exception:
                    guard.last_reason = 'route_unavailable'
                    return False
            if closing or ordinary:
                final = time.time()
                guard.last_readback['finalDecisionAt'] = final
                if guard.last_readback['refreshAttempted']:
                    guard.last_readback['nativeAge'] = self.hooks.guard_clock_readback(decision_status,final)['cachedAge']
                if not fresh(decision_status.get('observedAt'),now=final):
                    guard.last_reason = 'source_not_fresh'
                    guard.last_readback['refreshResult'] = 'source_not_fresh' if guard.last_readback['refreshAttempted'] else 'not_requested'
                    return False
            return True
        guard.closing = lambda binding: guard(binding, closing=True)
        # Drain a running sample/read before cancellation can release ownership.
        if self.continuous_directory is not None:
            worker = asyncio.create_task(self._sample_continuous(job, guard=guard))
            if flow_id:
                self._continuous_flow_leases[flow_id] = lease_route
        else:
            worker = asyncio.create_task(asyncio.to_thread(self.traffic.sample, **args, guard=guard,
                **({'allow_zero': True} if (self.hooks.round_reader()() or {}).get('strategy') == 'none' else {}),
                **({'service_route': route} if route else {})))
        try:
            result = await asyncio.shield(worker)
        except asyncio.CancelledError:
            try:
                await worker
            finally:
                raise
        if flow_id and self.continuous_directory is None:
            await asyncio.to_thread(self.hooks.service_routes().release_flow, flow_id, lease_route)
        return result

    async def _sample_continuous(self, job, *, guard):
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        token=_continuous_sample_refresh.set({'attempted':False})
        try:
            with deadline_scope(NativeDeadline.at(time.time()+job['duration']+10,clock=time.time)):
                return await self._sample_continuous_window(job,guard=guard)
        finally:_continuous_sample_refresh.reset(token)

    async def _sample_continuous_window(self, job, *, guard):
        running = await self._ensure_continuous_job(job, guard=guard)
        if _continuous_prepare.get():
            return running
        key = (job['binding'].get('sessionKey') or job['binding']['sessionId'], job['direction'])
        transition = self.hooks.flow_transitions()
        deadline = time.monotonic() + job['duration'] + 10
        while time.monotonic() < deadline:
            if transition is not None:
                async with self._continuous_lock:
                    job = transition.resolve_locked(job)
                    current = self._continuous_jobs.get(key)
                    if current is not running:
                        running = current
                        # Observation waits may follow an explicitly disrupted
                        # scenario job. No native execution deadline is reset.
                        deadline = time.monotonic() + job['duration'] + 10
            if callable(self.hooks.request_cancel_check()):
                self.hooks.request_cancel_check()()
            try:
                await asyncio.to_thread(running._verify)
            except Exception:
                if transition is None:
                    raise
                async with self._continuous_lock:
                    transition.resolve_locked(job)
                    if self._continuous_jobs.get(key) is not running:
                        continue
                raise
            result = self._continuous_report(job, running)
            if result is not None:
                if transition is not None:
                    async with self._continuous_lock:
                        if self._continuous_jobs.get(key) is not running:
                            continue
                return result
            await asyncio.sleep(.1)
        raise RoundRuntimeBlocked('Continuous observation interval deadline expired; owner retained')

    async def ensure_continuous_jobs(self, jobs, *, deadline):
        """Prepare every actual producer through the existing guarded sample port."""
        from backend.onprem.runtime.scenarios.engine import deadline_scope, remaining_timeout
        from backend.onprem.runtime.resources.calibration import CampaignPause
        from backend.onprem.runtime.traffic.continuous import NativeContinuousJob
        with deadline_scope(deadline):
            pause = self.hooks.campaign_pause()
            token = _continuous_prepare.set(True)
            try:
                # Paused samples retain the original no-native-IO response even
                # when the caller's budget is exhausted. Independent failures
                # from the formal sample port still take precedence over pause.
                handles = await self._continuous_workers(jobs, self.sample, check_budget=pause is None)
            finally:
                _continuous_prepare.reset(token)
            pauses = [handle for handle in handles if type(handle) is CampaignPause]
            if pauses:
                return pauses[0]
            if any(type(handle) is not NativeContinuousJob for handle in handles):
                raise RoundRuntimeBlocked('Continuous preparation did not establish every producer')
            # Launch return alone is not a native process/stream readiness proof.
            while True:
                remaining_timeout(15)
                if callable(self.hooks.request_cancel_check()):
                    self.hooks.request_cancel_check()()
                ready = True
                for handle in handles:
                    with handle.collector.lock:
                        if handle.collector.failure:
                            raise RoundRuntimeBlocked('Continuous native stream unavailable; owner retained')
                        ready = ready and all(role in handle.collector.starts and role in handle.collector.native_processes
                                              for role in ('client', 'server'))
                if ready:
                    return tuple(handles)
                await asyncio.sleep(min(.1, remaining_timeout(.1)))

    async def _capture_continuous_windows(self, jobs, *, not_before, deadline, expected_handles=None,
                                          with_routes=False, city_observer=None):
        from backend.onprem.runtime.scenarios.engine import deadline_scope, remaining_timeout
        from backend.onprem.runtime.traffic.continuous import _ContinuousCohortProof
        with deadline_scope(deadline):
            remaining_timeout(15)
            if self._continuous_stopping:
                raise RoundRuntimeBlocked('Continuous launch outcome unknown; owner retained')
            keys = [(j['binding'].get('sessionKey') or j['binding']['sessionId'], j['direction']) for j in jobs]
            if not keys or len(set(keys)) != len(keys):
                raise RoundRuntimeBlocked('Continuous closing requires an exact nonempty cohort')
            fence = jobs[0]['roundFence']
            if any(job['roundFence'] != fence for job in jobs):
                raise RoundRuntimeBlocked('Continuous closing cohort owner changed')
            before = await asyncio.to_thread(self.hooks.closing_round_owner, fence)
            handles = [self._continuous_jobs.get(key) for key in keys]
            if expected_handles is not None and (len(handles) != len(expected_handles)
                    or any(current is not expected for current, expected in zip(handles, expected_handles))):
                raise RoundRuntimeBlocked('Continuous closing producer changed')
            fields = ('binding','receiver_uid','endpoint','port','direction','offered_mbps','serviceRoute','roundFence')
            if any(handle is None or any(handle.job.get(k) != job.get(k) for k in fields)
                   for job, handle in zip(jobs, handles)):
                raise RoundRuntimeBlocked('Continuous closing cohort identity changed')
            loop = asyncio.get_running_loop()
            import threading
            cancelled = threading.Event()
            selected = {}
            timing = dict(phase='native_opening', intervalWaitSeconds=0.)
            async def select_windows():
                wait_start = time.monotonic()
                timing['phase'] = 'interval_wait'
                selected.clear()
                # A 20-UE city cut can greatly outlive an earlier report. Wait
                # for a bin which actually closes after we start the terminal
                # barrier, leaving the route/Pod closings within its 15s life.
                barrier_at = time.time() if fence.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1' else None
                while True:
                    remaining_timeout(15)
                    if cancelled.is_set():
                        raise RoundRuntimeBlocked('Continuous closing cancelled')
                    if self._continuous_stopping:
                        raise RoundRuntimeBlocked('Continuous closing producer changed')
                    if callable(self.hooks.request_cancel_check()):
                        self.hooks.request_cancel_check()()
                    cutoff = time.time()
                    reports = [self._continuous_report(job, handle, cutoff=cutoff, not_before=not_before, commit=False)
                               for job, handle in zip(jobs, handles)]
                    if all(report is not None and (barrier_at is None or
                            all(report[field]['source_end'] >= max(barrier_at,cutoff-DIRECTIONAL_RECEIVER_INTERVAL_SECONDS)
                                for field in ('receiverInterval','senderInterval')))
                           for report in reports):
                        selected.update(cutoff=cutoff, reports=reports)
                        timing.update(phase='native_closing', intervalWaitSeconds=time.monotonic()-wait_start)
                        return
                    await asyncio.sleep(min(.1, remaining_timeout(.1)))
            def before_closing():
                remaining_timeout(15)
                if cancelled.is_set():
                    raise RoundRuntimeBlocked('Continuous closing cancelled')
                # Collector-only interval assembly never acquires the controller
                # lifecycle lock held by the native observer calling this hook.
                future = asyncio.run_coroutine_threadsafe(select_windows(), loop)
                # The coroutine enforces the SAME deadline and cancellation
                # flag on every bounded poll. Waiting for its result also drains
                # it, rather than only requesting cancellation of a live hook.
                future.result()
                remaining_timeout(15)
                if cancelled.is_set():
                    raise RoundRuntimeBlocked('Continuous closing cancelled')
            before_closing.cancel_event = cancelled
            closing_start = time.monotonic()
            try:
                city = fence.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1'
                closing_args = {'city_bindings': tuple(job['binding'] for job in jobs)} if city else {}
                if city_observer is not None:
                    if not city:
                        raise RoundRuntimeBlocked('Only a city capture can materialize a city observation')
                    closing_args['city_observer'] = city_observer
                status = await self.hooks.closing_native_status(jobs[0]['binding'], fence, {},
                    before_closing=before_closing, **closing_args)
            except BaseException as exc:
                diagnostic = dict(timing, nativeReadSeconds=time.monotonic()-closing_start,
                                  reasonCode=native_window_reason(exc))
                exc.continuous_capture_diagnostic = diagnostic
                logging.getLogger(__name__).warning('traffic.continuous_capture_failure %s',
                    json.dumps(diagnostic,sort_keys=True,allow_nan=False))
                raise
            if not selected:
                raise RoundRuntimeBlocked('Continuous closing window barrier not executed')
            cutoff, reports = selected['cutoff'], selected['reports']
            wait_seconds = timing['intervalWaitSeconds']
            coverage_end = max(interval.get('source_end_upper', interval['source_end'])
                               for report in reports for interval in (report['receiverInterval'], report['senderInterval']))
            source_end = (status.get('observationFence') or {}).get('closingSourceAt')
            if (not fresh(status.get('observedAt')) or type(source_end) not in (int,float)
                    or not math.isfinite(source_end) or source_end < coverage_end
                    or seconds(status['observedAt']) < coverage_end):
                raise RoundRuntimeBlocked('Continuous closing native source does not cover capture cutoff')
            def guard(binding):
                remaining_timeout(15)
                if self._continuous_stopping:
                    return False
                if callable(self.hooks.request_cancel_check()):
                    self.hooks.request_cancel_check()()
                if self.hooks.closing_round_owner(fence) != before:
                    return False
                if self.hooks.guard_reason(binding, fence, status=status) != 'verified':
                    return False
                for job in jobs:
                    if job['binding'] == binding and job.get('serviceRoute'):
                        route = job['serviceRoute']
                        if city:
                            current = status['cityRoutes'][binding['sessionKey']]
                        else:
                            current = self.hooks.service_routes().for_session(self.hooks.round_reader()(), binding)
                        if any(current.get(k) != route.get(k) for k in ('binding_id','version','endpoint_revision',
                                'application_pod_uid','upf_epoch','path_revision','pfcp_seid')):
                            return False
                return True
            proof = _ContinuousCohortProof(handles, pod=self.traffic.pod, guard=guard)
            async def verify(handle):
                task = asyncio.create_task(asyncio.to_thread(handle._verify, proof=proof))
                try:
                    return await asyncio.shield(task)
                except asyncio.CancelledError:
                    try:
                        await task
                    finally:
                        raise
            await self._continuous_workers(handles, verify)
            remaining_timeout(15)
            if callable(self.hooks.request_cancel_check()):
                self.hooks.request_cancel_check()()
            if await asyncio.to_thread(self.hooks.closing_round_owner, fence) != before:
                raise RoundRuntimeBlocked('Continuous closing native round owner changed')
            now = time.time()
            for job, handle, report, key in zip(jobs, handles, reports, keys):
                if self._continuous_jobs.get(key) is not handle:
                    raise RoundRuntimeBlocked('Continuous closing producer changed')
                with handle.collector.lock:
                    if (handle.collector.failure or getattr(handle.collector,'pending_reads',None)
                            or handle.collector.native_processes != report['nativeProcesses']):
                        raise RoundRuntimeBlocked('Continuous closing native process changed')
                if now-report['finishedAt']>EVIDENCE_MAX_AGE_SECONDS:
                    logging.getLogger(__name__).warning(
                        'Receiver window expired at closure: ageAtSelection=%.3f nativeAndGuardSeconds=%.3f',
                        cutoff-report['finishedAt'],now-cutoff)
                validate_window(job, report, now=now, allow_zero=(self.hooks.round_reader()() or {}).get('strategy') == 'none')
            # No await between the final cancellation check and atomic cursor commit.
            remaining_timeout(15)
            if callable(self.hooks.request_cancel_check()):
                self.hooks.request_cancel_check()()
            if self._continuous_stopping:
                raise RoundRuntimeBlocked('Continuous closing producer changed')
            self._continuous_cursors.update({key: report['finishedAt'] for key, report in zip(keys, reports)})
            self._continuous_capture_diagnostic = dict(phase='continuous_capture', intervalWaitSeconds=wait_seconds,
                closingSeconds=time.monotonic()-closing_start, captureCutoff=cutoff)
            if with_routes:
                return tuple(reports), status['cityRoutes']
            return tuple(reports)

    async def read_continuous(self, *, not_before, deadline, count=6):
        """Raw per-stream reader for the intent assembler; never starts traffic."""
        if not self._continuous_jobs:
            raise RoundRuntimeBlocked('Continuous scenario traffic is not running')
        jobs=dict(self._continuous_jobs)
        async def verify_job(job):
            # Each worker gets the same guarded refresh path as ordinary samples.
            # Do not share the mutable attempt between concurrent directions.
            token=_continuous_sample_refresh.set({'attempted':False})
            try:
                await asyncio.to_thread(job._verify)
            finally:
                _continuous_sample_refresh.reset(token)
        def same_producers():
            if (self._continuous_stopping or set(self._continuous_jobs)!=set(jobs)
                    or any(self._continuous_jobs[key] is not job for key,job in jobs.items())):
                raise RoundRuntimeBlocked('Continuous measurement producer changed')
        same_producers()
        await asyncio.gather(*(verify_job(job) for job in jobs.values()))
        while time.monotonic() < deadline:
            same_producers()
            # Collectors only retain real native intervals. Repeating full Pod /
            # PDU reads on every poll competes with the coordinator's own closing
            # proof. Verify the frozen producers at both acquisition boundaries.
            values=[job.collector.read(not_before=not_before,count=count) for job in jobs.values()]
            if all(v is not None for v in values):
                begin = max(v['common_coverage_start'] for v in values)
                end = min(v['common_coverage_end'] for v in values)
                if end - begin >= 30:
                    await asyncio.gather(*(verify_job(job) for job in jobs.values()))
                    same_producers()
                    if time.monotonic()>=deadline:
                        raise RoundRuntimeBlocked('Continuous evaluation deadline expired')
                    return {'streams': tuple(values), 'common_coverage_start': begin,
                            'common_coverage_end': end, 'common_coverage_seconds': end-begin}
            if callable(self.hooks.request_cancel_check()):
                self.hooks.request_cancel_check()()
            await asyncio.sleep(.1)
        raise RoundRuntimeBlocked('Continuous evaluation deadline expired')

    async def _stop_continuous_serial(self, *, deadline, snapshot=None):
        # Block admission first, then drain launches without holding the registry
        # lock they need to publish their exact owned process handles.
        async with self._continuous_lock:
            self._continuous_stopping = True
            locks = tuple(self._continuous_job_locks.values())
        for lock in locks:
            await asyncio.wait_for(lock.acquire(), max(.001, deadline-time.monotonic()))
            lock.release()
        capture_lock = self._continuous_capture_lock
        await asyncio.wait_for(capture_lock.acquire(), max(.001, deadline-time.monotonic()))
        try:
            return await NativeTrafficExecution._stop_continuous_drained(self, deadline=deadline, snapshot=snapshot)
        finally:
            capture_lock.release()

    async def capture_application_probes(self, snapshot, *, deadline=None, demand_ids=None, binding=None):
        from backend.onprem.runtime.traffic.application_probe import collect_application_probes
        return await collect_application_probes(self, snapshot, deadline=deadline, demand_ids=demand_ids,
                                                binding=binding)

    async def measure_rtt(self, snapshot, *, cancelled=lambda: False, deadline=None):
        """Observe an adjacent RTT window under the existing immutable lease."""
        from backend.onprem.runtime.traffic.application_probe import collect_rtt
        from backend.onprem.runtime.sources.cri import configured_ue_read_transport
        import os
        fence = self.hooks.round_fence(snapshot)
        expected_cohort = cohort_fingerprint(snapshot)
        def bound():
            if not callable(self.hooks.round_reader()) or not isinstance(fence, dict):
                return False
            current = self.hooks.round_reader()()
            if not self.hooks.round_fence_matches(current, fence) or cohort_fingerprint(current) != expected_cohort:
                return False
            native = self.hooks.status()
            if native.get("generation") != snapshot.get("generation") or not fresh(native.get("observedAt")):
                return False
            try:
                native_rows = session_rows(native)
                owners = session_rows(snapshot)
            except (ValueError, TypeError, KeyError):
                return False
            rows = {session_identity(r): r for r in native_rows}
            if len(rows) != len(native_rows):
                return False
            for owner in owners:
                row = rows.get(session_identity(owner), {})
                if snapshot.get('schemaVersion') == V2 and any(row.get(k) != owner.get(k) for k in IDENTITY_FIELDS):
                    return False
                if row.get("trafficVerified") is not True or any(row.get(key) != owner.get(source) for key, source in
                    (("sessionId", "sessionId"), ("podUid", "podUid"), ("ip", "ueIp"), ("interface", "tun"), ("upf", "upf"))):
                    return False
                if any(owner.get(k) is not None and row.get(k) != owner[k] for k in ("upfEpoch", "smContextRef", "pfcpSeid", "dnn", "sst", "sd")):
                    return False
            return True
        if cancelled() or not await asyncio.to_thread(bound):
            return None
        driver = self.controller.driver
        transport = configured_ue_read_transport(os.environ, driver)
        observed = await asyncio.to_thread(collect_rtt, driver, snapshot, cancelled=cancelled,
                                          deadline=deadline, read_transport=transport)
        if cancelled() or not await asyncio.to_thread(bound):
            return None
        return observed

from backend.onprem.domain.intents.admission_contracts import AdmissionIdentity
from backend.onprem.domain.intents.action_contracts import requested_workload_rates
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.planning_window import PlanningError


def requested_session_workload(body,reservation,compiler):
    """Forecast exact reserved PDUs using their pinned declared service specs.

    The access slice is a physical UE launch parameter and cannot classify all
    that UE's sessions. Each reserved PDU's own S-NSSAI selects its slice here.
    """
    from backend.onprem.core.settings import SLICES
    from backend.onprem.domain.scenarios.workload import SessionWorkloadCompiler, SessionWorkloadError, session_rates
    if not isinstance(compiler,SessionWorkloadCompiler):
        raise PlanningError('needs_definition:per_session_future_workload_compiler_required')
    devices={d.supi:d for d in reservation.devices}
    rows=[]
    for reserved in reservation.allocation:
        specs=[s for s in devices[reserved.supi].sessions if s.session_id==reserved.session_id]
        if len(specs)!=1:
            raise PlanningError('needs_definition:reserved_logical_session_classification_missing')
        spec=specs[0]
        slices=[name for name,value in SLICES.items()
                if value['sst']==spec.sst and int(value['sd'],16)==spec.sd]
        if len(slices)!=1:
            raise PlanningError('needs_definition:reserved_session_slice_not_commissioned')
        rows.append({'identity':AdmissionIdentity(reservation.network_scope,reserved.supi,
                     reserved.pdu_session_id,reserved.nonce).token,'slice':slices[0],
                      'service_type':spec.service_type,'region':spec.region,'ue_id':reserved.supi,
                      'logical_session_id':spec.session_id,'access_slice':getattr(devices[reserved.supi],'access_slice',None)})
    if getattr(reservation,'launch_profile_id','').startswith('current-free-ran-'):
        from backend.onprem.domain.intents.contracts import bound_city_session_profiles
        try:
            profiles=bound_city_session_profiles(body,rows)
        except (ContractError,ValueError):
            raise PlanningError('needs_definition:exact_city_session_profile_binding_required') from None
        rows=[dict(row,service_profile_id=profiles[row['identity']]) for row in rows]
    try:
        metadata=compiler.compile(rows,traffic_mode=body.get('trafficMode','functional'),
                                  service_requirements=body.get('serviceRequirements'))
    except SessionWorkloadError as error:
        raise PlanningError('needs_definition:'+str(error)) from None
    direction_kbps={identity:{d:rate[d] for d in ('ul','dl')}
                   for identity,rate in session_rates(metadata).items()}
    return requested_workload_rates(metadata['profileId'], direction_kbps)
