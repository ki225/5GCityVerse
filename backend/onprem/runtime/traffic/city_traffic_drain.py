from __future__ import annotations
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS
from backend.onprem.core.errors import RoundRuntimeBlocked
from copy import deepcopy
import asyncio
import json
import time
import hashlib


class _CityTrafficDrainMixin:
    def _city_drain_snapshot(self, round_id, demand_id):
        from backend.onprem.domain.scenarios.lifecycle import continuous_drain_marker
        reader = self.hooks.round_reader()
        snapshot = reader() if callable(reader) else {}
        if (snapshot.get('allocationMode') != 'continuous' or snapshot.get('roundId') != round_id
                or snapshot.get('demandId') != demand_id or continuous_drain_marker(snapshot) is None):
            raise RoundRuntimeBlocked('Exact city demand drain fence required')
        self._city_authority(snapshot)
        return snapshot

    def _city_claim_records(self, snapshot):
        from pathlib import Path
        from backend.onprem.runtime.traffic.continuous_job_control import ContinuousClaim
        if self.continuous_directory is None:
            raise RoundRuntimeBlocked('Durable city producer inventory unavailable')
        paths = list(Path(self.continuous_directory).glob('*.json'))
        if len(paths) > 2000:
            raise RoundRuntimeBlocked('Continuous ownership inventory exceeds bounded recovery limit')
        selected = []
        for path in paths:
            claim = ContinuousClaim.resume(path)
            fence = claim.data.get('identity',{}).get('round_fence') or {}
            if fence.get('roundId') == snapshot['roundId'] and fence.get('generation') == snapshot['generation']:
                if not isinstance(claim.data.get('job'),dict):
                    raise RoundRuntimeBlocked('Native producer claim lacks original job')
                selected.append(claim)
        return selected

    def read_retained_receiver(self, snapshot, demand, stream_factory, *, expected_ue_ip, deadline,
                               current=False, historical=False):
        """Read exact native receive intervals for the saved uplink jobs."""
        from hashlib import sha256
        from backend.onprem.runtime.traffic.interval_evidence import IntervalCollector, retained_sender_start
        from backend.onprem.runtime.traffic.manager import TrafficManagerTransport

        wanted = demand['trafficRunIds']
        claims = {claim.data['job_id']: claim.data for claim in self._city_claim_records(snapshot)
                  if claim.data['job_id'] in wanted}
        if not wanted or len(claims) != len(wanted):
            raise RoundRuntimeBlocked('Exact retained traffic claims unavailable')
        verified = []
        for run_id in wanted:
            claim = claims[run_id]
            job, identity = claim['job'], claim['identity']
            manager = claim['manager']
            reservation = manager['reservation']
            binding = job['binding']
            from backend.onprem.domain.scenarios.managed_handoff import observation_target
            target = observation_target(demand)
            if not target:
                raise RoundRuntimeBlocked('Original UE workload observation unavailable')
            session = demand['sessionKey']
            anchor=next((r for r in demand.get('workloadReports',()) if r['nativeJobId']==run_id),None)
            states = {'running', 'unknown', 'stopped'} if historical and anchor else {'running', 'unknown'}
            if (claim['state'] not in states or claim['dispatch']['roles']['client'] is not True
                    or job['scenarioRunId'] != snapshot['roundId'] or job['demandId'] != demand['demandId']
                    or job['receiver_pod'] != demand['applicationInstanceId'] or job['direction'] != 'ul'
                    or identity['session_key'] != binding['sessionKey']
                    or binding['deviceId'] != demand['ueId'] or binding['pduSessionId'] != session['pduSessionId']
                    or binding['ueIp'] != expected_ue_ip
                    or binding['podUid'] != target['podIdentity'][1]
                    or job['ue_pod'] != target['podIdentity'][0]
                    or reservation.get('token') != run_id or reservation.get('roundId') != snapshot['roundId']
                    or reservation.get('generation') != snapshot['generation']
                    or reservation.get('selectedPodUid') != binding['podUid']):
                raise RoundRuntimeBlocked('Retained traffic job does not match original demand')
            start=retained_sender_start(claim,job,anchor)
            receipt_pairs = {('RUNNING', False), ('STOPPED', True)} if historical and start else {('RUNNING', False)}
            pod = self.traffic.pod(job['ue_pod'], binding['podUid'])
            transport = TrafficManagerTransport()
            def read_client(action, cursor=0):
                remaining = min(10, deadline - time.monotonic())
                if remaining <= 0:
                    raise TimeoutError('Retained traffic readback deadline expired')
                receipt = transport.continuous(action, pod, reservation=reservation, cursor=cursor, timeout=remaining)
                if ((receipt['state'], receipt['absenceProven']) not in receipt_pairs
                        or receipt['reservationDigest'] != manager['reservationDigest']
                        or receipt['process'] != claim['processes']['client']):
                    raise RoundRuntimeBlocked('Original traffic manager process unavailable')
                return receipt
            collector = IntervalCollector(dict(identity, job_id=run_id))
            if start:
                read_client('read',manager['cursor'])
                first=json.dumps(start,sort_keys=True,separators=(',',':'))
            else:
                client = read_client('read')
                first = client['lines'][0]
                parsed = json.loads(first)
                connected = parsed['data']['connected']
                if (parsed['event'] != 'start' or len(connected) != 1
                        or connected[0]['local_host'] != binding['ueIp']
                        or connected[0]['remote_host'] != job['endpoint'] or connected[0]['remote_port'] != job['port']):
                    raise RoundRuntimeBlocked('Original sender socket readback differs')
                collector.ingest('client', first)
                start = collector.starts['client']
            source = stream_factory(job)
            if current:
                lines, receiver, published = source.read_current_interval(start['cookie'], start['epoch'], deadline)
            else:
                lines, receiver = source.read_history(start['cookie'], start['epoch'], deadline)
            if not current:
                receiver_start = json.loads(lines[0])
                if receiver_start.get('event') != 'start' or receiver_start['data'].get('cookie') != start['cookie']:
                    raise RoundRuntimeBlocked('Receiver interval is not the original connection cookie')
            original_receiver = claim['processes'].get('server')
            if original_receiver is not None and receiver != original_receiver:
                raise RoundRuntimeBlocked('Original receiver process changed')
            for line in lines:
                collector.ingest('server', line)
            window = collector.intervals['server'][-1]
            counters = json.loads(lines[-1])['data']['sum']
            packets, lost = counters['packets'], counters['lost_packets']
            if (window['bytes'] <= 0 or type(packets) is not int or type(lost) is not int
                    or not 0 <= lost < packets):
                raise RoundRuntimeBlocked('Positive exact-cookie receiver counters unavailable')
            read_client('status')
            if current:
                # iperf reports elapsed stream time. Require that its projected
                # end and the runtime log timestamp independently agree within
                # the resolution of the native connection epoch.
                closed = window['source_end']
                now = time.time()
                if not now - EVIDENCE_MAX_AGE_SECONDS <= published <= now or not -1 <= published - closed <= 2:
                    raise RoundRuntimeBlocked('Fresh native receiver accounting interval unavailable')
            evidence = sha256(('\n'.join((first,*lines))).encode()).hexdigest()
            verified.append(dict(nativeJobId=run_id, receiverPodUid=job['receiver_uid'], uePodUid=binding['podUid'],
                pduSessionId=binding['pduSessionId'], receivedMbps=window['bits_per_second']/1_000_000,
                receivedBytes=window['bytes'], packets=packets, lostPackets=lost, seconds=window['seconds'],
                evidenceRef='sha256:'+evidence))
            if current:
                verified[-1]['receiverWindowAt'] = published
        return verified

    def _reconcile_city_launches(self, snapshot):
        authority = self._city_authority(snapshot)
        pending = {r['command_id']:r for r in authority.outstanding_city_native_dispatch(snapshot['roundId'])}
        for claim in self._city_claim_records(snapshot):
            job = claim.data['job']
            command = self._city_command_id(job)
            if command not in pending or pending[command]['kind'] != 'traffic_launch':
                continue
            state = claim.data.get('state')
            # starting/reserved could still have a remote writer in flight.
            if state not in {'running','unknown','stopped'}:
                continue
            roles = {'client'} if job.get('serviceRoute') else {'client','server'}
            processes = claim.data.get('processes',{})
            dispatch = claim.data.get('dispatch',{}).get('roles',{})
            try:
                if claim.data.get('manager') is not None and dispatch.get('client') is not False:
                    from backend.onprem.runtime.traffic.continuous import NativeContinuousJob
                    recovered = NativeContinuousJob.resume_for_stop(self.traffic, claim.path)
                    recovered.confirm_managed(absent=state=='stopped', deadline=time.monotonic()+5)
                    processes = deepcopy(recovered.collector.native_processes)
                else:
                    for role in roles:
                        if dispatch.get(role) is False:
                            continue
                        if role not in processes:
                            raise RoundRuntimeBlocked('Native producer dispatch has no exact process receipt')
                        self._read_city_process(job,role,processes[role],absent=state=='stopped')
            except Exception:
                continue
            proof = hashlib.sha256(json.dumps({'job_id':claim.data['job_id'],'state':state,'processes':processes},sort_keys=True).encode()).hexdigest()
            authority.finish_city_native_dispatch(command,'native-quiescent-'+proof)

    async def stop_city_demand(self, round_id, demand_id, *, deadline_at):
        """Stop only this fenced demand after all admitted writers are quiescent."""
        from backend.onprem.core.time_codec import instant
        deadline = time.monotonic()+max(0,instant(deadline_at).timestamp()-time.time())
        snapshot = self._city_drain_snapshot(round_id,demand_id)
        authority = self._city_authority(snapshot)
        owned_jobs = [running.job for running in self._continuous_jobs.values()] + list(self._continuous_reservations.values())
        if any((job.get('roundFence') or {}).get('roundId') != round_id
               or (job.get('roundFence') or {}).get('generation') != snapshot['generation'] for job in owned_jobs):
            raise RoundRuntimeBlocked('City drain cannot stop another producer owner')
        while True:
            await asyncio.to_thread(self._reconcile_city_launches,snapshot)
            if not await asyncio.to_thread(authority.outstanding_city_native_dispatch,round_id):
                break
            if time.monotonic() >= deadline:
                raise RoundRuntimeBlocked('City native dispatch remains in flight; ownership retained')
            await asyncio.sleep(min(.05,max(0,deadline-time.monotonic())))
        await self.stop_continuous(deadline=deadline,snapshot=snapshot)
        return await self.readback_city_demand(round_id,demand_id,deadline_at=deadline_at)

    async def readback_city_demand(self, round_id, demand_id, *, deadline_at):
        from datetime import datetime, timezone
        from backend.onprem.core.time_codec import instant
        # Preserve the original write deadline as identity; this method has no
        # dispatch path and can reconcile a late completion by fresh reads.
        instant(deadline_at)
        snapshot = self._city_drain_snapshot(round_id,demand_id)
        authority = self._city_authority(snapshot)
        if await asyncio.to_thread(authority.outstanding_city_native_dispatch,round_id):
            raise RoundRuntimeBlocked('City native dispatch remains in flight; no release proof')
        claims = await asyncio.to_thread(self._city_claim_records,snapshot)
        identities = []
        for claim in claims:
            if claim.data.get('state') != 'stopped':
                raise RoundRuntimeBlocked('Native city producer is not durably stopped')
            job = claim.data['job']
            roles = {'client'} if job.get('serviceRoute') else {'client','server'}
            processes = claim.data.get('processes',{})
            dispatch = claim.data.get('dispatch',{}).get('roles',{})
            if claim.data.get('manager') is not None and dispatch.get('client') is not False:
                from backend.onprem.runtime.traffic.continuous import NativeContinuousJob
                recovered = NativeContinuousJob.resume_for_stop(self.traffic, claim.path)
                await asyncio.to_thread(recovered.confirm_managed, absent=True, deadline=time.monotonic()+5)
                identities.append({'job_id':claim.data['job_id'],'processes':deepcopy(recovered.collector.native_processes)})
                continue
            for role in roles:
                if dispatch.get(role) is False:
                    continue
                if role not in processes:
                    raise RoundRuntimeBlocked('Native city producer absence is unknown')
                await asyncio.to_thread(self._read_city_process,job,role,processes[role],absent=True)
            identities.append({'job_id':claim.data['job_id'],'processes':processes})
        if self._continuous_jobs or self._continuous_reservations:
            raise RoundRuntimeBlocked('Native city producer handles remain owned')
        self._city_drain_snapshot(round_id,demand_id)
        if await asyncio.to_thread(authority.outstanding_city_native_dispatch,round_id):
            raise RoundRuntimeBlocked('Native city dispatch changed during stop readback')
        observed = datetime.now(timezone.utc).isoformat().replace('+00:00','Z')
        evidence = dict(source='native-city-traffic-absence/v1',round_id=round_id,demand_id=demand_id,
            allocation_id=snapshot['allocationId'],generation=snapshot['generation'],observed_at=observed,
            complete=True,native_absent=True,claims=identities)
        evidence['evidence_ref']='traffic-absence-'+hashlib.sha256(json.dumps(evidence,sort_keys=True).encode()).hexdigest()
        return evidence

    async def _stop_continuous_drained(self, *, deadline, snapshot):
        await asyncio.wait_for(self._continuous_lock.acquire(), max(.001, deadline-time.monotonic()))
        try:
            transition = self.hooks.flow_transitions()
            if transition is not None:
                transition.begin_cancel(snapshot)
        finally:
            self._continuous_lock.release()
        result = await self._stop_continuous_owned(deadline=deadline, snapshot=snapshot)
        async with self._continuous_lock:
            if transition is not None:
                transition.cancelled(snapshot)
            self._continuous_stopping = False
            return result

    async def _stop_continuous_owned(self, *, deadline, snapshot=None):
        for job in self._continuous_jobs.values():
            await asyncio.to_thread(job.stop, deadline=deadline)
        if snapshot is not None and self.continuous_directory is not None:
            from pathlib import Path
            from backend.onprem.runtime.traffic.continuous_job_control import (
                ContinuousClaim,
                recover_legacy_preclient_dispatch,
            )
            from backend.onprem.runtime.traffic.continuous import NativeContinuousJob
            live_paths = {job.claim.path for job in self._continuous_jobs.values()}
            paths = list(Path(self.continuous_directory).glob('*.json'))
            if len(paths) > 2000:
                raise RoundRuntimeBlocked('Continuous ownership inventory exceeds bounded recovery limit')
            claims = [await asyncio.to_thread(ContinuousClaim.resume, path) for path in paths]
            for claim in claims:
                path = claim.path
                if path in live_paths:
                    continue
                scope = claim.data.get('identity', {}).get('round_fence') or {}
                if (claim.data.get('state') == 'stopped' or scope.get('roundId') != snapshot.get('roundId')
                        or scope.get('generation') != snapshot.get('generation')):
                    continue
                await asyncio.to_thread(recover_legacy_preclient_dispatch, claim, snapshot, claims)
                recovered = await asyncio.to_thread(NativeContinuousJob.resume_for_stop, self.traffic, path)
                await asyncio.to_thread(recovered.stop, deadline=deadline)
                key = (recovered.job['binding'].get('sessionKey') or recovered.job['binding']['sessionId'],
                       recovered.job['direction'])
                reservation = self._continuous_reservations.get(key)
                if reservation is not None:
                    from backend.onprem.runtime.scenarios.transition import claim_matches
                    if claim_matches(recovered.job, reservation):
                        self._continuous_reservations.pop(key)
                route = recovered.job.get('serviceRoute')
                if route:
                    operation = recovered.job.get('flowOperationId', route['operation_id'])
                    flow_id = ':'.join((operation, route['binding_id'], route['version'],
                                        str(recovered.job['port']), recovered.job['direction']))
                    lease_route = {**route, 'flow_operation_id': operation}
                    if route.get('direction_ports'):
                        lease_route.update(flow_direction=recovered.job['direction'], flow_port=recovered.job['port'],
                            flow_container=route['direction_containers'][recovered.job['direction']])
                    await asyncio.to_thread(self.hooks.service_routes().release_flow, flow_id, lease_route)
        if self._continuous_reservations:
            raise RoundRuntimeBlocked('Continuous launch outcome unknown; owner retained')
        for flow_id, route in self._continuous_flow_leases.items():
            await asyncio.to_thread(self.hooks.service_routes().release_flow, flow_id, route)
        self._continuous_jobs.clear()
        self._continuous_flow_leases.clear()
        self._continuous_cursors.clear()
