"""Rebind and recover observation of an owned scenario workload."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
import asyncio
import json
import time
from copy import deepcopy

import msgspec

from backend.onprem.domain.scenarios.managed_handoff import observation_session_key, observation_target
from backend.onprem.runtime.traffic.continuous import NativeContinuousJob


async def stop_workload(resources, producer, row, operation_id, guard):
    runtime = resources.traffic_execution
    old_key = observation_session_key(row)
    job_id, = row['trafficRunIds']
    routes = resources.service_routes
    async with runtime._continuous_lock:
        if runtime._continuous_stopping or any(k[0] == old_key for k in runtime._continuous_reservations):
            raise EvidenceConflict('Concurrent traffic transition')
        matches = [h for h in runtime._continuous_jobs.values() if h.claim.data['job_id'] == job_id]
        if not matches:
            claims = await asyncio.to_thread(runtime._city_claim_records, producer)
            claim, = [c for c in claims if c.data['job_id'] == job_id]
            matches = [await asyncio.to_thread(NativeContinuousJob.resume_for_stop, runtime.traffic, claim.path)]
        handle, = matches
        job = handle.claim.data['job']
        binding, route = job['binding'], job['serviceRoute']
        key = (old_key, job['direction'])
        if (job['scenarioRunId'] != producer['roundId'] or job['demandId'] != row['demandId']
                or binding['sessionKey'] != old_key or binding['podUid'] != observation_target(row)['podIdentity'][1]
                or job['receiver_pod'] != row['applicationInstanceId'] or route['owner_id'] != producer['roundId']
                or route['application_pod_uid'] != job['receiver_uid']
                or runtime._continuous_jobs.get(key, handle) is not handle):
            raise EvidenceConflict('Original workload ownership changed')
        lease = await asyncio.to_thread(routes.journal.flow_lease, job['flowId'])
        current = await asyncio.to_thread(routes.read, route['binding_id'])
        drained = bool(current and not current['accepting'] and current['operation_id'] == operation_id
                       and current['owner_id'] == route['owner_id'])
        if not drained and (not current or not current['accepting'] or any(
                current.get(k) != route.get(k) for k in ('binding_id','owner_id','version','session_key',
                                                         'generation','application_pod_uid','endpoint_revision'))):
            raise EvidenceConflict('Original workload route changed')
        if lease and (any(lease.get(k) != route[k] for k in ('binding_id','owner_id','version','application_pod_uid'))
                      or lease['flow_direction'] != job['direction'] or lease['flow_port'] != job['port']):
            raise EvidenceConflict('Original traffic lease changed')
        if handle.claim.data['state'] != 'stopped':
            if not lease or drained:
                raise EvidenceIntegrityFault('Live job lacks its original route lease')
            guard()
            await asyncio.to_thread(handle.stop, deadline=time.monotonic() + 60)
        if handle.claim.data['state'] != 'stopped':
            raise EvidenceUnavailable('Original job stop unconfirmed')
        if lease:
            guard()
            await asyncio.to_thread(routes.release_flow, job['flowId'], lease)
        if not drained:
            guard()
            await asyncio.to_thread(routes.drain, route['binding_id'], route['owner_id'], operation_id, route['version'])
        runtime._continuous_jobs.pop(key, None)
        runtime._continuous_cursors.pop(key, None)
        runtime._continuous_flow_leases.pop(job['flowId'], None)
    return dict(nativeJobId=job_id, routeId=route['binding_id'], receiverUid=job['receiver_uid'])


async def restart_workload(resources, context, producer, old, native, record, checkpoint, guard):
    repo = context.city_scenario_repository
    startup = producer['startupReceipt']
    definition = repo.read_city_definition(producer['roundId'], config_revision=startup['configRevision'],
                                           scenario_revision=startup['scenarioRevision'])
    from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
    submission = ScenarioScheduleRepository(context.round_ledger.database, initialize=False).find(request_id=record['requestId'])
    if not submission or submission['roundId'] != producer['roundId']:
        raise EvidenceUnavailable('Immutable demand submission unavailable')
    demand, = [d for d in definition.demands if d.demand_id == old['demandId']]
    deadline = time.monotonic() + context.bootstrap_commission.observation_operation_timeout_ms / 1000
    snapshot, frames, plan = await asyncio.to_thread(resources._plan_city_startup, definition, deadline=deadline)
    candidate, = [d for d in plan.data.demands if d.demand_id == demand.demand_id]
    session = candidate.reused_binding
    if candidate.status != 'planned' or candidate.branch != 'reuse' or not session:
        raise EvidenceUnavailable('Replacement session unavailable in native census')
    scope, supi, pdu, epoch = json.loads(native['session_key'])
    if (session.key.ue_id != demand.ue_id or demand.ue_id != old['ueId'] or
            json.loads(observation_session_key(old))[:2] != [scope,supi] or session.key.pdu_session_id != pdu
            or json.loads(session.key.generation)[2] != epoch or native['ue_ip'] != session.ue_ip
            or native['serving_gnb_id'] != session.serving_gnb_instance_id):
        raise EvidenceConflict('Replacement native path or UE changed')
    partial = record.get('checkpoints', {}).get(demand.demand_id)
    row = deepcopy(partial if partial is not None else old)
    if partial is None:
        for field in ('probe','probeHistory','activation','attempts','admission','reuseObservation','workloadReports','trafficRunIds'):
            row.pop(field, None)
        row.update(branch='reuse', state='pending', sessionKey=msgspec.to_builtins(session.key))
    async def save(_receipt):
        guard()
        return checkpoint(row)
    guard()
    await resources.start_city_workload(definition, demand, session, {'instanceId':old['applicationInstanceId']},
        frames, producer, row, submission['configuration'], startup, save, deadline=deadline, snapshot=snapshot,
        handoff_operation=record['operationId'], expected_receiver_uid=record['events']['traffic-stopped']['receiverUid'])
    if (observation_session_key(row) != native['session_key'] or observation_target(row)['podIdentity'][1] != native['pod_uid']
            or len(row['trafficRunIds']) != 1 or row['trafficRunIds'] == old['trafficRunIds']
            or not any(r.get('nativeJobId') == row['trafficRunIds'][0] for r in row['workloadReports'])):
        raise EvidenceUnavailable('Fresh replacement job measurement unavailable')
    return row

from backend.onprem.runtime.scenarios.engine import NativeDeadline


def observers_detached(runtime, producer):
    """An existing baseline may need its read-only observers after process replacement."""
    if runtime is None or producer.get('stage') != 'running':
        return False
    rows = producer.get('startupReceipt', {}).get('demands') or []
    expected = set()
    for row in rows:
        jobs = row.get('trafficRunIds') or []
        if len(jobs) != 1 or not isinstance(jobs[0], str):
            return False
        expected.add(jobs[0])
    active = {handle.claim.data['job_id'] for handle in runtime._continuous_jobs.copy().values()}
    retry = getattr(runtime, '_detached_baseline_observation', None)
    return bool(expected and not runtime._continuous_stopping and not runtime._continuous_reservations
                and (not active or (retry == (producer['roundId'], producer['sequence']) and active <= expected)))


async def recover_running_workload(resources, definition, producer):
    await asyncio.to_thread(resources.configure_city_application)
    readiness = await asyncio.to_thread(resources.read_retained_startup_readiness,definition,producer)
    if not readiness or not readiness.get('receiverWindowAt'):
        raise EvidenceUnavailable('Fresh original UE, SMF path and positive receiver interval required')
    runtime = resources.traffic_execution
    claims = await asyncio.to_thread(runtime._city_claim_records,producer)
    by_job = {claim.data['job_id']:claim for claim in claims if claim.data.get('state')!='stopped'}
    demands = producer['startupReceipt']['demands']
    if set(by_job)!={r['trafficRunIds'][0] for r in demands}:
        raise EvidenceConflict('Original workload ownership denominator changed')
    jobs, handles = [], []
    observation = resources.city_context.bootstrap_commission.observation_operation_timeout_ms / 1000
    fence = resources._round_fence(producer)
    for row in demands:
        claim = by_job[row['trafficRunIds'][0]]
        job = deepcopy(claim.data['job'])
        binding = job['binding']
        route = job['serviceRoute']
        key = (binding['sessionKey'],job['direction'])
        lease = await asyncio.to_thread(resources.service_routes.journal.flow_lease,job['flowId'])
        if (not lease or job['scenarioRunId']!=producer['roundId'] or job['demandId']!=row['demandId']
                or job['receiver_pod']!=row['applicationInstanceId'] or route['application_pod_uid']!=job['receiver_uid']
                or binding['sessionKey']!=observation_session_key(row)
                or any(lease.get(k)!=route.get(k) for k in ('binding_id','version','owner_id','application_pod_uid',
                                                           'generation','session_key','path_revision','pfcp_seid'))
                or lease['flow_direction'] != job['direction'] or lease['flow_port']!=job['port']):
            raise EvidenceConflict('Retained flow lease or native session changed')
        job['roundFence'] = fence

        def checked_route(actual, *, expected=job, original=row):
            current = resources.round_reader()
            if (actual != expected['binding'] or resources._round_fence(current)!=fence
                    or current.get('stage')=='completed' or current.get('applicationHandoff')
                    or any(a.get('kind')=='demand_traffic_drain_requested' for a in current.get('actions',[]))):
                raise EvidenceConflict('Original workload authority changed')
            target = observation_target(original)
            native,pod = resources.controller.driver.registration_control.status(expected['ue_pod'],target['supi'])
            if (list(pod)!=target['podIdentity'] or native['incarnation']!=actual['processEpoch']
                    or native['ueIp']!=actual['ueIp'] or native['sessionState']!='active'):
                raise EvidenceConflict('Original workload UE incarnation changed')
            registry=resources.service_routes.for_current_operation(lambda: resources.capture_city_current_operation(
                deadline=time.monotonic()+observation,session_domain=True,retained_startup=True))
            selected = registry.for_session(current,actual)
            if any(selected.get(k)!=expected['serviceRoute'].get(k) for k in ('binding_id','version',
                    'application_pod_uid','endpoint_revision','path_revision','pfcp_seid')):
                raise EvidenceConflict('Original native route changed')
            return selected

        def guard(actual, read=checked_route):
            return bool(read(actual))
        guard.read_route=checked_route
        async with runtime._continuous_lock:
            if runtime._continuous_stopping or key in runtime._continuous_reservations:
                raise EvidenceUnavailable('Concurrent workload transition prevents observation')
            handle = runtime._continuous_jobs.get(key)
            if handle and handle.claim.data['job_id']!=claim.data['job_id']:
                raise EvidenceConflict('Another native job already owns this binding')
            if handle is None or handle.collector.failure:
                if handle:
                    handle.stop_event.set()  # Stop the local reader threads only.
                    for thread in handle.threads:
                        await asyncio.to_thread(thread.join,12)
                        if thread.is_alive():
                            raise EvidenceUnavailable('Previous workload reader still running')
                handle = await asyncio.to_thread(NativeContinuousJob.observe_running,runtime.traffic,claim,job,guard,
                    runtime.continuous_server_stream_factory(job),deadline=time.monotonic()+60,
                    anchor_report=next(iter(row.get('workloadReports') or ()),None))
                runtime._continuous_jobs[key]=handle
            runtime._continuous_flow_leases[job['flowId']]=lease
        handles.append(handle)
        jobs.append(job)
    reports = await resources.capture_continuous_windows(jobs,not_before=time.time(),expected_handles=handles,
        deadline=NativeDeadline.at(time.time()+observation+60))
    return readiness['snapshotRevision'], {r['demandId']:report for r,report in zip(demands,reports,strict=True)}
