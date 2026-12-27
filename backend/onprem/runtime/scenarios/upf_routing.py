import asyncio
import json
from datetime import datetime, timezone
from uuid import uuid4

import msgspec

from backend.onprem.domain.city.scenario import ScenarioDefinition
from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
from backend.onprem.domain.scenarios.assurance import assurance
from backend.onprem.domain.evidence.registration import ue_exited
from backend.onprem.runtime.scenarios.demand_resources import DemandResources
from backend.onprem.runtime.traffic.scenario_job import ScenarioJob
from backend.onprem.runtime.ue.scenario_latency import ScenarioLatency
from backend.onprem.runtime.ue.service_paths import evaluate_path


async def reroute(context, run, body, deployment, *, restore=None):
    direct = context.round_coordinator.direct
    definition = msgspec.convert(body['cityScenarioDefinition'], type=ScenarioDefinition)
    participants = {u.ue_id: u for u in definition.participants}
    config = await asyncio.to_thread(context.city_observation_configuration.scenario_resources)
    latency = ScenarioLatency(context, direct.store, run)
    demands = {}
    for demand in definition.demands:
        demands.setdefault(demand.ue_id, []).append(demand)

    async def load(ue):
        current = await asyncio.to_thread(direct.store.current, run)
        if not current or current['stage'] != 'running' or (run in direct.stopping and restore is None and not recovering):
            raise RuntimeError('Rerouting requires a running round')
        rows = {r['demandId']: r for r in current['startupReceipt']['demands'] if r['ueId'] == ue}
        if restore is None and not recovering:
            decision = (current.get('aiDecisions') or [{}])[-1]
            options = decision.get('nfDeployment', {}).get('options', {}).get(deployment, [])
            planned = {key for change in options if change['replicas'] == 1 for key in change.get('projectedPaths', {})}
            if not planned.intersection(rows):
                return []
            latest = assurance(current, body['qualityTargets'])['demands']
            if not any(latest[key]['status'] == 'violated' for key in planned.intersection(rows)):
                return []
        services = {d.service_id for d in demands[ue]}
        return [DemandResources(context, run, d, participants[ue], rows[d.demand_id], config, services)
                for d in demands[ue] if d.demand_id in rows]

    def plan(ue, group):
        rows = [ops.row for ops in group]
        running = (len(rows) == len(demands[ue]) and all(r['state'] == 'traffic-active' for r in rows)
                   and len({(r.get('actualGnbId'), r.get('upfId')) for r in rows}) == 1)
        if restore is None:
            if (not running or rows[0]['upfId'] == deployment
                    or any(d.continuity_requirement != OBSERVE_CONTINUITY for d in demands[ue])):
                return None
        elif not running or rows[0]['upfId'] != deployment:
            raise RuntimeError(f'{ue} is not running on {deployment}')
        cell = next((c for c in group[0].eligible if c['id'] == rows[0]['actualGnbId']), None)
        if restore is not None:
            if not cell or ('readyUpfs' in cell and restore[ue] not in cell['readyUpfs']):
                raise RuntimeError(f'{ue} has no ready return path')
            return restore[ue]
        if not cell:
            return None
        for ops in group:
            def path(active, upf=None):
                return evaluate_path(ops.topology, ops.position, [active], ops.row['applicationSite'], [], 0,
                                     current_gnb=cell['id'], current_upf=upf)
            best, old = path(cell), path(dict(cell, readyUpfs=None), rows[0]['upfId'])
            if (best['selectedUpfId'] != deployment or best['selectedRttMs'] is None
                    or old['selectedRttMs'] is None or best['selectedRttMs'] >= old['selectedRttMs']):
                return None
        return deployment

    async def save(row, **patch):
        await direct.save(run, row['demandId'], **patch)
        row.update(patch)

    async def exited(row):
        pod = json.loads(await context.kube_cache.client.run(
            'get', 'pod', row['podName'], '--ignore-not-found', '-o', 'json') or 'null')
        return not pod or pod['metadata']['uid'] != row['podUid'] or ue_exited(pod)

    async def move(group, upf):
        old = []
        for ops in group:
            row = ops.row
            await direct.stop_monitor(run, row['demandId'])
            await ScenarioJob(context.kube_cache, row).stop()
            old += [t for t in row.get('latencyTargets') or () if t not in old]
            await save(row, state='rerouting', trafficStarted=False, trafficStopped=True,
                       trafficLaunchPending=False, receiverVerified=False, receiverMeasurement=None,
                       workloadReports=[], measurementError=None, jobStartedAt=None, trafficRunIds=[],
                       latencyTargets=[], latencyApplied=False, latencyAppliedAt=None)
        await latency.reconcile(old)
        if (recovering or restore is not None) and await exited(group[0].row):
            # reconnect needs a live control socket; replace the dead UE on the same gNB.
            cell = next((c for c in group[0].eligible if c['id'] == group[0].row['actualGnbId']), None)
            if not cell:
                raise RuntimeError('UE serving gNB is no longer available for reattach')
            group[0].target = cell
            replacement = await group[0].reattach()
            for ops in group:
                await save(ops.row, **replacement)
                await save(ops.row, applicationReady=False)
                await save(ops.row, **await ops.replace_receiver())
                await save(ops.row, **await ops.ready())
        else:
            await group[0].reconnect()
        for ops in group:
            job = uuid4().hex
            await save(ops.row, jobId=job, sessionOperationId='pdu-' + job, upfId=upf, pduEstablished=False)
        await group[0].select_upf()
        for ops in group:
            with ops.session_binding() as establish:
                await save(ops.row, **await establish())
        if latency.enabled:
            targets = []
            for ops in group:
                own = latency.targets(ops.row)
                await save(ops.row, latencyTargets=own)
                targets += [t for t in own if t not in targets]
            await latency.reconcile(targets)
            for ops in group:
                await save(ops.row, latencyApplied=True,
                           latencyAppliedAt=datetime.now(timezone.utc).isoformat())
        for ops in group:
            job = ScenarioJob(context.kube_cache, ops.row)
            await save(ops.row, **await ops.probe())
            await save(ops.row, trafficLaunchPending=True, trafficStopped=False)
            await save(ops.row, **await job.start())
            await save(ops.row, **await job.first_interval())
            await save(ops.row, state='traffic-active', step='traffic-active', reason=None)
            direct.monitor(run, ops.row)

    changed = {}
    recovering = False

    async def rollback():
        errors = []
        for ue, previous in reversed(changed.items()):
            try:
                async with context.resource_locks.hold('ue:' + ue, timeout=None):
                    group = await load(ue)
                    try:
                        await move(group, previous)
                    except Exception as error:
                        for ops in group:
                            await save(ops.row, state='failed', step='reroute', receiverVerified=False,
                                       reason=f'reroute rollback: {str(error) or type(error).__name__}')
                        raise
            except Exception as error:
                errors.append(f'{ue}: {str(error) or type(error).__name__}')
        if errors:
            raise RuntimeError('Reroute rollback failed: ' + '; '.join(errors))

    try:
        for ue in demands if restore is None else restore:
            async with context.resource_locks.hold('ue:' + ue, timeout=None):
                group = await load(ue)
                upf = plan(ue, group)
                if upf:
                    changed[ue] = group[0].row['upfId']
                    await move(group, upf)
    except (Exception, asyncio.CancelledError) as error:
        recovering = True
        failure = error
        task = asyncio.create_task(rollback())
        while not task.done():
            try:
                await asyncio.wait([task])
            except asyncio.CancelledError as cancelled:
                failure = cancelled
        if task.exception():
            raise task.exception() from failure
        raise failure
    return changed
