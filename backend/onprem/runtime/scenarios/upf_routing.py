import asyncio
import json
import logging
from datetime import datetime, timezone
from uuid import uuid4

import msgspec

from backend.onprem.core.errors import ApplicationError
from backend.onprem.core.time_codec import COMMISSION_MAX_AGE_SECONDS
from backend.onprem.domain.city.scenario import ScenarioDefinition
from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
from backend.onprem.domain.scenarios.assurance import assurance
from backend.onprem.domain.evidence.registration import ue_exited
from backend.onprem.runtime.resources.kube_cache import KubectlError, failure_category
from backend.onprem.runtime.scenarios.demand_resources import DemandResources
from backend.onprem.runtime.traffic.scenario_job import ScenarioJob
from backend.onprem.runtime.ue.scenario_latency import ScenarioLatency
from backend.onprem.runtime.ue.service_paths import evaluate_path, trial_supported
from backend.onprem.orchestration.observations.data_plane import enrich
from backend.onprem.orchestration.observations.network_state import network_state

LOG = logging.getLogger(__name__)


async def reroute(context, run, body, deployment, *, restore=None, control_revision=None):
    direct = context.round_coordinator.direct
    definition = msgspec.convert(body['cityScenarioDefinition'], type=ScenarioDefinition)
    participants = {u.ue_id: u for u in definition.participants}
    config = await asyncio.to_thread(context.city_observation_configuration.scenario_resources)
    latency = ScenarioLatency(context, direct.store, run)
    demands = {}
    for demand in definition.demands:
        demands.setdefault(demand.ue_id, []).append(demand)
    relief = set()  # UEs whose move is backed only by capacity evidence.
    canaries = set()  # UEs the approved change lists: each must move, or the change was a no-op.
    missed = {}  # demandId -> newest sample sequence when its evidence first failed to hold.

    async def load(ue):
        """This UE's resources; [] if the change does not list it, None if its evidence does not hold now."""
        current = await asyncio.to_thread(direct.store.current, run)
        if not current or current['stage'] != 'running' or (run in direct.stopping and restore is None and not recovering):
            raise RuntimeError('Rerouting requires a running round')
        rows = {r['demandId']: r for r in current['startupReceipt']['demands'] if r['ueId'] == ue}
        if restore is None and not recovering:
            decision = (current.get('aiDecisions') or [{}])[-1]
            options = decision.get('nfDeployment', {}).get('options', {}).get(deployment, [])
            planned = {key: path for change in options if change['replicas'] == 1
                       for key, path in change.get('projectedPaths', {}).items() if key in rows}
            if not planned:
                return []
            canaries.add(ue)
            if control_revision is not None and current.get('agentControlRevision', 0) != control_revision:
                raise ApplicationError(409, 'policy.authorization_stale', 'Agent control changed')
            latest = assurance(current, body['qualityTargets'])['demands']
            if all(latest[key]['status'] == 'met' for key in planned):
                raise ApplicationError(409, 'scenario.ai_canary_not_moved', 'Canary UE no longer needs to move')
            live = dict(demands={}, dataPlane={})
            if any(path.get('capacityTrial') for path in planned.values()):
                # Cached native evidence only (no I/O): stale or rebound reads come back unknown.
                live = network_state(context, body, current, None)
                enrich(context, current, live)
            # After a miss, only a newer sample than the one that missed may support the move.
            held = [path for key, path in planned.items()
                    if (latest[key].get('evidence') or {}).get('sequence', -1) > missed.get(key, -1)
                    and trial_supported(path, latest[key], live['demands'].get(key, {}), live['dataPlane'])]
            if not held:
                for key in planned:
                    missed.setdefault(key, max((s['sequence'] for s in current.get('recentIntervals', ())
                                                if s.get('demandId') == key), default=-1))
                return None
            relief.discard(ue)
            if all(path.get('capacityTrial') for path in held):
                relief.add(ue)
        services = {d.service_id for d in demands[ue]}
        return [DemandResources(context, run, d, participants[ue], rows[d.demand_id], config, services)
                for d in demands[ue] if d.demand_id in rows]

    def plan(ue, group):
        rows = [ops.row for ops in group]
        running = (len(rows) == len(demands[ue]) and all(r['state'] == 'traffic-active' for r in rows)
                   and len({(r.get('actualGnbId'), r.get('upfId')) for r in rows}) == 1)
        returned = False
        if restore is None:
            if (not running or rows[0]['upfId'] == deployment
                    or any(d.continuity_requirement != OBSERVE_CONTINUITY for d in demands[ue])):
                return None
        else:
            # An interrupted undo may have brought this UE back already; only proven rows count.
            returned = (running and rows[0]['upfId'] == restore[ue]
                        and all(r.get('receiverVerified') for r in rows))
            if not returned and (not running or rows[0]['upfId'] != deployment):
                raise RuntimeError(f'{ue} is not running on {deployment}')
        cell = next((c for c in group[0].eligible if c['id'] == rows[0]['actualGnbId']), None)
        if restore is not None:
            if not cell or ('readyUpfs' in cell and restore[ue] not in cell['readyUpfs']):
                raise RuntimeError(f'{ue} has no ready return path')
            return None if returned else restore[ue]
        # Fresh binding: every session established and receiver-verified on a still-running UE Pod.
        if not cell or not all(r.get('pduEstablished') and r.get('pduSessionId') and r.get('receiverVerified')
                               for r in rows):
            return None
        group[0].pod()
        for ops in group:
            def path(active, upf=None):
                return evaluate_path(ops.topology, ops.position, [active], ops.row['applicationSite'], [], 0,
                                     current_gnb=cell['id'], current_upf=upf)
            # 3GPP TS 23.501 §6.3.3 lets UPF selection weigh load; when to relieve is local policy.
            # A relief move pins the new slot and may tie on nominal RTT; an RTT move must be preferred and nearer.
            best = path(cell, deployment if ue in relief else None)
            old = path(dict(cell, readyUpfs=None), rows[0]['upfId'])
            if (best['selectedUpfId'] != deployment or best['selectedRttMs'] is None
                    or old['selectedRttMs'] is None or best['selectedRttMs'] > old['selectedRttMs']
                    or (ue not in relief and best['selectedRttMs'] == old['selectedRttMs'])):
                return None
        return deployment

    async def save(row, **patch):
        await direct.save(run, row['demandId'], **patch)
        row.update(patch)

    async def exited(row):
        pod = json.loads(await context.kube_cache.client.run(
            'get', 'pod', row['podName'], '--ignore-not-found', '-o', 'json') or 'null')
        return not pod or pod['metadata']['uid'] != row['podUid'] or ue_exited(pod)

    step = 'precheck'  # Fixed labels only: the one diagnostic a failed move may expose.

    async def move(group, upf):
        nonlocal step
        step = 'stop-traffic'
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
        step = 'ue-reconnect'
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
        await direct.publish_upf_health(run)  # The released session leaves its old UPF unproven at once.
        step = 'select-upf'
        await group[0].select_upf()
        step = 'pdu-session'
        for ops in group:
            with ops.session_binding() as establish:
                await save(ops.row, **await establish())
        step = 'latency'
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
        step = 'traffic-start'
        for ops in group:
            job = ScenarioJob(context.kube_cache, ops.row)
            await save(ops.row, **await ops.probe())
            await save(ops.row, trafficLaunchPending=True, trafficStopped=False)
            await save(ops.row, **await job.start())
            await save(ops.row, **await job.first_interval())
            await save(ops.row, state='traffic-active', step='traffic-active', reason=None)
            direct.monitor(run, ops.row)
        # TS 23.502 §4.3.2.2.1: verify the new bindings after traffic restarts to avoid extending the outage.
        await direct.publish_upf_health(run, read=True)

    changed = {}
    recovering = False

    def reason(error):
        if isinstance(error, KubectlError):
            return failure_category(error)
        return str(error) or type(error).__name__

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
                                       reason=f'reroute rollback: {reason(error)}')
                        raise
            except Exception as error:
                errors.append(f'{ue}: {reason(error)}')
        if errors:
            raise RuntimeError('Reroute rollback failed: ' + '; '.join(errors))

    try:
        for ue in demands if restore is None else restore:
            # Local policy: wait up to one evidence lifetime for the canary's cached prerequisites to return.
            until = asyncio.get_running_loop().time() + COMMISSION_MAX_AGE_SECONDS
            while True:
                async with context.resource_locks.hold('ue:' + ue, timeout=None):
                    step = 'precheck'
                    group = await load(ue)
                    upf = None if group is None else plan(ue, group)
                    if upf or ue not in canaries:
                        if upf and restore is None:
                            # Plan rows can be stale by now (N4 TOCTOU): prove both ends before stopping anything.
                            # Restore and rollback are not gated, so recovery cannot get stuck on this proof.
                            if not await group[0].proven_move(group, upf):
                                LOG.warning('Reroute skipped: UPF binding or target unproven')
                                break
                            # The proof awaited: the round and the grant must still hold.
                            latest = await asyncio.to_thread(direct.store.current, run)
                            if not latest or latest['stage'] != 'running' or run in direct.stopping:
                                raise RuntimeError('Rerouting requires a running round')
                            # A control switch voids the grant for further moves.
                            if control_revision is not None and latest.get('agentControlRevision', 0) != control_revision:
                                raise ApplicationError(409, 'policy.authorization_stale', 'Agent control changed')
                        if upf:
                            changed[ue] = group[0].row['upfId']
                            await move(group, upf)
                        break
                if asyncio.get_running_loop().time() >= until:
                    break
                await asyncio.sleep(1)  # Unlocked; load() re-checks round, stop and control on every pass.
                try:  # The wait must not outlive an agent's deactivation.
                    context.agent_registry.resolve('planner')
                    context.agent_registry.resolve('monitor')
                    context.agent_registry.executor_for('scale_nf')
                except (KeyError, PermissionError):
                    raise ApplicationError(403, 'policy.agent_unavailable', 'A required agent is not active') from None
            if restore is None and changed:
                break  # Local policy: one canary per change; measure it before any other reconnect.
        if restore is None and canaries and not changed:
            step = 'precheck'
            raise ApplicationError(409, 'scenario.ai_canary_not_moved',
                                   'Canary UE was not moved: its live prerequisites did not hold')
    except (Exception, asyncio.CancelledError) as error:
        recovering = True
        failure = error
        evidence = dict(step=step, category=failure_category(error))  # Read before rollback moves on.
        task = asyncio.create_task(rollback())
        while not task.done():
            try:
                await asyncio.wait([task])
            except asyncio.CancelledError as cancelled:
                failure = cancelled
        problem = task.exception()
        (problem or failure).reroute_evidence = dict(evidence, routesRestored=problem is None)
        if problem:
            raise problem from failure
        raise failure
    return changed
