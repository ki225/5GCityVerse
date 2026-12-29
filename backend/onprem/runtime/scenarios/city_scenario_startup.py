"""Run one task per demand and persist each step before advancing."""
import asyncio
import contextlib
import contextvars
import logging
import os
import time
from collections import defaultdict
from contextvars import Context
from backend.onprem.runtime.network_logs.collector import NetworkLogs
from functools import partial

import msgspec

from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
from backend.onprem.domain.intents.management_goals import startup_contention
from backend.onprem.domain.scenarios.lifecycle import round_released
from backend.onprem.domain.scenarios.management_report import startup_proven, upf_health
from backend.onprem.storage.core.connection import OperationalError, SQLITE_BUSY, SQLITE_LOCKED
from backend.onprem.domain.city.scenario import ScenarioDefinition
from backend.onprem.domain.evidence.registration import ue_exited
from backend.onprem.orchestration.observations.data_plane import (
    EVIDENCE_INTERVAL_SECONDS, SMF_REFRESH_SECONDS, _age, _cached_smf_view, close_streams, closing_summary, collect,
    collect_core, collect_paths)
from backend.onprem.intents.planning import scenario_tasks
from backend.onprem.runtime.scenarios import pcc
from backend.onprem.runtime.resources.kube_cache import TRANSIENT_FAILURES, KubectlError, failure_category
from backend.onprem.runtime.resources.upf_control import SmfUpfClient
from backend.onprem.runtime.scenarios.decision_actions import (
    DecisionActions, restore_scale, scale_debts, scale_options)
from backend.onprem.runtime.scenarios.demand_resources import DemandResources, labels
from backend.onprem.runtime.traffic.scenario_job import ScenarioJob, echo_profile
from backend.onprem.runtime.ue.direct_gnb import ready_upfs
from backend.onprem.runtime.ue.scenario_latency import ScenarioLatency
from backend.onprem.storage.scenario.direct_rounds import DirectRounds


LOG = logging.getLogger(__name__)
# Local policy: the direct QER cap is removed, so an earlier written or uncertain cap stays unproven.
_LEGACY_CAP = ('Session-AMBR cap of the removed direct QER path was written or is uncertain; '
               'it cannot be verified or restored here')


class _Stopped(Exception):
    """A step was never attempted because the round is ending."""


class CityScenarioExecution:
    def __init__(self, coordinator):
        self.coordinator = coordinator
        self.context = coordinator.context
        commission = getattr(self.context, 'bootstrap_commission', None)
        slots = commission.compiled['city'].get('upfs', ()) if commission else ()
        from backend.onprem.orchestration.observations.metrics import capture
        self.store = DirectRounds(coordinator.schedule, {s['name']: s['site'] for s in slots},
                                  capture=lambda value, stage: capture(self.context, value, stage))
        self.network_logs = NetworkLogs(self.context, self.store)
        self.monitors = {}
        self.samplers = {}
        self.evidence = {}
        self.smf_views = {}  # Shared by every round, so each UPF keeps one SMF read budget.
        self.evidence_limit = asyncio.Semaphore(4)
        self.health_lock = asyncio.Lock()
        self.checked_interfaces = {}
        self.tc_streams = {}  # (pod, uid, container, status call) -> resident tc readback exec
        self.stopping = set()
        # Background UPF windows for new-session choice, so that it never reads on demand.
        self.paths = dict(upf={}, smf=self.smf_views, streams={})
        self.path_task = None
        self.path_wake = asyncio.Event()

    async def journal(self, run, kind, text, **fields):
        """Append a round event; a journal write never breaks the operation it describes."""
        try:
            await asyncio.to_thread(self.store.emit, run, kind, text, **fields)
        except Exception as error:
            LOG.warning('Round %s event %s not journaled: %s', run, kind, error)

    def start_paths(self):
        if not self.path_task or self.path_task.done():
            self.path_task = asyncio.create_task(self._sample_paths(), context=contextvars.Context())

    async def close_paths(self):
        if self.path_task:
            self.path_task.cancel()
            await asyncio.gather(self.path_task, return_exceptions=True)
            self.path_task = None

    async def _sample_paths(self):
        loop = asyncio.get_running_loop()
        try:
            while True:
                self.path_wake.clear()
                started = loop.time()
                try:
                    slots = self.context.bootstrap_commission.compiled['city']['upfs']
                    # A live round sampler's recent window is not read a second time.
                    covered = {name for run, cache in self.evidence.items()
                               if run in self.samplers and not self.samplers[run].done()
                               for name, entry in cache['upf'].items()
                               if time.time() - entry[0] < EVIDENCE_INTERVAL_SECONDS * 1.5}
                    await collect_paths(self.context, self.paths,
                                        ready_upfs(slots, self.context.kube_cache.list('Pod')),
                                        covered, self.evidence_limit)
                except Exception as error:  # Entries age out; the error text may hold identities.
                    LOG.warning('UPF path sampling: %s', type(error).__name__)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.path_wake.wait(),
                                           max(1, started + EVIDENCE_INTERVAL_SECONDS - loop.time()))
        finally:
            await close_streams(self.paths)

    def latest_paths(self, names):
        """The newest cached window per UPF, from the background or a round sampler."""
        found = {}
        for cache in (self.paths, *self.evidence.values()):
            for name in names:
                entry = cache['upf'].get(name)
                if entry and (name not in found or entry[0] > found[name][0]):
                    found[name] = entry
        return found

    async def path_samples(self, names, *, since=0):
        """Wait, bounded, for the producer only; missing or old evidence stays missing.

        `since` asks for windows started after a path change and does not wait for SMF views.
        """
        def fresh(at):
            return _age(at, time.time())['freshness'] == 'fresh'

        def ready():
            windows = self.latest_paths(names)
            return all(name in windows and windows[name][0] >= since and fresh(windows[name][0])
                       and (since or 'sample' in self.smf_views.get(name, ())
                            and fresh(self.smf_views[name]['sample'][0])) for name in names)

        if self.path_task and not self.path_task.done() and not ready():
            self.path_wake.set()
            with contextlib.suppress(TimeoutError):
                # Local bound inside the caller's 15 s choice deadline, leaving time for the model.
                async with asyncio.timeout(7):
                    while not ready():
                        await asyncio.sleep(.2)
        return self.latest_paths(names)

    async def save(self, run, demand=None, **patch):
        task = asyncio.create_task(asyncio.to_thread(self.store.update, run, demand=demand, **patch))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise

    async def _startable(self, run, revision):
        """The stored round while it is still the unchanged, automatic startup that opted in; else None."""
        latest = await asyncio.to_thread(self.store.current, run)
        if (latest and run not in self.stopping and latest['stage'] == 'starting'
                and latest.get('agentMode') != 'manual' and latest.get('agentControlRevision', 0) == revision):
            return latest
        return None

    async def _startup_safe(self, config, name):
        """Fresh proof that one associated UPF is ready and neither it nor the spare `name` holds a session."""
        cache, smf = self.context.kube_cache, config['sessions']
        if 'Pod' not in cache.synced or 'Pod' in cache.errors:
            return False
        ready = ready_upfs(self.context.bootstrap_commission.compiled['city']['upfs'], cache.list('Pod'))
        if len(ready) != 1 or ready[0] == name or not {ready[0], name} <= set(smf['targets']):
            return False
        client = SmfUpfClient(smf['smfOrigin'], timeout=min(smf['requestTimeoutSeconds'], 5))
        primary, spare, census = await asyncio.gather(
            asyncio.to_thread(client.upf_view, ready[0]), asyncio.to_thread(client.upf_view, name),
            asyncio.to_thread(client.session_inventory))
        # TS 23.501 §6.3.3 (UPF selection), TS 29.244 §6.2.6 (N4 association) and §6.3 (per-UPF PFCP sessions).
        # Local policy: require an empty SM context census too; the spare need not be associated yet.
        return (not census
                and all(primary[k] for k in ('complete', 'registered', 'pfcp_associated', 'accepting',
                                             'services_complete'))
                and spare['complete'] and all(view.get(k) == [] for view in (primary, spare) for k in (
                    'sessions', 'inflight_session_keys', 'active_session_keys', 'active_pfcp_seids')))

    async def _startup_candidate(self, config, definition):
        """Local heuristic: the first commissioned zero-replica central UPF slot, or None without proof."""
        try:
            if len({d.ue_id for d in definition.demands}) < 2:
                return None
            compiled = self.context.bootstrap_commission.compiled
            runner = self.context.intent_service.scenario_iteration_runner
            options = scale_options(self.context, runner.providers)
            name = min((s['name'] for s in compiled['city']['upfs']
                        if s['replicas'] == 0 and s['site'] == compiled['bootstrap']['centralSiteId']
                        and 1 in options.get(s['name'], ())), default=None)
            if name:
                async with asyncio.timeout(10):
                    if await self._startup_safe(config, name):
                        return dict(name=name)
        except Exception as error:  # Unknown is never eligible; the error text may hold identities.
            LOG.warning('Startup UPF unavailable: %s', type(error).__name__)
        return None

    async def _start_upf(self, run, body, config, plan, samples, wire):
        """Authorise and start the one spare UPF; `plan['startup']` is its durable cleanup record."""
        startup = plan['startup']
        choice = startup['choice']
        dispatched = False

        async def persist(**patch):
            startup.update(patch)
            await self.save(run, initialUpfPlan=plan)

        async def approval(*_, **__):
            raise RuntimeError('A startup UPF never waits for approval')

        try:
            runner = self.context.intent_service.scenario_iteration_runner
            grant, _ = await runner.authorization.authorize(
                run, run + ':startup-upf', body, choice, lambda: runner.catalog, approval)
            await persist(deploymentBefore=list(grant['deployment']))  # Durable before any write.

            async def recheck():
                safe = await self._startup_safe(config, choice['deployment'])
                fresh = await self._startable(run, startup['controlRevision'])
                if not safe or not fresh:
                    raise RuntimeError('Startup UPF preconditions changed')
                runner.authorization.recheck(run, body, fresh, choice, lambda: runner.catalog, grant)
                if plan['reason'] == 'model':
                    from backend.onprem.orchestration.managed_rounds.initial_upf import startup_needed
                    samples.update(self.latest_paths(list(samples)))  # Cached; may be newer than at the choice.
                    if not startup_needed(self.context, samples, wire):
                        raise RuntimeError('Startup UPF is no longer needed')

            actions = DecisionActions(self.context, runner.providers, recheck=recheck,
                                      deployment=grant['deployment'], control_revision=startup['controlRevision'])
            dispatched = True
            result = await actions.scale(choice, run=run, body=body, startup=True)
        except (Exception, asyncio.CancelledError) as error:
            evidence = (getattr(error, 'safe_evidence', None) if dispatched
                        else dict(status='skipped', written=False))
            patch = dict(status='skipped' if evidence and evidence.get('written') is False else 'failed',
                         reason=type(error).__name__)
            if evidence is not None:  # Without it, cleanup treats the change as unproven.
                patch['diagnostic'] = evidence
            self.smf_views.pop(choice['deployment'], None)
            await persist(**patch)
            if isinstance(error, asyncio.CancelledError):
                raise
            return
        self.smf_views.pop(choice['deployment'], None)
        await persist(status='applied', readback=result)

    async def execute(self, body, queue, *, reconcile=False, retry_failed=False):
        definition = msgspec.convert(body['cityScenarioDefinition'], type=ScenarioDefinition)
        participants = {u.ue_id: u for u in definition.participants}
        run = definition.scenario_run_id
        try:
            config = await asyncio.to_thread(self.context.city_observation_configuration.scenario_resources)
            catalog = config['applications']
            setup_error = None
        except (OSError, RuntimeError, ValueError, KeyError, TypeError, AttributeError) as error:
            config, catalog = {}, {'profileBindings': {}}
            setup_error = str(error) or type(error).__name__
        # Local policy: an authorised PCC trial (TS 29.514 §4.2.2 N5) never runs silently without its PCF.
        goals = body.get('managementGoals') or {}
        if goals.get('qosPolicy') and not os.environ.get('CITYVERSE_PCF_ORIGIN'):
            setup_error = setup_error or 'Dynamic PCC is not commissioned'
        if 'sessionAmbrKbps' in goals:  # A stored round never resumes or converts to another policy.
            setup_error = 'sessionAmbrKbps is retired; this round cannot resume, end it'
        slots = defaultdict(list)
        for slot, pin in sorted(catalog['profileBindings'].items(), reverse=True):
            slots[pin['ref']].append(slot)
        services = defaultdict(set)
        initial = []
        for demand in definition.demands:
            services[demand.ue_id].add(demand.service_id)
            pool = slots[demand.application_profile_ref]
            token = digest([run, demand.demand_id])[:40]
            initial.append(dict(demandId=demand.demand_id, ueId=demand.ue_id,
                **participants[demand.ue_id].public_position(), serviceId=demand.service_id, jobId=token, state='waiting',
                slotId=pool.pop() if pool else None, applicationInstanceId='app-' + token,
                registered=False, pduEstablished=False, trafficStarted=False, receiverVerified=False,
                subIntentTasks=scenario_tasks.plan()))
        current = await asyncio.to_thread(self.store.begin, body, queue, initial)
        if not current or round_released(current) or current['stage'] == 'cleaning':
            return current
        await self.network_logs.start(run)
        rows = current['startupReceipt']['demands']
        by_id = {r['demandId']: r for r in rows}
        latency = ScenarioLatency(self.context, self.store, run)

        deferred_failures = {}
        selection = goals.get('initialUpfSelection')
        plan = current.get('initialUpfPlan')
        samples, wire = {}, {}
        rates = {}
        if selection == 'agent' and not setup_error:
            from backend.onprem.orchestration.managed_rounds.initial_upf import estimated_egress, offered_rates
            try:
                rates = offered_rates(definition, body, self.coordinator.city_workload_policy)
                wire = estimated_egress(rates, rows, catalog, body, reconcile)
            except (ValueError, KeyError, RuntimeError):
                rates = {}  # The normal per-demand profile check reports the failure; never guess a rate.
        if selection and not plan and not setup_error:
            # Opt-in for this one pre-start change only; it grants no ongoing scaling or reconnection.
            opted = (goals.get('allowStartupUpf') is True and selection in ('fixed', 'agent')
                     and goals.get('allowScaling') is False and goals.get('allowReconnect') is False
                     and (not goals.get('qosPolicy') or startup_contention(goals))
                     and not reconcile and current.get('agentMode') != 'manual')
            candidate = await self._startup_candidate(config, definition) if opted else None
            if selection == 'fixed':
                plan = dict(strategy='sessions', reason='fixed')
                if candidate:
                    plan['startupTarget'] = candidate['name']
            elif reconcile or current.get('agentMode') == 'manual':
                plan = dict(strategy='preferred', reason='interrupted')
            else:
                from backend.onprem.orchestration.managed_rounds.initial_upf import choose
                try:
                    async with asyncio.timeout(15):
                        extra = dict(startup=candidate, wire=wire) if opted else {}
                        plan = await choose(self.context, rates, goals['objective'], samples, **extra)
                except TimeoutError:
                    plan = dict(strategy='preferred', reason='timeout')
                latest = await asyncio.to_thread(self.store.current, run)
                if (not latest or run in self.stopping or latest['stage'] != 'starting'
                        or latest.get('agentMode') == 'manual'
                        or latest.get('agentControlRevision') != current.get('agentControlRevision')):
                    plan = dict(strategy='preferred', reason='interrupted')
            revision = current.get('agentControlRevision', 0)
            start = (candidate and plan.get('startupTarget') == candidate['name']
                     and (plan['strategy'], plan['reason']) in (('sessions', 'fixed'), ('offered', 'model'))
                     and await self._startable(run, revision))
            if start:
                plan = dict(plan, startup=dict(status='pending', controlRevision=revision,
                    choice=dict(kind='scale_nf', deployment=candidate['name'], replicas=1)))
            else:
                plan.pop('startupTarget', None)
            await self.save(run, initialUpfPlan=plan)
            if start:
                await self._start_upf(run, body, config, plan, samples, wire)
                if plan['strategy'] == 'offered' and plan['startup']['status'] == 'applied':
                    # Local policy: pre-expansion samples predate the new path; wait for newer ones of all paths.
                    samples.update(await self.path_samples({*samples, candidate['name']}, since=time.time()))
        # Local policy: a spare whose write is neither proven nor proven absent or undone is never adopted.
        if plan and not startup_proven(plan):
            setup_error = setup_error or 'Startup UPF change is unproven; end this round'
        strategy = (plan or {}).get('strategy')
        # Any authorised initial placement, a hold included, proves the UPF of each new session.
        peers = rows if goals.get('allowScaling') and not goals.get('qosPolicy') or selection else None
        if strategy != 'offered':
            rates = {}
        upf_views = {}

        def limits(name, assigned, ue):
            from backend.onprem.orchestration.managed_rounds.initial_upf import path_load, pressure
            load = path_load(self.context.kube_cache, samples, name)
            # None age: no usable reading. An age without a ceiling: measured, limit unknown (not unlimited).
            return dict(pressure(load.get('ceilingBps'), wire, assigned, ue),
                        egressObservedAgeSeconds=load.get('ageSeconds'))

        async def worker(demand):
            row = by_id[demand.demand_id]
            if current['stage'] == 'running' and row['state'] != 'failed':
                return
            if row['state'] == 'failed' and not retry_failed:
                return
            step = 'placement'
            failed_probe = {}
            row['subIntentTasks'] = scenario_tasks.plan(row.get('completedSteps', ()), row.get('subIntentTasks'))
            async def save(**patch):
                try:
                    await self.save(run, demand.demand_id, **patch)
                except asyncio.CancelledError:
                    row.update(patch)
                    raise
                row.update(patch)

            async def skip(label):
                if row['subIntentTasks'][label]['outcome'] not in scenario_tasks.SATISFIED:
                    await save(subIntentTasks=scenario_tasks.mark(row['subIntentTasks'], label, 'skipped'))

            async def native(label, operation):
                nonlocal step
                step = label
                completed = row.get('completedSteps', [])
                repeat_selection = label == 'pdu-selection' and 'session-active' not in completed
                if reconcile and label in completed and not repeat_selection and label not in ('traffic-active', 'traffic-started'):
                    return
                pending = dict(subIntentTasks=scenario_tasks.start(row['subIntentTasks'], label))
                if label == 'traffic-started':
                    pending['trafficLaunchPending'] = True
                await save(**pending)
                attempts = 1 if label in ('traffic-active', 'reattach') else 3
                probe = {}  # Local diagnostics: bounded values only, filled for probe-verified.
                for attempt in range(attempts):
                    if run in self.stopping:
                        # After a failed attempt the stop must not hide that failure.
                        raise (RuntimeError if attempt else _Stopped)('Round is ending')
                    try:
                        result = await operation()
                        if label == 'probe-verified':
                            probe = dict(probeAttempts=attempt + 1)  # A retry keeps the stored failure.
                            if not attempt:
                                probe['probeLastFailure'] = None
                        break
                    except Exception as exc:
                        if label == 'probe-verified':
                            if isinstance(exc, KubectlError) and str(exc) == 'command terminated with exit code 1':
                                failure = 'ping_exit_1'
                            elif isinstance(exc, asyncio.TimeoutError) or (
                                    # kube_cache raises `from None`, which still keeps __context__.
                                    isinstance(exc, KubectlError) and isinstance(exc.__context__, TimeoutError)):
                                failure = 'timeout'
                            else:
                                failure = 'verification_error'
                            probe = dict(probeAttempts=attempt + 1, probeLastFailure=failure)
                        if attempt + 1 == attempts:
                            failed_probe.update(probe)
                            raise
                        await save(step=label, state='retrying', reason=f'{label}: {str(exc) or type(exc).__name__}',
                                   **probe)
                        await asyncio.sleep(2)
                await save(step=label, state=label, reason=None, completedSteps=list(dict.fromkeys([*completed, label])),
                           subIntentTasks=scenario_tasks.mark(row['subIntentTasks'], label, 'completed'),
                           **probe, **(result or {}))

            try:
                async with self.context.resource_locks.hold('ue:' + demand.ue_id, timeout=None):
                    if setup_error:
                        step = 'configuration'
                        raise RuntimeError(setup_error)
                    ops = DemandResources(self.context, run, demand, participants[demand.ue_id], row, config,
                                          services[demand.ue_id], peers=peers, views=upf_views, rates=rates,
                                          limits=limits if samples else None, prefer=strategy == 'preferred')
                    if not ops.target:
                        raise RuntimeError(f'{demand.ue_id} has no ready gNB in range supporting the requested services')
                    job = ScenarioJob(self.context.kube_cache, row)
                    target = ops.target['id']
                    completed = row.get('completedSteps', ())
                    if (reconcile and 'placement' in completed and
                            (row.get('expectedGnbId') != target or
                             'pdu-selection' in completed and row.get('actualGnbId') != target)):
                        await save(expectedGnbId=target)
                        raise RuntimeError('Saved placement does not match the frozen position')
                    if reconcile and row.get('podUid'):
                        await self.context.kube_cache.wait_for(lambda c: {'Pod','Service'} <= c.synced, 15)
                        if row.get('expectedGnbId') == row.get('actualGnbId'):
                            ops.pod()
                        for kind in ('Pod', 'Service'):
                            uid = row.get('application' + kind + 'Uid')
                            if uid and not self.context.kube_cache.get(kind, row['applicationInstanceId'], uid=uid):
                                step = 'application-' + kind.lower()
                                raise RuntimeError(f'Saved {kind} incarnation {uid} is missing')
                    if row.get('receiverVerified') and row['state'] == 'traffic-active':
                        if reconcile:
                            await native('traffic-started', job.start)
                            await native('traffic-active', job.first_interval)
                        self.monitor(run, row)
                        return
                    if not row.get('slotId'):
                        step = 'application-slot'
                        raise ValueError('No application slot for ' + demand.application_profile_ref)
                    step = 'traffic-profile'
                    traffic, _, _ = self.coordinator.city_workload_policy(definition, demand, body)
                    direction = {'uplink': 'ul', 'downlink': 'dl', 'bidirectional': 'bidirectional'}[traffic.direction]
                    await save(direction=direction,
                               offeredBps=demand.traffic_bps, expectedGnbId=target)
                    await native('placement', ops.placement)
                    if row['expectedGnbId'] != row.get('actualGnbId'):
                        step = 'reattach'
                        # FRU has no Xn handover (3GPP TS 23.502 §4.9.1.2; TS 38.300 §9.2.3.2.1) or
                        # N2 handover (TS 23.502 §4.9.1.3). Local policy: never replace the UE Pod when any
                        # of its demands requires more than observation, since that breaks the connection.
                        if any(d.ue_id == demand.ue_id and d.continuity_requirement != OBSERVE_CONTINUITY
                               for d in definition.demands):
                            raise RuntimeError('嚴格連線保持：跨站需重新註冊（不支援換手），已阻擋')
                        # One replacement affects every demand of this UE.
                        for other in rows:
                            if other['ueId'] == demand.ue_id:
                                patch = dict(previousGnbId=row.get('previousGnbId'), reattachStarted=True)
                                await self.save(run, other['demandId'], **patch)
                                other.update(patch)
                        await save(step=step, state=step, reason=None, actualGnbId=None, registered=False)
                        try:
                            await native(step, ops.reattach)
                        except (Exception, asyncio.CancelledError):
                            await save(**ops.resident_readback())
                            raise
                    else:
                        await skip('reattach')
                    await native('pdu-selection', ops.select_upf)
                    with ops.session_binding() as establish:
                        await native('session-active', establish)
                    for kind in ('Pod', 'Service'):
                        await native('application-' + kind.lower(), partial(ops.create, kind))
                    # Only a new round may lighten an old commission's probe; recovery keeps the commissioned one.
                    await native('application-ready', partial(
                        ops.ready, targets=body.get('qualityTargets', {}).get(demand.demand_id, ()), new=not reconcile))
                    if latency.enabled:
                        async def shape():
                            targets = latency.targets(row)
                            await save(latencyTargets=targets)
                            await latency.reconcile(targets)
                            from datetime import datetime, timezone
                            return dict(latencyApplied=True, latencyAppliedAt=datetime.now(timezone.utc).isoformat())
                        await native('latency-applied', shape)
                    else:
                        await skip('latency-applied')
                    await native('probe-verified', ops.probe)
                    await native('traffic-started', job.start)
                    await native('traffic-active', job.first_interval)
                    self.monitor(run, row)
            except asyncio.CancelledError:
                try:
                    await save(subIntentTasks=scenario_tasks.stop(row['subIntentTasks'], step, canceled=True))
                except Exception as write_error:
                    LOG.warning('Could not save canceled demand %s/%s: %s', run, demand.demand_id, write_error)
                raise
            except _Stopped:
                cancelled = dict(state='cancelled', step=step, receiverVerified=False, reason=None,
                                 subIntentTasks=scenario_tasks.stop(row['subIntentTasks'], step, canceled=True))
                try:
                    await save(**cancelled)
                except Exception as write_error:
                    LOG.warning('Deferring canceled demand %s/%s to round finalization: %s',
                                run, demand.demand_id, write_error)
                    row.update(cancelled)
                    deferred_failures[demand.demand_id] = cancelled
            except Exception as error:
                detail = ' '.join([getattr(error, 'operation_step', ''), str(error) or type(error).__name__,
                                   *getattr(error, '__notes__', ())]).strip()
                failure = dict(state='failed', step=step, receiverVerified=False, reason=f'{step}: {detail}',
                               subIntentTasks=scenario_tasks.stop(row['subIntentTasks'], step,
                                                                  canceled=run in self.stopping), **failed_probe)
                try:
                    await save(**failure)
                except Exception as write_error:
                    LOG.warning('Deferring failed demand %s/%s to round finalization: %s',
                                run, demand.demand_id, write_error)
                    row.update(failure)
                    deferred_failures[demand.demand_id] = failure

        await asyncio.gather(*(worker(demand) for demand in definition.demands))
        stage = 'running' if current['stage'] == 'running' or any(
            r['state'] == 'traffic-active' for r in rows) else 'failed'
        errors = [r['reason'] for r in rows if r.get('state') == 'failed']
        if stage == 'failed' and not errors and any(r.get('state') == 'cancelled' for r in rows):
            stage = 'cleaning'  # A stopped startup is not a failure; end() is waiting to clean it.
        while True:
            try:
                return await self.save(run, stage=stage, errors=errors, deferred_failures=deferred_failures,
                                       executionOutcome='failed' if stage == 'failed' else None)
            except (TimeoutError, OperationalError) as error:
                LOG.warning('Could not finalize round %s: %s', run, error)
                code = getattr(error, 'sqlite_errorcode', 0) & 255
                if isinstance(error, OperationalError) and code not in (SQLITE_BUSY, SQLITE_LOCKED):
                    raise
                await asyncio.sleep(2)

    async def sample_evidence(self, run):
        cache = self.evidence.setdefault(run, dict(ue={}, upf={}, gnb={}, smf=self.smf_views))
        try:
            await self._sample_passes(run, cache)
        finally:  # The resident sampling execs never outlive their sampler.
            await close_streams(cache)

    async def _sample_passes(self, run, cache):
        wake = cache.setdefault('wake', asyncio.Event())
        loop = asyncio.get_running_loop()
        while True:
            wake.clear()
            started, read_at = loop.time(), time.time()
            try:
                current = await asyncio.to_thread(self.store.current, run)
                if not current or current['stage'] not in ('starting', 'running') or run in self.stopping:
                    return
                demands = current['startupReceipt']['demands']
                if current['stage'] == 'starting':
                    # Sample the full set of bound sessions during the last UE's first receiver window.
                    rows = [r for r in demands if r['state'] not in ('failed', 'cancelled')]
                    if any(r['state'] not in ('traffic-started', 'traffic-active') for r in rows):
                        await asyncio.sleep(1)
                        continue
                else:
                    rows = [r for r in demands
                            if r['state'] == 'traffic-active' and (run, r['demandId']) in self.monitors]
                async with asyncio.TaskGroup() as group:
                    group.create_task(collect(self.context, rows, cache, self.evidence_limit))
                    if current.get('decisionPolicy') == 'negotiate':
                        group.create_task(collect_core(self.context, rows, cache))
                await self._record_upf_health(run, cache, read_at, current)
            except Exception as error:  # Entries age out; the error text may hold identities.
                LOG.warning('Round %s evidence sampling: %s', run, type(error).__name__)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(wake.wait(), max(1, started + EVIDENCE_INTERVAL_SECONDS - loop.time()))

    async def publish_upf_health(self, run, *, read=False):
        """Session bindings changed: show the change now and have the sampler re-read those UPFs.

        `read` also re-reads every serving UPF, in case a background pass recorded the binding first.
        """
        try:
            cache = self.evidence.setdefault(run, dict(ue={}, upf={}, gnb={}, smf=self.smf_views))
            before = dict(cache.get('bindings', {}))
            serving = await self._record_upf_health(run, cache, time.time())
            after = cache.get('bindings', {})
            changed = {name for name in {*before, *after} if before.get(name) != after.get(name)}
            for name in changed | (serving if read else set()):
                if name in cache['smf']:  # Also makes a read already in flight discard its result.
                    cache['smf'][name]['triedAt'] = 0
            if 'wake' in cache:
                cache['wake'].set()
        except Exception as error:  # Never fails the reroute; the error text may hold identities.
            LOG.warning('Round %s UPF health refresh: %s', run, type(error).__name__)

    async def _record_upf_health(self, run, cache, read_at, seen=None):
        """Summarise the cached SMF reads of serving UPFs.

        A changed binding is stored at once, anything else at most once per SMF refresh. Returns the serving UPFs.
        """
        # A reroute supersedes any older background pass. Reuse the normal sampler's snapshot.
        async with self.health_lock:
            if seen is not None and read_at <= cache.get('bindingChangeAt', 0):
                return set()
            if seen is None:
                cache['bindingChangeAt'] = time.time()
            current = seen if seen is not None else await asyncio.to_thread(self.store.current, run)
            if (not current or 'managementReport' not in current or run in self.stopping
                    or current['stage'] not in ('starting', 'running')):
                return set()
            return await self._store_upf_health(run, current, cache, read_at, seen)

    @staticmethod
    def _bound_sessions(current):
        """Local rule: membership is the established sessions, whether or not their traffic is running."""
        bound = defaultdict(set)
        for r in current['startupReceipt']['demands'] if current else ():
            if (r['state'] not in ('failed', 'cancelled') and r.get('pduEstablished')
                    and r.get('pduSessionId') and r.get('upfId')):
                bound[r['upfId']].add((r['demandId'], r.get('podUid'), r['pduSessionId']))
        return bound

    async def _store_upf_health(self, run, current, cache, read_at, seen):
        bound, before = self._bound_sessions(current), self._bound_sessions(seen)
        stored = current.get('upfHealth', [])
        health = cache.setdefault('health', {row['upf']: row for row in stored})
        bindings = cache.setdefault('bindings', {})
        serving = set(bound)
        changed = set(health) != serving
        for name in set(health) - serving:  # History keeps only a seen loss and claims no current state.
            if health[name]['lossObserved']:
                health[name] = dict(health[name], status='unknown', sessionCount=None, accepting=None)
            else:
                del health[name]
        for name in serving:
            sessions = bound[name]
            if bindings.get(name, (None,))[0] != sessions:
                # A binding that changed during the SMF reads is proven only by a later read.
                bindings[name] = sessions, read_at if before.get(name) == sessions else time.time()
                changed = True
            view = _cached_smf_view(self.context.kube_cache, cache['smf'].get(name), name, time.time())
            # Local rule: an SMF list shorter than this round's sessions on the UPF contradicts them.
            count = view.get('sessionCount')
            if type(count) is int and count < len({s[1:] for s in sessions}):
                view = dict(view, reason='binding_mismatch')
            health[name] = upf_health(name, view, bindings[name][1], health.get(name))
        for name in set(bindings) - serving:  # A UPF that is joined again must be proven again.
            del bindings[name]
        values = [health[name] for name in sorted(health)]
        if values != stored and (changed or time.time() - cache.get('healthSavedAt', 0) >= SMF_REFRESH_SECONDS
                                 # A fresh proof of a UPF last stored as unknown is not delayed either.
                                 or any(v['sessionCount'] is not None and o['sessionCount'] is None
                                        for v in values for o in stored if o['upf'] == v['upf'])):
            cache['healthSavedAt'] = time.time()
            await self.save(run, upfHealth=values)
        return serving

    def monitor(self, run, row):
        if run not in self.samplers or self.samplers[run].done():
            self.samplers[run] = asyncio.create_task(self.sample_evidence(run), context=contextvars.Context())
        key = run, row['demandId']
        if key in self.monitors and not self.monitors[key].done():
            return
        async def sample():
            job = ScenarioJob(self.context.kube_cache, row)
            async with job.monitoring():
                await monitor(job)

        async def monitor(job):
            # P2 running snapshots predate persistence of the echo profile.
            if 'echoProfile' not in row:
                try:
                    config = await asyncio.to_thread(self.context.city_observation_configuration.scenario_resources)
                    apps = config['applications']
                    template = apps['templates'][apps['slots'][row['slotId']]['template_id']]
                    row['echoProfile'] = echo_profile(template)
                    await self.save(run, row['demandId'], echoProfile=row['echoProfile'])
                except (OSError, ValueError, KeyError, RuntimeError) as error:
                    LOG.warning('Round %s demand %s echo profile: %s', run, row['demandId'], error)
            latency = ScenarioLatency(self.context, self.store, run) if row.get('latencyTargets') else None
            verify_at = 0
            unverified = None  # Latency readback failure; samples taken meanwhile are not usable evidence.
            def ends(report):
                return [s['receiverInterval']['end'] for s in (report, report.get('downlink')) if s]
            previous = ends(row.get('receiverMeasurement') or {})
            missed = 0
            loop = asyncio.get_running_loop()
            next_sample = loop.time()
            while True:
                await asyncio.sleep(max(0, next_sample - loop.time()))
                next_sample = loop.time() + 5
                try:
                    if latency and asyncio.get_running_loop().time() >= verify_at:
                        try:
                            verified = await latency.verify(row, self.checked_interfaces)
                        except Exception as error:
                            next_sample = loop.time() + 5
                            await self.save(run, row['demandId'], latencyApplied=False)
                            # A slow or dropped tc read says nothing about the receiver; keep sampling it.
                            if failure_category(error) not in TRANSIENT_FAILURES:
                                raise
                            unverified = 'Latency unverified: tc readback ' + failure_category(error)
                            LOG.warning('Receiver monitor %s/%s: %s', run, row['demandId'], unverified)
                            await self.save(run, row['demandId'], measurementError=unverified)
                        else:
                            unverified = None
                            await self.save(run, row['demandId'], **verified)
                            verify_at = loop.time() + 15
                    result = await job.sample(probe=True)
                    if result is None or any(new <= old for new, old in zip(ends(result), previous)):
                        if missed == 1:
                            await self.save(run, row['demandId'], measurementError='No new receiver interval')
                        missed += 1
                        continue
                    await self.save(run, row['demandId'], receiverMeasurement=result,
                                    workloadReports=[result], measurementError=unverified)
                    missed = 0
                    previous = ends(result)
                except Exception as error:
                    LOG.warning('Receiver monitor %s/%s: %s', run, row['demandId'], error)
                    await self._save_monitor_error(run, row, str(error) or type(error).__name__)
        self.monitors[key] = asyncio.create_task(sample(), context=Context())

    async def _save_monitor_error(self, run, row, message):
        try:
            await self.save(run, row['demandId'], measurementError=message)
        except Exception as write_error:
            LOG.warning('Could not save monitor error for %s/%s: %s', run, row['demandId'], write_error)

    async def stop_monitor(self, run, demand):
        task = self.monitors.pop((run, demand), None)
        tasks = [task] if task is not None else []
        if not any(k[0] == run for k in self.monitors):
            self.evidence.pop(run, None)
            if run in self.samplers:
                tasks.append(self.samplers.pop(run))
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if not self.monitors:
            await self._close_tc_streams()

    async def _close_tc_streams(self):
        """A stream another run still needs is simply reopened by its next read."""
        for key in list(self.tc_streams):
            # Never close under a reader: its read holds this Pod lock.
            async with self.context.resource_locks.hold(f'iface:{key[0]}'):
                entry = self.tc_streams.pop(key, None)
                if entry:
                    await entry[0].aclose()

    async def close_monitors(self, run=None):
        self.checked_interfaces.clear()
        tasks = [self.monitors.pop(k) for k in list(self.monitors) if run is None or k[0] == run]
        for key in list(self.samplers):
            if run is None or key == run:
                tasks.append(self.samplers.pop(key))
        for key in list(self.evidence):  # A reroute refresh can leave evidence without a sampler.
            if run is None or key == run:
                del self.evidence[key]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self._close_tc_streams()

    async def demand_ops(self, run, body, row):
        """DemandResources of one already started row, rebuilt from the submitted definition."""
        definition = msgspec.convert(body['cityScenarioDefinition'], type=ScenarioDefinition)
        demand = next(d for d in definition.demands if d.demand_id == row['demandId'])
        participant = next(u for u in definition.participants if u.ue_id == demand.ue_id)
        config = await asyncio.to_thread(self.context.city_observation_configuration.scenario_resources)
        ops = DemandResources(self.context, run, demand, participant, row, config)
        await ops.cache.wait_for(lambda c: 'Pod' in c.synced, 15)
        return ops

    async def revoke_qos(self, run, row):
        """Remove the demand's PCC authorisation while its PDU session still exists.

        TS 29.514 §4.2.4 (delete) with the TS 23.502 §4.3.3.2 PDU Session Modification it triggers; keeping
        the Pod and traffic until the baseline is proven is local policy. The caller holds 'ue:<id>'.
        """
        demand = row['demandId']
        checkpoint = await asyncio.to_thread(self.store.pcc_checkpoint, run, demand)
        if not checkpoint:
            await self.coordinator.pcc_callback.close((run, demand))
            return
        current = await asyncio.to_thread(self.store.current, run)
        if 'qosPolicy' not in current['managementReport']:
            raise RuntimeError(_LEGACY_CAP)  # A checkpoint of a retired trial is kept, never acted on.
        report = dict(current['managementReport']['qosPolicy'])
        report.pop('restoreFailure', None)

        async def save(value):
            await self.save(run, demand, pccCheckpoint=value)

        if not checkpoint['posted'] and not checkpoint['appSessionId']:
            # A capture alone, or a rejected POST, created nothing to revoke.
            if report['status'] == 'applying':
                await self.save(run, qosPolicy=dict(report, status='pending'))
            await save(None)
            await self.coordinator.pcc_callback.close((run, demand))
            return

        try:
            body, _ = await asyncio.to_thread(self.store.decision_inputs, run)
            restored = await pcc.revoke(await self.demand_ops(run, body, row), checkpoint, save)
        except Exception as error:
            failure = error.report if isinstance(error, pcc.PccError) else dict(
                status='failed', reason='qos_restore_error', verified=False)
            await self.save(run, qosPolicy=dict(report, status='restore_failed', restoreFailure=failure))
            raise RuntimeError(f"PCC removal is unproven: {failure['reason']}") from None
        # Report first: a crash in between only repeats the idempotent revoke.
        status = {'terminated': 'terminated', 'unchanged': 'skipped', 'revoked': 'restored'}[restored['status']]
        await self.save(run, qosPolicy=dict(report, status=status, restored=restored, uncertain=False))
        await save(None)
        await self.coordinator.pcc_callback.close((run, demand))

    async def _restore_scales(self, run):
        """Managed experiments only: retained replica changes must not reach the next round.

        Returns the errors that keep cleanup blocked. Measurements were already frozen, so the report
        still shows what the change achieved; `nfRestore` records the cleanup separately.
        """
        current = await asyncio.to_thread(self.store.current, run)
        startup = (current.get('initialUpfPlan') or {}).get('startup')
        decisions = ([startup] if startup else []) + (current.get('aiDecisions') or [])
        if not decisions or not await self.coordinator._experiment(run):
            return []
        debts = scale_debts(decisions)
        if not debts:
            return []
        body, _ = await asyncio.to_thread(self.store.decision_inputs, run)
        demands = {}
        for row in current['startupReceipt']['demands']:
            demands.setdefault(row['ueId'], []).append(row['demandId'])

        async def replace_exited(ue, ids, row, resident):
            """Caller holds 'ue:<id>'. Any doubt raises, which keeps the restore blocked."""
            cell = next(c for c in self.context.bootstrap_commission.compiled['city']['gnbs']
                        if c['id'] == resident['servingGnbId'])
            old = resident['podUid']
            # Local Pod replacement (not 3GPP); the new UE registers per TS 23.502 §4.2.2.2.2 without a PDU Session.
            new = await self.context.city_bootstrap.reattach(ue, cell, old)
            if (new['state'], new['ueId'], new['servingGnbId']) != ('registered', ue, cell['id']) \
                    or new['podUid'] == old:
                raise RuntimeError('Exited UE Pod replacement is unproven')
            ops = await self.demand_ops(run, body, dict(row, podName=new['podName'], podUid=new['podUid']))
            native = await ops.control('status')
            binding = next(b for b in ops.commission.bindings if b.ue_id == ue)
            if (native['supi'], native['registrationState'], native['sessionState']) != (
                    binding.supi, 'registered', 'absent'):
                raise RuntimeError('Replaced UE is not registered without a PDU Session')
            for demand in ids:  # The rows keep their original Pod identity as evidence.
                await self.save(run, demand, pduEstablished=False)
            LOG.warning('Round %s: replaced one exited UE Pod before UPF retirement', run)

        async def release(slot):
            for ue, ids in demands.items():
                async with self.context.resource_locks.hold('ue:' + ue, timeout=None):
                    latest = await asyncio.to_thread(self.store.current, run)
                    rows = [r for r in latest['startupReceipt']['demands'] if r['demandId'] in ids]
                    resident = self.context.city_bootstrap.residents.get(ue, {})
                    # A blocked demand keeps its session; the idle-UPF check then blocks the scale-down.
                    if any(r.get('cleanupStatus') != 'verified' for r in rows) or not resident.get('podName'):
                        continue
                    name, uid = resident['podName'], resident['podUid']
                    ops = await self.demand_ops(run, body, dict(rows[0], podName=name, podUid=uid))

                    def exited_original(rows):
                        """Local repair: only the original Pod of this retiring slot whose UE container exited."""
                        now, cache = self.context.city_bootstrap.residents.get(ue, {}), self.context.kube_cache
                        gnb = now.get('servingGnbId')
                        if not (uid and gnb and (now.get('podName'), now.get('podUid')) == (name, uid)
                                and len(rows) == len(ids) and {r['demandId'] for r in rows} == set(ids)
                                and all((r.get('cleanupStatus'), r.get('upfId'), r.get('podName'), r.get('podUid'),
                                         r.get('actualGnbId')) == ('verified', slot, name, uid, gnb) for r in rows)
                                and 'Pod' not in cache.errors):
                            return False
                        pod = cache.get('Pod', name, uid=uid)
                        return bool(pod and not pod['metadata'].get('deletionTimestamp')
                                    and pod.get('status', {}).get('phase') == 'Running' and ue_exited(pod))

                    if exited_original(rows):
                        await replace_exited(ue, ids, rows[0], resident)
                        continue
                    native = await ops.control('status')
                    if (native['sessionState'] == 'active'
                            and (await ops._session_target(native)).get('upfId') == slot):
                        try:
                            await ops.reconnect()
                        except Exception:  # Never cancellation. The UE may have exited while re-registering.
                            latest = await asyncio.to_thread(self.store.current, run)
                            rows = [r for r in latest['startupReceipt']['demands'] if r['demandId'] in ids]
                            if not exited_original(rows):
                                raise
                            await replace_exited(ue, ids, rows[0], self.context.city_bootstrap.residents[ue])
                            continue
                        for demand in ids:
                            await self.save(run, demand, pduEstablished=False)

        results, errors = [], []
        for name, debt in reversed(list(debts.items())):
            result = dict(deployment=name, replicas=debt['baseline'], status='restored')
            try:
                if not await restore_scale(self.context, name, debt, release):
                    continue
            except Exception as error:
                result.update(status='blocked', reason=str(error) or type(error).__name__)
                errors.append(f"NF restore {name}: {result['reason']}")
            results.append(result)
            self.smf_views.pop(name, None)
        await self.save(run, nfRestore=results)
        return errors

    async def end(self, run, *, failed_startup=False):
        self.stopping.add(run)
        try:
            if not failed_startup:
                await self.journal(run, 'scenario.stop_requested', '已要求停止情境', source='scenario',
                                   dedupe='stop-requested')
            await self.coordinator.stop_decisions(run)
            result = await self._clean(run, failed_startup=failed_startup)
            if result and result.get('cleanupStatus') == 'blocked' and not round_released(result):
                LOG.warning('Round %s entered CLEANUP_BLOCKED: %s', run, '; '.join(map(str, result.get('errors') or [])))
                self.coordinator.schedule_cleanup_retry(run, failed_startup=failed_startup)
            return result
        finally:
            self.stopping.discard(run)
            await self.network_logs.stop(run)

    async def _clean(self, run, *, failed_startup):
        current = await asyncio.to_thread(self.store.current, run)
        if current is None:
            from backend.onprem.core.errors import ApplicationError
            raise ApplicationError(404, 'ROUND_NOT_FOUND', 'Scenario round was not found')
        if round_released(current):
            if current['stage'] == 'failed' and not failed_startup:
                return await self.save(run, stage='completed')
            return current
        # Read before close_monitors drops the evidence; storage keeps only the first capture.
        plane = None
        if 'managementReport' in current:
            try:
                plane = closing_summary(self.context, current['startupReceipt']['demands'], self.evidence.get(run))
            except Exception as error:  # Never blocks cleanup; the error text may hold identities.
                LOG.warning('Round %s closing data-plane summary: %s', run, type(error).__name__)
        await self.close_monitors(run)
        await self.save(run, stage='cleaning', cleanupStatus='pending', planeObservation=plane)
        rows = current['startupReceipt']['demands']
        cache = self.context.kube_cache
        latency = ScenarioLatency(self.context, self.store, run)
        # A persisted 'before' preceded every direct write, so without it nothing was changed.
        cap = (current.get('managementReport') or {}).get('sessionAmbr')
        cap_error = None
        if cap and cap['status'] not in ('restored', 'failed'):
            cap_error = _LEGACY_CAP if 'before' in cap else None
            await self.save(run, sessionAmbr=dict(cap, status='blocked' if cap_error else 'failed'))

        # Bound kubectl and kubelet fan-out without delaying traffic stop or PCC restoration.
        deletions = asyncio.Semaphore(5)

        async def clean(row):
            demand = row['demandId']
            if row.get('cleanupStatus') == 'verified':
                return
            try:
                async with self.context.resource_locks.hold('ue:' + row['ueId'], timeout=None):
                    # An unproven PCC removal keeps the traffic and PDU session.
                    await self.revoke_qos(run, row)
                    if row.get('podName') and row.get('podUid'):
                        # No sample here: the monitors are closed, so the last monitored interval stands.
                        await ScenarioJob(cache, row).stop()
                        await self.save(run, demand, trafficStopped=True)
                    selector = ','.join(k + '=' + v for k, v in labels(run, demand).items())
                    async def remove(kind):
                        import json
                        raw = await cache.client.run('get', kind, '-l', selector, '-o', 'json')
                        items = json.loads(raw)['items']
                        if items:
                            await cache.client.run('delete', kind, '-l', selector, '--wait=false',
                                                   '--ignore-not-found', '--grace-period=0')
                            uids = {o['metadata']['uid'] for o in items}
                            try:
                                async with asyncio.timeout(20):
                                    await cache.wait_for(lambda c: kind in c.synced and all(not c.get(kind,
                                        o['metadata']['name'], uid=o['metadata']['uid']) for o in items), 20)
                                    # A newly created object can be absent from a lagging watch.
                                    while True:
                                        remaining = json.loads(await cache.client.run('get', kind, '-l', selector, '-o', 'json'))
                                        if not any(o['metadata']['uid'] in uids for o in remaining['items']):
                                            break
                                        await asyncio.sleep(.2)
                            except TimeoutError:
                                raise TimeoutError(f'{kind} deletion timed out for {sorted(uids)}') from None
                    async with deletions:
                        result = await asyncio.gather(remove('Pod'), remove('Service'), return_exceptions=True)
                    for error in result:
                        if isinstance(error, BaseException):
                            raise error
                    await self.save(run, demand, latencyReleased=True)
                    await latency.reconcile(row.get('latencyTargets', []))
                    if row.get('podName') and self.context.city_bootstrap.resident_state(row['ueId']) != 'registered':
                        raise RuntimeError(f"{row['ueId']} UE is not registered on a live Pod; recovery is unproven")
                    if cap_error:  # Blocks release, but not the cleanup above.
                        raise RuntimeError(cap_error)
                    await self.save(run, demand, cleanupStatus='verified', slotReleased=True, cleanupError=None)
            except Exception as error:
                message = f"{row.get('ueId')}/{row['demandId']} stop-traffic: {error or type(error).__name__}"
                LOG.warning('Round %s cleanup step failed: %s', run, message)
                return message
            return None

        errors = [e for e in await asyncio.gather(*(clean(row) for row in rows)) if e]
        # After traffic cleanup, and even when some demand is blocked.
        errors += await self._restore_scales(run)
        if errors:
            LOG.warning('Round %s cleanup blocked (%d of %d demands): %s', run, len(errors), len(rows), '; '.join(errors))
            return await self.save(run, cleanupStatus='blocked', errors=errors)
        # Verified cleanup never turns a startup or demand failure into a pass. Row reasons outlive
        # the round errors that a blocked cleanup attempt overwrites.
        failures = [r.get('reason') or f"{r['demandId']} failed" for r in rows if r.get('state') == 'failed']
        failed = failed_startup or current.get('executionOutcome') == 'failed' or bool(failures)
        return await self.save(run, stage='failed' if failed_startup else 'completed', cleanupStatus='verified',
                               releaseProof=dict(networkContinuity='unproven'),
                               errors=failures or (current.get('errors', []) if failed else []),
                               executionOutcome='failed' if failed
                               else 'cancelled' if any(r.get('state') == 'cancelled' for r in rows)
                               # A crash mid-reroute leaves one demand unverified without marking it failed.
                               else 'passed' if rows and all(r['receiverVerified'] for r in rows) else 'failed')
