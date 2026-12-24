"""Run one task per demand and persist each step before advancing."""
import asyncio
import json
import logging
import time
from collections import defaultdict
from contextvars import Context
from functools import partial

import msgspec

from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.scenarios.lifecycle import round_released
from backend.onprem.storage.core.connection import OperationalError, SQLITE_BUSY, SQLITE_LOCKED
from backend.onprem.domain.city.scenario import ScenarioDefinition
from backend.onprem.runtime.network_logs.collector import NetworkLogs
from backend.onprem.runtime.scenarios.demand_resources import DemandResources, labels
from backend.onprem.runtime.traffic.scenario_job import (ACTION_TIMEOUTS, SampleSkipped, ScenarioJob, echo_offset, echo_profile,
                                                              retry_timeouts, context_text)
from backend.onprem.runtime.ue.scenario_latency import ScenarioLatency
from backend.onprem.storage.scenario.direct_rounds import DirectRounds


# Consecutive sampling reads that time out after their retry before the demand reports a measurement error.
MAX_SKIPPED_SAMPLES = 3
# Pause between two receiver samples of one demand (a skipped sample is retried without it).
SAMPLE_INTERVAL_SECONDS = 5
LOG = logging.getLogger(__name__)


class CityScenarioExecution:
    def __init__(self, coordinator):
        self.coordinator = coordinator
        self.context = coordinator.context
        self.store = DirectRounds(coordinator.schedule)
        self.monitors = {}
        self.stopping = set()
        self.network_logs = NetworkLogs(self.context, self.store)

    async def save(self, run, demand=None, **patch):
        task = asyncio.create_task(asyncio.to_thread(self.store.update, run, demand=demand, **patch))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise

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
        slots = defaultdict(list)
        for slot, pin in sorted(catalog['profileBindings'].items(), reverse=True):
            slots[pin['ref']].append(slot)
        initial = []
        for demand in definition.demands:
            pool = slots[demand.application_profile_ref]
            token = digest([run, demand.demand_id])[:40]
            initial.append(dict(demandId=demand.demand_id, ueId=demand.ue_id,
                **participants[demand.ue_id].public_position(), serviceId=demand.service_id, jobId=token, state='waiting',
                slotId=pool.pop() if pool else None, applicationInstanceId='app-' + token,
                registered=False, pduEstablished=False, trafficStarted=False, receiverVerified=False))
        current = await asyncio.to_thread(self.store.begin, body, queue, initial)
        if not current or round_released(current) or current['stage'] == 'cleaning':
            return current
        await self.network_logs.start(run)
        rows = current['startupReceipt']['demands']
        by_id = {r['demandId']: r for r in rows}
        latency = ScenarioLatency(self.context, self.store, run)

        deferred_failures = {}

        async def worker(demand):
            row = by_id[demand.demand_id]
            if current['stage'] == 'running' and row['state'] != 'failed':
                return
            if row['state'] == 'failed' and not retry_failed:
                return
            step = 'placement'
            async def save(**patch):
                await self.save(run, demand.demand_id, **patch)
                row.update(patch)

            async def run_step(label, operation):
                nonlocal step
                step = label
                completed = row.get('completedSteps', [])
                repeat_selection = label == 'pdu-selection' and 'session-active' not in completed
                if reconcile and label in completed and not repeat_selection and label not in ('traffic-active', 'traffic-started'):
                    return
                if label == 'traffic-started':
                    await save(trafficLaunchPending=True)
                attempts = 1 if label in ('traffic-active', 'reattach') else 3
                began = time.monotonic()
                for attempt in range(attempts):
                    if run in self.stopping:
                        raise RuntimeError('Round is ending')
                    try:
                        result = await operation()
                        break
                    except Exception as exc:
                        if attempt + 1 == attempts:
                            raise
                        LOG.warning('startup step %s attempt %d/%d failed after %.1fs: %s [%s]', label, attempt + 1, attempts,
                                    time.monotonic() - began, str(exc) or type(exc).__name__, context_text(run, row))
                        await save(step=label, state='retrying', reason=f'{label}: {str(exc) or type(exc).__name__}')
                        await asyncio.sleep(2)
                await save(step=label, state=label, reason=None, completedSteps=list(dict.fromkeys([*completed, label])),
                           **(result or {}))
                LOG.info('startup step %s done in %.1fs [%s]', label, time.monotonic() - began, context_text(run, row))

            try:
                async with self.context.resource_locks.hold('ue:' + demand.ue_id, timeout=None):
                    if setup_error:
                        step = 'configuration'
                        raise RuntimeError(setup_error)
                    ops = DemandResources(self.context, run, demand, participants[demand.ue_id], row, config)
                    job = ScenarioJob(self.context.kube_cache, row, run)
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
                            await run_step('traffic-started', job.start)
                            await run_step('traffic-active', job.first_interval)
                        self.monitor(run, row)
                        return
                    if not row.get('slotId'):
                        step = 'application-slot'
                        raise ValueError('No application slot for ' + demand.application_profile_ref)
                    step = 'traffic-profile'
                    traffic, _, _ = self.coordinator.city_workload_policy(definition, demand, body)
                    await save(direction='ul' if traffic.direction == 'uplink' else 'dl',
                               offeredBps=demand.traffic_bps, expectedGnbId=target)
                    await run_step('placement', ops.placement)
                    if row['expectedGnbId'] != row.get('actualGnbId'):
                        step = 'reattach'
                        await save(step=step, state=step, reason=None, actualGnbId=None, registered=False)
                        try:
                            await run_step(step, ops.reattach)
                        except (Exception, asyncio.CancelledError):
                            await save(**ops.resident_readback())
                            raise
                    await run_step('pdu-selection', ops.select_upf)
                    await run_step('session-active', ops.session)
                    for kind in ('Pod', 'Service'):
                        await run_step('application-' + kind.lower(), partial(ops.create, kind))
                    await run_step('application-ready', ops.ready)
                    if latency.enabled:
                        async def shape():
                            targets = latency.targets(row)
                            await save(latencyTargets=targets)
                            await latency.reconcile(targets)
                            from datetime import datetime, timezone
                            return dict(latencyApplied=True, latencyAppliedAt=datetime.now(timezone.utc).isoformat())
                        await run_step('latency-applied', shape)
                    await run_step('probe-verified', ops.probe)
                    await run_step('traffic-started', job.start)
                    await run_step('traffic-active', job.first_interval)
                    self.monitor(run, row)
            except Exception as error:
                detail = ' '.join([getattr(error, 'operation_step', ''), str(error) or type(error).__name__,
                                   *getattr(error, '__notes__', ())]).strip()
                failure = dict(state='failed', step=step, receiverVerified=False, reason=f'{step}: {detail}')
                try:
                    await save(**failure)
                except Exception as write_error:
                    LOG.warning('Deferring failed demand %s/%s to round finalization: %s',
                                run, demand.demand_id, write_error)
                    row.update(failure)
                    deferred_failures[demand.demand_id] = failure

        await asyncio.gather(*(worker(demand) for demand in definition.demands))
        stage = 'running' if current['stage'] == 'running' or any(r['state'] == 'traffic-active' for r in rows) else 'failed'
        errors = [r['reason'] for r in rows if r.get('state') == 'failed']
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

    def monitor(self, run, row):
        key = run, row['demandId']
        if key in self.monitors and not self.monitors[key].done():
            return
        # Spread the UEs' echo timers over one interval; the index is the UE's place among this round's monitors.
        offset = echo_offset(sum(1 for k in self.monitors if k[0] == run))
        async def sample():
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
            job = ScenarioJob(self.context.kube_cache, row, run)
            previous = (row.get('receiverMeasurement') or {}).get('receiverInterval', {}).get('end')
            missed = skipped = 0
            job.echo_delay = offset
            job.open_tail()
            try:
                while True:
                    # A skipped sample already spent its 6 s + 12 s read limits: read again at once instead of idling 5 s more.
                    if not skipped:
                        await asyncio.sleep(SAMPLE_INTERVAL_SECONDS)
                    try:
                        result = await job.sample(probe=True)
                        skipped = 0
                        if result is None or result['receiverInterval']['end'] == previous:
                            if missed == 1:
                                await self.save(run, row['demandId'], measurementError='No new receiver interval')
                            missed += 1
                            continue
                        latest = await self.save(run, row['demandId'], receiverMeasurement=result,
                                                 workloadReports=[result], measurementError=None)
                        if (latest and (latest.get('intentRecovery') or {}).get('status') == 'pending'
                                and not (latest.get('iterationControl') or {}).get('paused')
                                and run not in self.stopping and not self.coordinator.ai_alive(run)):
                            self.coordinator._schedule_startup_ai(run)
                        missed = 0
                        previous = result['receiverInterval']['end']
                    except SampleSkipped as error:
                        # Reads that timed out even after the retry: a busy cluster, not a measurement failure. Keep the
                        # last sample and only report an error once the misses persist.
                        skipped += 1
                        LOG.warning('Receiver monitor %s/%s (%s) skipped sample, %d consecutive: %s',
                                    run, row['demandId'], row.get('ueId'), skipped, error)
                        await self.journal(run, 'measurement.paused',
                                           f"{row.get('ueId')} 量測暫停(連續略過 {skipped} 次)", level='warn',
                                           ue=row.get('ueId'), demand=row['demandId'], params=dict(consecutive=skipped))
                        if skipped >= MAX_SKIPPED_SAMPLES:
                            LOG.warning('Receiver monitor %s/%s (%s): %d consecutive skipped samples, reporting measurementError',
                                        run, row['demandId'], row.get('ueId'), skipped)
                            await self.journal(run, 'measurement.escalated',
                                               f"{row.get('ueId')} 量測持續失敗,回報量測錯誤", level='error',
                                               ue=row.get('ueId'), demand=row['demandId'], params=dict(consecutive=skipped))
                            await self._save_monitor_error(run, row, str(error))
                    except Exception as error:
                        LOG.warning('Receiver monitor %s/%s: %s', run, row['demandId'], error)
                        await self._save_monitor_error(run, row, str(error) or type(error).__name__)
            finally:
                await job.close()
        # A monitor outlives the action that restarted the traffic: its reads are not that action's calls.
        self.monitors[key] = asyncio.create_task(sample(), context=Context())

    async def _save_monitor_error(self, run, row, message):
        try:
            await self.save(run, row['demandId'], measurementError=message)
        except Exception as write_error:
            LOG.warning('Could not save monitor error for %s/%s: %s', run, row['demandId'], write_error)

    async def stop_monitor(self, run, demand):
        task = self.monitors.pop((run, demand), None)
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def close_monitors(self, run=None):
        tasks = [self.monitors.pop(k) for k in list(self.monitors) if run is None or k[0] == run]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def journal(self, run, kind, text, **fields):
        """Append a round event; a journal write never breaks the operation it describes."""
        try:
            await asyncio.to_thread(self.store.emit, run, kind, text, **fields)
        except Exception as error:
            LOG.warning('Round %s event %s not journaled: %s', run, kind, error)

    async def restore_ambr(self, run):
        """Put the sessions an update_qos changed back to the default AMBR; a failure is journaled and the note kept. Never raises."""
        try:
            from backend.onprem.runtime.resources.ambr_overrides import overrides_for
            failures = await overrides_for(self.context).restore(
                lambda ue: self.context.city_bootstrap.bindings[ue][1].supi)
        except Exception as error:
            failures = [dict(ueId=None, pduSessionId=None, error=str(error) or type(error).__name__)]
        for failure in failures:
            LOG.warning('Round %s AMBR restore failed: %s', run, failure)
            await self.journal(run, 'scenario.ambr_restore_failed',
                               f"{failure['ueId']} 的 session AMBR 還原失敗,下次沿用 session 時重試:{failure['error']}",
                               level='warn', source='scenario', params=failure)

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
        await self.close_monitors(run)
        await self.save(run, stage='cleaning', cleanupStatus='pending')
        await self.restore_ambr(run)  # while the sessions still exist: the UE Pods are removed below
        rows = current['startupReceipt']['demands']
        cache = self.context.kube_cache
        latency = ScenarioLatency(self.context, self.store, run)
        pending = [row for row in rows if row.get('cleanupStatus') != 'verified']

        def describe(row, step, error):
            text = str(error) or type(error).__name__
            return f"{row.get('ueId')}/{row['demandId']} {step}: {text}"

        async def stop_traffic(row):
            """First cleanup step for every UE, in parallel: end iperf and the in-Pod echo loop. Returns an error text."""
            if not (row.get('podName') and row.get('podUid')):
                return None
            began = time.monotonic()
            job = ScenarioJob(cache, row, run)
            try:
                async with self.context.resource_locks.hold('ue:' + row['ueId'], timeout=None):
                    if row.get('trafficLaunchPending') or (row.get('trafficStarted') and not row.get('trafficStopped')):
                        try:
                            last = await job.sample()
                            if last:
                                await self.save(run, row['demandId'], receiverMeasurement=last, workloadReports=[last])
                        except Exception:
                            pass  # Retain the most recent persisted interval.
                    await job.stop()
                    await self.save(run, row['demandId'], trafficStopped=True)
                    LOG.info('Round %s cleanup: traffic stopped for %s/%s in %.1fs', run, row.get('ueId'),
                             row['demandId'], time.monotonic() - began)
            except Exception as error:
                message = describe(row, 'stop-traffic', error)
                LOG.warning('Round %s cleanup step failed: %s', run, message)
                return message
            return None

        async def clean(row, stop_error):
            demand = row['demandId']
            step = 'cleanup'
            began = time.monotonic()
            failures = [stop_error] if stop_error else []
            try:
                async with self.context.resource_locks.hold('ue:' + row['ueId'], timeout=None):
                    selector = ','.join(k + '=' + v for k, v in labels(run, demand).items())
                    async def read(kind):
                        return json.loads(await retry_timeouts(lambda limit: cache.client.run(
                            'get', kind, '-l', selector, '-o', 'json', timeout=limit, priority=True),
                            ACTION_TIMEOUTS, f'cleanup-get-{kind.lower()}', context_text(run, row, kind=kind)))
                    async def remove(kind):
                        removed = time.monotonic()
                        try:
                            items = (await read(kind))['items']
                            if items:
                                await retry_timeouts(lambda limit: cache.client.run(
                                    'delete', kind, '-l', selector, '--wait=false', '--ignore-not-found',
                                    '--grace-period=0', timeout=limit, priority=True),
                                    ACTION_TIMEOUTS, f'cleanup-delete-{kind.lower()}', context_text(run, row, kind=kind))
                                uids = {o['metadata']['uid'] for o in items}
                                try:
                                    async with asyncio.timeout(20):
                                        await cache.wait_for(lambda c: kind in c.synced and all(not c.get(kind,
                                            o['metadata']['name'], uid=o['metadata']['uid']) for o in items), 20)
                                        # A newly created object can be absent from a lagging watch.
                                        while True:
                                            if not any(o['metadata']['uid'] in uids for o in (await read(kind))['items']):
                                                break
                                            await asyncio.sleep(.2)
                                except TimeoutError:
                                    raise TimeoutError(f'{kind} deletion timed out for {sorted(uids)}') from None
                            LOG.info('Round %s cleanup: %s deleted and verified absent for %s/%s in %.1fs (%d object(s))',
                                     run, kind, row.get('ueId'), demand, time.monotonic() - removed, len(items))
                        except Exception as error:
                            message = describe(row, 'remove-' + kind.lower(), error)
                            LOG.warning('Round %s cleanup step failed: %s', run, message)
                            failures.append(message)
                    await asyncio.gather(remove('Pod'), remove('Service'))
                    try:
                        await self.save(run, demand, latencyReleased=True)
                        await latency.reconcile(row.get('latencyTargets', []))
                    except Exception as error:
                        message = describe(row, 'latency-release', error)
                        LOG.warning('Round %s cleanup step failed: %s', run, message)
                        failures.append(message)
                    if not failures:
                        await self.save(run, demand, cleanupStatus='verified', slotReleased=True, cleanupError=None)
                        LOG.info('Round %s cleanup: demand %s/%s verified in %.1fs', run, row.get('ueId'), demand,
                                 time.monotonic() - began)
            except Exception as error:
                message = describe(row, step, error)
                LOG.warning('Round %s cleanup step failed: %s', run, message)
                failures.append(message)
            if failures:
                detail = '; '.join(failures)
                try:
                    await self.save(run, demand, cleanupStatus='blocked', cleanupError=detail)
                except Exception as error:
                    LOG.warning('Round %s demand %s: could not record blocked cleanup: %s', run, demand, error)
                return detail

        cleaning = time.monotonic()
        stop_errors = await asyncio.gather(*(stop_traffic(row) for row in pending))
        LOG.info('Round %s cleanup: traffic stopped for %d UE(s) in %.1fs', run, len(pending), time.monotonic() - cleaning)
        removing = time.monotonic()
        stopped = {row['demandId']: error for row, error in zip(pending, stop_errors)}
        results = await asyncio.gather(*(clean(row, stopped.get(row['demandId'])) for row in pending))
        errors = [e for e in results if e]
        if errors:
            LOG.warning('Round %s cleanup blocked (%d of %d demands): %s', run, len(errors), len(rows), '; '.join(errors))
            return await self.save(run, cleanupStatus='blocked', errors=errors)
        LOG.info('Round %s cleanup verified for %d demands (stop %.1fs, delete+verify %.1fs, total %.1fs)', run, len(rows),
                 removing - cleaning, time.monotonic() - removing, time.monotonic() - cleaning)
        return await self.save(run, stage='failed' if failed_startup else 'completed', cleanupStatus='verified',
                               releaseProof=dict(networkContinuity='unproven'),
                               errors=current.get('errors', []) if failed_startup else [],
                               executionOutcome='passed' if any(r['receiverVerified'] for r in rows) else 'failed')
