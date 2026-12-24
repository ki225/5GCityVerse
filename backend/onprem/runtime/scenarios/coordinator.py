"""Run direct scenario startup, monitoring, recovery and automatic decisions."""
import asyncio
import logging
from backend.onprem.domain.scenarios.lifecycle import round_released
from backend.onprem.orchestration.system_state.state import ACTIVE_PHASES

LOG = logging.getLogger(__name__)
# Pauses before the automatic cleanup retries of a blocked round: the first two, then the last one repeated until the
# cleanup succeeds or the operator ends the round. A retry is a handful of kubectl calls, so there is no attempt cap.
CLEANUP_RETRY_DELAYS = (30, 60, 120)


class RoundCoordinator:
    def __init__(self, context):
        self.context = context
        self.schedule = context.scenario_schedule
        self._lock = asyncio.Lock()
        self._decision_tasks = {}
        self._decision_schedules = {}
        self._cleanup_retries = {}

    def city_workload_policy(self, definition, demand, request):
        from backend.onprem.domain.city.profiles import ProfileCatalog
        profiles = ProfileCatalog(self.context.bootstrap_commission.source_profiles)
        ref = request.get('trafficProfileRefs', {}).get(demand.demand_id)
        _, traffic = profiles.resolve(ref, 'traffic')
        _, application = profiles.resolve(demand.application_profile_ref, 'application')
        _, execution = profiles.resolve(application.execution_policy_ref, 'application-execution')
        from backend.onprem.domain.city.profiles import validate_workload_profile
        validate_workload_profile(traffic, demand.traffic_bps)
        return traffic, application, execution

    @property
    def direct(self):
        from backend.onprem.runtime.scenarios.city_scenario_startup import CityScenarioExecution
        if not hasattr(self, '_direct_execution'):
            self._direct_execution = CityScenarioExecution(self)
        return self._direct_execution

    async def start(self, body, *, queue_id):
        run = body['cityScenarioDefinition']['scenarioRunId']
        async with self._lock:
            previous = await asyncio.to_thread(self.direct.store.current)
            if previous and previous['roundId'] != run and not round_released(previous):
                closed = await self.direct.end(previous['roundId'])
                if closed['cleanupStatus'] != 'verified':
                    raise RuntimeError('Previous round cleanup: ' + ', '.join(closed['errors']))
            resume = bool(previous and previous['roundId'] == run and previous['stage'] == 'starting')
            result = await self.direct.execute(body, queue_id, reconcile=resume)
            if result and result['stage'] == 'running' and run not in self.direct.stopping:
                self._schedule_startup_ai(run)
            return result

    async def _resume_startup(self, current, *, retry_failed=False):
        submission = await asyncio.to_thread(self.schedule.find, queue_id=current['queueId'])
        body = submission['configuration'] if submission else {}
        if body.get('cityScenarioDefinition', {}).get('scenarioRunId') != current['roundId']:
            raise RuntimeError(f"No matching submission for round {current['roundId']}")
        return await self.direct.execute(body, current['queueId'], reconcile=True, retry_failed=retry_failed)

    async def reconcile_city_startup(self, round_id, **options):
        from backend.onprem.core.errors import ApplicationError
        async with self._lock:
            current = await asyncio.to_thread(self.direct.store.current, round_id)
            if not current:
                raise ApplicationError(404, 'ROUND_NOT_FOUND', 'Scenario round was not found')
            if current['stage'] == 'cleaning':
                return await self.direct.end(round_id)
            if round_released(current) or (current['stage'] == 'running' and
                    all(r['state'] != 'failed' for r in current['startupReceipt']['demands'])):
                return current
            await self.stop_decisions(round_id)
            await self.close_edit_window(round_id)
            result = await self._resume_startup(current, retry_failed=True)
            if result['stage'] == 'running':
                self._schedule_startup_ai(round_id)
            return result

    async def iteration_control(self, request):
        from backend.onprem.core.errors import ApplicationError
        run = request['roundId']
        pause = request['operation'] == 'pause'
        async with self._lock:
            runner = getattr(getattr(self.context, 'intent_service', None), 'scenario_iteration_runner', None)
            if run in self.direct.stopping or (not pause and (not runner or self.ai_alive(run))):
                raise ApplicationError(409, 'scenario.control_changed', 'Cannot resume this round')
            snapshot = await asyncio.to_thread(self.direct.store.control_iterations, request)
            if pause:
                # Never interrupt an admitted write, its readback, or its compensation.
                latest = (snapshot.get('aiDecisions') or [{}])[-1]
                if latest.get('phase') == 'applying':
                    schedule = self._decision_schedules.get(run)
                    if schedule:
                        schedule.cancel()
                else:
                    await self.stop_decisions(run)
            else:
                self._schedule_startup_ai(run)
            return dict(schemaVersion='cityverse.iteration-control/v1', roundId=run, **snapshot['iterationControl'])

    async def start_city_iterations_retry(self, round_id):
        from backend.onprem.domain.scenarios.decision_results import discussion
        current = await asyncio.to_thread(self.direct.store.current, round_id)
        if not current:
            from backend.onprem.core.errors import ApplicationError
            raise ApplicationError(404, 'ROUND_NOT_FOUND', 'Scenario round was not found')
        service = getattr(self.context, 'intent_service', None)
        runner = getattr(service, 'scenario_iteration_runner', None)
        loop = self._decision_schedules.get(round_id)
        started = (runner and current['stage'] == 'running' and not current.get('humanHandoff') and not (loop and not loop.done())
                   and not (current.get('iterationControl') or {}).get('paused')
                   and (current.get('intentRecovery') or {}).get('status') != 'pending'
                   and self._start_decision(round_id, runner, 'manual'))
        return dict(schemaVersion='cityverse.discussion-operation/v1', scenarioRunId=round_id,
                    accepted=bool(started), orchestration=discussion(current))

    async def end_city_scenario(self, round_id, **options):
        self.direct.stopping.add(round_id)
        try:
            async with self._lock:
                result = await self.direct.end(round_id)
            if result and round_released(result):
                self._cancel_cleanup_retry(round_id)
            return result
        finally:
            self.direct.stopping.discard(round_id)

    def schedule_cleanup_retry(self, run, *, failed_startup=False):
        """Retry a blocked cleanup in the background until it succeeds or the operator ends the round."""
        task = self._cleanup_retries.get(run)
        if task and not task.done():
            return
        self._cleanup_retries[run] = asyncio.create_task(self._retry_cleanup(run, failed_startup))

    def _cancel_cleanup_retry(self, run):
        task = self._cleanup_retries.get(run)
        if task and not task.done() and task is not asyncio.current_task():
            task.cancel()

    async def _retry_cleanup(self, run, failed_startup):
        attempt = 0
        try:
            while True:
                delay = CLEANUP_RETRY_DELAYS[min(attempt, len(CLEANUP_RETRY_DELAYS) - 1)]
                await asyncio.sleep(delay)
                attempt += 1
                # The coordinator lock serialises this with a manual end and with startup: whoever comes second
                # finds the round already released (or blocked again) and acts on that.
                async with self._lock:
                    current = await asyncio.to_thread(self.direct.store.current, run)
                    if not current or round_released(current):
                        LOG.info('Round %s cleanup retry %d not needed: round already released', run, attempt)
                        return
                    if current.get('cleanupStatus') not in ('blocked', 'verification_unavailable'):
                        LOG.info('Round %s cleanup retry %d stopped: cleanupStatus=%s',
                                 run, attempt, current.get('cleanupStatus'))
                        return
                    LOG.info('Round %s automatic cleanup retry %d (after %ss)', run, attempt, delay)
                    await self.direct.journal(run, 'scenario.cleanup_retrying', f'自動重試清理(第 {attempt} 次)',
                                              level='warn', source='scenario', dedupe=f'cleanup-retry:{attempt}')
                    self.direct.stopping.add(run)
                    try:
                        result = await self.direct.end(run, failed_startup=failed_startup)
                    except Exception as error:
                        LOG.warning('Round %s automatic cleanup retry %d failed: %s', run, attempt,
                                    str(error) or type(error).__name__)
                        continue
                    finally:
                        self.direct.stopping.discard(run)
                    if result and round_released(result):
                        LOG.info('Round %s cleanup succeeded on automatic retry %d', run, attempt)
                        await self.direct.journal(run, 'scenario.cleanup_retry_succeeded',
                                                  f'自動重試清理成功(第 {attempt} 次)', level='ok', source='scenario',
                                                  dedupe=f'cleanup-retry-ok:{attempt}')
                        return
                    LOG.warning('Round %s automatic cleanup retry %d still blocked: %s', run, attempt,
                                '; '.join(map(str, (result or {}).get('errors') or [])))
        except asyncio.CancelledError:
            raise
        except Exception as error:
            LOG.warning('Round %s cleanup retry loop stopped: %s', run, str(error) or type(error).__name__)
        finally:
            if self._cleanup_retries.get(run) is asyncio.current_task():
                self._cleanup_retries.pop(run, None)

    def _start_decision(self, run, runner, trigger):
        task = self._decision_tasks.get(run)
        if run in self.direct.stopping or (task and not task.done()):
            return None
        if trigger == 'manual':
            task = asyncio.create_task(self._manual_decision(run, runner))
        else:
            task = asyncio.create_task(runner.run(scenario_run_id=run, trigger=trigger))
        self._decision_tasks[run] = task
        def finished(done):
            if self._decision_tasks.get(run) is done:
                self._decision_tasks.pop(run)
            if not done.cancelled() and done.exception():
                logging.getLogger(__name__).warning('Decision task %s: %s', run, done.exception())
        task.add_done_callback(finished)
        return task

    # The edit window is the round's persisted `editWindow` flag: absent/closed while the AI loop owns the
    # round, 'open' once the loop is over and the operator may edit the next scenario.
    def ai_alive(self, run):
        return any(t and not t.done() for t in (self._decision_schedules.get(run), self._decision_tasks.get(run)))

    async def close_edit_window(self, run):
        await self.direct.save(run, editWindow='closed')

    async def open_edit_window(self, run):
        """Open the window for a running round whose AI loop is over. Never raises."""
        try:
            current = await asyncio.to_thread(self.direct.store.current, run)
            if (current and current['stage'] == 'running' and run not in self.direct.stopping
                    and not self.ai_alive_other(run)):
                await self.direct.save(run, editWindow='open')
        except Exception as error:
            logging.getLogger(__name__).warning('Edit window %s: %s', run, error)

    def ai_alive_other(self, run):
        """A task other than the one currently finishing is still working on this round."""
        me = asyncio.current_task()
        return any(t and not t.done() and t is not me
                   for t in (self._decision_schedules.get(run), self._decision_tasks.get(run)))

    async def release_orphaned_lock(self, run):
        """Watchdog: a decision claims to be working but no task exists any more.

        Deliberately takes no coordinator lock: start() holds it for a whole startup and the
        state endpoint must keep answering.
        """
        current = await asyncio.to_thread(self.direct.store.current, run)
        if not current or current['stage'] != 'running' or self.ai_alive(run) or run in self.direct.stopping:
            return False
        for d in current.get('aiDecisions', []):
            if d['phase'] in ACTIVE_PHASES:
                event = ('cancelled', dict(errorCode='ai_lock_orphaned', outcome='interrupted'))
            elif d['phase'] == 'applied' and d.get('measurementState') == 'awaiting_interval':
                event = ('applied', dict(measurementState='round_ended', errorCode='ai_lock_orphaned'))
            else:
                continue
            await self.direct.save(run, decisionEvent=(d['id'], *event))
            if self.ai_alive(run) or run in self.direct.stopping:
                return False
        await self.direct.save(run, editWindow='open')
        return True

    async def _manual_decision(self, run, runner):
        await self.close_edit_window(run)
        cancelled = False
        try:
            await runner.run(scenario_run_id=run, trigger='manual')
        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            if not cancelled:
                await self.open_edit_window(run)

    def _schedule_startup_ai(self, run):
        active = self._decision_schedules.get(run)
        if active and not active.done():
            return
        service = getattr(self.context, 'intent_service', None)
        runner = getattr(service, 'scenario_iteration_runner', None)

        async def automatic():
            try:
                count = 0
                while run not in self.direct.stopping:
                    current = await asyncio.to_thread(self.direct.store.current, run)
                    if not current or current.get('stage') != 'running' or (current.get('iterationControl') or {}).get('paused'):
                        return
                    count = max(count, current.get('automaticDecisions', 0))
                    recovery = current.get('intentRecovery') or {}
                    if recovery and recovery.get('status') != 'pending':
                        break  # a recovery consumes at most one of this round's remaining decisions
                    blocked = None
                    if current.get('humanHandoff'):
                        blocked = 'human_handoff'
                    elif not runner or (recovery and current.get('decisionPolicy') != 'negotiate'):
                        blocked = 'policy_unavailable'
                    elif count >= runner.max_rounds:
                        blocked = 'budget_exhausted'
                    elif current.get('editWindow') == 'open' and not (recovery and current.get('awaitingIntentDegradation')):
                        blocked = 'operator_control'
                    if blocked:
                        if recovery:
                            await self.direct.save(run, intentRecovery=dict(recovery, status='blocked', reasonCode=blocked))
                        break
                    if not recovery and (current.get('intentMonitoring') or {}).get('allMet'):
                        # Release the edit lock now and reserve the unused budget for a confirmed degradation.
                        await self.direct.save(run, awaitingIntentDegradation=True, editWindow='open')
                        return
                    if recovery:
                        await self.direct.save(run, awaitingIntentDegradation=False, editWindow='closed')
                    task = self._start_decision(run, runner, 'automatic')
                    if task:
                        await asyncio.shield(task)
                        count += 1
                    latest = await asyncio.to_thread(self.direct.store.current, run)
                    if recovery:
                        # A runner that returned before claiming a decision must not be called on every receiver poll.
                        if (latest.get('intentRecovery') or {}).get('status') == 'pending':
                            await self.direct.save(run, intentRecovery=dict(recovery, status='blocked', reasonCode='decision_not_started'))
                        break
                    if latest.get('humanHandoff'):
                        break
                    if latest.get('intentRecovery') or (latest.get('intentMonitoring') or {}).get('allMet'):
                        continue
                    if count < runner.max_rounds:
                        await asyncio.sleep(runner.interval)
                await self.open_edit_window(run)
            except Exception as error:
                logging.getLogger(__name__).warning('Automatic decision schedule %s: %s', run, error)
                await self.open_edit_window(run)
            finally:
                self._decision_schedules.pop(run, None)
        self._decision_schedules[run] = asyncio.create_task(automatic())

    async def stop_decisions(self, run):
        tasks = [t for t in (self._decision_schedules.get(run), self._decision_tasks.get(run)) if t]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _interrupt_decision(self, run, decision):
        """Never replay a proposal or an admitted write. A matching current value does not prove ownership."""
        from backend.onprem.core import agent_telemetry
        from backend.onprem.runtime.scenarios import decision_readback
        from backend.onprem.runtime.scenarios.decision_actions import DecisionActions
        fields = dict(errorCode='scenario.ai_process_restarted', outcome='interrupted',
                      interruptedPhase=decision['phase'])
        phase = 'cancelled'
        if decision.get('applied') is True:
            # A recorded receipt wins over an unfinished phase label.
            phase = 'applied'
            fields = dict(outcome='applied', measurementState=decision.get('measurementState') or 'no_active_demand')
        elif decision.get('executionClaimedAt') and decision.get('applied') is None:
            runner = getattr(getattr(self.context, 'intent_service', None), 'scenario_iteration_runner', None)
            fields.update(cancelledPhase='execution', reconciliation=dict(status='unknown', resend=False))
            if decision.get('choice') and hasattr(self.context, 'kube_cache'):
                with agent_telemetry.decision_readback(decision):
                    actions = DecisionActions(self.context, getattr(runner, 'providers', {}))
                    fields['reconciliation'] = await decision_readback.reconcile(actions, run, decision['choice'])
        elif decision['phase'] == 'applying':
            if (decision.get('negotiation') or {}).get('protocol') == 'brief-propose-review-revise-arbitrate/v2':
                fields.update(applied=False)
            else:
                # Old snapshots may predate persistent claims. Do not infer that no write occurred.
                fields.update(cancelledPhase='execution')
        return await self.direct.save(run, decisionEvent=(decision['id'], phase, fields))

    async def recover(self):
        """Invoke once after controller acquires its process fence."""
        async with self._lock:
            current = await asyncio.to_thread(self.direct.store.current) or {}
            if current.get('directExecution'):
                run = current['roundId']
                if current['stage'] == 'starting':
                    try:
                        current = await self._resume_startup(current)
                    except Exception as error:
                        reason = f'Startup recovery: {str(error) or type(error).__name__}'
                        logging.getLogger(__name__).warning('Round %s: %s', run, reason)
                        failures = {row['demandId']: dict(state='failed', step='recovery', reason=reason,
                            receiverVerified=False) for row in current['startupReceipt']['demands']}
                        current = await self.direct.save(run, stage='failed', errors=[reason],
                            executionOutcome='failed', deferred_failures=failures)
                    await asyncio.to_thread(self.schedule.finish_workspace_start, current['queueId'])
                if (current['stage'] in ('failed', 'cleaning') and current.get('executionOutcome') == 'failed'
                        and current.get('cleanupStatus') != 'verified'):
                    return await self.direct.end(run, failed_startup=True)
                if current.get('cleanupStatus') == 'blocked' and not round_released(current):
                    self.schedule_cleanup_retry(run)
                if current['stage'] == 'running':
                    for d in current.get('aiDecisions', []):
                        if d['phase'] in ACTIVE_PHASES:
                            current = await self._interrupt_decision(run, d)
                    if current.get('humanHandoff') or (current.get('iterationControl') or {}).get('paused'):
                        await self.open_edit_window(run)
                    else:
                        self._schedule_startup_ai(run)
                    await self.direct.network_logs.start(run)
                    for row in current['startupReceipt']['demands']:
                        if row['state'] == 'traffic-active':
                            self.direct.monitor(current['roundId'], row)
                return current

    async def close(self):
        for task in list(self._cleanup_retries.values()):
            task.cancel()
        await asyncio.gather(*self._cleanup_retries.values(), return_exceptions=True)
        for run in set(self._decision_tasks) | set(self._decision_schedules):
            await self.stop_decisions(run)
        await self.direct.close_monitors()
        await self.direct.network_logs.close()
