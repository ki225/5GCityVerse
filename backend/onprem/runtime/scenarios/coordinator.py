"""Run direct scenario startup, monitoring, recovery and automatic decisions."""
import asyncio
import logging
import time
from backend.onprem.domain.scenarios.assurance import WINDOWS, assurance
from backend.onprem.domain.scenarios.lifecycle import round_released
from backend.onprem.domain.scenarios.management_report import unsafe_stop
from backend.onprem.intents.planning import management_tasks, scenario_tasks


class NativeRoundCoordinator:
    BASELINE_TIMEOUT = 120
    BASELINE_POLL = 1
    OBSERVATION_SECONDS = 30
    CLEANUP_RETRY = 10

    def __init__(self, context):
        self.context = context
        self.schedule = context.scenario_schedule
        self._lock = asyncio.Lock()
        self._decision_tasks = {}
        self._decision_schedules = {}

    def city_workload_policy(self, definition, demand, request):
        from backend.onprem.domain.city.profiles import ProfileCatalog
        profiles = ProfileCatalog(self.context.bootstrap_commission.source_profiles)
        ref = request.get('trafficProfileRefs', {}).get(demand.demand_id)
        _, traffic = profiles.resolve(ref, 'traffic')
        _, application = profiles.resolve(demand.application_profile_ref, 'application')
        _, execution = profiles.resolve(application.execution_policy_ref, 'application-execution')
        from backend.onprem.domain.city.profiles import validate_workload_profile
        validate_workload_profile(traffic, demand.traffic_bps)
        if traffic.direction == 'bidirectional' and application.max_concurrent_flows_per_instance < 2:
            raise ValueError('Bidirectional traffic requires two application flows')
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
            result = await self._resume_startup(current, retry_failed=True)
            if result['stage'] == 'running':
                self._schedule_startup_ai(round_id)
            return result

    async def start_city_iterations_retry(self, round_id, *, trigger='manual'):
        from backend.onprem.domain.scenarios.decision_results import discussion
        current = await asyncio.to_thread(self.direct.store.current, round_id)
        if not current:
            from backend.onprem.core.errors import ApplicationError
            raise ApplicationError(404, 'ROUND_NOT_FOUND', 'Scenario round was not found')
        if not round_released(current) and await self._experiment(round_id):
            return dict(status='blocked', userActionEligible=False, scenarioRunId=round_id,
                        orchestration=discussion(current), reason='scenario.experiment_locked')
        service = getattr(self.context, 'intent_service', None)
        runner = getattr(service, 'scenario_iteration_runner', None)
        started = (runner and current['stage'] == 'running'
                   and (trigger == 'manual' or current.get('agentMode') != 'manual')
                   and self._start_decision(round_id, runner, trigger))
        if not started:
            return dict(status='blocked', userActionEligible=False, scenarioRunId=round_id,
                        orchestration=discussion(current), reason='scenario.ai_execution_or_evidence_unavailable')
        return dict(schemaVersion='cityverse.discussion-operation/v1', scenarioRunId=round_id,
                    accepted=bool(started), orchestration=discussion(current))

    async def end_city_scenario(self, round_id, **options):
        self.direct.stopping.add(round_id)
        try:
            async with self._lock:
                return await self.direct.end(round_id)
        finally:
            self.direct.stopping.discard(round_id)

    def _start_decision(self, run, runner, trigger, verify=None):
        task = self._decision_tasks.get(run)
        if run in self.direct.stopping or (task and not task.done()):
            return None
        task = asyncio.create_task(runner.verify_effect(run, *verify) if verify
                                   else runner.run(scenario_run_id=run, trigger=trigger))
        self._decision_tasks[run] = task
        def finished(done):
            if self._decision_tasks.get(run) is done:
                self._decision_tasks.pop(run)
            if not done.cancelled() and done.exception():
                logging.getLogger(__name__).warning('Decision task %s: %s', run, done.exception())
        task.add_done_callback(finished)
        return task

    async def _experiment(self, run):
        read = getattr(self.direct.store, 'decision_inputs', None)
        if read is None:
            return None
        try:
            body, _ = await asyncio.to_thread(read, run)
        except KeyError:
            return None
        goals = body.get('managementGoals')
        limit = goals.get('maxDecisions') if isinstance(goals, dict) else None
        return body if type(limit) is int and 1 <= limit <= 20 else None

    async def _verify_change(self, run, runner, key, body):
        for _ in range(2):
            task = self._start_decision(run, runner, 'automatic', (key, body))
            if task:
                try:
                    await asyncio.shield(task)
                    return True
                except Exception as error:
                    logging.getLogger(__name__).warning('Experiment verification %s: %s', run, error)
            await asyncio.sleep(self.BASELINE_POLL)
        return False

    async def _run_experiment(self, run, body, runner):
        goals = body['managementGoals']
        owner = asyncio.current_task()

        async def load():
            current = await asyncio.to_thread(self.direct.store.current, run)
            owned = (current and current['roundId'] == run and current['stage'] == 'running'
                     and run not in self.direct.stopping and self._decision_schedules.get(run) is owner
                     and current.get('agentMode') != 'manual')
            return current if owned else None

        current = await load()
        if current and current.get('managementStop'):
            return current['managementStop']
        if current and (reason := unsafe_stop(current.get('aiDecisions', []))):
            return reason
        deadline = time.monotonic() + self.BASELINE_TIMEOUT
        while current:
            baseline = (current.get('managementReport') or {}).get('baseline')
            if baseline and baseline.get('status') in ('met', 'violated'):
                break
            if time.monotonic() >= deadline:
                return 'baseline_timeout'
            await asyncio.sleep(self.BASELINE_POLL)
            current = await load()
        if not current:
            return None
        if not goals.get('allowScaling'):
            await asyncio.sleep(runner.interval if runner else self.OBSERVATION_SECONDS)
            return 'observation_only'
        if runner is None:
            return 'runner_unavailable'
        cap = min(runner.max_rounds, goals['maxDecisions'])
        attempts = holds = failures = 0
        verified, seen = None, None
        while current := await load():
            last = (current.get('aiDecisions') or [{}])[-1]
            impact = last.get('impact')
            if ((last.get('readback') or {}).get('deploymentUid')
                    and not last.get('rollback')
                    and (last.get('phase') == 'applied' or (impact or {}).get('rollbackRequired')
                         or (not impact and last.get('phase') in ('failed', 'cancelled')))):
                if last.get('id') == verified or not await self._verify_change(run, runner, last['id'], body):
                    return 'verification_failed'
                verified = last['id']
                continue
            if reason := unsafe_stop(current.get('aiDecisions', [])):
                return reason
            if last.get('phase') == 'applying' and run not in self._decision_tasks:
                return 'apply_ambiguous'
            if failures >= 2:
                return 'decision_failed'
            if current.get('automaticDecisions', 0) >= cap or attempts >= cap:
                return 'budget_exhausted'
            if seen:
                measured = assurance(current, body.get('qualityTargets', {}))
                if all((measured['demands'].get(key, {}).get('evidence') or {}).get('sequence') in (None, seq)
                       for key, seq in seen):
                    if time.monotonic() >= deadline:
                        return 'evidence_timeout'
                    await asyncio.sleep(self.BASELINE_POLL)
                    continue
            task = self._start_decision(run, runner, 'automatic')
            if not task:
                await asyncio.sleep(self.BASELINE_POLL)
                continue
            attempts += 1
            try:
                await asyncio.shield(task)
                errored = False
            except Exception as error:
                logging.getLogger(__name__).warning('Experiment decision %s: %s', run, error)
                errored = True
            current = await load()
            if not current:
                return None
            last = (current.get('aiDecisions') or [{}])[-1]
            failures = failures + 1 if errored or last.get('phase') in ('failed', 'cancelled') else 0
            result = None
            if last.get('phase') == 'completed' and last.get('outcome') == 'hold':
                result = assurance(current, body.get('qualityTargets', {}))
            if result and result['status'] != 'violated' and (result['status'] == 'met' or any(
                    d['incident']['state'] == 'recovering' for d in result['demands'].values())):
                deadline = time.monotonic() + self.BASELINE_TIMEOUT
                while result['status'] != 'violated':
                    if result['status'] == 'met' and all(
                            d['consecutiveMet'] >= WINDOWS for d in result['demands'].values()):
                        return 'goals_met'
                    if time.monotonic() >= deadline:
                        return 'recovery_unconfirmed'
                    await asyncio.sleep(self.BASELINE_POLL)
                    current = await load()
                    if not current:
                        return None
                    result = assurance(current, body.get('qualityTargets', {}))
                result = None
            if result and result['status'] == 'violated':
                evidence = {(key, d['evidence']['sequence']) for key, d in result['demands'].items()
                            if d['status'] == 'violated'}
                holds, seen = holds + (evidence != seen), evidence
                deadline = time.monotonic() + self.BASELINE_TIMEOUT
            else:
                holds, seen = 0, None
            if holds >= 2:
                return 'no_action'
            if not (unsafe_stop(current.get('aiDecisions', [])) or failures >= 2
                    or current.get('automaticDecisions', 0) >= cap or attempts >= cap):
                await asyncio.sleep(runner.interval)
        return None

    async def _stop_experiment(self, run, reason):
        for attempt in range(3):
            if attempt:
                await asyncio.sleep(self.CLEANUP_RETRY)
            try:
                async with self._lock:
                    current = await asyncio.to_thread(self.direct.store.current, run)
                    if (not current or current['roundId'] != run or round_released(current)
                            or current['stage'] not in ('running', 'cleaning') or run in self.direct.stopping):
                        return
                    await self.direct.save(run, managementStop=reason)
                    result = await self.direct.end(run)
                if result.get('cleanupStatus') == 'verified':
                    return
            except Exception as error:
                logging.getLogger(__name__).warning('Experiment cleanup %s: %s', run, error)

    def _schedule_startup_ai(self, run):
        active = self._decision_schedules.get(run)
        if active and not active.done():
            return
        service = getattr(self.context, 'intent_service', None)
        runner = getattr(service, 'scenario_iteration_runner', None)

        async def automatic():
            try:
                body = await self._experiment(run)
                if body:
                    try:
                        reason = await self._run_experiment(run, body, runner)
                    except Exception as error:
                        logging.getLogger(__name__).warning('Experiment schedule %s: %s', run, error)
                        reason = 'internal_error'
                    if reason:
                        await self._stop_experiment(run, reason)
                    return
                if runner is None:
                    return
                current = await asyncio.to_thread(self.direct.store.current, run)
                if current.get('agentMode') == 'manual':
                    return
                count = current.get('automaticDecisions', 0)
                while count < runner.max_rounds and run not in self.direct.stopping:
                    task = self._start_decision(run, runner, 'automatic')
                    if task:
                        if await asyncio.shield(task) == 'hold':
                            break
                        count += 1
                    if count < runner.max_rounds:
                        await asyncio.sleep(runner.interval)
            except Exception as error:
                logging.getLogger(__name__).warning('Automatic decision schedule %s: %s', run, error)
            finally:
                if self._decision_schedules.get(run) is asyncio.current_task():
                    self._decision_schedules.pop(run)
        self._decision_schedules[run] = asyncio.create_task(automatic())

    async def control(self, run, mode):
        from backend.onprem.core.errors import ApplicationError
        if mode not in ('automatic', 'manual'):
            raise ApplicationError(400, 'agent.invalid_mode', 'Expected automatic or manual')
        async with self._lock:
            current = await asyncio.to_thread(self.direct.store.current, run)
            if not current or current['stage'] != 'running' or run in self.direct.stopping:
                raise ApplicationError(409, 'agent.not_running', 'Control requires a running round')
            if await self._experiment(run):
                raise ApplicationError(409, 'agent.experiment_locked', '實驗進行中，無法手動控制代理')
            if mode != current.get('agentMode', 'automatic'):
                await self.direct.save(run, agentMode=mode, agentControlRevision=current.get('agentControlRevision', 0)+1)
                runner = self.context.intent_service.scenario_iteration_runner
                runner.authorization.revoke(run)
                if mode == 'manual':
                    schedule = self._decision_schedules.get(run)
                    if schedule:
                        schedule.cancel()
                        await asyncio.gather(schedule, return_exceptions=True)
                else:
                    self._schedule_startup_ai(run)
                await asyncio.to_thread(self.context.agent_journal.record, 'control_changed', 'planner',
                                        run=run, reason=mode)
        return dict(roundId=run, mode=mode)

    async def stop_decisions(self, run):
        # An experiment's own schedule ends the round; it must not cancel itself.
        tasks = [t for t in (self._decision_schedules.get(run), self._decision_tasks.get(run))
                 if t and t is not asyncio.current_task()]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def recover(self):
        """Invoke once after native controller acquires its process fence."""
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
                            receiverVerified=False, subIntentTasks=scenario_tasks.stop(
                                row.get('subIntentTasks') or scenario_tasks.plan(row.get('completedSteps', ())),
                                'recovery')) for row in current['startupReceipt']['demands']}
                        current = await self.direct.save(run, stage='failed', errors=[reason],
                            executionOutcome='failed', deferred_failures=failures)
                    await asyncio.to_thread(self.schedule.finish_workspace_start, current['queueId'])
                if (current['stage'] in ('failed', 'cleaning') and current.get('executionOutcome') == 'failed'
                        and current.get('cleanupStatus') != 'verified'):
                    return await self.direct.end(run, failed_startup=True)
                if current['stage'] == 'cleaning' and current.get('managementStop'):
                    return await self.direct.end(run)
                if current['stage'] == 'running':
                    for d in current.get('aiDecisions', []):
                        if d['phase'] in ('deciding', 'discussed', 'awaiting_approval', 'applying'):
                            fields = dict(errorCode='scenario.ai_process_restarted', outcome='interrupted',
                                          cancelledPhase=d['phase'])
                            if d.get('taskPlan'):
                                fields['taskPlan'] = management_tasks.fail(
                                    d['taskPlan'], 'scenario.ai_process_restarted', canceled=True)
                            await self.direct.save(run, decisionEvent=(d['id'], 'cancelled', fields))
                    self._schedule_startup_ai(run)
                    for row in current['startupReceipt']['demands']:
                        if row['state'] == 'traffic-active':
                            self.direct.monitor(current['roundId'], row)
                return current

    async def close(self):
        for run in set(self._decision_tasks) | set(self._decision_schedules):
            await self.stop_decisions(run)
        await self.direct.close_monitors()
