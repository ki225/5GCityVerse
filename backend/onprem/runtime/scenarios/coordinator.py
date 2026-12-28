"""Run direct scenario startup, monitoring, recovery and automatic decisions."""
import asyncio
import logging
import os
import time
from backend.onprem.domain.evidence.measurements import receiver_time
from backend.onprem.domain.intents.quality_targets import is_rate_target
from backend.onprem.domain.scenarios.assurance import WINDOWS, assurance
from backend.onprem.domain.scenarios.decision_results import echo_matches
from backend.onprem.domain.scenarios.lifecycle import round_released
from backend.onprem.domain.scenarios.management_report import unsafe_stop
from backend.onprem.intents.planning import management_tasks, scenario_tasks
from backend.onprem.orchestration.observations.telemetry import links
from backend.onprem.runtime.scenarios import pcc
from backend.onprem.runtime.scenarios.pcc_callback import PccCallback

_FAILED_STOPS = frozenset((
    'apply_ambiguous', 'baseline_timeout', 'decision_failed', 'evidence_timeout', 'internal_error',
    'pdu_session_terminated', 'qos_failed', 'qos_interrupted', 'recovery_unconfirmed', 'rollback_failed',
    'runner_unavailable', 'verification_failed',
))


def _measured_after(sample, since):
    """Return the sample when every receiver leg's window began after `since`, else None.

    Local policy: an application probe that is missing, mismatched or began earlier is removed, never counted.
    """
    closed = receiver_time(sample)  # None unless both legs of a bidirectional sample agree.
    legs = (sample, sample.get('downlink') or {}) if sample.get('direction') == 'bidirectional' else (sample,)
    for leg in legs:
        interval = leg.get('receiverWindow') or leg.get('receiverInterval') or {}
        start, end = interval.get('start'), interval.get('end')
        if None in (closed, start, end) or closed - (end - start) < since:
            return None
    probe = sample.get('applicationProbe') or {}
    usable = echo_matches(sample, probe) and probe['windowStart'] >= since
    return sample if usable else dict(sample, applicationProbe=None)


def _window_reading(sample, targets):
    """Measured values of the adopted window; a local report contract, not a 3GPP data type."""
    requested = {target['direction']: target['windowMs'] / 1000 for target in targets if is_rate_target(target)}

    def leg(row, direction):
        if not row:
            return None
        interval = row.get('receiverWindow') or row.get('receiverInterval') or {}
        return dict(receivedMbps=row.get('receivedMbps'), packets=row.get('packets'),
                    lostPackets=row.get('lostPackets'), seconds=interval.get('seconds', row.get('seconds')),
                    targetSeconds=requested.get(direction))
    direction, probe = sample.get('direction'), sample.get('applicationProbe') or {}
    return dict(sequence=sample['sequence'], ul=leg(sample if direction != 'dl' else None, 'UL'),
                dl=leg(sample if direction == 'dl' else sample.get('downlink'), 'DL'),
                rttP95Ms=(probe.get('rttMs') or {}).get('p95'), probeLossRatio=probe.get('lossRatio'))


class NativeRoundCoordinator:
    BASELINE_TIMEOUT = 120
    BASELINE_POLL = 1
    OBSERVATION_SECONDS = 30
    CLEANUP_RETRY = 10
    QOS_EVIDENCE_TIMEOUT = 90

    def __init__(self, context):
        self.context = context
        self.schedule = context.scenario_schedule
        self._lock = asyncio.Lock()
        self._decision_tasks = {}
        self._decision_schedules = {}
        self.pcc_callback = PccCallback()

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
                current = await asyncio.to_thread(self.direct.store.current, round_id)
                if (current and current['stage'] == 'running' and not current.get('managementStop')
                        and (current.get('managementReport') or {}).get('qosPolicy')):
                    await self.direct.save(round_id, managementStop='manual_stop')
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
        if goals.get('qosPolicy'):
            return await self._run_qos(run, body, current, load)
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

    async def _run_qos(self, run, body, current, load):
        """Turn the user's explicit management goal into one bounded AF request; the PCF decides.

        Local automation, not an LLM decision: no agent can call N5. TS 29.514 §4.2.2 (AF provisioning),
        TS 23.503 §6.1.3 (PCF policy decision). The triggers and single attempt are local policy.
        _stop_experiment then ends the round, whose cleanup revokes from the private checkpoint.
        """
        report = current['managementReport']['qosPolicy']
        row = current['startupReceipt']['demands'][0]  # The goals validation admits one demand.
        if report['status'] == 'skipped':
            return 'session_ambr_unchanged' if report.get('reason') == 'session_ambr_unchanged' else 'qos_not_triggered'
        if (report['status'] != 'pending'
                or await asyncio.to_thread(self.direct.store.pcc_checkpoint, run, row['demandId'])):
            return 'qos_interrupted'  # Never resend an earlier attempt.
        if (report['requested']['trigger'] == 'onViolation'
                and current['managementReport']['baseline']['status'] != 'violated'):
            with self.context.telemetry.span('pcc.skip', round_id=run, pcc_status='skipped', reason='baseline_met'):
                await self.direct.save(run, qosPolicy=dict(report, status='skipped', reason='baseline_met'))
            return 'qos_not_triggered'
        async with self.context.resource_locks.hold('ue:' + row['ueId'], timeout=None):
            current = await load()
            if not current:
                return None
            task = asyncio.create_task(self._apply_qos(run, body, current['startupReceipt']['demands'][0], report))
            try:
                applied = await asyncio.shield(task)
            except asyncio.CancelledError:
                # Bounded by pcc: finish so the session id is persisted before cleanup revokes it.
                await asyncio.wait([task])
                raise
        if not applied:
            return 'qos_failed'
        if applied == 'session_ambr_unchanged':
            return applied
        checkpoint, ops, since = applied
        with self.context.telemetry.span('pcc.measurement', round_id=run):
            observed = await self._observe_qos(run, body, row['demandId'], since, load)
            current = await load()
            # A stopped or taken-over round also ends the wait, and is not an evidence failure.
            if current:
                self.context.telemetry.annotate(pcc_status=observed[0]['status'] if observed else 'unknown')
                if not observed:
                    self.context.telemetry.fail('pcc.measurement', 'evidence_timeout')
        if not current:
            return None
        report = current['managementReport']['qosPolicy']
        # KPI evidence is separate from the control/user plane readback that 'applied' stands for.
        result, window = observed or (None, None)
        partial = result and any(v['value'] is None for v in result['evidence']['values'])
        observation = dict(status=result['status'] if result else 'unknown',
                           reason='evidence_timeout' if not result else 'partial_evidence' if partial else None,
                           evidence=result['evidence'] if result else None,
                           window=_window_reading(window, body['qualityTargets'][row['demandId']]) if window else None)
        with self.context.telemetry.span('pcc.readback', round_id=run):
            try:
                native = await pcc._native(ops, checkpoint['identity'])
                smf = await pcc._smf(ops, checkpoint['epoch'])
                observation['readback'] = dict(uplinkPackets=(native.get('qos') or {}).get('uplinkPackets'),
                                               state=smf.get('state'), upfVerified=smf.get('upfVerified'))
                self.context.telemetry.annotate(pcc_status=smf.get('state'))
                if smf.get('upfVerified') is not True:
                    self.context.telemetry.fail('pcc.readback', 'upf_unverified')
            except Exception as error:
                self.context.telemetry.fail('pcc.readback', type(error).__name__)
                logging.getLogger(__name__).warning('Round %s PCC readback: %s', run, type(error).__name__)
                observation['readback'] = None
        await self.direct.save(run, qosPolicy=dict(report, observation=observation))
        return 'qos_observed' if observed else 'evidence_timeout'

    async def _apply_qos(self, run, body, row, report):
        """Under the UE lock, return (checkpoint, ops, time), the skip reason, or None on failure."""
        with self.context.telemetry.span('pcc.apply', round_id=run):
            applied = await self._apply_pcc(run, body, row, report)
            self.context.telemetry.annotate(pcc_status='failed' if applied is None else
                                            'skipped' if applied == 'session_ambr_unchanged' else 'applied')
            return applied

    async def _apply_pcc(self, run, body, row, report):
        execution, demand_id = self.direct, row['demandId']

        async def save(checkpoint):
            await execution.save(run, demand_id, pccCheckpoint=checkpoint)

        try:
            if not os.environ.get('CITYVERSE_PCF_ORIGIN'):
                raise pcc.PccError('Dynamic PCC is not commissioned')
            if not (row.get('state') == 'traffic-active' and not row.get('trafficStopped')
                    and row.get('pduEstablished') and row.get('pduSessionId') and row.get('sessionKey')):
                raise pcc.PccError('No active PDU session for this demand')
            policy = report['requested']
            # Local policy: request rates only for directions that carry traffic.
            directions = ('ul', 'dl') if row['direction'] == 'bidirectional' else (row['direction'],)
            qos = dict(profile=policy['profile'], allowGbr=policy['allowGbr'],
                       **{key: {d: policy[key][d] for d in directions}
                          for key in ('maxKbps', 'gbrKbps') if key in policy})
            ops = await execution.demand_ops(run, body, row)
            checkpoint = await pcc.capture(ops)
            # Local: compare numeric kbps, not BitRate strings ("100 Mbps" and "100000 Kbps").
            # No change to Session-AMBR means no PDU Session Modification (TS 23.502 §4.3.3.2).
            if qos['profile'] == 'session' and qos['maxKbps'] == checkpoint['baseline']['sessionAmbrKbps']:
                await execution.save(run, qosPolicy=dict(report, status='skipped', reason='session_ambr_unchanged'))
                return 'session_ambr_unchanged'
            notif_uri = await self._listen_pcc(run, demand_id, row['ueId'], ops.cache)
            await save(checkpoint)
            report = dict(report, status='applying')
            await execution.save(run, qosPolicy=report)
            applied = await pcc.apply(ops, checkpoint, qos, notif_uri, save)
            since = time.time()
            await execution.save(run, qosPolicy=dict(report, status='applied', applied=applied))
            return checkpoint, ops, since
        except Exception as error:
            logging.getLogger(__name__).warning('Round %s PCC apply: %s', run, type(error).__name__)
            failure = error.report if isinstance(error, pcc.PccError) else dict(
                status='failed', reason='qos_internal_error', verified=False)
            self.context.telemetry.fail('pcc.apply', failure['reason'])
            # `posted` means the PCF may hold a session although success was never proven.
            checkpoint = await asyncio.to_thread(execution.store.pcc_checkpoint, run, demand_id)
            await execution.save(run, qosPolicy=dict(report, status='failed', failure=failure,
                                                     uncertain=bool(checkpoint and checkpoint['posted'])))
            return None

    async def _listen_pcc(self, run, demand_id, ue_id, cache):
        """AF notification endpoint of this demand's application session (TS 29.514 §4.2.5.3)."""
        store = self.direct.store

        async def session_id():
            checkpoint = await asyncio.to_thread(store.pcc_checkpoint, run, demand_id)
            return checkpoint and checkpoint['appSessionId']

        async def terminated():
            # Under the UE lock so an in-flight apply cannot overwrite the mark.
            async with self.context.resource_locks.hold('ue:' + ue_id, timeout=None):
                checkpoint = await asyncio.to_thread(store.pcc_checkpoint, run, demand_id)
                if not checkpoint:
                    return
                await self.direct.save(run, demand_id, pccCheckpoint=dict(checkpoint, terminated=True))
            # Local policy: the authorised PDU session is gone, so the trial ends; a new session is not adopted.
            await self._stop_experiment(run, 'pdu_session_terminated')

        return await self.pcc_callback.start((run, demand_id), cache, session_id, terminated)

    async def _observe_qos(self, run, body, demand_id, since, load):
        """Return (judgement, window) from receiver windows that started after the policy was verified.

        Local policy, not 3GPP: take a window with every target measured; otherwise only a violation
        repeated over two consecutive distinct windows ends the wait early. Missing is never met.
        """
        deadline = time.monotonic() + self.QOS_EVIDENCE_TIMEOUT
        while current := await load():
            fresh = [m for s in current.get('recentIntervals', ())
                     if s.get('demandId') == demand_id and (m := _measured_after(s, since))]
            result = assurance(dict(current, recentIntervals=fresh),
                               body.get('qualityTargets', {}))['demands'].get(demand_id)
            if fresh and result and result['status'] in ('met', 'violated'):
                # assurance() breaks the chain on overlapping windows, so the two are distinct.
                if (all(v['value'] is not None for v in result['evidence']['values'])
                        or result['consecutiveBreaches'] >= 2):
                    return result, next(s for s in fresh if s.get('sequence') == result['evidence']['sequence'])
            if time.monotonic() >= deadline:
                break
            await asyncio.sleep(self.BASELINE_POLL)
        return None

    async def _stop_experiment(self, run, reason):
        # Most experiment failures are returned as a stop reason, not raised.
        with self.context.telemetry.span('experiment.stop', round_id=run, reason=reason):
            await self._end_experiment(run, reason)

    async def _end_experiment(self, run, reason):
        for attempt in range(3):
            if attempt:
                await asyncio.sleep(self.CLEANUP_RETRY)
            try:
                async with self._lock:
                    current = await asyncio.to_thread(self.direct.store.current, run)
                    if (not current or current['roundId'] != run or round_released(current)
                            or current['stage'] not in ('running', 'cleaning') or run in self.direct.stopping):
                        return
                    if not attempt and reason in _FAILED_STOPS:  # Not for a round that had already ended.
                        self.context.telemetry.fail('experiment.stop', reason)
                    await self.direct.save(run, managementStop=reason)
                    result = await self.direct.end(run)
                if result.get('cleanupStatus') == 'verified':
                    return
            except Exception as error:
                logging.getLogger(__name__).warning('Experiment cleanup %s: %s', run, error)
        self.context.telemetry.fail('experiment.stop', 'cleanup_unverified')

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
                    traceparent = await asyncio.to_thread(self.schedule.start_trace, current['queueId'])
                    with self.context.telemetry.span('scenario.recover', links=links(traceparent), round_id=run):
                        try:
                            current = await self._resume_startup(current)
                            if current['stage'] == 'failed':
                                self.context.telemetry.fail('scenario.recover', 'startup_failed')
                        except Exception as error:
                            self.context.telemetry.fail('scenario.recover', type(error).__name__)
                            reason = f'Startup recovery: {str(error) or type(error).__name__}'
                            logging.getLogger(__name__).warning('Round %s startup recovery: %s', run, error)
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
                            with self.context.telemetry.span('ai.recover', round_id=run, decision_id=d['id']):
                                self.context.telemetry.fail('ai.recover', fields['errorCode'])
                                await self.direct.save(run, decisionEvent=(d['id'], 'cancelled', fields))
                    self._schedule_startup_ai(run)
                    for row in current['startupReceipt']['demands']:
                        if row['state'] == 'traffic-active':
                            self.direct.monitor(current['roundId'], row)
                return current

    async def close(self):
        for run in set(self._decision_tasks) | set(self._decision_schedules):
            await self.stop_decisions(run)
        await self.pcc_callback.shutdown()
        await self.direct.close_monitors()
