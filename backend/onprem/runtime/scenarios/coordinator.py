"""Run direct scenario startup, monitoring, recovery and automatic decisions."""
import asyncio
import logging
import os
import time
from backend.onprem.domain.evidence.measurements import receiver_time
from backend.onprem.domain.intents.management_goals import startup_contention
from backend.onprem.domain.intents.quality_targets import is_rate_target
from backend.onprem.domain.scenarios.assurance import WINDOWS, assurance
from backend.onprem.domain.scenarios.decision_results import echo_matches
from backend.onprem.domain.scenarios.lifecycle import round_released
from backend.onprem.domain.scenarios.management_report import startup_proven, unsafe_stop
from backend.onprem.intents.planning import management_tasks, scenario_tasks
from backend.onprem.runtime.scenarios import pcc
from backend.onprem.runtime.scenarios.pcc_callback import PccCallback


LOG = logging.getLogger(__name__)
CLEANUP_RETRY_DELAYS = (30, 60, 120)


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


def _fresh(current, since):
    return [m for s in current.get('recentIntervals', ()) if (m := _measured_after(s, since))]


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
                rttP95Ms=(probe.get('rttMs') or {}).get('p95'), probeLossRatio=probe.get('lossRatio'),
                **{name: probe[key] for name, key in (('probeSent', 'sent'), ('probeLate', 'late'),
                   ('probeUnseen', 'unseen')) if 'late' in probe})


def _contention(current, body, policy, context=None):
    """Return (assurance, blocker); blocker is None when the consented cap may be considered.

    Local heuristic, not 3GPP: distinct UEs on one UPF, a protected target breached for WINDOWS
    windows and background traffic above the cap in that direction. It does not prove causality.
    """
    state = assurance(current, body.get('qualityTargets', {}))
    rows = {r['demandId']: r for r in current['startupReceipt']['demands']}
    ids = policy['targetDemandId'], policy['protectedDemandId']
    target, protected = rows.get(ids[0]), rows.get(ids[1])
    if not (target and protected and target['ueId'] != protected['ueId'] and target.get('upfId')
            and target['upfId'] == protected.get('upfId')
            and all(r.get('state') == 'traffic-active' and not r.get('trafficStopped') for r in (target, protected))):
        return state, 'contention_path_not_shared'
    mine, theirs = (state['demands'].get(key) or {} for key in ids)
    if not (mine.get('evidence') and theirs.get('evidence')):
        return state, 'evidence_missing'
    carried = {'ul', 'dl'} if protected.get('direction') == 'bidirectional' else {protected.get('direction')}
    breached = set()
    for row in theirs['targets']:
        if row['status'] == 'violated' and row['consecutiveBreaches'] >= WINDOWS:
            direction = str(row.get('direction') or '').lower()
            breached |= {direction} if direction in ('ul', 'dl') else carried  # e.g. round-trip time
    if not breached:
        return state, 'protected_not_violated'
    sample = next((s for s in current.get('recentIntervals', ()) if s.get('demandId') == ids[0]
                   and s.get('sequence') == mine['evidence']['sequence']), {})
    legs = dict(ul=sample if target.get('direction') != 'dl' else None,
                dl=sample if target.get('direction') == 'dl' else sample.get('downlink'))
    over = {d for d, leg in legs.items()
            if leg and (leg.get('receivedMbps') or 0) * 1000 > policy['maxKbps'][d]}
    sent = {d: leg['senderWindow']['bits_per_second'] for d, leg in legs.items()
            if leg and leg.get('senderWindow') and leg.get('receiverWindow')}
    if sent:
        state['backgroundSenderBps'] = sent
    # A congested receiver understates the source load. Only consider this on the first
    # decision: after shaping, a sender may still report the original offered rate.
    if (sent and not (breached & over) and context is not None and policy['controller'] == 'agent'
            and current['managementReport']['qosPolicy']['status'] == 'pending'):
        from backend.onprem.orchestration.managed_rounds.contention import drop_signal
        candidates = [d for d, bps in sent.items() if d in breached and bps > policy['maxKbps'][d] * 1000
                      and (legs[d].get('lostPackets') or 0) > 0]
        if candidates and drop_signal(context, current.get('roundId'), None, protected, theirs, candidates):
            return state, None
    return state, None if breached & over else 'target_below_cap'


def _combined_blocker(current, body, policy):
    """Why a round holding both initial UPF selection and contention must not proceed, else None.

    Local policy (UPF selection TS 23.501 §6.3.3; PCC decision TS 23.503 §6.3.1): one explicit grant
    covers the pre-session plan and one protection pass, never scaling or reconnection during the round.
    """
    goals = body['managementGoals']
    ues = {r['demandId']: r['ueId'] for r in current['startupReceipt']['demands']}
    ids = policy.get('targetDemandId'), policy.get('protectedDemandId')
    # `policy` is the one frozen at round start; the consent now must be exactly that one.
    if not (startup_contention(goals) and goals['qosPolicy'] == policy
            and all(i in ues for i in ids) and ues[ids[0]] != ues[ids[1]]):
        return 'combined_not_authorized'
    # Same rule as session startup.
    if not startup_proven(current.get('initialUpfPlan')):
        return 'startup_plan_unproven'


def _recovered(view, body, protected_id):
    """A met window after the first cap vetoes tightening, even during model or SMF reads."""
    return any(assurance(dict(view, recentIntervals=[s]), body['qualityTargets'],
                         now=receiver_time(s))['demands'][protected_id]['status'] == 'met'
               for s in view['recentIntervals'] if s.get('demandId') == protected_id)


def _bindings(current, policy):
    """What must not change between choosing and writing (local policy)."""
    rows = {r['demandId']: r for r in current['startupReceipt']['demands']}
    return (current.get('agentControlRevision', 0), current['startupReceipt'].get('configRevision'),
            [[rows[policy[role]].get(k) for k in ('jobId', 'pduSessionId', 'ueIp', 'upfId', 'sessionKey')]
             for role in ('targetDemandId', 'protectedDemandId')])


def _reading(view, result, demand_id):
    if result and result['status'] in ('met', 'violated'):
        evidence = result['evidence']
        if all(v['value'] is not None for v in evidence['values']) or result['consecutiveBreaches'] >= 2:
            return result, next(s for s in view['recentIntervals']
                                if s['demandId'] == demand_id and s['sequence'] == evidence['sequence'])


def _observation(observed, targets):
    """Report shape of one _observe_qos result; missing evidence stays unknown."""
    result, window = observed or (None, None)
    partial = result and any(v['value'] is None for v in result['evidence']['values'])
    return dict(status=result['status'] if result else 'unknown',
                reason='evidence_timeout' if not result else 'partial_evidence' if partial else None,
                evidence=result['evidence'] if result else None,
                window=_window_reading(window, targets) if window else None)


class RoundCoordinator:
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

    def ai_alive(self, run):
        return any(t and not t.done() for t in (self._decision_schedules.get(run), self._decision_tasks.get(run)))

    def ai_alive_other(self, run):
        """A task other than the one currently finishing is still working on this round."""
        me = asyncio.current_task()
        return any(t and not t.done() and t is not me
                   for t in (self._decision_schedules.get(run), self._decision_tasks.get(run)))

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

    async def release_orphaned_lock(self, run):
        """Watchdog: a decision claims to be working but no task exists any more.

        Deliberately takes no coordinator lock: start() holds it for a whole startup and the
        state endpoint must keep answering.
        """
        current = await asyncio.to_thread(self.direct.store.current, run)
        if not current or current['stage'] != 'running' or self.ai_alive(run) or run in self.direct.stopping:
            return False
        from backend.onprem.orchestration.system_state.state import ACTIVE_PHASES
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

    async def end_city_scenario(self, round_id, **options):
        self._cancel_cleanup_retry(round_id)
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
        if 'sessionAmbrKbps' in goals:
            return 'qos_interrupted'  # Retired consent: end the round, never start another action.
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
            # Local policy: a baseline needs every demand, and a failed startup never reports one.
            if any(row.get('state') == 'failed'
                   for row in (current.get('startupReceipt') or {}).get('demands', ())):
                return 'demand_startup_failed'
            if time.monotonic() >= deadline:
                return 'baseline_timeout'
            await asyncio.sleep(self.BASELINE_POLL)
            current = await load()
        if not current:
            return None
        policy = goals.get('qosPolicy')
        if policy:
            if policy.get('trigger') != 'onContention':
                return await self._run_qos(run, body, current, load)
            outcome = await self._run_contention(run, body, current, load, runner)
            if outcome != 'recovery_unconfirmed' or not policy.get('allowPathTrial'):
                return outcome
            current = await load()
            if not current or current['managementReport']['qosPolicy'].get('releaseObservation'):
                return outcome
            if runner is None or min(runner.max_rounds, goals['maxDecisions']) < 2:
                return outcome
            outcome = await self._observe_release(run, body, load, policy)
            if outcome != 'ready':
                return outcome
        if not goals.get('allowScaling'):
            await asyncio.sleep(runner.interval if runner else self.OBSERVATION_SECONDS)
            return 'observation_only'
        if runner is None:
            return 'runner_unavailable'
        cap = 1 if policy else min(runner.max_rounds, goals['maxDecisions'])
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
            # Never spend a decision on a partial window. One transient miss elsewhere
            # must not block a sustained, fully measured incident.
            ready_by = time.monotonic() + self.BASELINE_TIMEOUT
            idle_by = time.monotonic() + 25  # Local bound for a second background SMF census.
            while current:
                quality = assurance(current, body.get('qualityTargets', {}))
                states = quality['demands']
                missing = management_tasks.unverified(states, quality)
                worst = max((s['consecutiveBreaches'] for s in states.values()), default=0)
                if not missing and not 0 < worst < WINDOWS:
                    # Don't spend the only cost decision on a single, unconfirmed empty snapshot.
                    if (attempts or goals['objective'] != 'cost' or quality['status'] != 'met'
                            or time.monotonic() >= idle_by):
                        break
                    from backend.onprem.orchestration.observations.data_plane import spare_views
                    if not any(v.get('idleObservedSeconds') == 0 for v in spare_views(self.context, current).values()):
                        break
                if time.monotonic() >= ready_by:
                    if missing:
                        return 'evidence_timeout'
                    break
                await asyncio.sleep(self.BASELINE_POLL)
                current = await load()
            if not current:
                return None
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
            # Local policy: pod images do not change within a round, so retrying cannot clear a mismatch.
            if last.get('phase') == 'completed' and last.get('errorCode') == 'policy.measurement_image_mismatch':
                return 'measurement_image_mismatch'
            result = None
            # A hold that carries an errorCode is a stale recheck, not a verdict: try again within the cap.
            if last.get('phase') == 'completed' and last.get('outcome') == 'hold' and not last.get('errorCode'):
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

    async def _observe_release(self, run, body, load, policy, *, verify_release=False):
        """Revoke before observing unshaped traffic or reconsidering a path. Never overlap operations."""
        current = await load()
        if not current or current.get('managementStop'):
            return None
        binding = _bindings(current, policy)
        row = next(r for r in current['startupReceipt']['demands'] if r['demandId'] == policy['targetDemandId'])
        async with self.context.resource_locks.hold('ue:' + row['ueId'], timeout=None):
            current = await load()
            if not current or current.get('managementStop') or _bindings(current, policy) != binding:
                return 'qos_interrupted'
            try:
                # TS 29.514 §4.2.4 and TS 23.502 §4.3.3.2. Failure leaves the checkpoint for cleanup.
                await self._uncancelled(self.direct.revoke_qos(run, row))
            except Exception as error:
                logging.getLogger(__name__).warning('Round %s revoke before observation: %s', run, type(error).__name__)
                return 'qos_failed'
        since = time.time()
        deadline = time.monotonic() + self.QOS_EVIDENCE_TIMEOUT
        while current := await load():
            report = current['managementReport']['qosPolicy']
            proof = report.get('restored') or {}
            if (current.get('managementStop') or _bindings(current, policy) != binding
                    or report['status'] != 'restored' or proof.get('status') != 'revoked'
                    or not all(proof.get(k) is True for k in ('verified', 'pcfConfirmed', 'upfVerified'))):
                return 'qos_interrupted'
            # Local policy: three new, consecutive breaches after confirmed revocation.
            fresh = dict(current, recentIntervals=_fresh(current, since))
            quality = assurance(fresh, body['qualityTargets'])
            protected = quality['demands'][policy['protectedDemandId']]
            if verify_release:
                background = quality['demands'][policy['targetDemandId']]
                states = (background, protected)
                met = min(s['consecutiveMet'] for s in states)
                if (met >= WINDOWS or any(s['consecutiveBreaches'] >= WINDOWS for s in states)
                        or time.monotonic() >= deadline):
                    result = dict(background=background['status'], protected=protected['status'],
                                  consecutiveMet=met, observedAfter=since)
                    await self.direct.save(run, qosPolicy=dict(report, releaseObservation=result))
                    return 'qos_observed' if met >= WINDOWS else 'recovery_unconfirmed'
                await asyncio.sleep(self.BASELINE_POLL)
                continue
            if protected['status'] == 'met':
                return 'recovery_unconfirmed'
            if (protected['consecutiveBreaches'] >= WINDOWS
                    and not management_tasks.unverified(quality['demands'], quality)):
                await self.direct.save(run, qosPolicy=dict(report, pathTrialReady=True))
                return 'ready'
            if time.monotonic() >= deadline:
                return 'evidence_timeout'
            await asyncio.sleep(self.BASELINE_POLL)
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
        if (report['status'] != 'pending' or 'profileChoice' in report
                or await asyncio.to_thread(self.direct.store.pcc_checkpoint, run, row['demandId'])):
            return 'qos_interrupted'  # Never resend an earlier attempt.
        if (report['requested']['trigger'] == 'onViolation'
                and current['managementReport']['baseline']['status'] != 'violated'):
            await self.direct.save(run, qosPolicy=dict(report, status='skipped', reason='baseline_met'))
            return 'qos_not_triggered'
        choice = chosen = None
        if 'agentAlternative' in report['requested']:
            from backend.onprem.orchestration.managed_rounds import profile_choice
            chosen = self._profile_binding(current)
            targets = body.get('qualityTargets', {}).get(row['demandId'], [])
            state = assurance(current, body.get('qualityTargets', {}))['demands'].get(row['demandId'], {})
            runner = getattr(getattr(self.context, 'intent_service', None), 'scenario_iteration_runner', None)
            choice = await profile_choice.decide(runner, report['requested'], row, state, targets)
        guard = None
        async with self.context.resource_locks.hold('ue:' + row['ueId'], timeout=None):
            current = await load()
            if not current:
                return None
            if choice:
                if choice['action'] == 'apply' and not await self._profile_live(run, body, current, chosen, runner):
                    choice = profile_choice.outcome('stale', choice['modelSeconds'])
                if not (current := await load()):  # The user may have stopped during the live read.
                    return None
                if choice['action'] == 'apply' and not self._profile_current(run, body, current, chosen, runner):
                    choice = profile_choice.outcome('stale', choice['modelSeconds'])
                # One record, before any write; its presence refuses a replay.
                report = dict(current['managementReport']['qosPolicy'], profileChoice=choice)
                if choice['action'] != 'apply':
                    report.update(status='skipped', reason=choice['reason'])
                await self.direct.save(run, qosPolicy=report)
                if choice['action'] != 'apply' and choice['reason'] != 'no_benefit':
                    return 'qos_not_triggered'
                if choice['action'] == 'apply':
                    if not (current := await load()) or current.get('managementStop'):
                        return None

                    async def guard():  # The stored choice and everything behind it, right before writing.
                        latest = await load()
                        return bool(latest) and self._profile_current(run, body, latest, chosen, runner, choice)
            if not choice or choice['action'] == 'apply':
                applied = await self._uncancelled(
                    self._apply_qos(run, body, current['startupReceipt']['demands'][0], report, guard))
        if choice and choice['action'] != 'apply':
            return await self._observe_hold(run, body, row['demandId'], chosen, load)
        if not applied:
            return 'qos_failed'
        if applied == 'qos_interrupted':
            return applied if await load() else None
        if applied == 'session_ambr_unchanged':
            return applied
        checkpoint, ops, since = applied
        observed = await self._observe_qos(run, body, row['demandId'], since, load)
        current = await load()
        if not current:
            return None
        report = current['managementReport']['qosPolicy']
        # KPI evidence is separate from the control/user plane readback that 'applied' stands for.
        observation = _observation(observed, body['qualityTargets'][row['demandId']])
        observation['readback'] = await self._readback(run, checkpoint, ops)
        if not (current := await load()):
            return None
        report = current['managementReport']['qosPolicy']
        await self.direct.save(run, qosPolicy=dict(report, observation=observation))
        return 'qos_observed' if observed else 'evidence_timeout'

    async def _observe_hold(self, run, body, demand_id, chosen, load):
        """Measure after a no_benefit hold on the unchanged binding (local policy); nothing reaches the PCF."""
        observed = await self._observe_qos(run, body, demand_id, time.time(), load)
        if not (current := await load()):
            return None
        if current.get('managementStop') or self._profile_binding(current) != chosen:
            return 'qos_interrupted'
        report = current['managementReport']['qosPolicy']
        await self.direct.save(run, qosPolicy=dict(
            report, observation=_observation(observed, body['qualityTargets'][demand_id])))
        return 'qos_not_triggered' if observed else 'evidence_timeout'

    @staticmethod
    def _profile_binding(current):
        """What must not change while the profile is chosen (local policy)."""
        row = current['startupReceipt']['demands'][0]
        return (current.get('agentControlRevision', 0), current['startupReceipt'].get('configRevision'),
                [row.get(k) for k in ('demandId', 'ueId', 'jobId', 'jobStartedAt', 'pduSessionId', 'ueIp',
                                      'upfId', 'sessionKey')])

    async def _profile_live(self, run, body, current, chosen, runner):
        """Live serving UPF of the one demand (read only), after the receipt check.

        SM identity and policy baseline are read once, by the capture in _apply_qos before any write.
        """
        demand_id = current['startupReceipt']['demands'][0]['demandId']
        return (self._profile_current(run, body, current, chosen, runner)
                and await self._contention_live(run, body, current, dict(targetDemandId=demand_id),
                                                roles=('targetDemandId',), baseline=False))

    def _profile_current(self, run, body, current, chosen, runner, choice=None):
        """Authority, intent, consent, bindings, stored choice and complete fresh evidence still hold."""
        from backend.onprem.orchestration.managed_rounds.profile_choice import complete
        report, row = current['managementReport'], current['startupReceipt']['demands'][0]
        qos = report['qosPolicy']
        policy = qos['requested']
        state = assurance(current, body.get('qualityTargets', {}))['demands'].get(row['demandId'], {})
        try:
            if self.context.intent_service.scenario_iteration_runner is not runner:
                return False
            runner.authorization.require_planner()
        except Exception:
            return False
        stored = 'profileChoice' not in qos if choice is None else qos.get('profileChoice') == choice
        return bool(not current.get('managementStop') and current.get('agentMode') != 'manual'
                    and self._profile_binding(current) == chosen
                    and report.get('intentId') == body.get('intentId')
                    and policy == body['managementGoals']['qosPolicy']
                    and qos['status'] == 'pending' and stored
                    and row.get('state') == 'traffic-active' and not row.get('trafficStopped')
                    and complete(state)
                    and state.get('status') in (('violated',) if policy['trigger'] == 'onViolation'
                                                else ('met', 'violated')))

    async def _readback(self, run, checkpoint, ops):
        try:
            native = await pcc._native(ops, checkpoint['identity'])
            smf = await pcc._smf(ops, checkpoint['epoch'])
            return dict(uplinkPackets=(native.get('qos') or {}).get('uplinkPackets'),
                        state=smf.get('state'), upfVerified=smf.get('upfVerified'))
        except Exception as error:
            logging.getLogger(__name__).warning('Round %s PCC readback: %s', run, type(error).__name__)
            return None

    async def _uncancelled(self, write):
        task = asyncio.create_task(write)
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            # Bounded by pcc: finish so the session id is persisted before cleanup revokes it.
            await asyncio.wait([task])
            raise

    async def _contention_live(self, run, body, current, policy, applied=None,
                               roles=('targetDemandId', 'protectedDemandId'), baseline=True):
        """Live SM identity, policy baseline and serving UPF of both demands (read only).

        `applied` is the target's checkpoint once capped: it has rules, so only its SM context is pinned.
        """
        rows = {r['demandId']: r for r in current['startupReceipt']['demands']}
        try:
            for role in roles:
                row = rows[policy[role]]
                ops = await self.direct.demand_ops(run, body, row)
                if applied and role == 'targetDemandId':
                    await pcc._native(ops, applied['identity'])
                    await pcc._smf(ops, applied['epoch'])
                elif baseline:
                    await pcc.capture(ops)
                if (await ops._session_target(await ops.control('status'))).get('upfId') != row['upfId']:
                    return False
            return True
        except Exception as error:
            logging.getLogger(__name__).warning('Round %s contention binding: %s', run, type(error).__name__)
            return False

    async def _run_contention(self, run, body, current, load, runner):
        """One consented cap on the background demand through the PCF, to protect another demand.

        TS 29.514 §4.2.2 (AF provisioning), TS 23.503 §6.1.3 (PCF policy decision). The gate, the single
        attempt (plus one separately consented tighter replan, or that tighter rate chosen first under
        allowDirectRetryCap, without a replan) and the restore on round end are local policy. No direct QER.
        """
        report = current['managementReport']['qosPolicy']
        policy = report['requested']
        target_id, protected_id = policy['targetDemandId'], policy['protectedDemandId']
        if report['status'] == 'skipped':
            return 'qos_not_triggered'
        if (report['status'] != 'pending' or 'selection' in report
                or await asyncio.to_thread(self.direct.store.pcc_checkpoint, run, target_id)):
            return 'qos_interrupted'  # Never resend an earlier attempt.

        async def skip(report, reason):
            await self.direct.save(run, qosPolicy=dict(report, status='skipped', reason=reason))
            return 'evidence_timeout' if reason == 'evidence_missing' else 'qos_not_triggered'

        goals = body.get('managementGoals') or {}
        combined = 'initialUpfSelection' in goals or 'allowStartupUpf' in goals
        if combined and (refused := _combined_blocker(current, body, policy)):
            await skip(report, refused)
            return refused
        if policy['controller'] == 'agent' and runner is None:
            return 'runner_unavailable'

        entered = time.time()
        deadline = time.monotonic() + self.BASELINE_TIMEOUT
        while True:
            if not (current := await load()):
                return None
            state, blocker = _contention(current, body, policy, self.context)
            if not blocker:
                chosen = _bindings(current, policy)
                if await self._contention_live(run, body, current, policy):
                    break
                blocker = 'contention_binding_unverified'
            elif combined and (settled := await self._contention_settled(run, body, current, load, policy, entered)):
                reason, fields = settled
                return await skip(dict(report, **fields), reason)
            if time.monotonic() >= deadline:
                return await skip(report, blocker)
            await asyncio.sleep(self.BASELINE_POLL)

        if policy['controller'] == 'fixed':
            selection = dict(action='apply', reason='fixed_rule', modelSeconds=0)
        else:
            try:
                from backend.onprem.orchestration.managed_rounds.contention import decide
                selection = await decide(runner, policy, state, current['startupReceipt']['demands'], run)
            except Exception as error:
                logging.getLogger(__name__).warning('Round %s contention decision: %s', run, type(error).__name__)
                await self.direct.save(run, qosPolicy=dict(report, status='skipped', reason='decision_failed'))
                return 'decision_failed'
        report = dict(report, selection=selection)
        if selection.get('action') != 'apply':
            from backend.onprem.orchestration.managed_rounds.contention import REASONS
            if selection.get('reason') not in REASONS['hold']:
                return await skip(report, selection.get('reason'))
            # A hold is also a decision. Measure both services after it on unchanged bindings.
            since = time.time()
            report.update(status='skipped', reason=selection['reason'])
            await self.direct.save(run, qosPolicy=report)
            observed, protected = await self._contention_samples(run, body, policy, since, load)
            if not (current := await load()):
                return None
            if _bindings(current, policy) != chosen or current.get('managementStop'):
                return 'qos_interrupted'
            report = dict(report, observation=_observation(observed, body['qualityTargets'][target_id]),
                          protectedObservation=_observation(protected, body['qualityTargets'][protected_id]))
            await self.direct.save(run, qosPolicy=report)
            return 'qos_not_triggered' if observed and protected else 'evidence_timeout'
        await self.direct.save(run, qosPolicy=report)

        rows = {r['demandId']: r for r in current['startupReceipt']['demands']}
        async with self.context.resource_locks.hold('ue:' + rows[target_id]['ueId'], timeout=None):
            # The model took time: mode, revision, identity, path and evidence are all checked again.
            current, _, blocker = await self._contention_recheck(run, body, load, policy, chosen)
            if not current:
                return None
            if blocker:
                return await skip(report, blocker)
            row = next(r for r in current['startupReceipt']['demands'] if r['demandId'] == target_id)

            async def guard():  # Local: the strict choice must still be proven right before the N5 write.
                from backend.onprem.orchestration.managed_rounds.contention import drop_signal, strict_fits
                latest, state, blocker = await self._contention_recheck(run, body, load, policy, chosen)
                if not latest or blocker:
                    return False
                demands = latest['startupReceipt']['demands']
                by_id = {r['demandId']: r for r in demands}
                signal = drop_signal(self.context, run, None, by_id[protected_id], state['demands'][protected_id],
                                     [by_id[target_id].get('direction')])
                previous = (selection.get('evidence') or {}).get('matchingUpfDrops') or {}
                return (strict_fits(policy, state, demands, signal)
                        and previous.get('ipv4EgressCeilingBps') == signal['ipv4EgressCeilingBps']
                        and previous.get('direction') == signal['direction'])

            applied = await self._uncancelled(self._apply_qos(
                run, body, row, report, guard if selection.get('cap') == 'strict' else None))
            if applied == 'qos_interrupted':  # Nothing was written; never fall back to the first cap.
                return await skip(report, 'contention_stale') if await load() else None
        if not applied:
            return 'qos_failed'
        checkpoint, ops, since = applied
        judged = await self._observe_contention(run, body, policy, checkpoint, ops, since, load)
        if not judged:
            return None
        report, fields, outcome = judged
        await self.direct.save(run, qosPolicy=dict(report, **fields))
        # Returning ends the round at once; its cleanup revokes the cap whatever the outcome.
        if (outcome == 'recovery_unconfirmed' and policy['controller'] == 'agent' and 'retryMaxKbps' in policy
                and selection.get('cap') != 'strict'):
            outcome = await self._replan_contention(run, body, load, runner, policy, chosen, applied)
        signal = (selection.get('evidence') or {}).get('matchingUpfDrops') or {}
        if outcome == 'qos_observed' and signal.get('egressLimiter'):
            from backend.onprem.orchestration.managed_rounds.contention import limiter_removed
            # Local policy: a short grace for the next background sample, never query the UPF here.
            deadline = time.monotonic() + 6
            while current := await load():
                if current.get('managementStop') or _bindings(current, policy) != chosen:
                    return 'qos_interrupted'
                if limiter_removed(self.context, current, policy, signal, since):
                    return await self._observe_release(run, body, load, policy, verify_release=True)
                if time.monotonic() >= deadline:
                    break
                await asyncio.sleep(self.BASELINE_POLL)
        return outcome

    async def _contention_settled(self, run, body, current, load, policy, since):
        """Return (reason, measured report fields) when waiting cannot matter in a combined round, else None.

        Local policy: only complete evidence of both demands from windows begun after `since` counts.
        Either the live serving UPFs (TS 23.501 §6.3.3) are distinct, or the protected demand held its
        targets for WINDOWS windows. Nothing is sent to the PCF (TS 23.503 §6.3.1).
        """
        from backend.onprem.orchestration.managed_rounds.profile_choice import complete
        ids = policy['targetDemandId'], policy['protectedDemandId']
        view = dict(current, recentIntervals=_fresh(current, since))
        states = assurance(view, body.get('qualityTargets', {}))['demands']
        rows = {r['demandId']: r for r in current['startupReceipt']['demands']}
        if not all(complete(states.get(i) or {}) and rows[i].get('state') == 'traffic-active'
                   and not rows[i].get('trafficStopped') for i in ids):
            return None
        target, protected = (rows[i] for i in ids)
        chosen = _bindings(current, policy)
        if (target.get('upfId') and protected.get('upfId') and target['upfId'] != protected['upfId']
                and await self._contention_live(run, body, current, policy, baseline=False)):
            reason = 'contention_path_not_shared'
        elif states[ids[1]]['consecutiveMet'] >= WINDOWS:
            reason = 'protected_not_violated'
        else:
            return None
        latest = await load()  # The live read took time; a changed binding keeps waiting.
        if not latest or _bindings(latest, policy) != chosen:
            return None
        seen = [_observation(_reading(view, states[i], i), body['qualityTargets'][i]) for i in ids]
        return reason, dict(observation=seen[0], protectedObservation=seen[1])

    async def _contention_recheck(self, run, body, load, policy, chosen, since=None, applied=None):
        """Return (current, state, blocker), live SM proof between two reads; current None = not owned.

        `since` restricts the gate to receiver windows that began after it (local policy).
        """
        def gate(current):
            view = current if since is None else dict(current, recentIntervals=_fresh(current, since))
            state, blocker = _contention(view, body, policy, self.context)
            if current.get('managementStop') or _bindings(current, policy) != chosen:
                blocker = 'contention_stale'
            elif since is not None and not blocker and _recovered(view, body, policy['protectedDemandId']):
                blocker = 'protected_not_violated'
            return current, state, blocker

        # Local policy: allow one monitor cycle for a transient read failure. No write or model retry.
        deadline = time.monotonic() + 15
        while True:
            if not (current := await load()):
                return None, None, None
            result = gate(current)
            if not result[2]:
                if not await self._contention_live(run, body, current, policy, applied):
                    return current, result[1], 'contention_stale'
                if not (current := await load()):
                    return None, None, None
                result = gate(current)
            if result[2] != 'evidence_missing' or time.monotonic() >= deadline:
                return result
            await asyncio.sleep(self.BASELINE_POLL)

    async def _contention_samples(self, run, body, policy, since, load):
        return await asyncio.gather(*(self._observe_qos(run, body, policy[key], since, load)
                                      for key in ('targetDemandId', 'protectedDemandId')))

    async def _observe_contention(self, run, body, policy, checkpoint, ops, since, load):
        """Return (report, observation fields, outcome) of both demands, or None when not owned."""
        target_id, protected_id = policy['targetDemandId'], policy['protectedDemandId']
        # Local policy: a single borderline hit is not recovery. Judge both services on the
        # same snapshot, after the write, and require a sustained outcome on the protected UE.
        deadline = time.monotonic() + self.QOS_EVIDENCE_TIMEOUT
        while current := await load():
            view = dict(current, recentIntervals=_fresh(current, since))
            states = assurance(view, body['qualityTargets'])['demands']
            state = states[protected_id]
            observed = _reading(view, states[target_id], target_id)
            protected = _reading(view, state, protected_id)
            stable = max(state['consecutiveMet'], state['consecutiveBreaches']) >= WINDOWS
            if (stable and observed and protected) or time.monotonic() >= deadline:
                break
            await asyncio.sleep(self.BASELINE_POLL)
        else:
            return None
        observation = _observation(observed, body['qualityTargets'][target_id])
        observation['readback'] = await self._readback(run, checkpoint, ops)
        fields = dict(observation=observation, protectedObservation=dict(
            _observation(protected, body['qualityTargets'][protected_id]), readback=None,
            # Local: exact window counts of this phase; history never infers "sustained" without them.
            consecutiveMet=state['consecutiveMet'], consecutiveBreaches=state['consecutiveBreaches']))
        # Local policy: a readback that exists but does not prove the cap on the UPF is no evidence.
        readback = observation['readback'] or {}
        proven = readback.get('state') == 'applied' and readback.get('upfVerified') is True
        outcome = ('evidence_timeout' if not (observed and protected and proven)
                   else 'qos_observed' if state['consecutiveMet'] >= WINDOWS else 'recovery_unconfirmed')
        return current['managementReport']['qosPolicy'], fields, outcome

    async def _replan_contention(self, run, body, load, runner, policy, chosen, first):
        """At most one tighter cap on the same AF session, under the user's separate retryMaxKbps consent.

        TS 29.514 §4.2.3.2 (modify the application session), TS 29.512 §4.2.3 (PCF-initiated SM policy
        update). When to replan is local policy. Never replayed: the persisted 'selection' refuses a rerun.
        """
        checkpoint, ops, since = first
        target_id, protected_id = policy['targetDemandId'], policy['protectedDemandId']
        tighter = dict(policy, maxKbps=policy['retryMaxKbps'])
        deadline = time.monotonic() + self.QOS_EVIDENCE_TIMEOUT
        # Local: WINDOWS post-apply breaches with the background still above the tighter cap.
        while True:
            if not (current := await load()):
                return None
            # Local: any met window since the first cap is a rebound, so the breach is not sustained.
            view = dict(current, recentIntervals=_fresh(current, since))
            if _recovered(view, body, protected_id):
                return 'recovery_unconfirmed'
            if not _contention(view, body, tighter)[1]:
                break
            if time.monotonic() >= deadline:
                return 'recovery_unconfirmed'
            await asyncio.sleep(self.BASELINE_POLL)
        current, state, blocker = await self._contention_recheck(
            run, body, load, tighter, chosen, since, checkpoint)
        if not current:
            return None
        if blocker:
            return 'recovery_unconfirmed'
        try:
            from backend.onprem.orchestration.managed_rounds.contention import decide
            selection = await decide(runner, tighter, state, current['startupReceipt']['demands'], run, since)
        except Exception as error:
            logging.getLogger(__name__).warning('Round %s contention replan: %s', run, type(error).__name__)
            selection = dict(action='hold', reason='decision_failed')
        replan = dict(selection=selection, status='skipped',
                      maxKbps={d: policy['retryMaxKbps'][d] for d in checkpoint['qos']['maxKbps']})

        async def record(**fields):
            replan.update(fields)
            latest = await asyncio.to_thread(self.direct.store.current, run)
            await self.direct.save(run, qosPolicy=dict(latest['managementReport']['qosPolicy'], replan=dict(replan)))

        if selection.get('action') != 'apply':
            await record(reason=selection.get('reason'))
            return 'recovery_unconfirmed'

        async def save(value):
            await self.direct.save(run, target_id, pccCheckpoint=value)

        rows = {r['demandId']: r for r in current['startupReceipt']['demands']}
        async with self.context.resource_locks.hold('ue:' + rows[target_id]['ueId'], timeout=None):
            current, _, blocker = await self._contention_recheck(
                run, body, load, tighter, chosen, since, checkpoint)
            if not current:
                return None
            # The durable checkpoint must still be the session just applied (TS 29.514 §4.2.5.3 on termination).
            durable = await asyncio.to_thread(self.direct.store.pcc_checkpoint, run, target_id)
            if not blocker and not (durable and durable.get('appSessionId') and not durable.get('terminated')
                                    and all(durable.get(k) == checkpoint.get(k)
                                            for k in ('appSessionId', 'identity', 'epoch', 'qos'))):
                blocker = 'contention_stale'
            if not blocker and not await load():  # The user may have stopped during the store read.
                return None
            if blocker:
                await record(reason=blocker)
                return 'recovery_unconfirmed'

            async def patch():
                try:
                    await record(status='applying')
                    applied = await pcc.apply(ops, durable, dict(durable['qos'], maxKbps=replan['maxKbps']),
                                              durable['request']['notifUri'], save)
                    since = time.time()
                    await record(status='applied', applied=applied)
                    return since
                except Exception as error:
                    logging.getLogger(__name__).warning('Round %s PCC replan: %s', run, type(error).__name__)
                    await record(status='failed', reason=error.report['reason']
                                 if isinstance(error, pcc.PccError) else 'qos_internal_error')
                    return None

            since = await self._uncancelled(patch())
        if since is None:
            return 'qos_failed'
        judged = await self._observe_contention(run, body, policy, durable, ops, since, load)
        if not judged:
            return None
        _, fields, outcome = judged
        await record(**fields)
        return outcome

    async def _apply_qos(self, run, body, row, report, guard=None):
        """Under the UE lock, return (checkpoint, ops, time), the skip reason, or None on failure.

        A false `guard` after the last SMF/listener await returns 'qos_interrupted' with nothing written.
        """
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
            if 'agentAlternative' in policy:
                from backend.onprem.orchestration.managed_rounds.profile_choice import selected
                if not (profile := selected(policy, report.get('profileChoice'))):
                    raise pcc.PccError('No authorized profile decision')
                if profile != policy['profile']:
                    # The alternative is Non-GBR: same maximum, never a GFBR (TS 23.501 §5.7.2.5).
                    policy = dict(profile=profile, allowGbr=False, maxKbps=policy['maxKbps'])
            if (report.get('selection') or {}).get('cap') == 'strict':
                # Local consent: a stored choice grants nothing. The N5 rate (TS 29.514 §4.2.2) comes only
                # from the submitted grant, for its target demand, with a last-moment guard.
                if not (guard and policy.get('allowDirectRetryCap') is True and policy.get('controller') == 'agent'
                        and policy.get('trigger') == 'onContention' and policy.get('retryMaxKbps')
                        and policy.get('targetDemandId') == demand_id
                        and (body.get('managementGoals') or {}).get('qosPolicy') == policy):
                    raise pcc.PccError('No authorized strict cap')
                policy = dict(policy, maxKbps=policy['retryMaxKbps'])
            # Local policy, checked before any UE/SMF/PCF access: a session limit or GBR needs both directions.
            five_qi = pcc.PROFILE_5QI.get(policy['profile'])
            if ((policy['profile'] == 'session' or pcc.GBR_FIVE_QI.get(five_qi))
                    and row['direction'] != 'bidirectional'):
                raise pcc.PccError('This QoS profile needs bidirectional traffic')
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
            if guard and not await guard():
                return 'qos_interrupted'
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
            view = dict(current, recentIntervals=fresh)
            result = assurance(view, body.get('qualityTargets', {}))['demands'].get(demand_id)
            if reading := _reading(view, result, demand_id):
                return reading
            if time.monotonic() >= deadline:
                break
            await asyncio.sleep(self.BASELINE_POLL)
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
                await self.close_edit_window(run)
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
                    latest = await asyncio.to_thread(self.direct.store.current, run)
                    if (latest.get('iterationControl') or {}).get('paused'):
                        break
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
                    await self.open_edit_window(run)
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
                # A manually ended experiment has no managementStop but may still owe an NF restore.
                if current['stage'] == 'cleaning' and (current.get('managementStop') or await self._experiment(run)):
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
        retries = list(self._cleanup_retries.values())
        for task in retries:
            task.cancel()
        await asyncio.gather(*retries, return_exceptions=True)
        await self.direct.network_logs.close()
        await self.pcc_callback.shutdown()
        await self.direct.close_monitors()
