from __future__ import annotations
from backend.onprem.core.errors import EvidenceError, EvidenceIntegrityFault

from backend.onprem.core.contracts import ExecutionHooks
from backend.onprem.domain.scenarios.lifecycle import (
    current_reader,
    read_cleanup,
    mutate_current,
)
import asyncio
import logging
import json
import time
from copy import deepcopy
from contextlib import asynccontextmanager
from backend.onprem.core.errors import (
    RoundRuntimeBlocked,
    NativeWindowFailure,
)
from backend.onprem.core.time_codec import timestamp
from backend.onprem.domain.evidence.sessions import V2, IDENTITY_FIELDS, session_rows, session_identity
from backend.onprem.domain.evidence.measurements import ReceiverWindowBlocked
from backend.onprem.domain.capacity.path_calibration import CalibrationAdmission
from backend.onprem.runtime.clients.errors import native_window_reason
from backend.onprem.domain.evidence.measurements import validate_window
from backend.onprem.runtime.scenarios.engine import action, run_blocking, remaining_timeout
from backend.onprem.runtime.scenarios.engine import OwnedRoundCancelled, ScenarioRoundCancelled
from backend.onprem.runtime.scenarios.round_startup import _RoundStartupMixin
from backend.onprem.runtime.scenarios.round_execution import _RoundExecutionMixin


SYSTEM_AI_REQUEST_PREFIX = 'system-auto-'


class NativeRoundCoordinator(
    _RoundStartupMixin,
    _RoundExecutionMixin,
):
    """Serial scenario lifecycle and adaptive AI; UEController owns the process fence.

    snapshot() never refreshes observation timestamps. start/cancel/recover are
    asynchronous and must run in the same application event loop.
    """
    capabilities = {"start": False, "staticPolicy": False, "aiPolicy": False,
                    "reason": "startup_executor_not_configured"}

    def __init__(self, ledger, resources, *, poll_seconds=2, setup_timeout=900,
                 cleanup_timeout=180, result_seconds=2, verified_max_ues=1,
                 monotonic=time.monotonic, calibration=None, policy_bridge=None,
                 measurement_timings=None, intent_traffic_restorer=None, intent_traffic_renewer=None, wall_clock=time.time,
                  hooks=None, city_demand_observer=None, city_context=None):
        if type(hooks) is not ExecutionHooks:
            raise ValueError('Explicit runtime execution hooks required')
        self.hooks = hooks
        formal_city = (city_context is not None and getattr(resources, 'city_context', None) is city_context
            and getattr(city_context, 'round_ledger', None) is ledger
            and getattr(city_context, 'ue_controller', None) is resources.controller
            and callable(getattr(city_context, 'city_observation_capture_current', None))
            and callable(getattr(city_context, 'city_observation_capture_session_current', None))
            and getattr(city_context, 'city_deployment_executor', None) is not None)
        if city_context is not None and not formal_city:
            raise ValueError('Exact composed city runtime required')
        if (type(verified_max_ues) is not int
                or verified_max_ues not in (0, 1)
                or (verified_max_ues == 0 and not formal_city and not (
                    calibration is not None and isinstance(calibration, CalibrationAdmission)
                    and calibration.enabled))):
            raise ValueError("Scenario traffic admission requires scoped capacity or commissioning")
        self.ledger, self.resources = ledger, resources
        if city_demand_observer is not None and not callable(city_demand_observer):
            raise ValueError('City demand observer must be callable')
        self.city_demand_observer = city_demand_observer
        from backend.onprem.storage.journals.audit import MeasurementTimingRepository
        self.measurement_timings = (measurement_timings if measurement_timings is not None
                                    else MeasurementTimingRepository(ledger.path))
        self._owns_measurement_timings = measurement_timings is None
        if hasattr(self.resources, "round_reader"):
            self.resources.round_reader = current_reader(self.ledger)
        if hasattr(self.resources, "control_reader"):
            self.resources.control_reader = self.ledger.queries.batch_control
        if hasattr(self.resources, "request_cancel_check"):
            self.resources.request_cancel_check = self._check_cancel
        self.policy_bridge = policy_bridge
        self.verified_max_ues = verified_max_ues
        self.calibration = calibration if calibration is not None else CalibrationAdmission()
        if not isinstance(self.calibration, CalibrationAdmission):
            raise ValueError("Trusted operator calibration configuration required")
        self.capabilities = {**type(self).capabilities, **self.calibration.capabilities(),
                              "reason": ("Unverified commissioning: candidate load is not verified capacity; policies remain gated"
                                         if self.calibration.enabled else "NONE verified native profile remains at most 1 UE; policy strategies remain gated")}
        if formal_city:
            # Site/host admission and per-demand native proofs govern typed
            # startup. This is not a legacy verified throughput/cohort claim.
            self.capabilities.update(verifiedMaxUes=0, verifiedMaxUesScope='none',
                admissionMaxUes=None, admissionMode='city-demand-capacity')
        session_capabilities=getattr(resources,'session_workload_capabilities',None)
        if callable(session_capabilities):
            self.capabilities['sessionWorkload']=session_capabilities()
        self.capabilities.update(aiPolicy=False, groupAiPolicy=False,
            start=False, reason='startup_executor_not_configured')
        self.poll_seconds, self.setup_timeout = poll_seconds, setup_timeout
        self.cleanup_timeout, self.result_seconds = cleanup_timeout, result_seconds
        self._monotonic = monotonic
        self._lock = asyncio.Lock()
        self._task = None
        self._cancel = asyncio.Event()
        self._intent_lease_wake = asyncio.Event()
        # Population publication waits for the bounded sampler/RTT window;
        # ordinary measurement never owns the native population writer.
        self._population_window_lock = asyncio.Lock()
        self.population_refresh = None
        self.intent_traffic_restorer,self._wall_clock=intent_traffic_restorer,wall_clock
        self.intent_traffic_renewer=intent_traffic_renewer
        from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
        self.schedule = ScenarioScheduleRepository(ledger.database)

    def _update(self, **patch):
        return mutate_current(self.ledger, patch)

    def _action(self, item):
        return mutate_current(self.ledger, append=item)

    def _finish_action(self, identifier, *, snapshot_patch=None, **patch):
        return mutate_current(self.ledger, snapshot_patch, action_id=identifier, action_patch=patch)

    async def snapshot(self):
        snapshot = await asyncio.to_thread(current_reader(self.ledger))
        snapshot["capabilities"] = deepcopy(self.capabilities)
        from backend.onprem.domain.scenarios.lifecycle import maintenance_pending
        if maintenance_pending(snapshot):
            snapshot["capabilities"].update(start=False, staticPolicy=False, aiPolicy=False,
                                            reason="Maintenance reservation is unresolved")
        return snapshot



    def _spawn_ai_round(self, round_id, runner, arguments):
        """Background task for one AI round; False when one is already running for this run."""
        tasks = self.__dict__.setdefault('_automatic_ai_tasks', {})
        if round_id in tasks and not tasks[round_id].done():
            return False

        async def run():
            try:
                await runner(**arguments)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # The running workload stays owned; /ai/retry remains available.
                logging.getLogger(__name__).warning('background_ai_round_failed round=%s type=%s',
                                                    round_id, type(exc).__name__)

        task = asyncio.get_running_loop().create_task(run())
        tasks[round_id] = task
        task.add_done_callback(lambda done: tasks.pop(round_id, None) if tasks.get(round_id) is done else None)
        return True

    def schedule_automatic_ai(self, runner, round_id, principal, request_id, intent_id, snapshot_revision):
        """Run one AI round in the background after a successful start; returns its status."""
        if not callable(runner):
            return dict(status='blocked', reason='scenario.ai_runtime_unavailable')
        logging.getLogger(__name__).info('ai_round_scheduled trigger=automatic round=%s request=%s',
                                         round_id, request_id)
        arguments = dict(scenario_run_id=round_id, principal_id=principal, intent_id=intent_id,
            snapshot_revision=snapshot_revision,
            manual_request={'actor': principal, 'requestRef': (SYSTEM_AI_REQUEST_PREFIX + request_id)[:256]})
        if not self._spawn_ai_round(round_id, runner, arguments):
            return dict(status='scheduled', reason='scenario.ai_automatic_already_scheduled')
        return dict(status='scheduled', reason='scenario.ai_automatic_started')

    async def cancel(self, round_id, request_id=None):
        """Retired entry: reject before accessing journals or native resources."""
        raise RoundRuntimeBlocked('scenario.legacy_cleanup_retired')

    async def recover(self):
        """Invoke once after native controller acquires its process fence."""
        async with self._lock:
            self._maintenance_guard()
            current = read_cleanup(self.ledger)
            if current.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1':
                # A restart is not authorization to repeat native sends, renew
                # evidence, resume AI, or run legacy whole-network cleanup.
                # Explicit read-only startup reconciliation owns further reads.
                return current
            if current.get('roundId'):
                raise RoundRuntimeBlocked('scenario.legacy_cleanup_retired')

    def execution_drained(self):
        """Release publication can precede the final fixture journal closeout."""
        return self._task is None or self._task.done()

    @asynccontextmanager
    async def dispatch_reconciliation_guard(self):
        """Keep starts and UE writes fenced through journal readback and queue CAS."""
        from backend.onprem.core.errors import ContractError
        await asyncio.wait_for(self._lock.acquire(), timeout=remaining_timeout(15))
        try:
            if not self.execution_drained():
                yield False
                return
            controller = getattr(self.resources, 'controller', None)
            if controller is None:
                yield False
                return
            await asyncio.wait_for(controller._lock.acquire(), timeout=remaining_timeout(15))
            try:
                if controller._needs_recovery:
                    yield False
                    return
                def clear():
                    from backend.onprem.storage.ue.generations import HeldUERepository
                    from backend.onprem.storage.ue.population import PopulationTransitionJournal
                    controller._assert_startup_not_quarantined()
                    controller.store.assert_no_active_exceptional()
                    with controller.store.connect() as db:
                        HeldUERepository.assert_no_held(db)
                        PopulationTransitionJournal.assert_no_pending(db)
                    traffic = getattr(self.resources, 'traffic_execution', None)
                    return (not getattr(traffic, '_continuous_stopping', False)
                            and not getattr(traffic, '_continuous_reservations', {})
                            and not getattr(traffic, '_continuous_jobs', {})
                            and not getattr(traffic, '_continuous_flow_leases', {})
                            and not getattr(traffic, '_nf_campaign_samples', 0))
                try:
                    drained = await run_blocking(clear)
                except (EvidenceError, ContractError):
                    drained = False  # A known native obligation is not a failed journal read.
                yield drained
            finally:
                controller._lock.release()
        finally:
            self._lock.release()

    async def wait(self):
        if self._task:
            await asyncio.shield(self._task)

    async def close(self):
        # Do not cancel asyncio.to_thread workers: the bounded native commands
        # must return before normal owned cleanup can be claimed.
        self._cancel.set()
        await self.wait()
        if self._owns_measurement_timings:
            await asyncio.to_thread(self.measurement_timings.close, 5.)

    async def _measure_locked(self, stage, *, deadline=None):
        publication = await self._measure_traffic(stage)
        if isinstance(publication,dict) and publication.get('campaignPaused') is True:
            return publication
        remember = getattr(self.ledger.publications, 'retain_completed_observation', None)
        if callable(remember) and not self._cancel.is_set():
            scope = await asyncio.to_thread(self.ledger.queries.ownership_control)
            await asyncio.to_thread(remember, scope['roundId'], scope['generation'])
            # Retaining the completed cohort is an observation-only successor;
            # advance the publication CAS cursor to that exact sequence.
            if isinstance(publication, dict) and publication.get('controlOnly') is True:
                publication = await asyncio.to_thread(self.ledger.queries.ownership_control)
        observe = getattr(self.resources, "measure_rtt", None)
        if not callable(observe) or self._cancel.is_set() or (deadline is not None and self._monotonic() >= deadline):
            return publication
        try:
            snapshot = await asyncio.to_thread(current_reader(self.ledger))
            if snapshot.get('populationPending'):
                return publication
        except Exception as exc:
            logging.getLogger(__name__).warning("rtt.sidecar_scope_unavailable errorType=%s", type(exc).__name__)
            return publication
        windows = [a for a in snapshot.get("actions", []) if a.get("accepted") is True
                   and a.get("kind") in {"traffic_window", "traffic_aggregate"} and a.get("stage") == stage]
        if not windows:
            return publication
        traffic_id = windows[-1]["id"]
        # A failed/unsupported diagnostic cannot overwrite receiver evidence or
        # turn a real traffic result into a synthetic success/failure.
        try:
            observed = await observe(snapshot, cancelled=self._cancel.is_set,
                                     deadline=min(time.monotonic()+12, deadline) if deadline is not None else time.monotonic()+12)
        except Exception:
            from backend.onprem.domain.evidence.identity import cohort_fingerprint
            observed = {"roundId": snapshot["roundId"], "generation": snapshot["generation"],
                        "cohortSha256": cohort_fingerprint(snapshot),
                        "status": "missing", "source": "native-ue-tun-icmp", "statistic": "mean",
                        "rows": [], "reason": "rtt.probe_unavailable", "startedAt": None, "finishedAt": None,
                        "relation": "adjacent-probe-window", "sameTrafficWindow": False}
        if observed is not None and not self._cancel.is_set():
            try:
                await asyncio.to_thread(self.ledger.publications.save_rtt_observation, snapshot["roundId"], snapshot["generation"], traffic_id, observed)
            except Exception as exc:
                logging.getLogger(__name__).warning("rtt.sidecar_persistence_failed roundId=%s trafficActionId=%s errorType=%s",
                    snapshot["roundId"], traffic_id, type(exc).__name__)
        return publication

    async def _measure_traffic(self, stage):
        self._check_cancel()
        begin = getattr(self.ledger.publications, 'begin_measurement', None)
        if callable(begin):
            scope = await asyncio.to_thread(self.ledger.queries.ownership_control)
            snapshot = await asyncio.to_thread(begin, scope['roundId'], scope['generation'], stage)
        else:
            snapshot = await asyncio.to_thread(self._update, stage=stage, measurements=[])
        self._check_cancel()
        sampling_view = getattr(self.resources, 'population_sampling_view', None)
        if callable(sampling_view):
            snapshot = sampling_view(snapshot)
        from backend.onprem.runtime.scenarios.native_round_resources import NativeRoundResources
        continuous = (isinstance(self.resources, NativeRoundResources)
                      and type(getattr(self.resources.traffic_execution, 'continuous_directory', None)) is str)
        owned_rows = session_rows(snapshot)
        if snapshot.get('schemaVersion') == V2 and not owned_rows:
            # Last-member withdrawal keeps a live owned lease without making
            # an empty receiver window look like measured service success.
            return None
        jobs = await self.resources.traffic_jobs(snapshot)
        if len(jobs) != len(owned_rows) * 2:
            raise RoundRuntimeBlocked("Each UE requires independent UL and DL receiver windows")
        expected = {(session_identity(row), direction) for row in owned_rows for direction in ("ul", "dl")}
        actual = [(session_identity(job["binding"]), job["direction"]) for job in jobs]
        owners = {session_identity(row): row for row in owned_rows}
        if (len(expected) != len(jobs) or len(set(actual)) != len(actual) or set(actual) != expected
                or any(job["binding"] != {**owners[session_identity(job["binding"])],
                                         "ip": owners[session_identity(job["binding"])]["ueIp"],
                                         "generation": snapshot["generation"]} for job in jobs)):
            raise RoundRuntimeBlocked("Traffic jobs must cover each exact owned UE once per direction")
        journal = action("traffic_window", stage=stage, jobs=jobs)
        if snapshot.get('schemaVersion') == V2:
            workload = self.resources.session_workload(snapshot)
            from backend.onprem.domain.scenarios.workload import session_rates
            journal.update(workload=workload,offeredBySession=session_rates(workload))
        self._action(journal)  # Exact identities/ports are durable before exec.
        cohort_reports = None
        cohort_error = None
        cohort_phase = 'continuous_prepare'
        cohort_diagnostic = {}
        if continuous:
            from backend.onprem.runtime.scenarios.engine import NativeDeadline
            # Launch and coherent measurement are different bounded phases.
            # Establish their composite limit ONCE, before either phase starts;
            # the capture port still has its unchanged duration+10 local limit
            # plus bounded controller admission; native capture and every
            # source still have independent 15s limits.
            concurrency = self.resources.concurrency
            if type(concurrency) is not int or not 1 <= concurrency <= 8 or not jobs:
                raise RoundRuntimeBlocked('Continuous cohort requires bounded nonempty scheduling')
            window_budget = max(job['duration']+10 for job in jobs)
            prepare_budget = ((len(jobs)+concurrency-1)//concurrency)*window_budget
            began_at = time.time()
            prepare_deadline = NativeDeadline.at(began_at+prepare_budget)
            admission_budget = 15
            deadline = NativeDeadline.at(began_at+prepare_budget+admission_budget+window_budget)
            cohort_diagnostic.update(prepareBudgetSeconds=prepare_budget,
                                     admissionBudgetSeconds=admission_budget,
                                     captureBudgetSeconds=window_budget,
                                     operationBudgetSeconds=prepare_budget+admission_budget+window_budget)
            started = time.monotonic()
            try:
                from backend.onprem.runtime.resources.calibration import CampaignPause
                prepared = await self.resources.ensure_continuous_jobs(jobs, deadline=prepare_deadline)
                self._check_cancel()
                cohort_diagnostic['prepareSeconds'] = time.monotonic()-started
                if type(prepared) is CampaignPause:
                    cohort_reports = [prepared]*len(jobs)
                else:
                    cohort_phase = 'continuous_capture'
                    cohort_reports = await self._capture_ready_windows(jobs, prepared, deadline)
                    cohort_diagnostic.update(getattr(self.resources.traffic_execution, '_continuous_capture_diagnostic', {}))
                self._check_cancel()
            except (OwnedRoundCancelled, ScenarioRoundCancelled) as exc:
                cohort_error = exc
            except Exception as exc:
                cohort_error = exc
                diagnostic = getattr(exc, 'continuous_capture_diagnostic', None)
                if type(diagnostic) is dict:
                    cohort_diagnostic.update(diagnostic)
            cohort_diagnostic.update(phase=cohort_phase, elapsedSeconds=time.monotonic()-started)
        semaphore = asyncio.Semaphore(self.resources.concurrency)
        rows = {}
        closing_capture = {}  # This measurement window only; never a reusable cache.
        async def sample(job):
            async with semaphore:
                try:
                    self._check_cancel()
                    from backend.onprem.runtime.scenarios.native_round_resources import NativeRoundResources
                    if cohort_error is not None:
                        raise cohort_error
                    report = (cohort_reports[jobs.index(job)] if continuous else
                        await self.resources.sample(job, **({'closing_capture': closing_capture}
                            if isinstance(self.resources, NativeRoundResources) else {})))
                    self._check_cancel()
                    from backend.onprem.runtime.resources.calibration import CampaignPause
                    if type(report) is CampaignPause:return report
                except (OwnedRoundCancelled, ScenarioRoundCancelled):
                    raise
                except Exception as exc:
                    from backend.onprem.runtime.traffic.capability import native_command_diagnostic, native_ownership_diagnostic
                    from backend.onprem.runtime.traffic.interval_evidence import continuous_guard_diagnostic
                    failure=NativeWindowFailure(cohort_phase if continuous else "native_sample", native_window_reason(exc),
                        exc.diagnostic if type(exc) is ReceiverWindowBlocked else (native_ownership_diagnostic(exc) or native_command_diagnostic(exc)))
                    failure.guard_failure=continuous_guard_diagnostic(exc)
                    if failure.guard_failure is not None:
                        logging.getLogger(__name__).warning('traffic.continuous_guard_failure %s',
                            json.dumps(failure.guard_failure,sort_keys=True,allow_nan=False))
                    raise failure from None
                try:
                    validate_window(job, report, allow_zero=snapshot.get('strategy') == 'none')
                except Exception as exc:
                    raise NativeWindowFailure("receipt_validation", native_window_reason(exc)) from None
                binding = job["binding"]
                row = rows.setdefault(session_identity(binding), {k: binding[k] for k in ("supi", "scenario", "sessionId", "podUid", "ueIp", "tun", "upf")}
                                      | {k: binding[k] for k in IDENTITY_FIELDS + ('sst', 'sd', 'pfcpSeid', 'upfEpoch') if k in binding}
                                      | {"roundId": snapshot["roundId"], "generation": snapshot["generation"],
                                         "policyRevision": snapshot["policyRevision"], "source": "receiver",
                                         "observedAt": None, "receivedUplinkMbps": None, "receivedDownlinkMbps": None,
                                         "rttMs": None, "windows": []})
                row["receivedUplinkMbps" if job["direction"] == "ul" else "receivedDownlinkMbps"] = report["receivedMbps"]
                row["windows"].append(report)
                # Oldest constituent window controls freshness; never re-date UL
                # merely because the later reverse-DL command has completed.
                row["observedAt"] = timestamp(min(w["finishedAt"] for w in row["windows"]))
                try:
                    self._update(measurements=list(rows.values()),
                                 observedAt=timestamp(min(w["finishedAt"] for row in rows.values() for w in row["windows"])))
                except Exception as exc:
                    raise NativeWindowFailure("receipt_persistence", native_window_reason(exc)) from None
                return report
        results = await asyncio.gather(*(sample(job) for job in jobs), return_exceptions=True)
        from backend.onprem.runtime.resources.calibration import CampaignPause
        pauses=[r for r in results if type(r) is CampaignPause]
        if pauses and all(type(r) is CampaignPause or not isinstance(r,BaseException) for r in results):
            self._finish_action(journal['id'],accepted=False,installed=False,effectVerified=False,
                campaignPaused=True,reasonCode=pauses[0].reason,finishedAt=timestamp())
            return {'campaignPaused':True,'campaignId':pauses[0].campaign_id,'state':pauses[0].state}
        # gather drains every bounded process before cleanup, even after cancel.
        cancellation_types = (OwnedRoundCancelled, ScenarioRoundCancelled)
        failures=[r for r in results if isinstance(r,BaseException) and type(r) not in cancellation_types]
        cancellations=[r for r in results if type(r) in cancellation_types]
        if cancellations and not failures:
            owned=(self._scenario_cancellation() if type(cancellations[0]) is ScenarioRoundCancelled
                else self._owned_cancellation())
            if owned is not None and all(type(r) is type(owned) and r.cancellation==owned.cancellation for r in cancellations):
                self._finish_action(journal['id'],cancelled=True,accepted=False,
                    cancellation=deepcopy(owned.cancellation),finishedAt=timestamp())
                raise owned
            failures=[RoundRuntimeBlocked('Owned drain authority changed during cancellation')]
        if failures:
            diagnostics = []
            for job, result in zip(jobs, results):
                if not isinstance(result, BaseException) or type(result) in cancellation_types:
                    continue
                entry = {"direction": job["direction"], "port": job["port"],
                         "phase": result.phase if type(result) is NativeWindowFailure else "worker",
                         "reasonCode": result.reason_code if type(result) is NativeWindowFailure else "traffic.unexpected_failure"}
                if type(result) is NativeWindowFailure and result.diagnostic is not None:
                    entry["receiverWindow"] = result.diagnostic
                if type(result) is NativeWindowFailure and getattr(result,'guard_failure',None) is not None:
                    entry['guardFailure']=result.guard_failure
                diagnostics.append(entry)
            self._finish_action(journal["id"], failureDiagnostics=diagnostics, finishedAt=timestamp(),
                **({'captureDiagnostics': cohort_diagnostic} if continuous else {}))
            raise RoundRuntimeBlocked("One or more actual receiver windows failed")
        # A later DL/queued UE can outlive an earlier UL's freshness budget.
        now = time.time()
        for job, report in zip(jobs, results):
            try:
                validate_window(job, report, now=now, allow_zero=snapshot.get('strategy') == 'none')
            except Exception as exc:
                self._finish_action(journal["id"], failureDiagnostics=[{
                    "direction": job["direction"], "port": job["port"],
                    "phase": "joint_freshness", "reasonCode": native_window_reason(exc)}],
                    finishedAt=timestamp())
                raise RoundRuntimeBlocked("One or more actual receiver windows failed") from None
        self._finish_action(journal["id"], accepted=True, installed=True, effectVerified=True,
                            finishedAt=timestamp(), reports=results,
                            **({'captureDiagnostics': cohort_diagnostic} if continuous else {}),
                            **({'cleanupVerified': True} if snapshot.get('schemaVersion') == V2 else {}))
        await self._publish_city_demand_observation(snapshot)

def terminal_cleanup_authorizer(controller, ledger):
    """Do not derive native teardown authority from retired scenario receipts."""
    def authorize(pod):
        raise EvidenceIntegrityFault('scenario.legacy_cleanup_retired')
    return authorize
