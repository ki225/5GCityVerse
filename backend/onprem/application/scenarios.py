"""Scenario and UE use cases sharing one admission lock and durable ledger."""
import asyncio
import re

from backend.onprem.application.errors import ApplicationError
from backend.onprem.scenarios.contracts import MAX_ROUND_UES, RequestIdConflict, RoundConflict, RoundUnavailable, validate_scenario_request
from backend.onprem.runtime.ue import validate_counts
from backend.onprem.runtime.errors import EvidenceUnavailable
from backend.onprem.runtime.errors import RoundRuntimeBlocked
from backend.onprem.scenarios.presentation import with_traffic_counts
from backend.onprem.traffic.admission import admit_traffic, TrafficAdmissionBlocked


class ScenarioService:
    def __init__(self, context):
        self.context = context

    @staticmethod
    def _legacy_snapshot(snapshot):
        # These new internal contracts are exposed only by opt-in observation
        # endpoints; strict legacy full/start/cancel clients keep their schema.
        return {k: v for k, v in snapshot.items() if k not in {"qosObjectives", "rttObservations"}}

    def _observation_scope(self, round_id, *, hydrate=True, display=False):
        """Read an exact durable round without refreshing its network evidence."""
        try:
            snapshot = (self.context.round_ledger.observation_display_snapshot(round_id) if display else
                        self.context.round_ledger.observation_snapshot(round_id, hydrate=hydrate))
        except KeyError as exc:
            raise ApplicationError(404, "ROUND_NOT_FOUND", "Scenario round was not found") from exc
        runtime = getattr(self.context.round_coordinator, "adaptive_runtime", None)
        journal = getattr(runtime, "journal_path", None)
        path = journal.with_name(journal.stem + ".graph-evidence.db") if journal is not None else None
        return snapshot, runtime, path

    async def observability(self, round_id):
        def read():
            from backend.onprem.scenarios.observability import observability
            snapshot, runtime, path = self._observation_scope(round_id, display=True)
            status = getattr(runtime, "status", None)
            result = observability(snapshot, graph_path=path, runtime_status=status() if callable(status) else None,
                journal_path=getattr(runtime, "journal_path", None),
                capabilities=getattr(self.context.round_coordinator, "capabilities", None))
            # Round history is anchored to the original receiver observation.
            # Current runtime health has its own /api/onprem/topology endpoint.
            from datetime import datetime
            import math
            from backend.onprem.evidence.topology import unknown_nodes
            monitor = getattr(self.context, 'topology_monitor', None)
            stamp = snapshot.get('observedAt')
            health = None
            if monitor is not None and stamp:
                try:
                    moment = datetime.fromisoformat(stamp.replace('Z','+00:00')).timestamp() if isinstance(stamp, str) else float(stamp)
                    if not math.isfinite(moment):
                        raise ValueError('Invalid observation time')
                    health = monitor.snapshot(at=moment,
                        round_id=snapshot['roundId'], generation=snapshot['generation'])
                except (ValueError, TypeError):
                    pass
            if health is not None and health['fresh']:
                result['nodeStates'] = health['nodeStates']
            else:
                result.setdefault('nodeStates', unknown_nodes('no_saved_evidence'))
            return result
        return await asyncio.to_thread(read)

    @staticmethod
    def _action_query(cycle=None, action_id=None, call_id=None):
        from backend.onprem.scenarios.observability import page_arguments
        if cycle is not None:
            cycle = page_arguments(cycle, 1)[0]
            if cycle > 10000:
                raise ValueError("Action cycle must be between 0 and 10000")
        if any(value is not None and (not isinstance(value, str) or re.fullmatch(r"[A-Za-z0-9_.:-]{1,256}", value) is None)
               for value in (action_id, call_id)):
            raise ValueError("Invalid action or call id")
        return cycle, action_id, call_id

    async def observation_events(self, round_id, *, after=0, limit=100, cycle=None, action_id=None, call_id=None, role=None):
        def read():
            from backend.onprem.scenarios.observability import event_page, page_arguments
            page_arguments(after, limit)
            if role is not None and role not in {"planner", "executor", "validator"}:
                raise ValueError("Invalid agent role")
            selected_cycle, selected_action, selected_call = self._action_query(cycle, action_id, call_id)
            snapshot, runtime, path = self._observation_scope(round_id, hydrate=False)
            return event_page(path, snapshot, after=after, limit=limit, cycle=selected_cycle,
                action_id=selected_action, call_id=selected_call, role=role, journal_path=getattr(runtime, "journal_path", None))
        try:
            return await asyncio.to_thread(read)
        except ValueError as exc:
            raise ApplicationError(400, "INVALID_OBSERVABILITY_QUERY", str(exc)) from exc

    async def action_evidence(self, round_id, *, cycle=None, action_id=None, call_id=None):
        def read():
            from backend.onprem.agents.action_observability import action_evidence
            selected_cycle, selected_action, selected_call = self._action_query(cycle, action_id, call_id)
            if selected_cycle is None and selected_action is None and selected_call is None:
                raise ValueError("Select an action cycle, actionId or callId")
            snapshot, runtime, path = self._observation_scope(round_id, hydrate=False)
            return action_evidence(snapshot, graph_path=path, journal_path=getattr(runtime, "journal_path", None),
                cycle=selected_cycle, action_id=selected_action, call_id=selected_call)
        try:
            return await asyncio.to_thread(read)
        except ValueError as exc:
            raise ApplicationError(400, "INVALID_OBSERVABILITY_QUERY", str(exc)) from exc

    async def action_logs(self, round_id, *, cycle=None, action_id=None, call_id=None, role=None, after=0, limit=100):
        def read():
            from backend.onprem.agents.topology_observability import action_logs
            from backend.onprem.scenarios.observability import page_arguments
            cursor, count = page_arguments(after, limit)
            if count > 100 or role is not None and role not in {"planner", "executor", "validator"}:
                raise ValueError("Invalid log limit or agent role")
            selected_cycle, selected_action, selected_call = self._action_query(cycle, action_id, call_id)
            if selected_cycle is None and selected_action is None and selected_call is None:
                raise ValueError("Select an action cycle, actionId or callId")
            snapshot, runtime, path = self._observation_scope(round_id, hydrate=False)
            return action_logs(snapshot, graph_path=path, journal_path=getattr(runtime, "journal_path", None),
                cycle=selected_cycle, action_id=selected_action, call_id=selected_call, role=role, after=cursor, limit=count)
        try:
            return await asyncio.to_thread(read)
        except ValueError as exc:
            raise ApplicationError(400, "INVALID_OBSERVABILITY_QUERY", str(exc)) from exc

    async def observation_measurements(self, round_id, *, after=0, limit=100, scenario=None):
        def read():
            from backend.onprem.scenarios.observability import measurement_page, page_arguments
            page_arguments(after, limit)
            snapshot, _runtime, _path = self._observation_scope(round_id, display=True)
            return measurement_page(snapshot, after=after, limit=limit, scenario=scenario)
        try:
            return await asyncio.to_thread(read)
        except ValueError as exc:
            raise ApplicationError(400, "INVALID_OBSERVABILITY_QUERY", str(exc)) from exc

    async def measurement_timings(self, round_id, *, after=0, limit=10):
        def read():
            from backend.onprem.scenarios.observability import page_arguments
            from backend.onprem.storage.measurement_timings import MeasurementTimingRepository
            cursor, count = page_arguments(after, limit)
            if count > 20:
                raise ValueError('Timing page limit must not exceed 20')
            snapshot, _, _ = self._observation_scope(round_id, hydrate=False)
            return MeasurementTimingRepository(self.context.round_ledger.path).page(
                round_id, snapshot['generation'], after=cursor, limit=count)
        try:
            return await asyncio.to_thread(read)
        except ValueError as exc:
            raise ApplicationError(400, 'INVALID_TIMING_QUERY', str(exc)) from exc

    async def resources(self, round_id):
        from backend.onprem.agents.observations import PlannerObservations
        current = await asyncio.to_thread(self.context.round_ledger.current)
        if current.get('roundId') != round_id:
            raise ApplicationError(409, 'RESOURCE_SCOPE_NOT_CURRENT', 'Live resources require the current scenario')
        runtime = getattr(self.context.round_coordinator, 'adaptive_runtime', None)
        driver = getattr(getattr(runtime, 'qer_provider', None), 'driver', None)
        observer = PlannerObservations(lambda: current, driver=driver)
        return {'roundId': round_id, 'generation': current['generation'],
                'resources': await asyncio.to_thread(observer.resource_snapshot)}

    async def current(self, view="full"):
        ctx = self.context
        if view not in {"full", "summary"}:
            raise ApplicationError(400, "INVALID_SCENARIO_VIEW", "view must be full or summary")
        from backend.onprem.capacity.admission import CalibrationAdmission
        from backend.onprem.scenarios.presentation import project_round_summary
        if ctx.round_coordinator is None:
            def unavailable():
                value = (ctx.round_ledger.summary_snapshot() if view == "summary"
                         else ctx.round_ledger.current())
                value["capabilities"] = {
                    **CalibrationAdmission().capabilities(), "start": False,
                    "staticPolicy": False, "aiPolicy": False, "reason": ctx.round_unavailable_reason,
                }
                return value
            snapshot = await asyncio.to_thread(unavailable)
        elif view == "summary":
            snapshot = await ctx.round_coordinator.summary_snapshot()
        else:
            snapshot = await ctx.round_coordinator.snapshot()
        if (ctx.application_shutting_down or ctx.application_maintenance
                or (view == "full" and ctx.maintenance_blocked())
                or (ctx.round_coordinator is not None
                    and not await asyncio.to_thread(ctx.runtime_policy_clear))):
            snapshot["capabilities"] = {
                **snapshot["capabilities"], "start": False, "staticPolicy": False, "aiPolicy": False,
                "reason": "Admission stopped or policy ownership is unresolved",
            }
        snapshot = with_traffic_counts(snapshot)
        snapshot['lifecycle'] = await asyncio.to_thread(ctx.scenario_schedule.lifecycle, snapshot)
        if ctx.application_shutting_down or ctx.application_maintenance or ctx.round_coordinator is None:
            snapshot['lifecycle'].update(canSubmitEvaluation=False, submissionMode='blocked')
        if view == "summary":
            return project_round_summary(snapshot)
        from backend.onprem.scenarios.presentation import project_agent_runtime
        if "agentRuntime" in snapshot:
            progress = project_agent_runtime(snapshot["agentRuntime"])
            if progress is None:
                snapshot.pop("agentRuntime")
            else:
                snapshot["agentRuntime"] = progress
        return self._legacy_snapshot(snapshot)

    async def preview(self, payload):
        """Validate and compile demand without touching UE, policy or round state."""
        from backend.onprem.scenarios.service_requirements import ServiceRequirementCompiler
        body = validate_scenario_request(payload)
        contract = (ServiceRequirementCompiler.compile(body["serviceRequirements"], body, traffic_mode=body.get("trafficMode"))
                    if "serviceRequirements" in body else None)
        warnings = list(contract["warnings"]) if contract else []
        admitted = True
        try:
            admit_traffic(body)
        except TrafficAdmissionBlocked as exc:
            admitted = False
            warnings.append({"code": exc.code, "detail": str(exc)})
        return {"schemaVersion": "cityverse.service-preview/v1", "admissible": admitted,
                "networkCapacityVerified": False, "resolvedRequirements": contract,
                "capabilities": ServiceRequirementCompiler.capabilities(), "warnings": warnings}

    async def service_capabilities(self):
        from backend.onprem.scenarios.service_requirements import ServiceRequirementCompiler
        from backend.onprem.traffic.planning import _PROFILES
        return {**ServiceRequirementCompiler.capabilities(), "trafficDefaults": {
            name: {"slice": row[0], "protocol": "udp", "offeredUplinkMbpsPerUe": row[1] / 1000,
                   "offeredDownlinkMbpsPerUe": row[1] / 1000} for name, row in _PROFILES.items()}}

    async def sla(self, round_id):
        from backend.onprem.scenarios.objectives import round_sla_assessment
        def read():
            snapshot, _runtime, _path = self._observation_scope(round_id, display=True)
            return {"roundId": snapshot["roundId"], "generation": snapshot["generation"],
                    "assessment": round_sla_assessment(snapshot)}
        return await asyncio.to_thread(read)

    async def start(self, payload):
        ctx = self.context
        body = validate_scenario_request(payload)
        try:
            replay = await asyncio.to_thread(ctx.round_ledger.replay_request, body)
            if replay is not None:
                return self._legacy_snapshot(with_traffic_counts(replay))
            queued = await asyncio.to_thread(ctx.scenario_schedule.replay, body)
            if queued is not None:
                return queued
            admit_traffic(body)
            if ctx.round_coordinator is None:
                raise ApplicationError(503, "RUNTIME_UNAVAILABLE", "Native scenario traffic/policy capability verification is incomplete")
            async with ctx.application_admission_lock:
                if ctx.maintenance_blocked():
                    raise ApplicationError(409, "MAINTENANCE_UNRESOLVED", "Native maintenance remains quarantined")
                if ctx.application_shutting_down:
                    raise ApplicationError(503, "RUNTIME_STOPPING", "Native runtime is draining owned work")
                replay = await asyncio.to_thread(ctx.round_ledger.replay_request, body)
                if replay is not None:
                    return self._legacy_snapshot(with_traffic_counts(replay))
                queued = await asyncio.to_thread(ctx.scenario_schedule.replay, body)
                if queued is not None:
                    return queued
                current = await asyncio.to_thread(ctx.round_ledger.current)
                state = await asyncio.to_thread(ctx.scenario_schedule.lifecycle, current)
                entries = await asyncio.to_thread(ctx.scenario_schedule.entries)
                if not state['canSubmitEvaluation'] or any(e['status'] == 'dispatching' for e in entries):
                    raise ApplicationError(409, 'ENVIRONMENT_PREPARING', 'Scenario environment is being prepared or released')
                if (current.get('roundId') and current['stage'] != 'completed') or entries:
                    receipt = await asyncio.to_thread(ctx.scenario_schedule.enqueue, body)
                    ctx.scenario_scheduler.wake()
                    return receipt
                if not await asyncio.to_thread(ctx.runtime_policy_clear):
                    raise ApplicationError(409, "POLICY_OUTCOME_UNKNOWN", "Native policy ownership is unresolved")
                receipt = await asyncio.to_thread(ctx.scenario_schedule.enqueue, body)
                dispatched = await ctx.scenario_scheduler.dispatch(receipt)
                if dispatched.get('schemaVersion') == 'cityverse.scenario-submission/v1':
                    return dispatched
                return self._legacy_snapshot(with_traffic_counts(dispatched))
        except TrafficAdmissionBlocked as exc:
            raise ApplicationError(503, exc.code, str(exc)) from exc
        except RequestIdConflict as exc:
            raise ApplicationError(409, "REQUEST_ID_CONFLICT", str(exc)) from exc
        except (RoundRuntimeBlocked, RoundUnavailable) as exc:
            raise ApplicationError(503, "RUNTIME_UNAVAILABLE", str(exc)) from exc
        except RoundConflict as exc:
            raise ApplicationError(409, "ROUND_CONFLICT", str(exc)) from exc

    async def queue(self, request_id=None):
        if request_id is not None:
            receipt = await asyncio.to_thread(self.context.scenario_schedule.find, request_id=request_id)
            if receipt is None:
                raise ApplicationError(404, 'SUBMISSION_NOT_FOUND', 'Scenario submission was not found')
            return receipt
        return {'schemaVersion': 'cityverse.scenario-queue/v1',
                'entries': await asyncio.to_thread(self.context.scenario_schedule.entries)}

    async def cancel_queued(self, queue_id):
        ctx = self.context
        async with ctx.application_admission_lock:
            try:
                receipt = await asyncio.to_thread(ctx.scenario_schedule.find, queue_id=queue_id)
                if receipt is None:
                    raise KeyError(queue_id)
                if receipt['status'] == 'cancelled':
                    return receipt
                result = await asyncio.to_thread(ctx.scenario_schedule.transition, queue_id, 'cancelled', expected={'queued','blocked'})
                ctx.scenario_scheduler.wake()
                return result
            except KeyError as exc:
                raise ApplicationError(404, 'SUBMISSION_NOT_FOUND', 'Scenario submission was not found') from exc
            except RoundConflict as exc:
                raise ApplicationError(409, 'SUBMISSION_ALREADY_STARTED', 'Cancel the owning scenario round instead') from exc

    async def cancel(self, round_id):
        ctx = self.context
        if ctx.round_coordinator is None:
            raise ApplicationError(503, "SCENARIO_CAPABILITY_UNAVAILABLE", "Native coordinator is unavailable")
        async with ctx.application_admission_lock:
            if ctx.application_shutting_down or ctx.maintenance_blocked():
                raise ApplicationError(409, "MAINTENANCE_UNRESOLVED", "Native admission is stopped")
            try:
                return self._legacy_snapshot(await ctx.round_coordinator.cancel(round_id))
            except RoundConflict as exc:
                raise ApplicationError(409, "ROUND_CONFLICT", str(exc)) from exc

    async def set_ues(self, payload):
        ctx = self.context
        counts = validate_counts(payload)
        if sum(counts.values()) > MAX_ROUND_UES:
            raise ValueError(f"On-prem application total UE count must not exceed {MAX_ROUND_UES}")
        async with ctx.application_admission_lock:
            if ctx.maintenance_blocked():
                raise ApplicationError(409, "MAINTENANCE_UNRESOLVED", "Native maintenance blocks all UE writes")
            if ctx.application_shutting_down:
                raise ApplicationError(503, "RUNTIME_STOPPING", "Native runtime is draining owned work")
            if sum(counts.values()) and not await asyncio.to_thread(ctx.runtime_policy_clear):
                raise ApplicationError(409, "POLICY_OUTCOME_UNKNOWN", "Native policy ownership is unresolved; only zero-UE cleanup is allowed")
            current = ctx.round_ledger.current()
            if current["roundId"] and current["stage"] != "completed":
                raise ApplicationError(409, "ROUND_OWNS_UE_RESOURCES", "Use scenario-round cancellation; compatibility UE requests cannot replace active round resources")
            try:
                blocker = ctx.ue_controller.mutation_blocker(counts)
                if blocker:
                    raise ApplicationError(409, "UE_GENERATION_RECONCILIATION_REQUIRED", blocker)
                result = await ctx.ue_controller.request(counts)
            except EvidenceUnavailable as exc:
                raise ApplicationError(409, "UE_GENERATION_RECONCILIATION_REQUIRED", str(exc)) from exc
        await ctx.service.broadcast({"type": "ue_status", "payload": result})
        return result
