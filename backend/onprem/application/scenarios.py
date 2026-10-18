"""Scenario and UE use cases sharing one admission lock and durable ledger."""
import asyncio

from backend.onprem.application.errors import ApplicationError
from backend.onprem.scenarios.contracts import MAX_ROUND_UES, RequestIdConflict, RoundConflict, RoundUnavailable, validate_scenario_request
from backend.onprem.runtime.ue import validate_counts
from backend.onprem.runtime.errors import EvidenceUnavailable
from backend.onprem.runtime.errors import RoundRuntimeBlocked
from backend.onprem.scenarios.presentation import with_traffic_counts


class ScenarioService:
    def __init__(self, context):
        self.context = context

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
        return project_round_summary(snapshot) if view == "summary" else snapshot

    async def start(self, payload):
        ctx = self.context
        body = validate_scenario_request(payload)
        try:
            replay = await asyncio.to_thread(ctx.round_ledger.replay_request, body)
            if replay is not None:
                return with_traffic_counts(replay)
            if not await asyncio.to_thread(ctx.runtime_policy_clear):
                raise ApplicationError(409, "POLICY_OUTCOME_UNKNOWN", "Native policy ownership is unresolved; new rounds are blocked")
            if ctx.round_coordinator is None:
                raise ApplicationError(503, "RUNTIME_UNAVAILABLE", "Native scenario traffic/policy capability verification is incomplete")
            async with ctx.application_admission_lock:
                if ctx.maintenance_blocked():
                    raise ApplicationError(409, "MAINTENANCE_UNRESOLVED", "Native maintenance remains quarantined")
                if ctx.application_shutting_down:
                    raise ApplicationError(503, "RUNTIME_STOPPING", "Native runtime is draining owned work")
                if not await asyncio.to_thread(ctx.runtime_policy_clear):
                    raise ApplicationError(409, "POLICY_OUTCOME_UNKNOWN", "Native policy ownership is unresolved")
                return with_traffic_counts(await ctx.round_coordinator.start(body))
        except RequestIdConflict as exc:
            raise ApplicationError(409, "REQUEST_ID_CONFLICT", str(exc)) from exc
        except (RoundRuntimeBlocked, RoundUnavailable) as exc:
            raise ApplicationError(503, "RUNTIME_UNAVAILABLE", str(exc)) from exc
        except RoundConflict as exc:
            raise ApplicationError(409, "ROUND_CONFLICT", str(exc)) from exc

    async def cancel(self, round_id):
        ctx = self.context
        if ctx.round_coordinator is None:
            raise ApplicationError(503, "SCENARIO_CAPABILITY_UNAVAILABLE", "Native coordinator is unavailable")
        async with ctx.application_admission_lock:
            if ctx.application_shutting_down or ctx.maintenance_blocked():
                raise ApplicationError(409, "MAINTENANCE_UNRESOLVED", "Native admission is stopped")
            try:
                return await ctx.round_coordinator.cancel(round_id)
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
