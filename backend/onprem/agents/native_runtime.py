"""Run the adaptive agents against serial, durable native round measurements."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from copy import deepcopy
from pathlib import Path
import time

from backend.onprem.agents.contracts import AgentLoopBlocked, ScenarioContract
from backend.onprem.agents.executor import ExecutorAgent
from backend.onprem.agents.memory import ValidatedMemory
from backend.onprem.agents.native_observation import native_observation
from backend.onprem.agents.roles import ResponsesToolModel
from backend.onprem.agents.validator import ValidatorAgent


class _NativeObserver:
    """Worker-thread bridge; all coordinator and ledger writes stay on its event loop."""

    def __init__(self, coordinator, event_loop, *, deadline, max_result_windows):
        self.coordinator, self.event_loop = coordinator, event_loop
        self.deadline, self.max_result_windows = deadline, max_result_windows
        self.reads = 0
        self.publication = None

    def read(self):
        if self.reads and ((self.max_result_windows is not None and self.reads > self.max_result_windows)
                           or time.monotonic() >= self.deadline):
            return {"scenarioActive": False}
        if self.reads:
            future = asyncio.run_coroutine_threadsafe(
                self.coordinator._measure("measuring_result"), self.event_loop)
            self.publication = future.result()
        self.reads += 1
        snapshot = self.coordinator.ledger.current()
        self.coordinator._check_cancel()
        return native_observation(snapshot)

    def can_start_policy(self):
        return time.monotonic() + 30 < self.deadline


@dataclass
class NativeAdaptiveRuntime:
    """Trusted startup dependencies for 1..100 selected traffic UEs."""

    planner: object
    qer_provider: object
    profiles: dict[str, dict[str, int]]
    journal_path: Path
    memory_path: Path
    metric: str = "receivedUplinkMbps"
    direction: str = "increase"
    minimum_improvement_percent: float = 5
    holdout_tolerance_percent: float = 5
    duration_seconds: int = 180
    maximum_result_windows: int | None = None
    commissioning_wait_seconds: int = 120
    role_models: dict | None = None
    maximum_cycles: int = 1000
    maximum_turns: int = 8
    maximum_tool_calls: int = 24
    interval_seconds: float = 1
    maximum_policy_changes: int = 3
    minimum_cycles_between_changes: int = 1

    def __post_init__(self):
        if (not isinstance(self.journal_path, Path) or not self.journal_path.is_absolute()
                or not isinstance(self.memory_path, Path) or not self.memory_path.is_absolute()
                or type(self.duration_seconds) is not int or not 30 <= self.duration_seconds <= 86400
                or (self.maximum_result_windows is not None and (type(self.maximum_result_windows) is not int
                    or not 2 <= self.maximum_result_windows <= 1000))
                or type(self.maximum_cycles) is not int or not 1 <= self.maximum_cycles <= 10000
                or type(self.maximum_turns) is not int or not 1 <= self.maximum_turns <= 30
                or type(self.maximum_tool_calls) is not int or not 1 <= self.maximum_tool_calls <= 100
                or type(self.interval_seconds) not in (int, float) or not 0 <= self.interval_seconds <= 60
                or type(self.maximum_policy_changes) is not int or not 0 <= self.maximum_policy_changes <= 1000
                or type(self.minimum_cycles_between_changes) is not int or not 1 <= self.minimum_cycles_between_changes <= 1000
                or type(self.commissioning_wait_seconds) is not int
                or not 30 <= self.commissioning_wait_seconds <= 300
                or not isinstance(self.profiles, dict) or not 1 <= len(self.profiles) <= 3
                or not callable(getattr(self.planner, "plan", None))
                or not callable(getattr(self.qer_provider, "native", None))
                or not callable(getattr(self.qer_provider, "adapter", None))
                or not callable(getattr(self.qer_provider, "commissioning_scope", None))
                or not callable(getattr(self.qer_provider, "capability", None))):
            raise ValueError("Adaptive runtime requires bounded native providers and durable paths")
        self.adapter = None
        self._graph_status = {}
        if self.role_models is None and getattr(self.planner, "client", None) is not None:
            self.role_models = {role: ResponsesToolModel(self.planner.client)
                                for role in ("planner", "executor", "validator")}
        if self.role_models is not None and (set(self.role_models) != {"planner", "executor", "validator"}
                or any(not callable(getattr(model, "complete", None)) for model in self.role_models.values())):
            raise ValueError("Three tool-using role models are required")

    def status(self):
        return deepcopy(self._graph_status)

    def bind(self, round_reader):
        if self.adapter is not None:
            raise ValueError("Adaptive QER journal is already bound")
        self.adapter = self.qer_provider.adapter(self.journal_path, round_reader, self.profiles)

    async def _await_commissioning(self, coordinator):
        from backend.onprem.scenarios.round_runtime import action
        snapshot = coordinator.ledger.current()
        scope = self.qer_provider.commissioning_scope(snapshot, tuple(self.profiles))
        intent = action("adaptive_qer_commissioning", scope=scope, accepted=False)
        coordinator._action(intent)
        deadline = time.monotonic() + self.commissioning_wait_seconds
        while True:
            coordinator._check_cancel()
            current = coordinator.ledger.current()
            if ((current.get("roundId"), current.get("generation"))
                    != (scope["roundId"], scope["generation"])):
                raise AgentLoopBlocked("Adaptive round changed during QER commissioning")
            receipt = await asyncio.to_thread(self.qer_provider.capability, current, tuple(self.profiles))
            if isinstance(receipt, dict) and receipt.get("verified") is True:
                coordinator._finish_action(intent["id"], accepted=True, proofId=receipt["proofId"])
                return
            if time.monotonic() >= deadline:
                coordinator._finish_action(intent["id"], accepted=False, timedOut=True)
                raise AgentLoopBlocked("Round-scoped QER commissioning was not verified")
            await asyncio.sleep(min(2, deadline - time.monotonic()))

    async def run(self, coordinator):
        from backend.onprem.agents.graph import LangGraphAgentLoop
        from backend.onprem.agents.observations import PlannerObservations
        snapshot = coordinator.ledger.current()
        if (snapshot.get("strategy") != "ai"
                or not 1 <= snapshot.get("allocation", {}).get("total", 0) <= 100
                or self.adapter is None):
            raise AgentLoopBlocked("Adaptive round requires 1..100 selected traffic UEs")
        if self.role_models is None:
            raise AgentLoopBlocked("Three tool-using role models are not configured")
        await self._await_commissioning(coordinator)
        snapshot = coordinator.ledger.current()
        contract = ScenarioContract(
            scenario_id=snapshot["roundId"], event_counts=snapshot["allocation"]["events"],
            metric=self.metric, direction=self.direction,
            minimum_improvement_percent=self.minimum_improvement_percent,
            holdout_tolerance_percent=self.holdout_tolerance_percent,
            profiles=self.profiles, baseline_ues=snapshot["allocation"]["baselineUes"],
            maximum_policy_changes=self.maximum_policy_changes,
            minimum_cycles_between_changes=self.minimum_cycles_between_changes)
        observer = _NativeObserver(coordinator, asyncio.get_running_loop(),
                                   deadline=time.monotonic() + self.duration_seconds,
                                   max_result_windows=self.maximum_result_windows)
        def progress(event):
            self._graph_status = {"roundId": snapshot["roundId"], "generation": snapshot["generation"],
                                  **event, "updatedAt": time.time()}
        loop = LangGraphAgentLoop(contract, observer, ExecutorAgent(self.adapter),
            ValidatorAgent(contract, self.qer_provider.native), ValidatedMemory(self.memory_path),
            self.role_models,
            checkpoint_path=self.journal_path.with_name(self.journal_path.stem + ".graph-checkpoints.db"),
            artifacts_path=self.journal_path.with_name(self.journal_path.stem + ".graph-evidence.db"),
            current_reader=coordinator.ledger.current, check_cancel=coordinator._check_cancel,
            stage_callback=progress, interval_seconds=self.interval_seconds,
            maximum_cycles=self.maximum_cycles, maximum_turns=self.maximum_turns,
            maximum_calls=self.maximum_tool_calls)
        loop.observations = PlannerObservations(lambda: loop.current,
            driver=getattr(self.qer_provider, "driver", None), qer_reader=self.qer_provider.native)
        try:
            outcomes = await asyncio.to_thread(loop.run, round_id=snapshot["roundId"], generation=snapshot["generation"])
        except Exception:
            progress({"phase": "failed", "status": "failed"})
            raise
        progress({"phase": "completed", "status": "completed"})
        if observer.publication is None:
            raise AgentLoopBlocked("No post-decision native receiver window was published")
        return outcomes, observer.publication
