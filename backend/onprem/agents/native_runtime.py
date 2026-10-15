"""Run the adaptive agents against serial, durable native round measurements."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
import time

from backend.onprem.agents.contracts import AgentLoopBlocked, ScenarioContract
from backend.onprem.agents.executor import ExecutorAgent
from backend.onprem.agents.loop import AdaptiveAgentLoop
from backend.onprem.agents.memory import ValidatedMemory
from backend.onprem.agents.native_observation import commissioned_candidates, native_observation
from backend.onprem.agents.validator import ValidatorAgent


class _NativeObserver:
    """Worker-thread bridge; all coordinator and ledger writes stay on its event loop."""

    def __init__(self, coordinator, event_loop, *, deadline, max_result_windows):
        self.coordinator, self.event_loop = coordinator, event_loop
        self.deadline, self.max_result_windows = deadline, max_result_windows
        self.reads = 0
        self.publication = None

    def read(self):
        if self.reads and (self.reads > self.max_result_windows or time.monotonic() >= self.deadline):
            return {"scenarioActive": False}
        if self.reads:
            future = asyncio.run_coroutine_threadsafe(
                self.coordinator._measure("measuring_result"), self.event_loop)
            self.publication = future.result()
        self.reads += 1
        snapshot = self.coordinator.ledger.current()
        self.coordinator._check_cancel()
        return native_observation(snapshot)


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
    maximum_result_windows: int = 4
    commissioning_wait_seconds: int = 120

    def __post_init__(self):
        if (not isinstance(self.journal_path, Path) or not self.journal_path.is_absolute()
                or not isinstance(self.memory_path, Path) or not self.memory_path.is_absolute()
                or type(self.duration_seconds) is not int or self.duration_seconds < 30
                or type(self.maximum_result_windows) is not int
                or not 2 <= self.maximum_result_windows <= 10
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
        snapshot = coordinator.ledger.current()
        if (snapshot.get("strategy") != "ai"
                or not 1 <= snapshot.get("allocation", {}).get("total", 0) <= 100
                or self.adapter is None):
            raise AgentLoopBlocked("Adaptive round requires 1..100 selected traffic UEs")
        await self._await_commissioning(coordinator)
        snapshot = coordinator.ledger.current()
        contract = ScenarioContract(
            scenario_id=snapshot["roundId"], event_counts=snapshot["allocation"]["events"],
            metric=self.metric, direction=self.direction,
            minimum_improvement_percent=self.minimum_improvement_percent,
            holdout_tolerance_percent=self.holdout_tolerance_percent,
            profiles=self.profiles, baseline_ues=snapshot["allocation"]["baselineUes"])
        observer = _NativeObserver(coordinator, asyncio.get_running_loop(),
                                   deadline=time.monotonic() + self.duration_seconds,
                                   max_result_windows=self.maximum_result_windows)
        loop = AdaptiveAgentLoop(
            contract, observer,
            lambda before: commissioned_candidates(before, tuple(self.profiles)),
            self.planner, ExecutorAgent(self.adapter),
            ValidatorAgent(contract, self.qer_provider.native),
            ValidatedMemory(self.memory_path), interval_seconds=0)
        # Leave one iteration for observing the terminal state after baseline
        # plus all result windows; a valid no-op run must not exhaust the loop.
        outcomes = await asyncio.to_thread(loop.run, max_cycles=self.maximum_result_windows + 2)
        if observer.publication is None:
            raise AgentLoopBlocked("No post-decision native receiver window was published")
        return outcomes, observer.publication
