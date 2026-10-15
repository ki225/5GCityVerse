"""Serial observe-plan-validate-execute-measure-learn controller."""
from __future__ import annotations

import math
import time
from typing import Callable

from backend.onprem.agents.contracts import AgentLoopBlocked, ScenarioContract
from backend.onprem.agents.executor import ExecutorAgent
from backend.onprem.agents.memory import ValidatedMemory
from backend.onprem.agents.validator import ValidatorAgent
from backend.onprem.scenarios.rounds import EVENT_SLICES


class AdaptiveAgentLoop:
    """Serial observe-plan-validate-execute-measure-learn cycles until scenario end."""

    def __init__(self, contract: ScenarioContract, observer, candidate_reader, planner,
                 executor: ExecutorAgent, validator: ValidatorAgent, memory: ValidatedMemory,
                 *, clock: Callable[[], float] = time.time,
                 sleep: Callable[[float], None] = time.sleep, interval_seconds: float = 30):
        if type(interval_seconds) not in (int, float) or not math.isfinite(interval_seconds) or interval_seconds < 0:
            raise ValueError("Invalid observation interval")
        self.contract, self.observer, self.candidate_reader = contract, observer, candidate_reader
        self.planner, self.executor, self.validator, self.memory = planner, executor, validator, memory
        self.clock, self.sleep, self.interval_seconds = clock, sleep, interval_seconds

    def run(self, *, max_cycles: int = 100) -> list[dict]:
        if type(max_cycles) is not int or max_cycles < 1:
            raise ValueError("A bounded cycle limit is required")
        outcomes: list[dict] = []
        active_round = None
        active_candidate_id = None
        active_selected = active_receipt = active_qer_before = None
        changes, last_change = 0, -self.contract.minimum_cycles_between_changes
        try:
            for iteration in range(max_cycles):
                before = self.observer.read()
                if before.get("scenarioActive") is not True:
                    break
                rows = self.validator.observe(before)
                if active_round is not None:
                    self.validator.installation(active_receipt, active_selected, active_qer_before,
                                                self.validator.qer_inventory(before))
                candidates = self.candidate_reader(before)
                if not isinstance(candidates, list):
                    raise AgentLoopBlocked("Commissioned candidates are unavailable")
                network = before.get("network", {})
                if not isinstance(network, dict):
                    raise AgentLoopBlocked("Aggregate network observation is invalid")
                allowed_metrics = {"upfCpuPercent", "throughputMbps", "latencyMs",
                                   "packetLossPercent", "activePduSessions", "upfSessions"}
                public_network = {key: value for key, value in network.items()
                                  if key in allowed_metrics and type(value) in (int, float)
                                  and math.isfinite(value) and value >= 0}
                view = {"contractDigest": self.contract.digest, "totalUes": self.contract.total_ues,
                        "network": public_network,
                        "requestedSlices": {name: sum(r["requestedSlice"] == name for r in rows.values())
                                            for name in EVENT_SLICES.values()},
                        "baseline": {event: sum(r[self.contract.metric] for r in rows.values()
                                                if r["eventId"] == event) / count
                                     for event, count in self.contract.group_counts.items() if count},
                        "offeredByEvent": {event: {
                            direction: sum(r[direction] for r in rows.values()
                                           if r["eventId"] == event) / count
                            for direction in ("offeredUplinkMbps", "offeredDownlinkMbps")}
                            for event, count in self.contract.group_counts.items() if count},
                        "metric": self.contract.metric, "direction": self.contract.direction,
                        "candidates": [{"id": c.get("id"), "eventId": c.get("eventId"),
                                        "profileId": c.get("profileId"),
                                        "treatmentCount": len(c.get("treatmentSupis", [])),
                                        "holdoutCount": len(c.get("holdoutSupis", []))} for c in candidates],
                        "lastDecision": outcomes[-1] if outcomes else None,
                        "activeCandidateId": active_candidate_id,
                        "memory": self.memory.recent(self.contract)}
                decision = self.planner.plan(view)
                selected = self.validator.proposal(decision, candidates, rows)
                outcome, improvement = "no_op", None
                if selected is not None and selected["id"] != active_candidate_id:
                    if (changes >= self.contract.maximum_policy_changes
                            or iteration - last_change < self.contract.minimum_cycles_between_changes):
                        raise AgentLoopBlocked("Policy change budget or cooldown exhausted")
                    if active_round is not None:
                        self.executor.restore(active_round)
                        active_round = None
                        active_candidate_id = None
                        active_selected = active_receipt = active_qer_before = None
                    qer_before = self.validator.qer_inventory(before)
                    active_round = before["roundId"]  # Cleanup also covers an uncertain external write.
                    receipt = self.executor.apply(before, selected,
                                                  model_response_id=decision["responseId"])
                    after = self.observer.read()
                    if after.get("scenarioActive") is not True:
                        raise AgentLoopBlocked("Scenario ended before effect observation")
                    qer_after = self.validator.qer_inventory(after)
                    self.validator.installation(receipt, selected, qer_before, qer_after)
                    outcome, improvement = self.validator.effect(before, after, selected)
                    changes, last_change = changes + 1, iteration
                    if outcome != "effect_verified":
                        self.executor.restore(active_round)
                        active_round = None
                    else:
                        active_candidate_id = selected["id"]
                        active_selected, active_receipt, active_qer_before = selected, receipt, qer_before
                self.memory.record(self.contract, iteration, before, decision["candidateId"],
                                   outcome, improvement, decision["responseId"], now=self.clock())
                outcomes.append({"iteration": iteration, "candidateId": decision["candidateId"],
                                 "outcome": outcome, "improvementPercent": improvement,
                                 "responseId": decision["responseId"]})
                self.sleep(self.interval_seconds)
            else:
                raise AgentLoopBlocked("Scenario exceeded its bounded observation cycle limit")
        finally:
            if active_round is not None:
                self.executor.restore(active_round)
        return outcomes
