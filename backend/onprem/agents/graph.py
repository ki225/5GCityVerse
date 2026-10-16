"""LangGraph orchestration of three tool-using LLM roles and native services."""
from __future__ import annotations

from copy import deepcopy
from pathlib import Path
import sqlite3
import time

from langgraph.graph import StateGraph, START, END
from langgraph.checkpoint.sqlite import SqliteSaver
from langsmith import tracing_context

from backend.onprem.agents.contracts import AgentLoopBlocked, _digest
from backend.onprem.agents.native_observation import commissioned_candidates
from backend.onprem.agents.observations import PlannerObservations
from backend.onprem.agents.persistence import GraphArtifacts
from backend.onprem.agents.roles import RoleAgent, StageTool, object_schema
from backend.onprem.agents.state import AgentGraphState


class LangGraphAgentLoop:
    """All state transitions are code-owned; all three roles select real tools."""

    def __init__(self, contract, observer, executor, validator, memory, models, *,
                 checkpoint_path: Path, artifacts_path: Path, current_reader=None,
                 observations=None, check_cancel=None, stage_callback=None,
                 clock=time.time, sleep=time.sleep, interval_seconds=0,
                 maximum_cycles=1000, maximum_turns=8, maximum_calls=24):
        if set(models) != {"planner", "executor", "validator"}:
            raise ValueError("Three configured LLM role models are required")
        if type(maximum_cycles) is not int or not 1 <= maximum_cycles <= 10000:
            raise ValueError("Invalid graph cycle budget")
        for path in (checkpoint_path, artifacts_path):
            if not isinstance(path, Path) or not path.is_absolute() or path.is_symlink():
                raise ValueError("Durable graph paths must be absolute and non-symlink")
        self.contract, self.observer, self.executor, self.validator, self.memory = contract, observer, executor, validator, memory
        self.execution_digest = _digest({"contract": contract.digest, "graph_version": 1,
            "maximum_policy_changes": contract.maximum_policy_changes,
            "minimum_cycles_between_changes": contract.minimum_cycles_between_changes,
            "maximum_cycles": maximum_cycles, "maximum_turns": maximum_turns, "maximum_calls": maximum_calls})
        self.models, self.checkpoint_path, self.artifacts_path = models, checkpoint_path, artifacts_path
        self.current_reader, self.check_cancel = current_reader, check_cancel or (lambda: None)
        self.stage_callback = stage_callback or (lambda _: None)
        self.clock, self.sleep, self.interval_seconds = clock, sleep, interval_seconds
        self.maximum_cycles, self.maximum_turns, self.maximum_calls = maximum_cycles, maximum_turns, maximum_calls
        self.observations = observations
        self.current = None
        self.artifacts = None
        self.cycle = 0
        self.cleanup_verified = False

    def _audit(self, **event):
        event["cycle"] = self.cycle
        self.artifacts.audit(**event)
        self.stage_callback(deepcopy(event))

    def _role(self, phase, view, tools):
        from backend.onprem.agents.roles import PHASE_ROLES
        role = PHASE_ROLES[phase]
        self.check_cancel()
        return RoleAgent(role, self.models[role], maximum_turns=self.maximum_turns,
            maximum_calls=self.maximum_calls, audit=self._audit).run(phase, view, tools)

    def _tool(self, name, handler, schema=None, *, terminal=False, writes=False):
        return StageTool(name, name.replace("_", " "), schema or object_schema(), handler, terminal, writes)

    def _guard(self, before):
        self.check_cancel()
        self.validator.observe(before)
        if self.current_reader:
            live = self.current_reader()
            expected = before.get("_actuatorSnapshot", before)
            if any(live.get(k) != expected.get(k) for k in ("roundId", "generation", "sequence", "policyRevision", "perUe")):
                raise AgentLoopBlocked("graph.native_fence_changed")

    def _before(self, state):
        return self.artifacts.get(state["before_ref"])

    @staticmethod
    def _candidate_view(candidates):
        return [{"group_id": c["eventId"], "profile_id": c["profileId"],
                 "treatment_count": len(c["treatmentSupis"]), "holdout_count": len(c["holdoutSupis"])} for c in candidates]

    def _observe(self, state):
        self.cycle = state["cycle"]
        self.check_cancel()
        observed = self.observer.read()
        if observed.get("scenarioActive") is not True:
            return {"route": "cleanup", "stop_reason": "scenario_ended", "phase": "cleanup"}
        self.validator.observe(observed)
        if (observed["roundId"], observed["generation"]) != (self.round_id, self.generation):
            raise AgentLoopBlocked("graph.round_changed")
        if self.current is not None and ((observed["roundId"], observed["generation"]) !=
                                          (self.current["roundId"], self.current["generation"])):
            raise AgentLoopBlocked("graph.round_changed")
        self.current = observed
        if self.observations is None:
            self.observations = PlannerObservations(lambda: self.current, clock=self.clock)
        self.observations.record(observed)
        if state.get("active_ref"):
            active = self.artifacts.get(state["active_ref"])
            self.validator.installation(active["receipt"], active["selected"], active["qer_before"],
                                        self.validator.qer_inventory(observed))
        return {"before_ref": self.artifacts.put("observation", observed), "phase": "plan", "route": "plan",
                "plan_ref": "", "validated_ref": "", "action_ref": "", "verification_ref": "", "outcome_ref": ""}

    def _plan(self, state):
        before = self._before(state)
        self.current = before
        candidates = commissioned_candidates(before, tuple(self.contract.profiles))
        previous = self.artifacts.outcomes()
        active = self.artifacts.get(state["active_ref"])["selected"] if state.get("active_ref") else None
        active_view = {"group_id": active["eventId"], "profile_id": active["profileId"]} if active else None
        tools = self.observations.tools()
        tools.extend([
            self._tool("get_traffic_demand", lambda: {"total_ues": self.contract.total_ues,
                "groups": self.contract.group_counts, "metric": self.contract.metric, "direction": self.contract.direction}),
            self._tool("get_network_snapshot", lambda: self.observations.read("get_environment_overview")),
            self._tool("list_policy_capabilities", lambda: {"actions": ["apply_group_qer", "hold"],
                "groups_and_profiles": self._candidate_view(candidates),
                "rates_kbps": {key: dict(value) for key, value in self.contract.profiles.items()}}),
            self._tool("search_lessons", lambda: self.memory.search(self.contract)),
            self._tool("get_previous_decision", lambda: previous[-1] if previous else None),
            self._tool("get_current_policy", lambda: active_view),
        ])
        schema = object_schema({"action": {"type": "string", "enum": ["apply", "hold"]},
            "group_id": {"anyOf": [{"type": "string", "enum": list(self.contract.group_counts)}, {"type": "null"}]},
            "profile_id": {"anyOf": [{"type": "string", "enum": list(self.contract.profiles)}, {"type": "null"}]},
            "reason": {"type": "string", "minLength": 1, "maxLength": 1000}})
        def propose(**plan):
            if (plan["action"] == "hold" and (plan["group_id"] is not None or plan["profile_id"] is not None)):
                raise AgentLoopBlocked("plan.hold_has_policy_arguments")
            if plan["action"] == "apply" and not any(c["eventId"] == plan["group_id"] and c["profileId"] == plan["profile_id"] for c in candidates):
                raise AgentLoopBlocked("plan.unsupported_capability")
            return plan
        tools.append(self._tool("propose_policy", propose, schema, terminal=True))
        result = self._role("plan", {"total_ues": self.contract.total_ues, "groups": self.contract.group_counts,
            "capabilities": self._candidate_view(candidates), "last_decision": previous[-1] if previous else None,
            "active_policy": active_view,
            "environment": self.observations.read("get_environment_overview")}, tools)
        plan = {**result["result"], "response_id": result["response_id"], "before_ref": state["before_ref"]}
        return {"plan_ref": self.artifacts.put("plan", plan), "phase": "precheck"}

    def _precheck(self, state):
        before, plan = self._before(state), self.artifacts.get(state["plan_ref"])
        candidates = commissioned_candidates(before, tuple(self.contract.profiles))
        selected = next((c for c in candidates if c["eventId"] == plan["group_id"] and c["profileId"] == plan["profile_id"]), None)
        decision = {"candidateId": selected["id"] if plan["action"] == "apply" and selected else None}
        def validate():
            self._guard(before)
            chosen = self.validator.proposal(decision, candidates, self.validator.observe(before))
            active = self.artifacts.get(state["active_ref"]) if state.get("active_ref") else None
            replace = bool(active and chosen and chosen["id"] != active["selected"]["id"])
            if active and chosen and chosen["id"] == active["selected"]["id"]:
                chosen = None  # monitor existing installation, no duplicate write
            if chosen is not None and not replace:
                if (state.get("changes", 0) >= self.contract.maximum_policy_changes
                        or state["cycle"] - state.get("last_change", -self.contract.minimum_cycles_between_changes)
                        < self.contract.minimum_cycles_between_changes):
                    raise AgentLoopBlocked("plan.change_budget_exhausted")
                can_apply = getattr(self.observer, "can_start_policy", None)
                if callable(can_apply) and not can_apply():
                    chosen = None
            proof = {"plan_ref": state["plan_ref"], "before_ref": state["before_ref"], "selected": chosen,
                     "replace": replace, "qer_before": self.validator.qer_inventory(before) if chosen and not replace else None}
            return {"validated_ref": self.artifacts.put("validated", proof), "replace": replace, "apply": chosen is not None}
        result = self._role("precheck", {"plan": {k: plan[k] for k in ("action", "group_id", "profile_id", "reason")}}, [
            self._tool("inspect_plan", lambda: {k: plan[k] for k in ("action", "group_id", "profile_id", "reason")}),
            self._tool("check_round_scope", lambda: {"selected_ues": len(self.validator.observe(before)), "matches": True}),
            self._tool("check_observation_freshness", lambda: {"fresh": bool(self.validator.observe(before))}),
            self._tool("check_policy_capability", lambda: self._candidate_view(candidates)),
            self._tool("read_native_qer", lambda: {"verified_sessions": len(self.validator.qer_inventory(before))}),
            self._tool("validate_plan", validate, terminal=True)])
        proof = result["result"]
        route = "restore_replace" if proof["replace"] else "apply" if proof["apply"] else "postcheck"
        return {"validated_ref": proof["validated_ref"], "route": route, "phase": route}

    def _apply(self, state):
        proof = self.artifacts.get(state["validated_ref"])
        if proof["plan_ref"] != state["plan_ref"] or proof["before_ref"] != state["before_ref"]:
            raise AgentLoopBlocked("graph.validated_plan_changed")
        selected, before = proof["selected"], self._before(state)
        if selected is None:
            raise AgentLoopBlocked("graph.no_executable_plan")
        plan = self.artifacts.get(state["plan_ref"])
        op = "apply:" + _digest([state["thread_id"], state["cycle"], state["validated_ref"]])
        schema = object_schema({"validated_plan_ref": {"type": "string", "maxLength": 256}})
        def apply(validated_plan_ref):
            if validated_plan_ref != state["validated_ref"]:
                raise AgentLoopBlocked("graph.validated_reference_denied")
            self._guard(before)
            prior = self.artifacts.operation(op)
            if prior is not None:
                if prior["state"] == "completed":
                    receipt = prior["receipt"]
                else:
                    records = getattr(self.executor.adapter, "_records", None)
                    matches = [r for r in records(before["roundId"]) if r.get("modelResponseId") == plan["response_id"]
                               and r.get("candidateId") == selected["id"]] if callable(records) else []
                    if len(matches) != 1 or matches[0].get("state") != "installed" or matches[0].get("uncertain"):
                        raise AgentLoopBlocked("graph.uncertain_operation_requires_reconciliation")
                    receipt = self.executor.adapter.view(matches[0])
                self.validator.installation(receipt, selected, proof["qer_before"], self.validator.qer_inventory(before))
            else:
                can_apply = getattr(self.observer, "can_start_policy", None)
                if callable(can_apply) and not can_apply():
                    raise AgentLoopBlocked("graph.policy_window_ended")
                self.artifacts.operation(op, {"state": "intent", "plan_ref": state["plan_ref"]})
                receipt = self.executor.apply(before, selected, model_response_id=plan["response_id"])
            self.artifacts.operation(op, {"state": "completed", "receipt": receipt})
            return {"action_ref": self.artifacts.put("action", {"receipt": receipt, "selected": selected,
                "qer_before": proof["qer_before"], "before_ref": state["before_ref"]})}
        result = self._role("apply", {"validated_plan_ref": state["validated_ref"], "operation": "apply_exact_plan"}, [
            self._tool("get_validated_plan", lambda: {"validated_plan_ref": state["validated_ref"], "group_id": plan["group_id"], "profile_id": plan["profile_id"]}),
            self._tool("get_action_status", lambda: {"state": (self.artifacts.operation(op) or {}).get("state", "not_started")}),
            self._tool("apply_validated_plan", apply, schema, terminal=True, writes=True)])
        return {"action_ref": result["result"]["action_ref"], "changes": state.get("changes", 0) + 1,
                "last_change": state["cycle"], "phase": "postcheck"}

    def _postcheck(self, state):
        before = self._before(state)
        action_ref = state.get("action_ref") or state.get("active_ref")
        installed = self.artifacts.get(action_ref) if action_ref else None
        result_holder = {}
        def installation():
            if installed:
                self.validator.installation(installed["receipt"], installed["selected"], installed["qer_before"],
                                            self.validator.qer_inventory(before))
            return {"installed": bool(installed), "policy_action": bool(installed)}
        def measure():
            if "after" not in result_holder:
                after = self.observer.read()
                if after.get("scenarioActive") is not True:
                    if installed:
                        raise AgentLoopBlocked("graph.result_window_unavailable")
                    after = None
                if after:
                    self.validator.observe(after)
                result_holder["after"] = after
            return {"available": result_holder["after"] is not None, "scope": "selected-round-ues"}
        def compare():
            measure()
            after = result_holder["after"]
            if not installed:
                return {"outcome": "no_op", "improvement_percent": None,
                        "result_available": after is not None, "metric": self.contract.metric}
            self.validator.installation(installed["receipt"], installed["selected"], installed["qer_before"],
                                        self.validator.qer_inventory(after))
            policy_before = self.artifacts.get(installed["before_ref"])
            outcome, improvement = self.validator.effect(policy_before, after, installed["selected"])
            return {"outcome": outcome, "improvement_percent": improvement, "metric": self.contract.metric,
                    "treatment_count": len(installed["selected"]["treatmentSupis"]),
                    "holdout_count": len(installed["selected"]["holdoutSupis"]),
                    "baseline_sequence": policy_before["sequence"], "result_sequence": after["sequence"]}
        def verify():
            installation()
            comparison = compare()
            after = result_holder["after"]
            return {"outcome": comparison["outcome"], "improvement_percent": comparison["improvement_percent"],
                    "after_ref": self.artifacts.put("observation", after) if after else "",
                    "restore": installed is not None and comparison["outcome"] != "effect_verified"}
        result = self._role("postcheck", {"installation_to_check": bool(installed), "metric": self.contract.metric}, [
            self._tool("read_native_qer", lambda: {"verified_sessions": len(self.validator.qer_inventory(before))}),
            self._tool("verify_installation", installation), self._tool("measure_result_window", measure, writes=True),
            self._tool("compare_traffic_windows", compare, writes=True),
            self._tool("verify_effect", verify, terminal=True)])
        verdict = result["result"]
        return {"verification_ref": self.artifacts.put("verdict", verdict), "after_ref": verdict["after_ref"],
                "active_ref": action_ref if installed else "", "route": "restore" if verdict["restore"] else "learn",
                "phase": "restore" if verdict["restore"] else "learn"}

    def _restore(self, state):
        before = self._before(state)
        ref = state.get("action_ref") or state.get("active_ref")
        if not ref:
            raise AgentLoopBlocked("graph.owned_action_missing")
        def action_status():
            action = self.artifacts.get(ref)
            records = getattr(self.executor.adapter, "_records", None)
            if not callable(records):
                return {"owned_action_ref": ref, "source": "graph-receipt", "state": action["receipt"].get("state"),
                        "native_journal_available": False}
            matching = [r for r in records(before["roundId"]) if r.get("id") == action["receipt"].get("id")]
            if len(matching) != 1:
                raise AgentLoopBlocked("graph.owned_action_missing")
            return {"owned_action_ref": ref, "source": "adapter-journal", "state": matching[0]["state"],
                    "native_journal_available": True, "uncertain": matching[0].get("uncertain", False)}
        result = self._role("restore", {"owned_action_ref": ref}, [
            self._tool("get_action_status", action_status),
            self._tool("restore_owned_policy", lambda: self._restore_owned(before["roundId"]), terminal=True, writes=True)])
        return {"phase": "restoration"}

    def _restore_owned(self, round_id):
        self.executor.restore(round_id)
        return {"cleanup_verified": True}

    def _restoration(self, state):
        ref = state.get("action_ref") or state.get("active_ref")
        action = self.artifacts.get(ref)
        def verify():
            # Independent native read; this role has no network write capability.
            actual = self.validator.qer_inventory(self._before(state))
            if actual != action["qer_before"]:
                raise AgentLoopBlocked("graph.native_restoration_differs")
            return {"restored": True}
        self._role("restoration", {"owned_action_ref": ref}, [
            self._tool("read_native_qer", lambda: {"verified_sessions": len(self.validator.qer_inventory(self._before(state)))}),
            self._tool("verify_restoration", verify, terminal=True)])
        patch = {"active_ref": "", "phase": "learn"}
        if not state.get("verification_ref"):
            patch["verification_ref"] = self.artifacts.put("verdict", {"outcome": "no_op", "improvement_percent": None,
                "after_ref": "", "restore": False, "reason": "replan_after_restoration"})
        return patch

    def _learn(self, state):
        plan, verdict, before = self.artifacts.get(state["plan_ref"]), self.artifacts.get(state["verification_ref"]), self._before(state)
        checked_ref = state.get("action_ref") or state.get("active_ref")
        checked = self.artifacts.get(checked_ref) if checked_ref else None
        candidate_id = checked["selected"]["id"] if checked else None
        outcome = {"iteration": state["cycle"], "candidateId": candidate_id,
                   "outcome": verdict["outcome"], "improvementPercent": verdict["improvement_percent"], "responseId": plan["response_id"]}
        self.memory.record(self.contract, state["cycle"], before, candidate_id, verdict["outcome"],
                           verdict["improvement_percent"], plan["response_id"], now=self.clock())
        self.artifacts.outcome(state["cycle"], outcome)
        if state["cycle"] + 1 >= self.maximum_cycles:
            raise AgentLoopBlocked("graph.cycle_budget_exhausted")
        self.sleep(self.interval_seconds)
        return {"cycle": state["cycle"] + 1, "phase": "observe"}

    def _cleanup(self, state):
        # Deterministic: loss of an LLM must never suppress owned restoration.
        self.executor.restore(self.round_id)
        self.cleanup_verified = True
        return {"phase": "completed", "route": "completed"}

    def _node(self, name, method):
        def node(state):
            self.cycle = state.get("cycle", 0)
            try:
                return method(state)
            except Exception as exc:
                # Local fixed error codes only, never transport exception text.
                code = str(exc) if type(exc) is AgentLoopBlocked and len(str(exc)) < 160 and str(exc).startswith(("graph.", "tool.", "model.", "plan.", "observation.")) else "graph.stage_failed"
                self._audit(phase=name, status="failed", code=code)
                if name == "cleanup":
                    raise AgentLoopBlocked("graph.cleanup_unverified") from None
                return {"error_code": code, "route": "cleanup", "phase": "cleanup"}
        return node

    def build(self, saver):
        builder = StateGraph(AgentGraphState)
        methods = {"observe": self._observe, "plan": self._plan, "precheck": self._precheck,
                   "apply": self._apply, "postcheck": self._postcheck, "restore": self._restore,
                   "restoration": self._restoration, "learn": self._learn, "cleanup": self._cleanup}
        for name, method in methods.items():
            builder.add_node(name, self._node(name, method))
        builder.add_edge(START, "observe")
        normal = {"plan": "precheck", "apply": "postcheck", "restore": "restoration", "restoration": "learn", "learn": "observe"}
        for name in methods:
            if name == "cleanup":
                builder.add_edge(name, END)
            elif name == "observe":
                builder.add_conditional_edges(name, lambda s: "cleanup" if s.get("phase") == "cleanup" else "plan")
            elif name == "precheck":
                builder.add_conditional_edges(name, lambda s: "cleanup" if s.get("error_code") else "restore" if s.get("route") == "restore_replace" else s["route"])
            elif name == "postcheck":
                builder.add_conditional_edges(name, lambda s: "cleanup" if s.get("error_code") else s["route"])
            else:
                destination = normal[name]
                builder.add_conditional_edges(name, lambda s, dest=destination: "cleanup" if s.get("error_code") else dest)
        return builder.compile(checkpointer=saver, name="cityverse-policy-agents")

    def run(self, *, round_id, generation):
        if round_id != self.contract.scenario_id or type(generation) is not int or generation < 0:
            raise AgentLoopBlocked("graph.round_contract_mismatch")
        self.round_id, self.generation = round_id, generation
        self.cleanup_verified = False
        thread_id = f"{round_id}:{generation}"
        self.artifacts = GraphArtifacts(self.artifacts_path, thread_id)
        config = {"configurable": {"thread_id": thread_id}, "recursion_limit": self.maximum_cycles * 12 + 20}
        connection = sqlite3.connect(self.checkpoint_path, check_same_thread=False)
        self.checkpoint_path.chmod(0o600)
        try:
            saver = SqliteSaver(connection)
            graph = self.build(saver)
            saved = graph.get_state(config)
            if saved.values and saved.values.get("contract_digest") != self.execution_digest:
                raise AgentLoopBlocked("graph.checkpoint_contract_changed")
            initial = {"thread_id": thread_id, "contract_digest": self.execution_digest,
                       "cycle": 0, "changes": 0, "last_change": -self.contract.minimum_cycles_between_changes,
                       "active_ref": "", "error_code": "", "phase": "observe"}
            # No prompts/evidence are exported through ambient tracing settings.
            with tracing_context(enabled=False):
                if saved.values and not saved.next:
                    final = saved.values
                else:
                    final = graph.invoke(None if saved.values else initial, config)
            if final.get("error_code"):
                raise AgentLoopBlocked(final["error_code"])
            return self.artifacts.outcomes()
        finally:
            try:
                if not self.cleanup_verified:
                    self.executor.restore(round_id)
            finally:
                connection.close()
