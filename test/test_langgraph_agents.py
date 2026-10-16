"""Real compiled LangGraph, fake LLM transport and in-memory native QER services."""
from copy import deepcopy
import json
import sqlite3
from types import SimpleNamespace

import pytest

from backend.onprem.agents.contracts import AgentLoopBlocked, ScenarioContract
from backend.onprem.agents.executor import ExecutorAgent
from backend.onprem.agents.graph import LangGraphAgentLoop
from backend.onprem.agents.memory import ValidatedMemory
from backend.onprem.agents.persistence import GraphArtifacts
from backend.onprem.agents.roles import RoleAgent, ResponsesToolModel, StageTool, object_schema
from backend.onprem.agents.validator import ValidatorAgent
from backend.onprem.scenarios.rounds import EVENT_SLICES


class ScriptedModel:
    """Choose actual stage tools, optionally observing before a terminal call."""
    model = "offline-test-model"

    def __init__(self, action="apply", group="concert", profile="p", query=False, fail_phase=None):
        self.action, self.group, self.profile, self.query = action, group, profile, query
        self.fail_phase, self.calls = fail_phase, []

    def complete(self, *, role, phase, messages, tools, instruction):
        view = json.loads(messages[0]["content"])
        self.calls.append({"role": role, "phase": phase, "view": view, "tools": [t["name"] for t in tools],
                           "messages": deepcopy(messages), "instruction": instruction})
        if self.fail_phase == phase:
            raise RuntimeError("transport-private-secret")
        terminal = {"plan": "propose_policy", "precheck": "validate_plan", "apply": "apply_validated_plan",
                    "postcheck": "verify_effect", "restore": "restore_owned_policy", "restoration": "verify_restoration"}[phase]
        args = {}
        if phase == "plan":
            args = {"action": self.action, "group_id": self.group if self.action == "apply" else None,
                    "profile_id": self.profile if self.action == "apply" else None, "reason": "offline decision"}
        elif phase == "apply":
            args = {"validated_plan_ref": view["validated_plan_ref"]}
        if self.query and len(messages) == 1:
            terminal = {"plan": "search_lessons", "precheck": "check_round_scope", "apply": "get_validated_plan",
                        "postcheck": "verify_installation", "restore": "get_action_status", "restoration": "read_native_qer"}[phase]
            args = {}
        response = "resp-" + role + "-" + str(len(self.calls))
        return {"response_id": response, "calls": [{"id": response, "name": terminal, "arguments": args}]}


class NativeLab:
    def __init__(self, counts, *, gain=20, windows=2, epoch_drift=False):
        self.rows = []
        for event, count in counts.items():
            name = "embb" if event == "baseline" else EVENT_SLICES[event]
            for _ in range(count):
                self.rows.append({"supi": "imsi-private-" + str(len(self.rows)), "slice": name, "requestedSlice": name,
                    "eventId": event, "receivedUplinkMbps": 10, "receivedDownlinkMbps": 8,
                    "offeredUplinkMbps": 20, "offeredDownlinkMbps": 20, "upfEpoch": "epoch-1"})
        self.sessions = {r["supi"]: {"supi": r["supi"], "slice": r["slice"], "sessionId": "session-" + str(i),
            "pfcpSeid": str(i + 1), "upf": "upf-" + r["slice"], "upfEpoch": "epoch-1",
            "qers": [{"id": 1, "pdrIds": [1], "mbrKbps": {"ul": 1000, "dl": 1000}},
                     {"id": 2, "pdrIds": [2], "mbrKbps": {"ul": 0, "dl": 0}}]}
            for i, r in enumerate(self.rows)}
        self.original = deepcopy(self.sessions)
        self.calls, self.target, self.seq, self.windows = [], set(), 0, windows
        self.gain, self.epoch_drift = gain, epoch_drift

    def read(self):
        self.seq += 1
        if self.seq > self.windows:
            return {"scenarioActive": False}
        rows = deepcopy(self.rows)
        for r in rows:
            if r["supi"] in self.target:
                r["receivedUplinkMbps"] *= 1 + self.gain / 100
        return {"roundId": "round-graph", "generation": 4, "sequence": self.seq, "policyRevision": 0,
                "observedAt": 1000, "scenarioActive": True, "perUe": rows}

    def native(self, _snapshot):
        sessions = deepcopy(list(self.sessions.values()))
        if self.epoch_drift and self.target:
            sessions[0]["pfcpSeid"] = "different-session"
        return {"source": "native-upf-qer", "observedAt": 1000, "sessions": sessions}

    def execute(self, _snapshot, *, event_id, treatment_supis, holdout_supis, profile_id, **_):
        self.calls.append("apply")
        self.target = set(treatment_supis)
        for supi in treatment_supis:
            self.sessions[supi]["qers"][0]["mbrKbps"] = {"ul": 2000, "dl": 2000}
        return {"state": "installed", "installed": True, "eventId": event_id, "profileId": profile_id,
                "treatmentSupis": sorted(treatment_supis), "holdoutSupis": sorted(holdout_supis)}

    def cleanup(self, round_id):
        self.calls.append("restore")
        self.sessions, self.target = deepcopy(self.original), set()
        return {"cleanupVerified": True}


def build_loop(tmp_path, *, counts=None, gain=20, windows=2, action="apply", group="concert", query=False, epoch_drift=False):
    counts = counts or {"concert": 100}
    contract = ScenarioContract("round-graph", {key: counts.get(key, 0) for key in EVENT_SLICES},
        "receivedUplinkMbps", "increase", 5, 5, {"p": {"ul": 2000, "dl": 2000}}, baseline_ues=counts.get("baseline", 0))
    lab = NativeLab(counts, gain=gain, windows=windows, epoch_drift=epoch_drift)
    models = {role: ScriptedModel(action=action, group=group, query=query) for role in ("planner", "executor", "validator")}
    loop = LangGraphAgentLoop(contract, lab, ExecutorAgent(lab), ValidatorAgent(contract, lab.native, clock=lambda: 1000),
        ValidatedMemory(tmp_path / "memory.db"), models, checkpoint_path=tmp_path / "graph.db",
        artifacts_path=tmp_path / "evidence.db", clock=lambda: 1000, sleep=lambda _: None)
    return loop, lab, models


def test_three_llm_roles_real_graph_independent_effect_and_private_checkpoints(tmp_path):
    loop, lab, models = build_loop(tmp_path, query=True)
    outcomes = loop.run(round_id="round-graph", generation=4)
    assert outcomes[0]["outcome"] == "effect_verified"
    assert outcomes[0]["improvementPercent"] == 20
    assert lab.calls.count("apply") == 1 and lab.sessions == lab.original
    assert all(model.calls for model in models.values())
    assert {c["phase"] for c in models["validator"].calls} == {"precheck", "postcheck"}
    assert "apply_validated_plan" not in models["planner"].calls[0]["tools"]
    assert "propose_policy" not in models["executor"].calls[0]["tools"]
    for model in models.values():
        assert "imsi-private" not in json.dumps(model.calls)
    assert b"imsi-private" not in (tmp_path / "graph.db").read_bytes()
    assert b"imsi-private" not in (tmp_path / "memory.db").read_bytes()
    assert b"imsi-private" in (tmp_path / "evidence.db").read_bytes()
    assert all("messages" not in event for event in loop.artifacts.events())
    calls = sum(len(m.calls) for m in models.values())
    assert loop.run(round_id="round-graph", generation=4) == outcomes
    assert sum(len(m.calls) for m in models.values()) == calls
    assert lab.calls.count("apply") == 1


@pytest.mark.parametrize("counts,group", [({"baseline": 1}, "baseline"), ({"concert": 15}, "concert"),
    ({"concert": 99}, "concert"), ({"concert": 25, "typhoon": 25, "accident": 25, "iot_surge": 25}, "typhoon"),
    ({"baseline": 20, "concert": 30, "medical": 5}, "baseline")])
def test_data_driven_cohorts_and_singleton_no_false_effect(tmp_path, counts, group):
    loop, lab, models = build_loop(tmp_path, counts=counts, group=group)
    outcome = loop.run(round_id="round-graph", generation=4)[0]
    assert outcome["outcome"] == ("no_holdout" if counts[group] == 1 else "effect_verified")
    assert outcome["improvementPercent"] == (None if counts[group] == 1 else 20)
    assert models["planner"].calls[0]["view"]["total_ues"] == sum(counts.values())
    assert len(lab.sessions) == sum(counts.values()) and lab.sessions == lab.original
    if counts[group] == 1:
        assert {c["phase"] for c in models["validator"].calls} >= {"restoration"}


@pytest.mark.parametrize("gain,expected", [(0, "no_effect"), (20, "effect_verified")])
def test_multiple_cycles_keep_or_restore_actual_policy_without_duplicate_apply(tmp_path, gain, expected):
    loop, lab, models = build_loop(tmp_path, gain=gain, windows=4)
    outcomes = loop.run(round_id="round-graph", generation=4)
    assert [o["outcome"] for o in outcomes] == [expected, expected]
    assert lab.calls.count("apply") == (1 if gain else 2)
    assert models["planner"].calls[1]["view"]["last_decision"]["outcome"] == expected
    assert len(loop.memory.search(loop.contract)) == 2


@pytest.mark.parametrize("phase", ["plan", "precheck", "apply", "postcheck", "restore", "restoration"])
def test_model_failures_restore_without_recording_unverified_success(tmp_path, phase):
    loop, lab, models = build_loop(tmp_path, gain=0)
    role = {"plan": "planner", "precheck": "validator", "apply": "executor", "postcheck": "validator",
            "restore": "executor", "restoration": "validator"}[phase]
    models[role].fail_phase = phase
    with pytest.raises(AgentLoopBlocked, match="graph.stage_failed"):
        loop.run(round_id="round-graph", generation=4)
    assert lab.sessions == lab.original and "restore" in lab.calls
    assert loop.memory.recent(loop.contract) == []
    assert "private-secret" not in json.dumps(loop.artifacts.events())


def test_native_identity_drift_never_becomes_success(tmp_path):
    loop, lab, _ = build_loop(tmp_path, epoch_drift=True)
    with pytest.raises(AgentLoopBlocked):
        loop.run(round_id="round-graph", generation=4)
    assert loop.memory.recent(loop.contract) == [] and lab.sessions == lab.original


@pytest.mark.parametrize("bad", ["apply_validated_plan", "shell", "kubectl", "delete_pod"])
def test_stage_dispatcher_denies_unexposed_tools_before_side_effect(bad):
    calls = []
    model = SimpleNamespace(complete=lambda **_: {"response_id": "r", "calls": [{"id": "1", "name": bad, "arguments": {}}]})
    with pytest.raises(AgentLoopBlocked, match="tool.not_allowed"):
        RoleAgent("planner", model).run("plan", {}, [StageTool("propose_policy", "", object_schema(), lambda: calls.append(1), True)])
    assert calls == []


@pytest.mark.parametrize("arguments", [{"role": "executor"}, {"round_id": "other"}, {"supi": "private"}, {"stage": "apply"}])
def test_dispatcher_rejects_hidden_authority_arguments(arguments):
    model = SimpleNamespace(complete=lambda **_: {"response_id": "r", "calls": [{"id": "1", "name": "finish", "arguments": arguments}]})
    with pytest.raises(AgentLoopBlocked, match="invalid_arguments"):
        RoleAgent("planner", model).run("plan", {}, [StageTool("finish", "", object_schema(), lambda: pytest.fail("write"), True)])


def test_entire_batch_checked_before_any_write_and_role_cannot_change_phase():
    model = SimpleNamespace(complete=lambda **_: {"response_id": "r", "calls": [
        {"id": str(i), "name": "write", "arguments": {}} for i in range(2)]})
    tools = [StageTool("write", "", object_schema(), lambda: pytest.fail("duplicate write"), True, True)]
    with pytest.raises(AgentLoopBlocked, match="serial_stage"):
        RoleAgent("executor", model).run("apply", {}, tools)
    with pytest.raises(AgentLoopBlocked, match="role_phase"):
        RoleAgent("planner", model).run("apply", {}, tools)


def test_private_artifact_round_scope_and_idempotent_memory(tmp_path):
    loop, lab, _ = build_loop(tmp_path)
    loop.run(round_id="round-graph", generation=4)
    other = GraphArtifacts(tmp_path / "evidence.db", "another-round:4")
    ref = loop.artifacts.put("secret", {"supi": "private"})
    with pytest.raises(AgentLoopBlocked, match="outside_round"):
        other.get(ref)
    before = {"roundId": "r", "generation": 1, "sequence": 1, "observedAt": 1000}
    loop.memory.record(loop.contract, 5, before, None, "no_op", None, "r5", now=1000)
    loop.memory.record(loop.contract, 5, before, None, "no_op", None, "r5", now=1001)
    with pytest.raises(ValueError, match="replay"):
        loop.memory.record(loop.contract, 5, before, None, "no_effect", 0, "r5", now=1001)


def test_cross_round_lessons_match_demand_context_only(tmp_path):
    loop, _, _ = build_loop(tmp_path)
    loop.run(round_id="round-graph", generation=4)
    similar = ScenarioContract("new-round", dict(loop.contract.event_counts), "receivedUplinkMbps", "increase", 5, 5,
                               {"p": {"ul": 2000, "dl": 2000}})
    different = ScenarioContract("new-round", {k: 1 for k in EVENT_SLICES}, "receivedUplinkMbps", "increase", 5, 5,
                                 {"p": {"ul": 2000, "dl": 2000}})
    assert loop.memory.recent(similar) == []
    assert loop.memory.search(similar)[0]["outcome"] == "effect_verified"
    assert loop.memory.search(different) == []


def test_responses_transport_sends_real_tools_without_storage_or_parallel_writes():
    captured = []
    reasoning = {"type": "reasoning", "id": "reasoning-example", "summary": [], "encrypted_content": "opaque-test-content"}
    def send(request):
        captured.append(json.loads(request.data))
        query = len(captured) == 1
        return json.dumps({"id": "resp-real", "status": "completed", "output": [reasoning,
            {"type": "function_call", "call_id": "call-query" if query else "call-final", "name": "read" if query else "finish", "arguments": "{}"}]}).encode()
    client = SimpleNamespace(model="configured-model", max_output_tokens=1024, API_URL="https://example.invalid/responses",
                             _api_key="private-test-key", _send_with_retry=send)
    result = RoleAgent("planner", ResponsesToolModel(client, model="planner-model")).run("plan", {}, [
        StageTool("read", "", object_schema(), lambda: {"observed": 1}),
        StageTool("finish", "", object_schema(), lambda: {"done": True}, True)])
    assert result["response_id"] == "resp-real"
    assert captured[0]["model"] == "planner-model" and captured[0]["store"] is False
    assert captured[0]["parallel_tool_calls"] is False and captured[0]["tools"][0]["strict"] is True
    assert captured[1]["input"][1] == reasoning
    assert captured[1]["input"][-1] == {"type": "function_call_output", "call_id": "call-query", "output": '{"observed": 1}'}
    assert "private-test-key" not in json.dumps(captured)


def test_restart_between_native_write_and_graph_checkpoint_reuses_actual_adapter_journal(tmp_path):
    from backend.onprem.tests.test_onprem_group_qer import fixture
    from backend.onprem.agents.native_observation import commissioned_candidates
    adapter, raw, sessions, transport, _, proof = fixture(tmp_path)
    raw["observedAt"] = 1000
    before = {**deepcopy(raw), "scenarioActive": True, "_actuatorSnapshot": deepcopy(raw),
        "perUe": [{**r, "eventId": r["scenario"], "requestedSlice": r["slice"], "receivedUplinkMbps": 1,
                   "offeredUplinkMbps": 2, "offeredDownlinkMbps": 2} for r in raw["perUe"]]}
    contract = ScenarioContract("round-1", {k: 2 if k in {"typhoon", "medical"} else 0 for k in EVENT_SLICES},
        "receivedUplinkMbps", "increase", 5, 5, {"event-2mbps": {"ul": 2000, "dl": 2000}}, baseline_ues=1)
    models = {role: ScriptedModel() for role in ("planner", "executor", "validator")}
    loop = LangGraphAgentLoop(contract, None, ExecutorAgent(adapter), ValidatorAgent(contract, lambda _: deepcopy(proof), clock=lambda: 1000),
        ValidatedMemory(tmp_path / "memory.db"), models, checkpoint_path=tmp_path / "graph.db", artifacts_path=tmp_path / "evidence.db",
        clock=lambda: 1000)
    artifacts = GraphArtifacts(tmp_path / "evidence.db", "round-1:1")
    loop.artifacts = artifacts
    before_ref = artifacts.put("observation", before)
    selected = next(c for c in commissioned_candidates(before, ("event-2mbps",)) if c["eventId"] == "typhoon")
    plan_ref = artifacts.put("plan", {"action": "apply", "group_id": "typhoon", "profile_id": "event-2mbps",
                                     "response_id": "resp-planner-durable"})
    validated_ref = artifacts.put("validated", {"before_ref": before_ref, "plan_ref": plan_ref, "selected": selected,
                                               "qer_before": loop.validator.qer_inventory(before)})
    state = {"thread_id": "round-1:1", "cycle": 0, "before_ref": before_ref, "plan_ref": plan_ref, "validated_ref": validated_ref}
    original_operation = artifacts.operation
    def lose_process_after_write(op, value=None):
        if value and value["state"] == "completed":
            raise RuntimeError("simulated lost process before graph checkpoint")
        return original_operation(op, value)
    artifacts.operation = lose_process_after_write
    with pytest.raises(RuntimeError, match="lost process"):
        loop._apply(state)
    assert transport.calls == [("imsi-1", 2000, 2000)]
    loop.artifacts = GraphArtifacts(tmp_path / "evidence.db", "round-1:1")
    resumed = loop._apply(state)
    assert resumed["action_ref"] and transport.calls == [("imsi-1", 2000, 2000)]
    loop._apply(state)  # completed-operation replay also reads QER, never resends
    assert transport.calls == [("imsi-1", 2000, 2000)]
    loop.executor.restore("round-1")
    assert all(s["qers"][0]["mbrKbps"] == {"ul": 1000, "dl": 1000} for s in sessions.values())


def test_cancel_and_generation_changes_restore_and_do_not_create_lessons(tmp_path):
    loop, lab, _ = build_loop(tmp_path)
    loop.check_cancel = lambda: (_ for _ in ()).throw(RuntimeError("cancelled"))
    with pytest.raises(AgentLoopBlocked):
        loop.run(round_id="round-graph", generation=4)
    assert lab.calls == ["restore"]
    assert loop.memory.recent(loop.contract) == []
    second = tmp_path / "second"
    second.mkdir()
    loop, lab, _ = build_loop(second)
    with pytest.raises(AgentLoopBlocked, match="round_changed"):
        loop.run(round_id="round-graph", generation=5)
    assert "apply" not in lab.calls and loop.memory.recent(loop.contract) == []


def test_deadline_rechecked_after_executor_llm_before_any_native_write(tmp_path):
    loop, lab, models = build_loop(tmp_path)
    allowed = [True]
    lab.can_start_policy = lambda: allowed[0]
    complete = models["executor"].complete
    def expire(**kwargs):
        allowed[0] = False
        return complete(**kwargs)
    models["executor"].complete = expire
    with pytest.raises(AgentLoopBlocked, match="policy_window_ended"):
        loop.run(round_id="round-graph", generation=4)
    assert "apply" not in lab.calls


def test_cycle_budget_failure_and_cleanup_failure_cannot_be_success(tmp_path):
    loop, lab, _ = build_loop(tmp_path, action="hold", windows=100)
    loop.maximum_cycles = 1
    with pytest.raises(AgentLoopBlocked, match="cycle_budget"):
        loop.run(round_id="round-graph", generation=4)
    assert "restore" in lab.calls
    second = tmp_path / "second"
    second.mkdir()
    loop, lab, _ = build_loop(second)
    lab.cleanup = lambda _: {"cleanupVerified": False}
    with pytest.raises(AgentLoopBlocked):
        loop.run(round_id="round-graph", generation=4)


def test_result_missing_after_actual_installation_is_failure_with_restoration(tmp_path):
    loop, lab, _ = build_loop(tmp_path, windows=1)
    with pytest.raises(AgentLoopBlocked, match="result_window_unavailable"):
        loop.run(round_id="round-graph", generation=4)
    assert lab.calls.count("apply") == 1 and lab.sessions == lab.original
    assert loop.memory.recent(loop.contract) == []


def test_checkpoint_rejects_changed_execution_limits(tmp_path):
    from dataclasses import replace
    loop, lab, _ = build_loop(tmp_path)
    loop.run(round_id="round-graph", generation=4)
    changed = LangGraphAgentLoop(replace(loop.contract, maximum_policy_changes=10,
        event_counts=dict(loop.contract.event_counts), profiles={k: dict(v) for k, v in loop.contract.profiles.items()}), lab, loop.executor,
        loop.validator, loop.memory, loop.models, checkpoint_path=tmp_path / "graph.db",
        artifacts_path=tmp_path / "evidence.db", clock=lambda: 1000)
    with pytest.raises(AgentLoopBlocked, match="checkpoint_contract_changed"):
        changed.run(round_id="round-graph", generation=4)
    assert lab.calls.count("apply") == 1


def test_poll_progress_never_changes_round_ledger_or_native_timestamps():
    import asyncio
    from backend.onprem.scenarios.round_runtime import NativeRoundCoordinator
    from backend.onprem.scenarios.round_summary import project_round_summary
    state = {"roundId": "round", "generation": 4, "sequence": 9, "observedAt": 1000}
    progress = {"roundId": "round", "generation": 4, "phase": "apply", "status": "started", "updatedAt": 1001,
                "rawPrompt": "private-test"}
    worker = NativeRoundCoordinator.__new__(NativeRoundCoordinator)
    worker.ledger = SimpleNamespace(current=lambda: deepcopy(state))
    worker.capabilities = {}
    worker.adaptive_runtime = SimpleNamespace(status=lambda: deepcopy(progress))
    snapshot = asyncio.run(worker.snapshot())
    summary = project_round_summary(snapshot)
    assert summary["agentRuntime"]["phase"] == "apply" and "rawPrompt" not in summary["agentRuntime"]
    assert state["sequence"] == summary["sequence"] == 9 and summary["observedAt"] == 1000
    assert "agentRuntime" not in state
    progress["generation"] = 5
    assert "agentRuntime" not in asyncio.run(worker.snapshot())


def test_startup_configures_three_models_and_simulation_budgets(tmp_path):
    import hashlib
    from backend.onprem.agents import startup
    from backend.onprem.tests.test_onprem_adaptive_startup import configuration, Driver
    env, path = configuration(tmp_path)
    config = json.loads(path.read_bytes())
    config.pop("capacity")
    config["schemaVersion"] = "cityverse.adaptive-ai100-trial/v1"
    live = startup._runtime(Driver(), "registry/traffic@sha256:" + "3" * 64)
    config["runtimeSha256"] = hashlib.sha256(json.dumps(live, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    raw = json.dumps(config).encode()
    path.write_bytes(raw)
    env.update(CITYVERSE_ONPREM_AI100_CONFIG_SHA256=hashlib.sha256(raw).hexdigest(),
               CITYVERSE_PLANNER_MODEL="planner-model", CITYVERSE_EXECUTOR_MODEL="executor-model",
               CITYVERSE_VALIDATOR_MODEL="validator-model", CITYVERSE_AI_SCENARIO_SECONDS="360",
               CITYVERSE_AI_MAX_TURNS="12", CITYVERSE_AI_MAX_POLICY_CHANGES="5")
    _, _, runtime = startup.load_adaptive_startup(env, Driver(), "registry/traffic@sha256:" + "3" * 64)
    assert {role: model.model for role, model in runtime.role_models.items()} == {
        "planner": "planner-model", "executor": "executor-model", "validator": "validator-model"}
    assert runtime.duration_seconds == 360 and runtime.maximum_turns == 12 and runtime.maximum_policy_changes == 5
    assert runtime.maximum_result_windows is None
    for invalid in ("NaN", "-1", "1.5", "100000", "True"):
        env["CITYVERSE_AI_MAX_TURNS"] = invalid
        with pytest.raises(startup.AdaptiveStartupBlocked, match="budget"):
            startup.load_adaptive_startup(env, Driver(), "registry/traffic@sha256:" + "3" * 64)


def test_validator_can_inspect_actual_comparison_before_finishing(tmp_path):
    loop, lab, models = build_loop(tmp_path)
    original = models["validator"].complete
    def inspect(**kwargs):
        answer = original(**kwargs)
        if kwargs["phase"] == "postcheck":
            turns = len(kwargs["messages"])
            if turns == 1:
                answer["calls"][0]["name"] = "measure_result_window"
            elif turns == 3:
                answer["calls"][0]["name"] = "compare_traffic_windows"
        return answer
    models["validator"].complete = inspect
    outcome = loop.run(round_id="round-graph", generation=4)[0]
    postcheck = [c for c in models["validator"].calls if c["phase"] == "postcheck"]
    tool_result = json.loads(postcheck[-1]["messages"][-1]["output"])
    assert tool_result["outcome"] == outcome["outcome"] == "effect_verified"
    assert tool_result["improvement_percent"] == 20 and tool_result["treatment_count"] == 50
    assert tool_result["holdout_count"] == 50 and tool_result["result_sequence"] > tool_result["baseline_sequence"]
    assert "imsi-private" not in json.dumps(tool_result)
