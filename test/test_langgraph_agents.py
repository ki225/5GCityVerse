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
from backend.onprem.scenarios.contracts import EVENT_SLICES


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
        if phase == "apply" and "confirm_validated_hold" in [t["name"] for t in tools]:
            terminal = "confirm_validated_hold"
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


def build_loop(tmp_path, *, counts=None, gain=20, windows=2, action="apply", group="concert", query=False,
               epoch_drift=False, maximum_policy_changes=3):
    counts = counts or {"concert": 100}
    contract = ScenarioContract("round-graph", {key: counts.get(key, 0) for key in EVENT_SLICES},
        "receivedUplinkMbps", "increase", 5, 5, {"p": {"ul": 2000, "dl": 2000}}, baseline_ues=counts.get("baseline", 0),
        maximum_policy_changes=maximum_policy_changes)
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


def test_effect_reuses_decision_validated_before_after_long_result_without_retiming(tmp_path):
    loop, lab, models = build_loop(tmp_path)
    now = [1000]
    accepted = []
    loop.clock = loop.validator.clock = lambda: now[0]
    original_read = lab.read
    def read():
        if lab.seq: now[0] += 130
        value = original_read()
        if value.get("scenarioActive"):
            value["observedAt"] = now[0]
            accepted.append(deepcopy(value))
        return value
    lab.read = read
    native = lab.native
    def read_native(snapshot):
        return {**native(snapshot), "observedAt": now[0]}
    loop.validator.qer_reader = read_native
    outcomes = loop.run(round_id="round-graph", generation=4)
    assert outcomes[0]["outcome"] == "effect_verified" and lab.sessions == lab.original
    # The original accepted baseline remains timestamped at 1000, not the result time.
    before = accepted[0]
    assert before["observedAt"] == 1000
    with pytest.raises(AgentLoopBlocked, match="stale"):
        loop.validator.effect(before, accepted[1], {"treatmentSupis": [], "holdoutSupis": []})


@pytest.mark.parametrize("field", ["before_ref", "round_id", "generation", "sequence", "rows_digest", "validated_at"])
def test_historical_before_seal_cannot_accept_unvalidated_binding(tmp_path, field):
    from backend.onprem.agents.contracts import _digest
    loop, lab, _ = build_loop(tmp_path)
    before = lab.read()
    before_ref = "observation:" + _digest(before)
    seal = dict(schema="cityverse.validated-traffic-before/v1", before_ref=before_ref, round_id=before["roundId"],
                generation=before["generation"], sequence=before["sequence"], rows_digest=_digest(before["perUe"]), validated_at=1000)
    seal[field] = 1 if field == "validated_at" else "foreign"
    with pytest.raises(AgentLoopBlocked, match="seal_invalid"):
        loop._sealed_before_rows(before, before_ref, seal)


def test_historical_seal_binds_the_complete_native_measurement_not_only_metric_rows(tmp_path):
    from backend.onprem.agents.contracts import _digest
    loop, lab, _ = build_loop(tmp_path)
    before = lab.read()
    before["actions"] = [{"kind": "traffic_aggregate", "measurementHash": "real-accepted-source"}]
    before_ref = "observation:" + _digest(before)
    seal = dict(schema="cityverse.validated-traffic-before/v1", before_ref=before_ref, round_id=before["roundId"],
                generation=before["generation"], sequence=before["sequence"], rows_digest=_digest(before["perUe"]), validated_at=1000)
    assert loop._sealed_before_rows(before, before_ref, seal)
    before["actions"][0]["measurementHash"] = "foreign-source"
    with pytest.raises(AgentLoopBlocked, match="seal_invalid"):
        loop._sealed_before_rows(before, before_ref, seal)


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


PLANNER_READ_SEQUENCE = ['get_traffic_demand', 'get_current_policy', 'get_previous_decision',
    'list_policy_capabilities', 'get_network_snapshot', 'get_slice_topology',
    'get_slice_qos', 'get_upf_dataplane_state']


def planner_budget_rig(choice='hold', *, obey_tools=True):
    """Use the actual Responses adapter with offline-only transport responses."""
    captured, reads, proposals = [], [], []
    def send(request):
        payload = json.loads(request.data)
        captured.append(payload)
        names = [tool['name'] for tool in payload['tools']]
        index = len(captured) - 1
        selected = PLANNER_READ_SEQUENCE[index]
        arguments = {}
        if obey_tools and selected not in names:
            selected = 'decline_stage' if choice == 'decline' else 'propose_policy'
            arguments = {'reason': 'insufficient_evidence'} if choice == 'decline' else {'action': choice}
        return json.dumps({'id': 'resp-budget-' + str(index), 'status': 'completed', 'output': [{
            'type': 'function_call', 'call_id': 'call-' + str(index), 'name': selected,
            'arguments': json.dumps(arguments)}]}).encode()
    client = SimpleNamespace(model='configured-model', max_output_tokens=1024,
        API_URL='https://example.invalid/responses', _api_key='offline-test-key', _send_with_retry=send)
    tools = [StageTool(name, 'Read-only observation', object_schema(),
        lambda name=name: reads.append(name) or {'observed': True}) for name in PLANNER_READ_SEQUENCE]
    tools.append(StageTool('propose_policy', 'Model proposal, no policy write',
        object_schema({'action': {'type': 'string', 'enum': ['apply', 'hold']}}),
        lambda action: proposals.append(action) or {'action': action}, terminal=True))
    return ResponsesToolModel(client), tools, captured, reads, proposals


@pytest.mark.parametrize('choice', ['apply', 'hold'])
def test_eight_turn_read_sequence_reserves_final_model_selected_proposal(choice):
    model, tools, payloads, reads, proposals = planner_budget_rig(choice)
    result = RoleAgent('planner', model).run('plan', {}, tools)
    assert result['result'] == {'action': choice} and proposals == [choice]
    assert reads == PLANNER_READ_SEQUENCE[:7] and len(payloads) == 8
    for index, payload in enumerate(payloads):
        budget = json.loads(payload['instructions'].split('Stage budget: ', 1)[1].split('\n', 1)[0])
        assert budget['turns_remaining'] == 8 - index
        assert budget['tool_calls_remaining'] == 24 - index
        assert budget['terminal_required'] is (index == 7)
        assert payload['parallel_tool_calls'] is False and payload['tool_choice'] == 'required'
    assert [tool['name'] for tool in payloads[-1]['tools']] == ['propose_policy', 'decline_stage']
    assert 'offline-test-key' not in json.dumps(payloads)


def test_eight_read_only_responses_cannot_dispatch_the_last_read():
    model, tools, payloads, reads, proposals = planner_budget_rig(obey_tools=False)
    with pytest.raises(AgentLoopBlocked, match='tool.not_allowed'):
        RoleAgent('planner', model).run('plan', {}, tools)
    assert len(payloads) == 8 and reads == PLANNER_READ_SEQUENCE[:7] and proposals == []


def test_final_planner_turn_may_model_decline_without_proposal():
    model, tools, payloads, reads, proposals = planner_budget_rig('decline')
    with pytest.raises(AgentLoopBlocked, match='model.stage_declined'):
        RoleAgent('planner', model).run('plan', {}, tools)
    assert len(payloads) == 8 and len(reads) == 7 and proposals == []


@pytest.mark.parametrize('phase,terminal', [('apply', 'apply_validated_plan'), ('restore', 'restore_owned_policy')])
def test_executor_final_turn_can_decline_instead_of_choosing_a_write(phase, terminal):
    reads, writes, requests = [], [], []
    def complete(**request):
        requests.append(request)
        offered = [tool['name'] for tool in request['tools']]
        if len(requests) == 1:
            selected, arguments = 'get_action_status', {}
        else:
            assert offered == [terminal, 'decline_stage']
            selected, arguments = 'decline_stage', {'reason': 'unconfirmed_authority'}
        return {'response_id': 'r', 'calls': [{'id': str(len(requests)), 'name': selected, 'arguments': arguments}]}
    tools = [StageTool('get_action_status', '', object_schema(), lambda: reads.append(1)),
        StageTool(terminal, '', object_schema(), lambda: writes.append(1), terminal=True, writes=True)]
    with pytest.raises(AgentLoopBlocked, match='model.stage_declined'):
        RoleAgent('executor', SimpleNamespace(complete=complete), maximum_turns=2).run(phase, {}, tools)
    assert reads == [1] and writes == [] and len(requests) == 2


@pytest.mark.parametrize('role,phase,terminal', [('planner', 'plan', 'propose_policy'),
    ('validator', 'precheck', 'validate_plan'), ('validator', 'postcheck', 'verify_effect'),
    ('validator', 'restoration', 'verify_restoration'), ('executor', 'apply', 'apply_validated_plan'),
    ('executor', 'restore', 'restore_owned_policy')])
def test_last_call_budget_keeps_terminal_choice_with_every_role_phase(role, phase, terminal):
    executed, requests = [], []
    def complete(**request):
        requests.append(request)
        assert [tool['name'] for tool in request['tools']] == [terminal, 'decline_stage']
        budget = json.loads(request['instruction'].split('Stage budget: ', 1)[1].split('\n', 1)[0])
        assert budget['tool_calls_remaining'] == 1 and budget['terminal_required'] is True
        return {'response_id': 'model-chosen-terminal', 'calls': [{'id': 'c', 'name': terminal, 'arguments': {}}]}
    result = RoleAgent(role, SimpleNamespace(complete=complete), maximum_calls=1).run(phase, {}, [
        StageTool('read', '', object_schema(), lambda: pytest.fail('reserved call was spent reading')),
        StageTool(terminal, '', object_schema(), lambda: executed.append(True) or 'validated', True,
                  role == 'executor')])
    assert result['response_id'] == 'model-chosen-terminal' and executed == [True] and len(requests) == 1


def test_read_batch_cannot_consume_the_reserved_terminal_call_before_dispatch():
    executed = []
    model = SimpleNamespace(complete=lambda **_: {'response_id': 'r', 'calls': [
        {'id': str(i), 'name': 'read', 'arguments': {}} for i in range(2)]})
    with pytest.raises(AgentLoopBlocked, match='model.terminal_budget_reserved'):
        RoleAgent('planner', model, maximum_calls=2).run('plan', {}, [
            StageTool('read', '', object_schema(), lambda: executed.append('read')),
            StageTool('finish', '', object_schema(), lambda: executed.append('finish'), True)])
    assert executed == []


@pytest.mark.parametrize('fault', ['mixed-terminal', 'invalid-second-schema', 'over-budget'])
def test_terminal_budget_checks_entire_batch_before_reads_or_writes(fault):
    executed = []
    calls = [{'id': 'one', 'name': 'read', 'arguments': {}},
             {'id': 'two', 'name': 'write', 'arguments': {}}]
    limit = 24
    if fault == 'invalid-second-schema': calls[1]['arguments'] = {'injected': True}
    if fault == 'over-budget': limit = 1
    model = SimpleNamespace(complete=lambda **_: {'response_id': 'r', 'calls': calls})
    with pytest.raises(AgentLoopBlocked):
        RoleAgent('executor', model, maximum_calls=limit).run('apply', {}, [
            StageTool('read', '', object_schema(), lambda: executed.append('read')),
            StageTool('write', '', object_schema(), lambda: executed.append('write'), True, True)])
    assert executed == []


def test_decline_terminal_cannot_be_injected_or_given_free_text_arguments():
    calls = []
    model = SimpleNamespace(complete=lambda **_: calls.append(True) or {'response_id': 'r', 'calls': [
        {'id': '1', 'name': 'decline_stage', 'arguments': {'reason': 'untrusted free text'}}]})
    finish = StageTool('finish', '', object_schema(), lambda: pytest.fail('finish'), True)
    with pytest.raises(ValueError, match='registry'):
        RoleAgent('planner', model).run('plan', {}, [finish,
            StageTool('decline_stage', '', object_schema(), lambda: pytest.fail('injected write'), True, True)])
    assert calls == []
    with pytest.raises(AgentLoopBlocked, match='tool.invalid_arguments'):
        RoleAgent('planner', model).run('plan', {}, [finish])


def test_restart_between_native_write_and_graph_checkpoint_reuses_actual_adapter_journal(tmp_path):
    from test.subsystems.onprem.test_onprem_group_qer import fixture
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
    from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
    from backend.onprem.scenarios.presentation import project_round_summary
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
    from test.subsystems.onprem.test_onprem_adaptive_startup import configuration, Driver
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


def test_fresh_hold_has_real_executor_confirmation_and_native_result(tmp_path):
    loop, lab, models = build_loop(tmp_path, action="hold", windows=2)
    outcome, = loop.run(round_id="round-graph", generation=4)
    assert outcome["outcome"] == "no_op" and outcome["improvementPercent"] is None
    assert outcome["verificationKind"] == "policy_maintained"
    assert outcome["afterRef"] and outcome["beforeRef"] != outcome["afterRef"]
    assert "apply" not in lab.calls and lab.sessions == lab.original
    assert loop.artifacts.operation("absent") is None
    assert {c["phase"] for c in models["executor"].calls} == {"apply"}
    assert all("apply_validated_plan" not in c["tools"] for c in models["executor"].calls)
    assert any(e["tool"] == "confirm_validated_hold" and e["status"] == "completed"
               for e in loop.artifacts.events())
    validated = loop.artifacts.get(outcome["validatedRef"])
    assert validated["precheck_response_id"] and validated["hold_confirmation"]["executor_response_id"]
    assert loop.artifacts.get(outcome["verificationRef"])["validator_response_id"]


@pytest.mark.parametrize("fault", ["missing_result", "native_before_executor", "native_result", "offered", "sequence"])
def test_fresh_hold_rejects_unavailable_or_changed_evidence(tmp_path, fault):
    loop, lab, models = build_loop(tmp_path, action="hold", windows=1 if fault == "missing_result" else 2)
    if fault == "native_before_executor":
        complete = models["executor"].complete
        def mutate(**kwargs):
            lab.sessions[next(iter(lab.sessions))]["qers"][0]["mbrKbps"]["ul"] += 1
            return complete(**kwargs)
        models["executor"].complete = mutate
    elif fault in {"native_result", "offered", "sequence"}:
        read = lab.read
        def mutate_result():
            value = read()
            if lab.seq == 2:
                if fault == "native_result":
                    lab.sessions[next(iter(lab.sessions))]["qers"][0]["mbrKbps"]["ul"] += 1
                elif fault == "offered": value["perUe"][0]["offeredUplinkMbps"] += 1
                else: value["sequence"] = 1
            return value
        lab.read = mutate_result
    with pytest.raises(AgentLoopBlocked):
        loop.run(round_id="round-graph", generation=4)
    assert "apply" not in lab.calls and loop.artifacts.outcomes() == []


def test_deadline_suppressed_apply_cannot_become_verified_hold(tmp_path):
    loop, lab, models = build_loop(tmp_path, windows=2)
    lab.can_start_policy = lambda: False
    outcome, = loop.run(round_id="round-graph", generation=4)
    assert outcome["outcome"] == "no_op" and "verificationKind" not in outcome
    assert models["executor"].calls == [] and "apply" not in lab.calls


def test_executor_may_decline_hold_without_network_write_or_success(tmp_path):
    loop, lab, models = build_loop(tmp_path, action="hold", windows=2)
    models["executor"].complete = lambda **_: {"response_id": "real-decline", "calls": [
        {"id": "decline", "name": "decline_stage", "arguments": {"reason": "unconfirmed_authority"}}]}
    with pytest.raises(AgentLoopBlocked, match="stage_declined"):
        loop.run(round_id="round-graph", generation=4)
    assert "apply" not in lab.calls and loop.artifacts.outcomes() == []


def test_normal_zero_write_quota_blocks_model_apply_before_real_adapter_transport(tmp_path):
    from backend.onprem.policy.group_qer import GroupQerAdapter
    loop, lab, models = build_loop(tmp_path, maximum_policy_changes=0)
    dispatched = []
    transport = SimpleNamespace(request=lambda *a, **kw: dispatched.append((a, kw)))
    adapter = GroupQerAdapter(tmp_path / "normal-qer.db", round_reader=lambda: {}, native_reader=lab.native,
        transport=transport, capability_reader=lambda snapshot: True, profiles={"p": {"ul": 2000, "dl": 2000}})
    loop.executor = ExecutorAgent(adapter)
    with pytest.raises(AgentLoopBlocked, match="change_budget_exhausted"):
        loop.run(round_id="round-graph", generation=4)
    assert dispatched == [] and adapter._records("round-graph") == []
    assert loop.artifacts.outcomes() == [] and models["executor"].calls == []
    assert models["planner"].calls[0]["view"]["capabilities"] == []
    assert models["planner"].calls[0]["view"]["authorized_actions"] == ["hold"]
    assert models["planner"].calls[0]["view"]["policy_change_budget"]["changes_remaining"] == 0
    assert "propose_policy" in models["planner"].calls[0]["tools"]


@pytest.mark.parametrize("maximum,used,cycle,last,expected", [
    (0, 0, 0, -1, False), (3, 0, 0, -1, True),
    (1, 1, 1, 0, False), (3, 1, 1, 1, False),
])
def test_planner_initial_view_and_capability_tool_share_real_availability(
        tmp_path, monkeypatch, maximum, used, cycle, last, expected):
    from backend.onprem.agents.observations import PlannerObservations
    loop, lab, _ = build_loop(tmp_path, action="hold", maximum_policy_changes=maximum)
    loop.artifacts = GraphArtifacts(tmp_path / "availability.db", "round-graph:4")
    before = lab.read()
    loop.current = before
    loop.observations = PlannerObservations(lambda: loop.current, clock=lambda: 1000)
    observed = {}
    def role(phase, view, tools):
        assert phase == "plan"
        capability = next(tool for tool in tools if tool.name == "list_policy_capabilities").handler()
        observed.update(view=view, capability=capability)
        return {"response_id": "offline-availability", "result": {
            "action": "hold", "group_id": None, "profile_id": None, "reason": "offline hold"}}
    monkeypatch.setattr(loop, "_role", role)
    loop._plan({"before_ref": loop.artifacts.put("observation", before),
                "changes": used, "cycle": cycle, "last_change": last})
    view, capability = observed["view"], observed["capability"]
    assert view["authorized_actions"] == capability["actions"]
    assert view["policy_change_budget"] == capability["change_budget"]
    assert view["capabilities"] == capability["groups_and_profiles"]
    assert ("apply_group_qer" in capability["actions"]) is expected
    assert bool(view["capabilities"]) is expected
    assert view["active_policy"] is None and view["active_policy_scope"] == "agent-owned-policy-only"


def timed_native_loop(tmp_path, monkeypatch, *, deadline=180, maximum_result_windows=None, expire_phase=None,
                      inspect_result=False, corrupt_result=False, model_seconds=5):
    """Real NativeObserver.read, fake monotonic clock and 88-second coordinator windows."""
    import backend.onprem.agents.native_runtime as native_runtime
    loop, lab, models = build_loop(tmp_path, action="hold", windows=100, maximum_policy_changes=0)
    elapsed, measures = [0.0], []
    current = [lab.read()]
    current[0]["observedAt"] = 1000.0
    async def measure(stage):
        measures.append(stage)
        elapsed[0] += 88
        current[0] = lab.read()
        current[0]["observedAt"] = 1000 + elapsed[0]
        if corrupt_result: current[0]["perUe"][0]["receivedUplinkMbps"] = None
        return {"sequence": current[0]["sequence"]}
    def submit(coroutine, _event_loop):
        try: coroutine.send(None)
        except StopIteration as done:
            value = done.value
            return SimpleNamespace(result=lambda: value)
        raise AssertionError("Offline coordinator unexpectedly awaited external work")
    monkeypatch.setattr(native_runtime, "time", SimpleNamespace(monotonic=lambda: elapsed[0]))
    monkeypatch.setattr(native_runtime, "asyncio", SimpleNamespace(run_coroutine_threadsafe=submit))
    monkeypatch.setattr(native_runtime, "native_observation", lambda snapshot: snapshot)
    coordinator = SimpleNamespace(_measure=measure, _check_cancel=lambda: None,
        ledger=SimpleNamespace(current=lambda: deepcopy(current[0])))
    observer = native_runtime._NativeObserver(coordinator, None, deadline=deadline, max_result_windows=maximum_result_windows)
    loop.observer = observer
    loop.clock = lambda: 1000 + elapsed[0]
    loop.validator.clock = loop.clock
    def native(snapshot):
        proof = lab.native(snapshot)
        proof["observedAt"] = loop.clock()
        return proof
    loop.validator.qer_reader = native
    for role, model in models.items():
        original = model.complete
        def complete(*, _role=role, _original=original, **kwargs):
            if expire_phase == kwargs["phase"] and loop.artifacts.outcomes():
                elapsed[0] = max(elapsed[0], deadline)
            else:
                elapsed[0] += model_seconds
            response = _original(**kwargs)
            if inspect_result and kwargs["phase"] == "postcheck":
                turns = len(kwargs["messages"])
                if turns == 1: response["calls"][0]["name"] = "measure_result_window"
                elif turns == 3: response["calls"][0]["name"] = "compare_traffic_windows"
            return response
        model.complete = complete
    return loop, observer, elapsed, measures, models


def test_native_88_second_windows_reuse_results_without_duplicate_measurement(tmp_path, monkeypatch):
    loop, observer, elapsed, measures, models = timed_native_loop(tmp_path, monkeypatch)
    outcomes = loop.run(round_id="round-graph", generation=4)
    assert len(outcomes) == 2 and len(measures) == 2 and observer.reads == 3
    assert outcomes[0]["afterRef"] == outcomes[1]["beforeRef"]
    assert elapsed[0] == 216 and observer.deadline == 180 and not observer.scenario_active()
    assert len(models["planner"].calls) == 2 and loop.cleanup_verified


def test_old_native_read_only_bridge_reproduces_duplicate_window_missing_result(tmp_path, monkeypatch):
    loop, observer, _, measures, _ = timed_native_loop(tmp_path, monkeypatch)
    # Reproduce the old bridge contract without exposing the new pure clock.
    # The actual NativeObserver.read and the same 88-second windows still run.
    loop.observer = SimpleNamespace(read=observer.read)
    with pytest.raises(AgentLoopBlocked, match="result_window_unavailable"):
        loop.run(round_id="round-graph", generation=4)
    assert len(loop.artifacts.outcomes()) == 1 and len(measures) == 2 and observer.reads == 3


@pytest.mark.parametrize("phase", ["plan", "precheck", "apply", "postcheck"])
def test_native_clock_expiry_mid_llm_preserves_prior_cycle_without_false_new_success(tmp_path, monkeypatch, phase):
    loop, observer, _, measures, _ = timed_native_loop(tmp_path, monkeypatch, expire_phase=phase)
    outcomes = loop.run(round_id="round-graph", generation=4)
    assert len(outcomes) == 1 and len(measures) == 1 and observer.reads == 2
    assert loop.cleanup_verified and not any(e.get("status") == "failed" for e in loop.artifacts.events())


def test_native_window_count_budget_stops_before_another_decision(tmp_path, monkeypatch):
    loop, observer, elapsed, measures, models = timed_native_loop(tmp_path, monkeypatch, deadline=1800, maximum_result_windows=2)
    outcomes = loop.run(round_id="round-graph", generation=4)
    assert len(outcomes) == len(measures) == len(models["planner"].calls) == 2
    assert observer.reads == 3 and not observer.scenario_active() and elapsed[0] < observer.deadline


def test_validator_finishes_real_accepted_result_after_clock_end_with_original_tool_budget(tmp_path, monkeypatch):
    loop, observer, elapsed, measures, models = timed_native_loop(tmp_path, monkeypatch, inspect_result=True)
    outcomes = loop.run(round_id="round-graph", generation=4)
    assert len(outcomes) == 2 and len(measures) == 2 and observer.reads == 3
    assert elapsed[0] == 236 and observer.deadline == 180 and loop.maximum_turns == 8 and loop.maximum_calls == 24
    terminal = [e for e in loop.artifacts.events() if e.get("phase") == "postcheck" and e.get("status") == "completed"]
    assert [e["tool"] for e in terminal][-3:] == ["measure_result_window", "compare_traffic_windows", "verify_effect"]
    assert len([c for c in models["validator"].calls if c["phase"] == "postcheck"]) == 6


def test_native_clock_handling_does_not_mask_invalid_result(tmp_path, monkeypatch):
    loop, _, _, _, _ = timed_native_loop(tmp_path, monkeypatch, corrupt_result=True)
    with pytest.raises(AgentLoopBlocked): loop.run(round_id="round-graph", generation=4)
    assert loop.artifacts.outcomes() == [] and any(e.get("status") == "failed" for e in loop.artifacts.events())


def test_native_clock_end_does_not_hide_invalid_model_tool_schema(tmp_path, monkeypatch):
    loop, _, _, _, models = timed_native_loop(tmp_path, monkeypatch, expire_phase="plan")
    complete = models["planner"].complete
    def invalid(**kwargs):
        answer = complete(**kwargs)
        if loop.artifacts.outcomes(): answer["calls"][0]["arguments"]["hiddenAuthority"] = True
        return answer
    models["planner"].complete = invalid
    with pytest.raises(AgentLoopBlocked, match="invalid_arguments"):
        loop.run(round_id="round-graph", generation=4)
    assert len(loop.artifacts.outcomes()) == 1


def test_native_reused_window_still_rejects_stale_traffic_before_new_decision(tmp_path, monkeypatch):
    loop, _, elapsed, _, _ = timed_native_loop(tmp_path, monkeypatch, deadline=1800)
    loop.sleep = lambda _: elapsed.__setitem__(0, elapsed[0] + loop.contract.maximum_evidence_age_seconds + 1)
    with pytest.raises(AgentLoopBlocked): loop.run(round_id="round-graph", generation=4)
    assert len(loop.artifacts.outcomes()) == 1


def test_normal_historical_before_uses_only_its_fresh_validated_seal(tmp_path, monkeypatch):
    loop, _, elapsed, measures, _ = timed_native_loop(tmp_path, monkeypatch, inspect_result=True, model_seconds=6)
    outcomes = loop.run(round_id="round-graph", generation=4)
    assert len(outcomes) == len(measures) == 2 and elapsed[0] == 248
    proof = loop.artifacts.get(outcomes[0]["validatedRef"])
    before = loop.artifacts.get(outcomes[0]["beforeRef"])
    assert proof["hold_seal"]["validated_at"] == 1012 and before["observedAt"] == 1000
    assert 124 > loop.contract.maximum_evidence_age_seconds  # First cycle finishes at t=124.


def test_normal_unvalidated_historical_before_cannot_be_promoted(tmp_path, monkeypatch):
    loop, _, _ = build_loop(tmp_path, action="hold")
    original = GraphArtifacts.get
    def unsealed(artifacts, ref):
        value = original(artifacts, ref)
        if value.get("hold_confirmation"): value.pop("hold_seal", None)
        return value
    monkeypatch.setattr(GraphArtifacts, "get", unsealed)
    with pytest.raises(AgentLoopBlocked, match="hold_before_seal_invalid"):
        loop.run(round_id="round-graph", generation=4)
    assert loop.artifacts.outcomes() == []
