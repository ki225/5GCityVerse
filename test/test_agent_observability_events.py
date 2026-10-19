"""Durable public event shapes; native execution stays in existing graph tests."""
import json
import sqlite3
from types import SimpleNamespace

import pytest

from backend.onprem.agents.contracts import AgentLoopBlocked
from backend.onprem.agents.persistence import GraphArtifacts
from backend.onprem.agents.roles import RoleAgent, StageTool, object_schema
from test.test_langgraph_agents import build_loop


def test_missing_reader_does_not_create_storage_and_bounds_cursor(tmp_path):
    path = tmp_path / "missing.db"
    assert GraphArtifacts.read_events(path, "round:1")["events"] == []
    assert not path.exists()
    for kwargs in ({"after": -1}, {"after": True}, {"limit": 0}, {"limit": 501}):
        with pytest.raises(ValueError):
            GraphArtifacts.read_events(path, "round:1", **kwargs)


def test_cursor_resumes_after_restart_without_cross_round_false_gap(tmp_path):
    path = tmp_path / "evidence.db"
    first = GraphArtifacts(path, "first:1")
    first.audit(phase="plan", status="entered")
    other = GraphArtifacts(path, "other:1")
    other.audit(phase="apply", status="started")
    first.audit(phase="apply", status="completed")
    one = GraphArtifacts.read_events(path, "first:1", limit=1)
    assert one["hasMore"] and len(one["events"]) == 1
    # Open a new writer and resume a stateless reader, as after a process restart.
    GraphArtifacts(path, "first:1").audit(phase="learn", status="effect_verified")
    two = GraphArtifacts.read_events(path, "first:1", after=one["nextCursor"])
    assert not two["hasMore"] and not two["gap"]
    assert [e["phase"] for e in two["events"]] == ["apply", "learn"]
    assert one["nextCursor"] < two["events"][0]["ordinal"] < two["nextCursor"]


def test_retention_reports_actual_thread_gap_and_stable_sequence(tmp_path):
    path = tmp_path / "evidence.db"
    artifacts = GraphArtifacts(path, "round:1")
    # Seed one retention window efficiently; production writes use audit().
    with artifacts.db() as db:
        db.executemany("INSERT INTO graph_events(thread_id,value) VALUES(?,?)",
                       [("round:1", '{"status":"started"}')] * 10002)
    last = artifacts.audit(phase="learn", status="no_op")
    page = GraphArtifacts.read_events(path, "round:1", after=1, limit=2)
    assert page["gap"] and page["prunedThroughCursor"] == 3
    assert page["oldestCursor"] == 4 and page["events"][0]["ordinal"] == 4
    assert last["ordinal"] == 10003
    assert not GraphArtifacts.read_events(path, "round:1", after=3)["gap"]


def test_legacy_reader_is_read_only_and_no_schema_is_created(tmp_path):
    path = tmp_path / "legacy.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE graph_events(ordinal INTEGER PRIMARY KEY, thread_id TEXT, value TEXT)")
        db.execute("INSERT INTO graph_events VALUES(7,'round:1','{\"phase\":\"plan\"}')")
    before = path.read_bytes()
    result = GraphArtifacts.read_events(path, "round:1")
    assert result["events"] == [{"phase": "plan", "ordinal": 7}]
    assert path.read_bytes() == before


@pytest.mark.parametrize("fail_at", [None, "model", "tool"])
def test_model_wait_is_emitted_before_transport_and_tools_have_paired_calls(tmp_path, fail_at):
    artifacts = GraphArtifacts(tmp_path / "events.db", "round:1")
    def complete(**_):
        assert artifacts.events()[-1]["status"] == "waiting"
        if fail_at == "model":
            raise RuntimeError("transport-secret")
        return {"response_id": "response-1", "calls": [
            {"id": "provider-secret", "name": "finish", "arguments": {"reason": "argument-secret"}}]}
    def finish(reason):
        if fail_at == "tool":
            raise RuntimeError("tool-secret")
        return {"nested-secret": [reason]}
    role = RoleAgent("planner", SimpleNamespace(complete=complete), audit=artifacts.audit)
    tools = [StageTool("finish", "", object_schema({"reason": {"type": "string"}}), finish, True)]
    if fail_at:
        with pytest.raises(RuntimeError):
            role.run("plan", {"prompt": "prompt-secret"}, tools)
    else:
        role.run("plan", {"prompt": "prompt-secret"}, tools)
    events = artifacts.events()
    assert events[0]["kind"] == "agent" and events[0]["status"] == "entered"
    assert events[-1]["status"] == ("failed" if fail_at else "finished")
    tool_events = [e for e in events if e["kind"] == "tool"]
    if fail_at != "model":
        assert [e["status"] for e in tool_events] == ["started", "failed" if fail_at else "completed"]
        assert tool_events[0]["call_id"] == tool_events[1]["call_id"]
        assert tool_events[1]["duration_ms"] >= 0
        assert tool_events[1]["ended_at"] >= tool_events[0]["started_at"]
    assert "secret" not in json.dumps(events)
    with pytest.raises(ValueError, match="summary"):
        artifacts.audit(input_summary={"type": "object", "raw": "secret"})


@pytest.mark.parametrize("action", ["apply", "hold"])
def test_decisions_link_existing_private_plan_and_real_before_after_windows(tmp_path, action):
    loop, lab, _ = build_loop(tmp_path, action=action)
    outcomes = loop.run(round_id="round-graph", generation=4)
    outcome = outcomes[0]
    events = loop.artifacts.events()
    completed = next(e for e in events if e["kind"] == "decision" and e["phase"] == "learn")
    display = loop.artifacts.get(completed["display_ref"])
    plan = loop.artifacts.get(display["planRef"])
    before, after = (loop.artifacts.get(display[key]) for key in ("beforeRef", "afterRef"))
    assert plan["reason"] == "offline decision" and display["action"] == action
    assert before["sequence"] < after["sequence"]
    assert display["verificationRef"] and display["validatedRef"]
    assert all("cycle" in event for event in events)
    installed = [e for e in events if e["status"] == "installed"]
    if action == "apply":
        assert len(installed) == 1 and "effectVerified" not in installed[0]
        assert outcome["outcome"] == "effect_verified"
    else:
        assert not installed and lab.calls.count("apply") == 0
        assert outcome["outcome"] == "no_op" and outcome["verificationKind"] == "policy_maintained"
    assert "offline decision" not in json.dumps(events)
    assert "imsi-private" not in json.dumps(events)


@pytest.mark.parametrize("action", ["apply", "hold"])
def test_legacy_outcome_written_before_learn_checkpoint_resumes_unchanged(tmp_path, monkeypatch, action):
    """A hard crash must not turn display metadata into an outcome mutation."""
    class CrashBeforeCheckpoint(BaseException):
        pass
    original_outcome = GraphArtifacts.outcome
    seeded = []
    def old_process_write(artifacts, cycle, value):
        legacy_keys = {"iteration", "candidateId", "outcome", "improvementPercent", "responseId", "actionRef"}
        if action == "hold":
            legacy_keys |= {"verificationKind", "planRef", "validatedRef", "verificationRef", "beforeRef", "afterRef"}
        legacy = {key: item for key, item in value.items() if key in legacy_keys}
        assert legacy == value  # The authority still has exactly its old schema.
        original_outcome(artifacts, cycle, legacy)
        seeded.append(legacy)
        raise CrashBeforeCheckpoint()
    loop, _, _ = build_loop(tmp_path, action=action)
    with monkeypatch.context() as patch:
        patch.setattr(GraphArtifacts, "outcome", old_process_write)
        with pytest.raises(CrashBeforeCheckpoint):
            loop.run(round_id="round-graph", generation=4)
    assert len(seeded) == 1
    resumed, lab, models = build_loop(tmp_path, action=action)
    lab.seq = lab.windows  # The forward scenario has ended while restarting.
    results = resumed.run(round_id="round-graph", generation=4)
    assert results == seeded and resumed.cleanup_verified
    assert all(not model.calls for model in models.values())
    display_event = next(e for e in resumed.artifacts.events() if e.get("display_ref"))
    display = resumed.artifacts.get(display_event["display_ref"])
    assert display["cycle"] == display["iteration"] == 0
    assert display["beforeRef"] and display["afterRef"] and display["action"] == action
    with pytest.raises(AgentLoopBlocked, match="outcome_changed_on_replay"):
        resumed.artifacts.outcome(0, {**results[0], "outcome": "fabricated_effect"})
