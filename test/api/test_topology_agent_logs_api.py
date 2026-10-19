"""Real API and durable producer evidence, without Kubernetes or model traffic."""
from copy import deepcopy
import json
import time
from types import SimpleNamespace

import pytest

from backend.onprem.agents.graph import LangGraphAgentLoop
from backend.onprem.agents.observations import PlannerObservations, _ref
from backend.onprem.agents.persistence import GraphArtifacts
from backend.onprem.agents.roles import RoleAgent, StageTool, object_schema
from backend.onprem.agents.topology_observability import node_states, redact_log_lines
from test.api.conftest import api, allocation  # noqa: F401 -- explicit local fixture reuse for interleaved CLI collectors
from test.api.test_round_observability_api import seed_round, persist, graph, endpoint


class LogDriver:
    context = "fixture-only"
    namespace = "test"
    def __init__(self):
        self.calls, self.uid, self.replace_on_close = [], "pod-uid-1", False
        self.text = 'error pfcp timeout API_KEY=private-token\nauthorization: Bearer credential-value\nue imsi-208930000000001 ip=10.1.2.3\npassword="two word secret"\nsecret=unquoted multi word value\n'
    def pod(self):
        return {"metadata": {"name": "upf-embb-pod", "namespace": self.namespace, "uid": self.uid,
            "labels": {"app.kubernetes.io/name": "upf-embb", "cityverse.io/role": "upf"}},
            "spec": {"containers": [{"name": "upf-embb"}]}, "status": {"phase": "Running",
            "containerStatuses": [{"name": "upf-embb", "ready": True, "restartCount": 0,
                "containerID": "containerd://one", "imageID": "upf@sha256:" + "a" * 64,
                "state": {"running": {"startedAt": "1970-01-01T00:01:00Z"}}}]}}
    def kubectl(self, *args):
        self.calls.append(args)
        if args[1] == "pods":
            return {"items": [self.pod()]}
        if args[1] == "pod":
            value = self.pod()
            if self.replace_on_close:
                value["metadata"]["uid"] = "foreign-uid"
            return value
        assert args[1] == "--raw" and "/pods/upf-embb-pod:9081/proxy/v1/upf-state" in args[2]
        return {"schemaVersion": "cityverse.upf/v1", "source": "gtp5g-netlink", "available": True,
            "upf": "upf-embb", "epoch": "epoch-1", "observedAt": 1000, "errors": []}
    def runner(self, command, **options):
        self.calls.append(command)
        assert command[:6] == ["kubectl", "--context", self.context, "--namespace", self.namespace, "logs"]
        assert options == {"text": True, "capture_output": True, "timeout": 10, "check": False}
        return SimpleNamespace(returncode=0, stdout=self.text)


def setup_capture(api, allocation, tmp_path):
    snapshot = seed_round(api, allocation)
    snapshot["observedAt"] = time.time()
    snapshot["perUe"][0].update(upf="upf-embb", upfEpoch="epoch-1")
    persist(api, snapshot)
    artifacts = graph(api, snapshot, tmp_path)
    driver = LogDriver()
    reader = PlannerObservations(lambda: snapshot, driver=driver, clock=lambda: 1000)
    holder = SimpleNamespace(current=snapshot, round_id=snapshot["roundId"], generation=7, cycle=2,
        artifacts=artifacts, observations=reader)
    return snapshot, artifacts, driver, reader, holder


def capture(holder, reader, tool, call, arguments):
    metadata = {"tool": tool, "role": "planner", "phase": "plan", "call_id": call}
    result = reader.read(tool, **arguments)
    ref = LangGraphAgentLoop._tool_evidence(holder, metadata, result, arguments)
    evidence = holder.artifacts.get(ref)
    holder.artifacts.audit(kind="tool", role="planner", phase="plan", tool=tool, status="completed",
        cycle=holder.cycle, call_id=evidence["callId"], display_ref=ref, targetRefs=evidence["targetRefs"])
    return result, ref, evidence


def test_real_producer_binds_targets_and_node_readiness_without_flow_claim(api, allocation, tmp_path):
    snapshot, artifacts, driver, reader, holder = setup_capture(api, allocation, tmp_path)
    result, ref, evidence = capture(holder, reader, "get_nf_inventory", "inventory", {"slice_id": "embb"})
    assert evidence["targetRefs"] == [{"mapNodeId": "upf", "scenario": "concert", "slice": "embb",
        "workloadRef": _ref("pod", driver.uid), "podUid": driver.uid, "shared": False}]
    target = LangGraphAgentLoop._tool_targets(holder, {}, {"target": _ref("pod", driver.uid)})
    assert target == evidence["targetRefs"]
    states = node_states(snapshot, artifacts.path, now=1000)
    assert next(r for r in states if r["mapNodeId"] == "upf")["status"] == "running"
    assert next(r for r in states if r["mapNodeId"] == "gnb")["status"] == "unknown"
    assert next(r for r in node_states(snapshot, artifacts.path, now=1016) if r["mapNodeId"] == "upf")["reason"] == "stale_evidence"
    evidence["workloads"][0]["ready"] = False
    artifacts.put("tool_observability", evidence)
    assert next(r for r in node_states(snapshot, artifacts.path, now=1000) if r["mapNodeId"] == "upf")["status"] == "error"
    foreign = {**snapshot, "generation": 8}
    assert all(r["status"] == "unknown" for r in node_states(foreign, artifacts.path, now=1000))


def test_actual_log_capture_saved_redacted_and_paged_get_is_pure(api, allocation, tmp_path, monkeypatch):
    snapshot, artifacts, driver, reader, holder = setup_capture(api, allocation, tmp_path)
    capture(holder, reader, "get_nf_inventory", "inventory", {"slice_id": "embb"})
    result, ref, evidence = capture(holder, reader, "get_nf_log_excerpt", "logs", {"target": "upf", "limit": 10})
    assert "savedLogs" in evidence and "private-token" not in json.dumps(evidence)
    assert "credential-value" not in json.dumps(evidence)
    assert "word secret" not in json.dumps(evidence) and "multi word value" not in json.dumps(evidence)
    assert "imsi-208930000000001" not in json.dumps(evidence) and "10.1.2.3" not in json.dumps(evidence)
    assert "savedLogs" not in result and result["data"]["raw_text_included"] is False
    assert evidence["savedLogs"]["podUid"] == driver.uid
    call_id = evidence["callId"]
    database_before = artifacts.path.read_bytes(), api.context.round_ledger.path.read_bytes()
    monkeypatch.setattr(driver, "kubectl", lambda *a: pytest.fail("GET cannot collect"))
    monkeypatch.setattr(driver, "runner", lambda *a, **k: pytest.fail("GET cannot read live logs"))
    first = api.client.get(endpoint(snapshot, f"action-logs?callId={call_id}&role=planner&limit=1")).json()
    assert first["status"] == "captured" and len(first["lines"]) == 1 and first["hasMore"] is True
    second = api.client.get(endpoint(snapshot, f"action-logs?callId={call_id}&role=planner&after={first['nextCursor']}&limit=100")).json()
    assert len(second["lines"]) == 4 and second["hasMore"] is False
    assert "word secret" not in json.dumps(second) and "multi word value" not in json.dumps(second)
    assert first["relation"] == "action-time" and first["cycle"] is None and first["callId"] == call_id
    assert first["sources"][0]["podUid"] == driver.uid
    assert "savedLogs" not in json.dumps(api.client.get(endpoint(snapshot, f"action-evidence?callId={call_id}")).json())
    assert api.client.get(endpoint(snapshot, f"action-logs?callId={call_id}&role=executor")).json()["status"] == "not_captured"
    assert api.client.get(endpoint(snapshot, f"action-logs?callId={call_id}&cycle=99")).json()["status"] == "unavailable"
    assert api.client.get(endpoint(snapshot, "action-logs?callId=other")).json()["reason"] == "call_not_found"
    assert api.client.get(endpoint(snapshot, "action-logs?cycle=1")).json()["status"] == "not_captured"
    api.client.get(endpoint(snapshot, "observability"))
    api.client.get(endpoint(snapshot, "events"))
    assert (artifacts.path.read_bytes(), api.context.round_ledger.path.read_bytes()) == database_before


def test_role_filter_applies_before_limit_and_preserves_restart_cursor(api, allocation, tmp_path):
    snapshot = seed_round(api, allocation)
    artifacts = graph(api, snapshot, tmp_path)
    for cycle in range(3):
        for role in ("executor", "validator", "planner"):
            artifacts.audit(role=role, phase="plan", kind="tool", tool="known", status="started", cycle=cycle)
    cursor, seen = 0, []
    for index in range(3):
        response = api.client.get(endpoint(snapshot, f"events?role=planner&limit=1&after={cursor}")).json()
        assert len(response["events"]) == 1 and response["events"][0]["role"] == "planner"
        assert response["hasMore"] is (index < 2)
        seen.append(response["events"][0]["cycle"])
        cursor = response["nextCursor"]
        GraphArtifacts(artifacts.path, artifacts.thread_id)
    assert seen == [0, 1, 2]
    filtered = api.client.get(endpoint(snapshot, "events?role=validator&cycle=2&limit=1")).json()
    assert filtered["events"][0]["cycle"] == 2 and filtered["hasMore"] is False


@pytest.mark.parametrize("query", ["role=other&cycle=0", "limit=101&cycle=0", "after=-1&cycle=0", "role=planner", "cycle=-1", "actionId=pod/name"])
def test_invalid_log_query_rejected(api, allocation, query):
    snapshot = seed_round(api, allocation)
    assert api.client.get(endpoint(snapshot, "action-logs?" + query)).status_code == 400
    assert api.client.get(endpoint(snapshot, "events?role=other")).status_code == 400


def test_started_completed_failed_targets_share_exact_identity():
    target = [{"mapNodeId": "amf", "scenario": None, "slice": None,
        "workloadRef": "pod:known", "podUid": "known", "shared": True}]
    events = []
    model = SimpleNamespace(model="test", complete=lambda **kw: {"response_id": "r", "calls": [
        {"id": "call", "name": "finish", "arguments": {}}]})
    role = RoleAgent("planner", model, targets=lambda metadata, args: target, audit=lambda **e: events.append(e))
    role.run("plan", {}, [StageTool("finish", "done", object_schema(), lambda: {}, terminal=True)])
    tools = [e for e in events if e["kind"] == "tool"]
    assert [e["status"] for e in tools] == ["started", "completed"]
    assert all(e["targetRefs"] == target for e in tools)
    assert all(e["call_id"] == tools[0]["call_id"] for e in tools)
    events.clear()
    def fail():
        raise RuntimeError("tool failed")
    with pytest.raises(RuntimeError, match="tool failed"):
        role.run("plan", {}, [StageTool("finish", "failed", object_schema(), fail, terminal=True)])
    tools = [e for e in events if e["kind"] == "tool"]
    assert [e["status"] for e in tools] == ["started", "failed"]
    assert all(e["targetRefs"] == target for e in tools)


def test_completed_only_tool_survives_missing_started_event(api, allocation, tmp_path):
    snapshot = seed_round(api, allocation)
    artifacts = graph(api, snapshot, tmp_path)
    artifacts.audit(kind="tool", role="validator", phase="postcheck", tool="verify", status="completed",
        cycle=1, call_id="complete-only")
    view = api.client.get(endpoint(snapshot, "observability")).json()
    action = next(a for a in view["actions"] if a["callId"] == "complete-only")
    assert action["role"] == "validator" and action["evidenceRef"] is None


def test_missing_pod_identity_never_becomes_running(api, allocation, tmp_path):
    snapshot = seed_round(api, allocation)
    artifacts = graph(api, snapshot, tmp_path)
    from backend.onprem.agents.action_observability import project_tool_evidence
    evidence = project_tool_evidence("get_nf_health", {"status": "available", "observed_at": 1000,
        "data": [{"nf_type": "upf", "phase": "Running", "ready": True}]}, snapshot)
    evidence.update(roundId=snapshot["roundId"], generation=7, cycle=0)
    artifacts.put("tool_observability", evidence)
    assert all(row["status"] == "unknown" for row in node_states(snapshot, artifacts.path, now=1000))


def test_redaction_bounds_and_private_capture_not_left_after_replacement(api, allocation, tmp_path):
    snapshot, artifacts, driver, reader, holder = setup_capture(api, allocation, tmp_path)
    driver.replace_on_close = True
    from backend.onprem.agents.contracts import AgentLoopBlocked
    with pytest.raises(AgentLoopBlocked, match="log_pod_changed"):
        reader.read("get_nf_log_excerpt", target="upf")
    assert not reader.log_evidence
    assert len(redact_log_lines("x" * 10000)[0]) == 4096
    assert len(redact_log_lines("\n".join(str(i) for i in range(500)))) == 100


def test_log_cursor_stable_across_additional_capture_and_round_generation_isolated(api, allocation, tmp_path):
    snapshot, artifacts, driver, reader, holder = setup_capture(api, allocation, tmp_path)
    driver.text = "first\nsecond"
    _, _, evidence = capture(holder, reader, "get_nf_log_excerpt", "first-call", {"target": "upf"})
    first = api.client.get(endpoint(snapshot, "action-logs?cycle=2&limit=1")).json()
    assert [r["text"] for r in first["lines"]] == ["first"]
    driver.text = "third"
    capture(holder, reader, "get_nf_log_excerpt", "second-call", {"target": "upf"})
    GraphArtifacts(artifacts.path, artifacts.thread_id)
    second = api.client.get(endpoint(snapshot, f"action-logs?cycle=2&after={first['nextCursor']}")).json()
    assert [r["text"] for r in second["lines"]] == ["second", "third"]
    from backend.onprem.agents.topology_observability import action_logs
    assert action_logs({**snapshot, "generation": 8}, graph_path=artifacts.path, call_id=evidence["callId"])["lines"] == []
    assert api.client.get("/api/onprem/scenario-rounds/other/action-logs?cycle=2").status_code == 404
