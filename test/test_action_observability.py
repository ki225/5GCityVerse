"""Historical action readback and bounded resource evidence, without a cluster."""
from copy import deepcopy
import json
import sqlite3
from types import SimpleNamespace

import pytest

from backend.onprem.agents.action_observability import action_evidence, action_summaries, project_tool_evidence, qer_readback
from backend.onprem.agents.observations import PlannerObservations, _ref
from backend.onprem.agents.persistence import GraphArtifacts
from backend.onprem.policy.group_qer_provider import OnpremGroupQerProvider
from test.test_langgraph_agents import build_loop


def setup_evidence(tmp_path, *, partial=False):
    loop, lab, _ = build_loop(tmp_path, counts={"concert": 4})
    snapshot = lab.read()
    for i, row in enumerate(snapshot["perUe"]):
        row.update(scenario="concert", smContextRef=f"context-{i}", pfcpSeid=str(i + 1),
                   sessionId=f"session-{i}", upf="upf-embb", sst=1, sd="000001", ueIp=f"10.0.0.{i+1}")
        lab.sessions[row["supi"]].update({k: row[k] for k in ("smContextRef", "pfcpSeid", "sessionId", "sst", "sd")})
    treatment = [r["supi"] for r in snapshot["perUe"][:2]]
    holdout = [r["supi"] for r in snapshot["perUe"][2:]]
    baseline = deepcopy(lab.sessions)
    selected = {"id": "concert:p", "eventId": "concert", "profileId": "p", "treatmentSupis": treatment, "holdoutSupis": holdout}
    receipt = {"id": "group-qer-example", "roundId": snapshot["roundId"], "eventId": "concert", "profileId": "p",
               "treatmentSupis": sorted(treatment), "holdoutSupis": sorted(holdout), "state": "installed", "installed": True}
    installed = {"selected": selected, "receipt": receipt, "qer_before": baseline}
    record = {**receipt, "fence": {k: snapshot.get(k) for k in ("roundId", "generation", "sequence", "policyRevision", "fleetLease", "perUe")},
              "profileRates": {"ul": 2000, "dl": 2000}, "state": "restored"}
    journal = tmp_path / "qer.db"
    with sqlite3.connect(journal) as db:
        db.execute("CREATE TABLE group_qer_actions(id TEXT PRIMARY KEY,round_id TEXT,record TEXT)")
        db.execute("INSERT INTO group_qer_actions VALUES(?,?,?)", (receipt["id"], snapshot["roundId"], json.dumps(record)))
    db.close()
    provider = SimpleNamespace(_journal_path=journal, clock=lambda: 1000)
    after = deepcopy(baseline)
    for s in treatment[:1] if partial else treatment:
        after[s]["qers"][0]["mbrKbps"] = {"ul": 2000, "dl": 2000}
    proof = {"source": "native-upf-qer", "observedAt": 1000, "sessions": list(after.values())}
    OnpremGroupQerProvider._record_native(provider, snapshot, proof, action_id=receipt["id"], phase="installed")
    return snapshot, installed, provider, proof


def test_saved_installed_rates_survive_restore_and_get_is_read_only(tmp_path):
    snapshot, installed, provider, proof = setup_evidence(tmp_path)
    restored = deepcopy(proof)
    restored["sessions"] = list(installed["qer_before"].values())
    OnpremGroupQerProvider._record_native(provider, snapshot, restored, action_id=installed["receipt"]["id"], phase="restored")
    before = provider._journal_path.read_bytes()
    result = qer_readback(snapshot, installed, snapshot, journal_path=provider._journal_path)
    assert result["status"] == "observed" and result["consistency"] == "consistent"
    assert result["requested"]["uplinkKbps"] == 2000
    assert result["before"]["uplinkKbps"] == {"min": 1000, "max": 1000}
    assert result["readback"]["uplinkKbps"] == {"min": 2000, "max": 2000}
    assert result["receiptId"] == 1 and result["historical"] is True
    assert provider._journal_path.read_bytes() == before
    provider._journal_path.rename(tmp_path / "closed.db")  # Windows handle leak check.


def test_phase_installed_is_not_a_complete_installation(tmp_path):
    snapshot, installed, provider, _ = setup_evidence(tmp_path, partial=True)
    result = qer_readback(snapshot, installed, snapshot, journal_path=provider._journal_path)
    assert result["status"] == "partial" and result["consistency"] == "mismatch"
    assert result["readback"]["uplinkKbps"] == {"min": 1000, "max": 2000}


@pytest.mark.parametrize("change", ["round", "generation", "action", "cohort", "sequence", "revision", "epoch", "session", "holdout"])
def test_foreign_fence_identity_and_changed_holdout_cannot_claim_consistency(tmp_path, change):
    snapshot, installed, provider, _ = setup_evidence(tmp_path)
    with sqlite3.connect(provider._journal_path) as db:
        saved = json.loads(db.execute("SELECT receipt FROM native_qer_receipts").fetchone()[0])
        if change == "round": saved["roundId"] = "another-round"
        elif change == "generation": saved["generation"] += 1
        elif change == "action": saved["actionId"] = "another-action"
        elif change == "cohort": saved["cohortSha256"] = "wrong"
        elif change == "sequence": saved["sequence"] += 1
        elif change == "revision": saved["policyRevision"] += 1
        elif change == "epoch": saved["proof"]["sessions"][0]["upfEpoch"] = "new-epoch"
        elif change == "session": saved["proof"]["sessions"][0]["sessionId"] = "foreign-session"
        elif change == "holdout": saved["proof"]["sessions"][-1]["qers"][0]["mbrKbps"]["ul"] = 3000
        db.execute("UPDATE native_qer_receipts SET receipt=?", (json.dumps(saved),))
    db.close()
    result = qer_readback(snapshot, installed, snapshot, journal_path=provider._journal_path)
    assert result["consistency"] != "consistent"


def test_missing_storage_never_created(tmp_path):
    snapshot, installed, _, _ = setup_evidence(tmp_path)
    absent = tmp_path / "missing.db"
    assert qer_readback(snapshot, installed, snapshot, journal_path=absent)["status"] == "missing"
    assert action_evidence(snapshot, graph_path=absent, cycle=0)["resources"] == []
    assert action_summaries(snapshot, graph_path=absent) == []
    assert not absent.exists()


class ResourceDriver:
    namespace = "test"
    def __init__(self):
        self.calls = []
        self.uid = "pod-uid-1"
        self.metric_uid = self.uid
    def kubectl(self, *args):
        self.calls.append(args)
        if args[1] == "--raw":
            return {"items": [{"metadata": {"name": "upf-embb", "uid": self.metric_uid},
                "timestamp": "1970-01-01T00:16:40Z", "window": "30s", "containers": [
                    {"name": "upf", "usage": {"cpu": "250m", "memory": "32Mi"}}]}]}
        assert args[1] == "pods"
        return {"items": [{"metadata": {"name": "upf-embb", "uid": self.uid, "labels": {"app.kubernetes.io/name": "upf"}},
            "spec": {"containers": [{"name": "upf", "resources": {"requests": {"cpu": "100m"}, "limits": {"memory": "64Mi"}}}]},
            "status": {"phase": "Running", "containerStatuses": [{"name": "upf", "ready": True, "restartCount": 0}]}}]}


def test_existing_resource_readers_preserve_units_and_reject_reused_pod_name():
    driver = ResourceDriver()
    snapshot = {"roundId": "r", "generation": 1, "sequence": 1, "observedAt": 1000,
                "perUe": [{"slice": "embb", "upf": "upf-embb", "upfEpoch": "epoch-1"}]}
    service = PlannerObservations(lambda: snapshot, driver=driver, clock=lambda: 1000)
    resources = service.read("get_nf_resource_usage")
    evidence = project_tool_evidence("get_nf_resource_usage", resources, snapshot)
    metric = evidence["metrics"][0]
    assert metric["status"] == "observed" and metric["podUid"] == driver.uid
    assert metric["containers"][0]["cpuCores"] == .25
    assert metric["containers"][0]["memoryBytes"] == 32 * 1024**2
    assert evidence["bindings"][0]["status"] == "unknown"  # An UPF name is not a Pod UID fence.
    stale = project_tool_evidence("get_nf_resource_usage", {**resources, "status": "stale"}, snapshot)
    assert stale["metrics"][0]["status"] == "stale" and stale["metrics"][0]["containers"][0]["cpuCores"] is None
    driver.uid = "replacement-uid"
    service.cache.pop("pods")
    assert service.read("get_nf_resource_usage")["data"] == []


def test_unverified_uid_and_unavailable_metrics_are_missing_in_display():
    snapshot = {"perUe": []}
    result = {"status": "partial", "observed_at": 1000, "data": [
        {"workload_ref": "pod:opaque", "pod_uid": "new-uid", "observed_at": 1000, "identity_status": "unverified",
         "containers": [{"name": "upf", "cpu_cores": 0, "memory_bytes": 0}]}]}
    evidence = project_tool_evidence("get_nf_resource_usage", result, snapshot)
    assert evidence["metrics"][0]["status"] == "missing"
    assert evidence["metrics"][0]["containers"][0]["cpuCores"] is None
    unavailable = project_tool_evidence("get_nf_resource_usage", {"status": "unavailable", "data": None}, snapshot)
    assert unavailable["metrics"] == [] and unavailable["status"] == "unavailable"


def test_bounded_log_categories_never_copy_free_text_or_unknown_fields():
    result = {"status": "available", "observed_at": 1000, "data": {"workload_ref": "pod:opaque",
        "categories": {"error": 2, "api_key=secret": 100}, "raw": "private secret text"}}
    evidence = project_tool_evidence("get_nf_log_excerpt", result, {"perUe": []})
    assert evidence["diagnostics"] == [{"workloadRef": "pod:opaque", "rawTextIncluded": False, "categories": {"error": 2}}]
    assert "secret" not in json.dumps(evidence)


def test_real_graph_tool_artifacts_call_scoping_and_restart_without_extra_model_call(tmp_path):
    loop, _, models = build_loop(tmp_path, query=True)
    original = models["planner"].complete
    def complete(**kwargs):
        response = original(**kwargs)
        if len(kwargs["messages"]) == 1:
            response["calls"][0].update(name="get_nf_resource_usage", arguments={"target": None, "slice_id": None, "window_seconds": None, "limit": None})
        return response
    models["planner"].complete = complete
    loop.run(round_id="round-graph", generation=4)
    events = loop.artifacts.events()
    tool = next(e for e in events if e.get("tool") == "get_nf_resource_usage" and e["status"] == "completed")
    assert tool["display_ref"].startswith("tool_observability:")
    snapshot = {"roundId": "round-graph", "generation": 4}
    details = action_evidence(snapshot, graph_path=loop.artifacts_path, cycle=0, call_id=tool["call_id"])
    assert len(details["toolEvidence"]) == 1 and details["toolEvidence"][0]["callId"] == tool["call_id"]
    assert details["resources"][0]["status"] == "not_configured"
    summaries = action_summaries(snapshot, graph_path=loop.artifacts_path)
    assert any(s["callId"] == tool["call_id"] for s in summaries)
    previous_calls = sum(len(m.calls) for m in models.values())
    loop.run(round_id="round-graph", generation=4)
    assert sum(len(m.calls) for m in models.values()) == previous_calls
    assert action_evidence(snapshot, graph_path=loop.artifacts_path, action_id="foreign", cycle=0)["toolEvidence"] == []
    assert action_evidence(snapshot, graph_path=loop.artifacts_path, call_id="unknown")["qer"]["reason"] == "call_not_found"
    assert action_evidence(snapshot, graph_path=loop.artifacts_path, call_id=tool["call_id"], cycle=9)["qer"]["reason"] == "call_not_found"


class BindingDriver(ResourceDriver):
    def __init__(self):
        super().__init__()
        self.replace_on_close = False
        self.epoch = "epoch-1"
    def pod(self):
        return {"metadata": {"name": "upf-embb-pod", "namespace": self.namespace, "uid": self.uid,
                    "labels": {"app.kubernetes.io/name": "upf-embb", "cityverse.io/role": "upf"}},
            "spec": {"containers": [{"name": "upf-embb", "resources": {"requests": {"cpu": "100m"}}}]},
            "status": {"phase": "Running", "containerStatuses": [{"name": "upf-embb", "ready": True,
                "restartCount": 0, "containerID": "containerd://one", "imageID": "upf@sha256:" + "a"*64,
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
        if args[1] == "--raw" and "/pods/upf-embb-pod:9081/proxy/v1/upf-state" in args[2]:
            return {"schemaVersion": "cityverse.upf/v1", "source": "gtp5g-netlink", "available": True,
                "upf": "upf-embb", "epoch": self.epoch, "observedAt": 1000, "errors": []}
        raise AssertionError("Unexpected observation read")


def test_actual_tool_producer_resolves_epoch_to_pod_then_artifact_reader_preserves_binding(tmp_path):
    loop, lab, models = build_loop(tmp_path, query=True)
    for row in lab.rows:
        row["upf"] = "upf-embb"
    driver = BindingDriver()
    loop.observations = PlannerObservations(lambda: loop.current, driver=driver, clock=lambda: 1000)
    complete = models["planner"].complete
    def inventory(**kwargs):
        response = complete(**kwargs)
        if len(kwargs["messages"]) == 1:
            response["calls"][0].update(name="get_nf_inventory", arguments={"target": None, "slice_id": "embb", "window_seconds": None, "limit": None})
        return response
    models["planner"].complete = inventory
    loop.run(round_id="round-graph", generation=4)
    # The graph snapshot has no fabricated upfPodUid producer fields.
    assert all("upfPodUid" not in row for row in lab.rows)
    details = action_evidence({"roundId": "round-graph", "generation": 4}, graph_path=loop.artifacts_path, cycle=0)
    bound = next(r for r in details["resources"] if r["tool"] == "get_nf_inventory")["bindings"][0]
    assert bound["status"] == "bound" and bound["slice"] == "embb"
    assert bound["upf"] == "upf-embb" and bound["upfEpoch"] == "epoch-1"
    assert bound["podUid"] == driver.uid and bound["workloadRef"] == _ref("pod", driver.uid)


@pytest.mark.parametrize("problem", ["shared", "foreign_uid", "foreign_epoch"])
def test_binding_producer_keeps_shared_or_changed_incarnation_unknown(problem):
    driver = BindingDriver()
    snapshot = {"roundId": "r", "generation": 1, "sequence": 1, "observedAt": 1000,
        "perUe": [{"slice": "embb", "upf": "upf-embb", "upfEpoch": "epoch-1"}]}
    if problem == "shared":
        snapshot["perUe"].append({"slice": "urllc", "upf": "upf-embb", "upfEpoch": "epoch-1"})
    elif problem == "foreign_uid":
        driver.replace_on_close = True
    else:
        driver.epoch = "foreign-epoch"
    service = PlannerObservations(lambda: snapshot, driver=driver, clock=lambda: 1000)
    raw = service.read("get_nf_inventory")
    projected = project_tool_evidence("get_nf_inventory", raw, snapshot)
    assert projected["bindings"] and all(b["status"] == "unknown" for b in projected["bindings"])


def test_writer_and_readers_close_even_when_connection_references_are_retained(tmp_path, monkeypatch):
    connect = sqlite3.connect
    retained = []
    def hold_connection(*args, **kwargs):
        db = connect(*args, **kwargs)
        retained.append(db)
        return db
    monkeypatch.setattr(sqlite3, "connect", hold_connection)
    snapshot, installed, provider, _ = setup_evidence(tmp_path)
    assert qer_readback(snapshot, installed, snapshot, journal_path=provider._journal_path)["consistency"] == "consistent"
    for db in retained:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            db.execute("SELECT 1")
    provider._journal_path.rename(tmp_path / "closed-with-live-references.db")


def test_metrics_without_uid_need_creation_interval_fence_and_owner_desired_is_observed():
    driver = ResourceDriver()
    driver.metric_uid = None
    original = driver.kubectl
    def resources(*args):
        if args[1] == "replicasets":
            return {"items": [{"metadata": {"name": "owner", "uid": "owner-uid"}, "spec": {"replicas": 2}, "status": {"readyReplicas": 1}}]}
        value = original(*args)
        if args[1] == "pods":
            pod = value["items"][0]
            pod["metadata"].update(creationTimestamp="1970-01-01T00:01:00Z", ownerReferences=[{"name": "owner", "uid": "owner-uid", "kind": "ReplicaSet", "controller": True}])
        return value
    driver.kubectl = resources
    snapshot = {"roundId": "r", "generation": 1, "sequence": 1, "observedAt": 1000, "perUe": []}
    observations = PlannerObservations(lambda: snapshot, driver=driver, clock=lambda: 1000)
    usage = project_tool_evidence("get_nf_resource_usage", observations.read("get_nf_resource_usage"), snapshot)
    assert usage["metrics"][0]["identityStatus"] == "creation_time_fenced"
    assert usage["metrics"][0]["containers"][0]["cpuCores"] == .25
    inventory = project_tool_evidence("get_nf_inventory", observations.read("get_nf_inventory"), snapshot)
    assert inventory["workloads"][0]["desiredPods"] == 2
    assert inventory["workloads"][0]["ownerReadyPods"] == 1
    assert inventory["workloads"][0]["replicaScope"] == "controller"
