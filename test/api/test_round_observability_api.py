"""Real ASGI/stores; evidence is seeded without starting a native controller."""
from copy import deepcopy
import json
from types import SimpleNamespace
import sqlite3

import pytest

from backend.onprem.agents.persistence import GraphArtifacts
from backend.onprem.scenarios.observability import measurement_samples


def seed_round(api, allocation):
    response = api.client.post("/api/onprem/scenario-rounds", json=allocation)
    assert response.status_code == 202
    # Seed execution evidence onto the real internal envelope, not the public
    # DTO, which intentionally excludes newly frozen private contracts.
    snapshot = api.context.round_ledger.current()
    snapshot.update(generation=7, stage="measuring_result", observedAt="2026-10-18T00:00:20+00:00")
    snapshot["perUe"] = [{"supi": "ue-a", "scenario": "concert", "slice": "embb",
        "roundId": snapshot["roundId"], "generation": 7, "sessionId": "session-a", "podUid": "pod-a", "upf": "upf-a"}]
    snapshot["actions"] = []
    for index in range(3):
        reports = [{"direction": direction, "binding": deepcopy(snapshot["perUe"][0]),
            "startedAt": 1792281600 + index * 10, "finishedAt": 1792281605 + index * 10,
            "receivedMbps": index + 1, "offeredTargetMbps": 5, "packets": 100 + index * 100,
            "lostPackets": index + 1, "source": "receiver"} for direction in ("ul", "dl")]
        snapshot["actions"].append({"id": f"window-{index}", "kind": "traffic_window",
            "stage": "measuring_baseline" if index == 0 else "measuring_result",
            "accepted": True, "installed": True, "effectVerified": True, "reports": reports})
    persist(api, snapshot)
    return snapshot


def persist(api, snapshot):
    with api.context.round_ledger.connection() as db:
        db.execute("UPDATE rounds SET snapshot=? WHERE round_id=?", (json.dumps(snapshot), snapshot["roundId"]))


def graph(api, snapshot, tmp_path):
    journal = tmp_path / "policy.db"
    path = journal.with_name(journal.stem + ".graph-evidence.db")
    runtime = SimpleNamespace(journal_path=journal, status=lambda: {})
    api.coordinator.adaptive_runtime = runtime
    return GraphArtifacts(path, f"{snapshot['roundId']}:{snapshot['generation']}")


def endpoint(snapshot, suffix):
    return f"/api/onprem/scenario-rounds/{snapshot['roundId']}/{suffix}"


def test_empty_and_unknown_round_do_not_create_evidence(api, allocation, tmp_path):
    snapshot = api.client.post("/api/onprem/scenario-rounds", json=allocation).json()
    api.coordinator.adaptive_runtime = SimpleNamespace(journal_path=tmp_path / "missing.db", status=lambda: {})
    for suffix, field in (("events", "events"), ("measurements", "samples")):
        response = api.client.get(endpoint(snapshot, suffix))
        assert response.status_code == 200
        assert response.json()[field] == []
        assert response.json()["nextCursor"] == 0
    response = api.client.get(endpoint(snapshot, "observability"))
    assert response.status_code == 200
    assert response.json()["agent"] is None
    assert response.json()["capabilities"]["podScaling"] is False
    assert not (tmp_path / "missing.graph-evidence.db").exists()
    for suffix in ("events", "measurements", "observability"):
        assert api.client.get(f"/api/onprem/scenario-rounds/other/{suffix}").status_code == 404


@pytest.mark.parametrize("query", ["after=-1", "after=nan", "after=1.2", "after=", "after=9223372036854775808", "limit=0", "limit=201", "limit=1.5"])
def test_invalid_pagination_is_400(api, allocation, query):
    snapshot = seed_round(api, allocation)
    for suffix in ("events", "measurements"):
        assert api.client.get(endpoint(snapshot, suffix) + "?" + query).status_code == 400
    assert api.client.get(endpoint(snapshot, "measurements") + "?scenario=invalid").status_code == 400


def test_multiple_windows_paginate_and_preserve_timestamps(api, allocation):
    snapshot = seed_round(api, allocation)
    first = api.client.get(endpoint(snapshot, "measurements") + "?limit=1&scenario=concert").json()
    assert len(first["samples"]) == 1 and first["hasMore"] is True
    second = api.client.get(endpoint(snapshot, "measurements") + f"?after={first['nextCursor']}&limit=2").json()
    assert [s["id"] for s in first["samples"] + second["samples"]] == [f"window-{i}:concert" for i in range(3)]
    assert second["hasMore"] is False
    before = first["samples"][0]
    assert before["observedAt"] != snapshot["observedAt"]
    assert before["receivedUplinkMbps"] == 1
    assert before["rttP95Ms"] is None and before["rttMs"] is None
    assert before["packets"] == 200 and before["lostPackets"] == 2 and before["lossPercent"] == 1
    assert len({s["comparisonFingerprint"] for s in first["samples"] + second["samples"]}) == 1
    assert api.client.get(endpoint(snapshot, "measurements") + "?scenario=medical").json()["samples"] == []


def test_missing_packet_denominator_partial_and_foreign_binding(api, allocation):
    snapshot = seed_round(api, allocation)
    snapshot["actions"][0]["reports"][0].pop("packets")
    snapshot["actions"][1]["reports"].pop()
    snapshot["actions"][2]["reports"][0]["binding"]["generation"] = 99
    persist(api, snapshot)
    samples = api.client.get(endpoint(snapshot, "measurements")).json()["samples"]
    assert samples[0]["lossPercent"] is None and samples[0]["packets"] is None
    assert samples[1]["quality"] == "missing" and samples[1]["receivedUplinkMbps"] is None
    assert all(samples[1][key] is None for key in ("packets", "lostPackets", "lossPercent"))
    assert samples[2]["quality"] == "missing" and samples[2]["comparisonFingerprint"] is None
    assert all(samples[2][key] is None for key in ("packets", "lostPackets", "lossPercent"))


def test_events_restart_isolation_gap_and_no_reads_mutate(api, allocation, tmp_path, monkeypatch):
    snapshot = seed_round(api, allocation)
    artifacts = graph(api, snapshot, tmp_path)
    artifacts.audit(role="planner", phase="plan", status="running", cycle=0, tool=None)
    other = GraphArtifacts(artifacts.path, f"{snapshot['roundId']}:8")
    other.audit(role="executor", phase="apply", status="running", cycle=0, tool="foreign")
    artifacts.audit(role="validator", phase="postcheck", status="completed", cycle=1, tool="verify_effect")
    evidence_bytes, ledger_bytes = artifacts.path.read_bytes(), api.context.round_ledger.path.read_bytes()
    monkeypatch.setattr(api.coordinator, "snapshot", lambda: pytest.fail("GET must not refresh native state"))
    monkeypatch.setattr(api.context, "runtime_policy_clear", lambda: pytest.fail("GET must not run policy checks"))
    first = api.client.get(endpoint(snapshot, "events") + "?limit=1").json()
    assert first["hasMore"] is True and first["gap"] is False
    # New store/application service can resume from the same durable cursor.
    GraphArtifacts(artifacts.path, artifacts.thread_id)
    second = api.client.get(endpoint(snapshot, "events") + f"?after={first['nextCursor']}").json()
    assert len(second["events"]) == 1 and second["events"][0]["tool"] == "verify_effect"
    assert second["events"][0]["cycle"] == 1
    observed = api.client.get(endpoint(snapshot, "observability")).json()
    assert observed["agent"]["role"] == "validator"
    assert artifacts.path.read_bytes() == evidence_bytes
    assert api.context.round_ledger.path.read_bytes() == ledger_bytes
    with artifacts.db() as db:
        first_cursor = first["nextCursor"]
        db.execute("DELETE FROM graph_events WHERE thread_id=? AND ordinal<=?", (artifacts.thread_id, first_cursor))
        db.execute("INSERT INTO graph_event_retention(thread_id,pruned_through) VALUES(?,?) "
                   "ON CONFLICT(thread_id) DO UPDATE SET pruned_through=excluded.pruned_through", (artifacts.thread_id, first_cursor))
    assert api.client.get(endpoint(snapshot, "events")).json()["gap"] is True


def test_decision_refs_hold_and_validator_outcome_are_preserved(api, allocation, tmp_path):
    snapshot = seed_round(api, allocation)
    artifacts = graph(api, snapshot, tmp_path)
    for cycle in range(2):
        before = {**snapshot, "actions": snapshot["actions"][:cycle + 1]}
        after = {**snapshot, "actions": snapshot["actions"][:cycle + 2]}
        plan = artifacts.put("plan", {"action": "hold", "reason": "Receiver evidence remains unchanged", "group_id": None})
        artifacts.outcome(cycle, {"cycle": cycle, "action": "hold", "planRef": plan,
            "beforeRef": artifacts.put("observation", before), "afterRef": artifacts.put("observation", after),
            "outcome": "no_op", "improvementPercent": None})
    result = api.client.get(endpoint(snapshot, "observability")).json()
    assert [d["cycle"] for d in result["decisions"]] == [0, 1]
    assert all(d["action"] == "hold" and d["outcome"] == "no_op" for d in result["decisions"])
    assert result["decisions"][0]["beforeSampleIds"] == ["window-0:concert"]
    assert result["decisions"][0]["afterSampleIds"] == ["window-1:concert"]
    assert result["changes"] == []
    assert result["performance"]["status"] == "unavailable"
    assert result["performance"]["qosEffectClaimed"] is False


def test_aggregate_hides_individual_shards_and_offered_changes_break_fingerprint(api, allocation):
    snapshot = seed_round(api, allocation)
    snapshot["actions"][0]["shardCount"] = 2
    snapshot["actions"].append({"id": "aggregate", "kind": "traffic_aggregate", "accepted": True,
        "stage": "measuring_result", "shardActionIds": ["window-0"]})
    snapshot["actions"][1]["reports"][0]["offeredTargetMbps"] = 6
    samples = measurement_samples(snapshot)
    assert "window-0:concert" not in {s["id"] for s in samples}
    assert "aggregate:concert" in {s["id"] for s in samples}
    assert samples[0]["comparisonFingerprint"] != samples[1]["comparisonFingerprint"]


def test_companion_refs_do_not_require_changing_authoritative_outcome(api, allocation, tmp_path):
    snapshot = seed_round(api, allocation)
    artifacts = graph(api, snapshot, tmp_path)
    plan = artifacts.put("plan", {"action": "hold", "reason": "Keep the current policy"})
    before = artifacts.put("observation", snapshot)
    artifacts.outcome(0, {"iteration": 0, "outcome": "no_op", "improvementPercent": None, "responseId": "legacy"})
    artifacts.put("cycle_observability", {"cycle": 0, "action": "hold", "planRef": plan,
        "beforeRef": before, "afterRef": before, "outcome": "no_op"})
    result = api.client.get(endpoint(snapshot, "observability")).json()
    assert result["decisions"][0]["reason"] == "Keep the current policy"
    assert artifacts.outcomes()[0] == {"iteration": 0, "outcome": "no_op", "improvementPercent": None, "responseId": "legacy"}
    artifacts.audit(kind="decision", role="planner", phase="plan", status="proposed", cycle=1,
                    action="hold", plan_ref=plan, before_ref=before)
    result = api.client.get(endpoint(snapshot, "observability")).json()
    assert result["decisions"][-1]["outcome"] == "proposed"
    assert result["decisions"][-1]["beforeSampleIds"] == ["window-2:concert"]
    api.coordinator.adaptive_runtime.status = lambda: {"roundId": snapshot["roundId"], "generation": 7,
        "role": "validator", "phase": "precheck", "status": "running", "call_id": "call-123", "started_at": 1792281600}
    result = api.client.get(endpoint(snapshot, "observability")).json()
    assert result["agent"]["callId"] == "call-123"
    assert result["agent"]["startedAt"].startswith("2026-")


def test_monitoring_an_active_policy_does_not_claim_a_new_write(api, allocation, tmp_path):
    snapshot = seed_round(api, allocation)
    artifacts = graph(api, snapshot, tmp_path)
    before = artifacts.put("observation", snapshot)
    installed = artifacts.put("action", {"receipt": {"id": "policy-1", "installed": True},
        "selected": {"profileId": "profile-a", "eventId": "concert"}})
    for cycle, action in ((0, "apply"), (1, "hold")):
        plan = artifacts.put("plan", {"action": action, "reason": "Observe verified evidence"})
        artifacts.outcome(cycle, {"iteration": cycle, "outcome": "no_effect", "improvementPercent": 0})
        artifacts.put("cycle_observability", {"cycle": cycle, "planRef": plan, "beforeRef": before,
            "afterRef": before, "actionRef": installed})
    result = api.client.get(endpoint(snapshot, "observability")).json()
    assert len(result["decisions"]) == 2
    assert len(result["changes"]) == 1
    assert result["changes"][0]["installed"] is True
    assert result["changes"][0]["effectVerified"] is False
    assert result["changes"][0]["podChange"] == "unknown"


def test_real_native_observation_refs_exist_and_companion_latest_wins(tmp_path):
    from backend.onprem.agents.native_observation import native_observation
    from backend.onprem.scenarios.observability import graph_views
    from test.subsystems.onprem.test_onprem_native_adaptive_bridge import native_snapshot

    native = native_snapshot()
    native["actions"][0]["reports"] = [{"binding": deepcopy(owner), "direction": direction,
        "receivedMbps": .08, "offeredTargetMbps": .1, "packets": 100, "lostPackets": 0,
        "startedAt": 1792281600, "finishedAt": 1792281610}
        for owner in native["perUe"] for direction in ("ul", "dl")]
    observed = native_observation(native)
    assert observed["perUe"][0]["eventId"] == observed["perUe"][0]["scenario"]
    assert observed["actions"] == native["actions"]
    artifacts = GraphArtifacts(tmp_path / "native-evidence.db", "round-1:7")
    observation_ref = artifacts.put("observation", observed)
    artifacts.outcome(0, {"iteration": 0, "outcome": "no_op", "improvementPercent": None})
    for reason in ("old plan", "latest plan"):
        plan = artifacts.put("plan", {"action": "hold", "reason": reason})
        artifacts.put("cycle_observability", {"cycle": 0, "planRef": plan,
            "beforeRef": observation_ref, "afterRef": observation_ref})
    decisions, _ = graph_views(artifacts.path, native)
    assert decisions[0]["reason"] == "latest plan"
    exposed_ids = {sample["id"] for sample in measurement_samples(native)}
    assert len(exposed_ids) == 5
    assert set(decisions[0]["beforeSampleIds"]) == set(decisions[0]["afterSampleIds"]) == exposed_ids

    # The real adapter accepts this legacy shape, but the display cannot invent
    # receiver-window IDs when no raw receiver reports were persisted.
    native["actions"][0].pop("reports")
    no_reports = native_observation(native)
    ref = artifacts.put("observation", no_reports)
    artifacts.outcome(1, {"iteration": 1, "outcome": "no_op", "improvementPercent": None})
    artifacts.put("cycle_observability", {"cycle": 1, "planRef": plan, "beforeRef": ref, "afterRef": ref})
    decisions, _ = graph_views(artifacts.path, native)
    assert measurement_samples(no_reports) == []
    assert decisions[-1]["beforeSampleIds"] == decisions[-1]["afterSampleIds"] == []


@pytest.mark.parametrize("invalid", [False, "partial", "reversed"])
def test_effective_receiver_interval_overrides_wrapper_conservatively(api, allocation, invalid):
    snapshot = seed_round(api, allocation)
    window = snapshot["actions"][0]
    for report in window["reports"]:
        report.update(effectiveStartedAt=1792281601, effectiveFinishedAt=1792281604)
    if invalid == "partial":
        window["reports"][0].pop("effectiveFinishedAt")
    elif invalid == "reversed":
        window["reports"][0]["effectiveStartedAt"] = 1792281609
    sample = measurement_samples(snapshot)[0]
    if invalid:
        assert sample["quality"] == "missing"
        assert sample["comparisonFingerprint"] is None and sample["lossPercent"] is None
        assert sample["startedAt"] is None and sample["finishedAt"] is None
    else:
        assert sample["quality"] == "observed"
        assert sample["startedAt"].endswith("00:00:01+00:00")
        assert sample["finishedAt"] == sample["observedAt"]
        assert sample["finishedAt"].endswith("00:00:04+00:00")
    window["shardCount"] = 2
    snapshot["actions"].append({"id": "effective-aggregate", "kind": "traffic_aggregate", "accepted": True,
        "stage": "measuring_result", "shardActionIds": [window["id"]],
        "effectiveStartedAt": 1792281602, "effectiveFinishedAt": 1792281603})
    aggregate = measurement_samples(snapshot)[-1]
    assert aggregate["startedAt"].endswith("00:00:02+00:00")
    assert aggregate["finishedAt"].endswith("00:00:03+00:00")
    if invalid:
        assert aggregate["quality"] == "missing"


def test_every_new_read_connection_closes_before_return_and_windows_rename(api, allocation, tmp_path, monkeypatch):
    snapshot = seed_round(api, allocation)
    artifacts = graph(api, snapshot, tmp_path)
    artifacts.audit(role="planner", phase="plan", status="running", cycle=0)
    real_connect = sqlite3.connect
    connections = []

    class TrackedConnection(sqlite3.Connection):
        closed = False
        def close(self):
            self.closed = True
            return super().close()

    def connect(*args, **kwargs):
        kwargs["factory"] = TrackedConnection
        db = real_connect(*args, **kwargs)
        connections.append(db)
        return db

    monkeypatch.setattr(sqlite3, "connect", connect)
    for suffix in ("observability", "events", "measurements"):
        assert api.client.get(endpoint(snapshot, suffix)).status_code == 200
        assert connections and all(db.closed for db in connections)
    # No gc.collect(): Windows must permit immediate file operations when GET
    # returns, even while references to every connection are deliberately held.
    for path in (api.context.round_ledger.path, artifacts.path):
        renamed = path.with_suffix(".closed-check")
        path.rename(renamed)
        renamed.rename(path)


def test_true_qer_receipt_before_after_hold_and_verified_restore(api, allocation, tmp_path):
    from backend.onprem.policy.group_qer import GroupQerAdapter

    snapshot = seed_round(api, allocation)
    artifacts = graph(api, snapshot, tmp_path)
    before_ref = artifacts.put("observation", snapshot)
    native_before = {"ue-a": {**snapshot["perUe"][0], "pfcpSeid": "7",
        "qers": [{"id": 1, "pdrIds": [1, 2], "mbrKbps": {"ul": 100, "dl": 200}},
                 {"id": 2, "pdrIds": [3], "mbrKbps": {"ul": 0, "dl": 0}}]}}
    # Use the production view function. profileRates is deliberately private
    # and absent from the receipt, so an installed profile cannot invent kbps.
    receipt = GroupQerAdapter.view({"id": "group-qer-real", "roundId": snapshot["roundId"],
        "eventId": "concert", "profileId": "profile-a", "treatmentSupis": ["ue-a"],
        "holdoutSupis": [], "state": "installed", "attempts": [], "profileRates": {"ul": 500, "dl": 500}})
    assert "profileRates" not in receipt
    action_ref = artifacts.put("action", {"receipt": receipt, "qer_before": native_before,
        "selected": {"profileId": "profile-a", "eventId": "concert", "treatmentSupis": ["ue-a"], "holdoutSupis": []}})
    for cycle, action in ((0, "apply"), (1, "hold")):
        plan_ref = artifacts.put("plan", {"action": action, "reason": "Use the independently verified QER state"})
        artifacts.outcome(cycle, {"iteration": cycle, "outcome": "effect_verified", "improvementPercent": 5})
        artifacts.put("cycle_observability", {"cycle": cycle, "planRef": plan_ref, "actionRef": action_ref,
            "beforeRef": before_ref, "afterRef": before_ref})
    result = api.client.get(endpoint(snapshot, "observability")).json()
    assert len(result["changes"]) == 1  # Holding the same active policy is not another write.
    change = result["changes"][0]
    assert change["before"] == {"profileId": None, "uplinkKbps": {"min": 100, "max": 100},
        "downlinkKbps": {"min": 200, "max": 200}, "ueCount": 1, "source": "native-qer-before", "state": "observed"}
    assert change["after"] == {"profileId": "profile-a", "uplinkKbps": None, "downlinkKbps": None,
        "ueCount": 1, "source": "installed-policy-receipt", "state": "installed"}
    assert change["state"] == "installed" and change["restorationVerified"] is None
    assert change["decisionId"] == result["decisions"][0]["id"]
    assert change["afterSampleIds"] == result["decisions"][0]["afterSampleIds"]
    snapshot["actions"].append({"id": "cleanup", "kind": "adaptive_qer_cleanup", "cleanupVerified": True,
        "reconciliationRequired": False, "policyActionIds": [receipt["id"]], "finishedAt": "2026-10-18T00:01:00+00:00"})
    persist(api, snapshot)
    restored = api.client.get(endpoint(snapshot, "observability")).json()["changes"][0]
    assert restored["state"] == "restored" and restored["restorationVerified"] is True
    assert restored["restoredAt"] == "2026-10-18T00:01:00+00:00"
    assert restored["after"] == change["after"]  # Historical installation stays historical.
    assert restored["podChange"] == "unknown"


def test_planned_or_uninstalled_profile_never_becomes_an_after_observation(api, allocation, tmp_path):
    snapshot = seed_round(api, allocation)
    artifacts = graph(api, snapshot, tmp_path)
    before = artifacts.put("observation", snapshot)
    plan = artifacts.put("plan", {"action": "apply", "reason": "Try a commissioned profile"})
    installed = artifacts.put("action", {"receipt": {"id": "not-installed", "roundId": snapshot["roundId"],
        "eventId": "concert", "state": "restored", "installed": False, "profileId": "profile-a", "treatmentSupis": ["ue-a"]},
        "selected": {"profileId": "profile-a", "eventId": "concert", "treatmentSupis": ["ue-a"]}})
    artifacts.outcome(0, {"iteration": 0, "outcome": "no_effect", "improvementPercent": None})
    artifacts.put("cycle_observability", {"cycle": 0, "planRef": plan, "actionRef": installed, "beforeRef": before, "afterRef": before})
    change = api.client.get(endpoint(snapshot, "observability")).json()["changes"][0]
    assert change["before"] is None and change["after"] is None
    assert change["state"] == "unknown"


@pytest.mark.parametrize("rich_status,legacy_status", [("waiting", "started"), ("entered", "started"),
    ("received", "completed"), ("finished", "completed"), ("proposed", "completed"),
    ("effect_verified", "completed"), ("regressed", "completed"), ("failed", "failed")])
def test_rich_runtime_preserves_strict_public_snapshot_contract(api, allocation, rich_status, legacy_status):
    snapshot = seed_round(api, allocation)
    raw = {"roundId": snapshot["roundId"], "generation": snapshot["generation"], "phase": "plan",
        "updatedAt": 1792281600, "status": rich_status, "role": "planner", "tool": None,
        "cycle": 1, "kind": "model", "at": 1792281600, "started_at": 1792281600,
        "call_id": "model-call", "input_summary": {"type": "object", "fieldCount": 1}}
    snapshot["agentRuntime"] = raw
    persist(api, snapshot)
    for suffix in ("?view=summary", "?view=full"):
        response = api.client.get("/api/onprem/scenario-rounds/current" + suffix)
        assert response.status_code == 200
        assert response.json()["agentRuntime"] == {
            "roundId": snapshot["roundId"], "generation": snapshot["generation"], "phase": "plan",
            "updatedAt": 1792281600, "status": legacy_status, "role": "planner", "cycle": 1}
    rich = api.client.get(endpoint(snapshot, "observability")).json()["agent"]
    assert rich["status"] == rich_status
    assert api.context.round_ledger.current()["agentRuntime"] == raw
