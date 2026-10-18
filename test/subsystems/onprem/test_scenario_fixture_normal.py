"""Offline normal-track authority; all SQLite files are synthetic."""
import json
import hashlib
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
from uuid import uuid4
import sys
from types import SimpleNamespace

import pytest

from backend.onprem.validation.normal import FixtureBlocked, arm_normal, claim_normal, complete_normal, fixture_path, read_normal_receipt, workload_contract_digest, cohort_digest, normal_claim_for_snapshot
from backend.onprem.validation import normal as scenario_fixture
from backend.onprem.traffic.workload import workload_metadata
from backend.onprem.policy.group_qer_provider import OnpremGroupQerProvider, GroupQerBlocked


@pytest.fixture(autouse=True)
def synthetic_owner(monkeypatch):
    if os.name == "posix":
        monkeypatch.setattr(scenario_fixture, "_OWNER_UID", os.getuid())


def _source(tmp_path):
    if os.name == "posix":
        tmp_path.chmod(0o700)
    round_db, ue_db = tmp_path / "fixture-rounds.sqlite3", tmp_path / "fixture-ue.sqlite3"
    with sqlite3.connect(round_db) as db:
        db.execute("CREATE TABLE rounds (ordinal INTEGER PRIMARY KEY, snapshot TEXT, released INTEGER)")
        db.execute("INSERT INTO rounds(snapshot,released) VALUES (?,1)",
                   (json.dumps({"stage": "completed", "cleanupStatus": "verified"}),))
    with sqlite3.connect(ue_db) as db:
        now = datetime.now(timezone.utc)
        status = {"status": "stopped", "requested": 0, "allocated": 0,
                  "perUe": [], "errors": [], "observedAt": now.isoformat(),
                  "stableSince": (now - timedelta(seconds=61)).isoformat()}
        db.execute("CREATE TABLE generations (id INTEGER PRIMARY KEY, desired TEXT, allocation TEXT, status TEXT)")
        db.execute("INSERT INTO generations(desired,allocation,status) VALUES (?,?,?)",
                   (json.dumps(dict.fromkeys(("embb", "urllc", "mmtc", "v2x"), 0)), "[]",
                    json.dumps(status)))
    journal = tmp_path / "qer.db"
    events = {"concert": 100, "typhoon": 0, "accident": 0, "medical": 0, "iot_surge": 0}
    return journal, round_db, ue_db, events


@pytest.mark.skipif(os.name != "posix", reason="POSIX owner check")
def test_normal_default_root_owner_rejects_foreign_journal(tmp_path, monkeypatch):
    journal, round_db, ue_db, events = _source(tmp_path)
    monkeypatch.setattr(scenario_fixture, "_OWNER_UID", 0)
    if os.getuid() == 0:
        monkeypatch.setattr(scenario_fixture, "_OWNER_UID", 1)
    with pytest.raises(FixtureBlocked, match="root private"):
        arm_normal(journal, str(uuid4()), events, "a" * 64, workload_contract_digest(events),
                   round_db=round_db, ue_db=ue_db)


def _snapshot(request_id, events):
    owners = [{"supi": f"imsi-{i:015d}", "scenario": "concert", "slice": "embb",
               "sessionId": "1", "smContextRef": f"ref-{i}", "pfcpSeid": str(i + 1),
               "upfEpoch": "epoch-1", "upf": "upf-embb", "sst": 1, "sd": "000001",
               "ueIp": f"10.101.{i // 250}.{i % 250 + 1}", "tun": "tun0",
               "podUid": str(uuid4()), "dnn": "internet"}
              for i in range(100)]
    return {"requestId": request_id, "roundId": str(uuid4()), "generation": 96,
            "strategy": "ai", "allocation": {"baselineUes": 0, "events": events, "total": 100},
            "fleetLease": {"generation": 96, "leaseId": str(uuid4())}, "perUe": owners}


def test_normal_arm_claim_read_and_release_are_one_use(tmp_path):
    journal, round_db, ue_db, events = _source(tmp_path)
    request_id = str(uuid4())
    digest = workload_contract_digest(events)
    arm = arm_normal(journal, request_id, events, "a" * 64, digest,
                     round_db=round_db, ue_db=ue_db)
    assert arm["purpose"] == "normal_no_write"
    assert fixture_path(journal).is_file()
    assert read_normal_receipt(journal, request_id)["state"] == "armed"
    with pytest.raises(FixtureBlocked):
        arm_normal(journal, str(uuid4()), events, "a" * 64, digest,
                   round_db=round_db, ue_db=ue_db)
    snapshot = _snapshot(request_id, events)
    claim = claim_normal(journal, snapshot, expected_config_sha256="a" * 64)
    assert claim["manifestDigest"] == arm["manifestDigest"]
    assert claim["comparisonFingerprint"] == workload_metadata(snapshot["perUe"])["comparisonFingerprint"]
    assert claim["cohortSha256"] == read_normal_receipt(journal, request_id)["claim"]["cohortSha256"]
    assert claim["cohortSha256"] == cohort_digest(snapshot["perUe"])
    assert normal_claim_for_snapshot(journal, snapshot) == claim
    with pytest.raises(FixtureBlocked):
        claim_normal(journal, snapshot, expected_config_sha256="a" * 64)
    completed = {**snapshot, "stage": "completed", "cleanupStatus": "verified",
                 "executionOutcome": "passed", "actions": [
                     {"kind": "scenario_validation_track", "accepted": True, "fixtureClaim": claim},
                     {"kind": "adaptive_qer_cleanup", "cleanupVerified": True, "policyActionIds": []}]}
    assert complete_normal(journal, completed) == claim
    assert read_normal_receipt(journal, request_id)["state"] == "released"
    arm_normal(journal, str(uuid4()), events, "a" * 64, digest,
               round_db=round_db, ue_db=ue_db)


def test_normal_rejects_foreign_config_cohort_and_zero_drift(tmp_path):
    journal, round_db, ue_db, events = _source(tmp_path)
    request_id = str(uuid4())
    with pytest.raises(FixtureBlocked):
        arm_normal(journal, request_id, events, "a" * 64, "0" * 64,
                   round_db=round_db, ue_db=ue_db)
    with sqlite3.connect(ue_db) as db:
        current = json.loads(db.execute("SELECT status FROM generations").fetchone()[0])
        db.execute("UPDATE generations SET status=?", (json.dumps({**current, "status": "verifying_traffic"}),))
    with pytest.raises(FixtureBlocked):
        arm_normal(journal, request_id, events, "a" * 64, workload_contract_digest(events),
                   round_db=round_db, ue_db=ue_db)
    with sqlite3.connect(ue_db) as db:
        db.execute("UPDATE generations SET status=?", (json.dumps({**current, "status": "stopped"}),))
    arm_normal(journal, request_id, events, "a" * 64, workload_contract_digest(events),
               round_db=round_db, ue_db=ue_db)
    snapshot = _snapshot(request_id, events)
    with pytest.raises(FixtureBlocked):
        claim_normal(journal, snapshot, expected_config_sha256="b" * 64)
    assert read_normal_receipt(journal, request_id)["state"] == "armed"
    snapshot["perUe"][1]["supi"] = snapshot["perUe"][0]["supi"]
    with pytest.raises(FixtureBlocked):
        claim_normal(journal, snapshot, expected_config_sha256="a" * 64)


def test_normal_readback_rejects_claim_tamper_and_model_write_release(tmp_path):
    journal, round_db, ue_db, events = _source(tmp_path)
    request_id = str(uuid4())
    arm_normal(journal, request_id, events, "a" * 64, workload_contract_digest(events),
               round_db=round_db, ue_db=ue_db)
    snapshot = _snapshot(request_id, events)
    claim_normal(journal, snapshot, expected_config_sha256="a" * 64)
    claim = read_normal_receipt(journal, request_id)["claim"]
    completed = {**snapshot, "stage": "completed", "cleanupStatus": "verified",
                 "executionOutcome": "passed", "actions": [
                     {"kind": "scenario_validation_track", "accepted": True, "fixtureClaim": claim},
                     {"kind": "adaptive_qer_cleanup", "cleanupVerified": True,
                      "policyActionIds": ["model-action"]}]}
    with pytest.raises(FixtureBlocked):
        complete_normal(journal, completed)
    path = fixture_path(journal)
    with sqlite3.connect(path) as db:
        row = json.loads(db.execute("SELECT record FROM fixture_arms WHERE request_id=?", (request_id,)).fetchone()[0])
        row["claim"]["cohortSha256"] = "wrong"
        db.execute("UPDATE fixture_arms SET record=? WHERE request_id=?", (json.dumps(row), request_id))
    with pytest.raises(FixtureBlocked):
        read_normal_receipt(journal, request_id)


def test_normal_cli_arms_only_pinned_config_and_private_db_source(tmp_path, monkeypatch, capsys):
    journal, round_db, ue_db, events = _source(tmp_path)
    config = tmp_path / "startup.json"
    config.write_text(json.dumps({"schemaVersion": "cityverse.adaptive-ai100-trial/v1",
                                  "journalPath": str(journal)}), encoding="utf-8")
    config_sha = hashlib.sha256(config.read_bytes()).hexdigest()
    request_id = str(uuid4())
    monkeypatch.setattr(sys, "argv", ["scenario_fixture", "arm-normal",
        "--ai100-config", str(config), "--config-sha256", config_sha,
        "--round-db", str(round_db), "--ue-db", str(ue_db),
        "--request-id", request_id, "--events-json", json.dumps(events),
        "--workload-contract-sha256", workload_contract_digest(events)])
    scenario_fixture._cli()
    arm = json.loads(capsys.readouterr().out)
    assert arm["requestId"] == request_id and arm["manifestDigest"] == read_normal_receipt(journal, request_id)["manifestDigest"]


@pytest.mark.parametrize("events", [
    {"concert": 100, "typhoon": 0, "accident": 0, "medical": 0, "iot_surge": 0},
    {"concert": 0, "typhoon": 100, "accident": 0, "medical": 0, "iot_surge": 0},
    {"concert": 0, "typhoon": 0, "accident": 100, "medical": 0, "iot_surge": 0},
    {"concert": 0, "typhoon": 0, "accident": 0, "medical": 0, "iot_surge": 100},
    {"concert": 25, "typhoon": 25, "accident": 25, "medical": 0, "iot_surge": 25},
])
def test_normal_all_four_slice_combinations_arm(tmp_path, events):
    journal, round_db, ue_db, _ = _source(tmp_path)
    arm_normal(journal, str(uuid4()), events, "a" * 64, workload_contract_digest(events),
               round_db=round_db, ue_db=ue_db)


def test_normal_release_rejects_foreign_lease_pdu_and_workload(tmp_path):
    journal, round_db, ue_db, events = _source(tmp_path)
    request_id = str(uuid4())
    arm_normal(journal, request_id, events, "a" * 64, workload_contract_digest(events),
               round_db=round_db, ue_db=ue_db)
    snapshot = _snapshot(request_id, events)
    claim = claim_normal(journal, snapshot, expected_config_sha256="a" * 64)
    completed = {**snapshot, "stage": "completed", "cleanupStatus": "verified",
                 "executionOutcome": "passed", "actions": [
                     {"kind": "scenario_validation_track", "accepted": True, "fixtureClaim": claim},
                     {"kind": "adaptive_qer_cleanup", "cleanupVerified": True, "policyActionIds": []}]}
    for changed in (
        {**completed, "fleetLease": {**completed["fleetLease"], "leaseId": str(uuid4())}},
        {**completed, "perUe": [{**completed["perUe"][0], "podUid": str(uuid4())}, *completed["perUe"][1:]]},
        {**completed, "perUe": [{**completed["perUe"][0], "sessionId": "replaced"}, *completed["perUe"][1:]]},
        {**completed, "allocation": {**completed["allocation"], "events": {**events, "concert": 99}}},
    ):
        with pytest.raises(FixtureBlocked):
            complete_normal(journal, changed)
    assert read_normal_receipt(journal, request_id)["state"] == "cohort_sealed"


@pytest.mark.parametrize("damage", [None, "missing", "corrupt", "tampered"])
def test_normal_provider_denies_valid_apply_before_transport(tmp_path, damage):
    journal, round_db, ue_db, events = _source(tmp_path)
    request_id = str(uuid4())
    arm_normal(journal, request_id, events, "a" * 64, workload_contract_digest(events),
               round_db=round_db, ue_db=ue_db)
    snapshot = _snapshot(request_id, events)
    claim = claim_normal(journal, snapshot, expected_config_sha256="a" * 64)
    snapshot["actions"] = [{"kind": "scenario_validation_track", "accepted": True,
                            "fixtureClaim": claim}]
    path = fixture_path(journal)
    if damage == "missing":
        path.unlink()
    elif damage == "corrupt":
        path.write_bytes(b"not a SQLite database")
    elif damage == "tampered":
        with sqlite3.connect(path) as db:
            row = json.loads(db.execute("SELECT record FROM fixture_arms WHERE request_id=?",
                                        (request_id,)).fetchone()[0])
            row["claim"]["cohortSha256"] = "0" * 64
            db.execute("UPDATE fixture_arms SET record=? WHERE request_id=?",
                       (json.dumps(row), request_id))
    calls = []
    provider = OnpremGroupQerProvider.__new__(OnpremGroupQerProvider)
    provider._journal_path = journal
    provider._round_reader = lambda: snapshot
    provider._grants = {"grant": {"roundReader": provider._round_reader,
                                  "treatment": {snapshot["perUe"][0]["supi"]},
                                  "fence": provider._fence(snapshot), "mode": "apply",
                                  "apply": {"ul": 50, "dl": 50}, "snapshot": snapshot,
                                  "profileIds": ("valid-profile",)}}
    provider.capability = lambda *_args: {"verified": True}
    provider._token = lambda: "synthetic-token"
    provider.smf_url = "http://127.0.0.1:1"
    provider.timeout = 1
    class Response:
        status = 200
        def __enter__(self):
            return self
        def __exit__(self, *_args):
            return False
        def read(self, *_args):
            return b'{}'
    provider.opener = SimpleNamespace(open=lambda request, **_kwargs:
                                      (calls.append(request), Response())[1])
    with pytest.raises(GroupQerBlocked):
        provider.request(snapshot["perUe"][0]["supi"], 50, 50, authority="grant", phase="apply")
    assert calls == []
    provider._reject_normal_write = lambda _snapshot: None
    status, body = provider.request(snapshot["perUe"][0]["supi"], 50, 50,
                                    authority="grant", phase="apply")
    assert (status, body) == (200, {})
    assert len(calls) == 1 and calls[0].get_method() == "POST"
