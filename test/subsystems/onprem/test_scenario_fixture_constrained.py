"""Offline constrained fixture arm; no NF or HTTP calls."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from uuid import uuid4
from datetime import datetime, timedelta, timezone

import pytest

from backend.onprem.validation import normal as common
from backend.onprem.validation import constrained as constrained
from backend.onprem.policy.safety import policy_quarantine_clear
from backend.onprem.validation.native import seal_native_receipt
from test.subsystems.onprem.test_scenario_fixture_native import _sources as _native_sources


@pytest.fixture(autouse=True)
def synthetic_owner(monkeypatch):
    if os.name == "posix":
        monkeypatch.setattr(common, "_OWNER_UID", os.getuid())


def _zero(tmp_path):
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
    events = {"concert": 25, "typhoon": 25, "accident": 25, "medical": 0, "iot_surge": 25}
    return tmp_path / "group-qer.db", tmp_path / "quarantine.json", round_db, ue_db, events


def _arm(journal, registry, round_db, ue_db, events, request_id):
    return constrained.arm_constrained(
        journal, request_id, events, "a" * 64,
        constrained.probe_workload_contract_digest(events),
        round_db=round_db, ue_db=ue_db, quarantine_registry=registry)


def _snapshot(request_id, events):
    rows = [{"supi": f"imsi-{i:015d}", "scenario": "concert", "slice": "embb",
             "sessionId": "1", "smContextRef": f"ref-{i}", "pfcpSeid": str(i + 1),
             "upfEpoch": "epoch-1", "upf": "upf-embb", "sst": 1, "sd": "000001",
             "ueIp": f"10.101.{i // 250}.{i % 250 + 1}", "tun": "tun0",
             "podUid": str(uuid4()), "dnn": "internet"} for i in range(100)]
    return {"requestId": request_id, "roundId": str(uuid4()), "generation": 96,
            "strategy": "ai", "allocation": {"baselineUes": 0, "events": events, "total": 100},
            "fleetLease": {"generation": 96, "leaseId": str(uuid4())}, "perUe": rows}


def test_constrained_arm_reserves_guard_before_any_write(tmp_path):
    journal, registry, round_db, ue_db, events = _zero(tmp_path)
    request_id = str(uuid4())
    arm = _arm(journal, registry, round_db, ue_db, events, request_id)
    path = constrained.fixture_path(journal)
    receipt = constrained.read_constrained_receipt(journal, request_id)
    assert receipt["state"] == "armed" and receipt["writePossible"] is False
    assert receipt["guardId"] == arm["guardId"]
    assert json.loads(registry.read_text())["actions"] == [
        {"journal": str(path), "actionId": arm["guardId"]}]
    with sqlite3.connect(path) as db:
        guard = json.loads(db.execute("SELECT record FROM policy_actions WHERE id=?",
                                      (arm["guardId"],)).fetchone()[0])
    assert guard == {"state": "rejected", "purpose": constrained.PURPOSE,
                     "manifestDigest": arm["manifestDigest"]}
    assert policy_quarantine_clear(registry) is True
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        _arm(journal, registry, round_db, ue_db, events, request_id)


def test_constrained_registry_failure_leaves_nonwriting_one_use_row(tmp_path, monkeypatch):
    journal, registry, round_db, ue_db, events = _zero(tmp_path)
    request_id = str(uuid4())
    def fail(*_args, **_kwargs):
        raise OSError("synthetic disk fault")
    monkeypatch.setattr(constrained, "_append_registry", fail)
    with pytest.raises(OSError):
        _arm(journal, registry, round_db, ue_db, events, request_id)
    with sqlite3.connect(constrained.fixture_path(journal)) as db:
        record = json.loads(db.execute("SELECT record FROM constrained_arms").fetchone()[0])
        guard = json.loads(db.execute("SELECT record FROM policy_actions").fetchone()[0])
    assert record["writePossible"] is False and record["state"] == "armed"
    assert guard["state"] == "rejected" and not registry.exists()
    monkeypatch.undo()
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        _arm(journal, registry, round_db, ue_db, events, request_id)


def test_constrained_archive_rejects_foreign_registry_and_tamper(tmp_path):
    journal, registry, round_db, ue_db, events = _zero(tmp_path)
    request_id = str(uuid4())
    _arm(journal, registry, round_db, ue_db, events, request_id)
    original = registry.read_bytes()
    registry.write_text(json.dumps({"version": 1, "actions": [
        {"journal": str(tmp_path / "foreign.db"), "actionId": "foreign"}]}))
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.read_constrained_receipt(journal, request_id)
    registry.write_bytes(original)
    path = constrained.fixture_path(journal)
    with sqlite3.connect(path) as db:
        raw = json.loads(db.execute("SELECT record FROM constrained_arms").fetchone()[0])
        raw["manifest"]["fixtureCapKbps"] = 51
        db.execute("UPDATE constrained_arms SET record=?", (json.dumps(raw),))
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.read_constrained_receipt(journal, request_id)


def test_constrained_contract_rejects_wrong_rate_profile_or_medical(tmp_path):
    journal, registry, round_db, ue_db, events = _zero(tmp_path)
    request_id = str(uuid4())
    digest = constrained.probe_workload_contract_digest(events)
    for override in ({"fixture_cap_kbps": 100}, {"probe_kbps": 99},
                     {"profile_id": "model-profile"}):
        with pytest.raises(constrained.ConstrainedFixtureBlocked):
            constrained.arm_constrained(journal, request_id, events, "a" * 64, digest,
                round_db=round_db, ue_db=ue_db, quarantine_registry=registry, **override)
    medical = {**events, "medical": 1, "concert": 24}
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.probe_workload_contract_digest(medical)


def test_constrained_claim_pins_actual_cohort_lease_and_startup_registry(tmp_path):
    journal, registry, round_db, ue_db, events = _zero(tmp_path)
    request_id = str(uuid4())
    _arm(journal, registry, round_db, ue_db, events, request_id)
    snapshot = _snapshot(request_id, events)
    claim = constrained.claim_constrained(journal, snapshot, expected_config_sha256="a" * 64,
                                          expected_quarantine_registry=registry)
    assert len(claim) == 16 and claim["fixtureCapKbps"] == 50
    assert constrained.constrained_claim_for_snapshot(
        journal, snapshot, expected_quarantine_registry=registry) == claim
    record = constrained.read_constrained_receipt(journal, request_id)
    assert record["state"] == "cohort_sealed" and record["writePossible"] is False
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.claim_constrained(journal, snapshot, expected_config_sha256="a" * 64,
                                      expected_quarantine_registry=registry)
    for altered in (
        {**snapshot, "fleetLease": {**snapshot["fleetLease"], "leaseId": str(uuid4())}},
        {**snapshot, "perUe": [{**snapshot["perUe"][0], "podUid": str(uuid4())},
                                *snapshot["perUe"][1:]]},
    ):
        with pytest.raises(constrained.ConstrainedFixtureBlocked):
            constrained.constrained_claim_for_snapshot(
                journal, altered, expected_quarantine_registry=registry)
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.constrained_claim_for_snapshot(
            journal, snapshot, expected_quarantine_registry=tmp_path / "wrong.json")


def test_constrained_activation_durably_blocks_global_admission_before_dispatch(tmp_path):
    journal, registry, round_db, ue_db, events = _zero(tmp_path)
    request_id = str(uuid4())
    _arm(journal, registry, round_db, ue_db, events, request_id)
    snapshot = _snapshot(request_id, events)
    native_snapshot, proof, dumps = _native_sources()
    snapshot["perUe"] = native_snapshot["perUe"]
    claim = constrained.claim_constrained(journal, snapshot, expected_config_sha256="a" * 64,
                                          expected_quarantine_registry=registry)
    original = seal_native_receipt(snapshot, claim, proof, dumps, "original")
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.activate_constrained(journal, snapshot,
            {**original, "cohortSha256": "0" * 64}, expected_quarantine_registry=registry)
    assert policy_quarantine_clear(registry) is True
    result = constrained.activate_constrained(journal, snapshot, original,
                                               expected_quarantine_registry=registry)
    assert result["state"] == "active" and policy_quarantine_clear(registry) is False
    record = constrained.read_constrained_receipt(journal, request_id)
    assert record["state"] == "active" and record["originalNative"] == original
    assert record["acceptedSmfAttempts"] == []
    assert constrained.owned_fixture_quarantine_clear(
        journal, snapshot, guard_id=record["guardId"], expected_config_sha256="a" * 64,
        expected_quarantine_registry=registry) is True
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.owned_fixture_quarantine_clear(
            journal, snapshot, guard_id="0" * 64, expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry)
    intent = constrained.begin_fixture_install_intent(
        journal, snapshot, snapshot["perUe"][0]["supi"], expected_config_sha256="a" * 64,
        expected_quarantine_registry=registry)
    assert intent["state"] == "intent" and intent["uncertain"] is True
    assert intent["rates"] == {"ul": 50, "dl": 50}
    with sqlite3.connect(constrained.fixture_path(journal)) as db:
        durable = json.loads(db.execute("SELECT record FROM fixture_attempts WHERE id=?",
                                        (intent["intentId"],)).fetchone()[0])
    assert durable == intent
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.owned_fixture_quarantine_clear(
            journal, snapshot, guard_id=record["guardId"], expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry)
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.reserve_fixture_install_dispatch(
            journal, snapshot, intent["intentId"], fresh_snapshot_reader=lambda: {
                **snapshot, "fleetLease": {"generation": 96, "leaseId": str(uuid4())}},
            expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    dispatched = constrained.reserve_fixture_install_dispatch(
        journal, snapshot, intent["intentId"], fresh_snapshot_reader=lambda: snapshot,
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    assert dispatched["state"] == "dispatched"
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.reserve_fixture_install_dispatch(
            journal, snapshot, intent["intentId"], fresh_snapshot_reader=lambda: snapshot,
            expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.owned_fixture_quarantine_clear(
            journal, snapshot, guard_id=record["guardId"], expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry)
    owner = snapshot["perUe"][0]
    response = {"matchedSessions": 1, "appliedSessions": 1,
                "uplinkMbrKbps": 50, "downlinkMbrKbps": 50,
                "results": [{"status": "applied", "smContextRef": owner["smContextRef"],
                             "sst": owner["sst"], "sd": owner["sd"]}]}
    accepted = constrained.finish_fixture_install_attempt(
        journal, snapshot, intent["intentId"], 200, response)
    assert accepted["uncertain"] is False
    assert constrained.read_constrained_receipt(journal, request_id)["acceptedSmfAttempts"] == [accepted]
    assert constrained.owned_fixture_quarantine_clear(
        journal, snapshot, guard_id=record["guardId"], expected_config_sha256="a" * 64,
        expected_quarantine_registry=registry) is True
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.finish_fixture_install_attempt(journal, snapshot, intent["intentId"], 200, response)
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.begin_fixture_install_intent(
            journal, snapshot, snapshot["perUe"][0]["supi"], expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry)
    foreign = tmp_path / "foreign-policy.db"
    with sqlite3.connect(foreign) as db:
        db.execute("CREATE TABLE policy_actions (id TEXT PRIMARY KEY, record TEXT)")
        db.execute("INSERT INTO policy_actions VALUES (?,?)", ("foreign", '{"state":"intent"}'))
    payload = json.loads(registry.read_text())
    payload["actions"].append({"journal": str(foreign), "actionId": "foreign"})
    registry.write_text(json.dumps(payload))
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.owned_fixture_quarantine_clear(
            journal, snapshot, guard_id=record["guardId"], expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry)
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.activate_constrained(journal, snapshot, original,
                                           expected_quarantine_registry=registry)


def test_uncertain_dispatch_and_mutated_attempt_never_clear_owned_guard(tmp_path):
    journal, registry, round_db, ue_db, events = _zero(tmp_path)
    request_id = str(uuid4())
    _arm(journal, registry, round_db, ue_db, events, request_id)
    snapshot = _snapshot(request_id, events)
    native_snapshot, proof, dumps = _native_sources()
    snapshot["perUe"] = native_snapshot["perUe"]
    claim = constrained.claim_constrained(
        journal, snapshot, expected_config_sha256="a" * 64,
        expected_quarantine_registry=registry)
    original = seal_native_receipt(snapshot, claim, proof, dumps, "original")
    constrained.activate_constrained(journal, snapshot, original,
                                     expected_quarantine_registry=registry)
    guard_id = constrained.read_constrained_receipt(journal, request_id)["guardId"]
    intent = constrained.begin_fixture_install_intent(
        journal, snapshot, snapshot["perUe"][0]["supi"],
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    constrained.reserve_fixture_install_dispatch(
        journal, snapshot, intent["intentId"], fresh_snapshot_reader=lambda: snapshot,
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.finish_fixture_install_attempt(journal, snapshot, intent["intentId"], None, None)
    assert constrained.read_constrained_receipt(journal, request_id)["acceptedSmfAttempts"] == []
    for function in (
        lambda: constrained.owned_fixture_quarantine_clear(
            journal, snapshot, guard_id=guard_id, expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry),
        lambda: constrained.reserve_fixture_install_dispatch(
            journal, snapshot, intent["intentId"], fresh_snapshot_reader=lambda: snapshot,
            expected_config_sha256="a" * 64, expected_quarantine_registry=registry),
        lambda: constrained.begin_fixture_install_intent(
            journal, snapshot, snapshot["perUe"][1]["supi"],
            expected_config_sha256="a" * 64, expected_quarantine_registry=registry),
    ):
        with pytest.raises(constrained.ConstrainedFixtureBlocked):
            function()
    path = constrained.fixture_path(journal)
    with sqlite3.connect(path) as db:
        row = json.loads(db.execute("SELECT record FROM fixture_attempts").fetchone()[0])
        row["intentId"] = "f" * 32
        db.execute("UPDATE fixture_attempts SET record=?", (json.dumps(row),))
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.read_constrained_receipt(journal, request_id)


def test_fixture_provider_posts_once_only_after_exact_durable_dispatch(tmp_path):
    from test.subsystems.onprem.test_onprem_group_qer_provider import fixture as provider_fixture, Response
    from backend.onprem.policy.group_qer import GroupQerBlocked
    journal, registry, round_db, ue_db, events = _zero(tmp_path)
    request_id = str(uuid4())
    _arm(journal, registry, round_db, ue_db, events, request_id)
    snapshot = _snapshot(request_id, events)
    native_snapshot, proof, dumps = _native_sources()
    snapshot["perUe"] = native_snapshot["perUe"]
    claim = constrained.claim_constrained(journal, snapshot, expected_config_sha256="a" * 64,
                                          expected_quarantine_registry=registry)
    original = seal_native_receipt(snapshot, claim, proof, dumps, "original")
    constrained.activate_constrained(journal, snapshot, original,
                                     expected_quarantine_registry=registry)
    intent = constrained.begin_fixture_install_intent(
        journal, snapshot, snapshot["perUe"][0]["supi"],
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    provider, _driver, opener, *_rest = provider_fixture()
    provider.adapter(tmp_path / "model-qer.db", lambda: snapshot,
                     {"event-2mbps": {"ul": 2000, "dl": 2000}})
    original_open = opener.open
    def fixed_open(request, timeout):
        if request.get_method() == "GET":
            return original_open(request, timeout)
        opener.requests.append(request)
        owner = snapshot["perUe"][0]
        return Response(json.dumps({"matchedSessions": 1, "appliedSessions": 1,
            "uplinkMbrKbps": 50, "downlinkMbrKbps": 50,
            "results": [{"status": "applied", "smContextRef": owner["smContextRef"],
                         "sst": owner["sst"], "sd": owner["sd"]}]}).encode())
    opener.open = fixed_open
    batch = provider.begin_fixture_batch(
        journal, snapshot, expected_config_sha256="a" * 64,
        expected_quarantine_registry=registry)
    altered = {**snapshot, "fleetLease": {"generation": 96, "leaseId": str(uuid4())}}
    with pytest.raises(GroupQerBlocked):
        provider.request_fixture_install(journal, altered, intent["intentId"],
            batch_authority=batch, expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry)
    assert all(req.get_method() != "POST" for req in opener.requests)
    accepted = provider.request_fixture_install(journal, snapshot, intent["intentId"],
        batch_authority=batch, expected_config_sha256="a" * 64,
        expected_quarantine_registry=registry)
    assert accepted["rates"] == {"ul": 50, "dl": 50}
    assert len([req for req in opener.requests if req.get_method() == "POST"]) == 1
    with pytest.raises(GroupQerBlocked):
        provider.request_fixture_install(journal, snapshot, intent["intentId"],
            batch_authority=batch, expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry)
    assert len([req for req in opener.requests if req.get_method() == "POST"]) == 1
    lost = constrained.begin_fixture_install_intent(
        journal, snapshot, snapshot["perUe"][1]["supi"],
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    def timeout_open(request, timeout):
        if request.get_method() == "GET":
            return original_open(request, timeout)
        opener.requests.append(request)
        raise TimeoutError("private transport details")
    opener.open = timeout_open
    with pytest.raises(GroupQerBlocked, match="no resend") as error:
        provider.request_fixture_install(journal, snapshot, lost["intentId"],
            batch_authority=batch, expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry)
    assert "private transport details" not in str(error.value)
    assert len([req for req in opener.requests if req.get_method() == "POST"]) == 2
    with pytest.raises(GroupQerBlocked):
        provider.request_fixture_install(journal, snapshot, lost["intentId"],
            batch_authority=batch, expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry)
    assert len([req for req in opener.requests if req.get_method() == "POST"]) == 2
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.owned_fixture_quarantine_clear(
            journal, snapshot, guard_id=constrained.read_constrained_receipt(
                journal, request_id)["guardId"], expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry)
    provider.end_fixture_batch(batch)
    assert not provider._fixture_batches


def test_fixture_installed_seal_replays_all_100_intents_and_only_ambr_delta(tmp_path):
    from copy import deepcopy
    journal, registry, round_db, ue_db, events = _zero(tmp_path)
    request_id = str(uuid4())
    _arm(journal, registry, round_db, ue_db, events, request_id)
    snapshot = _snapshot(request_id, events)
    native_snapshot, proof, dumps = _native_sources()
    snapshot["perUe"] = native_snapshot["perUe"]
    claim = constrained.claim_constrained(journal, snapshot, expected_config_sha256="a" * 64,
                                          expected_quarantine_registry=registry)
    original = seal_native_receipt(snapshot, claim, proof, dumps, "original")
    constrained.activate_constrained(journal, snapshot, original,
                                     expected_quarantine_registry=registry)
    updated_proof, updated_dumps = deepcopy(proof), deepcopy(dumps)
    for qer in updated_dumps["embb"]["qers"]:
        qer["mbrKbps"] = {"ul": 50, "dl": 50}
    for session in updated_proof["sessions"]:
        session["qers"][0]["mbrKbps"] = {"ul": 50, "dl": 50}
    native = seal_native_receipt(snapshot, claim, updated_proof, updated_dumps,
                                 "fixture_installed")
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.seal_fixture_installed(journal, snapshot, native,
                                           expected_quarantine_registry=registry)
    path = constrained.fixture_path(journal)
    stamp = datetime.now(timezone.utc).isoformat()
    with sqlite3.connect(path) as db:
        record = json.loads(db.execute("SELECT record FROM constrained_arms").fetchone()[0])
        accepted = []
        for owner in snapshot["perUe"]:
            item = {"intentId": uuid4().hex, "supi": owner["supi"],
                    "phase": "fixture_install", "rates": {"ul": 50, "dl": 50},
                    "state": "accepted", "httpStatus": 200, "pfcpAccepted": True,
                    "observedAt": stamp, "uncertain": False}
            db.execute("INSERT INTO fixture_attempts VALUES (?,?,?,?,?)",
                       (item["intentId"], request_id, item["phase"], item["supi"],
                        json.dumps(item)))
            accepted.append({key: item[key] for key in ("intentId", "supi", "phase", "rates",
                                                     "httpStatus", "pfcpAccepted",
                                                     "observedAt", "uncertain")})
        record["acceptedSmfAttempts"] = accepted
        db.execute("UPDATE constrained_arms SET record=?", (json.dumps(record),))
    assert constrained.seal_fixture_installed(
        journal, snapshot, native, expected_quarantine_registry=registry) == common._digest(native)
    sealed = constrained.read_constrained_receipt(journal, request_id)
    assert sealed["state"] == "fixture_installed" and sealed["fixtureInstalledNative"] == native
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.seal_fixture_installed(journal, snapshot, native,
                                           expected_quarantine_registry=registry)
    with sqlite3.connect(path) as db:
        row = json.loads(db.execute("SELECT record FROM constrained_arms").fetchone()[0])
        row["fixtureInstalledNative"]["native"]["perUe"][0]["qers"][0]["gate"] = 0
        db.execute("UPDATE constrained_arms SET record=?", (json.dumps(row),))
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.read_constrained_receipt(journal, request_id)


def test_batch_owned_scope_is_internal_and_global_quarantine_stays_blocked():
    from types import SimpleNamespace
    from backend.onprem.traffic.batch import NativeRoundBatch
    snapshot = {"roundId": str(uuid4()), "generation": 96, "stage": "measuring_baseline",
                "fleetLease": {"generation": 96, "leaseId": str(uuid4())}}
    batch = object.__new__(NativeRoundBatch)
    batch.ledger = SimpleNamespace(batch_control=lambda: snapshot)
    batch.resources = SimpleNamespace(current_generation=lambda: {"generation": 96},
                                      policy_quiet=lambda: False,
                                      fixture_policy_quiet=lambda current: current == snapshot)
    batch._lease_fence = lambda value: value.get("fleetLease")
    assert batch._owned(snapshot) is True
    assert batch.resources.policy_quiet() is False
    assert batch._owned({**snapshot, "generation": 97}) is False
    batch.resources.fixture_policy_quiet = lambda _current: False
    assert batch._owned(snapshot) is False


def test_controller_installs_100_real_raw_fixture_receipts_before_baseline(tmp_path):
    from copy import deepcopy
    from backend.onprem.validation.controller import install_constrained_fixture
    from backend.onprem.validation.constrained import reserve_fixture_install_dispatch, finish_fixture_install_attempt
    journal, registry, round_db, ue_db, events = _zero(tmp_path)
    request_id = str(uuid4())
    _arm(journal, registry, round_db, ue_db, events, request_id)
    snapshot = _snapshot(request_id, events)
    native_snapshot, proof, dumps = _native_sources()
    snapshot["perUe"] = native_snapshot["perUe"]
    claim = constrained.claim_constrained(journal, snapshot,
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    snapshot["actions"] = [{"kind": "scenario_validation_track", "accepted": True,
                            "fixtureClaim": claim}]
    class Provider:
        sends = 0
        def native(self, current, *, _fixture_raw_sink):
            assert current is snapshot
            result, raw = deepcopy(proof), deepcopy(dumps)
            if self.sends == 100:
                for qer in raw["embb"]["qers"]:
                    qer["mbrKbps"] = {"ul": 50, "dl": 50}
                for session in result["sessions"]:
                    session["qers"][0]["mbrKbps"] = {"ul": 50, "dl": 50}
            _fixture_raw_sink.update(raw)
            return result
        def begin_fixture_batch(self, *_args, **_kwargs):
            return "private-batch"
        def request_fixture_install(self, path, current, intent_id, *, batch_authority,
                                    expected_config_sha256, expected_quarantine_registry):
            assert batch_authority == "private-batch"
            dispatch = reserve_fixture_install_dispatch(path, current, intent_id,
                fresh_snapshot_reader=lambda: current,
                expected_config_sha256=expected_config_sha256,
                expected_quarantine_registry=expected_quarantine_registry)
            owner = next(row for row in current["perUe"] if row["supi"] == dispatch["supi"])
            response = {"matchedSessions": 1, "appliedSessions": 1,
                        "uplinkMbrKbps": 50, "downlinkMbrKbps": 50,
                        "results": [{"status": "applied", "smContextRef": owner["smContextRef"],
                                     "sst": owner["sst"], "sd": owner["sd"]}]}
            finish_fixture_install_attempt(path, current, intent_id, 200, response)
            self.sends += 1
        def end_fixture_batch(self, authority):
            assert authority == "private-batch"
    provider = Provider()
    result = install_constrained_fixture(provider, journal, lambda: snapshot, claim,
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry,
        check_cancel=lambda: None)
    assert provider.sends == 100
    assert result["claim"] == claim and len(result["fixtureInstalledNativeSha256"]) == 64
    record = constrained.read_constrained_receipt(journal, request_id)
    assert record["state"] == "fixture_installed" and len(record["acceptedSmfAttempts"]) == 100
    assert constrained.fixture_path(journal).stat().st_size < 4_000_000
