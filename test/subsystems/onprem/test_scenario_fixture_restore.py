"""Offline one-use fixture restoration and raw equality tests."""
from copy import deepcopy
from datetime import datetime, timezone
import json
import os
import sqlite3
from uuid import uuid4

import pytest

from backend.onprem.validation import normal as common
from backend.onprem.validation import constrained as constrained
from backend.onprem.validation import restore as restore
from backend.onprem.validation.native import seal_native_receipt
from test.subsystems.onprem.test_scenario_fixture_constrained import _arm, _snapshot, _zero
from test.subsystems.onprem.test_scenario_fixture_native import _sources


@pytest.fixture(autouse=True)
def synthetic_owner(monkeypatch):
    if os.name == "posix":
        monkeypatch.setattr(common, "_OWNER_UID", os.getuid())


def _installed(tmp_path):
    journal, registry, round_db, ue_db, events = _zero(tmp_path)
    request_id = str(uuid4())
    _arm(journal, registry, round_db, ue_db, events, request_id)
    snapshot = _snapshot(request_id, events)
    native_snapshot, proof, dumps = _sources()
    snapshot["perUe"] = native_snapshot["perUe"]
    claim = constrained.claim_constrained(journal, snapshot,
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    original = seal_native_receipt(snapshot, claim, proof, dumps, "original")
    constrained.activate_constrained(journal, snapshot, original,
                                     expected_quarantine_registry=registry)
    installed_proof, installed_dumps = deepcopy(proof), deepcopy(dumps)
    for qer in installed_dumps["embb"]["qers"]:
        qer["mbrKbps"] = {"ul": 50, "dl": 50}
    for session in installed_proof["sessions"]:
        session["qers"][0]["mbrKbps"] = {"ul": 50, "dl": 50}
    installed = seal_native_receipt(snapshot, claim, installed_proof, installed_dumps,
                                    "fixture_installed")
    path = constrained.fixture_path(journal)
    stamp = datetime.now(timezone.utc).isoformat()
    with sqlite3.connect(path) as db:
        record = json.loads(db.execute("SELECT record FROM constrained_arms").fetchone()[0])
        accepted = []
        for owner in snapshot["perUe"]:
            attempt = {"intentId": uuid4().hex, "supi": owner["supi"],
                       "phase": "fixture_install", "rates": {"ul": 50, "dl": 50},
                       "state": "accepted", "httpStatus": 200, "pfcpAccepted": True,
                       "observedAt": stamp, "uncertain": False}
            db.execute("INSERT INTO fixture_attempts VALUES (?,?,?,?,?)",
                       (attempt["intentId"], request_id, attempt["phase"], owner["supi"],
                        json.dumps(attempt)))
            accepted.append({key: attempt[key] for key in
                             ("intentId", "supi", "phase", "rates", "httpStatus",
                              "pfcpAccepted", "observedAt", "uncertain")})
        record["acceptedSmfAttempts"] = accepted
        db.execute("UPDATE constrained_arms SET record=?", (json.dumps(record),))
    constrained.seal_fixture_installed(journal, snapshot, installed,
                                       expected_quarantine_registry=registry)
    snapshot["actions"] = [{"kind": "adaptive_qer_cleanup", "cleanupVerified": True,
                            "reconciliationRequired": False,
                            "policyActionIds": ["b" * 64]}]
    inner = seal_native_receipt(snapshot, claim, installed_proof, installed_dumps,
                                "inner_restored")
    return journal, registry, snapshot, claim, original, installed, inner, proof, dumps


def _response(owner, rates):
    return {"matchedSessions": 1, "appliedSessions": 1,
            "uplinkMbrKbps": rates["ul"], "downlinkMbrKbps": rates["dl"],
            "results": [{"status": "applied", "smContextRef": owner["smContextRef"],
                         "sst": owner["sst"], "sd": owner["sd"]}]}


def test_inner_seal_then_exact_original_rate_is_one_use(tmp_path):
    journal, registry, snapshot, _claim, original, _installed_receipt, inner, *_ = _installed(tmp_path)
    proof = restore.seal_inner_restored(journal, snapshot, inner,
                                        expected_quarantine_registry=registry)
    assert proof["scopeError"] is None and proof["modelInterventionCount"] == 1
    owner = snapshot["perUe"][0]
    intent = restore.begin_fixture_restore_intent(journal, snapshot, owner["supi"],
                                                  expected_quarantine_registry=registry)
    assert intent["rates"] == original["native"]["perUe"][0]["originalMbrKbps"]
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        restore.begin_fixture_restore_intent(journal, snapshot, owner["supi"],
                                             expected_quarantine_registry=registry)
    dispatched = restore.reserve_fixture_restore_dispatch(journal, snapshot,
        intent["intentId"], fresh_snapshot_reader=lambda: snapshot,
        expected_quarantine_registry=registry)
    assert dispatched["state"] == "dispatched"
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        restore.reserve_fixture_restore_dispatch(journal, snapshot,
            intent["intentId"], fresh_snapshot_reader=lambda: snapshot,
            expected_quarantine_registry=registry)
    accepted = restore.finish_fixture_restore_attempt(journal, snapshot, intent["intentId"],
        200, _response(owner, intent["rates"]))
    assert accepted["phase"] == "fixture_restore" and accepted["rates"] == intent["rates"]
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        restore.finish_fixture_restore_attempt(journal, snapshot, intent["intentId"],
            200, _response(owner, intent["rates"]))
    assert constrained.read_constrained_receipt(journal, snapshot["requestId"])["state"] == "inner_restored"


def test_unknown_restore_and_owner_drift_never_dispatch_twice(tmp_path):
    journal, registry, snapshot, _claim, _original, _installed_receipt, inner, *_ = _installed(tmp_path)
    restore.seal_inner_restored(journal, snapshot, inner, expected_quarantine_registry=registry)
    owner = snapshot["perUe"][0]
    intent = restore.begin_fixture_restore_intent(journal, snapshot, owner["supi"],
                                                  expected_quarantine_registry=registry)
    altered = {**snapshot, "generation": snapshot["generation"] + 1}
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        restore.reserve_fixture_restore_dispatch(journal, snapshot, intent["intentId"],
            fresh_snapshot_reader=lambda: altered, expected_quarantine_registry=registry)
    restore.reserve_fixture_restore_dispatch(journal, snapshot, intent["intentId"],
        fresh_snapshot_reader=lambda: snapshot, expected_quarantine_registry=registry)
    with pytest.raises(constrained.ConstrainedFixtureBlocked, match="no resend"):
        restore.finish_fixture_restore_attempt(journal, snapshot, intent["intentId"], None, None)
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        restore.reserve_fixture_restore_dispatch(journal, snapshot, intent["intentId"],
            fresh_snapshot_reader=lambda: snapshot, expected_quarantine_registry=registry)
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        restore.begin_fixture_restore_intent(journal, snapshot, snapshot["perUe"][1]["supi"],
                                             expected_quarantine_registry=registry)
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        restore.accepted_restore_supis(journal, snapshot)


def test_inner_seal_rejects_missing_or_multiple_cleanup_proof(tmp_path):
    journal, registry, snapshot, _claim, *_rest = _installed(tmp_path)
    inner = _rest[2]
    snapshot["actions"] = []
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        restore.seal_inner_restored(journal, snapshot, inner,
                                    expected_quarantine_registry=registry)
    snapshot["actions"] = [{"kind": "adaptive_qer_cleanup", "cleanupVerified": True,
                            "reconciliationRequired": False,
                            "policyActionIds": ["b" * 64, "c" * 64]}]
    proof = restore.seal_inner_restored(journal, snapshot, inner,
                                        expected_quarantine_registry=registry)
    assert proof["scopeError"] == "fixture.multiple_interventions_unsupported"
    archived = constrained.read_constrained_receipt(journal, snapshot["requestId"])
    assert archived["modelActionId"] is None
    assert archived["modelPolicyActionIds"] == ["b" * 64, "c" * 64]


def test_provider_restore_posts_only_exact_original_rate_once(tmp_path):
    from test.subsystems.onprem.test_onprem_group_qer_provider import fixture as provider_fixture, Response
    from backend.onprem.policy.group_qer import GroupQerBlocked
    journal, registry, snapshot, _claim, original, _installed_receipt, inner, *_ = _installed(tmp_path)
    restore.seal_inner_restored(journal, snapshot, inner,
                                expected_quarantine_registry=registry)
    owner = snapshot["perUe"][0]
    intent = restore.begin_fixture_restore_intent(journal, snapshot, owner["supi"],
                                                  expected_quarantine_registry=registry)
    provider, _driver, opener, *_rest = provider_fixture()
    provider.adapter(tmp_path / "model-qer.db", lambda: snapshot,
                     {"event-2mbps": {"ul": 2000, "dl": 2000}})
    original_open = opener.open
    def fixed_open(request, timeout):
        if request.get_method() == "GET":
            return original_open(request, timeout)
        opener.requests.append(request)
        return Response(json.dumps(_response(owner, intent["rates"])).encode())
    opener.open = fixed_open
    batch = provider.begin_fixture_batch(journal, snapshot,
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry,
        phase="fixture_restore")
    with pytest.raises(GroupQerBlocked):
        provider.request_fixture_install(journal, snapshot, intent["intentId"],
            batch_authority=batch, expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry)
    assert not [request for request in opener.requests if request.get_method() == "POST"]
    result = provider.request_fixture_restore(journal, snapshot, intent["intentId"],
        batch_authority=batch, expected_config_sha256="a" * 64,
        expected_quarantine_registry=registry)
    assert result["rates"] == original["native"]["perUe"][0]["originalMbrKbps"]
    sent = [request for request in opener.requests if request.get_method() == "POST"]
    assert len(sent) == 1
    assert json.loads(sent[0].data)["uplinkMbrKbps"] == intent["rates"]["ul"]
    with pytest.raises(GroupQerBlocked):
        provider.request_fixture_restore(journal, snapshot, intent["intentId"],
            batch_authority=batch, expected_config_sha256="a" * 64,
            expected_quarantine_registry=registry)
    assert len([request for request in opener.requests if request.get_method() == "POST"]) == 1
    provider.end_fixture_batch(batch)


@pytest.mark.parametrize("preaccepted", [False, True])
def test_controller_restores_all_100_original_rates_and_replays_native(tmp_path, preaccepted):
    from backend.onprem.validation.controller import restore_constrained_fixture
    journal, registry, snapshot, claim, original, _installed_receipt, inner, proof, dumps = _installed(tmp_path)
    restore.seal_inner_restored(journal, snapshot, inner,
                                expected_quarantine_registry=registry)
    snapshot["actions"].append({"kind": "scenario_validation_track", "accepted": True,
                                "fixtureClaim": claim})
    if preaccepted:
        first = snapshot["perUe"][0]
        intent = restore.begin_fixture_restore_intent(
            journal, snapshot, first["supi"], expected_quarantine_registry=registry)
        restore.reserve_fixture_restore_dispatch(
            journal, snapshot, intent["intentId"], fresh_snapshot_reader=lambda: snapshot,
            expected_quarantine_registry=registry)
        restore.finish_fixture_restore_attempt(
            journal, snapshot, intent["intentId"], 200, _response(first, intent["rates"]))
        assert restore.accepted_restore_supis(journal, snapshot) == {first["supi"]}
    class Provider:
        sends = 0
        def begin_fixture_batch(self, *_args, **kwargs):
            assert kwargs["phase"] == "fixture_restore"
            self.pin = restore.create_restore_pin(journal, snapshot,
                expected_quarantine_registry=registry)
            return "private-restore-batch"
        def begin_fixture_restore_intent(self, path, current, supi, *,
                                         batch_authority, expected_quarantine_registry):
            assert batch_authority == "private-restore-batch"
            return restore.begin_fixture_restore_intent(path, current, supi,
                expected_quarantine_registry=expected_quarantine_registry,
                _pin=self.pin)
        def request_fixture_restore(self, path, current, intent_id, *, batch_authority,
                                    expected_config_sha256, expected_quarantine_registry):
            assert batch_authority == "private-restore-batch"
            dispatched = restore.reserve_fixture_restore_dispatch(
                path, current, intent_id, fresh_snapshot_reader=lambda: current,
                expected_quarantine_registry=expected_quarantine_registry,
                _pin=self.pin)
            owner = next(row for row in current["perUe"] if row["supi"] == dispatched["supi"])
            restore.finish_fixture_restore_attempt(path, current, intent_id, 200,
                                                    _response(owner, dispatched["rates"]))
            self.sends += 1
        def end_fixture_batch(self, authority):
            assert authority == "private-restore-batch"
        def native(self, current, *, _fixture_raw_sink):
            assert current is snapshot and self.sends == 100 - int(preaccepted)
            _fixture_raw_sink.update(deepcopy(dumps))
            return deepcopy(proof)
    provider = Provider()
    result = restore_constrained_fixture(provider, journal, lambda: snapshot, claim,
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry,
        check_cancel=lambda: None)
    assert provider.sends == 100 - int(preaccepted) and result["acceptedRestoreCount"] == 100
    record = constrained.read_constrained_receipt(journal, snapshot["requestId"])
    assert record["state"] == "original_restored" and record["writePossible"] is False
    assert record["originalRestoredNative"]["native"]["perUe"] == original["native"]["perUe"]
    assert len(record["acceptedSmfAttempts"]) == 200
    assert restore.restored_fixture_cleanup_clear(journal, {**snapshot, "stage": "cleaning"},
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry) is True
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        restore.restored_fixture_cleanup_clear(journal, {**snapshot, "stage": "measuring_result"},
            expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        restore.restored_fixture_cleanup_clear(journal,
            {**snapshot, "stage": "cleaning", "generation": snapshot["generation"] + 1},
            expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        restore.release_restored_fixture(journal, {**snapshot, "stage": "completed"},
            expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    completed = {**snapshot, "stage": "completed", "cleanupStatus": "verified"}
    released = restore.release_restored_fixture(journal, completed,
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry)
    assert released["state"] == "released"
    durable = constrained.read_constrained_receipt(journal, snapshot["requestId"])
    assert durable["state"] == "released"
    from scripts.onprem.verify_ai100_e2e import _constrained_claim
    if os.name == "posix":
        assert _constrained_claim(completed, durable, "a" * 64) == claim
    else:
        # The deployed verifier accepts the Linux registry path; this Windows
        # fixture deliberately uses a Windows-owned temporary directory.
        with pytest.raises(ValueError, match="manifest or owner claim"):
            _constrained_claim(completed, durable, "a" * 64)
    next_request = str(uuid4())
    assert constrained.claim_constrained(journal, {**snapshot, "requestId": next_request},
        expected_config_sha256="a" * 64, expected_quarantine_registry=registry) is None
    assert restore.release_restored_fixture(journal, completed,
        expected_config_sha256="a" * 64,
        expected_quarantine_registry=registry) == released
    with sqlite3.connect(constrained.fixture_path(journal)) as db:
        row = json.loads(db.execute("SELECT record FROM constrained_arms").fetchone()[0])
        row["originalRestoredNative"]["native"]["perUe"][0]["qers"][0]["mbrKbps"]["ul"] += 1
        db.execute("UPDATE constrained_arms SET record=?", (json.dumps(row),))
    with pytest.raises(constrained.ConstrainedFixtureBlocked):
        constrained.read_constrained_receipt(journal, snapshot["requestId"])
