import json
import sqlite3

import pytest

from backend.onprem.policy.policy_callback import CallbackStore


def test_auth_binding_and_replay(tmp_path):
    path = tmp_path / "cb.sqlite"
    store = CallbackStore(path, "x" * 32, ["10.1.0.2"])
    uri = "http://pcf:8000/npcf-policyauthorization/v1/app-sessions/owned"
    token = store.register("a1", "a" * 64)
    body = json.dumps({"evSubsUri": uri + "/events-subscription", "evNotifs": []}).encode()
    assert store.receive("10.1.0.2", "a1", token, body) == 409
    assert store.register("a1", "a" * 64, uri) == token
    assert store.receive("10.1.0.3", "a1", token, body) == 403
    assert store.receive("10.1.0.2", "a1", "wrong", body) == 403
    assert store.receive("10.1.0.2", "a1", token, b'{}') == 409
    assert store.receive("10.1.0.2", "a1", token, body) == 204
    restarted = CallbackStore(path, "x" * 32, ["10.1.0.2"])
    assert restarted.receive("10.1.0.2", "a1", token, body) == 204
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 1
    with pytest.raises(ValueError): store.register("a1", "b" * 64)
    with pytest.raises(ValueError): store.register("a1", "a" * 64, uri + "other")


def test_callback_malformed_and_size(tmp_path):
    store = CallbackStore(tmp_path / "cb.sqlite", "x" * 32, ["10.1.0.2"])
    token = store.register("a1", "a" * 64, "http://pcf/npcf-policyauthorization/v1/app-sessions/x")
    assert store.receive("10.1.0.2", "a1", token, b'invalid') == 400
    assert store.receive("10.1.0.2", "a1", token, b'x' * 65537) == 403
    with pytest.raises(ValueError): CallbackStore(tmp_path / "bad.sqlite", "short", ["10.1.0.2"])


def test_official_termination_correlates_lost_create_uri_not_cleanup(tmp_path):
    base = "http://pcf:8000/npcf-policyauthorization/v1"
    store = CallbackStore(tmp_path / "cb.sqlite", "x" * 32, ["10.1.0.2"], base)
    token = store.register("a1", "a" * 64)
    body = json.dumps({"termCause": "PDU_SESSION_TERMINATION", "resUri": base + "/app-sessions/assigned"}).encode()
    assert store.receive("10.1.0.2", "a1", token, body) == 204
    record = store.read("a1")
    assert record["uri"] == base + "/app-sessions/assigned"
    assert len(record["receipts"]) == 1 and "released" not in record
    wrong = json.dumps({"termCause": "PDU_SESSION_TERMINATION", "resUri": "http://evil/app-sessions/x"}).encode()
    assert store.receive("10.1.0.2", "a1", token, wrong) == 409
