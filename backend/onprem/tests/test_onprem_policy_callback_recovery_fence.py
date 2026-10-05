import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from backend.onprem.api.policy_callback_asgi import create_app
from backend.onprem.policy.policy_callback import CallbackStore, RecoveryFenced
from backend.onprem.tests.test_onprem_policy_callback_asgi import invoke


POD_UID = "11111111-2222-3333-4444-555555555555"
BASE = "http://pcf:8080/npcf-policyauthorization/v1"


def store(path, *, fenced=False, uid=POD_UID):
    return CallbackStore(path, "s" * 40, ["127.0.0.1"], BASE,
                         recovery_fence=fenced, pod_uid=uid)


def test_closed_before_listener_receipt_and_writer_lock(tmp_path):
    path = tmp_path / "callback.sqlite"
    store(path).close()
    closed = store(path, fenced=True)
    try:
        app = create_app(closed, "m" * 40)
        code, payload = invoke(app, "/internal/recovery-fence", method="GET")
        receipt = json.loads(payload)
        assert code == 200
        assert receipt["podUid"] == POD_UID
        assert receipt["readWriteFence"] == "active"
        assert receipt["inFlight"] == receipt["actions"] == receipt["receipts"] == 0
        assert receipt["atomicSnapshot"] is True
        assert receipt["journalSha256"] == hashlib.sha256(b"[[],[]]").hexdigest()
        assert invoke(app, "/internal/recovery-fence", peer="10.1.1.1", method="GET")[0] == 403
        assert invoke(app, "/admin/actions/a1", headers=[(b"authorization", b"Bearer " + b"m" * 40)])[0] == 503
        assert invoke(app, "/notifications/a1/token")[0] == 503
        with pytest.raises(RecoveryFenced):
            closed.register("a1", "a" * 64)
        assert closed.receive("127.0.0.1", "a1", "token", b"{}") == 503
        with sqlite3.connect(path, timeout=0) as external:
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                external.execute("BEGIN IMMEDIATE")
        assert closed.fence_receipt()["fenceEpoch"] == receipt["fenceEpoch"]
    finally:
        closed.close()


def test_concurrent_write_requests_and_lock_loss_fail_closed(tmp_path):
    path = tmp_path / "callback.sqlite"
    store(path).close()
    closed = store(path, fenced=True)
    try:
        with ThreadPoolExecutor(max_workers=12) as pool:
            results = list(pool.map(lambda _: closed.receive("127.0.0.1", "a1", "token", b"{}"), range(60)))
            assert results == [503] * 60
            errors = list(pool.map(lambda _: _register_fenced(closed), range(60)))
            assert errors == [True] * 60
        assert closed.fence_receipt()["actions"] == 0
        epoch = closed.fence_receipt()["fenceEpoch"]
    finally:
        closed.close()
    with pytest.raises(RuntimeError, match="lost"):
        closed.fence_receipt()
    restarted = store(path, fenced=True, uid="aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
    try:
        assert restarted.fence_receipt()["fenceEpoch"] != epoch
        assert restarted.fence_receipt()["podUid"] != POD_UID
    finally:
        restarted.close()


def _register_fenced(closed):
    try:
        closed.register("a1", "a" * 64)
    except RecoveryFenced:
        return True
    return False


def test_recovery_requires_existing_exact_schema_and_uid(tmp_path):
    path = tmp_path / "callback.sqlite"
    with pytest.raises(ValueError, match="existing"):
        store(path, fenced=True)
    assert not path.exists()
    sqlite3.connect(path).close()
    with pytest.raises(ValueError, match="tables"):
        store(path, fenced=True)
    assert sqlite3.connect(path).execute("SELECT count(*) FROM sqlite_master").fetchone()[0] == 0
    store(path).close()
    with pytest.raises(ValueError, match="Pod UID"):
        store(path, fenced=True, uid="stale")


def test_existing_nonzero_journal_is_reported_not_erased(tmp_path):
    path = tmp_path / "callback.sqlite"
    active = store(path)
    active.register("owned", "a" * 64)
    closed = store(path, fenced=True)
    try:
        receipt = closed.fence_receipt()
        assert receipt["actions"] == 1 and receipt["receipts"] == 0
        assert closed.read("owned")["fingerprint"] == "a" * 64
    finally:
        closed.close()


def test_transaction_release_cannot_replay_active_fence_receipt(tmp_path):
    path = tmp_path / "callback.sqlite"
    store(path).close()
    closed = store(path, fenced=True)
    try:
        prior = closed.fence_receipt()
        closed._fence_db.rollback()  # Fault injection: transaction released while process stays alive.
        with pytest.raises(RuntimeError, match="lost"):
            closed.fence_receipt()
        replacement = store(path, fenced=True, uid="aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
        try:
            assert prior["fenceEpoch"] != replacement.fence_receipt()["fenceEpoch"]
        finally:
            replacement.close()
    finally:
        closed.close()
