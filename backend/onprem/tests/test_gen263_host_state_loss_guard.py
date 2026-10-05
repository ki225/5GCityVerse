"""Offline GenerationStore/controller host-loss guard; never opens lab state."""
import asyncio
import hashlib
import json
import multiprocessing
import os
import sqlite3
import threading
import time

import pytest

from backend.onprem.runtime.gen263_host_state_loss import HostStateLossCandidate
from backend.onprem.runtime.ue import EvidenceUnavailable, GenerationStore, SLICES, UEController
from backend.onprem.runtime import ue as ue_module
from backend.onprem.tests.test_gen263_host_state_loss import OfflineFakeVerifier, _evidence, _reserve


def _hold_lock_in_other_process(path, ready, release):
    with open(path + ".lock", "a+b") as handle:
        if os.name == "nt":
            import msvcrt
            handle.seek(0)
            if not handle.read(1):
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        ready.set()
        release.wait(5)


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _fixture(tmp_path):
    path = tmp_path / "ledger.sqlite"
    store = GenerationStore(path)
    backup = tmp_path / "migration.sqlite"
    receipt = backup.with_suffix(".receipt.json")
    backup.write_bytes(b"pinned backup")
    receipt.write_bytes(b'{"receipt":"complete"}')
    status = {"generation": 263, "requested": 500, "registered": 500,
              "pduEstablished": 498, "trafficVerified": 498,
              "status": "establishing_pdu"}
    raw = json.dumps(status, separators=(",", ":"))
    baseline_sha = _sha(raw.encode())
    with sqlite3.connect(path) as db:
        db.execute("INSERT INTO generations(id,desired,allocation,created,status) "
                   "VALUES (263,?,?,?,?)",
                   (json.dumps(dict.fromkeys(SLICES, 125)), "[]", 1.0, raw))
        db.execute("CREATE TABLE ue_gen263_migration "
                   "(generation_id INTEGER PRIMARY KEY,state TEXT,status_sha TEXT,"
                   "backup_path TEXT,backup_sha TEXT,receipt_sha TEXT)")
        db.execute("INSERT INTO ue_gen263_migration VALUES (263,'complete',?,?,?,?)",
                   (baseline_sha, str(backup), _sha(backup.read_bytes()),
                    _sha(receipt.read_bytes())))
    candidate = HostStateLossCandidate(path, status_sha=baseline_sha,
                                       evidence_verifier=OfflineFakeVerifier())
    return store, candidate, raw


def _journal(store):
    with sqlite3.connect(store.path) as db:
        return db.execute("SELECT phase,record FROM ue_host_state_loss_reconciliations "
                          "WHERE generation_id=263").fetchone()


def test_pending_blocks_startup_acquire_request_save_and_reconcile(tmp_path):
    store, candidate, raw = _fixture(tmp_path)
    _reserve(candidate)
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss intent"):
        GenerationStore(store.path)
    controller = UEController(store, adapter=object())
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss intent"):
        controller.acquire()
    assert controller._process_lock is None
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss intent"):
        store.request(dict.fromkeys(SLICES, 0))
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss intent"):
        store.save({"generation": 263, "status": "established"})
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss intent"):
        asyncio.run(controller.reconcile())
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT COUNT(*) FROM generations").fetchone() == (1,)
        assert db.execute("SELECT status FROM generations WHERE id=263").fetchone() == (raw,)


@pytest.mark.parametrize("phase", ["zero_verified", "blocked", "unknown", "pending"])
def test_nonterminal_or_unknown_phase_remains_blocked(tmp_path, phase):
    store, candidate, _ = _fixture(tmp_path)
    _reserve(candidate)
    with sqlite3.connect(store.path) as db:
        db.execute("UPDATE ue_host_state_loss_reconciliations SET phase=?", (phase,))
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss intent"):
        store.request(dict.fromkeys(SLICES, 0))


def test_partial_journal_or_schema_blocks_and_rolls_back(tmp_path):
    store, candidate, raw = _fixture(tmp_path)
    _reserve(candidate)
    with sqlite3.connect(store.path) as db:
        db.execute("DELETE FROM ue_host_state_loss_reconciliations")
    with pytest.raises(EvidenceUnavailable, match="intent missing"):
        store.request(dict.fromkeys(SLICES, 0))
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT COUNT(*) FROM generations").fetchone() == (1,)
        assert db.execute("SELECT status FROM generations WHERE id=263").fetchone() == (raw,)


def test_external_intent_survives_db_table_rollback(tmp_path):
    store, candidate, raw = _fixture(tmp_path)
    _reserve(candidate)
    with sqlite3.connect(store.path) as db:
        db.execute("DROP TABLE ue_host_state_loss_reconciliations")
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss"):
        GenerationStore(store.path)
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss"):
        store.request(dict.fromkeys(SLICES, 0))
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT COUNT(*) FROM generations").fetchone() == (1,)
        assert db.execute("SELECT status FROM generations WHERE id=263").fetchone() == (raw,)


def test_anchor_only_failure_and_journal_without_anchor_both_block(tmp_path):
    store, candidate, _ = _fixture(tmp_path)
    anchor = store.path.with_name(store.path.name + ".host-loss-intent.json")
    with sqlite3.connect(store.path) as db:
        db.execute("CREATE TABLE ue_host_state_loss_reconciliations "
                   "(generation_id INTEGER PRIMARY KEY,phase TEXT,owner TEXT,"
                   "baseline_sha TEXT,record TEXT)")
        db.execute("CREATE TRIGGER fail_host_intent BEFORE INSERT ON "
                   "ue_host_state_loss_reconciliations BEGIN SELECT RAISE(ABORT,'fault'); END")
    with pytest.raises(sqlite3.IntegrityError):
        _reserve(candidate)
    assert anchor.is_file()  # fsynced before SQLite failure; never removed
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss"):
        GenerationStore(store.path)
    with sqlite3.connect(store.path) as db:
        db.execute("DROP TRIGGER fail_host_intent")
        db.execute("DROP TABLE ue_host_state_loss_reconciliations")
    with pytest.raises(EvidenceUnavailable, match="external intent exists"):
        store.request(dict.fromkeys(SLICES, 0))


def test_journal_with_missing_or_drifted_anchor_blocks(tmp_path):
    store, candidate, _ = _fixture(tmp_path)
    _reserve(candidate)
    anchor = store.path.with_name(store.path.name + ".host-loss-intent.json")
    before = anchor.read_bytes()
    anchor.write_bytes(b"{}")
    with pytest.raises(EvidenceUnavailable, match="anchor drift"):
        store.request(dict.fromkeys(SLICES, 0))
    anchor.write_bytes(before)
    anchor.unlink()
    with pytest.raises(EvidenceUnavailable, match="missing external intent anchor"):
        store.request(dict.fromkeys(SLICES, 0))


@pytest.mark.parametrize("survivor", ["anchor_only", "journal_only"])
def test_exceptional_writers_reject_partial_host_intent(tmp_path, survivor):
    store, candidate, raw = _fixture(tmp_path)
    _reserve(candidate)
    anchor = store.path.with_name(store.path.name + ".host-loss-intent.json")
    with sqlite3.connect(store.path) as db:
        if survivor == "anchor_only":
            db.execute("DROP TABLE ue_host_state_loss_reconciliations")
        else:
            anchor.unlink()
    original_sha = _sha(raw.encode())
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss"):
        store.reserve_exceptional(generation=263, status_sha256=original_sha,
                                  plan_sha256="p" * 64, record={})
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT COUNT(*) FROM ue_exceptional_recoveries").fetchone() == (0,)
        db.execute("INSERT INTO ue_exceptional_recoveries "
                   "(generation_id,plan_sha,baseline_sha,phase,record) "
                   "VALUES (263,?,?,?,?)", ("p" * 64, original_sha, "zero_verified", "{}"))
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss"):
        store.exceptional_step(generation=263, plan_sha256="p" * 64,
                               expected_phase="zero_verified", phase="blocked", receipt={})
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss"):
        store.exceptional_complete(generation=263, plan_sha256="p" * 64, proof={})
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT phase FROM ue_exceptional_recoveries").fetchone() == ("zero_verified",)
        assert db.execute("SELECT status FROM generations WHERE id=263").fetchone() == (raw,)


def test_external_anchor_forbids_empty_ledger_bootstrap(tmp_path):
    store, candidate, _ = _fixture(tmp_path)
    _reserve(candidate)
    with sqlite3.connect(store.path) as db:  # isolated fake of empty-schema restore
        for table in ("generations", "ue_reconciliation_watchdogs",
                      "ue_exceptional_recoveries", "ue_gen263_migration",
                      "ue_host_state_loss_reconciliations"):
            db.execute("DROP TABLE " + table)
    with pytest.raises(EvidenceUnavailable, match="Host-state-loss external intent"):
        GenerationStore(store.path)
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT name FROM sqlite_master WHERE type='table' "
                          "AND name NOT LIKE 'sqlite_%'").fetchall() == []


def _terminal(tmp_path):
    store, candidate, raw = _fixture(tmp_path)
    _reserve(candidate)
    host, first, second = _evidence()
    proof = candidate.verify_zero(owner="reviewer-1", host_attestation=host,
                                  first=first, second=second)
    payload = {"schemaVersion": "cityverse.host-state-loss-operator-review/v1",
               "operator": "independent-operator-2", "intentOwner": "reviewer-1",
               "approved": True, "zeroProofSha256": proof,
               "originalStatusSha256": candidate.status_sha,
               "hostReceiptSha256": host["receiptSha256"]}
    review_sha = _sha(_canonical(payload))
    directory = store.path.parent / "host-loss-review"
    directory.mkdir()
    review = directory / (review_sha + ".json")
    review.write_bytes(_canonical(payload))
    acknowledgement = {"operator": "independent-operator-2", "approved": True,
                       "zeroProofSha256": proof, "reviewReceiptSha256": review_sha,
                       "reviewReceiptPath": str(review)}
    candidate.terminal(owner="reviewer-1", proof_sha=proof,
                       acknowledgement=acknowledgement)
    return store, candidate, raw, review


def test_terminal_requires_full_proof_and_preserves_failed_status(tmp_path):
    store, _, _, _ = _terminal(tmp_path)
    assert GenerationStore(store.path).current()["result"]["recoveryMode"] == "host-state-loss"
    current = store.current()
    store.save({"generation": 263, "status": "established"})
    assert store.current()["result"] == current["result"]
    with pytest.raises(EvidenceUnavailable, match="release verifier not installed"):
        store.request(dict.fromkeys(SLICES, 0))


def _release(store, monkeypatch, *, commit=True):
    verifier_sha = "f" * 64
    monkeypatch.setattr(ue_module, "HOST_LOSS_RELEASE_VERIFIER_SHA256", verifier_sha)
    with sqlite3.connect(store.path) as db:
        record = json.loads(db.execute("SELECT record FROM ue_host_state_loss_reconciliations").fetchone()[0])
        terminal_raw = db.execute("SELECT status FROM generations WHERE id=263").fetchone()[0]
    proof = record["zeroProofSha256"]
    observed = time.time()
    observation = {"nativeZero": True, "podUidFence": "offline-fake-only"}
    preflight = {"schemaVersion": "cityverse.host-loss-native-preflight/v1",
                 "source": "direct-native-post-terminal/v1", "generation": 263,
                 "clusterUid": "39f0de2a-9987-4fe2-b6b7-4b6ee9cf3436",
                 "terminalStatusSha256": _sha(terminal_raw.encode()),
                 "zeroProofSha256": proof, "observedAt": observed,
                 "observation": observation, "nativeObservationSha256": _sha(_canonical(observation))}
    pre_sha = _sha(_canonical(preflight))
    pre_dir = store.path.parent / "host-loss-preflight"
    pre_dir.mkdir(exist_ok=True)
    pre_path = pre_dir / (pre_sha + ".json")
    pre_path.write_bytes(_canonical(preflight))
    operator = {"schemaVersion": "cityverse.host-loss-operator-release/v1",
                "operator": "release-operator-3", "intentOwner": "reviewer-1",
                "approved": True, "preflightReceiptSha256": pre_sha,
                "zeroProofSha256": proof,
                "terminalStatusSha256": _sha(terminal_raw.encode())}
    op_sha = _sha(_canonical(operator))
    op_dir = store.path.parent / "host-loss-release"
    op_dir.mkdir(exist_ok=True)
    op_path = op_dir / (op_sha + ".json")
    op_path.write_bytes(_canonical(operator))
    class OfflineReleaseVerifier:
        provenance_sha256 = verifier_sha
        def verify_preflight(self, receipt):
            assert receipt == preflight
        def verify_operator_release(self, receipt, *, preflight_sha):
            assert receipt == operator and preflight_sha == pre_sha
    verifier = OfflineReleaseVerifier()
    if commit:
        store.commit_host_release(preflight_path=pre_path, operator_path=op_path,
                                  verifier=verifier)
    return pre_path, op_path, verifier


def test_release_gate_requires_pinned_verifier_and_durable_receipts(tmp_path, monkeypatch):
    store, _, _, _ = _terminal(tmp_path)
    with pytest.raises(EvidenceUnavailable, match="release verifier not installed"):
        store.commit_host_release(preflight_path=tmp_path / "missing",
                                  operator_path=tmp_path / "missing", verifier=object())
    pre_path, op_path, verifier = _release(store, monkeypatch)
    controller = UEController(store, adapter=object())
    created = asyncio.run(controller.request(dict.fromkeys(SLICES, 0)))
    assert created["generation"] > 263
    with pytest.raises(EvidenceUnavailable, match="one-shot"):
        store.commit_host_release(preflight_path=pre_path, operator_path=op_path,
                                  verifier=verifier)
    pre_path.write_bytes(b"drifted")
    with pytest.raises(EvidenceUnavailable, match="preflight/operator release unavailable"):
        store.request(dict.fromkeys(SLICES, 1))


def test_release_cas_respects_controller_os_lock_and_rolls_back(tmp_path, monkeypatch):
    store, _, _, _ = _terminal(tmp_path)
    pre_path, op_path, verifier = _release(store, monkeypatch, commit=False)
    controller = UEController(store, adapter=object())
    controller.acquire()
    try:
        with pytest.raises(EvidenceUnavailable, match="controller owns"):
            store.commit_host_release(preflight_path=pre_path,
                                      operator_path=op_path, verifier=verifier)
        assert "release" not in json.loads(_journal(store)[1])
    finally:
        controller.release()
    store.commit_host_release(preflight_path=pre_path,
                              operator_path=op_path, verifier=verifier)
    assert "release" in json.loads(_journal(store)[1])


def test_release_rejects_lock_held_by_separate_process(tmp_path, monkeypatch):
    store, _, _, _ = _terminal(tmp_path)
    pre_path, op_path, verifier = _release(store, monkeypatch, commit=False)
    ctx = multiprocessing.get_context("spawn")
    ready, release = ctx.Event(), ctx.Event()
    child = ctx.Process(target=_hold_lock_in_other_process,
                        args=(str(store.path), ready, release))
    child.start()
    try:
        assert ready.wait(5)
        with pytest.raises(EvidenceUnavailable, match="controller owns"):
            store.commit_host_release(preflight_path=pre_path,
                                      operator_path=op_path, verifier=verifier)
        assert "release" not in json.loads(_journal(store)[1])
    finally:
        release.set()
        child.join(timeout=5)
        if child.is_alive():
            child.terminate()
            child.join(timeout=2)
    assert child.exitcode == 0


def test_terminal_reconcile_does_not_run_old_generation_cleanup(tmp_path):
    store, _, _, _ = _terminal(tmp_path)
    class Driver:
        def cleanup(self, *_args):
            raise AssertionError("terminal cannot trigger old gen263 cleanup")
    controller = UEController(store, adapter=object(), driver=Driver())
    result = asyncio.run(controller.reconcile())
    assert result["status"] == "verification_unavailable"
    assert "fresh backend preflight" in result["errors"][0]
    assert store.current()["result"]["status"] == "failed"


def test_waiting_writer_rechecks_host_intent_after_sqlite_lock(tmp_path):
    store, candidate, raw = _fixture(tmp_path)
    _reserve(candidate)
    started = threading.Event()
    result = []
    def request_after_lock():
        started.set()
        try:
            store.request(dict.fromkeys(SLICES, 0))
            result.append("unexpected-success")
        except EvidenceUnavailable:
            result.append("blocked")
    with sqlite3.connect(store.path) as holder:
        holder.execute("BEGIN IMMEDIATE")
        worker = threading.Thread(target=request_after_lock)
        worker.start()
        assert started.wait(timeout=1)
        time.sleep(0.05)
        assert not result
    worker.join(timeout=2)
    assert not worker.is_alive() and result == ["blocked"]
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT COUNT(*) FROM generations").fetchone() == (1,)
        assert db.execute("SELECT status FROM generations WHERE id=263").fetchone() == (raw,)


@pytest.mark.parametrize("drift", ["missing_receipt", "receipt_content", "proof", "terminal_hash",
                                  "operator", "status", "migration_backup"])
def test_terminal_drift_blocks_new_generation(tmp_path, drift):
    store, _, _, review = _terminal(tmp_path)
    with sqlite3.connect(store.path) as db:
        record = json.loads(db.execute("SELECT record FROM ue_host_state_loss_reconciliations").fetchone()[0])
        if drift == "missing_receipt":
            review.unlink()
        elif drift == "receipt_content":
            review.write_text("{}", encoding="utf-8")
        elif drift == "proof":
            record["firstSnapshot"]["uePods"] = 1
        elif drift == "terminal_hash":
            record["terminalReceipt"]["terminalStatusSha256"] = "0" * 64
        elif drift == "operator":
            record["terminalReceipt"]["acknowledgement"]["operator"] = "reviewer-1"
        elif drift == "status":
            status = json.loads(db.execute("SELECT status FROM generations WHERE id=263").fetchone()[0])
            status["pduEstablished"] = 500
            db.execute("UPDATE generations SET status=? WHERE id=263", (json.dumps(status),))
        elif drift == "migration_backup":
            backup = db.execute("SELECT backup_path FROM ue_gen263_migration").fetchone()[0]
            with open(backup, "wb") as file:
                file.write(b"changed")
        if drift in {"proof", "terminal_hash", "operator"}:
            db.execute("UPDATE ue_host_state_loss_reconciliations SET record=?",
                       (json.dumps(record),))
    with pytest.raises(EvidenceUnavailable):
        store.request(dict.fromkeys(SLICES, 0))
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT COUNT(*) FROM generations").fetchone() == (1,)
