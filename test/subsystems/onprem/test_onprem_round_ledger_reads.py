"""Real private SQLite transactions; no runtime DB or remote operation."""
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from copy import deepcopy
import json
import os
import sqlite3
from threading import Event, Thread

import pytest

from backend.onprem.evidence import batch_receipts
from backend.onprem.storage.rounds import RoundLedger
from backend.onprem.scenarios.contracts import idle_snapshot


ROUND = "00000000-0000-0000-0000-000000000090"


def ledger_fixture(path, journal="DELETE"):
    ledger = RoundLedger(path)
    snapshot = idle_snapshot()
    snapshot.update(roundId=ROUND, generation=90, sequence=1, stage="measuring_baseline")
    snapshot["actions"] = [dict(id="window", kind="traffic_window", token="a" * 32,
                               jobs=[dict(key="u00-ul")], shardIndex=0, shardCount=5)]
    with ledger.connection() as db:
        db.execute("INSERT INTO rounds(round_id,request_id,fingerprint,snapshot) VALUES(?,?,?,?)",
                   (ROUND, "synthetic", "synthetic", json.dumps(snapshot)))
    with sqlite3.connect(path) as db:
        assert db.execute(f"PRAGMA journal_mode={journal}").fetchone()[0] == journal.lower()
    diagnostics = {"observerNow": 1.0}
    diagnostics.update({name + suffix: None for name in
        ("startedAt", "finishedAt", "receiverStartedAt", "receiverFinishedAt") for suffix in ("Min", "Max")})
    ledger.batch_checkpoint(ROUND, 90, "a" * 32, [dict(key="u00-ul")], "native_postflight",
                            diagnostics, raw={"u00-ul": {"synthetic": True}})
    return ledger


def write_owner(db):
    snapshot = json.loads(db.execute("SELECT snapshot FROM rounds WHERE round_id=?", (ROUND,)).fetchone()[0])
    snapshot.update(generation=91, stage="cleaning")
    for action in snapshot["actions"]:
        db.execute("UPDATE batch_raw_receipts SET binding_sha=? WHERE action_id=?",
                   (batch_receipts.binding(snapshot, action), action["id"]))
    db.execute("UPDATE rounds SET snapshot=? WHERE round_id=?", (json.dumps(snapshot), ROUND))


@pytest.mark.parametrize("journal", ["DELETE", "WAL"])
def test_control_reader_does_not_take_writer_reservation_and_next_call_is_fresh(tmp_path, journal):
    ledger = ledger_fixture(tmp_path / "ledger.sqlite", journal)
    writer = sqlite3.connect(ledger.path, timeout=3)
    pool = ThreadPoolExecutor(max_workers=1)
    try:
        writer.execute("BEGIN IMMEDIATE")
        write_owner(writer)
        future = pool.submit(ledger.batch_control)
        if journal == "WAL":
            with pytest.raises(FutureTimeout): future.result(timeout=.1)
            writer.commit()
            result = future.result(timeout=2)
            assert result["generation"] == 91 and result["stage"] == "cleaning"
            return
        result = future.result(timeout=2)
        assert writer.in_transaction
        assert result["generation"] == 90 and result["stage"] == "measuring_baseline"
        writer.commit()
        assert ledger.batch_control()["generation"] == 91
        assert ledger.batch_control()["stage"] == "cleaning"
    finally:
        writer.rollback()
        writer.close()
        pool.shutdown(wait=True)


@pytest.mark.parametrize("journal", ["DELETE", "WAL"])
def test_exclusive_fence_blocks_reader_until_committed_owner_is_visible(tmp_path, journal):
    ledger = ledger_fixture(tmp_path / "ledger.sqlite", journal)
    writer = sqlite3.connect(ledger.path, timeout=3)
    pool = ThreadPoolExecutor(max_workers=1)
    started = Event()
    def read():
        started.set()
        return ledger.batch_control()
    try:
        writer.execute("BEGIN EXCLUSIVE")
        write_owner(writer)
        future = pool.submit(read)
        assert started.wait(2)
        with pytest.raises(FutureTimeout): future.result(timeout=.1)
        assert writer.in_transaction
        writer.commit()
        result = future.result(timeout=2)
        assert result["generation"] == 91 and result["stage"] == "cleaning"
    finally:
        writer.rollback()
        writer.close()
        pool.shutdown(wait=True)


def test_delete_mode_cannot_change_after_read_selection_before_projection(tmp_path, monkeypatch):
    ledger = ledger_fixture(tmp_path / "ledger.sqlite", "DELETE")
    original = batch_receipts.control_projection
    def projection(db, snapshot):
        with sqlite3.connect(ledger.path, timeout=.1) as other:
            with pytest.raises(sqlite3.OperationalError):
                other.execute("PRAGMA journal_mode=WAL").fetchone()
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
        return original(db, snapshot)
    with monkeypatch.context() as patch:
        patch.setattr(batch_receipts, "control_projection", projection)
        assert ledger.batch_control()["generation"] == 90
    # The mode-change refusal was the active read lock, not a new policy gate.
    with sqlite3.connect(ledger.path) as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"


@pytest.mark.parametrize("journal", ["DELETE", "WAL"])
def test_snapshot_and_raw_reference_metadata_share_one_read_transaction(tmp_path, monkeypatch, journal):
    ledger = ledger_fixture(tmp_path / "ledger.sqlite", journal)
    started, written, committed = Event(), Event(), Event()
    errors, threads = [], []
    original = batch_receipts.control_projection
    def writer():
        try:
            with sqlite3.connect(ledger.path, timeout=3) as db:
                started.set()
                db.execute("BEGIN IMMEDIATE")
                write_owner(db)
                written.set()
            committed.set()
        except BaseException as exc:
            errors.append(type(exc).__name__)
            written.set()
    def projection(db, snapshot):
        assert db.in_transaction and db.execute("PRAGMA query_only").fetchone()[0] == 1
        thread = Thread(target=writer)
        threads.append(thread)
        thread.start()
        assert started.wait(2)
        if journal == "WAL":
            # The fallback deliberately serializes with the other writer.
            assert not written.wait(.1)
        else:
            assert written.wait(2)
        assert snapshot["generation"] == 90
        return original(db, snapshot)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(batch_receipts, "control_projection", projection)
            assert ledger.batch_control()["generation"] == 90
    finally:
        for thread in threads:
            thread.join(4)
            assert not thread.is_alive()
    assert not errors and committed.is_set()
    assert ledger.batch_control()["generation"] == 91


@pytest.mark.parametrize("fault", ["schema", "sha", "missing-row", "binding", "duplicate", "inline"])
def test_control_read_keeps_malformed_raw_references_fail_closed(tmp_path, fault):
    ledger = ledger_fixture(tmp_path / "ledger.sqlite")
    with ledger.connection() as db:
        snapshot = json.loads(db.execute("SELECT snapshot FROM rounds WHERE round_id=?", (ROUND,)).fetchone()[0])
        action = snapshot["actions"][0]
        if fault == "schema": action["workerDiagnostics"]["rawRecordsRef"]["schema"] = "unknown"
        if fault == "sha": action["workerDiagnostics"]["rawRecordsRef"]["sha256"] = "f" * 64
        if fault == "missing-row": db.execute("DELETE FROM batch_raw_receipts WHERE action_id=?", (action["id"],))
        if fault == "binding": db.execute("UPDATE batch_raw_receipts SET binding_sha=?", ("f" * 64,))
        if fault == "duplicate": snapshot["actions"].append(deepcopy(action))
        if fault == "inline": action["workerDiagnostics"]["rawRecords"] = {}
        db.execute("UPDATE rounds SET snapshot=? WHERE round_id=?", (json.dumps(snapshot), ROUND))
    with pytest.raises(ValueError): ledger.batch_control()


@pytest.mark.parametrize("filename", ["ledger with spaces.sqlite", "ledger#hash.sqlite", "ledger?query.sqlite"])
def test_read_uri_quotes_special_path_characters(tmp_path, filename):
    if os.name == "nt" and "?" in filename:
        pytest.skip("Windows filesystem forbids '?' filenames; covered on Linux")
    ledger = ledger_fixture(tmp_path / filename)
    assert ledger.batch_control()["generation"] == 90


def test_missing_read_ledger_is_not_created(tmp_path):
    ledger = RoundLedger.__new__(RoundLedger)
    ledger.path = tmp_path / "missing.sqlite"
    with pytest.raises(sqlite3.OperationalError): ledger.batch_control()
    assert not ledger.path.exists()


def test_read_exception_rolls_back_closes_and_preserves_error(tmp_path):
    ledger = ledger_fixture(tmp_path / "ledger.sqlite")
    sentinel = RuntimeError("synthetic read failure")
    with pytest.raises(RuntimeError) as caught:
        with ledger._read_connection() as db:
            assert db.in_transaction
            raise sentinel
    assert caught.value is sentinel
    with pytest.raises(sqlite3.ProgrammingError): db.execute("SELECT 1")
    assert ledger.batch_control()["generation"] == 90


def test_read_context_prohibits_writes_and_keeps_writer_connection_functional(tmp_path):
    ledger = ledger_fixture(tmp_path / "ledger.sqlite")
    with pytest.raises(sqlite3.OperationalError):
        with ledger._read_connection() as db:
            db.execute("UPDATE rounds SET released=1")
    with pytest.raises(sqlite3.ProgrammingError): db.execute("SELECT 1")
    with ledger.connection() as writer:
        write_owner(writer)
    assert ledger.batch_control()["generation"] == 91


def test_query_only_is_set_before_explicit_begin_and_metadata_reads(tmp_path, monkeypatch):
    ledger = ledger_fixture(tmp_path / "ledger.sqlite")
    original = sqlite3.connect
    seen = []
    def connect(*args, **kwargs):
        db = original(*args, **kwargs)
        db.set_trace_callback(seen.append)
        assert kwargs.get("uri") is True and args[0].endswith("?mode=ro")
        return db
    monkeypatch.setattr(sqlite3, "connect", connect)
    assert ledger.batch_control()["generation"] == 90
    assert seen[:2] == ["PRAGMA query_only=ON", "BEGIN"]
    assert seen[-1] == "COMMIT"
