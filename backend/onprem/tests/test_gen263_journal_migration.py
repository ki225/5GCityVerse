import hashlib
import sqlite3
from types import SimpleNamespace

import pytest

from backend.onprem.runtime.gen263_journal_migration import (
    _backup_and_migrate_locked, _controller_fence,
)
from backend.onprem.runtime.ue import EvidenceUnavailable, GenerationStore, UEController


def make_ledger(path):
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE generations (id INTEGER PRIMARY KEY, status TEXT)")
        db.execute("INSERT INTO generations VALUES (263, '{\"generation\":263}')")
    return hashlib.sha256(b'{"generation":263}').hexdigest()


def backup_and_migrate(path, backup, *, status_sha256):
    with _controller_fence(path):
        return _backup_and_migrate_locked(path, backup, status_sha256=status_sha256)


def test_exact_backup_precedes_journal_schema_and_is_not_overwritten(tmp_path):
    ledger, backup = tmp_path / "ue.db", tmp_path / "before.db"
    sha = make_ledger(ledger)
    result = backup_and_migrate(ledger, backup, status_sha256=sha)
    assert result["journalSchemaInstalled"] is True
    assert result["backupSha256"] == hashlib.sha256(backup.read_bytes()).hexdigest()
    with sqlite3.connect(backup) as db:
        assert db.execute("SELECT 1 FROM sqlite_master WHERE name='ue_exceptional_recoveries'").fetchone() is None
    with sqlite3.connect(ledger) as db:
        assert db.execute("SELECT 1 FROM sqlite_master WHERE name='ue_exceptional_recoveries'").fetchone() == (1,)
    with pytest.raises(EvidenceUnavailable):
        backup_and_migrate(ledger, backup, status_sha256=sha)


def test_bad_revision_has_no_backup_or_schema_mutation(tmp_path):
    ledger, backup = tmp_path / "ue.db", tmp_path / "before.db"
    make_ledger(ledger)
    with pytest.raises(EvidenceUnavailable, match="revision changed"):
        backup_and_migrate(ledger, backup, status_sha256="0" * 64)
    assert not backup.exists()
    with sqlite3.connect(ledger) as db:
        assert db.execute("SELECT 1 FROM sqlite_master WHERE name='ue_exceptional_recoveries'").fetchone() is None


def test_normal_store_startup_cannot_silently_migrate_live_gen263(tmp_path):
    ledger = tmp_path / "ue.db"
    make_ledger(ledger)
    before = ledger.read_bytes()
    with pytest.raises(EvidenceUnavailable, match="explicit backup"):
        GenerationStore(ledger)
    assert ledger.read_bytes() == before


def test_controller_running_but_database_idle_refuses_migration(tmp_path):
    ledger, backup = tmp_path / "ue.db", tmp_path / "before.db"
    sha = make_ledger(ledger)
    controller = UEController(SimpleNamespace(path=ledger, current=lambda: None,
                               assert_no_active_exceptional=lambda: None), adapter=object())
    controller.acquire()
    try:
        with pytest.raises(EvidenceUnavailable, match="controller still owns"):
            backup_and_migrate(ledger, backup, status_sha256=sha)
        assert not backup.exists()
        with sqlite3.connect(ledger) as db:
            assert db.execute("SELECT 1 FROM sqlite_master WHERE name='ue_exceptional_recoveries'").fetchone() is None
    finally:
        controller.release()


def test_gen263_schema_without_migration_intent_is_unknown_and_blocked(tmp_path):
    ledger = tmp_path / "ue.db"
    make_ledger(ledger)
    with sqlite3.connect(ledger) as db:
        db.execute("CREATE TABLE ue_exceptional_recoveries "
                   "(generation_id INTEGER PRIMARY KEY, plan_sha TEXT NOT NULL, "
                   "baseline_sha TEXT NOT NULL, phase TEXT NOT NULL, record TEXT NOT NULL)")
    before = ledger.read_bytes()
    with pytest.raises(EvidenceUnavailable, match="migration pending or unknown"):
        GenerationStore(ledger)
    assert ledger.read_bytes() == before
