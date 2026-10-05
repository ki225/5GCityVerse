"""Explicit offline gen263 journal backup and schema migration.

Never called by read-only preflight or normal GenerationStore construction.
The operator must first stop the controller and supply the reviewed status SHA.
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import sqlite3

from backend.onprem.runtime.ue import EvidenceUnavailable


@contextmanager
def _controller_fence(path: Path):
    """Same byte lock as UEController.acquire; hold through backup and commit."""
    handle = open(str(path) + ".lock", "a+b")
    try:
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
    except OSError:
        handle.close()
        raise EvidenceUnavailable("UE controller still owns gen263 ledger") from None
    try:
        yield
    finally:
        handle.close()


def _backup_and_migrate_locked(path: Path, backup: Path, *, status_sha256: str,
                               owner: str = "cityverse.gen263-controlled-migration/v1"):
    if not owner or len(owner) > 128 or not owner.isascii():
        raise EvidenceUnavailable("Migration owner identity unavailable")
    with sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True) as source:
        before_version = source.execute("PRAGMA data_version").fetchone()[0]
        row = source.execute("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
        if (row is None or row[0] != 263
                or hashlib.sha256(row[1].encode()).hexdigest() != status_sha256):
            raise EvidenceUnavailable("Pinned gen263 ledger revision changed")
        try:
            fd = os.open(backup, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            raise EvidenceUnavailable("Exact backup target already exists") from None
        os.close(fd)
        try:
            with sqlite3.connect(backup) as target:
                source.backup(target)
            with backup.open("r+b") as stream:
                os.fsync(stream.fileno())
            backup_sha = hashlib.sha256(backup.read_bytes()).hexdigest()
            with sqlite3.connect(path, timeout=5) as writer:
                writer.execute("BEGIN IMMEDIATE")
                current = writer.execute("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
                after_version = source.execute("PRAGMA data_version").fetchone()[0]
                if (current != row or after_version != before_version
                        or writer.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                          "AND name='ue_exceptional_recoveries'").fetchone()):
                    raise EvidenceUnavailable("Ledger changed since backup or journal already installed")
                writer.execute("CREATE TABLE ue_exceptional_recoveries "
                               "(generation_id INTEGER PRIMARY KEY, plan_sha TEXT NOT NULL, "
                               "baseline_sha TEXT NOT NULL, phase TEXT NOT NULL, record TEXT NOT NULL)")
                # The schema and its blocking migration intent commit together.
                # A crash before an external receipt is durable leaves pending,
                # which GenerationStore and read-only planning both reject.
                writer.execute("CREATE TABLE ue_gen263_migration "
                               "(generation_id INTEGER PRIMARY KEY, state TEXT NOT NULL, "
                               "owner TEXT NOT NULL, status_sha TEXT NOT NULL, "
                               "backup_path TEXT NOT NULL, backup_sha TEXT NOT NULL, "
                               "receipt_sha TEXT)")
                writer.execute("INSERT INTO ue_gen263_migration VALUES (263,'pending',?,?,?,?,NULL)",
                               (owner, status_sha256,
                                str(backup), backup_sha))
            return {"generation": 263, "statusSha256": status_sha256,
                    "backupSha256": backup_sha, "owner": owner,
                    "journalSchemaInstalled": True, "migrationState": "pending"}
        except Exception:
            # Preserve the backup even when the migration fails. It is evidence.
            raise


def _complete_migration_locked(path: Path, backup: Path, receipt: Path, *,
                               owner: str, status_sha256: str, backup_sha256: str,
                               receipt_sha256: str):
    """CAS pending to complete only after a durable exact external receipt."""
    with sqlite3.connect(path, timeout=5) as db:
        db.execute("BEGIN IMMEDIATE")
        # Recheck the external evidence after obtaining SQLite's write lock,
        # immediately before the state transition. The controller OS lock is
        # held by the caller; later arbitrary filesystem tampering is detected
        # by GenerationStore and read-only preflight on every use.
        if (backup.is_symlink() or receipt.is_symlink()
                or not backup.is_file() or not receipt.is_file()
                or hashlib.sha256(backup.read_bytes()).hexdigest() != backup_sha256
                or hashlib.sha256(receipt.read_bytes()).hexdigest() != receipt_sha256):
            raise EvidenceUnavailable("Migration backup or receipt changed")
        row = db.execute("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
        migration = db.execute("SELECT state,owner,status_sha,backup_path,backup_sha,receipt_sha "
                               "FROM ue_gen263_migration WHERE generation_id=263").fetchone()
        if (row is None or row[0] != 263
                or hashlib.sha256(row[1].encode()).hexdigest() != status_sha256
                or migration != ("pending", owner, status_sha256, str(backup),
                                 backup_sha256, None)):
            raise EvidenceUnavailable("Migration intent or gen263 status changed")
        db.execute("UPDATE ue_gen263_migration SET state='complete',receipt_sha=? "
                   "WHERE generation_id=263 AND state='pending' AND owner=?",
                   (receipt_sha256, owner))
