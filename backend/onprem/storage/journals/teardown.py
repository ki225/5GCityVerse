"""Durable native teardown command reservations and outcome receipts."""
from __future__ import annotations
from contextlib import contextmanager
from dataclasses import asdict
import json
import time

from backend.onprem.storage.core.connection import Journal
from backend.onprem.storage.core.connection import ensure_schema
from backend.onprem.storage.core.codec import dumps


SCHEMA = (
    'CREATE TABLE IF NOT EXISTS owned_teardown_operations_v2 (operation_id TEXT PRIMARY KEY,authority TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS owned_teardown_targets_v2 (operation_id TEXT NOT NULL,target_id TEXT NOT NULL,digest TEXT NOT NULL,value TEXT NOT NULL,PRIMARY KEY(operation_id,target_id))',
    'CREATE TABLE IF NOT EXISTS owned_teardown_commands_v2 (operation_id TEXT NOT NULL,target_id TEXT NOT NULL,kind TEXT NOT NULL,resource TEXT NOT NULL,status TEXT NOT NULL,value TEXT NOT NULL,PRIMARY KEY(operation_id,target_id,kind,resource))',
    'CREATE TABLE IF NOT EXISTS owned_teardown_drain_bindings_v1 (operation_id TEXT PRIMARY KEY,baseline TEXT NOT NULL,stop_receipt TEXT)',
    'CREATE TABLE IF NOT EXISTS owned_teardown_terminal_v1 (target_digest TEXT PRIMARY KEY,observed_at REAL NOT NULL)',
    'CREATE TABLE IF NOT EXISTS owned_teardown_nas_v1 (target_digest TEXT PRIMARY KEY,status TEXT NOT NULL)',
)


class TeardownJournal(Journal):
    def __init__(self,path):
        super().__init__(path, timeout=5, create=True, fenced=False, mkdir=True)

    @contextmanager
    def connect(self):
        with self.write(begin=None, synchronous='FULL') as db:
            ensure_schema(db, SCHEMA)
            yield db

    def acknowledge_nas(self,target):
        with self.connect() as db:
            db.execute("UPDATE owned_teardown_nas_v1 SET status='acknowledged' WHERE target_digest=?",(target.digest,))

    def terminal(self,target,observed_at=None):
        with self.connect() as db:
            if observed_at is not None:
                db.execute('INSERT OR IGNORE INTO owned_teardown_terminal_v1 VALUES(?,?)',(target.digest,observed_at))
                db.execute("UPDATE owned_teardown_nas_v1 SET status='terminal_observed' WHERE target_digest=?",(target.digest,))
            row=db.execute('SELECT observed_at FROM owned_teardown_terminal_v1 WHERE target_digest=?',(target.digest,)).fetchone()
        return row[0] if row else None

    def bind(self,target):
        from backend.onprem.core.errors import TeardownBlocked
        with self.connect() as db:
            db.execute('BEGIN IMMEDIATE')
            authority=dumps([target.owner_id,target.lease_id,target.generation], sort=False, strict=False)
            operation=db.execute('SELECT authority FROM owned_teardown_operations_v2 WHERE operation_id=?',(target.operation_id,)).fetchone()
            if operation and operation[0]!=authority:
                raise TeardownBlocked('Release operation lease or owner changed')
            same_ue=db.execute("SELECT target_id FROM owned_teardown_targets_v2 WHERE operation_id=? AND json_extract(value,'$.supi')=?",
                (target.operation_id,target.supi)).fetchone()
            if same_ue and same_ue[0]!=target.identity:
                raise TeardownBlocked('Owned UE target identity changed within release')
            row=db.execute('SELECT digest FROM owned_teardown_targets_v2 WHERE operation_id=? AND target_id=?',(target.operation_id,target.identity)).fetchone()
            if row and row[0]!=target.digest:
                raise TeardownBlocked('Operation target authority changed')
            db.execute('INSERT OR IGNORE INTO owned_teardown_operations_v2 VALUES (?,?)',(target.operation_id,authority))
            db.execute('INSERT OR IGNORE INTO owned_teardown_targets_v2 VALUES (?,?,?,?)',
                (target.operation_id,target.identity,target.digest,dumps(target.to_dict(), compact=False, strict=False)))

    def reserve(self,target,kind,resource,evidence):
        """Commit dispatch intent before network IO. Existing entries never authorize replay."""
        with self.connect() as db:
            db.execute('BEGIN IMMEDIATE')
            existing=db.execute('SELECT 1 FROM owned_teardown_commands_v2 WHERE operation_id=? AND target_id=? AND kind=? AND resource=?',
                (target.operation_id,target.identity,kind,resource)).fetchone()
            if existing:
                return False
            value={'target_digest':target.digest,'before':asdict(evidence),'dispatched_at':time.time()}
            db.execute('INSERT INTO owned_teardown_commands_v2 VALUES (?,?,?,?,?,?)',
                (target.operation_id,target.identity,kind,resource,'dispatch_reserved',dumps(value, sort=False, compact=False)))
            return True

    def finish(self,target,kind,resource,status,http_status=None):
        with self.connect() as db:
            row=db.execute('SELECT value FROM owned_teardown_commands_v2 WHERE operation_id=? AND target_id=? AND kind=? AND resource=?',
                (target.operation_id,target.identity,kind,resource)).fetchone()
            value=json.loads(row[0])
            value.update(observed_at=time.time(),http_status=http_status)
            db.execute('UPDATE owned_teardown_commands_v2 SET status=?,value=? WHERE operation_id=? AND target_id=? AND kind=? AND resource=?',
                (status,dumps(value, sort=False, compact=False, strict=False),target.operation_id,target.identity,kind,resource))

    def commands(self,target):
        with self.connect() as db:
            rows=db.execute("SELECT kind,resource,status,value FROM owned_teardown_commands_v2 WHERE operation_id=? AND target_id=? AND json_extract(value,'$.target_digest')=? ORDER BY rowid",
                (target.operation_id,target.identity,target.digest)).fetchall()
        return [dict(kind=r[0],resource=r[1],status=r[2],**json.loads(r[3])) for r in rows]

    def targets(self,operation_id):
        from backend.onprem.domain.evidence.teardown import OwnedTeardownTarget
        with self.connect() as db:
            rows=db.execute('SELECT value FROM owned_teardown_targets_v2 WHERE operation_id=? ORDER BY target_id',
                (operation_id,)).fetchall()
        return tuple(OwnedTeardownTarget.from_dict(json.loads(r[0])) for r in rows)

    def drain_binding(self,operation_id):
        from backend.onprem.domain.evidence.teardown import OwnedDrainBaseline
        from backend.onprem.domain.evidence.teardown import OwnedZeroGenerationStopReceipt
        with self.connect() as db:
            row=db.execute('SELECT baseline,stop_receipt FROM owned_teardown_drain_bindings_v1 WHERE operation_id=?',(operation_id,)).fetchone()
        if row is None:return None
        return (OwnedDrainBaseline(**json.loads(row[0])),
            OwnedZeroGenerationStopReceipt.from_dict(json.loads(row[1])) if row[1] else None)

    def bind_drain(self,baseline,receipt=None):
        from backend.onprem.domain.evidence.teardown import OwnedDrainBaseline
        from backend.onprem.domain.evidence.teardown import OwnedZeroGenerationStopReceipt
        from backend.onprem.core.errors import TeardownBlocked
        if type(baseline) is not OwnedDrainBaseline or (receipt is not None and
                (type(receipt) is not OwnedZeroGenerationStopReceipt or receipt.baseline!=baseline)):
            raise TeardownBlocked('Typed immutable drain binding required')
        operation=baseline.permit['release_operation_id']
        raw=dumps(baseline.to_dict(), strict=False)
        stop=dumps(receipt.to_dict(), strict=False) if receipt else None
        with self.connect() as db:
            db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT baseline,stop_receipt FROM owned_teardown_drain_bindings_v1 WHERE operation_id=?',(operation,)).fetchone()
            if row and (row[0]!=raw or row[1] is not None and stop is not None and row[1]!=stop):
                raise TeardownBlocked('Pre-stop baseline or zero receipt changed')
            db.execute('INSERT OR IGNORE INTO owned_teardown_drain_bindings_v1 VALUES (?,?,?)',(operation,raw,stop))
            if stop:db.execute('UPDATE owned_teardown_drain_bindings_v1 SET stop_receipt=? WHERE operation_id=? AND stop_receipt IS NULL',(stop,operation))
