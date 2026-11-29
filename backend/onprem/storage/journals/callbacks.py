"""Persist PCF callback actions and notifications."""
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3


class CallbackRepository:
    def __init__(self, path):
        self.path = str(path)
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self.connection(write=True) as db:
            db.execute("CREATE TABLE IF NOT EXISTS actions (id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, uri TEXT)")
            db.execute("CREATE TABLE IF NOT EXISTS receipts (id TEXT, body TEXT, observed REAL)")


    @contextmanager
    def connection(self, *, write=False):
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("PRAGMA synchronous=FULL")
            with db:
                db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                yield db

    @staticmethod
    def action(db, action_id):
        return db.execute("SELECT fingerprint,uri FROM actions WHERE id=?", (action_id,)).fetchone()

    @staticmethod
    def bind_action(db, action_id, fingerprint, uri):
        db.execute("INSERT INTO actions VALUES (?,?,?) ON CONFLICT(id) DO UPDATE SET "
                   "fingerprint=excluded.fingerprint,uri=excluded.uri", (action_id, fingerprint, uri))

    @staticmethod
    def append_receipt(db, action_id, body, observed, *, uri=None):
        if uri is not None:
            db.execute("UPDATE actions SET uri=? WHERE id=?", (uri, action_id))
        db.execute("INSERT INTO receipts VALUES (?,?,?)", (action_id, body, observed))

    def read(self, action_id):
        with self.connection() as db:
            row = self.action(db, action_id)
            if row is None:
                return None
            receipts = db.execute("SELECT body,observed FROM receipts WHERE id=? ORDER BY observed", (action_id,)).fetchall()
        return row, receipts
