"""Private evidence references and durable operation intents beside checkpoints."""
from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
import time

from backend.onprem.agents.contracts import AgentLoopBlocked, _digest


class GraphArtifacts:
    def __init__(self, path: Path, thread_id: str):
        if not path.is_absolute() or path.is_symlink():
            raise ValueError("Graph evidence requires an absolute non-symlink path")
        self.path, self.thread_id = path, thread_id
        with self.db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS graph_artifacts (
                    thread_id TEXT, ref TEXT, value TEXT, PRIMARY KEY(thread_id,ref));
                CREATE TABLE IF NOT EXISTS graph_operations (
                    thread_id TEXT, op TEXT, value TEXT, PRIMARY KEY(thread_id,op));
                CREATE TABLE IF NOT EXISTS graph_events (
                    ordinal INTEGER PRIMARY KEY AUTOINCREMENT, thread_id TEXT, value TEXT);
                CREATE TABLE IF NOT EXISTS graph_outcomes (
                    thread_id TEXT, cycle INTEGER, value TEXT, PRIMARY KEY(thread_id,cycle));
            """)
        self.path.chmod(0o600)

    @contextmanager
    def db(self):
        db = sqlite3.connect(self.path, timeout=10)
        try:
            with db:
                yield db
        finally:
            db.close()

    def put(self, kind, value):
        ref = kind + ":" + _digest(value)
        encoded = json.dumps(value, sort_keys=True, allow_nan=False)
        with self.db() as db:
            db.execute("INSERT OR IGNORE INTO graph_artifacts VALUES(?,?,?)", (self.thread_id, ref, encoded))
        return ref

    def get(self, ref):
        with self.db() as db:
            row = db.execute("SELECT value FROM graph_artifacts WHERE thread_id=? AND ref=?", (self.thread_id, ref)).fetchone()
        if row is None:
            raise AgentLoopBlocked("graph.reference_outside_round")
        return json.loads(row[0])

    def operation(self, op, value=None):
        with self.db() as db:
            if value is not None:
                db.execute("INSERT INTO graph_operations VALUES(?,?,?) ON CONFLICT(thread_id,op) DO UPDATE SET value=excluded.value",
                           (self.thread_id, op, json.dumps(value, sort_keys=True, allow_nan=False)))
            row = db.execute("SELECT value FROM graph_operations WHERE thread_id=? AND op=?", (self.thread_id, op)).fetchone()
        return json.loads(row[0]) if row else None

    def audit(self, **event):
        allowed = {"role", "phase", "tool", "response_id", "status", "cycle", "code", "model"}
        if set(event) - allowed:
            raise ValueError("Unbounded audit field")
        event["at"] = time.time()
        with self.db() as db:
            db.execute("INSERT INTO graph_events(thread_id,value) VALUES(?,?)", (self.thread_id, json.dumps(event)))
            db.execute("DELETE FROM graph_events WHERE thread_id=? AND ordinal NOT IN "
                       "(SELECT ordinal FROM graph_events WHERE thread_id=? ORDER BY ordinal DESC LIMIT 10000)",
                       (self.thread_id, self.thread_id))

    def outcome(self, cycle, value):
        with self.db() as db:
            encoded = json.dumps(value, sort_keys=True, allow_nan=False)
            prior = db.execute("SELECT value FROM graph_outcomes WHERE thread_id=? AND cycle=?", (self.thread_id, cycle)).fetchone()
            if prior and prior[0] != encoded:
                raise AgentLoopBlocked("graph.outcome_changed_on_replay")
            db.execute("INSERT OR IGNORE INTO graph_outcomes VALUES(?,?,?)", (self.thread_id, cycle, encoded))

    def outcomes(self):
        with self.db() as db:
            return [json.loads(row[0]) for row in db.execute(
                "SELECT value FROM graph_outcomes WHERE thread_id=? ORDER BY cycle", (self.thread_id,))]

    def events(self):
        with self.db() as db:
            return [json.loads(row[0]) for row in db.execute(
                "SELECT value FROM graph_events WHERE thread_id=? ORDER BY ordinal", (self.thread_id,))]
