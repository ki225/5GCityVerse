"""Bounded local call journal, independent of trace sampling or collector health."""
import json
import sqlite3
from queue import Empty, Full, Queue
from threading import Lock, Thread


class AgentLedger:
    def __init__(self, round_state_file):
        self.path = round_state_file.resolve().with_suffix(".agent-calls.sqlite3")
        self.queue = Queue(maxsize=32768)
        self.lock = Lock()
        self.submitted = self.written = self.dropped = 0
        self.worker = Thread(target=self._write, name="agent-ledger", daemon=True)

    def start(self):
        self.worker.start()

    def close(self):
        self.queue.put(None)
        self.worker.join()

    def submit(self, record):
        with self.lock:
            self.submitted += 1
        try:
            self.queue.put_nowait(record)
        except Full:
            with self.lock:
                self.dropped += 1

    def counters(self):
        with self.lock:
            return dict(ledgerWritten=self.written, ledgerDropped=self.dropped,
                        ledgerPending=self.submitted - self.written - self.dropped)

    def _open(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, timeout=0.5)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=NORMAL")
        db.execute("CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, decision TEXT, body TEXT NOT NULL)")
        db.execute("CREATE INDEX IF NOT EXISTS events_decision ON events(decision)")
        return db

    def _write(self):
        db = None
        try:
            while (first := self.queue.get()) is not None:
                batch = [first]
                try:
                    while batch[-1] is not None and len(batch) < 512:
                        batch.append(self.queue.get_nowait())
                except Empty:
                    pass
                stopped = batch[-1] is None
                if stopped:
                    batch.pop()
                try:
                    db = db or self._open()
                    with db:
                        db.executemany("INSERT INTO events(decision,body) VALUES(?,?)",
                                       ((r.get("decisionId"), json.dumps(r, allow_nan=False)) for r in batch))
                        db.execute("DELETE FROM events WHERE seq <= last_insert_rowid() - 100000")
                    with self.lock:
                        self.written += len(batch)
                except (OSError, sqlite3.Error, ValueError, TypeError):
                    with self.lock:
                        self.dropped += len(batch)
                if stopped:
                    break
        finally:
            if db is not None:
                db.close()

    def page(self, decision_id, after, limit=200):
        """Seek in one authorized decision without blocking a batch writer or loading the full journal."""
        if not self.path.is_file():
            return [], after, False
        db = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=0.5)
        try:
            rows = db.execute("SELECT seq,body FROM events WHERE decision=? AND seq>? ORDER BY seq LIMIT ?",
                              (decision_id, after, limit + 1)).fetchall()
            return ([json.loads(body) for _, body in rows[:limit]],
                    rows[min(len(rows), limit) - 1][0] if rows else after, len(rows) > limit)
        finally:
            db.close()

    def events(self, decision_id):
        """For a decision already authorized by the caller; run on a worker thread."""
        if not self.path.is_file():
            return []
        db = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=0.5)
        try:
            return [json.loads(row[0]) for row in db.execute(
                "SELECT body FROM events WHERE decision=? ORDER BY seq", (decision_id,))]
        finally:
            db.close()
