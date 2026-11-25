"""Callback journal persistence and the held recovery transaction."""
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3
import threading
import uuid


class CallbackRepository:
    def __init__(self, path, *, recovery_fence=False):
        self.path = str(path)
        self.recovery_fence = recovery_fence
        self._fence_lock = threading.RLock()
        self._fence_db = None
        self._fence_epoch = None
        if recovery_fence:
            if not Path(path).is_file():
                raise ValueError("Recovery fence requires an existing callback database")
            db = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=rw", uri=True,
                                 timeout=0.2, check_same_thread=False)
            try:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("BEGIN IMMEDIATE")
                schema = db.execute("SELECT type,name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name").fetchall()
                if schema != [("table", "actions"), ("table", "receipts")]:
                    raise ValueError("Recovery fence requires the exact callback tables")
                expected = {"actions": ["id", "fingerprint", "uri"],
                            "receipts": ["id", "digest", "body", "observed"]}
                for table, columns in expected.items():
                    if [row[1] for row in db.execute(f"PRAGMA table_info({table})")] != columns:
                        raise ValueError("Recovery fence requires the existing callback schema")
                self._fence_db = db
                self._fence_epoch = str(uuid.uuid4())
            except BaseException:
                db.rollback()
                db.close()
                raise
        else:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            with self.connection(write=True) as db:
                db.execute("CREATE TABLE IF NOT EXISTS actions (id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, uri TEXT)")
                db.execute("CREATE TABLE IF NOT EXISTS receipts (id TEXT, digest TEXT, body TEXT, observed REAL, UNIQUE(id,digest))")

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
        old = CallbackRepository.action(db, action_id)
        if old and (old[0] != fingerprint or (old[1] and uri and old[1] != uri)):
            raise ValueError("Callback ownership cannot be rebound")
        db.execute("INSERT INTO actions VALUES (?,?,?) ON CONFLICT(id) DO UPDATE SET uri=COALESCE(excluded.uri,actions.uri)",
                   (action_id, fingerprint, uri))

    @staticmethod
    def append_receipt(db, action_id, digest, body, observed, *, uri=None):
        if uri is not None:
            db.execute("UPDATE actions SET uri=? WHERE id=?", (uri, action_id))
        db.execute("INSERT OR IGNORE INTO receipts VALUES (?,?,?,?)", (action_id, digest, body, observed))

    def read(self, action_id):
        with self.connection() as db:
            row = self.action(db, action_id)
            if row is None:
                return None
            receipts = db.execute("SELECT body,observed FROM receipts WHERE id=? ORDER BY observed", (action_id,)).fetchall()
        return row, receipts

    @contextmanager
    def fenced_snapshot(self):
        """Keep the exact recovery transaction held while its snapshot is consumed."""
        if not self.recovery_fence:
            raise ValueError("Recovery fence is not enabled")
        with self._fence_lock:
            db = self._fence_db
            if db is None or not db.in_transaction:
                raise RuntimeError("Recovery fence transaction is lost")
            probe = sqlite3.connect(Path(self.path).resolve().as_uri() + "?mode=rw", uri=True, timeout=0)
            try:
                try:
                    probe.execute("BEGIN IMMEDIATE")
                except sqlite3.OperationalError as exc:
                    if "locked" not in str(exc).lower():
                        raise
                else:
                    probe.rollback()
                    raise RuntimeError("Recovery fence writer lock is lost")
            finally:
                probe.close()
            actions = db.execute("SELECT id,fingerprint,uri FROM actions ORDER BY id").fetchall()
            receipts = db.execute("SELECT id,digest,body,observed FROM receipts ORDER BY id,digest").fetchall()
            yield self._fence_epoch, actions, receipts

    def close(self):
        with self._fence_lock:
            if self._fence_db is not None:
                self._fence_db.rollback()
                self._fence_db.close()
                self._fence_db = None
