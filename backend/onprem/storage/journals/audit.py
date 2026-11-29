"""Journal bounded operational diagnostics and latency measurements."""
from pathlib import Path
import json
import os
import re
import time
from uuid import uuid4

from backend.onprem.storage.core.connection import DatabaseError, Journal, open_db
from backend.onprem.storage.core.codec import dumps


_TARGET_KEYS = {'mapNodeId', 'scenario', 'slice', 'workloadRef', 'podUid', 'shared'}
_NODE_IDS = {'gnb', 'amf', 'smf', 'pcf', 'nssf', 'udm-ausf', 'nrf', 'upf', 'dn'}


def _clean_targets(value):
    if not isinstance(value, list) or len(value) > 8:
        return []
    result = []
    for row in value:
        if (not isinstance(row, dict) or set(row) != _TARGET_KEYS
                or row['mapNodeId'] not in _NODE_IDS or type(row['shared']) is not bool
                or any(row[key] is not None and (not isinstance(row[key], str)
                       or not re.fullmatch(r'[A-Za-z0-9_.:/-]{1,160}', row[key]))
                       for key in _TARGET_KEYS - {'mapNodeId', 'shared'})):
            return []
        if row not in result:
            result.append(dict(row))
    return result


class AuditEventRepository(Journal):
    def __init__(self, path, thread_id):
        if not path.is_absolute() or path.is_symlink():
            raise ValueError('Graph evidence requires an absolute non-symlink path')
        super().__init__(path, timeout=10, create=True, fenced=False)
        self.thread_id = thread_id
        with self.db() as db:
            db.executescript('CREATE TABLE IF NOT EXISTS graph_events ('
                'ordinal INTEGER PRIMARY KEY AUTOINCREMENT, thread_id TEXT, value TEXT);'
                'CREATE TABLE IF NOT EXISTS graph_event_retention ('
                'thread_id TEXT PRIMARY KEY, pruned_through INTEGER NOT NULL);'
                'CREATE INDEX IF NOT EXISTS graph_events_thread_ordinal ON graph_events(thread_id,ordinal);')
        self.path.chmod(0o600)

    def db(self):
        return self.write(begin=None)

    def append(self, **event):
        allowed = {"role", "phase", "tool", "response_id", "status", "cycle", "code", "model",
                   "operation_id", "graph_run_id", "observed_at",
                   "kind", "call_id", "turn", "item_count", "started_at", "ended_at", "duration_ms",
                   "input_summary", "output_summary", "plan_ref", "before_ref", "after_ref",
                   "action_ref", "verification_ref", "display_ref", "action", "targetRefs"}
        if set(event) - allowed:
            raise ValueError("Unbounded audit field")
        if 'item_count' in event and (type(event['item_count']) is not int
                                      or not 0 <= event['item_count'] <= 100):
            raise ValueError("Unbounded audit count")
        event.setdefault("tool", None)
        if "targetRefs" in event:
            if _clean_targets(event["targetRefs"]) != event["targetRefs"]:
                raise ValueError("Invalid audit targets")
        # Do not accept prompt/model/tool blobs through the bounded event channel.
        encoded = dumps(event, sort=False, compact=False)
        if len(encoded) > 4096 or any(isinstance(value, str) and len(value) > 256 for value in event.values()):
            raise ValueError("Unbounded audit value")
        for key in ("input_summary", "output_summary"):
            if key in event and (type(event[key]) is not dict or set(event[key]) - {"type", "fieldCount", "itemCount"}
                    or event[key].get("type") not in {"object", "array", "string", "number", "boolean", "null"}
                    or any(type(v) is not int or not 0 <= v <= 1000000 for k, v in event[key].items() if k != "type")):
                raise ValueError("Unbounded audit summary")
        event["at"] = time.time()
        with self.db() as db:
            inserted = db.execute("INSERT INTO graph_events(thread_id,value) VALUES(?,?)", (self.thread_id, dumps(event, sort=False, compact=False, strict=False)))
            cutoff = db.execute("SELECT ordinal FROM graph_events WHERE thread_id=? ORDER BY ordinal DESC LIMIT 1 OFFSET 10000",
                                (self.thread_id,)).fetchone()
            if cutoff:
                db.execute("INSERT INTO graph_event_retention VALUES(?,?) ON CONFLICT(thread_id) DO UPDATE SET "
                           "pruned_through=MAX(pruned_through,excluded.pruned_through)", (self.thread_id, cutoff[0]))
            db.execute("DELETE FROM graph_events WHERE thread_id=? AND ordinal NOT IN "
                       "(SELECT ordinal FROM graph_events WHERE thread_id=? ORDER BY ordinal DESC LIMIT 10000)",
                       (self.thread_id, self.thread_id))
        return {**event, "ordinal": inserted.lastrowid}

    @staticmethod
    def read_events(path: Path, thread_id: str, *, after=0, limit=100, role=None, cycle=None, call_id=None, cycles=None, latest=False):
        """Read an existing event cursor without initializing or mutating storage."""
        if (not isinstance(path, Path) or not path.is_absolute() or path.is_symlink()
                or not isinstance(thread_id, str) or not 1 <= len(thread_id) <= 256
                or type(latest) is not bool or type(after) is not int or after < 0
                or type(limit) is not int or not 1 <= limit <= 500
                or role is not None and role not in {"planner", "executor", "validator"}
                or cycle is not None and (type(cycle) is not int or not 0 <= cycle <= 10000)
                or call_id is not None and (not isinstance(call_id, str) or not 1 <= len(call_id) <= 256)
                or cycles is not None and (not isinstance(cycles, (set, list, tuple)) or len(cycles) > 10000
                    or any(type(c) is not int or not 0 <= c <= 10000 for c in cycles))):
            raise ValueError("Invalid event cursor")
        empty = {"events": [], "nextCursor": after, "hasMore": False, "gap": False,
                 "oldestCursor": None, "prunedThroughCursor": 0}
        if not path.is_file():
            return empty
        with open_db(path, mode='ro', timeout=10, snapshot=True) as db:
            # The snapshot keeps the retention watermark and page coherent.
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if "graph_events" not in tables:
                return empty
            oldest = db.execute("SELECT MIN(ordinal) FROM graph_events WHERE thread_id=?", (thread_id,)).fetchone()[0]
            retention = db.execute("SELECT pruned_through FROM graph_event_retention WHERE thread_id=?", (thread_id,)).fetchone() if "graph_event_retention" in tables else None
            pruned = retention[0] if retention else 0
            query, parameters = "SELECT ordinal,value FROM graph_events WHERE thread_id=? AND ordinal>?", [thread_id, after]
            for key, value in (("role", role), ("cycle", cycle), ("call_id", call_id)):
                if value is not None:
                    query += " AND json_extract(value,'$." + key + "')=?"
                    parameters.append(value)
            if cycles is not None:
                query += " AND json_extract(value,'$.cycle') IN (" + ",".join("?" for _ in cycles) + ")"
                parameters.extend(sorted(cycles))
            rows = db.execute(query + (" ORDER BY ordinal DESC LIMIT ?" if latest else " ORDER BY ordinal LIMIT ?"), [*parameters, limit + 1]).fetchall()
            selected = list(reversed(rows[:limit])) if latest else rows[:limit]
            events = [{**json.loads(row[1]), "ordinal": row[0]} for row in selected]
            return {"events": events, "nextCursor": events[-1]["ordinal"] if events else after,
                    "hasMore": len(rows) > limit, "gap": after < pruned,
                    "oldestCursor": oldest, "prunedThroughCursor": pruned}

def _operation_audit_path(repository_path):
    return Path(repository_path).resolve().with_suffix('.formal-agents.sqlite3')


def operation_audit_events(repository_path, operation_id):
    """Read optional diagnostics after the caller has checked operation ownership."""
    try:
        return AuditEventRepository.read_events(
            _operation_audit_path(repository_path), operation_id, limit=200, latest=True)
    except (OSError, DatabaseError, ValueError):
        return None


def operation_audit_sink(path, operation_id):
    """Only optional event diagnostics may fail without changing an operation."""
    try:
        store = AuditEventRepository(_operation_audit_path(path), operation_id)
    except (OSError, DatabaseError, ValueError):
        store = None
    def emit(**event):
        try:
            if store is not None:
                store.append(**event)
        except (OSError, DatabaseError, ValueError):
            pass
    return emit


def audit_rejected_daily_trend(summary, generated, *, project_root) -> None:
    """Opt-in local diagnostic, confined to ignored .cache and aggregate facts."""
    if os.environ.get("CITYVERSE_PRIVATE_TREND_AUDIT") != "1":
        return
    audit_dir = (project_root / ".cache" / "private-ai-trend-audit").resolve()
    try:
        audit_dir.mkdir(parents=True, exist_ok=True)
        # The model receives only aggregates. Still mask any invented UE
        # identity or address before keeping its rejected answer locally.
        sanitized = re.sub(r"(?i)\b(?:imsi-|supi-|msisdn-)?\d{10,16}\b", "[redacted-id]", generated[:2048])
        sanitized = re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}\b", "[redacted-ip]", sanitized)
        record = {
            "snapshotId": summary.get("snapshotId"),
            "ueCount": summary.get("ueCount"),
            "slices": {
                name: {key: values.get(key) for key in ("ueCount", "upfSessionCount", "n6Observed")}
                for name, values in summary.get("slices", {}).items() if isinstance(values, dict)
            },
            "generated": sanitized,
        }
        path = audit_dir / f"rejected-{uuid4().hex}.json"
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(record, handle, ensure_ascii=False)
    except OSError:
        # Audit I/O must never turn a grounding rejection into success or
        # replace its original error.
        return

import logging
from queue import Queue, Empty, Full
from threading import Event, Lock, Thread

from backend.onprem.storage.core.connection import SQLITE_BUSY, SQLITE_LOCKED, OperationalError


class MeasurementTimingRepository:
    retention = 64
    maximum_record_bytes = 512 * 1024

    def __init__(self, path, *, queue_capacity=8, retry_delays=(.05, .15, .3)):
        if type(queue_capacity) is not int or not 1 <= queue_capacity <= 64:
            raise ValueError('Diagnostic queue capacity must be between 1 and 64')
        database = Path(path)
        self.path = database.with_name(database.stem+'.measurement-timings.sqlite3')
        self._queue = Queue(maxsize=queue_capacity)
        self._retry_delays = tuple(retry_delays)
        self._lock, self._stop = Lock(), Event()
        self._worker = None
        self._accepting = True
        self._state = dict(submitted=0, pending=0, written=0, dropped=0, failed=0,
                           retried=0, rejected=0, lastErrorType=None)

    def status(self):
        with self._lock:
            return dict(self._state, accepting=self._accepting,
                        workerAlive=bool(self._worker and self._worker.is_alive()),
                        queueCapacity=self._queue.maxsize,
                        maximumRecordBytes=self.maximum_record_bytes,
                        semantics='Queue admission is not durable persistence; process loss may discard pending diagnostics.')

    def _encode(self, record):
        raw = dumps(record, sort=False)
        if len(raw.encode('utf-8')) > self.maximum_record_bytes:
            raise ValueError('Measurement diagnostic record exceeds storage bound')
        return record['roundId'], record['generation'], raw

    def append(self, record):
        """Synchronous import/test entry point; native paths use submit()."""
        self._write(self._encode(record))

    def submit(self, record):
        """Nonblocking bounded admission; never throws into native control."""
        try:
            payload = self._encode(record)  # Immutable and bounded; outside SQL.
        except Exception as exc:
            with self._lock:
                self._state['rejected'] += 1
                self._state['lastErrorType'] = type(exc).__name__
            return False
        with self._lock:
            if not self._accepting:
                self._state['rejected'] += 1
                return False
            try:
                self._queue.put_nowait(payload)
            except Full:
                self._state['dropped'] += 1
                return False
            self._state['submitted'] += 1
            self._state['pending'] += 1
            if self._worker is None:
                self._worker = Thread(target=self._run, name='measurement-diagnostics', daemon=True)
                try:
                    self._worker.start()
                except Exception as exc:
                    self._queue.get_nowait()
                    self._queue.task_done()
                    self._state['pending'] -= 1
                    self._state['failed'] += 1
                    self._state['lastErrorType'] = type(exc).__name__
                    self._worker = None
                    return False
        return True

    def _write(self, payload):
        # No native ledger writer uses this file. Construction/GET create none.
        with open_db(self.path, mode='create', timeout=.05, fenced=False) as db:
            page_size = db.execute('PRAGMA page_size').fetchone()[0]
            db.execute('PRAGMA max_page_count='+str(64 * 1024 * 1024 // page_size))
            with db:
                db.execute('CREATE TABLE IF NOT EXISTS measurement_timings ('
                    'id INTEGER PRIMARY KEY, round_id TEXT NOT NULL, generation INTEGER NOT NULL, payload TEXT NOT NULL)')
                db.execute('INSERT INTO measurement_timings(round_id,generation,payload) VALUES (?,?,?)',
                    payload)
                db.execute('DELETE FROM measurement_timings WHERE id NOT IN '
                    '(SELECT id FROM measurement_timings ORDER BY id DESC LIMIT ?)', (self.retention,))

    def _run(self):
        while not self._stop.is_set() or not self._queue.empty():
            try:
                payload = self._queue.get(timeout=.05)
            except Empty:
                continue
            failure = None
            try:
                for attempt in range(len(self._retry_delays)+1):
                    try:
                        self._write(payload)
                        with self._lock:
                            self._state['written'] += 1
                        failure = None
                        break
                    except Exception as exc:
                        failure = exc
                        error_code = getattr(exc, 'sqlite_errorcode', 0) or 0
                        retryable = (isinstance(exc, OperationalError) and
                            error_code & 255 in (SQLITE_BUSY, SQLITE_LOCKED))
                        if not retryable or attempt == len(self._retry_delays):
                            break
                        with self._lock:
                            self._state['retried'] += 1
                        time.sleep(self._retry_delays[attempt])
                if failure is not None:
                    with self._lock:
                        self._state['failed'] += 1
                        self._state['lastErrorType'] = type(failure).__name__
                    logging.getLogger('backend.onprem.storage.journals.timings').warning('Measurement diagnostic write failed errorType=%s', type(failure).__name__)
            finally:
                with self._lock:
                    self._state['pending'] -= 1
                self._queue.task_done()

    def close(self, timeout=5.):
        """Stop admission and attempt bounded drainage; report unfinished work."""
        with self._lock:
            self._accepting = False
            worker = self._worker
            self._stop.set()
        if worker is not None:
            worker.join(timeout=max(0., timeout))
        status = self.status()
        if status['pending']:
            logging.getLogger('backend.onprem.storage.journals.timings').warning('Measurement diagnostic drain incomplete pending=%s', status['pending'])
        return status

    @staticmethod
    def _read(path, round_id, generation, after, limit):
        result = dict(items=[], nextCursor=after, hasMore=False)
        if not path.exists():
            return result
        with open_db(path, mode='ro', timeout=.05) as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='measurement_timings'").fetchone() is None:
                return result
            rows = db.execute('SELECT id,payload FROM measurement_timings '
                'WHERE round_id=? AND generation=? AND id>? ORDER BY id LIMIT ?',
                (round_id, generation, after, limit+1)).fetchall()
        result.update(items=[dict(json.loads(raw), cursor=cursor) for cursor,raw in rows[:limit]],
            nextCursor=rows[min(len(rows), limit)-1][0] if rows else after, hasMore=len(rows)>limit)
        return result

    def page(self, round_id, generation, *, after=0, limit=10):
        result = dict(schema='measurement-timings/v1', roundId=round_id, generation=generation,
            retentionWindows=self.retention, storage=self.status(),
            semantics='Nested and parallel spans overlap; do not sum.')
        try:
            page = self._read(self.path, round_id, generation, after, limit)
        except DatabaseError as exc:
            page = dict(items=[], nextCursor=after, hasMore=False, unavailable=True, errorType=type(exc).__name__)
        result.update(page)
        return result
