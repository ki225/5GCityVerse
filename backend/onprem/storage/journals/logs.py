import re
import sqlite3
import time
from threading import Lock
from queue import Queue, Full

from opentelemetry.sdk.logs.export import LogRecordExporter, LogRecordExportResult

from backend.onprem.storage.core.connection import Journal

RETENTION = 7 * 86400

PRIVATE = re.compile(r'(?i)authorization|bearer|password|passwd|token|secret|credential|cookie|api[_ -]?key|'
                     r'private.key|sk-[a-z0-9-]{12,}|https?://[^/\s]*@|[?&]\w+=|'
                     r'\b(?:op[c]?|ki?|sqn|rand|autn|xres|kseaf|kamf|kausf|knas\w*)\b["\s]*[:=]|'
                     r'[0-9a-f]{32,}|[A-Za-z0-9+/]{48,}={0,2}')
IDENTITY = re.compile(r'(?i)(?:imsi|supi|suci|msisdn|imei|guti|gpsi|pei)\b[\s"=:_-]*[\w.-]+|\d{10,}')
ANSI = re.compile(r'\x1b\[[0-9;]*[a-zA-Z]|[\x00-\x1f\x7f]')
LEVEL = re.compile(r'(?i)\b(debug|trace|warn(?:ing)?|error|fatal|panic|critical|err)\b')


def sanitize(line):
    text = ANSI.sub('', line)
    if PRIVATE.search(text):
        return '[redacted]'
    return IDENTITY.sub('[masked]', text).encode()[:2500].decode(errors='ignore')


class LogArchive(LogRecordExporter):
    """OpenTelemetry log exporter into the SQLite read model that serves the UI."""

    def __init__(self, path):
        self.journal = Journal(path, row=True)
        self.pending = Queue(maxsize=8192)
        self.dropped = 0
        self.failures = set()
        self.active = set()
        self.batch = []
        self.write_lock = Lock()
        self.unavailable = False

    def initialize(self):
        with self.journal.write(mode='create') as db:
            db.execute("""CREATE TABLE IF NOT EXISTS logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT, at REAL NOT NULL, source TEXT NOT NULL,
                level TEXT NOT NULL, text TEXT NOT NULL, previous INTEGER NOT NULL, origin TEXT UNIQUE)""")
            columns = {r[1] for r in db.execute('PRAGMA table_info(logs)')}
            for column in ('traceId', 'spanId'):
                if column not in columns:
                    db.execute(f'ALTER TABLE logs ADD COLUMN {column} TEXT')
            db.execute('CREATE INDEX IF NOT EXISTS log_time ON logs(at)')
            db.execute('CREATE INDEX IF NOT EXISTS log_source ON logs(source,at)')
            db.execute('DELETE FROM logs WHERE at < ?', (time.time() - RETENTION,))

    def export(self, batch):
        # Only queues: the emitting thread or event loop never waits for SQLite.
        for item in batch:
            record = item.log_record
            attributes = record.attributes
            try:
                self.pending.put_nowait((
                    record.timestamp / 1e9, attributes['cityverse.log.source'], record.severity_text, record.body,
                    int(attributes['cityverse.log.previous']), attributes.get('cityverse.log.origin'),
                    format(record.trace_id, '032x') if record.trace_id else None,
                    format(record.span_id, '016x') if record.span_id else None))
            except Full:
                self.dropped += 1
        return LogRecordExportResult.SUCCESS

    def force_flush(self, timeout_millis=30000):
        self.flush()
        return not self.unavailable

    def shutdown(self, timeout_millis=30000):
        self.flush()

    def mark_previous(self, origin):
        """Relabel a line that --previous read again, without exporting it twice."""
        try:
            self.pending.put_nowait((origin,))
        except Full:
            self.dropped += 1

    def checkpoint(self, uid, container, restart, source):
        """Skip the kubectl overlap before both exporters, including records from the last connection."""
        self.flush()
        if self.unavailable:
            raise sqlite3.OperationalError('Log checkpoint unavailable')
        prefix = f'{uid}/{container}/{restart}'
        with self.journal.read() as db:
            row = db.execute('SELECT at FROM logs WHERE origin>=? AND origin<? ORDER BY origin DESC LIMIT 1',
                             (prefix + '/', prefix + '0')).fetchone()
            if not row:
                return None, set()
            # --since-time can be rounded down to the second in addition to our one-second overlap.
            known = db.execute('SELECT origin FROM logs WHERE source=? AND at>=? AND origin>=? AND origin<?',
                               (source, row['at'] - 2, prefix + '/', prefix + '0'))
            return row['at'], {r[0] for r in known}

    def flush(self):
        with self.write_lock:
            try:
                if self.batch:  # Retry the previous transaction before draining the bounded queue.
                    self._write_batch()
                    self.batch.clear()
                self.batch = [self.pending.get_nowait() for _ in range(self.pending.qsize())]
                if self.batch:
                    self._write_batch()
                    self.batch.clear()
                self.unavailable = False
            except (sqlite3.Error, OSError):
                self.unavailable = True

    def _write_batch(self):
        with self.journal.write() as db:
            db.executemany("""INSERT INTO logs(at,source,level,text,previous,origin,traceId,spanId)
                VALUES(?,?,?,?,?,?,?,?)
                ON CONFLICT(origin) DO UPDATE SET previous=1 WHERE excluded.previous AND NOT logs.previous""",
                [row for row in self.batch if len(row) > 1])
            db.executemany('UPDATE logs SET previous=1 WHERE origin=?', [row for row in self.batch if len(row) == 1])
            db.execute('DELETE FROM logs WHERE at < ?', (time.time() - RETENTION,))
            db.execute('DELETE FROM logs WHERE (at,id) <= (SELECT at,id FROM logs ORDER BY at DESC,id DESC LIMIT 1 OFFSET 100000)')

    def search(self, filters, sources, since, until, before, limit):
        where = ['at BETWEEN ? AND ?']
        cutoff = time.time() - RETENTION
        args = [max(since, cutoff), until]
        if before != 2**63 - 1:
            where.append('(at,id) < (SELECT at,id FROM logs WHERE id=?)')
            args.append(before)
        if sources:
            where.append('source IN (' + ','.join('?' for _ in sources) + ')')
            args.extend(sources)
        if filters.get('q'):
            where.append('instr(lower(text),lower(?)) > 0')
            args.append(filters['q'])
        if filters.get('level'):
            where.append('level=?')
            args.append(filters['level'])
        with self.journal.read() as db:
            names = [r[0] for r in db.execute('SELECT DISTINCT source FROM logs WHERE at >= ? ORDER BY source', (cutoff,))]
            rows = db.execute('SELECT id,at,source,level,text,previous,traceId,spanId FROM logs WHERE '
                              + ' AND '.join(where) + ' ORDER BY at DESC,id DESC LIMIT ?', [*args, limit + 1])
            return [dict(r, previous=bool(r['previous']), roundId=filters.get('roundId')) for r in rows], names
