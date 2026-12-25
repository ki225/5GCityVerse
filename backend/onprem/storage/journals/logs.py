import logging
import re
import sqlite3
import time
from threading import Lock
from queue import Queue, Full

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


class LogArchive(logging.Handler):
    def __init__(self, path):
        super().__init__(logging.INFO)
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
            db.execute('CREATE INDEX IF NOT EXISTS log_time ON logs(at)')
            db.execute('CREATE INDEX IF NOT EXISTS log_source ON logs(source,at)')
            db.execute('DELETE FROM logs WHERE at < ?', (time.time() - RETENTION,))

    def emit(self, record):
        if record.name.endswith('.access'):
            return
        level = 'error' if record.levelno >= logging.ERROR else 'warning' if record.levelno >= logging.WARNING else 'info'
        self.put('backend', record.getMessage(), record.created, level=level)

    def put(self, source, line, at, previous=False, origin=None, level=None):
        if not level:
            match = LEVEL.search(line)
            word = match[0].lower() if match else None
            level = ('info' if not word else 'debug' if word in ('debug', 'trace') else
                     'warning' if word.startswith('warn') else 'error')
        try:
            self.pending.put_nowait((at, sanitize(source), level, sanitize(line), int(previous), origin))
        except Full:
            self.dropped += 1

    def checkpoint(self, uid, container, restart):
        prefix = f'{uid}/{container}/{restart}'
        with self.journal.read() as db:
            row = db.execute('SELECT at FROM logs WHERE origin>=? AND origin<? ORDER BY origin DESC LIMIT 1',
                             (prefix + '/', prefix + '0')).fetchone()
        return row['at'] if row else None

    def flush(self):
        with self.write_lock:
            if not self.batch:
                self.batch = [self.pending.get_nowait() for _ in range(self.pending.qsize())]
            if not self.batch:
                return
            try:
                self._write_batch()
                self.batch.clear()
                self.unavailable = False
            except (sqlite3.Error, OSError):
                self.unavailable = True

    def _write_batch(self):
        with self.journal.write() as db:
            db.executemany("""INSERT INTO logs(at,source,level,text,previous,origin) VALUES(?,?,?,?,?,?)
                ON CONFLICT(origin) DO UPDATE SET previous=1 WHERE excluded.previous AND NOT logs.previous""", self.batch)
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
            rows = db.execute('SELECT id,at,source,level,text,previous FROM logs WHERE ' + ' AND '.join(where)
                              + ' ORDER BY at DESC,id DESC LIMIT ?', [*args, limit + 1])
            return [dict(r, previous=bool(r['previous']), roundId=filters.get('roundId')) for r in rows], names
