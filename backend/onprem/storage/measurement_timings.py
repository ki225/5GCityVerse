"""Retained diagnostics in the round database; never used as native proof."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3


class MeasurementTimingRepository:
    retention = 64

    def __init__(self, path):
        self.path = Path(path)

    def append(self, record):
        # Called after validation/publication or after the native failure drains.
        # A contended diagnostic write must not stall the next evaluation.
        raw = json.dumps(record, allow_nan=False, separators=(',', ':'))
        with closing(sqlite3.connect(self.path.resolve().as_uri()+'?mode=rw', uri=True, timeout=.1)) as db:
            with db:
                db.execute('CREATE TABLE IF NOT EXISTS measurement_timings ('
                    'id INTEGER PRIMARY KEY, round_id TEXT NOT NULL, generation INTEGER NOT NULL, payload TEXT NOT NULL)')
                db.execute('INSERT INTO measurement_timings(round_id,generation,payload) VALUES (?,?,?)',
                    (record['roundId'], record['generation'], raw))
                db.execute('DELETE FROM measurement_timings WHERE id NOT IN '
                    '(SELECT id FROM measurement_timings ORDER BY id DESC LIMIT ?)', (self.retention,))

    def page(self, round_id, generation, *, after=0, limit=10):
        result = dict(schema='measurement-timings/v1', roundId=round_id, generation=generation,
            items=[], nextCursor=after, hasMore=False, retentionWindows=self.retention,
            semantics='Nested and parallel spans overlap; do not sum their durations.')
        if not self.path.exists():
            return result
        with closing(sqlite3.connect(self.path.resolve().as_uri()+'?mode=ro', uri=True, timeout=.1)) as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='measurement_timings'").fetchone() is None:
                return result
            rows = db.execute('SELECT id,payload FROM measurement_timings '
                'WHERE round_id=? AND generation=? AND id>? ORDER BY id LIMIT ?',
                (round_id, generation, after, limit+1)).fetchall()
        result.update(items=[dict(json.loads(raw), cursor=cursor) for cursor,raw in rows[:limit]],
            nextCursor=rows[min(len(rows), limit)-1][0] if rows else after, hasMore=len(rows)>limit)
        return result
