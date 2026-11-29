import json
from backend.onprem.storage.core.connection import Journal
from backend.onprem.storage.core.codec import dumps


class TopologyHistory(Journal):
    def __init__(self, path):
        super().__init__(path, timeout=2, create=True, mkdir=True)

    def append(self, sample, captured_at):
        with self.write(begin=None) as db:
            db.execute('CREATE TABLE IF NOT EXISTS samples (at REAL PRIMARY KEY, round_id TEXT, generation INTEGER, value TEXT NOT NULL)')
            db.execute('INSERT INTO samples VALUES (?,?,?,?)',
                (captured_at, sample['roundId'], sample['generation'], dumps(sample, sort=False, compact=False)))
            db.execute('DELETE FROM samples WHERE at < ?', (captured_at - 86400,))
            db.execute('DELETE FROM samples WHERE at NOT IN (SELECT at FROM samples ORDER BY at DESC LIMIT 5760)')
        try:
            self.path.chmod(0o600)
        except OSError:
            pass

    def at(self, when, round_id, generation):
        if not self.path.is_file():
            return None
        with self.read(snapshot=False) as db:
            row = db.execute('SELECT value FROM samples WHERE at<=? AND at>? AND round_id=? AND generation=? ORDER BY at DESC LIMIT 1',
                (when, when-30, round_id, generation)).fetchone()
        return json.loads(row[0]) if row else None
