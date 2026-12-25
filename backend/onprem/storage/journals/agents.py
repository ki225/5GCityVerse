import re
import time

from backend.onprem.storage.core.connection import Journal


_CODE = re.compile(r'[A-Za-z0-9_.-]{1,128}')


def _code(value):
    if not isinstance(value, str) or not _CODE.fullmatch(value):
        raise ValueError('Invalid identifier')
    return value


def _reference(value):
    if value is not None and (not isinstance(value, str) or not 0 < len(value) <= 256):
        raise ValueError('Invalid reference')
    return value


class AgentJournal(Journal):
    def __init__(self, path):
        super().__init__(path, row=True)

    def initialize(self):
        with self.write(mode='create', mkdir=True, synchronous='FULL') as db:
            db.execute('CREATE TABLE IF NOT EXISTS agents '
                       '(agent_id TEXT PRIMARY KEY, active INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, at REAL NOT NULL, '
                       'event TEXT NOT NULL, agent_id TEXT NOT NULL, run TEXT, decision TEXT, '
                       'action TEXT, reason TEXT)')

    def disabled(self):
        with self.read() as db:
            rows = db.execute('SELECT agent_id FROM agents WHERE active=0 ORDER BY agent_id')
            return [row['agent_id'] for row in rows]

    def set_active(self, agent_id, active):
        _code(agent_id)
        if type(active) is not bool:
            raise TypeError('active must be a bool')
        with self.write(synchronous='FULL') as db:
            db.execute('INSERT INTO agents VALUES (?,?) ON CONFLICT(agent_id) DO UPDATE SET '
                       'active=excluded.active', (agent_id, active))
            self._append(db, 'agent_enabled' if active else 'agent_disabled', agent_id)

    def record(self, event, agent_id, *, run=None, decision=None, action=None, reason=None):
        with self.write(synchronous='FULL') as db:
            self._append(db, event, agent_id, run, decision, action, reason)

    def events(self, limit=50, run=None, before=2**63 - 1):
        if type(limit) is not int or limit < 1:
            raise ValueError('limit must be a positive int')
        _reference(run)
        with self.read() as db:
            rows = db.execute('SELECT * FROM events WHERE (? IS NULL OR run=?) AND id < ? ORDER BY id DESC LIMIT ?',
                              (run, run, before, limit))
            return [dict(row) for row in rows]

    @staticmethod
    def _append(db, event, agent_id, run=None, decision=None, action=None, reason=None):
        db.execute('INSERT INTO events (at,event,agent_id,run,decision,action,reason) '
                   'VALUES (?,?,?,?,?,?,?)',
                   (time.time(), _code(event), _code(agent_id), _reference(run), _reference(decision),
                    None if action is None else _code(action),
                    None if reason is None else _code(reason)))
