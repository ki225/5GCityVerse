import json
import time


def initialize(db):
    db.execute("""CREATE TABLE IF NOT EXISTS observation_events (
        id INTEGER PRIMARY KEY, at REAL NOT NULL, roundId TEXT, source TEXT NOT NULL,
        kind TEXT NOT NULL, level TEXT NOT NULL, ueId TEXT, resource TEXT, site TEXT,
        operation TEXT, detail TEXT NOT NULL)""")
    db.execute('CREATE INDEX IF NOT EXISTS event_round ON observation_events(roundId,id)')
    db.execute('CREATE INDEX IF NOT EXISTS event_source ON observation_events(source,id)')


def emit(db, run, source, kind, *, level='info', ue=None, resource=None, site=None, operation=None, at=None, **detail):
    db.execute("""INSERT INTO observation_events
        (at,roundId,source,kind,level,ueId,resource,site,operation,detail) VALUES(?,?,?,?,?,?,?,?,?,?)""",
        (time.time() if at is None else at, run, source, kind, level, ue, resource, site, operation,
         json.dumps({k: v for k, v in detail.items() if v is not None}, ensure_ascii=False)))


def read_events(db, filters, since, before, limit):
    conditions = ['at >= ?', 'id < ?']
    args = [since, before]
    for key in ('roundId', 'source', 'level', 'ueId', 'resource', 'site', 'operation'):
        if filters.get(key):
            conditions.append(key + ' = ?')
            args.append(filters[key])
    if filters.get('q'):
        conditions.append("""instr(lower(printf('%s %s %s %s %s %s %s %s %s',
            kind,source,level,roundId,ueId,resource,site,operation,detail)),lower(?)) > 0""")
        args.append(filters['q'])
    rows = db.execute('SELECT * FROM observation_events WHERE ' + ' AND '.join(conditions)
                      + ' ORDER BY id DESC LIMIT ?', [*args, limit + 1])
    return [dict(row, detail=json.loads(row['detail'])) for row in rows]
