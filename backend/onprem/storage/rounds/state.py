"""Transactionally derived current state. Historical evidence is never a live input.

SQL triggers cover ordinary and offline writers. Readers do not extend evidence
clocks or reuse an earlier accepted window when the newest window is incomplete.
"""
from __future__ import annotations

import json
from contextlib import closing
from typing import Any

from backend.onprem.core.json_codec import parser_policy, requires_legacy_decode
from backend.onprem.domain.scenarios.demand import idle_snapshot
from backend.onprem.storage.core.codec import dumps


def _current_projection(source):
    return f"""WITH actions AS (
      SELECT key,value,json_extract(value,'$.kind') AS kind
      FROM json_each({source},'$.actions')),
    latest AS (SELECT value FROM actions WHERE kind='traffic_window' ORDER BY key DESC LIMIT 1),
    windows AS (SELECT key,value FROM actions WHERE kind='traffic_window' ORDER BY key DESC
      LIMIT coalesce((SELECT CASE WHEN json_type(value,'$.shardCount')='integer' AND json_extract(value,'$.shardCount') BETWEEN 2 AND 10
        THEN json_extract(value,'$.shardCount') ELSE 1 END FROM latest),1)),
    selected AS (SELECT key,value FROM actions WHERE
      kind IS NULL OR kind NOT IN ('traffic_window','traffic_aggregate','traffic_failure')
      OR json_extract(value,'$.id') IN (SELECT json_extract(value,'$.id') FROM windows)
      OR (kind='traffic_aggregate' AND CASE WHEN json_type(value,'$.shardActionIds')='array'
          THEN json(json_extract(value,'$.shardActionIds')) END=
          (SELECT json_group_array(json_extract(value,'$.id')) FROM (SELECT value FROM windows ORDER BY key)))
      OR (kind='traffic_failure' AND json_extract(value,'$.trafficActionId') IN
          (SELECT json_extract(value,'$.id') FROM windows))
      OR json_type(value,'$.maintenance') IS NOT NULL)
    SELECT json_set(json_remove({source},'$.actions'),'$.actions',
      json((SELECT json_group_array(json(value)) FROM (SELECT value FROM selected ORDER BY key))))"""


def derive_current_state(source):
    return f"""CASE WHEN json_valid({source}) THEN
        CASE WHEN json_type({source},'$.actions')='array'
          AND NOT EXISTS(SELECT 1 FROM json_each({source},'$.actions') WHERE type!='object')
        THEN ({_current_projection(source)}) ELSE {source} END ELSE {source} END"""


_LIVE_SPECS = {
    'round_live_state': '''CREATE TABLE round_live_state (
        round_id TEXT PRIMARY KEY NOT NULL, snapshot TEXT NOT NULL)''',
    'round_live_insert': f'''CREATE TRIGGER round_live_insert AFTER INSERT ON rounds BEGIN
        INSERT OR REPLACE INTO round_live_state VALUES(NEW.round_id,{derive_current_state('NEW.snapshot')}); END''',
    'round_live_update': f'''CREATE TRIGGER round_live_update AFTER UPDATE OF snapshot,round_id ON rounds BEGIN
        DELETE FROM round_live_state WHERE round_id=OLD.round_id;
        INSERT OR REPLACE INTO round_live_state VALUES(NEW.round_id,{derive_current_state('NEW.snapshot')}); END''',
    'round_live_delete': '''CREATE TRIGGER round_live_delete AFTER DELETE ON rounds BEGIN
        DELETE FROM round_live_state WHERE round_id=OLD.round_id; END''',
}


def _live_schema(db):
    return dict(db.execute('SELECT name,sql FROM sqlite_master WHERE name IN ('
                          + ','.join('?' for _ in _LIVE_SPECS) + ')', tuple(_LIVE_SPECS)))


def install_current_state(db):
    """Create the materialized projection in the constructor's writer transaction."""
    if _live_schema(db):
        return
    for sql in _LIVE_SPECS.values():
        db.execute(sql)


def read_current_state(db, round_id=None, *, decode=True):
    """Return only the latest owner and selected window, never a historical round.

    A missing materialized row falls back to fresh SQL derivation.
    """
    owner = db.execute('SELECT round_id FROM rounds ORDER BY ordinal DESC LIMIT 1').fetchone()
    if owner is None:
        if round_id is not None:
            raise KeyError(round_id)
        return idle_snapshot() if decode else dumps(idle_snapshot(), sort=False, compact=False, strict=False)
    if round_id is not None and round_id != owner[0]:
        raise KeyError(round_id)
    row = (db.execute('SELECT snapshot FROM round_live_state WHERE round_id=?', owner).fetchone()
           if _live_schema(db) == _LIVE_SPECS else None)
    if row is None:
        raw = db.execute('SELECT snapshot FROM rounds WHERE round_id=?', owner).fetchone()[0]
        row = db.execute('SELECT ' + derive_current_state('?1'), (raw,)).fetchone()
    if not decode:
        return row[0]
    snapshot = json.loads(row[0])
    return snapshot


"""Transactionally invalidated maintenance metadata for reservation admission.

Only SQL-derived maintenance results are retained, never native evidence or
receipt validation. Every rounds INSERT/UPDATE/DELETE invalidates its entry in
the same SQLite transaction. A missing or modified schema falls back to a full
history scan.
"""




_TABLE = 'reservation_maintenance'
_POLICY = 'reservation_maintenance_policy'
_MAINTENANCE_SPECS = {
    _TABLE: """CREATE TABLE reservation_maintenance (
        round_id TEXT PRIMARY KEY NOT NULL,
        dirty INTEGER NOT NULL CHECK(dirty IN (0,1)),
        pending INTEGER NOT NULL CHECK(pending IN (0,1)))""",
    _POLICY: """CREATE TABLE reservation_maintenance_policy (
        id INTEGER PRIMARY KEY CHECK(id=1), policy TEXT NOT NULL)""",
    'reservation_maintenance_dirty': """CREATE INDEX reservation_maintenance_dirty
        ON reservation_maintenance(round_id) WHERE dirty=1""",
    'reservation_maintenance_pending': """CREATE INDEX reservation_maintenance_pending
        ON reservation_maintenance(round_id) WHERE pending=1""",
    'reservation_maintenance_insert': """CREATE TRIGGER reservation_maintenance_insert
        AFTER INSERT ON rounds BEGIN
        INSERT OR REPLACE INTO reservation_maintenance VALUES(NEW.round_id,1,0);
        END""",
    'reservation_maintenance_update': """CREATE TRIGGER reservation_maintenance_update
        AFTER UPDATE OF snapshot,round_id ON rounds BEGIN
        DELETE FROM reservation_maintenance WHERE round_id=OLD.round_id;
        INSERT OR REPLACE INTO reservation_maintenance VALUES(NEW.round_id,1,0);
        END""",
    'reservation_maintenance_delete': """CREATE TRIGGER reservation_maintenance_delete
        AFTER DELETE ON rounds BEGIN
        DELETE FROM reservation_maintenance WHERE round_id=OLD.round_id;
        END""",
}


def _maintenance_schema(db):
    return {name: sql for name, sql in db.execute(
        'SELECT name,sql FROM sqlite_master WHERE name IN (' + ','.join('?' for _ in _MAINTENANCE_SPECS) + ')',
        tuple(_MAINTENANCE_SPECS))}


def install_maintenance_index(db):
    """Called only by the normal schema-creating constructor, in its transaction."""
    existing = _maintenance_schema(db)
    if existing:
        # Never quietly trust/recreate a partially invalidated index. Existing
        # incompatible objects leave admission on the full scan.
        return
    for sql in _MAINTENANCE_SPECS.values():
        db.execute(sql)


def pending_maintenance(db, *, decode, predicate):
    """Use the caller's held writer fence; preserve predicate/errors/row order."""
    def original():
        with closing(db.execute('SELECT snapshot FROM rounds')) as rows:
            return any(predicate(decode(row[0])) for row in rows)

    if _maintenance_schema(db) != _MAINTENANCE_SPECS:
        return original()
    policy = parser_policy()
    policy_text = dumps(['reservation-maintenance/v1', *policy], sort=False, compact=False, strict=False)
    previous = db.execute('SELECT policy FROM reservation_maintenance_policy WHERE id=1').fetchone()
    if previous != (policy_text,):
        # Interpreter numeric/depth policies can change while a process runs.
        db.execute('UPDATE reservation_maintenance SET dirty=1')
        db.execute('INSERT OR REPLACE INTO reservation_maintenance_policy VALUES(1,?)', (policy_text,))
    # Reconcile metadata coverage through the small covering round_id index,
    # without reading historical snapshot blobs. Also handles removed entries.
    db.execute('INSERT OR IGNORE INTO reservation_maintenance SELECT round_id,1,0 FROM rounds')
    with closing(db.execute('SELECT r.round_id FROM reservation_maintenance AS m '
                            'JOIN rounds AS r ON r.round_id=m.round_id '
                            'WHERE m.dirty=1 OR m.pending=1 ORDER BY r.ordinal')) as rows:
        identifiers = [row[0] for row in rows]
    # Do not mutate the table while its SELECT is active. Retain only small
    # identifiers here, never a list of potentially large snapshot blobs.
    for round_id in identifiers:
        raw = db.execute('SELECT snapshot FROM rounds WHERE round_id=?', (round_id,)).fetchone()[0]
        blocked = predicate(decode(raw))
        db.execute('UPDATE reservation_maintenance SET dirty=0,pending=? WHERE round_id=?',
                   (int(blocked), round_id))
        if blocked:
            return True
    if parser_policy() != policy:
        db.execute('UPDATE reservation_maintenance SET dirty=1')
        return original()
    return False


"""Read reservation maintenance/sequence fields without building evidence trees.

This is not a native-evidence or display decoder. All rows are still read in
the caller's original transaction and evaluated by its maintenance predicate.
"""



try:
    import msgspec
except ImportError:
    msgspec = None


if msgspec is not None:
    class _Action(msgspec.Struct):
        maintenance: Any = msgspec.UNSET

    class _Snapshot(msgspec.Struct):
        gen17PartialRelease: Any = msgspec.UNSET
        gen34PartialRecovery: Any = msgspec.UNSET
        actions: list[_Action] = msgspec.UNSET
        sequence: Any = msgspec.UNSET

    # Any preserves scalar types; the hook keeps CPython's float conversion.
    _DECODER = msgspec.json.Decoder(_Snapshot, float_hook=float)
else:
    _DECODER = None


def decode_reservation_snapshot(raw):
    """Preserve the original JSON errors and malformed maintenance semantics."""
    policy = parser_policy()
    if _DECODER is None or requires_legacy_decode(raw, policy):
        return json.loads(raw)
    try:
        result = msgspec.to_builtins(_DECODER.decode(raw))
    except (msgspec.DecodeError, UnicodeEncodeError, RecursionError):
        return json.loads(raw)
    if parser_policy() != policy:
        return json.loads(raw)
    return result


def closed_window_clause(exclude_retained=False):
    clause = "json_extract(value,'$.kind') IN ('traffic_window','traffic_aggregate')\n    AND json_extract(value,'$.accepted')=1 AND\n    (json_extract(value,'$.cleanupVerified')=1 OR\n     (coalesce(json_extract(value,'$.mode'),'')!='batch'\n      AND json_extract(value,'$.kind')='traffic_window'\n      AND json_extract(value,'$.installed')=1 AND json_extract(value,'$.effectVerified')=1\n      AND json_extract(value,'$.finishedAt') IS NOT NULL))"
    if exclude_retained:
        clause += " AND json_extract(value,'$.id') NOT IN (SELECT value FROM json_each(?))"
    return clause
