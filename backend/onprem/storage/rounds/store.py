"""Initialize round storage and its scenario authority tables in the same transaction."""
from __future__ import annotations
import time
from backend.onprem.storage.rounds import managed_handoff
from backend.onprem.storage.scenario.control import initialize_control_events
from backend.onprem.storage.core.codec import dumps


def initialize_authority_schema(db):
    initialize_control_events(db)
    managed_handoff.initialize(db)
    db.execute('CREATE TABLE IF NOT EXISTS readiness_probe_retries (command_id TEXT PRIMARY KEY, '
               'round_id TEXT NOT NULL UNIQUE, principal TEXT NOT NULL)')
    db.execute('CREATE TABLE IF NOT EXISTS city_native_dispatch ('
               'command_id TEXT PRIMARY KEY, round_id TEXT NOT NULL, value TEXT NOT NULL, '
               'status TEXT NOT NULL, terminal_readback_ref TEXT)')
    db.execute('CREATE TABLE IF NOT EXISTS scenario_authority ('
               'singleton INTEGER PRIMARY KEY CHECK(singleton=1), revision INTEGER NOT NULL, '
               'value TEXT NOT NULL)')
    db.execute('CREATE TABLE IF NOT EXISTS scenario_authority_events ('
               'revision INTEGER PRIMARY KEY, prior_state TEXT NOT NULL, state TEXT NOT NULL, '
               'command_key TEXT NOT NULL, evidence_ref TEXT NOT NULL, recorded_at REAL NOT NULL)')
    if db.execute('SELECT 1 FROM scenario_authority WHERE singleton=1').fetchone():
        return
    initial_revision = time.time_ns() // 1000
    value = {'schemaVersion': 'cityverse.scenario-authority/v1',
             'state': 'idle', 'revision': initial_revision,
             'roundId': None, 'requestId': None,
             'queueId': None, 'pendingRoundId': None,
             'commandKey': 'initialize',
             'evidenceRef': 'empty-or-released-ledger',
             'principalId': None, 'cityScope': None,
             'continuityPolicy': None,
             'interruptionDeadlineAt': None}
    db.execute('INSERT INTO scenario_authority VALUES(1,?,?)',
               (initial_revision, dumps(value, sort=False, compact=False)))

from backend.onprem.core.errors import RoundConflict
from backend.onprem.storage.core.connection import open_db
from backend.onprem.storage.rounds import state as live_state
from backend.onprem.storage.rounds.state import closed_window_clause, derive_current_state


RAW_TABLE = 'CREATE TABLE IF NOT EXISTS batch_raw_receipts (\nround_id TEXT NOT NULL, action_id TEXT NOT NULL, binding_sha TEXT NOT NULL,\nraw_sha TEXT NOT NULL, raw_json TEXT NOT NULL, PRIMARY KEY(round_id,action_id))'
REPORTS_TABLE = 'CREATE TABLE IF NOT EXISTS canonical_batch_reports (\nround_id TEXT NOT NULL, action_id TEXT NOT NULL, binding_sha TEXT NOT NULL,\nreports_sha TEXT NOT NULL, reports_json TEXT NOT NULL, PRIMARY KEY(round_id,action_id))'
ARCHIVE_TABLE = 'CREATE TABLE IF NOT EXISTS batch_archived_receipts (\nround_id TEXT NOT NULL, action_id TEXT NOT NULL, binding_sha TEXT NOT NULL,\nraw_sha TEXT NOT NULL, reports_sha TEXT, PRIMARY KEY(round_id,action_id))'


class RoundSQL:
    """Fixed single-statement SQL for the round journal; callers provide the held transaction."""

    @staticmethod
    def latest_snapshot(db):
        return db.execute(("SELECT snapshot FROM rounds ORDER BY ordinal DESC LIMIT 1"))

    @staticmethod
    def snapshot_by_id(db, parameters):
        return db.execute(("SELECT snapshot FROM rounds WHERE round_id=?"), parameters)

    @staticmethod
    def latest_owner(db):
        return db.execute(("SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1"))

    @staticmethod
    def snapshot_and_release(db, parameters):
        return db.execute(("SELECT snapshot,released FROM rounds WHERE round_id=?"), parameters)

    @staticmethod
    def service_identity(db):
        return db.execute(("SELECT json_object('roundId',r.round_id,'generation',json_extract(l.snapshot,'$.generation'),"
        "'populationRevision',coalesce(json_extract(l.snapshot,'$.populationRevision'),0),"
        "'schemaVersion',json_extract(l.snapshot,'$.schemaVersion'),"
        "'devices',json(coalesce(json_extract(l.snapshot,'$.devices'),'[]')),"
        "'perSession',json(coalesce(json_extract(l.snapshot,'$.perSession'),'[]')),"
        "'perUe',json(coalesce(json_extract(l.snapshot,'$.perUe'),'[]'))) "
        "FROM rounds r JOIN round_live_state l ON l.round_id=r.round_id ORDER BY r.ordinal DESC LIMIT 1"))

    @staticmethod
    def request_receipt(db, parameters):
        return db.execute(("SELECT fingerprint,snapshot FROM rounds WHERE request_id=?"), parameters)

    @staticmethod
    def derive_current_record(db, parameters):
        return db.execute(('SELECT ' + derive_current_state('?1')), parameters)

    @staticmethod
    def has_unreleased_round(db):
        return db.execute(("SELECT 1 FROM rounds WHERE released=0"))

    @staticmethod
    def insert_round(db, parameters):
        return db.execute(("INSERT INTO rounds(round_id,request_id,fingerprint,snapshot) VALUES(?,?,?,?)"), parameters)

    @staticmethod
    def replace_snapshot(db, parameters):
        return db.execute(("UPDATE rounds SET snapshot=? WHERE round_id=?"), parameters)

    @staticmethod
    def release_round(db, parameters):
        return db.execute(("UPDATE rounds SET snapshot=?,released=1 WHERE round_id=?"), parameters)

    @staticmethod
    def retain_completed_observation_cas(db, parameters):
        return db.execute(("UPDATE rounds SET snapshot=json_set(snapshot,'$.latestCompletedObservation',json(?),'$.sequence',?) "
        "WHERE round_id=? AND json_extract(snapshot,'$.sequence')=? AND released=0"), parameters)

    @staticmethod
    def latest_release_state(db):
        return db.execute(('SELECT round_id,released FROM rounds ORDER BY ordinal DESC LIMIT 1'))

    @staticmethod
    def latest_closed_cohort(db, parameters, exclude_retained):
        closed = closed_window_clause(exclude_retained)
        return db.execute(("SELECT coalesce(json_array_length(value,'$.shardActionIds'),json_extract(value,'$.shardCount')),json_extract(value,'$.kind') FROM "
        "json_each((SELECT snapshot FROM rounds WHERE round_id=?),'$.actions') WHERE "+closed+
        " ORDER BY cast(key AS INTEGER) DESC LIMIT 1"), parameters)

    @staticmethod
    def retained_window_ids(db, parameters, exclude_retained):
        closed = closed_window_clause(exclude_retained)
        return db.execute(("SELECT json_extract(value,'$.id') FROM "
        "json_each((SELECT snapshot FROM rounds WHERE round_id=?),'$.actions') WHERE "+closed+
        " ORDER BY cast(key AS INTEGER) DESC LIMIT ?"), parameters)

    @staticmethod
    def closed_window_records(db, parameters, exclude_retained):
        closed = closed_window_clause(exclude_retained)
        return db.execute(("SELECT value FROM json_each((SELECT snapshot FROM rounds WHERE round_id=?),'$.actions') WHERE " + closed), parameters)

    @staticmethod
    def retained_actions(db, parameters, exclude_retained):
        closed = closed_window_clause(exclude_retained)
        return db.execute(("SELECT coalesce(json_group_array(json(value)),'[]') FROM "
        "json_each((SELECT snapshot FROM rounds WHERE round_id=?),'$.actions') WHERE NOT ("+closed+")"), parameters)

    @staticmethod
    def replace_actions(db, parameters):
        return db.execute(("UPDATE rounds SET snapshot=json_set(snapshot,'$.actions',json(?)) WHERE round_id=?"), parameters)

    @staticmethod
    def begin_measurement_cas(db, parameters):
        return db.execute(("UPDATE rounds SET snapshot=json_set(snapshot,'$.stage',?,'$.measurements',json('[]'),'$.sequence',?) "
        "WHERE round_id=? AND json_extract(snapshot,'$.sequence')=? AND released=0"), parameters)


    @staticmethod
    def latest_round_id(db):
        return db.execute(('SELECT round_id FROM rounds ORDER BY ordinal DESC LIMIT 1'))

    @staticmethod
    def latest_round(db):
        return db.execute(('SELECT round_id,snapshot FROM rounds ORDER BY ordinal DESC LIMIT 1'))

    @staticmethod
    def round_table_exists(db):
        return db.execute(("SELECT 1 FROM sqlite_master WHERE type='table' AND name='rounds'"))

    @staticmethod
    def latest_generation(db):
        return db.execute(("SELECT round_id,json_extract(snapshot,'$.generation') FROM rounds ORDER BY ordinal DESC LIMIT 1"))

    @staticmethod
    def table_exists(db, parameters):
        return db.execute(("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?"), parameters)

    @staticmethod
    def action_ids(db, parameters):
        return db.execute(("SELECT json_extract(value,'$.id') FROM json_each("
        "(SELECT snapshot FROM rounds WHERE round_id=?),'$.actions')"), parameters)


class ReceiptSQL:
    """Fixed SQL for raw/canonical/archived batch receipts and RTT sidecars."""

    @staticmethod
    def rtt_table_exists(db):
        return db.execute(("SELECT 1 FROM sqlite_master WHERE name='rtt_observations'"))

    @staticmethod
    def selected_rtt_records(db, parameters):
        identifiers = parameters[2:]
        return db.execute(('SELECT traffic_action_id,observation FROM rtt_observations '
        'WHERE round_id=? AND generation=? AND traffic_action_id IN ('
        + ','.join('?' for _ in identifiers) + ')'), parameters)

    @staticmethod
    def rtt_records(db, parameters):
        return db.execute(("SELECT traffic_action_id,observation FROM rtt_observations WHERE round_id=? AND generation=?"), parameters)

    @staticmethod
    def ensure_window_archive_schema(db):
        return db.execute(('CREATE TABLE IF NOT EXISTS intent_traffic_window_archive '
        '(round_id TEXT,action_id TEXT,receipt TEXT,PRIMARY KEY(round_id,action_id))'))

    @staticmethod
    def archive_closed_windows(db, parameters, exclude_retained):
        closed = closed_window_clause(exclude_retained)
        return db.execute(("INSERT OR IGNORE INTO intent_traffic_window_archive SELECT ?,json_extract(value,'$.id'),value "
        "FROM json_each((SELECT snapshot FROM rounds WHERE round_id=?),'$.actions') WHERE "+closed), parameters)

    @staticmethod
    def rtt_record(db, parameters):
        return db.execute(("SELECT observation FROM rtt_observations WHERE round_id=? AND generation=? AND traffic_action_id=?"), parameters)

    @staticmethod
    def insert_rtt_record(db, parameters):
        return db.execute(("INSERT OR IGNORE INTO rtt_observations VALUES(?,?,?,?)"), parameters)


    @staticmethod
    def archive_installed(db):
        return bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='batch_archived_receipts'").fetchone())

    @staticmethod
    def install_archive(db):
        db.execute(ARCHIVE_TABLE)
        db.execute('CREATE TABLE IF NOT EXISTS intent_traffic_window_archive '
            '(round_id TEXT,action_id TEXT,receipt TEXT,PRIMARY KEY(round_id,action_id))')
        # Once its bytes have passed binding/hash checks, an archived action cannot
        # be rewritten to manufacture cleanup authority. The index is immutable too.
        for name, sql in {
            'batch_archive_immutable_update': "BEFORE UPDATE ON intent_traffic_window_archive WHEN EXISTS(SELECT 1 FROM batch_archived_receipts WHERE round_id=OLD.round_id AND action_id=OLD.action_id)",
            'batch_archive_immutable_delete': "BEFORE DELETE ON intent_traffic_window_archive WHEN EXISTS(SELECT 1 FROM batch_archived_receipts WHERE round_id=OLD.round_id AND action_id=OLD.action_id)",
            'batch_archive_index_immutable_update': 'BEFORE UPDATE ON batch_archived_receipts',
            'batch_archive_index_immutable_delete': 'BEFORE DELETE ON batch_archived_receipts',
            'batch_archive_immutable_insert': "BEFORE INSERT ON intent_traffic_window_archive WHEN EXISTS(SELECT 1 FROM batch_archived_receipts WHERE round_id=NEW.round_id AND action_id=NEW.action_id) AND NEW.receipt IS NOT (SELECT receipt FROM intent_traffic_window_archive WHERE round_id=NEW.round_id AND action_id=NEW.action_id)",
            'batch_archive_raw_immutable_update': 'BEFORE UPDATE ON batch_raw_receipts WHEN EXISTS(SELECT 1 FROM batch_archived_receipts WHERE round_id=OLD.round_id AND action_id=OLD.action_id)',
            'batch_archive_raw_immutable_delete': 'BEFORE DELETE ON batch_raw_receipts WHEN EXISTS(SELECT 1 FROM batch_archived_receipts WHERE round_id=OLD.round_id AND action_id=OLD.action_id)',
            'batch_archive_reports_immutable_update': 'BEFORE UPDATE ON canonical_batch_reports WHEN EXISTS(SELECT 1 FROM batch_archived_receipts WHERE round_id=OLD.round_id AND action_id=OLD.action_id)',
            'batch_archive_reports_immutable_delete': 'BEFORE DELETE ON canonical_batch_reports WHEN EXISTS(SELECT 1 FROM batch_archived_receipts WHERE round_id=OLD.round_id AND action_id=OLD.action_id)',
        }.items():
            db.execute(f"CREATE TRIGGER IF NOT EXISTS {name} {sql} BEGIN SELECT RAISE(ABORT,'Immutable archived batch ownership'); END")

    @staticmethod
    def current_archive_clause(db, table):
        if not ReceiptSQL.archive_installed(db):
            return '1'
        if table not in {'batch_raw_receipts', 'canonical_batch_reports'}:
            raise ValueError('Unknown immutable receipt table')
        return f'NOT EXISTS(SELECT 1 FROM batch_archived_receipts archived WHERE archived.round_id={table}.round_id AND archived.action_id={table}.action_id)'

    @staticmethod
    def control_rows(db, round_id, identifiers):
        clause = ReceiptSQL.current_archive_clause(db, 'batch_raw_receipts')
        sql = 'SELECT action_id,binding_sha,raw_sha FROM batch_raw_receipts WHERE round_id=? AND '+clause
        sql += ' AND action_id IN ('+','.join('?' for _ in identifiers)+')'
        return {a:(b,h) for a,b,h in db.execute(sql,(round_id,*identifiers)).fetchall()}

    @staticmethod
    def raw_record(db, parameters):
        return db.execute(('SELECT binding_sha,raw_sha,raw_json FROM batch_raw_receipts WHERE round_id=? AND action_id=?'), parameters)

    @staticmethod
    def has_unowned_raw(db, parameters):
        authority = parameters[1:]
        current = ReceiptSQL.current_archive_clause(db, 'batch_raw_receipts')
        marks = ",".join("?" for _ in parameters[1:])
        return db.execute(('SELECT 1 FROM batch_raw_receipts WHERE round_id=? AND ' + current
        + (' AND action_id NOT IN (' + marks + ')' if authority else '') + ' LIMIT 1'), parameters)

    @staticmethod
    def owned_raw_ids(db, parameters):
        current = ReceiptSQL.current_archive_clause(db, 'batch_raw_receipts')
        marks = ",".join("?" for _ in parameters[1:])
        return db.execute(('SELECT action_id FROM batch_raw_receipts WHERE round_id=? AND ' + current
        + ' AND action_id IN (' + marks + ')'), parameters)

    @staticmethod
    def current_raw_hashes(db, parameters):
        ids = parameters[1:]
        return db.execute(('SELECT action_id,binding_sha,raw_sha FROM batch_raw_receipts WHERE round_id=? AND ' + ReceiptSQL.current_archive_clause(db, 'batch_raw_receipts')
        + ' AND action_id IN (' + ','.join('?' for _ in ids) + ')'), parameters)

    @staticmethod
    def raw_exists(db, parameters):
        return db.execute(('SELECT 1 FROM batch_raw_receipts WHERE round_id=? AND action_id=?'), parameters)

    @staticmethod
    def reports_table_exists(db):
        return db.execute(("SELECT 1 FROM sqlite_master WHERE name='canonical_batch_reports' AND type='table'"))

    @staticmethod
    def selected_report_records(db, parameters):
        current = ReceiptSQL.current_archive_clause(db, 'canonical_batch_reports')
        wanted = parameters[1:]
        return db.execute(('SELECT action_id,binding_sha,reports_sha,reports_json FROM canonical_batch_reports '
        'WHERE round_id=? AND ' + current + ' AND action_id IN (' + ','.join('?' for _ in wanted) + ')'), parameters)

    @staticmethod
    def has_unowned_reports(db, parameters):
        current = ReceiptSQL.current_archive_clause(db, 'canonical_batch_reports')
        identifiers = parameters[1:]
        marks = ",".join("?" for _ in parameters[1:])
        return db.execute(('SELECT 1 FROM canonical_batch_reports WHERE round_id=? AND ' + current
            + (' AND action_id NOT IN (' + marks + ')' if identifiers else '') + ' LIMIT 1'), parameters)

    @staticmethod
    def owned_report_records(db, parameters):
        current = ReceiptSQL.current_archive_clause(db, 'canonical_batch_reports')
        marks = ",".join("?" for _ in parameters[1:])
        return db.execute(('SELECT action_id,binding_sha,reports_sha,reports_json FROM canonical_batch_reports WHERE round_id=? AND ' + current
        + ' AND action_id IN (' + marks + ')'), parameters)

    @staticmethod
    def owned_report_hashes(db, parameters):
        current = ReceiptSQL.current_archive_clause(db, 'canonical_batch_reports')
        marks = ",".join("?" for _ in parameters[1:])
        return db.execute(('SELECT action_id,binding_sha,reports_sha FROM canonical_batch_reports WHERE round_id=? AND ' + current
        + ' AND action_id IN (' + marks + ')'), parameters)

    @staticmethod
    def selected_report_texts(db, parameters):
        current = ReceiptSQL.current_archive_clause(db, 'canonical_batch_reports')
        wanted = parameters[1:]
        return db.execute(('SELECT action_id,reports_json FROM canonical_batch_reports WHERE round_id=? AND ' + current + ' AND action_id IN ('
        + ','.join('?' for _ in wanted) + ')'), parameters)

    @staticmethod
    def insert_report_record(db, parameters):
        return db.execute(('INSERT INTO canonical_batch_reports VALUES(?,?,?,?,?)'), parameters)

    @staticmethod
    def report_record(db, parameters):
        return db.execute(('SELECT binding_sha,reports_sha,reports_json FROM canonical_batch_reports WHERE round_id=? AND action_id=?'), parameters)

    @staticmethod
    def archived_window(db, parameters):
        return db.execute(('SELECT receipt FROM intent_traffic_window_archive WHERE round_id=? AND action_id=?'), parameters)

    @staticmethod
    def insert_archived_window(db, parameters):
        return db.execute(('INSERT OR IGNORE INTO intent_traffic_window_archive VALUES(?,?,?)'), parameters)

    @staticmethod
    def archive_has_records(db, parameters):
        return db.execute(('SELECT 1 FROM batch_archived_receipts WHERE round_id=? LIMIT 1'), parameters)

    @staticmethod
    def archive_triggers(db):
        return db.execute(("SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE 'batch_archive_%'"))

    @staticmethod
    def archived_ids_exist(db, parameters):
        ids = parameters[1:]
        return db.execute(('SELECT 1 FROM batch_archived_receipts WHERE round_id=? AND action_id IN ('
            + ','.join('?' for _ in ids) + ') LIMIT 1'), parameters)

    @staticmethod
    def archived_index_record(db, parameters):
        return db.execute(('SELECT round_id,action_id,binding_sha,raw_sha,reports_sha FROM batch_archived_receipts WHERE round_id=? AND action_id=?'), parameters)

    @staticmethod
    def insert_archive_index(db, parameters):
        return db.execute(('INSERT OR IGNORE INTO batch_archived_receipts VALUES(?,?,?,?,?)'), parameters)

    @staticmethod
    def current_receipts_exist(db, table):
        if table not in {'batch_raw_receipts','canonical_batch_reports'}:
            raise ValueError('Unknown immutable receipt table')
        clause = ReceiptSQL.current_archive_clause(db, table)
        queries = {
            'batch_raw_receipts': 'SELECT 1 FROM batch_raw_receipts WHERE ',
            'canonical_batch_reports': 'SELECT 1 FROM canonical_batch_reports WHERE ',
        }
        return db.execute(queries[table] + clause + ' LIMIT 1')


def initialize(database):
    database.path.parent.mkdir(parents=True, exist_ok=True)
    with database.connection() as db:
        db.execute("CREATE TABLE IF NOT EXISTS rounds (ordinal INTEGER PRIMARY KEY AUTOINCREMENT, "
                   "round_id TEXT UNIQUE NOT NULL, request_id TEXT UNIQUE NOT NULL, "
                   "fingerprint TEXT NOT NULL, snapshot TEXT NOT NULL, released INTEGER NOT NULL DEFAULT 0)")
        db.execute("CREATE INDEX IF NOT EXISTS rounds_unreleased ON rounds(released) WHERE released=0")
        initialize_authority_schema(db)
        db.execute(RAW_TABLE)
        db.execute(REPORTS_TABLE)
        ReceiptSQL.install_archive(db)
        db.execute("CREATE TABLE IF NOT EXISTS rtt_observations (round_id TEXT NOT NULL, generation INTEGER NOT NULL, "
                   "traffic_action_id TEXT NOT NULL, observation TEXT NOT NULL, PRIMARY KEY(round_id,generation,traffic_action_id))")
        live_state.install_maintenance_index(db)
        live_state.install_current_state(db)


def check_existing(database):
    with open_db(database.path, mode='ro', timeout=10) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if not {'rounds','batch_raw_receipts'} <= tables:
        raise RoundConflict('Existing RoundLedger schema is incomplete')
