"""Durable scenario submissions and lifecycle records."""
import json
import logging
import sqlite3

from backend.onprem.storage.scenario import events


class ScenarioScheduleRepository:
    def __init__(self, database, *, initialize=True):
        self.database = database
        if initialize:
            self.initialize()

    def initialize(self):
        with self.database.connection() as db:
            first = not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='observation_events'").fetchone()
            events.initialize(db)
            db.execute('CREATE TABLE IF NOT EXISTS round_frames (run TEXT, sequence INTEGER, frame TEXT NOT NULL, '
                       'PRIMARY KEY(run,sequence))')
            db.execute('CREATE TABLE IF NOT EXISTS scenario_submissions ('
                       'ordinal INTEGER PRIMARY KEY AUTOINCREMENT, queue_id TEXT UNIQUE NOT NULL, '
                       'request_id TEXT NOT NULL, body TEXT NOT NULL, '
                       'state TEXT NOT NULL, round_id TEXT, submitted_at REAL NOT NULL, error_code TEXT)')
            db.execute('CREATE TABLE IF NOT EXISTS scenario_start_work (queue_id TEXT PRIMARY KEY)')
            db.execute('CREATE TRIGGER IF NOT EXISTS scenario_start_work_cancel AFTER UPDATE OF state '
                       "ON scenario_submissions WHEN NEW.state='cancelled' BEGIN "
                       'DELETE FROM scenario_start_work WHERE queue_id=NEW.queue_id; END')
            db.execute('CREATE TABLE IF NOT EXISTS rounds (ordinal INTEGER PRIMARY KEY AUTOINCREMENT, '
                       'round_id TEXT UNIQUE NOT NULL, network_json TEXT NOT NULL, '
                       'snapshot TEXT NOT NULL, released INTEGER NOT NULL DEFAULT 0)')
            # Private PCC cleanup state (holds SUPI and addresses): kept outside every round snapshot.
            db.execute('CREATE TABLE IF NOT EXISTS pcc_checkpoints (round_id TEXT NOT NULL, demand_id TEXT NOT NULL, '
                       'checkpoint TEXT NOT NULL, PRIMARY KEY(round_id,demand_id))')
            db.execute('CREATE TABLE IF NOT EXISTS city_session_bindings (ue_id TEXT PRIMARY KEY, '
                       'pod_uid TEXT NOT NULL, session_id INTEGER NOT NULL, observed_at TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS intent_traffic_window_archive ('
                       'round_id TEXT NOT NULL, sequence INTEGER NOT NULL, demand_id TEXT NOT NULL, '
                       'sample TEXT NOT NULL, PRIMARY KEY(round_id,sequence))')
            db.execute('CREATE TABLE IF NOT EXISTS rtt_observations (round_id TEXT NOT NULL, observation TEXT NOT NULL)')
            db.execute('CREATE INDEX IF NOT EXISTS scenario_submission_state_ordinal '
                       'ON scenario_submissions(state,ordinal)')
            if first:
                events.migrate_rounds(db)

    @staticmethod
    def _receipt(db, row, *, position=...):
        if row is None:
            return None
        ordinal, queue_id, request_id, body, state, round_id, submitted_at, error = row
        round_state = None
        if state == 'active' and round_id:
            round_state = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (round_id,)).fetchone()
        if position is ...:
            position = db.execute("SELECT count(*) FROM scenario_submissions WHERE state='queued' AND ordinal<=?", (ordinal,)).fetchone()[0] if state == 'queued' else None
        result = {'schemaVersion': 'cityverse.scenario-submission/v1', 'queueId': queue_id,
                'requestId': request_id, 'status': state, 'position': position,
                'configuration': json.loads(body), 'roundId': round_id,
                'submittedAt': submitted_at, 'errorCode': error}
        if round_state is not None:
            result['_round_state'] = round_state
        return result

    def find(self, *, queue_id=None, request_id=None):
        key, value = ('queue_id', queue_id) if queue_id is not None else ('request_id', request_id)
        with self.database.readonly_connection() as db:
            receipt = self._receipt(db, db.execute('SELECT * FROM scenario_submissions WHERE '+key+'=? ORDER BY ordinal DESC LIMIT 1', (value,)).fetchone())
            return receipt

    def entries(self):
        with self.database.readonly_connection() as db:
            rows = db.execute("SELECT * FROM scenario_submissions WHERE state IN ('queued','dispatching','blocked') ORDER BY ordinal").fetchall()
            position, result = 0, []
            for row in rows:
                if row[4] == 'queued':
                    position += 1
                result.append(self._receipt(db, row, position=position if row[4] == 'queued' else None))
            return result

    def pending_workspace_start(self):
        with self.database.readonly_connection() as db:
            row = db.execute('SELECT w.queue_id,s.body FROM scenario_start_work w '
                'JOIN scenario_submissions s ON s.queue_id=w.queue_id '
                "WHERE s.state IN ('queued','active') ORDER BY s.ordinal LIMIT 1").fetchone()
        return (row[0], json.loads(row[1])) if row else None

    def start_trace(self, queue_id):
        """traceparent of the queued event, or None. Telemetry only: a failed lookup never blocks a start."""
        try:
            with self.database.readonly_connection() as db:
                row = db.execute("SELECT json_extract(e.detail,'$.traceparent') FROM scenario_submissions s "
                    'JOIN observation_events e ON e.roundId=s.round_id AND e.operation=s.queue_id '
                    "WHERE s.queue_id=? AND e.kind='queued'", (queue_id,)).fetchone()
        except (sqlite3.Error, OSError) as error:
            logging.getLogger(__name__).warning('Trace link unavailable: %s', error)
            return None
        return row[0] if row else None

    def finish_workspace_start(self, queue_id, error=None):
        with self.database.connection() as db:
            if error:
                row = db.execute('SELECT round_id FROM scenario_submissions WHERE queue_id=?', (queue_id,)).fetchone()
                if row:
                    events.emit(db, row[0], 'scenario', 'startup_failed', level='error', operation=queue_id)
                db.execute("UPDATE scenario_submissions SET error_code=?,state=CASE WHEN state='queued' THEN "
                    "'blocked' ELSE state END WHERE queue_id=? AND state IN ('active','queued')", (error, queue_id))
            db.execute('DELETE FROM scenario_start_work WHERE queue_id=?', (queue_id,))
