"""Durable scenario submissions and lifecycle records."""
from copy import deepcopy
import hashlib
import json
import time

from backend.onprem.domain.scenarios.demand import RequestIdConflict
from backend.onprem.core.errors import RoundConflict
from backend.onprem.storage.core.connection import open_db
from backend.onprem.storage.core.codec import dumps

DISPATCH_FAILURES = frozenset({
    'BASELINE_OBSERVATION_PENDING', 'DISPATCH_LEDGER_BUSY',
    'DISPATCH_REJECTED', 'DISPATCH_UNCLASSIFIED',
})


class ScenarioScheduleRepository:
    def __init__(self, database, *, initialize=True):
        self.database = database
        if initialize:
            self.initialize()

    def initialize(self):
        with self.database.connection() as db:
            db.execute('CREATE TABLE IF NOT EXISTS scenario_submissions ('
                       'ordinal INTEGER PRIMARY KEY AUTOINCREMENT, queue_id TEXT UNIQUE NOT NULL, '
                       'request_id TEXT UNIQUE NOT NULL, fingerprint TEXT NOT NULL, body TEXT NOT NULL, '
                       'state TEXT NOT NULL, round_id TEXT, submitted_at REAL NOT NULL, error_code TEXT)')
            db.execute('CREATE TABLE IF NOT EXISTS scenario_start_work (queue_id TEXT PRIMARY KEY, principal TEXT NOT NULL)')
            db.execute('CREATE TRIGGER IF NOT EXISTS scenario_start_work_cancel AFTER UPDATE OF state '
                       "ON scenario_submissions WHEN NEW.state='cancelled' BEGIN "
                       'DELETE FROM scenario_start_work WHERE queue_id=NEW.queue_id; END')
            db.execute('CREATE TABLE IF NOT EXISTS scenario_lifecycle ('
                       'round_id TEXT PRIMARY KEY, value TEXT NOT NULL)')
            db.execute('CREATE INDEX IF NOT EXISTS scenario_submission_state_ordinal '
                       'ON scenario_submissions(state,ordinal)')
            db.execute('CREATE TABLE IF NOT EXISTS scenario_submission_waits ('
                       'queue_id TEXT PRIMARY KEY, value TEXT NOT NULL, next_check_at REAL NOT NULL)')

    @staticmethod
    def _city_definitions(db, config_revision, run_id=None):
        """Decode immutable submissions, never infer city demands from plain counts."""
        import msgspec
        from backend.onprem.domain.city.scenario import ScenarioDefinition
        from backend.onprem.core.struct_digest import digest
        result = []
        rows = db.execute('SELECT round_id,body,fingerprint FROM scenario_submissions '
                          "WHERE round_id IS NOT NULL AND json_extract(body,'$.cityScenarioDefinition.configRevision')=? "
                          'AND (? IS NULL OR round_id=?) ORDER BY ordinal',
                          (config_revision, run_id, run_id)).fetchall()
        for run_id, encoded, fingerprint in rows:
            body = json.loads(encoded)
            if 'cityScenarioDefinition' not in body:
                continue
            if ScenarioScheduleRepository._encoded(body)[1] != fingerprint:
                raise RoundConflict('Immutable scenario submission fingerprint differs')
            try:
                scenario = msgspec.convert(body['cityScenarioDefinition'], type=ScenarioDefinition, strict=True)
            except (TypeError, ValueError) as exc:
                raise RoundConflict('Typed city scenario definition is malformed') from exc
            if (scenario.scenario_run_id != run_id or not scenario.scenario_revision.strip()
                    or body.get('cityScenarioDefinitionDigest') != digest(scenario)):
                raise RoundConflict('Immutable scenario identity or digest differs')
            if scenario.config_revision == config_revision:
                result.append(scenario)
        keys = [(s.scenario_run_id, s.scenario_revision) for s in result]
        if len(set(keys)) != len(keys):
            raise RoundConflict('Ambiguous immutable scenario definition')
        return tuple(result)

    def read_city_definition(self, run_id, *, config_revision, scenario_revision):
        """Exact read-only authority port; missing never means latest/current."""
        if any(type(v) is not str or not v.strip() for v in (run_id, config_revision, scenario_revision)):
            raise RoundConflict('Exact city scenario identity and revisions required')
        with self.database.readonly_connection(snapshot=True) as db:
            matches = [s for s in self._city_definitions(db, config_revision, run_id)
                       if s.scenario_run_id == run_id and s.scenario_revision == scenario_revision]
        return matches[0] if len(matches) == 1 else None

    @staticmethod
    def _encoded(body):
        value = dumps(body)
        return value, hashlib.sha256(value.encode()).hexdigest()

    @staticmethod
    def _receipt(db, row, *, position=...):
        if row is None:
            return None
        ordinal, queue_id, request_id, _fingerprint, body, state, round_id, submitted_at, error = row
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
        wait = db.execute('SELECT value,next_check_at FROM scenario_submission_waits WHERE queue_id=?', (queue_id,)).fetchone()
        if wait:
            result['_wait'] = {**json.loads(wait[0]), 'next_check_at': wait[1]}
        return result

    def find(self, *, queue_id=None, request_id=None):
        key, value = ('queue_id', queue_id) if queue_id is not None else ('request_id', request_id)
        with open_db(self.database.path, mode='create', fenced=False) as db:
            receipt = self._receipt(db, db.execute('SELECT * FROM scenario_submissions WHERE '+key+'=?', (value,)).fetchone())
            if receipt is None and queue_id is not None:
                return self.cancelled_attempt(db, queue_id)
            return receipt

    @staticmethod
    def cancelled_attempt(db, queue_id):
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='scenario_cancelled_attempts'").fetchone():
            return None
        row = db.execute('SELECT receipt FROM scenario_cancelled_attempts WHERE queue_id=?', (queue_id,)).fetchone()
        return json.loads(row[0]) if row else None

    def archive_withdrawn(self, db, row):
        """Move the immutable receipt to history inside the replacement admission transaction."""
        queue_id = row[1]
        db.execute('CREATE TABLE IF NOT EXISTS scenario_cancelled_attempts '
                   '(queue_id TEXT PRIMARY KEY, receipt TEXT NOT NULL)')
        db.execute('INSERT INTO scenario_cancelled_attempts VALUES(?,?)',
                   (queue_id, dumps(self._receipt(db, row), sort=False, compact=False)))
        db.execute('DELETE FROM scenario_submissions WHERE queue_id=?', (queue_id,))

    def replay(self, body):
        receipt = self.find(request_id=body['requestId'])
        if receipt is not None and receipt['configuration'] != body:
            raise RequestIdConflict('Request ID is already bound to a different scenario')
        return receipt

    @staticmethod
    def _submission_definition(body):
        import msgspec
        from backend.onprem.domain.city.scenario import ScenarioDefinition
        from backend.onprem.core.struct_digest import digest
        if 'cityScenarioDefinition' not in body:
            if 'cityScenarioDefinitionDigest' in body:
                raise RoundConflict('Scenario definition digest has no definition')
            return None
        try:
            definition = msgspec.convert(body['cityScenarioDefinition'], type=ScenarioDefinition, strict=True)
        except (TypeError, ValueError) as exc:
            raise RoundConflict('Typed city scenario definition is malformed') from exc
        if (any(not value.strip() for value in (definition.scenario_run_id,
                definition.scenario_revision, definition.config_revision))
                or body.get('cityScenarioDefinitionDigest') != digest(definition)):
            raise RoundConflict('Typed city scenario identity or digest differs')
        return definition

    def current_participants(self, current, *, config_revision=None):
        """Return the positions pinned to the live round, never the latest draft."""
        expected = current.get('cityScenarioDefinitionDigest')
        if current.get('stage') == 'completed' or not expected:
            return ()
        submission = self.find(request_id=current['requestId'])
        if not submission or submission['roundId'] != current['roundId']:
            raise RoundConflict('Live scenario position owner differs')
        body = submission['configuration']
        definition = self._submission_definition(body)
        if (definition is None or definition.scenario_run_id != current['roundId']
                or (config_revision is not None and definition.config_revision != config_revision)
                or body['cityScenarioDefinitionDigest'] != expected):
            raise RoundConflict('Live scenario position digest differs')
        return definition.participants

    def entries(self):
        with open_db(self.database.path, mode='create', fenced=False) as db:
            rows = db.execute("SELECT * FROM scenario_submissions WHERE state IN ('queued','dispatching','blocked') ORDER BY ordinal").fetchall()
            position, result = 0, []
            for row in rows:
                if row[5] == 'queued':
                    position += 1
                result.append(self._receipt(db, row, position=position if row[5] == 'queued' else None))
            return result

    def pending_workspace_start(self):
        with self.database.readonly_connection() as db:
            row = db.execute('SELECT w.queue_id,w.principal,s.body FROM scenario_start_work w '
                'JOIN scenario_submissions s ON s.queue_id=w.queue_id '
                "WHERE s.state IN ('queued','active') ORDER BY s.ordinal LIMIT 1").fetchone()
        return (row[0], row[1], json.loads(row[2])) if row else None

    def finish_workspace_start(self, queue_id, error=None):
        with self.database.connection() as db:
            if error:
                db.execute("UPDATE scenario_submissions SET error_code=?,state=CASE WHEN state='queued' THEN "
                    "'blocked' ELSE state END WHERE queue_id=? AND state IN ('active','queued')", (error, queue_id))
            db.execute('DELETE FROM scenario_start_work WHERE queue_id=?', (queue_id,))

    @staticmethod
    def _write_wait(db, queue_id, condition, dispatch_failure):
        if dispatch_failure is not None and (
                type(dispatch_failure) is not str or dispatch_failure not in DISPATCH_FAILURES):
            raise ValueError('Invalid dispatch failure classification')
        if condition is None:
            if dispatch_failure is not None:
                raise ValueError('Dispatch classification requires a wait record')
            db.execute('DELETE FROM scenario_submission_waits WHERE queue_id=?', (queue_id,))
            return
        value = condition.record()
        if dispatch_failure is not None:
            value['dispatch_failure'] = dispatch_failure
        db.execute('INSERT INTO scenario_submission_waits VALUES(?,?,?) '
                   'ON CONFLICT(queue_id) DO UPDATE SET value=excluded.value,next_check_at=excluded.next_check_at',
                   (queue_id, dumps(value, sort=False, compact=False), time.time() + condition.retry_after))

    def transition(self, queue_id, state, *, expected=None, round_id=None, error=None,
                   condition=None, dispatch_failure=None):
        if state not in {'queued', 'dispatching', 'active', 'completed', 'cancelled', 'blocked', 'interrupted'}:
            raise ValueError('Invalid submission state')
        with self.database.connection() as db:
            row = db.execute('SELECT * FROM scenario_submissions WHERE queue_id=?', (queue_id,)).fetchone()
            if row is None:
                raise KeyError(queue_id)
            if expected is not None and row[5] not in expected:
                raise RoundConflict('Submission is no longer in the expected state')
            definition = self._submission_definition(json.loads(row[4]))
            if definition is not None and (row[6] != definition.scenario_run_id
                    or round_id is not None and round_id != definition.scenario_run_id):
                raise RoundConflict('Typed scenario run binding cannot change')
            db.execute('UPDATE scenario_submissions SET state=?,round_id=coalesce(?,round_id),error_code=? WHERE queue_id=?',
                       (state, round_id, error, queue_id))
            self._write_wait(db, queue_id, condition, dispatch_failure)
            return self._receipt(db, db.execute('SELECT * FROM scenario_submissions WHERE queue_id=?', (queue_id,)).fetchone())

    def defer(self, queue_id, condition, *, expected=('queued',), dispatch_failure=None):
        """Persist a wait while retaining the request's current dispatch state."""
        with self.database.connection() as db:
            row = db.execute('SELECT * FROM scenario_submissions WHERE queue_id=?', (queue_id,)).fetchone()
            if row is None or row[5] not in expected:
                raise RoundConflict('Submission no longer owns this wait')
            self._write_wait(db, queue_id, condition, dispatch_failure)
            db.execute('UPDATE scenario_submissions SET error_code=NULL WHERE queue_id=?', (queue_id,))
            return self._receipt(db, db.execute('SELECT * FROM scenario_submissions WHERE queue_id=?', (queue_id,)).fetchone())

    def patch_lifecycle(self, round_id, **patch):
        with self.database.connection() as db:
            if not db.execute('SELECT 1 FROM rounds WHERE round_id=?', (round_id,)).fetchone():
                raise KeyError(round_id)
            row = db.execute('SELECT value FROM scenario_lifecycle WHERE round_id=?', (round_id,)).fetchone()
            value = json.loads(row[0]) if row else {}
            value.update(deepcopy(patch))
            value['revision'] = value.get('revision', 0) + 1
            db.execute('INSERT INTO scenario_lifecycle(round_id,value) VALUES(?,?) ON CONFLICT(round_id) DO UPDATE SET value=excluded.value',
                       (round_id, dumps(value, sort=False, compact=False)))

    def lifecycle_record(self, round_id):
        """Return persisted lifecycle metadata without interpreting native state."""
        with open_db(self.database.path, mode='create', fenced=False) as db:
            row = db.execute('SELECT value FROM scenario_lifecycle WHERE round_id=?', (round_id,)).fetchone()
        return json.loads(row[0]) if row else {}
