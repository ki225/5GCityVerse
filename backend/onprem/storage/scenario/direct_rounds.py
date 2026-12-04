"""Persist direct execution in the submission queue and the round business journal."""
from datetime import datetime, timezone
import json
import time
from uuid import uuid4

from backend.onprem.domain.scenarios.demand import idle_snapshot
from backend.onprem.domain.scenarios.lifecycle import round_released
from backend.onprem.storage.scenario import round_events


def now():
    return datetime.now(timezone.utc).isoformat()


class DirectRounds:
    def __init__(self, schedule):
        self.schedule = schedule
        self.database = schedule.database

    def enqueue(self, body):
        run = body['cityScenarioDefinition']['scenarioRunId']
        encoded = json.dumps(body)
        with self.database.connection() as db:
            previous = db.execute("SELECT queue_id,state FROM scenario_submissions WHERE round_id=? "
                                  "ORDER BY ordinal DESC LIMIT 1", (run,)).fetchone()
            if previous and previous[1] != 'cancelled':
                return previous[0]
            queue = str(uuid4())
            db.execute('INSERT INTO scenario_submissions(queue_id,request_id,body,state,round_id,submitted_at) '
                       "VALUES(?,?,?,'queued',?,?)", (queue, body['requestId'], encoded, run, time.time()))
            db.execute('INSERT INTO scenario_start_work VALUES(?)', (queue,))
            return queue

    def cancel_queued(self, queue):
        from backend.onprem.core.errors import ApplicationError
        with self.database.connection() as db:
            row = db.execute('SELECT * FROM scenario_submissions WHERE queue_id=?', (queue,)).fetchone()
            if not row:
                raise ApplicationError(404, 'SUBMISSION_NOT_FOUND', 'Scenario submission was not found')
            if row[4] == 'cancelled':
                return self.schedule._receipt(db, row)
            if row[4] != 'queued':
                raise ApplicationError(409, 'SUBMISSION_ALREADY_STARTED', 'End the active round')
            db.execute("UPDATE scenario_submissions SET state='cancelled' WHERE queue_id=?", (queue,))
            row = db.execute('SELECT * FROM scenario_submissions WHERE queue_id=?', (queue,)).fetchone()
            return self.schedule._receipt(db, row)

    @staticmethod
    def network_json(value):
        rows = value['startupReceipt']['demands']
        return json.dumps(dict(stage=value['stage'], generation=value['generation'], observedAt=value['observedAt'],
            traffic=sorted({d['ueId'] for d in rows if d.get('receiverVerified')})))

    def network_status(self):
        with self.database.readonly_connection() as db:
            row = db.execute('SELECT network_json FROM rounds ORDER BY ordinal DESC LIMIT 1').fetchone()
            current = json.loads(row[0]) if row else {}
            current['sessions'] = dict(db.execute('SELECT ue_id,pod_uid FROM city_session_bindings'))
            return current

    def current(self, run=None):
        with self.database.readonly_connection() as db:
            row = db.execute('SELECT snapshot FROM rounds WHERE (? IS NULL OR round_id=?) ORDER BY ordinal DESC LIMIT 1',
                             (run, run)).fetchone()
        return json.loads(row[0]) if row else None

    def display(self, run=None):
        with self.database.readonly_connection() as db:
            row = db.execute('SELECT snapshot FROM rounds WHERE (? IS NULL OR round_id=?) ORDER BY ordinal DESC LIMIT 1',
                             (run, run)).fetchone()
            current = json.loads(row[0]) if row else None
            if current and (run or not round_released(current)):
                return current
            entry = db.execute("SELECT queue_id,body,submitted_at FROM scenario_submissions WHERE state='queued' "
                               "AND (? IS NULL OR round_id=?) ORDER BY ordinal LIMIT 1", (run, run)).fetchone()
        if not entry:
            return current
        body = json.loads(entry[1])
        rows = [dict(demandId=d['demandId'], ueId=d['ueId'], serviceId=d['serviceId'], state='queued')
                for d in body['cityScenarioDefinition']['demands']]
        return self.snapshot(body, entry[0], rows, stage='queued',
                             stamp=datetime.fromtimestamp(entry[2], timezone.utc).isoformat())

    @staticmethod
    def snapshot(body, queue, rows, stage='starting', stamp=None):
        definition = body['cityScenarioDefinition']
        run = definition['scenarioRunId']
        stamp = stamp or now()
        value = dict(idle_snapshot(), schemaVersion='cityverse.city-scenario-runtime/v1', roundId=run,
                     requestId=body['requestId'], stage=stage, generation=1, sequence=1,
                     observedAt=stamp, directExecution=True, status=stage, queueId=queue,
                     decisionPolicy=body.get('decisionPolicy') or 'ai',
                     cityScenarioDefinitionDigest=body['cityScenarioDefinitionDigest'],
                     startupReceipt=dict(scenarioRunId=run, configRevision=definition['configRevision'],
                                         scenarioRevision=definition['scenarioRevision'], status=stage, demands=rows))
        count = len(definition['participants'])
        value['allocation'].update(baselineUes=count, total=count)
        return value

    def archived_intervals(self, run, after, through, limit, demands):
        if not demands:
            return []
        with self.database.readonly_connection() as db:
            rows = db.execute("SELECT sample FROM intent_traffic_window_archive WHERE round_id=? "
                              "AND sequence>? AND sequence<=? AND demand_id IN (SELECT value FROM json_each(?)) "
                              "ORDER BY sequence LIMIT ?", (run, after, through, json.dumps(demands), limit))
            return [json.loads(row[0]) for row in rows]

    def decision_inputs(self, run):
        """Read the submitted definition and quality profile, and latest application RTT measurement."""
        with self.database.readonly_connection() as db:
            row = db.execute("SELECT s.body FROM scenario_submissions s JOIN rounds r ON "
                             "s.queue_id=json_extract(r.snapshot,'$.queueId') WHERE r.round_id=?",
                             (run,)).fetchone()
            if not row:
                raise KeyError(run)
            body = json.loads(row[0])
            rtt = db.execute('SELECT observation FROM rtt_observations WHERE round_id=? ORDER BY rowid DESC LIMIT 1',
                             (run,)).fetchone()
        return body, json.loads(rtt[0]) if rtt else None

    def operation(self, key):
        from backend.onprem.domain.scenarios.decision_results import discussion
        with self.database.readonly_connection() as db:
            row = db.execute("SELECT r.round_id,d.value FROM rounds r, json_each(r.snapshot,'$.aiDecisions') d "
                             "WHERE json_extract(d.value,'$.id')=?", (key,)).fetchone()
        if not row:
            from backend.onprem.core.errors import IntentNotFound
            raise IntentNotFound('Decision operation not found')
        run, d = row[0], json.loads(row[1])
        return dict(operation_id=key, kind=d['action'], status=d['phase'], scenarioRunId=run,
                    applied=d['applied'], improved=d['improved'], error=d.get('error'),
                    plan=dict(actions=[d['choice']] if d.get('choice') else []), readback=d.get('readback'),
                    orchestration=discussion(dict(roundId=run, aiDecisions=[d])))

    def begin(self, body, queue, rows):
        definition = body['cityScenarioDefinition']
        run = definition['scenarioRunId']
        with self.database.connection() as db:
            row = db.execute('SELECT snapshot FROM rounds WHERE round_id=?', (run,)).fetchone()
            if row:
                return json.loads(row[0])
            submission = db.execute("SELECT 1 FROM scenario_submissions WHERE queue_id=? AND state='queued'",
                                    (queue,)).fetchone()
            if not submission:
                return None
            value = self.snapshot(body, queue, rows)
            db.execute('INSERT INTO rounds(round_id,network_json,snapshot) VALUES(?,?,?)',
                       (run, self.network_json(value), json.dumps(value)))
            db.execute("UPDATE scenario_submissions SET state='active' WHERE queue_id=?", (queue,))
            count = len(definition['participants'])
            round_events.add(db, run, 'scenario.submitted', f'情境已送出,共 {count} 台 UE', source='scenario',
                             params=dict(ueCount=count), dedupe='submitted')
            return value

    def emit(self, run, kind, text, **fields):
        """Append one event outside a state update (stop requested, paused measurement, kubectl failure)."""
        with self.database.connection() as db:
            return round_events.add(db, run, kind, text, **fields)

    def emit_many(self, run, events):
        """Append parsed network log events in one transaction; the dedupe key makes a repeated line a no-op."""
        with self.database.connection() as db:
            for event in events:
                round_events.add(db, run, event.pop('kind'), event.pop('text'), **event)

    def round_started(self, run):
        """Epoch milliseconds of the round's submission event (where log collection starts), or None."""
        with self.database.readonly_connection() as db:
            return round_events._first_at(db, run, 'scenario.submitted')

    def events(self, run=None, after=0, limit=1000):
        with self.database.readonly_connection() as db:
            if run is None:
                row = db.execute('SELECT round_id FROM rounds ORDER BY ordinal DESC LIMIT 1').fetchone()
                run = row[0] if row else None
            return round_events.read(db, run, after, limit) if run else dict(
                schemaVersion='cityverse.round-events/v1', roundId=None, events=[], nextSeq=after, hasMore=False)

    def event_rounds(self, limit=30):
        """Recent rounds (newest first) for the events page: id, start time, UE count, final stage, event count."""
        with self.database.readonly_connection() as db:
            rows = db.execute("SELECT round_id, json_extract(snapshot,'$.stage') FROM rounds ORDER BY ordinal DESC LIMIT ?",
                              (limit,)).fetchall()
            result = []
            for run, stage in rows:
                first = db.execute("SELECT at, params FROM round_events WHERE round_id=? AND kind='scenario.submitted' "
                                   'ORDER BY seq LIMIT 1', (run,)).fetchone()
                count = db.execute('SELECT COUNT(*) FROM round_events WHERE round_id=?', (run,)).fetchone()[0]
                result.append(dict(roundId=run, startedAt=first[0] if first else None,
                                   ueCount=json.loads(first[1]).get('ueCount') if first else None,
                                   state=stage, eventCount=count))
            return dict(schemaVersion='cityverse.round-event-rounds/v1', rounds=result)

    def _targets(self, db, value):
        row = db.execute('SELECT body FROM scenario_submissions WHERE queue_id=?', (value.get('queueId'),)).fetchone()
        return json.loads(row[0]).get('qualityTargets', {}) if row else {}

    def update(self, run, *, demand=None, stage=None, deferred_failures=None, **patch):
        with self.database.connection() as db:
            row = db.execute('SELECT snapshot FROM rounds WHERE round_id=?', (run,)).fetchone()
            if not row:
                raise KeyError(run)
            value = json.loads(row[0])
            if round_released(value) and (stage != 'completed' or value['stage'] == 'completed'):
                return value
            stamp = now()
            receipt = value['startupReceipt']
            updates = {demand: patch} if demand is not None else (deferred_failures or {})
            targets = None
            for demand_id, fields in updates.items():
                target = next(d for d in receipt['demands'] if d['demandId'] == demand_id)
                sequence = value['sequence'] + 1
                if 'state' in fields or 'cleanupStatus' in fields:
                    status = fields.get('state') or fields['cleanupStatus']
                    event = dict(id=f'{run}:{sequence}', sequence=sequence, timestamp=stamp, at=stamp,
                                 deviceId=target['ueId'], demandId=demand_id, source='scenario', status=status,
                                 level='error' if status in ('failed', 'blocked') else 'info',
                                 message=(fields.get('reason') or fields.get('cleanupError') or status)[:2000])
                    value.setdefault('progressEvents', []).append(event)
                sample = fields.get('receiverMeasurement')
                if sample and sample != target.get('receiverMeasurement'):
                    sample = dict(sample, sequence=sequence, observedAt=stamp, demandId=demand_id,
                                  ueId=target['ueId'], serviceId=target['serviceId'])
                    history = value.setdefault('recentIntervals', [])
                    history.append(sample)
                    db.execute('INSERT INTO intent_traffic_window_archive VALUES(?,?,?,?)',
                               (run, sequence, demand_id, json.dumps(sample)))
                    if sample.get('applicationProbe'):
                        db.execute('INSERT INTO rtt_observations VALUES(?,?)', (run, json.dumps({
                            'demandId': demand_id, 'observedAt': stamp, **sample['applicationProbe']})))
                    if len(history) > 200:
                        value['intervalsDiscardedThrough'] = history.pop(0)['sequence']
                was = dict(state=target.get('state'), pduEstablished=target.get('pduEstablished'))
                target.update(fields, observedAt=stamp)
                if fields.get('pduEstablished') and target.get('podUid') and target.get('pduSessionId'):
                    db.execute('INSERT INTO city_session_bindings VALUES(?,?,?,?) ON CONFLICT(ue_id) '
                               'DO UPDATE SET pod_uid=excluded.pod_uid, session_id=excluded.session_id, '
                               'observed_at=excluded.observed_at',
                               (target['ueId'], target['podUid'], target['pduSessionId'], stamp))
                elif fields.get('pduEstablished') is False:
                    db.execute('DELETE FROM city_session_bindings WHERE ue_id=?', (target['ueId'],))
                value['sequence'] = sequence
                added = bool(sample and sample.get('sequence') == sequence)
                if added:
                    from backend.onprem.domain.scenarios.decision_results import measure
                    measure(value, sample, stamp)
                    targets = targets if targets is not None else self._targets(db, value)
                round_events.demand_events(db, run, value, target, was, fields, targets or {}, added)
            if demand is None:
                value['sequence'] += 1
                event = patch.pop('decisionEvent', None)
                if event:
                    from backend.onprem.domain.scenarios.decision_results import close_timed_out, record_event
                    if event[1] == 'deciding':
                        close_timed_out(value, stamp)
                    record_event(value, event, stamp)
                baseline = patch.pop('interfaceBaseline', None)
                if baseline is not None:
                    key, raw = baseline
                    value.setdefault('initialInterfaces', {}).setdefault(key, raw)
                value.update(patch)
            if stage == 'cleaning':
                from backend.onprem.domain.scenarios.decision_results import record_event
                for decision in value.get('aiDecisions', []):
                    if decision.get('measurementState') == 'awaiting_interval':
                        value['sequence'] += 1
                        record_event(value, (decision['id'], 'applied', dict(measurementState='round_ended')), stamp)
            if demand is None:
                round_events.round_events(db, run, value, stage, patch)
            round_events.ai_events(db, run, value, {d['demandId']: d['ueId'] for d in receipt['demands']})
            if stage:
                value.update(stage=stage, status='ended' if stage == 'completed' else stage)
                receipt['status'] = {'running': 'complete' if all(d['state'] == 'traffic-active' for d in receipt['demands'])
                                     else 'partial', 'completed': 'ended'}.get(stage, stage)
            value['observedAt'] = stamp
            ended = round_released(value)
            db.execute('UPDATE rounds SET snapshot=?, network_json=?, released=? WHERE round_id=?',
                       (json.dumps(value), self.network_json(value), ended, run))
            if ended:
                db.execute("UPDATE scenario_submissions SET state='completed' WHERE round_id=?", (run,))
                db.execute('DELETE FROM scenario_start_work WHERE queue_id=?', (value['queueId'],))
            return value
