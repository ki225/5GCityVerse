"""City receipt API composed into the single SQLite ScenarioAuthority owner."""
from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import OPEN_UPPER_WINDOW, age_fresh
from copy import deepcopy
import hashlib
import json
import time

from backend.onprem.core.errors import RoundConflict
from backend.onprem.domain.scenarios.lifecycle import require_transition
from backend.onprem.domain.scenarios.iteration import initial_receipt, transition_receipt

from backend.onprem.storage.core.codec import dumps


def plan_tools():
    """(ResourcePlan, build_schedule): the planning contracts the pure scenario layer may not import."""
    from backend.onprem.domain.intents.resource_plan import build_schedule
    from backend.onprem.domain.intents.resource_plan import ResourcePlan
    return ResourcePlan, build_schedule


def resumable_handoff(current, producer, principal_id):
    handoff = producer.get('applicationHandoff') or {}
    identity = handoff.get('identity') or {}
    interrupted = (current.get('state') == 'recovery_required'
                   and current.get('evidenceRef') == 'interrupted-scenario-ownership')
    key = identity.get('commandKey')
    if (current.get('state') != 'releasing_current' and not interrupted
            or producer.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
            or not principal_id or not key or current.get('principalId') != principal_id
            or identity.get('principalId') != principal_id or not current.get('roundId')
            or current['roundId'] != identity.get('roundId') or current['roundId'] != producer.get('roundId')
            or current.get('requestId') != producer.get('requestId')
            or handoff != (current.get('controlReceipt') or {}).get('handoff')
            or handoff.get('phase') in (None, 'complete') or (not interrupted and not handoff.get('paused'))):
        return None
    markers = [a for a in producer.get('actions', ()) if a.get('kind') == 'demand_traffic_drain_requested']
    if len(markers) == 1 and markers[0].get('commandKey') == key and all(
            markers[0].get(field) == producer.get(field)
            for field in ('roundId','requestId','allocationId','demandId','generation')):
        return key


class ClosedHandoffNetwork:
    """In-process terminal census, bound to one unreleased handoff sequence."""
    def __init__(self, value, producer):
        self.encoded=dumps(value, compact=False)
        self.round_id=producer['roundId']
        self.sequence=producer['sequence']
        self.command_key=producer['applicationHandoff']['identity']['commandKey']
        self.closed_at=time.monotonic()

    def read(self, *, snapshot=None, command_key=None):
        value=json.loads(self.encoded)
        if (value.get('validUntil',False) is not None or not age_fresh(time.monotonic()-self.closed_at, OPEN_UPPER_WINDOW)
                or snapshot is not None and ((snapshot.get('roundId'),snapshot.get('sequence'),command_key)
                    != (self.round_id,self.sequence,self.command_key))):
            raise RoundConflict('Current network closure or handoff sequence changed')
        return value


def initialize_control_events(db):
    db.execute('CREATE TABLE IF NOT EXISTS scenario_control_events ('
               'command_key TEXT PRIMARY KEY, round_id TEXT NOT NULL, digest TEXT NOT NULL, '
               'revision INTEGER NOT NULL, value TEXT NOT NULL)')


class ScenarioControlReceipts:
    """Trusted adapter API. Recording proof never dispatches an external action."""

    def read_control(self, round_id, *, authority_revision=None, receipt_ref=None):
        """Read an exact authority receipt; this is not a city snapshot revision.

        Event receipts are immutable. A requested revision that was not archived
        for this scenario must fail rather than silently returning newer state.
        This query records no event and never dispatches or reconciles an action.
        """
        if type(round_id) is not str or not round_id:
            raise RoundConflict('Exact scenario identity required')
        if authority_revision is not None and (
                type(authority_revision) is not int or authority_revision < 0):
            raise RoundConflict('Exact nonnegative authority revision required')
        if receipt_ref is not None and (authority_revision is None or type(receipt_ref) is not str
                                       or not receipt_ref or len(receipt_ref) > 128):
            raise RoundConflict('Receipt identity requires an exact authority revision')
        with self.rounds.database.readonly_connection(snapshot=False) as db:
            if authority_revision is not None:
                row = db.execute('SELECT value FROM scenario_control_events '
                                 'WHERE round_id=? AND revision=? AND (? IS NULL OR command_key=?)',
                                 (round_id, authority_revision, receipt_ref, receipt_ref)).fetchone()
                if row is None:
                    raise RoundConflict('Requested scenario control revision unavailable')
                return json.loads(row[0])
            current = self._current(db)
            if current.get('roundId') == round_id:
                return deepcopy(current.get('controlReceipt') or initial_receipt(round_id))
            row = db.execute('SELECT value FROM scenario_control_events WHERE round_id=? '
                             'ORDER BY revision DESC LIMIT 1', (round_id,)).fetchone()
            if row is None:
                raise RoundConflict('Scenario control receipt unavailable')
            return json.loads(row[0])

    def record_control_event(self, round_id, *, expected_revision, command_key,
                             principal_id, event, payload):
        """CAS/idempotent trusted receipt write; no retry/cleanup/deploy side effect."""
        if (type(round_id) is not str or not round_id or type(command_key) is not str
                or not 0 < len(command_key) <= 128 or type(principal_id) is not str
                or not principal_id or type(expected_revision) is not int or expected_revision < 0):
            raise RoundConflict('Exact control identity and expected revision required')
        try:
            encoded = dumps(dict(roundId=round_id, principalId=principal_id,
                                      event=event, payload=payload), compact=False)
        except (TypeError, ValueError):
            raise RoundConflict('Control event is not canonical JSON') from None
        digest = hashlib.sha256(encoded.encode()).hexdigest()
        with self.rounds.database.connection() as db:
            current = self._current(db)
            prior = db.execute('SELECT round_id,digest,value FROM scenario_control_events '
                               'WHERE command_key=?', (command_key,)).fetchone()
            if prior:
                if prior[0] != round_id or prior[1] != digest:
                    raise RoundConflict('Control command identity reused with different input')
                return json.loads(prior[2])
            if (current.get('roundId') != round_id or current['revision'] != expected_revision
                    or current.get('principalId') not in {None, principal_id}):
                raise RoundConflict('Scenario control owner or revision changed')
            row = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (round_id,)).fetchone()
            if row is None or row[1] != 0 or json.loads(row[0]).get('stage') == 'completed':
                raise RoundConflict('Control event requires a live scenario')
            receipt = current.get('controlReceipt') or initial_receipt(round_id)
            if receipt.get('principalId') not in {None, principal_id}:
                raise RoundConflict('Scenario receipt owner changed')
            if event == 'execution-result':
                self.validate_handoff_result(db, round_id, principal_id, payload)
            if event == 'manual-retry':
                for op, state in (payload.get('reconciledOperations') or {}).items():
                    self.validate_handoff_result(db, round_id, principal_id, dict(
                        operationId=op, state=state, nativeReceipt=(payload.get('nativeReceipts') or {}).get(op)))
            receipt = transition_receipt(receipt, event, payload, plan_tools=plan_tools())
            receipt['principalId'] = principal_id
            target = {'ready-for-decision': 'optimizing', 'deciding': 'planning',
                      'decided': 'planning', 'applying': 'applying', 'verifying': 'measuring',
                      'awaiting-observation': 'measuring', 'waiting-user': 'steady',
                      'paused': 'recovery_required', 'aborted': 'recovery_required'}.get(receipt['phase'], current['state'])
            if event in {'decision-assessment', 'decision-discussion-retry'}:
                # Read-only AI discussion never indicates an unknown native
                # effect or grants the normal scenario handoff/execution gate.
                target = 'steady'
            if event == 'manual-retry' and receipt['phase'] == 'ready-for-decision':
                # A retried revert leaves recovery through planning (the revert runs next).
                target = 'planning'
            # A checked placement or historical authorization can resume execution after discussion.
            starts_prepared_execution = ((event == 'managed-plan-prepared' or
                event == 'system-authorization' and payload['state'] == 'allowed') and current['state'] == 'steady'
                and receipt['phase'] == 'decided' and target == 'planning')
            # A stop condition (no-progress, max-rounds) that waited for the revert of a
            # harmful round settles the run directly once that revert succeeded.
            completes_pending_stop = (event == 'round-reverted' and receipt['phase'] == 'waiting-user'
                and current['state'] == 'optimizing' and target == 'steady')
            if target != current['state'] and not starts_prepared_execution and not completes_pending_stop:
                require_transition(current['state'], target)
            revision = max(current['revision']+1, time.time_ns()//1000)
            receipt['authorityRevision'] = revision
            updated = dict(current, revision=revision, state=target, controlReceipt=receipt,
                           commandKey=command_key, evidenceRef=command_key)
            changed = db.execute('UPDATE scenario_authority SET revision=?,value=? WHERE singleton=1 AND revision=?',
                                 (revision, dumps(updated, sort=False, compact=False), current['revision'])).rowcount
            if changed != 1:
                raise RoundConflict('Scenario authority revision changed')
            db.execute('INSERT INTO scenario_authority_events VALUES(?,?,?,?,?,?)',
                       (revision, current['state'], target, command_key, command_key, time.time()))
            db.execute('INSERT INTO scenario_control_events VALUES(?,?,?,?,?)',
                       (command_key, round_id, digest, revision, dumps(receipt, sort=False, compact=False)))
            return deepcopy(receipt)

    @staticmethod
    def require_normal_control_gate(current):
        from backend.onprem.storage.scenario.recovery import paused_discussion
        if current.get('state') in ('steady','releasing_current') and paused_discussion(current):
            return
        receipt = current.get('controlReceipt')
        if (not isinstance(receipt, dict) or receipt.get('scenarioRunId') != current.get('roundId')
                or receipt.get('userActionEligible') is not True
                or receipt.get('stopReason') not in {'explicit-no-op', 'max-rounds', 'verified-objectives-met', 'no-progress'}):
            raise RoundConflict('scenario.ai_iteration_gate_closed')
        if receipt.get('phase') != 'waiting-user' or receipt.get('abort') is not None:
            raise RoundConflict('scenario.ai_iteration_gate_closed')
        if not current.get('principalId'):
            raise RoundConflict('scenario.manual_application_handoff_required')

    def begin_application_handoff(self, round_id, *, principal_id, command_key, next_run_id=None):
        """Manual normal control only; atomically fence any new traffic/AI dispatch."""
        if (not all(type(v) is str and 0 < len(v) <= 128 for v in (round_id, principal_id, command_key))
                or next_run_id is not None and (type(next_run_id) is not str or not next_run_id or next_run_id == round_id)):
            raise RoundConflict('Exact manual handoff identity required')
        with self.rounds.database.connection() as db:
            current = self._current(db)
            row = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (round_id,)).fetchone()
            snapshot = json.loads(row[0]) if row else {}
            old = snapshot.get('applicationHandoff')
            identity = dict(roundId=round_id, principalId=principal_id, commandKey=command_key, nextScenarioRunId=next_run_id)
            if old:
                # The same end intent (round, principal, next run) under a NEW key resumes the original handoff
                # and is bound to its original key; a different intent is still a conflict.
                if {k: v for k, v in old['identity'].items() if k != 'commandKey'} != {
                        k: v for k, v in identity.items() if k != 'commandKey'}:
                    raise RoundConflict('Manual handoff replay differs')
                command_key = old['identity']['commandKey']
                if not row[1] and current['state'] != 'releasing_current':
                    if resumable_handoff(current, snapshot, principal_id) != command_key:
                        raise RoundConflict('Interrupted manual handoff authority differs')
                    current = self._move(db,current,'releasing_current',command_key=command_key,evidence_ref=command_key)
                if old.get('paused') and not row[1]:
                    old.update(paused=False, reason=None)
                    snapshot['sequence'] += 1
                    db.execute('UPDATE rounds SET snapshot=? WHERE round_id=?', (dumps(snapshot, sort=False, compact=False), round_id))
                    self._archive_handoff(db, current, old)
                if row[1] and old.get('phase') == 'complete':
                    return dict(deepcopy(old), releaseProof=deepcopy(snapshot.get('releaseProof') or {'applicationOnly': True}))
                return deepcopy(old)
            from backend.onprem.storage.scenario.recovery import (failed_discussion_read, pre_ai_manual_end,
                settled_plan_manual_end)
            manual_only=(failed_discussion_read(db,current) or pre_ai_manual_end(db,snapshot,current)
                or settled_plan_manual_end(db,current))
            if (row is None or row[1] or snapshot.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
                    or current.get('roundId') != round_id or current.get('principalId') != principal_id
                    or not manual_only and current['state'] not in {'steady', 'releasing_current'}):
                raise RoundConflict('Manual handoff requires its current typed scenario owner')
            if not manual_only:
                self.require_normal_control_gate(current)
            if next_run_id is not None and current.get('pendingRoundId') != next_run_id:
                raise RoundConflict('Next scenario has not been admitted')
            value = dict(identity=identity, phase='requested', receipts={}, paused=False, reason=None)
            marker = dict(id=command_key, kind='demand_traffic_drain_requested',
                schema='cityverse.demand-traffic-drain/v1', roundId=round_id, requestId=snapshot['requestId'],
                allocationId=snapshot['allocationId'], demandId=snapshot['demandId'],
                generation=snapshot['generation'], commandKey=command_key)
            if any(a.get('kind') == marker['kind'] for a in snapshot['actions']):
                raise RoundConflict('A different drain already owns this scenario')
            snapshot.update(applicationHandoff=value, sequence=snapshot['sequence'] + 1,
                            actions=[*snapshot['actions'], marker])
            db.execute('UPDATE rounds SET snapshot=? WHERE round_id=?', (dumps(snapshot, sort=False, compact=False), round_id))
            if current['state'] != 'releasing_current':
                self._move(db, current, 'releasing_current', command_key=command_key, evidence_ref=command_key)
            self._archive_handoff(db, self._current(db), value)
            return deepcopy(value)

    def record_application_handoff(self, round_id, *, command_key, stage, receipt):
        stages = ('network-before', 'traffic-stopped', 'save-input', 'results-saved', 'applications-cleaned', 'network-after')
        with self.rounds.database.connection() as db:
            current = self._current(db)
            row = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (round_id,)).fetchone()
            snapshot = json.loads(row[0]) if row else {}
            handoff = snapshot.get('applicationHandoff')
            if (not handoff or handoff['identity']['commandKey'] != command_key
                    or current.get('roundId') != round_id or row[1]):
                raise RoundConflict('Application handoff owner changed')
            receipts = handoff['receipts']
            if stage in receipts:
                if receipts[stage] != receipt:
                    raise RoundConflict('Application handoff receipt replay differs')
                return deepcopy(handoff)
            if len(receipts) >= len(stages) or stages[len(receipts)] != stage:
                raise RoundConflict('Application handoff stage order violated')
            receipts[stage] = deepcopy(receipt)
            handoff.update(phase=stage, paused=False, reason=None)
            snapshot['sequence'] += 1
            db.execute('UPDATE rounds SET snapshot=? WHERE round_id=?', (dumps(snapshot, sort=False, compact=False), round_id))
            self._archive_handoff(db, current, handoff)
            return deepcopy(handoff)

    def pause_application_handoff(self, round_id, *, command_key, reason):
        with self.rounds.database.connection() as db:
            current = self._current(db)
            row = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (round_id,)).fetchone()
            snapshot = json.loads(row[0]) if row else {}
            handoff = snapshot.get('applicationHandoff')
            if not handoff or handoff['identity']['commandKey'] != command_key or row[1]:
                raise RoundConflict('Application handoff owner changed')
            handoff.update(paused=True, reason=str(reason))
            snapshot['sequence'] += 1
            db.execute('UPDATE rounds SET snapshot=? WHERE round_id=?', (dumps(snapshot, sort=False, compact=False), round_id))
            self._archive_handoff(db, current, handoff)
            return deepcopy(handoff)

    def complete_application_handoff(self, round_id, *, command_key, completion_proof=None):
        with self.rounds.database.connection() as db:
            current = self._current(db)
            row = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (round_id,)).fetchone()
            snapshot = json.loads(row[0]) if row else {}
            handoff = snapshot.get('applicationHandoff')
            if not handoff or handoff['identity']['commandKey'] != command_key:
                raise RoundConflict('Application handoff owner changed')
            if row[1] and handoff['phase'] == 'complete':
                return deepcopy(snapshot)
            proof = handoff['receipts']
            from datetime import datetime, timezone
            now = datetime.now(timezone.utc)
            try:
                fresh = deepcopy(completion_proof)
                network, apps, traffic = fresh['network'], fresh['applications'], fresh['traffic']
                current_network = type(completion_proof.get('network')) is ClosedHandoffNetwork
                if current_network:
                    network = completion_proof['network'].read(snapshot=snapshot,command_key=command_key)
                    fresh['network'] = network
                started = iso_datetime(fresh['captureStartedAt'])
                # Whole-city continuity evidence is optional: when the census could not be settled, the owned
                # release (traffic stopped, results saved, applications and consumers verified absent) is still
                # proven exactly below and the network continuity is recorded as unproven.
                unproven = any(isinstance(v, dict) and v.get('unavailable') is True
                               for v in (network, proof['network-before'], proof['network-after']))
                valid = (fresh['scenarioRunId'] == round_id and fresh['commandKey'] == command_key
                    and (unproven or network['complete'] is True and bool(network['snapshotRevision'])
                         and bool(network['evidenceRefs'])) and apps['scenarioRunId'] == round_id
                    and apps['complete'] is True and apps['nativeAbsent'] is True
                    and apps['consumersAbsent'] is True and bool(apps['evidenceRefs'])
                    and apps['resultId'] == proof['results-saved']['resultId']
                    and apps['instances'] == proof['applications-cleaned']['instances']
                    and traffic['scenarioRunId'] == round_id and traffic['state'] == 'stopped'
                    and traffic['operationId'] == command_key
                    and traffic['evidence']['round_id'] == round_id
                    and traffic['evidence']['demand_id'] == snapshot['demandId']
                    and traffic['evidence']['complete'] is True and traffic['evidence']['native_absent'] is True
                    and bool(traffic['evidence']['evidence_ref'])
                    and started <= iso_datetime(traffic['evidence']['observed_at']) <= now)
                for value in (network, apps):
                    if value is network and unproven:
                        continue
                    valid = valid and started <= iso_datetime(value['observedAt']) <= now
                    if value is not network or not current_network:
                        valid = valid and now < iso_datetime(value['validUntil'])
                if not unproven:
                    valid = valid and all(network[key] == proof['network-before'][key]
                                          for key in ('nf', 'registrations', 'sessions'))
            except (KeyError, TypeError, ValueError, AttributeError):
                valid = False
            if not valid:
                raise RoundConflict('Fresh exact completion absence and retained network proof required')
            if (current.get('roundId') != round_id or handoff['paused'] or handoff['phase'] != 'network-after'
                    or proof['results-saved'].get('state') != 'saved'
                    or proof['applications-cleaned'].get('state') != 'removed'
                    or not unproven and any(proof['network-before'][key] != proof['network-after'][key]
                                            for key in ('nf', 'registrations', 'sessions'))):
                raise RoundConflict('Owned application cleanup and retained network proof required')
            handoff.setdefault('completionProofs', []).append(fresh)
            handoff.update(phase='complete')
            snapshot.update(stage='completed', cleanupStatus='verified', sequence=snapshot['sequence'] + 1,
                            releaseProof={'applicationOnly': True, 'commandKey': command_key,
                                          'resultId': proof['results-saved']['resultId'],
                                          'networkContinuity': 'unproven' if unproven else 'proven'})
            db.execute('UPDATE rounds SET snapshot=?,released=1 WHERE round_id=?',
                       (dumps(snapshot, sort=False, compact=False), round_id))
            if current.get('queueId'):
                queue = db.execute("UPDATE scenario_submissions SET state='completed',error_code=NULL WHERE queue_id=? "
                                   "AND request_id=? AND round_id=? AND state='active'",
                                   (current['queueId'],snapshot['requestId'],round_id))
                if queue.rowcount != 1:
                    raise RoundConflict('Completed handoff submission ownership changed')
            self._archive_handoff(db, current, handoff)
            # Existing queue transition keeps the next exact definition and its
            # independent city claim; no NF/allocation/session release occurs.
            self.round_completed(db, snapshot)
            updated = self._current(db)
            updated.pop('controlReceipt', None)
            db.execute('UPDATE scenario_authority SET value=? WHERE singleton=1', (dumps(updated, sort=False, compact=False),))
            return deepcopy(snapshot)

    @staticmethod
    def _archive_handoff(db, current, handoff):
        revision = max(current['revision'] + 1, time.time_ns() // 1000)
        receipt = deepcopy(current.get('controlReceipt') or initial_receipt(current['roundId']))
        receipt.setdefault('principalId',current['principalId'])
        receipt.update(handoff=deepcopy(handoff), authorityRevision=revision)
        key = 'handoff:' + hashlib.sha256(dumps(handoff, compact=False, strict=False).encode()).hexdigest()
        key += ':' + str(revision)
        updated = dict(current, revision=revision, controlReceipt=receipt, evidenceRef=key)
        db.execute('UPDATE scenario_authority SET revision=?,value=? WHERE singleton=1 AND revision=?',
                   (revision, dumps(updated, sort=False, compact=False), current['revision']))
        db.execute('INSERT INTO scenario_control_events VALUES(?,?,?,?,?)',
                   (key, current['roundId'], key, revision, dumps(receipt, sort=False, compact=False)))

    def read_application_handoff_completion(self, round_id, *, principal_id, command_key):
        with self.rounds.database.readonly_connection(snapshot=True) as db:
            row = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (round_id,)).fetchone()
            value = json.loads(row[0]) if row else {}
            handoff = value.get('applicationHandoff', {})
            identity = handoff.get('identity', {})
            if (row is None or row[1] != 1 or value.get('stage') != 'completed'
                    or value.get('cleanupStatus') != 'verified' or handoff.get('phase') != 'complete'
                    or identity.get('principalId') != principal_id or identity.get('commandKey') != command_key):
                raise RoundConflict('Exact completed application handoff required')
            return value
