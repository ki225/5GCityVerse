"""Reconcile journaled startup with the round workload authority."""
from __future__ import annotations
import json
import re
from dataclasses import dataclass
from backend.onprem.core.errors import RoundConflict
from backend.onprem.storage.core.codec import dumps


_DIGEST = re.compile(r'[0-9a-f]{64}\Z')


@dataclass(frozen=True)
class CurrentStartupReconciliation:
    """Materialized server readback for history, never current/write authority.

    JSON history intentionally has no deserializer into this transport type.
    The receiving ledger still verifies its live owner/run/command/sequence.
    """
    record_json: str

    @classmethod
    def create(cls, result):
        if type(result) is not dict or result.get('validUntil', object()) is not None:
            raise ValueError('Current read-only reconciliation requires explicit null data expiry')
        return cls(dumps(result))

    def to_record(self):
        value = json.loads(self.record_json)
        if type(value) is not dict:
            raise ValueError('Materialized current reconciliation record required')
        return value


def _id(value):
    return type(value) is str and 0 < len(value) <= 128


def _record(row):
    if row is None:
        raise RoundConflict('Scenario authority was not initialized')
    result = json.loads(row[1])
    if type(result) is not dict or result.get('revision') != row[0]:
        raise RoundConflict('Scenario authority record is malformed')
    return result


def settled_partial_plan(first, formal_id):
    """A verified multi-action round closed by plan-settled with an applied subset.

    Every row agrees with planResult and its own receipts (settled_plan_rows);
    only succeeded/failed/not-executed are terminal, unknown never is.
    """
    from backend.onprem.domain.scenarios.iteration import settled_plan_rows
    states = settled_plan_rows(first)
    return (states is not None and (first.get('decision') or {}).get('formalOperationId') == formal_id
            and set(states.values()) <= {'succeeded', 'failed', 'not-executed'}
            and 'succeeded' in states.values())

from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.json_codec import same_persisted
from backend.onprem.core.time_codec import EVIDENCE_WINDOW
import time
from backend.onprem.domain.scenarios.lifecycle import ROUND_STATES


class _RoundWorkloadAuthorityMixin:
    def begin_city_startup(self, request_id, *, principal_id, definition_digest, snapshot_revision, queue_id=None):
        """Bind the exact admitted definition to a producer without rebuilding residents."""
        if not _id(snapshot_revision) or not _DIGEST.fullmatch(definition_digest):
            raise RoundConflict('Exact startup definition and snapshot required')
        with self.rounds.database.connection() as db:
            current = self._current(db)
            submission = db.execute('SELECT body,fingerprint,round_id FROM scenario_submissions WHERE request_id=?',
                                    (request_id,)).fetchone()
            body = json.loads(submission[0]) if submission else {}
            run_id = body.get('cityScenarioDefinition', {}).get('scenarioRunId')
            scope = current.get('cityScope')
            if queue_id is not None and queue_id != current.get('queueId'):
                raise RoundConflict('Startup submission attempt changed')
            if (not _id(run_id) or submission[2] != run_id or current.get('requestId') != request_id
                    or current.get('principalId') != principal_id or current.get('roundId') != run_id
                    or body.get('cityScenarioDefinitionDigest') != definition_digest or not isinstance(scope, dict)):
                raise RoundConflict('Startup no longer owns exact admitted city definition')
            old = db.execute('SELECT snapshot FROM rounds WHERE round_id=?', (run_id,)).fetchone()
            if old:
                value = json.loads(old[0])
                if value.get('cityScenarioDefinitionDigest') != definition_digest or value.get('requestId') != request_id:
                    raise RoundConflict('Startup producer identity changed')
                return value
            if current['state'] != 'preparing_scenario' or db.execute('SELECT 1 FROM rounds WHERE released=0').fetchone():
                raise RoundConflict('Prior scenario application cleanup is not committed')
            value = dict(schemaVersion='cityverse.city-scenario-runtime/v1', roundId=run_id,
                requestId=request_id, allocationId=scope['allocation_id'], demandId=scope['demand_id'],
                allocationMode='continuous', stage='starting', sequence=1, generation=1,
                cityScenarioDefinitionDigest=definition_digest, snapshotRevision=snapshot_revision,
                startupReceipt={'demands': []}, actions=[], cleanupStatus='not-started',
                ownedTrafficMembers=[])
            db.execute('INSERT INTO rounds(round_id,request_id,fingerprint,snapshot) VALUES(?,?,?,?)',
                       (run_id, request_id, submission[1], dumps(value, sort=False, compact=False)))
            db.execute("UPDATE scenario_submissions SET state='active' WHERE request_id=?", (request_id,))
            self._move(db, current, 'starting_traffic', command_key=request_id, evidence_ref=snapshot_revision)
            return value

    def record_city_startup(self, request_id, *, principal_id, startup_receipt, expected_sequence):
        with self.rounds.database.connection() as db:
            current = self._current(db)
            row = db.execute('SELECT snapshot,released FROM rounds WHERE request_id=?', (request_id,)).fetchone()
            value = json.loads(row[0]) if row else {}
            if (row is None or row[1] or current.get('requestId') != request_id
                    or current.get('principalId') != principal_id or current['state'] not in {'starting_traffic','baseline_measuring'}
                    or value.get('sequence') != expected_sequence or type(startup_receipt) is not dict
                    or type(startup_receipt.get('demands')) is not list):
                raise RoundConflict('Startup producer owner or sequence changed')
            demands = startup_receipt['demands']
            if current['state']=='baseline_measuring':
                # The collector subsequently closes the city summary. Its
                # summary fields cannot change already qualified workloads.
                # Compare as persisted JSON: the in-memory receipt carries tuples (msgspec.to_builtins)
                # where the stored copy has lists, which made every unchanged receipt look replaced.
                if value.get('stage')!='running' or not same_persisted(demands, value['startupReceipt']['demands']):
                    raise RoundConflict('Verified startup workload changed')
            elif demands and all(d.get('state')=='traffic-active' for d in demands):
                from backend.onprem.storage.scenario.recovery import validate_report
                from backend.onprem.core.errors import RoundRuntimeBlocked
                body = db.execute('SELECT body FROM scenario_submissions WHERE request_id=?',(request_id,)).fetchone()
                expected = {(r['demandId'],r['ueId']) for r in json.loads(body[0])['cityScenarioDefinition']['demands']}
                if len(expected)!=len(demands) or expected!={(r['demandId'],r['ueId']) for r in demands}:
                    raise RoundConflict('Original workload demand cohort changed')
                try:
                    for demand in demands:
                        report, = demand['workloadReports']
                        validate_report(value['roundId'],demand,report)
                except RoundRuntimeBlocked:
                    # Retain every row if sequential admission took longer than
                    # the first native window. A stale cohort cannot start AI.
                    pass
                else:
                    value['stage']='running'
                    self._move(db,current,'baseline_measuring',command_key=request_id,
                               evidence_ref=startup_receipt['snapshotRevision'])
            value.update(startupReceipt=startup_receipt, sequence=expected_sequence + 1)
            db.execute('UPDATE rounds SET snapshot=? WHERE request_id=?', (dumps(value, sort=False, compact=False), request_id))
            return value

    def recovered_workload(self, round_id, *, principal, command_key, sequence, reports, snapshot_revision, detached_baseline=False):
        from backend.onprem.storage.scenario.recovery import recoverable, validate_report
        from datetime import datetime, timezone
        with self.rounds.database.connection() as db:
            control = self._current(db)
            record = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?',(round_id,)).fetchone()
            value = json.loads(record[0]) if record else {}
            if (not record or record[1] or control.get('principalId') != principal or value.get('sequence') != sequence
                    or not recoverable(db,value,control,detached_baseline=detached_baseline) or not snapshot_revision or not reports):
                raise RoundConflict('Running workload recovery owner or producer changed')
            rows = value['startupReceipt']['demands']
            if set(reports) != {r['demandId'] for r in rows}:
                raise RoundConflict('Retained workload demand set changed')
            for row in rows:
                report = reports[row['demandId']]
                prior = (row.get('workloadReports') or [None])[0]
                if prior:
                    unchanged=('binding','nativeJobId','receiverPodUid','direction','endpoint','port','flow_id',
                               'durationSeconds','offeredTargetMbps','nativeProcesses','serviceRoute')
                    if any(prior.get(k)!=report.get(k) for k in unchanged) or report['startedAt']<=prior['finishedAt']:
                        raise RoundConflict('Interrupted baseline workload changed or window is not newer')
                validate_report(round_id,row,report)
                row.update(state='traffic-active',reason=None,workloadReports=[report])
                row.pop('diagnosticType',None)
            now = datetime.now(timezone.utc).isoformat()
            entry = dict(commandKey=command_key,actor=principal,result=dict(scenarioRunId=round_id,
                status='workload-recovered',executionResumed=False,observedAt=now))
            value.update(sequence=sequence+1,stage='running',workloadRecovery=entry)
            value['startupReceipt'].update(status='running',reason=None,snapshotRevision=snapshot_revision,
                observedAt=now,aiAdjustmentEligible=False)
            if value.get('workloadObservations'):
                self._append_workload_observation(value,round_id,sequence,
                    [dict(demandId=row['demandId'],workloadReports=row['workloadReports']) for row in rows])
            db.execute('UPDATE rounds SET snapshot=? WHERE round_id=?',(dumps(value, sort=False, compact=False),round_id))
            if control.get('controlReceipt'):
                if control['state']=='recovery_required':
                    from backend.onprem.storage.scenario.recovery import paused_discussion
                    self._move(db,control,'steady' if paused_discussion(control) else 'optimizing',
                               command_key=command_key,evidence_ref=snapshot_revision,
                               resume_predecision=True)
                return entry
            if control['state']=='recovery_required':
                control=self._move(db,control,'starting_traffic',command_key=command_key,
                    evidence_ref='retained-workload-observed',resume_pdu=True)
            if control['state']!='baseline_measuring':
                self._move(db,control,'baseline_measuring',command_key=command_key,evidence_ref=snapshot_revision)
            return entry

    def record_city_workload_observation(self, round_id, *, principal_id, expected_sequence, reports):
        """Append newly closed native windows, without renewing startup authority."""
        from copy import deepcopy
        from backend.onprem.domain.evidence.measurements import validate_window
        with self.rounds.database.connection() as db:
            current = self._current(db)
            row = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (round_id,)).fetchone()
            value = json.loads(row[0]) if row else {}
            if (row is None or row[1] or current.get('roundId') != round_id
                    or current.get('principalId') != principal_id
                    or current.get('state') in {'releasing_current','shutting_down','idle'}
                    or value.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
                    or value.get('sequence') != expected_sequence or value.get('stage') == 'completed'
                    or value.get('applicationHandoff') or type(reports) is not list or not reports):
                raise RoundConflict('Exact active workload observation owner required')
            active = [d for d in value['startupReceipt']['demands'] if d['state'] == 'traffic-active']
            if len(reports) != len(active) or {r.get('demandId') for r in reports} != {d['demandId'] for d in active}:
                raise RoundConflict('Workload observation changed active demand cohort')
            for item in reports:
                original = next(d for d in active if d['demandId'] == item['demandId'])
                prior = original['workloadReports']
                windows = item.get('workloadReports')
                if type(windows) is not list or len(windows) != 1 or len(prior) != 1:
                    raise RoundConflict('Exact workload window required')
                old, new = prior[0], windows[0]
                fields = ('binding','receiverPodUid','endpoint','port','direction','durationSeconds',
                          'offeredTargetMbps','flow_id','nativeJobId','continuous','nativeProcesses','serviceRoute')
                if (any(new.get(k) != old.get(k) for k in fields)
                        or new['startedAt'] <= old['finishedAt']):
                    raise RoundConflict('New workload window changed native job or chronology')
                validate_window(dict(binding=old['binding'],receiver_uid=old['receiverPodUid'],
                    endpoint=old['endpoint'],port=old['port'],direction=old['direction'],
                    duration=old['durationSeconds'],offered_mbps=old['offeredTargetMbps']),new)
            entry = self._append_workload_observation(value,round_id,expected_sequence,reports)
            db.execute('UPDATE rounds SET snapshot=? WHERE round_id=?',(dumps(value, sort=False, compact=False),round_id))
            return deepcopy(entry)

    @staticmethod
    def _append_workload_observation(value,round_id,expected_sequence,reports):
        from copy import deepcopy
        from backend.onprem.domain.intents.contracts import compact_json_digest
        history = value.get('workloadObservations', [])
        observed = min(r['workloadReports'][0]['finishedAt'] for r in reports)
        if history and observed <= history[-1]['observedAt']:
            raise RoundConflict('Workload observation is not newer')
        if history:
            previous = {d['demandId']:d['workloadReports'][0] for d in history[-1]['demands']}
            if (set(previous) != {d['demandId'] for d in reports}
                    or any(d['workloadReports'][0]['startedAt'] <= previous[d['demandId']]['finishedAt']
                           for d in reports)):
                raise RoundConflict('Workload observation overlaps a previously closed window')
        entry = dict(schemaVersion='cityverse.workload-observation/v1',scenarioRunId=round_id,
            definitionDigest=value['cityScenarioDefinitionDigest'],generation=value['generation'],
            baseSequence=expected_sequence,observedAt=observed,validUntil=EVIDENCE_WINDOW.valid_until(observed),
            demands=deepcopy(reports))
        entry['evidenceRef'] = compact_json_digest(entry)
        value.update(workloadObservations=[*history,entry],sequence=expected_sequence+1)
        return entry

    def record_city_startup_reconciliation(self, round_id, *, principal_id, command_key,
                                         expected_sequence, result):
        """Append a read-only native reconciliation; never rewrite startup authority."""
        from copy import deepcopy
        from datetime import datetime, timezone
        import math
        current_readback = type(result) is CurrentStartupReconciliation
        if current_readback:
            result = result.to_record()
        if not all(_id(v) for v in (round_id, principal_id, command_key)):
            raise RoundConflict('Exact reconciliation identity required')
        with self.rounds.database.connection() as db:
            current = self._current(db)
            row = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (round_id,)).fetchone()
            value = json.loads(row[0]) if row else {}
            if (row is None or row[1] or current.get('roundId') != round_id
                    or current.get('principalId') != principal_id
                    or value.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
                    or value.get('stage') == 'completed' or value.get('applicationHandoff')):
                raise RoundConflict('Reconciliation no longer owns an active typed scenario')
            entries = value.get('startupReconciliations', [])
            previous = [e for e in entries if e['commandKey'] == command_key]
            if previous:
                if len(previous) != 1 or previous[0]['actor'] != principal_id:
                    raise RoundConflict('Reconciliation command owner changed')
                return deepcopy(previous[0])
            if value.get('sequence') != expected_sequence:
                raise RoundConflict('Reconciliation producer changed during readback')
            try:
                observed = iso_datetime(result['observedAt'], normalize_z=False)
                now = datetime.now(timezone.utc)
                if current_readback:
                    clock_valid = (result['validUntil'] is None and observed.tzinfo is not None
                        and math.isfinite(observed.timestamp()) and observed <= now)
                else:
                    until = iso_datetime(result['validUntil'], normalize_z=False)
                    clock_valid = (observed.tzinfo is not None and until.tzinfo is not None
                        and observed <= now < until)
                valid = (clock_valid and result['scenarioRunId'] == round_id
                    and result['status'] in {'paused', 'reconciled'}
                    and result['executionResumed'] is False and type(result['demands']) is list)
            except (TypeError, ValueError, KeyError, OverflowError):
                valid = False
            body = json.loads(db.execute('SELECT body FROM scenario_submissions WHERE request_id=?',
                                        (value['requestId'],)).fetchone()[0])
            expected = {(d['demandId'], d['ueId']) for d in body['cityScenarioDefinition']['demands']}
            if (not valid or any(type(d) is not dict for d in result['demands'])
                    or len(result['demands']) != len(expected)
                    or {(d.get('demandId'), d.get('ueId')) for d in result['demands']} != expected):
                raise RoundConflict('Reconciliation evidence is stale or changed its exact denominator')
            originals = {d['demandId']: d for d in value.get('startupReceipt', {}).get('demands', [])}
            for demand in result['demands']:
                windows = demand.get('receiverReadbacks')
                if windows is None:
                    continue
                original = originals.get(demand['demandId'], {})
                ids = original.get('trafficRunIds', [])
                pdu = (original.get('sessionKey') or {}).get('pduSessionId')
                from backend.onprem.domain.scenarios.managed_handoff import observation_target
                pod_identity = (observation_target(original) or {}).get('podIdentity', [])
                if (not current_readback or len(pod_identity) < 2 or type(windows) is not list or not windows or not _id(original.get('applicationInstanceId'))
                        or len(windows) != len(ids) or type(pdu) is not int or not 1 <= pdu <= 15
                        or any(type(window) is not dict or window.get('nativeJobId') not in ids
                               or window.get('pduSessionId') != pdu
                               or not _id(window.get('receiverPodUid')) or not _id(window.get('uePodUid'))
                               or window['uePodUid'] != pod_identity[1]
                               or type(window.get('receivedBytes')) is not int or window['receivedBytes'] <= 0
                               or type(window.get('packets')) is not int or type(window.get('lostPackets')) is not int
                               or not 0 <= window['lostPackets'] < window['packets']
                               or any(type(window.get(key)) not in (int, float) or not math.isfinite(window[key])
                                      or window[key] <= 0 for key in ('receivedMbps', 'seconds'))
                               or not re.fullmatch(r'sha256:[0-9a-f]{64}', str(window.get('evidenceRef', '')))
                               for window in windows)
                        or len({window['nativeJobId'] for window in windows}) != len(windows)):
                    raise RoundConflict('Receiver readback does not match the original traffic receipt')
            entry = dict(commandKey=command_key, actor=principal_id, baseSequence=expected_sequence,
                         result=deepcopy(result))
            value.update(startupReconciliations=[*entries, entry], sequence=expected_sequence + 1)
            db.execute('UPDATE rounds SET snapshot=? WHERE round_id=?',
                       (dumps(value, sort=False, compact=False), round_id))
            return entry

    def record_city_claim(self, request_id, claim):
        from backend.onprem.domain.intents.allocations import CityDemandClaim
        if type(claim) is not CityDemandClaim or claim.demand_status != 'accepted':
            raise RoundConflict('Trusted accepted city demand claim required')
        with self.rounds.database.connection() as db:
            current = self._current(db)
            if (current['state'] != 'preparing_scenario'
                    or current['requestId'] != request_id
                    or current['principalId'] != claim.principal_id
                    or current['pendingRoundId'] != claim.round_id
                    or current['queueId'] is None):
                raise RoundConflict('City demand claim no longer owns admitted scenario')
            scope = claim.scope.to_record()
            from datetime import datetime, timezone
            if claim.scope.valid_until is not None and claim.scope.valid_until <= datetime.now(timezone.utc):
                raise RoundConflict('City demand claim expired before admission readback')
            from backend.onprem.core.time_codec import instant
            if (current.get('admissionDeadlineAt') is not None and (claim.scope.valid_until is None
                    or claim.scope.valid_until > instant(current['admissionDeadlineAt']))
                    or claim.scope.allowed_actions or claim.scope.target_ids or claim.scope.lease_versions):
                raise RoundConflict('Accepted city claim cannot grant prepared execution authority')
            if current['cityScope'] is not None:
                old = current['cityScope']
                if old == scope:
                    return current
                if old.get('valid_until') != scope['valid_until']:
                    raise RoundConflict('Accepted claim cannot renew admission deadline')
                if (not isinstance(old, dict)
                        or any(old.get(field) != scope.get(field) for field in
                               ('principal_id', 'allocation_id', 'infrastructure_intent_id', 'demand_id'))
                        or scope['allocation_revision'] < old.get('allocation_revision', 0)
                        or scope['demand_revision'] < old.get('demand_revision', 0)):
                    raise RoundConflict('City demand claim identity changed during refresh')
            updated = dict(current, cityScope=scope,
                           revision=max(current['revision'] + 1, time.time_ns() // 1000),
                           evidenceRef=claim.demand_id)
            changed = db.execute('UPDATE scenario_authority SET revision=?,value=? '
                                 'WHERE singleton=1 AND revision=?',
                                 (updated['revision'], dumps(updated, sort=False, compact=False),
                                  current['revision'])).rowcount
            if changed != 1:
                raise RoundConflict('City demand claim revision changed')
            db.execute('INSERT INTO scenario_authority_events VALUES(?,?,?,?,?,?)',
                       (updated['revision'], current['state'], current['state'],
                        request_id, claim.demand_id, time.time()))
            return updated

    def round_reserved(self, db, snapshot):
        current = self._current(db)
        if current['state'] == 'starting_traffic' and current['requestId'] == snapshot['requestId']:
            if current['pendingRoundId'] != snapshot['roundId']:
                raise RoundConflict('Scenario round binding changed')
            scope = current.get('cityScope')
            if current.get('principalId') is not None and (
                    not isinstance(scope, dict) or snapshot.get('allocationMode') != 'continuous'
                    or snapshot.get('allocationId') != scope.get('allocation_id')
                    or snapshot.get('demandId') != scope.get('demand_id')):
                raise RoundConflict('Scenario round lacks admitted city allocation scope')
            # Binding an already admitted round is an evidence update, not a new phase.
            bound = dict(current, roundId=snapshot['roundId'],
                         revision=max(current['revision'] + 1, time.time_ns() // 1000),
                         evidenceRef=snapshot['roundId'])
            if db.execute('UPDATE scenario_authority SET revision=?,value=? WHERE singleton=1 AND revision=?',
                          (bound['revision'], dumps(bound, sort=False, compact=False), current['revision'])).rowcount != 1:
                raise RoundConflict('Scenario authority revision changed')
            db.execute('INSERT INTO scenario_authority_events VALUES(?,?,?,?,?,?)',
                       (bound['revision'], current['state'], current['state'], current['commandKey'],
                        snapshot['roundId'], time.time()))
            return
        if current['state'] == 'idle':
            self._move(db, current, 'starting_traffic', command_key=snapshot['requestId'],
                       evidence_ref=snapshot['roundId'], round_id=snapshot['roundId'],
                       request_id=snapshot['requestId'], queue_id=None)
            return
        raise RoundConflict('Scenario round was not admitted by authority')

    def round_stage(self, db, before, after):
        if before.get('stage') == after.get('stage'):
            return
        target = ROUND_STATES.get(after['stage'])
        if target is None:
            return
        current = self._current(db)
        if current['roundId'] != after['roundId']:
            raise RoundConflict('Scenario stage changed outside authority round')
        control = current.get('controlReceipt')
        if control is not None:
            if target == 'releasing_current':
                raise RoundConflict('scenario.manual_application_handoff_required')
            if control.get('abort') is not None and target in {'planning', 'applying'}:
                raise RoundConflict('Aborted scenario cannot authorize new adjustment')
            # A measurement/rendering stage cannot overwrite the city decision
            # phase or promote an unknown execution to successful completion.
            return
        if current['state'] == target:
            return
        # Native round stages may skip display-only phases, but cannot advance
        # past a release or recover from an unknown write by inference.
        if target == 'applying' and current['state'] == 'baseline_measuring':
            self._move(db, current, 'planning', command_key=after['requestId'],
                       evidence_ref=f'round:{after["roundId"]}:{after["sequence"]}:planning')
            current = self._current(db)
        self._move(db, current, target, command_key=after['requestId'],
                   evidence_ref=f'round:{after["roundId"]}:{after["sequence"]}:{after["stage"]}')

from backend.onprem.storage.scenario.recovery import bind_command_id, route_id


class _RoundStartupRecoveryMixin:
    def enqueue_workspace_recovery(self, *, queue_id, request_id, principal_id, retry_probe=None):
        with self.rounds.database.connection() as db:
            control = self._current(db)
            if ((control.get('queueId'), control.get('requestId'), control.get('principalId')) !=
                    (queue_id, request_id, principal_id)):
                return
            if retry_probe is not None:
                from backend.onprem.storage.scenario.recovery import candidate
                run = control['roundId']
                prior = db.execute('SELECT command_id,principal FROM readiness_probe_retries WHERE round_id=?',
                                   (run,)).fetchone()
                if prior and (prior[0],prior[1]) != (retry_probe,principal_id):
                    raise RoundConflict('Readiness retry identity changed')
                row = db.execute('SELECT snapshot FROM rounds WHERE round_id=? AND released=0',(run,)).fetchone()
                if (not row or control['state'] not in {'starting_traffic','recovery_required'}
                        or db.execute('SELECT 1 FROM scenario_start_work WHERE queue_id=?',(queue_id,)).fetchone()
                        or candidate(db,json.loads(row[0])) != retry_probe):
                    if prior:
                        return  # Already running or the original checkpoint has been consumed.
                    raise RoundConflict('Readiness retry operation is unavailable')
                db.execute('INSERT OR IGNORE INTO readiness_probe_retries VALUES (?,?,?)',(retry_probe,run,principal_id))
            elif control['state'] == 'starting_traffic':
                # A work row remains present during the entire scheduler invocation.
                if db.execute('SELECT 1 FROM scenario_start_work WHERE queue_id=?', (queue_id,)).fetchone():
                    return
                run = control['roundId']
                record = db.execute('SELECT snapshot FROM rounds WHERE round_id=? AND released=0', (run,)).fetchone()
                producer = json.loads(record[0]) if record else {}
                from backend.onprem.storage.scenario.withdrawal import unsent_selector_commands
                unsent = (producer.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1'
                          and producer.get('roundId') == run and producer.get('requestId') == request_id
                          and producer.get('stage') == 'starting'
                          and any(unsent_selector_commands(row, cancelled=False)
                                  for row in (producer.get('startupReceipt') or {}).get('demands', ())))
                if not unsent and not self._settled_receiver_startup(db,producer,run,request_id):
                    return
            elif control['state'] != 'recovery_required':
                return
            db.execute("INSERT OR IGNORE INTO scenario_start_work(queue_id,principal) "
                       "SELECT queue_id,? FROM scenario_submissions WHERE queue_id=? AND request_id=? "
                       "AND round_id=? AND state='active'", (principal_id, queue_id, request_id, control['roundId']))

    @classmethod
    def _settled_receiver_startup(cls,db,producer,run,request_id,*,ready_only=False):
        if not cls._pending_receiver_startup(producer,run,request_id,ready_only=ready_only):
            return False
        demands = producer['startupReceipt']['demands']
        commands = db.execute('SELECT command_id,value,status,terminal_readback_ref '
                              'FROM city_native_dispatch WHERE round_id=?', (run,)).fetchall()
        admission_ids = {row['admission']['commandId'] for row in demands}
        installed, activated = set(), set()
        for command_id, raw, status, readback in commands:
            native = json.loads(raw)
            if (status != 'terminal' or not readback or readback.startswith('not-sent-')
                    or (native.get('allocation_id'), native.get('demand_id'), native.get('generation')) !=
                    (producer.get('allocationId'), producer.get('demandId'), producer.get('generation'))):
                return False
            if native.get('kind') == 'session-admission-install':
                installed.add(command_id)
            elif native.get('kind') == 'ue_ue_session_activate':
                activated.add(command_id)
            else:
                return False
        return installed == admission_ids and len(installed) == len(demands) == len(activated)

    @staticmethod
    def _pending_receiver_startup(producer, run, request_id, *, ready_only=False):
        from backend.onprem.domain.intents.contracts import compact_json_digest as digest
        if (producer.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
                or (producer.get('roundId'), producer.get('requestId'), producer.get('stage')) !=
                   (run, request_id, 'starting')
                or producer.get('actions') or producer.get('ownedTrafficMembers')
                or producer.get('applicationHandoff') or producer.get('cleanupStatus') != 'not-started'):
            return False
        demands = producer.get('startupReceipt', {}).get('demands', [])
        for row in demands:
            key, activation, admission = row.get('sessionKey') or {}, row.get('activation') or {}, row.get('admission') or {}
            request, target = activation.get('request') or {}, activation.get('target') or {}
            binding = admission.get('binding') or {}
            try:
                smf, boot, context_ref = json.loads(key['generation'])
                scope, supi, pdu, native_context = json.loads(binding['session_key'])
            except (TypeError, ValueError, KeyError):
                return False
            before_route = (row.get('reason') == 'application-or-workload-readback-required'
                            and row.get('applicationReady') is True and row.get('diagnosticType') == 'TimeoutError')
            pending_app = (not ready_only and row.get('reason') == 'prepare-requires-readback'
                           and row.get('applicationReady') is False)
            if (row.get('state') != 'unknown' or not (before_route or pending_app)
                    or row.get('trafficRunIds') != [] or row.get('probe') or row.get('probeHistory')
                    or not row.get('demandId') or not row.get('ueId') or key.get('ueId') != row['ueId']
                    or row.get('applicationInstanceId') != 'app-' + digest([run, row['demandId']])[:40]
                    or not smf or not scope or not context_ref or binding.get('sm_context_ref') != context_ref
                    or native_context != context_ref or boot != str(admission.get('smfBootEpoch', '')).replace('-', '')
                    or not supi or (request.get('supi'), target.get('supi')) != (supi, supi)
                    or not pdu or (request.get('expectedPduSessionId'), key.get('pduSessionId')) != (pdu, pdu)
                    or not target.get('operationId') or target['operationId'] != request.get('operationId')
                    or not admission.get('commandId') or not admission.get('installation')):
                return False
        return bool(demands)

    def reconcile_startup(self):
        owner = self.read()
        repo = getattr(self, '_native_intent_repository', None)
        if repo and owner.get('principalId') and owner['state'] in ('preparing_scenario','shutting_down','recovery_required'):
            try:
                self.release_startup_claim(owner['queueId'],owner['roundId'],owner['principalId'],
                                           'scenario.startup_interrupted')
            except RoundConflict:
                pass  # Existing producer, uncertain effect or different owner: keep its normal recovery path.
            else:
                return self.read()
        with self.rounds.database.connection() as db:
            current = self._current(db)
            if current['state'] != 'shutting_down':
                return current
            latest = db.execute('SELECT round_id,snapshot,released FROM rounds '
                                'ORDER BY ordinal DESC LIMIT 1').fetchone()
            clean = (latest is None or (latest[2] == 1
                     and json.loads(latest[1]).get('stage') == 'completed'
                     and json.loads(latest[1]).get('cleanupStatus') == 'verified'
                     and json.loads(latest[1]).get('releaseProof')))
            if clean and current.get('queueId') is None:
                return self._move(db, current, 'idle', command_key='startup-reconciliation',
                                  evidence_ref='verified-released-ledger', round_id=None,
                                  request_id=None, pending_round_id=None, principal_id=None,
                                  city_scope=None, continuity_policy=None,
                                  interruption_deadline_at=None)
            recovering = self._move(db, current, 'recovery_required',
                                    command_key='startup-reconciliation',
                                    evidence_ref='interrupted-scenario-ownership')
            if latest is not None and latest[0] == current.get('roundId') and latest[2] == 0:
                from backend.onprem.storage.scenario.withdrawal import unsent_selector_commands
                demands = json.loads(latest[1]).get('startupReceipt', {}).get('demands', [])
                if any(unsent_selector_commands(row, cancelled=False) for row in demands):
                    db.execute("INSERT OR IGNORE INTO scenario_start_work(queue_id,principal) "
                               "SELECT queue_id,? FROM scenario_submissions WHERE queue_id=? "
                               "AND request_id=? AND state='active'",
                               (current['principalId'],current['queueId'],current['requestId']))
            return recovering

    def authorized_probe_retry(self, round_id, principal):
        from backend.onprem.storage.scenario.recovery import candidate
        with self.rounds.database.readonly_connection(snapshot=True) as db:
            row = db.execute('SELECT r.snapshot,p.command_id FROM rounds r JOIN readiness_probe_retries p '
                             'ON p.round_id=r.round_id WHERE r.round_id=? AND r.released=0 AND p.principal=?',
                             (round_id,principal)).fetchone()
            return row[1] if row and candidate(db,json.loads(row[0])) == row[1] else None

    def resume_city_pdu_startup(self, round_id, *, principal_id, expected_sequence, compensate_unsent=False, retry_probe=None):
        """Reopen only the same untouched workload checkpoint after an installed PDU."""
        with self.rounds.database.connection() as db:
            current = self._current(db)
            record = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (round_id,)).fetchone()
            producer = json.loads(record[0]) if record else {}
            demands = producer.get('startupReceipt', {}).get('demands', [])
            if retry_probe is not None:
                from backend.onprem.storage.scenario.recovery import candidate
                if (not db.execute('SELECT 1 FROM readiness_probe_retries WHERE command_id=? AND round_id=? '
                                   'AND principal=?',(retry_probe,round_id,principal_id)).fetchone()
                        or candidate(db,producer) != retry_probe or compensate_unsent):
                    raise RoundConflict('Verified explicit readiness retry required')
            if (record is None or record[1] or current.get('roundId') != round_id
                    or current.get('principalId') != principal_id
                    or current['state'] not in {'starting_traffic', 'recovery_required'}
                    or producer.get('stage') != 'starting'
                    or producer.get('sequence') != expected_sequence
                    or producer.get('requestId') != current.get('requestId')
                    or producer.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
                    or producer.get('actions') or producer.get('ownedTrafficMembers') and not retry_probe
                    or producer.get('applicationHandoff') or producer.get('cleanupStatus') != 'not-started'
                    or not demands or not compensate_unsent and any(not row.get('activation') or not row.get('admission', {}).get('installation')
                                          or row.get('trafficRunIds') or row.get('probe') and not retry_probe for row in demands)):
                raise RoundConflict('Exact post-PDU startup resume checkpoint required')
            dispatches = db.execute('SELECT value,status,terminal_readback_ref FROM city_native_dispatch WHERE round_id=?',
                                    (round_id,)).fetchall()
            completed = [dict(json.loads(value), status=status, readback=ref) for value, status, ref in dispatches]
            if compensate_unsent:
                from backend.onprem.storage.scenario.withdrawal import unsent_selector_commands
                # Only demands whose selector was never sent are compensated; demands already
                # sent keep their dispatches (they are owned by the normal startup/manual-end path).
                per_demand = [unsent_selector_commands(row, cancelled=False) for row in demands]
                expected = {}
                for part in per_demand:
                    if part:
                        if set(part) & set(expected):
                            expected = {}
                            break
                        expected.update(part)
                scope = (producer['allocationId'], producer['demandId'], producer['generation'])
                if (not expected or not set(expected) <= {r['command_id'] for r in completed}
                        or any((r['allocation_id'],r['demand_id'],r['generation']) != scope
                            or r['command_id'] in expected and (r['kind'] != expected[r['command_id']][0]
                            or (expected[r['command_id']][1] is not None and (
                                r['status'] != 'terminal' or r['readback'] != expected[r['command_id']][1])))
                            for r in completed)):
                    raise RoundConflict('Exact rejected UE and owned SMF selector required')
                if current['state'] == 'recovery_required':
                    if current.get('evidenceRef') != 'interrupted-scenario-ownership':
                        raise RoundConflict('Selector compensation origin changed')
                    return self._move(db, current, 'starting_traffic', command_key=current['requestId'],
                            evidence_ref='unsent-admission-compensation', resume_pdu=True)
                return current
            admission_commands = {row['admission'].get('commandId') for row in demands}
            installed = {row['command_id'] for row in completed if row['kind'] == 'session-admission-install'}
            route_commands = {bind_command_id(round_id, route_id(round_id, demand['demandId'])) for demand in demands}
            route_binds = [row for row in completed if row['kind'] == 'route_bind'
                and row['command_id'] in route_commands and (row['status'] == 'in_flight' and row['readback'] is None
                or row['status'] == 'terminal' and (row['readback'] or '').startswith('route-binding-'))
                and (row['allocation_id'], row['demand_id'], row['generation']) ==
                    (producer.get('allocationId'), producer.get('demandId'), producer.get('generation'))]
            native_dispatches = [row for row in completed if row not in route_binds and row['command_id'] != retry_probe]
            activations = [row for row in completed if row['kind'] == 'ue_ue_session_activate']
            if (None in admission_commands or installed != admission_commands or len(activations) != len(demands)
                    or len(native_dispatches) != len(installed) + len(activations)
                    or any(row['status'] != 'terminal' or not row['readback'] or row['readback'].startswith('not-sent-')
                           or (row['allocation_id'], row['demand_id'], row['generation']) !=
                           (producer.get('allocationId'), producer.get('demandId'), producer.get('generation'))
                           for row in native_dispatches)):
                raise RoundConflict('Startup includes an unresolved or later native dispatch')
            if current['state'] == 'recovery_required':
                if current.get('evidenceRef') != 'interrupted-scenario-ownership':
                    raise RoundConflict('Startup recovery did not originate from process shutdown')
                return self._move(db, current, 'starting_traffic', command_key=current['requestId'],
                                  evidence_ref='retained-pdu-startup-resume', resume_pdu=True)
            return current
