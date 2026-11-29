"""Operation-owned interruption journal. Producer publication and binding changes commit together."""
from backend.onprem.core.time_codec import NO_SKEW_WINDOW, age_fresh
import json
import time
from contextlib import contextmanager

from backend.onprem.domain.intents.contracts import SessionKey
from backend.onprem.core.errors import RoundConflict
from backend.onprem.domain.scenarios.managed_handoff import effective_cohort
from backend.onprem.domain.scenarios.managed_handoff import observation_session_key, observation_target
from backend.onprem.storage.core.codec import dumps


def need(condition, detail):
    if not condition:
        raise RoundConflict('scenario.managed_handoff_' + detail)


def initialize(db):
    db.execute('CREATE TABLE IF NOT EXISTS managed_handoff (operation_id TEXT PRIMARY KEY, value TEXT NOT NULL)')


def token(value):
    try:
        key = SessionKey(*json.loads(value))
        need(key.token == value, 'session_token')
        return key
    except (TypeError, ValueError) as exc:
        raise RoundConflict('scenario.managed_handoff_session_token') from exc


def identity(row):
    reports = row.get('workloadReports', ())
    need(len(reports) == 1 and len(row.get('trafficRunIds', ())) == 1, 'job_count')
    job = reports[0].get('nativeJobId')
    need(isinstance(job, str) and job and row['trafficRunIds'] == [job], 'job_identity')
    return token(reports[0].get('binding', {}).get('sessionKey')), job


class ManagedHandoffAuthority:
    @contextmanager
    def _handoff(self, run_id, principal_id, operation_id):
        with self.rounds.database.connection() as db:
            current = self._current(db)
            item = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (run_id,)).fetchone()
            need(item and not item[1] and current['roundId'] == run_id and current['principalId'] == principal_id,
                 'run_changed')
            producer = json.loads(item[0])
            control = current.get('controlReceipt') or {}
            need(control.get('phase') in {'applying', 'paused'} and control.get('rounds')
                 and current['state'] not in {'idle','shutting_down','releasing_current'}
                 and producer.get('roundId') == run_id and producer.get('stage') != 'completed'
                 and not producer.get('applicationHandoff') and not control.get('abort'), 'run_inactive')
            decision = control['rounds'][-1]
            operation = decision['operations'].get(operation_id, {})
            request = (operation.get('dispatch') or {}).get('request', {})
            params = request.get('parameters', {})
            from backend.onprem.domain.scenarios.managed_plan import prepared_operation
            need(operation.get('state') in {'in-flight', 'unknown'} and
                 request.get('operation_id') == operation_id and prepared_operation(decision,operation_id,request)
                 and request.get('owner_id') == control['nativeIntentBinding']['nativeIntent']['intent_id'],
                 'dispatch_changed')
            if request['action'] == 'reattach_ue':
                supi = params['supi']
            else:
                need(request['action'] == 'assign_sessions' and params.get('mode') == 'reestablish'
                     and len(request.get('session_keys', ())) == 1, 'action_scope')
                supi = token(request['session_keys'][0]).supi
            raw = db.execute('SELECT value FROM managed_handoff WHERE operation_id=?', (operation_id,)).fetchone()
            record = json.loads(raw[0]) if raw else None
            binding = control['nativeIntentBinding']
            policy = binding['nativeIntent'].get('continuity_policy') or {}
            need(binding.get('state') == 'bound' and policy.get('allow_session_rebuild') is True
                 and policy.get('maximum_interruption_seconds', 0) > 0, 'interruption_not_authorized')
            managed = binding['nativeIntent']['managed_run']
            need((managed['scenario_run_id'], managed['traffic_request_id'], managed['generation'])
                 == (run_id, producer['requestId'], producer['generation']), 'generation_changed')
            scope = dict(operationId=operation_id, scenarioRunId=run_id, principalId=principal_id,
                         requestId=producer['requestId'], generation=producer['generation'], supi=supi,
                         decisionRoundId=decision['decisionRoundId'])
            need(record is None or all(record[k] == v for k,v in scope.items()), 'generation_changed')
            live = [r for r in producer['startupReceipt']['demands'] if r.get('state') == 'traffic-active']
            need(sorted(identity(r)[0].token for r in live) ==
                 effective_cohort(binding, producer.get('managedHandoffBindings', ())), 'cohort_changed')
            if record and record['stage'] != 'completed':
                need(all(row in live for row in record['oldRows']), 'opening_changed')
            yield db, producer, scope, record, request

    def read_managed_handoff(self, run_id, principal_id, operation_id, *, expected_stage=None):
        with self._handoff(run_id,principal_id,operation_id) as (_, _, _, record, _):
            need(record and (expected_stage is None or record['stage'] == expected_stage), 'phase_changed')
            return record

    def read_completed_managed_handoff(self, run_id, principal_id, operation_id):
        """Read-only effect verification after publishing the replacement and settling dispatch."""
        with self.rounds.database.readonly_connection(snapshot=True) as db:
            current = self._current(db)
            control = current.get('controlReceipt') or {}
            need(current.get('roundId') == run_id and current.get('principalId') == principal_id
                 and control.get('phase') == 'verifying' and control.get('rounds'), 'run_inactive')
            decision = control['rounds'][-1]
            operation = decision['operations'].get(operation_id) or {}
            raw = db.execute('SELECT value FROM managed_handoff WHERE operation_id=?', (operation_id,)).fetchone()
            record = json.loads(raw[0]) if raw else {}
            need(record.get('stage') == 'completed' and record.get('decisionRoundId') == decision['decisionRoundId']
                 and record.get('scenarioRunId') == run_id and record.get('principalId') == principal_id
                 and operation.get('state') == 'succeeded', 'result_unverified')
            item = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (run_id,)).fetchone()
            producer = json.loads(item[0]) if item else {}
            need(item and not item[1] and not producer.get('applicationHandoff')
                 and producer.get('generation') == record['generation'] and producer.get('requestId') == record['requestId']
                 and all(r in producer['startupReceipt']['demands'] for r in record['newRows']), 'replacement_changed')
            return record

    def begin_managed_handoff(self, run_id, principal_id, operation_id, *, old_rows):
        with self._handoff(run_id,principal_id,operation_id) as (db, producer, scope, record, request):
            old_rows = list(old_rows)
            if record:
                need(record['oldRows'] == old_rows, 'opening_changed')
                return record
            pending = db.execute("SELECT 1 FROM managed_handoff WHERE json_extract(value,'$.scenarioRunId')=? "
                                 "AND json_extract(value,'$.supi')=? AND json_extract(value,'$.stage')!='completed'",
                                 (run_id, scope['supi'])).fetchone()
            need(not pending, 'ue_busy')
            live = producer['startupReceipt']['demands']
            ids = {r['demandId'] for r in old_rows}
            need(old_rows and len(ids) == len(old_rows) and all(r in live for r in old_rows), 'opening_changed')
            matched = [r for r in live if r.get('state') == 'traffic-active'
                       and identity(r)[0].supi == scope['supi']]
            need(len(matched) == len(ids) and {r['demandId'] for r in matched} == ids, 'incomplete_ue_scope')
            if request['action'] == 'assign_sessions':
                need({identity(r)[0].token for r in matched} == set(request['session_keys']), 'session_scope')
            record = dict(scope, stage='prepared', oldRows=old_rows, checkpoints={}, events={}, evidence={})
            db.execute('INSERT INTO managed_handoff(operation_id,value) VALUES(?,?)', (operation_id,dumps(record)))
            return record

    def advance_managed_handoff(self, run_id, principal_id, operation_id, *, expected_stage, stage, evidence):
        allowed = {'prepared':'traffic-stopped', 'traffic-stopped':'attached'}
        with self._handoff(run_id,principal_id,operation_id) as (db, _, _, record, request):
            need(record and allowed.get(expected_stage) == stage and isinstance(evidence, dict) and evidence,
                 'transition_invalid')
            if stage in record['events']:
                need(record['events'][stage] == evidence, 'transition_changed')
                return record
            need(record['stage'] == expected_stage, 'phase_changed')
            if stage == 'traffic-stopped':
                need({identity(r)[1] for r in record['oldRows']} == {evidence.get('nativeJobId')}
                     and evidence.get('routeId') and evidence.get('receiverUid'), 'traffic_stop_unverified')
            if stage == 'attached':
                new_key = token(evidence.get('session_key'))
                need(evidence.get('state') == 'attached' and evidence.get('session_state') == 'active'
                     and evidence.get('supi') == new_key.supi == record['supi']
                     and evidence.get('pod_uid') and evidence.get('previous_pod_uid')
                     and evidence['pod_uid'] != evidence['previous_pod_uid'] and evidence.get('evidence_ref')
                     and all(observation_target(r)['podIdentity'][1] == evidence['previous_pod_uid']
                             and identity(r)[0].token != new_key.token for r in record['oldRows']),
                     'attachment_unverified')
                if request['action'] == 'reattach_ue':
                    need(evidence.get('serving_gnb_id') == request['parameters']['target_gnb_id'], 'gnb_readback')
            if stage == 'attached' and request['action'] == 'assign_sessions':
                need(evidence.get('targetUpfId') == request['target_id'] and evidence.get('podUid')
                     and evidence.get('newSessionKey') == evidence['session_key']
                     and all(evidence.get(k) for k in ('nativeUpfId', 'nonce', 'smfBootEpoch','evidenceRef'))
                     and token(evidence.get('newSessionKey')).supi == record['supi'],
                     'upf_readback')
            if stage == 'attached':
                record['attachedAt'] = time.time()
            record['stage'] = stage
            record['events'][stage] = evidence
            db.execute('UPDATE managed_handoff SET value=? WHERE operation_id=?',(dumps(record),operation_id))
            return record

    def record_managed_handoff_evidence(self, run_id, principal_id, operation_id, *, key, evidence):
        with self._handoff(run_id, principal_id, operation_id) as (db, _, _, record, _):
            need(record and record['stage'] != 'completed' and isinstance(key, str) and key
                 and isinstance(evidence, dict) and evidence, 'evidence_invalid')
            prior = record.setdefault('evidence', {}).get(key)
            need(prior is None or prior == evidence, 'evidence_changed')
            record['evidence'][key] = evidence
            db.execute('UPDATE managed_handoff SET value=? WHERE operation_id=?', (dumps(record), operation_id))
            return record

    @staticmethod
    def validate_handoff_result(db, run_id, owner, payload):
        if payload.get('state') != 'succeeded':
            return
        receipt = payload.get('nativeReceipt') or {}
        links = receipt.get('installed', {}).get('handoffBindings', [])
        raw = db.execute('SELECT value FROM managed_handoff WHERE operation_id=?', (payload['operationId'],)).fetchone()
        record = json.loads(raw[0]) if raw else {}
        if links or record:
            need(record.get('stage') == 'completed' and record['bindings'] == links
                 and record['scenarioRunId'] == run_id and record['principalId'] == owner
                 and receipt['request']['operation_id'] == record['operationId'], 'result_unverified')

    def checkpoint_managed_handoff(self, run_id, principal_id, operation_id, *, row):
        with self._handoff(run_id,principal_id,operation_id) as (db, producer, _, record, _):
            need(record and record['stage'] == 'attached' and
                 any((r['demandId'],r['ueId']) == (row['demandId'],row['ueId']) for r in record['oldRows']),
                 'checkpoint_scope')
            record['checkpoints'][row['demandId']] = row
            db.execute('UPDATE managed_handoff SET value=? WHERE operation_id=?',(dumps(record),operation_id))
            return producer

    def complete_managed_handoff(self, run_id, principal_id, operation_id, *, new_rows, bindings):
        with self._handoff(run_id,principal_id,operation_id) as (db, producer, scope, record, request):
            need(record and record['stage'] in {'attached','completed'}, 'phase_changed')
            new_rows, bindings = list(new_rows), list(bindings)
            if record['stage'] == 'completed':
                need(new_rows == record['newRows'] and bindings == record['bindings'], 'replay_changed')
                return record
            previous = {r['demandId']: r for r in record['oldRows']}
            replacements = {r['demandId']: r for r in new_rows}
            links = {r['demandId']: r for r in bindings}
            need(previous.keys() == replacements.keys() == links.keys() and len(links)==len(bindings)==len(new_rows),
                 'missing_replacement')
            demands = producer['startupReceipt']['demands']
            current_jobs = {identity(r)[1] for r in demands if r.get('state') == 'traffic-active'}
            historical = producer.get('managedHandoffBindings', [])
            used_jobs = current_jobs | {r[k] for r in historical for k in ('oldNativeJobId','newNativeJobId')}
            used_tokens = {identity(r)[0].token for r in demands if r.get('state') == 'traffic-active'}
            used_tokens.update(r[k] for r in historical for k in ('oldSessionKey','newSessionKey'))
            for did, old in previous.items():
                new, link = replacements[did], links[did]
                old_key, old_job = identity(old)
                new_key, new_job = identity(new)
                evidence_ref = link.get('evidenceRef')
                expected = {k:scope[k] for k in ('scenarioRunId','requestId','generation','operationId','supi')}
                expected.update(ueId=old['ueId'],demandId=did,oldSessionKey=old_key.token,newSessionKey=new_key.token,
                                oldNativeJobId=old_job,newNativeJobId=new_job,evidenceRef=evidence_ref)
                need(link == expected and isinstance(evidence_ref,str) and evidence_ref and old in demands
                     and old['ueId'] == new['ueId'] and old_key.network_scope == new_key.network_scope
                     and old_key.supi == new_key.supi == scope['supi'] and new_key.token not in used_tokens
                     and new_job not in used_jobs and new.get('state') == 'traffic-active',
                     'replacement_identity')
                attached = record['events']['attached']
                need(attached['session_key'] == new_key.token
                     and observation_session_key(new) == new_key.token
                     and observation_target(new)['podIdentity'][1] == attached['pod_uid']
                     and evidence_ref == attached.get('evidenceRef',attached['evidence_ref']), 'replacement_readback')
                if request['action'] == 'assign_sessions':
                    need(record['events']['attached']['newSessionKey'] == new_key.token, 'upf_session_changed')
                report = new['workloadReports'][0]
                proof = report['binding']
                need(proof.get('generation') == scope['generation'] and proof.get('supi') == scope['supi']
                     and proof.get('deviceId') == old['ueId'] and proof.get('smContextRef') == new_key.established_epoch
                     and proof.get('sessionId') == new_key.pdu_session_id
                     and (new.get('activation') or new.get('reuseObservation')), 'replacement_readback')
                need(proof.get('podUid') == attached['pod_uid'] and report.get('continuous') is True
                     and report.get('receiverPodUid') == record['events']['traffic-stopped']['receiverUid']
                     and all(i.get('binding') == proof and i.get('job_id') == new_job
                             and i.get('round_fence', {}).get('roundId') == scope['scenarioRunId']
                             and i.get('round_fence', {}).get('generation') == scope['generation']
                             and i.get('direction') == report.get('direction')
                             and record['attachedAt'] <= i.get('source_start', 0) < i.get('source_end', 0)
                             for i in (report.get('senderInterval',{}), report.get('receiverInterval',{}))),
                     'replacement_interval_identity')
                need(all(age_fresh(time.time()-report.get(k, {}).get('source_end',0), NO_SKEW_WINDOW)
                         for k in ('senderInterval','receiverInterval')), 'replacement_stale')
                used_jobs.add(new_job)
                used_tokens.add(new_key.token)
            producer['startupReceipt']['demands'] = [replacements.get(r['demandId'], r) for r in demands]
            producer['sequence'] += 1
            producer['managedHandoffSequence'] = producer['sequence']
            producer['managedHandoffBindings'] = [*historical, *bindings]
            db.execute('UPDATE rounds SET snapshot=? WHERE round_id=?',(dumps(producer),run_id))
            record.update(stage='completed', completedAt=time.time(), newRows=new_rows, bindings=bindings)
            db.execute('UPDATE managed_handoff SET value=? WHERE operation_id=?',(dumps(record),operation_id))
            return record
