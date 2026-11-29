"""Withdrawal before scenario dispatch.

An unclaimed withdrawal verifies that the city was untouched. An accepted
demand is reconciled and archived in an atomic transaction across both ledgers.
"""
from hashlib import sha256
import json
from pathlib import Path
import re
import time

from backend.onprem.core.errors import RoundConflict
from backend.onprem.storage.core.connection import open_db
from backend.onprem.storage.rounds.authority import ScenarioAuthority
from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
from backend.onprem.storage.core.codec import dumps, key_digest


def unsent_selector_commands(demand, *, cancelled):
    """Expected durable native commands for one positively rejected UE send."""
    attempts = demand.get('attempts')
    history = demand.get('admissionAttempts') or []
    if (demand.get('trafficRunIds') != [] or demand.get('activation') or demand.get('sessionKey')
            or demand.get('applicationInstanceId') or demand.get('probe') or type(attempts) is not list
            or len(attempts) != 1 or type(attempts[0]) is not dict or attempts[0].get('result') != 'not-sent'):
        return None
    if cancelled:
        if (demand.get('admission') or len(history) != 1 or demand.get('state') != 'blocked'
                or demand.get('reason') != 'native-pre-dispatch-rejected'):
            return None
        record = history[0]
    else:
        if history or demand.get('reason') != 'unused-admission-cancellation-unproven':
            return None
        record = demand.get('admission')
    if type(record) is not dict or record.get('state') != 'installed':
        return None
    handle = record.get('installation')
    if (type(handle) is not dict or record.get('request') != handle.get('admission')
            or not record.get('operationId') or handle.get('operation_id') != record['operationId']
            or attempts[0].get('operationId') != record['operationId']
            or handle.get('native_boot_epoch') != record.get('smfBootEpoch')
            or (attempts[0].get('candidate') or {}).get('upfInstanceId') != record.get('upfInstanceId')):
        return None
    opening = {k:v for k,v in record.items() if k not in (
        'installation','commandId','cancelCommandId','cancelExpectedVersion','cancelledVersion')}
    opening['state'] = 'pending'
    command = 'admission-' + sha256(dumps(opening, compact=False, strict=False).encode()).hexdigest()
    if record.get('commandId') != command:
        return None
    expected = {command: ('session-admission-install',
                'admission-' + sha256(dumps(handle, compact=False, strict=False).encode()).hexdigest())}
    cancel = record.get('cancelCommandId')
    if cancel is not None or cancelled:
        if cancel != command + '-cancel' or not record.get('cancelExpectedVersion'):
            return None
        version = record.get('cancelledVersion')
        if cancelled and (type(version) is not str or not version):
            return None
        proof = ('cancelled-' + sha256(dumps([version, handle['native_boot_epoch']], sort=False, compact=False, strict=False).encode()).hexdigest()
                 if cancelled else None)
        expected[cancel] = ('session-admission-cancel', proof)
    return expected


def is_predispatch_blocker(demand):
    if (demand.get('trafficRunIds') != [] or any(demand.get(key) for key in (
            'activation', 'admission', 'sessionKey', 'applicationInstanceId'))):
        return False
    reason = demand.get('reason')
    if reason == 'native-pre-dispatch-rejected':
        return unsent_selector_commands(demand, cancelled=True) is not None
    if reason == 'native-admission-pre-send-rejected':
        admissions = demand.get('admissionAttempts') or []
        attempts = demand.get('attempts') or []
        if (demand.get('state') != 'blocked' or type(admissions) is not list or type(attempts) is not list
                or len(admissions) != 1 or len(attempts) != 1):
            return False
        admission, attempt = admissions[0], attempts[0]
        if type(admission) is not dict or type(attempt) is not dict or type(attempt.get('candidate')) is not dict:
            return False
        opening = {k: v for k, v in admission.items() if k != 'commandId'}
        return (attempt.get('result') == 'not-sent' and admission.get('state') == 'pending'
                and not admission.get('installation') and bool(admission.get('operationId'))
                and attempt.get('operationId') == admission['operationId']
                and attempt.get('candidate', {}).get('upfInstanceId') == admission.get('upfInstanceId')
                and admission.get('commandId') == 'admission-' + sha256(
                    dumps(opening, compact=False, strict=False).encode()).hexdigest())
    if demand.get('attempts') != [] or demand.get('admissionAttempts'):
        return False
    if reason == 'session-path-not-verified':
        plan = demand.get('plan') or {}
        # The candidate plan is not dispatch history. _claimed_evidence still
        # requires the independently empty native and allocation journals.
        return (type(plan) is dict and demand.get('state') == 'blocked' and demand.get('branch') == 'greedy'
                and plan.get('branch') == 'greedy' and plan.get('status') == 'planned'
                and bool(plan.get('attempts')))
    if reason in ('qualification-unavailable','fresh-qualification-unavailable',
                  'explicit-workload-configuration-required','explicit-pdu-creation-authorization-required',
                  'native-pdu-reservation-identity-unavailable','approved-native-timeout-exceeds-remaining-attempt'):
        return demand.get('state') in ('blocked', 'unknown')
    return demand.get('state') == 'unknown' and reason in (
        'fresh-capture-unavailable','candidate-capture-unavailable','activation-capture-unavailable')


def claimed_release_receipt(db, queue_id):
    if db.execute("SELECT 1 FROM main.sqlite_master WHERE name='scenario_claim_releases'").fetchone():
        row = db.execute('SELECT receipt FROM scenario_claim_releases WHERE queue_id=?', (queue_id,)).fetchone()
        if row:
            return json.loads(row[0])
    return None


def _claimed_evidence(db, current, queue_id, run, owner):
    """Called under one snapshot of both the round and city databases."""
    def require(ok, reason):
        if not ok:
            raise RoundConflict(reason)

    request = current.get('requestId')
    require(current['state'] in ('preparing_scenario', 'starting_traffic', 'shutting_down', 'recovery_required')
            and (current['queueId'], current['principalId'], current['roundId'], current['pendingRoundId'])
                == (queue_id, owner, run, run)
            and not current.get('preparationRef'),
            'Startup release owner or preparation changed')
    last = db.execute('SELECT state,command_key,evidence_ref FROM scenario_authority_events WHERE revision=?',
                      (current['revision'],)).fetchone()
    require(last == (current['state'],current['commandKey'],current['evidenceRef']),
            'Current round ownership transition is unverified')
    require(db.execute('SELECT 1 FROM scenario_authority_events WHERE command_key=? AND evidence_ref=?',
                       (request,queue_id)).fetchone(), 'Original queue admission event unavailable')
    pending = db.execute('SELECT * FROM scenario_submissions WHERE queue_id=?', (queue_id,)).fetchone()
    require(pending and pending[2] == request and pending[5] in ('queued', 'blocked', 'active') and pending[6] == run,
            'Startup release requires the original submission')
    require(not db.execute('SELECT 1 FROM scenario_submission_waits WHERE queue_id=?',(queue_id,)).fetchone(),
            'Submission has an unresolved wait record')
    body = json.loads(pending[4])
    typed = ScenarioScheduleRepository._submission_definition(body)
    require(typed and typed.scenario_run_id == run and body['requestId'] == request
            and ScenarioScheduleRepository._encoded(body)[1] == pending[3], 'Submission identity differs')
    for table in ('scenario_lifecycle', 'scenario_control_events'):
        require(not db.execute('SELECT 1 FROM '+table+' WHERE round_id=?', (run,)).fetchone(),
                'Startup has execution evidence in '+table)
    demand = db.execute('SELECT * FROM city.city_demands WHERE round_id=?', (run,)).fetchall()
    require(len(demand) == 1, 'Exact city demand required')
    row = demand[0]
    demand_id, allocation = row[:2]
    recorded = db.execute('SELECT * FROM rounds WHERE round_id=?', (run,)).fetchone()
    not_sent = set()
    compensated = {}
    if recorded:
        record = dict(zip((c[1] for c in db.execute('PRAGMA main.table_info(rounds)')), recorded))
        producer = json.loads(record['snapshot'])
        startup = producer.get('startupReceipt') or {}
        demands = startup.get('demands') or []
        require(pending[5] == 'active' and record['released'] == 0
                and record['request_id'] == request and record['fingerprint'] == pending[3]
                and producer['schemaVersion'] == 'cityverse.city-scenario-runtime/v1'
                and (producer['roundId'],producer['requestId'],producer['allocationId'],producer['demandId'])
                    == (run,request,allocation,demand_id)
                and producer['stage'] == 'starting' and producer['generation'] == 1
                and producer.get('cityScenarioDefinitionDigest') == body['cityScenarioDefinitionDigest']
                and producer.get('actions') == [] and producer.get('ownedTrafficMembers') == []
                and producer.get('cleanupStatus') == 'not-started' and not producer.get('startupReconciliations')
                and startup.get('aiAdjustmentEligible') is False and demands
                and {(d.get('demandId'),d.get('ueId')) for d in demands}
                    == {(d.demand_id,d.ue_id) for d in typed.demands}
                and all(is_predispatch_blocker(d) for d in demands),
                'Runtime receipt has effects or unresolved startup')
        not_sent = {d['admissionAttempts'][0]['commandId'] for d in demands
                    if d.get('reason') == 'native-admission-pre-send-rejected'}
        for d in demands:
            if d.get('reason') == 'native-pre-dispatch-rejected':
                compensated.update(unsent_selector_commands(d, cancelled=True))
    else:
        record = None
        require(pending[5] != 'active', 'Active startup receipt is missing')
    native = db.execute('SELECT * FROM city_native_dispatch WHERE round_id=?', (run,)).fetchall()
    require({r[0] for r in native} == not_sent | set(compensated), 'Unexpected startup native dispatch')
    for command, _, encoded, status, ref in native:
        permit = json.loads(encoded)
        matched = ((permit.get('kind'), ref) == compensated[command] if command in compensated else
                   permit.get('kind') == 'session-admission-install' and isinstance(ref, str)
                   and re.fullmatch(r'not-sent-[0-9a-f]{64}', ref))
        require(status == 'terminal' and matched
                and (permit.get('command_id'), permit.get('round_id'), permit.get('allocation_id'),
                     permit.get('demand_id'), permit.get('generation')) == (command, run, allocation, demand_id, 1),
                'Exact SMF no-send receipt required')
    payload = json.loads(row[6])
    require(row[3:6] == (1, 'accepted', None) and payload.get('operation_id') is None
            and payload.get('execution_outcome') == 'unknown'
            and payload['demand_ref'] == dict(id=request, revision=1, digest='sha256:'+pending[3]),
            'Demand is no longer the original pre-dispatch claim')
    claimed = db.execute('SELECT principal_id,infrastructure_intent_id,revision,status,active_demand_id,payload_json '
                         'FROM city.city_allocations WHERE id=?', (allocation,)).fetchone()
    require(claimed and claimed[0] == owner and claimed[3:5] == ('active', demand_id)
            and json.loads(claimed[5]).get('recovery_required') is False, 'City claim owner differs')
    bindings = current.get('admissionRefs') or {}
    config = json.loads(claimed[5])
    require(all(config.get(k) == bindings[k] for k in ('catalog_ref','budget_ref')), 'City catalog changed')
    grant = dumps(bindings['commissioning_ref'], strict=False)
    require(allocation == 'city-'+key_digest(owner, grant, n=40)
            and demand_id == 'demand-'+key_digest(allocation, run, n=40),
            'City or demand identity differs')
    scope = current.get('cityScope')
    if scope is not None:
        from backend.onprem.domain.intents.allocations import AllocationScope
        scoped = AllocationScope.from_record(scope)
        require((scoped.principal_id, scoped.allocation_id, scoped.infrastructure_intent_id, scoped.demand_id,
                 scoped.allocation_revision, scoped.demand_revision) ==
                (owner, allocation, claimed[1], demand_id, claimed[2], row[3])
                and not any((scoped.lease_versions, scoped.allowed_actions, scoped.reservation_ids,
                             scoped.target_ids, scoped.evidence_refs)), 'Claim includes execution authority or differs')
    key = 'scenario-'+key_digest(request)
    mapping = db.execute('SELECT * FROM city.city_allocation_requests WHERE result_id=? OR '
                         '(principal_id=? AND idempotency_key=?)', (demand_id,owner,key)).fetchall()
    require(len(mapping) == 1 and mapping[0][:3] == (owner,'admit_demand',key)
            and mapping[0][4:] == (allocation,demand_id), 'City admission mapping differs')
    canonical = dict(principal_id=owner, round_id=run, demand_ref=payload['demand_ref'],
                     continuity_policy=payload['continuity_policy'], **bindings)
    require(mapping[0][3] == 'sha256:'+sha256(dumps(canonical, compact=False).encode()).hexdigest(),
            'City admission request content differs')
    intent = db.execute('SELECT owner,state,value FROM city.intents WHERE id=?',(claimed[1],)).fetchone()
    require(intent and intent[:2] == (owner,'active'), 'Shared infrastructure authority unavailable')
    definition = json.loads(intent[2])
    require(definition.get('purpose') == 'city_infrastructure' and definition.get('principal_id') == owner
            and definition.get('allocation_id') == allocation
            and definition.get('commissioning_ref') == bindings['commissioning_ref'],
            'Shared infrastructure identity differs')
    for table in ('session_admission_resources','intent_traffic_resources','qos_claims','policy_claims'):
        require(not db.execute('SELECT 1 FROM city.'+table+' WHERE intent_id=?',(claimed[1],)).fetchone(),
                'Infrastructure intent has unresolved service effects in '+table)
    for table in ('city_demand_preparations','city_demand_observations','city_demand_release_authority',
                  'city_dependency_leases'):
        require(not db.execute('SELECT 1 FROM city.'+table+' WHERE demand_id=?',(demand_id,)).fetchone(),
                'Demand has execution evidence in '+table)
    for table in ('city_allocation_operations','city_session_bindings'):
        require(not db.execute('SELECT 1 FROM city.'+table+' WHERE allocation_id=?',(allocation,)).fetchone(),
                'Allocation effects require reconciliation in '+table)
    require(not db.execute('SELECT 1 FROM city.city_resize_claims WHERE round_id=?',(run,)).fetchone(),
            'Round has resize claims')
    require(not db.execute("SELECT 1 FROM city.city_deployment_claims WHERE owner_kind='allocation' AND owner_ref=?",
                           (allocation,)).fetchone(), 'Allocation deployment claim requires reconciliation')
    require(not db.execute("SELECT 1 FROM city.operations WHERE json_extract(value,'$.scenario_binding.roundId')=? "
                           "OR json_extract(value,'$.scenario_binding.requestId')=?", (run,request)).fetchone(),
            'Scenario operation exists')
    for ident,actor,kind,status,value in db.execute('SELECT id,owner,kind,status,value FROM city.operations '
                                                   'WHERE intent_id=?',(claimed[1],)):
        op = json.loads(value)
        require(actor == owner and kind == 'reconcile' and status in ('failed','completed')
                and op.get('activation_mode') == 'adoption' and op.get('native_dispatched') is False
                and not db.execute('SELECT 1 FROM city.leases WHERE operation_id=?',(ident,)).fetchone(),
                'Infrastructure operation unresolved or dispatched')
    return dict(queueId=queue_id, roundId=run, principalId=owner, requestId=request,
                fingerprint=pending[3], allocationId=allocation, allocationRevision=claimed[2],
                demandId=demand_id, demandRecord=list(row), admissionRecord=list(mapping[0]), runtimeRecord=record,
                nativeNotSent=[list(row) for row in native if row[0] in not_sent],
                compensatedSelectors=[list(row) for row in native if row[0] in compensated])


def release_predispatch_claim(rounds, city_path, *, queue_id, round_id, principal_id, reason,
                             failure_type=None, blockers=(), inspect_only=False):
    """Retire only the accepted demand. Keep shared infrastructure and immutable attempt history."""
    if inspect_only:
        with rounds.database.readonly_connection(snapshot=True) as db:
            db.execute('ATTACH DATABASE ? AS city', (Path(city_path).resolve(strict=True).as_uri()+'?mode=ro',))
            return _claimed_evidence(db, ScenarioAuthority._current(db), queue_id, round_id, principal_id)
    with rounds.database.connection(city_ledger=city_path) as db:
        previous = claimed_release_receipt(db, queue_id)
        if previous:
            if (previous['roundId'], previous['principalId']) != (round_id, principal_id):
                raise RoundConflict('Startup release replay owner differs')
            return previous
        current = ScenarioAuthority._current(db)
        proof = _claimed_evidence(db, current, queue_id, round_id, principal_id)
        now = time.time()
        revision = max(current['revision']+1,time.time_ns()//1000)
        proof.update(revision=revision, priorRevision=current['revision'], reason=reason,
                     failureType=failure_type, blockers=list(blockers))
        allocation, demand = proof['allocationId'], proof['demandId']
        db.execute('CREATE TABLE IF NOT EXISTS scenario_claim_releases(queue_id TEXT PRIMARY KEY,receipt TEXT NOT NULL)')
        db.execute('INSERT INTO scenario_claim_releases VALUES(?,?)',(queue_id,dumps(proof, sort=False, compact=False, strict=False)))
        changed = db.execute('UPDATE city.city_allocations SET active_demand_id=NULL,revision=revision+1,updated_at=? '
                             'WHERE id=? AND active_demand_id=? AND revision=?',
                             (now,allocation,demand,proof['allocationRevision'])).rowcount
        if changed != 1:
            raise RoundConflict('City release CAS failed')
        db.execute('DELETE FROM city.city_allocation_requests WHERE result_id=?',(demand,))
        db.execute('DELETE FROM city.city_demands WHERE id=?',(demand,))
        if proof['runtimeRecord'] is not None:
            db.execute('DELETE FROM rounds WHERE round_id=? AND request_id=?',(round_id,proof['requestId']))
        for command, *_ in proof['nativeNotSent'] + proof['compensatedSelectors']:
            db.execute("DELETE FROM city_native_dispatch WHERE command_id=? AND status='terminal'", (command,))
        db.execute("UPDATE scenario_submissions SET state='cancelled',error_code=? WHERE queue_id=?",(reason,queue_id))
        db.execute('DELETE FROM scenario_submission_waits WHERE queue_id=?',(queue_id,))
        updated = dict(current,state='idle',revision=revision,commandKey=proof['requestId'],
                       evidenceRef='pre-dispatch-claim-released')
        for field in ('roundId','pendingRoundId','principalId','requestId','queueId','cityScope','preparationRef',
                      'continuityPolicy','interruptionDeadlineAt','admissionRefs','admissionDeadlineAt'):
            updated[field] = None
        changed = db.execute('UPDATE scenario_authority SET revision=?,value=? WHERE singleton=1 AND revision=?',
                             (revision,dumps(updated, sort=False, compact=False, strict=False),current['revision'])).rowcount
        if changed != 1:
            raise RoundConflict('Scenario release CAS failed')
        db.execute('INSERT INTO scenario_authority_events VALUES(?,?,?,?,?,?)',
                   (revision,current['state'],'idle',proof['requestId'],updated['evidenceRef'],now))
        return proof


def _no_city_effects(path, current, request_id, principal_id, pending_round_id):
    path=Path(path).resolve(strict=True)
    grant=(current.get('admissionRefs') or {}).get('commissioning_ref')
    if not isinstance(grant,dict) or set(grant)!={'id','revision','digest'}:
        raise RoundConflict('Original commissioning reference is required')
    key=dumps(grant)
    allocation='city-'+key_digest(principal_id, key, n=40)
    with open_db(path, mode='ro', timeout=5, snapshot=True) as db:
        shared = db.execute('SELECT principal_id,infrastructure_intent_id,status,active_demand_id '
                            'FROM city_allocations WHERE id=?',(allocation,)).fetchone()
        if shared is not None:
            intent = db.execute('SELECT owner,state,value FROM intents WHERE id=?',(shared[1],)).fetchone()
            if (shared[0] != principal_id or shared[2:] != ('active', None)
                    or intent is None or intent[:2] != (principal_id, 'active')
                    or json.loads(intent[2]).get('commissioning_ref') != grant):
                raise RoundConflict('Submission already acquired city authority')
        if (db.execute('SELECT 1 FROM city_demands WHERE round_id=?',(pending_round_id,)).fetchone()
                or db.execute('SELECT 1 FROM city_allocation_requests WHERE principal_id=? AND idempotency_key=?',
                              (principal_id,'scenario-'+key_digest(request_id))).fetchone()):
            raise RoundConflict('Submission already acquired city authority')
        for table in ('city_dependency_leases','city_session_bindings','city_allocation_operations'):
            if db.execute('SELECT 1 FROM '+table+' WHERE allocation_id=? LIMIT 1',(allocation,)).fetchone():
                raise RoundConflict('Submission has city resources or commands')
        intents=db.execute("SELECT id,value FROM intents WHERE owner=? AND json_extract(value,'$.allocation_id')=?",
                           (principal_id,allocation)).fetchall()
        for intent_id,encoded in intents:
            definition=json.loads(encoded)
            if (definition.get('purpose')!='city_infrastructure'
                    or definition.get('principal_id')!=principal_id
                    or definition.get('commissioning_ref')!=grant):
                raise RoundConflict('Submission infrastructure authority differs')
            for table in ('session_admission_resources','intent_traffic_resources','qos_claims','policy_claims'):
                if db.execute('SELECT 1 FROM '+table+' WHERE intent_id=? LIMIT 1',(intent_id,)).fetchone():
                    raise RoundConflict('Submission has policy or session admission effects')
            for identifier,owner,kind,encoded in db.execute('SELECT id,owner,kind,value FROM operations WHERE intent_id=?',(intent_id,)):
                operation=json.loads(encoded)
                if (owner!=principal_id or kind!='reconcile' or operation.get('activation_mode')!='adoption'
                        or operation.get('native_dispatched') is not False
                        or db.execute('SELECT 1 FROM leases WHERE operation_id=?',(identifier,)).fetchone()):
                    raise RoundConflict('Submission has unknown native operation authority')
        if db.execute("SELECT 1 FROM operations WHERE json_extract(value,'$.scenario_binding.roundId')=? "
                      "OR json_extract(value,'$.scenario_binding.requestId')=? LIMIT 1",
                      (pending_round_id,request_id)).fetchone():
            raise RoundConflict('Submission has a scenario operation')


def shutdown_follows_unprepared_admission(events, current, request_id):
    expected_chain=[('preparing_scenario','shutting_down',request_id,'process-shutdown')]
    if current['state']=='recovery_required':
        expected_chain.append(('shutting_down','recovery_required','startup-reconciliation',
                               'interrupted-scenario-ownership'))
    return ([event[1:] for event in events]==expected_chain
            and events[-1][0]==current['revision'])


def withdraw_unprepared_submission(rounds, city_db_path, *, queue_id, request_id, principal_id,
                                  pending_round_id, expected_authority_revision, allow_shutdown=False):
    if (any(type(v) is not str or not 0<len(v)<=128 for v in
            (queue_id,request_id,principal_id,pending_round_id))
            or type(expected_authority_revision) is not int or expected_authority_revision<=0
            or type(allow_shutdown) is not bool):
        raise RoundConflict('Exact unprepared cancellation identity required')
    identity=dict(queue_id=queue_id,request_id=request_id,principal_id=principal_id,
                  pending_round_id=pending_round_id,expected_authority_revision=expected_authority_revision)
    with rounds.database.connection() as db:
        current=ScenarioAuthority._current(db)
        row=db.execute('SELECT * FROM scenario_submissions WHERE queue_id=?',(queue_id,)).fetchone()
        if (row is None or row[2]!=request_id or row[5] not in {'queued','blocked','cancelled'}
                or row[6] not in (None,pending_round_id) or json.loads(row[4]).get('requestId')!=request_id):
            raise RoundConflict('Submission is not the exact undispatched request')
        if row[6] is not None:
            definition=ScenarioScheduleRepository._submission_definition(json.loads(row[4]))
            if definition is None or definition.scenario_run_id!=pending_round_id:
                raise RoundConflict('Reserved run differs from the immutable typed submission')
        audit=current.get('withdrawnSubmission')
        if (row[5]=='cancelled' and current['state']=='idle' and isinstance(audit,dict)
                and audit.get('identity')==identity):
            return dict(submission=ScenarioScheduleRepository._receipt(db,row),authority=current,replayed=True)
        if (current.get('queueId')!=queue_id or current.get('requestId')!=request_id
                or current.get('principalId')!=principal_id or current.get('pendingRoundId')!=pending_round_id
                or current.get('roundId')!=pending_round_id or current.get('cityScope') not in (None,{})
                or current.get('preparationRef') is not None):
            raise RoundConflict('Unprepared authority identity or scope changed')
        admitted=db.execute('SELECT prior_state,state,command_key,evidence_ref FROM scenario_authority_events '
                            'WHERE revision=?',(expected_authority_revision,)).fetchone()
        if admitted!=('idle','preparing_scenario',request_id,queue_id):
            raise RoundConflict('Original unprepared admission audit is missing')
        if current['state']=='preparing_scenario':
            if current['revision']!=expected_authority_revision:
                raise RoundConflict('Unprepared authority revision changed')
        elif allow_shutdown and current['state'] in ('shutting_down','recovery_required'):
            events=db.execute('SELECT revision,prior_state,state,command_key,evidence_ref FROM scenario_authority_events '
                              'WHERE revision>? ORDER BY revision',(expected_authority_revision,)).fetchall()
            if not shutdown_follows_unprepared_admission(events, current, request_id):
                raise RoundConflict('Shutdown does not exclusively follow original preparation')
        else:
            raise RoundConflict('Authority cannot be withdrawn from its current state')
        if (db.execute("SELECT 1 FROM rounds WHERE round_id=? OR json_extract(snapshot,'$.requestId')=?",
                       (pending_round_id,request_id)).fetchone()
                or db.execute('SELECT 1 FROM city_native_dispatch WHERE round_id=?',(pending_round_id,)).fetchone()
                or db.execute('SELECT 1 FROM scenario_lifecycle WHERE round_id=?',(pending_round_id,)).fetchone()):
            raise RoundConflict('Submission has a round or native dispatch history')
        _no_city_effects(city_db_path,current,request_id,principal_id,pending_round_id)
        # This exact, no-effects transition is intentionally unavailable through
        # generic transition(): preparing_scenario may not blindly become idle.
        revision=max(current['revision']+1,time.time_ns()//1000)
        audit=dict(identity=identity,prior_state=current['state'],prior_revision=current['revision'],
                   admission_deadline_at=current.get('admissionDeadlineAt'),admission_refs=current.get('admissionRefs'))
        updated=dict(current,state='idle',revision=revision,commandKey=request_id,
                     evidenceRef='unprepared-submission-cancelled',withdrawnSubmission=audit)
        for field in ('roundId','requestId','queueId','pendingRoundId','principalId','cityScope',
                      'continuityPolicy','interruptionDeadlineAt','preparationRef','admissionRefs','admissionDeadlineAt'):
            updated[field]=None
        # Preserve original refs/deadline in the audit, not as an idle permit.
        db.execute("UPDATE scenario_submissions SET state='cancelled' WHERE queue_id=? AND state=? AND round_id IS ?",
                   (queue_id,row[5],row[6]))
        db.execute('DELETE FROM scenario_submission_waits WHERE queue_id=?',(queue_id,))
        changed=db.execute('UPDATE scenario_authority SET revision=?,value=? WHERE singleton=1 AND revision=?',
                           (revision,dumps(updated, sort=False, compact=False),current['revision'])).rowcount
        if changed!=1:raise RoundConflict('Unprepared authority CAS failed')
        db.execute('INSERT INTO scenario_authority_events VALUES(?,?,?,?,?,?)',
                   (revision,current['state'],'idle',request_id,'unprepared-submission-cancelled',time.time()))
        row=db.execute('SELECT * FROM scenario_submissions WHERE queue_id=?',(queue_id,)).fetchone()
        return dict(submission=ScenarioScheduleRepository._receipt(db,row),authority=updated,replayed=False)
