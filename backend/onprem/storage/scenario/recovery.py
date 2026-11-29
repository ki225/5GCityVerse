"""Workload recovery admission and the pre-workload readiness probe retry identity."""
from __future__ import annotations

import hashlib
import json
import re
from backend.onprem.domain.scenarios.managed_handoff import observation_session_key, observation_target
from backend.onprem.storage.core.codec import dumps, key_digest


def paused_discussion(control):
    """The current managed round (any index) paused on a read-only discussion."""
    receipt=control.get('controlReceipt') or {}
    binding=receipt.get('nativeIntentBinding') or {}
    rounds=receipt.get('rounds') or []
    if (not rounds or binding.get('state')!='bound' or not binding.get('operationId')
            or receipt.get('phase')!='decision-paused' or receipt.get('abort') or receipt.get('handoff')
            or receipt.get('scenarioRunId')!=control.get('roundId') or receipt.get('principalId')!=control.get('principalId')
            or receipt.get('executionState')!='not_started' or receipt.get('nativeEffectsUnknown') is not False):
        return False
    row=rounds[-1]
    # Round 1 is the binding's own decision round; a later round has its own id.
    round_id=binding.get('decisionRoundId') if len(rounds)==1 else row.get('decisionRoundId')
    if len(rounds)>1 and (row.get('index')!=len(rounds) or row.get('decisionRoundId')==binding.get('decisionRoundId')):
        return False
    decision=row.get('decision') or {}
    authorization=row.get('authorization')
    rejection = row.get('managedPlanRejection')
    if rejection is not None and (authorization is not None or type(rejection) is not dict
            or rejection.get('decisionRoundId') != round_id or rejection.get('formalOperationId') != binding['operationId']
            or rejection.get('evidenceRefs') != [binding['operationId']] or not rejection.get('reasonCodes')):
        return False
    if authorization is not None and not (
            isinstance(authorization,dict) and authorization.get('state')=='denied'
            and authorization.get('decisionRoundId')==round_id
            and authorization.get('formalOperationId')==binding['operationId']
            and authorization.get('proposalId') is None and authorization.get('proposalDigest') is None
            and authorization.get('operationIds')==[] and authorization.get('cancelledClaims')==[]
            and authorization.get('evidenceRefs')==[binding['operationId']]):
        return False
    return bool(receipt.get('currentRound')==round_id==row.get('decisionRoundId')
        and decision.get('formalOperationId')==binding['operationId'] and decision.get('kind')=='proposal-only'
        and (rejection is not None or (row.get('assessment') or {}).get('decision')=='unknown')
        and row.get('operations')=={} and row.get('executionState')=='not_started'
        and row.get('nativeEffectsUnknown') is False)


SETTLED_PLAN_MANUAL_END = {'recovery-required:native-effect-unknown': 'unknown', 'plan-not-applied': None}


def settled_plan_manual_end(db, control):
    """A multi-action plan settled as paused may be ended by the manual handoff.

    Exact shape: the stored latest control event IS the paused receipt, its
    block reason is the plan-settled one, the round's planResult agrees with
    every operation row (settled_plan_rows) and with that reason. Native
    effects stay recorded; the handoff only stops/cleans what the run owns.
    """
    from backend.onprem.domain.scenarios.iteration import settled_plan_rows
    receipt=control.get('controlReceipt') or {}
    reason=receipt.get('blockReason')
    rounds=receipt.get('rounds') or []
    if (control.get('state')!='recovery_required' or receipt.get('phase')!='paused'
            or reason not in SETTLED_PLAN_MANUAL_END or not rounds
            or receipt.get('abort') or receipt.get('handoff')
            or receipt.get('scenarioRunId')!=control.get('roundId')
            or receipt.get('principalId')!=control.get('principalId')):
        return False
    states=settled_plan_rows(rounds[-1])
    if states is None:
        return False
    values=set(states.values())
    if ('unknown' in values)!=(SETTLED_PLAN_MANUAL_END[reason]=='unknown') or (
            reason=='plan-not-applied' and 'succeeded' in values):
        return False
    stored=db.execute('SELECT value FROM scenario_control_events WHERE round_id=? ORDER BY revision DESC LIMIT 1',
                      (control['roundId'],)).fetchone()
    return bool(stored and json.loads(stored[0])==receipt)


def failed_discussion_read(db, control):
    """Prove that only an observation failed after a completed read-only decision."""
    receipt=control.get('controlReceipt') or {}
    if (control.get('state')!='recovery_required' or receipt.get('phase')!='paused'
            or receipt.get('blockReason')!='scenario.ai_definition_pin_changed'):
        return False
    events=db.execute('SELECT value FROM scenario_control_events WHERE round_id=? ORDER BY revision DESC LIMIT 2',
                      (control['roundId'],)).fetchall()
    if len(events)!=2 or json.loads(events[0][0])!=receipt:
        return False
    prior=json.loads(events[1][0])
    if not paused_discussion(dict(control,controlReceipt=prior)):
        return False
    failures=receipt['rounds'][-1].get('failures') or []
    if not failures or failures[-1].get('reason')!=receipt['blockReason']:
        return False
    from backend.onprem.domain.scenarios.iteration import transition_receipt
    from backend.onprem.storage.scenario.control import plan_tools
    expected=transition_receipt(prior,'failure',failures[-1],plan_tools=plan_tools())
    expected['authorityRevision']=receipt['authorityRevision']
    return expected==receipt


def predecision_origin(db, control, *, permit_reserved_observer=False):
    receipt=control.get('controlReceipt') or {}
    binding=receipt.get('nativeIntentBinding')
    if binding and not (permit_reserved_observer and binding.get('state')=='pending'
                         and binding.get('operationId') is None and binding.get('bindingDigest')):
        return False
    if (receipt.get('phase')!='ready-for-decision' or receipt.get('scenarioRunId')!=control['roundId']
            or receipt.get('principalId')!=control['principalId'] or not receipt.get('trafficEvidence')
            or not receipt.get('latestObservation') or receipt.get('rounds')!=[] or receipt.get('currentRound') is not None
            or any(receipt.get(k) for k in ('userActionEligible','abort','handoff','stopReason'))):
        return False
    # An interrupted reader cannot revive an earlier pre-decision state once
    # an intent reservation, decision, authorization or native action existed.
    events=db.execute('SELECT value FROM scenario_control_events WHERE round_id=? ORDER BY revision',
                      (control['roundId'],)).fetchall()
    history=[json.loads(r[0]) for r in events]
    return bool(history and history[-1]==receipt and all(e.get('rounds')==[]
                and e.get('phase') in ('awaiting-traffic','ready-for-decision')
                and e.get('nativeIntentBinding') in (None,binding)
                and not e.get('currentRound') for e in history))


def recoverable(db, producer, control, *, detached_baseline=False):
    run = producer.get('roundId')
    interrupted = producer.get('stage')=='running' and control.get('state')=='recovery_required'
    paused=paused_discussion(control)
    if paused:
        stored=db.execute('SELECT value FROM scenario_control_events WHERE round_id=? ORDER BY revision DESC LIMIT 1',
                          (run,)).fetchone()
        paused=bool(stored and json.loads(stored[0])==control['controlReceipt'])
    ready = bool(control.get('controlReceipt')) and (paused or predecision_origin(db,control,permit_reserved_observer=True))
    if control.get('controlReceipt') and not ready:
        return False
    running_state = 'steady' if paused else 'optimizing' if ready else 'baseline_measuring'
    detached = detached_baseline and producer.get('stage')=='running' and control.get('state')==running_state
    if (control.get('roundId') != run or control.get('requestId') != producer.get('requestId')
            or not detached and control.get('state') not in {'starting_traffic','recovery_required'}
            or control['state']=='recovery_required' and control.get('evidenceRef')!='interrupted-scenario-ownership'
            or not (detached or interrupted) and (producer.get('stage')!='starting' or producer.get('workloadRecovery'))
            or producer.get('cleanupStatus')!='not-started' or producer.get('actions') or producer.get('applicationHandoff')
            or not producer.get('ownedTrafficMembers')):
        return False
    demands = producer.get('startupReceipt',{}).get('demands') or []
    if not demands or any(not observation_target(r) or not r.get('sessionKey') or not r.get('applicationReady')
            or r.get('probe',{}).get('state')!='verified' or len(r.get('trafficRunIds') or [])!=1 for r in demands):
        return False
    jobs = {r['trafficRunIds'][0] for r in demands}
    if len(jobs)!=len(demands):
        return False
    if interrupted:
        # Repeated clean process restarts can precede the first reattachment.
        # Only a continuous shutdown/restart history originating at baseline
        # qualifies. Planning, applying, draining, and AI recovery are distinct.
        expected='recovery_required'
        origin=None
        for prior,state,ref in db.execute('SELECT prior_state,state,evidence_ref FROM scenario_authority_events '
                'WHERE revision<=? ORDER BY revision DESC',(control['revision'],)):
            if state!=expected:
                return False
            if state=='recovery_required' and (prior,ref)==('shutting_down','interrupted-scenario-ownership'):
                expected='shutting_down'
            elif state=='shutting_down' and ref=='process-shutdown':
                if prior==running_state:
                    origin=prior
                    break
                if prior!='recovery_required':
                    return False
                expected='recovery_required'
            else:
                return False
        if not origin:
            return False
    if interrupted or detached:
        if any(r.get('state')!='traffic-active' or len(r.get('workloadReports') or [])!=1
                or r['workloadReports'][0].get('nativeJobId')!=r['trafficRunIds'][0] for r in demands):
            return False
    else:
        if any(r.get('state')!='unknown' or r.get('reason')!='application-or-workload-readback-required'
                or r.get('workloadReports') for r in demands):
            return False
        history = {(d.get('demandId'),d.get('ueId'),w.get('nativeJobId'))
                   for h in producer.get('startupReconciliations',[]) for d in h.get('result',{}).get('demands',[])
                   for w in d.get('receiverReadbacks',[]) if w.get('receivedBytes',0)>0 and w.get('evidenceRef')}
        if not all((r['demandId'],r['ueId'],r['trafficRunIds'][0]) in history for r in demands):
            return False
    records = db.execute('SELECT status,terminal_readback_ref,value FROM city_native_dispatch WHERE round_id=?',(run,)).fetchall()
    launches = [json.loads(raw) for status,ref,raw in records if json.loads(raw).get('kind')=='traffic_launch'
                and (ref or '').startswith('native-process-')]
    return bool(records and all(status=='terminal' and ref for status,ref,_ in records)
                and len(launches)==len(jobs)
                and all(l.get('allocation_id')==producer['allocationId'] and l.get('generation')==producer['generation']
                        for l in launches))


def pre_ai_manual_end(db, producer, control):
    """A committed workload can be stopped before its first AI command.

    Two exact shapes qualify: the untouched baseline (no control event at all)
    and a request that was admitted but refused/failed before any decision,
    intent reservation or native action (`predecision_origin`: only
    awaiting-traffic/ready-for-decision receipts, no rounds). The second keeps
    a refused AI request from locking the scenario.
    """
    run = producer.get('roundId')
    if control.get('principalId') and producer.get('stage') == 'starting':
        return pre_traffic_manual_end(db, producer, control) or partial_start_manual_end(db, producer, control)
    if not control.get('principalId') or producer.get('stage') != 'running':
        return False
    if (control.get('state') == 'baseline_measuring' and control.get('controlReceipt') is None
            and not db.execute('SELECT 1 FROM scenario_control_events WHERE round_id=? LIMIT 1',(run,)).fetchone()):
        return recoverable(db,producer,control,detached_baseline=True)
    if control.get('state') == 'optimizing' and predecision_origin(db,control):
        return recoverable(db,producer,control,detached_baseline=True)
    return False


def pre_traffic_manual_end(db, producer, control):
    """A scenario whose traffic never launched may be ended from the UI.

    Only the exact shape qualifies: still `starting`, no control event or AI
    command, no application handoff or action, every demand without a traffic
    run or workload report, and no traffic-launch dispatch record of any status
    (an uncertain launch is never treated as absent). The normal handoff then
    stops/cleans whatever the run owns; nothing is replayed.
    """
    run = producer.get('roundId')
    if (control.get('roundId') != run or control.get('requestId') != producer.get('requestId')
            or control.get('state') not in {'starting_traffic', 'recovery_required'}
            or control.get('controlReceipt') is not None
            or producer.get('stage') != 'starting' or producer.get('workloadRecovery')
            or producer.get('cleanupStatus') != 'not-started' or producer.get('actions')
            or producer.get('applicationHandoff')):
        return False
    demands = producer.get('startupReceipt', {}).get('demands') or []
    if not demands or any(r.get('state') == 'traffic-active' or r.get('trafficRunIds')
                          or r.get('workloadReports') for r in demands):
        return False
    if db.execute('SELECT 1 FROM scenario_control_events WHERE round_id=? LIMIT 1', (run,)).fetchone():
        return False
    for (raw,) in db.execute('SELECT value FROM city_native_dispatch WHERE round_id=?', (run,)):
        try:
            kind = json.loads(raw).get('kind')
        except (TypeError, ValueError):
            return False
        if kind == 'traffic_launch':
            return False
    return True


def partial_start_manual_end(db, producer, control):
    """A stuck partial start (some demands running or unmet, no AI decision) may be ended.

    Exact shape: producer still `starting` with no action, handoff, workload
    recovery or cleanup; every native dispatch record terminal and owned by this
    allocation; each demand either carries exactly one traffic run with at most
    one matching workload report, or none at all (unmet/unstarted); and no
    decision ever existed: either no control receipt and no control event, or
    only the awaiting/ready-for-decision receipts of a refused request (no
    rounds, no intent binding). Any AI round, binding or action keeps it blocked.
    """
    run = producer.get('roundId')
    if (control.get('roundId') != run or control.get('requestId') != producer.get('requestId')
            or not control.get('principalId') or producer.get('stage') != 'starting'
            or producer.get('workloadRecovery') or producer.get('cleanupStatus') != 'not-started'
            or producer.get('actions') or producer.get('applicationHandoff')):
        return False
    if control.get('controlReceipt') is None:
        if (control.get('state') not in {'starting_traffic', 'recovery_required'}
                or db.execute('SELECT 1 FROM scenario_control_events WHERE round_id=? LIMIT 1', (run,)).fetchone()):
            return False
    elif control.get('state') != 'optimizing' or not predecision_origin(db, control):
        return False
    demands = producer.get('startupReceipt', {}).get('demands') or []
    if not demands:
        return False
    jobs = []
    for r in demands:
        runs, reports = r.get('trafficRunIds') or [], r.get('workloadReports') or []
        if runs:
            # `unknown`/`pending` with a run id is a launched job whose window readback failed (the
            # run id is written right after the launch, `unknown` after the failed readback). Its launch
            # record is required below and the handoff's stop is run-scoped, so it can be ended.
            if (len(runs) != 1 or r.get('state') not in {'traffic-active', 'unknown', 'pending'} or len(reports) > 1
                    or any(w.get('nativeJobId') != runs[0] for w in reports)):
                return False
            jobs.append(runs[0])
        elif reports or r.get('state') == 'traffic-active':
            return False
    if len(set(jobs)) != len(jobs):
        return False
    records = db.execute('SELECT status,terminal_readback_ref,value FROM city_native_dispatch WHERE round_id=?', (run,)).fetchall()
    launches = 0
    for status, ref, raw in records:
        try:
            record = json.loads(raw)
        except (TypeError, ValueError):
            return False
        # A traffic_launch left in_flight (sent, its process readback failed) is this allocation's own
        # launch; the handoff's run-scoped stop reconciles it against the durable claim and closes it.
        # Every other dispatch must already be terminal.
        open_launch = status == 'in_flight' and not ref and record.get('kind') == 'traffic_launch'
        if not open_launch and (status != 'terminal' or not ref):
            return False
        if record.get('kind') == 'traffic_launch':
            launches += 1
            if (not record.get('allocation_id') or record.get('allocation_id') != producer.get('allocationId')
                    or record.get('generation') != producer.get('generation')):
                return False
    # Every recorded run must have its launch. A launch with no recorded run (the
    # readback after it failed) is still owned by this allocation and generation, checked
    # above; the handoff's native stop is scoped to the whole run, not to recorded run ids,
    # so it quiesces that traffic and the operator is not left without an exit.
    return launches >= len(jobs)


def prove_unsubmitted_reservation(context, round_id, owner, expected):
    from backend.onprem.domain.intents.contracts import ServiceIntent
    from backend.onprem.core.errors import RoundConflict
    if expected['state']=='bound':
        authority=context.round_ledger.authority
        verified=authority.read_native_intent_binding(round_id,owner,intent=ServiceIntent.from_dict(expected['nativeIntent']))
        if verified!=expected or not paused_discussion(authority.read()):
            raise RoundConflict('Completed read-only discussion changed')
        return
    verified=context.round_ledger.authority.read_reserved_native_intent_binding(
        round_id,owner,intent=ServiceIntent.from_dict(expected['nativeIntent']))
    if verified != expected:
        raise RoundConflict('Native intent reservation changed')
    intent_id=expected['nativeIntent']['intent_id']
    with context.intent_service.repository.connect() as db:
        db.execute('BEGIN')
        if (db.execute('SELECT 1 FROM operations WHERE intent_id=? OR (owner=? AND key=?) LIMIT 1',
                       (intent_id,owner,expected['decisionRoundId'])).fetchone()
                or db.execute('SELECT 1 FROM intents WHERE id=? LIMIT 1',(intent_id,)).fetchone()):
            raise RoundConflict('Native intent already submitted; reader-only pre-decision recovery refused')

def validate_report(run,row,report):
    from backend.onprem.domain.evidence.measurements import validate_window
    from backend.onprem.core.errors import RoundConflict
    route, binding = report['serviceRoute'], report['binding']
    if (row['trafficRunIds'] != [report['nativeJobId']] or row['applicationInstanceId'] != route['application_instance_id']
            or binding['sessionKey'] != observation_session_key(row) or binding['deviceId']!=row['ueId']
            or binding['pduSessionId'] != row['sessionKey']['pduSessionId'] or route['owner_id']!=run
            or route['application_pod_uid']!=report['receiverPodUid'] or report['direction'] not in {'ul','dl'}
            or report.get('continuous') is not True or set(report.get('nativeProcesses',{}))!={'client','server'}
            or row.get('probe',{}).get('state')!='verified'):
        raise RoundConflict('Closed native report differs from the original workload')
    validate_window(dict(binding=binding,receiver_uid=report['receiverPodUid'],endpoint=report['endpoint'],
        port=report['port'],direction=report['direction'],duration=report['durationSeconds'],
        offered_mbps=report['offeredTargetMbps']),report)


def probe_id(round_id, demand_id, key, endpoint_revision):
    parts = [round_id, demand_id, key, endpoint_revision]
    return 'probe-' + hashlib.sha256(dumps(parts, sort=False, strict=False).encode()).hexdigest()


def route_id(round_id, demand_id):
    return 'route-' + key_digest(round_id, demand_id, n=40)


def bind_command_id(round_id, route):
    return 'city-bind-' + key_digest(round_id, route, route, n=48)


def candidate(db, producer):
    run = producer.get('roundId')
    demands = (producer.get('startupReceipt') or {}).get('demands', [])
    if (len(demands) != 1 or producer.get('stage') != 'starting' or producer.get('actions')
            or producer.get('applicationHandoff') or producer.get('cleanupStatus') != 'not-started'
            or producer.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'):
        return None
    row, = demands
    probe = row.get('probe') or {}
    binding = (row.get('admission') or {}).get('binding') or {}
    activation = (row.get('activation') or {}).get('target') or {}
    members = producer.get('ownedTrafficMembers') or []
    if (row.get('state') != 'unknown' or row.get('reason') != 'application-or-workload-readback-required'
            or row.get('trafficRunIds') != []
            or row.get('applicationReady') is not True or not row.get('activation')
            or row.get('probeHistory') or probe.get('state') != 'pending' or probe.get('kind') != 'user-plane-probe'
            or not re.fullmatch('[0-9a-f]{64}', str(probe.get('endpointRevision')))
            or not binding.get('session_key') or probe.get('sessionKey') != binding['session_key']
            or len(members) != 1 or len(activation.get('podIdentity', [])) < 2
            or members[0].get('podUid') != activation['podIdentity'][1]):
        return None
    original = probe_id(run, row['demandId'], binding['session_key'], probe['endpointRevision'])
    if row.get('diagnosticType') != 'TimeoutExpired':
        # A pre-dispatch source failure may replace the displayed diagnostic.
        # Consent already verified the original timeout in its own transaction.
        if (not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='readiness_probe_retries'").fetchone()
                or not db.execute('SELECT 1 FROM readiness_probe_retries WHERE round_id=? AND command_id=?',
                                  (run,original)).fetchone()):
            return None
    commands = [(cmd, json.loads(raw), status, ref) for cmd,raw,status,ref in db.execute(
        'SELECT command_id,value,status,terminal_readback_ref FROM city_native_dispatch WHERE round_id=?',(run,))]
    expected_route = route_id(run, row['demandId'])
    expected_bind = bind_command_id(run, expected_route)
    kinds = set()
    for cmd, value, status, ref in commands:
        kind = value.get('kind')
        if (value.get('command_id') != cmd or value.get('round_id') != run
                or (value.get('allocation_id'),value.get('demand_id'),value.get('generation')) !=
                   (producer.get('allocationId'),producer.get('demandId'),producer.get('generation')) or kind in kinds):
            return None
        kinds.add(kind)
        if kind == 'user-plane-probe':
            if (cmd != original or status != 'in_flight' or ref is not None or value.get('traffic_members') != members):
                return None
        elif (status != 'terminal' or not ref or kind == 'route_bind' and
              (cmd != expected_bind or not ref.startswith('route-binding-')) or
              kind == 'session-admission-install' and cmd != row['admission'].get('commandId')):
            return None
    return original if kinds == {'user-plane-probe','route_bind','session-admission-install','ue_ue_session_activate'} else None
