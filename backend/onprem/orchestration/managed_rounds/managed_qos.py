"""Managed QoS adjustments (one or more sessions per action) share the intent service's native QoS claims."""
from backend.onprem.intents.application.workflow_rules import SharedQoSRuntime
from backend.onprem.domain.scenarios.iteration import _need, action_key
from backend.onprem.domain.evidence.measurements import _ambr_qer
from dataclasses import replace
from backend.onprem.domain.intents.action_contracts import ActionRequest
from backend.onprem.orchestration.managed_rounds.common import host_gate, rollback_budget_seconds
from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
import array
import json
import os
from pathlib import Path
import socket
import stat
import struct


def _owned_session(runner, intent, key):
    run = intent.managed_run
    runner._current_managed_intent(intent)
    _, producer = runner.authority.iteration_context(run.scenario_run_id, run.owner)
    _need(producer['generation'] == run.generation and producer['requestId'] == run.traffic_request_id
          and producer['cityScenarioDefinitionDigest'] == run.definition_digest, 'scenario.ai_qos_run_changed')
    for demand in producer['startupReceipt']['demands']:
        activation = (demand.get('activation') or {}).get('target', {})
        native = (demand.get('admission') or {}).get('binding') or {}
        owned = dict(scenarioRunId=run.scenario_run_id, demandId=demand['demandId'],
                     generation=run.generation, ueId=demand['ueId'])
        if demand['state'] != 'traffic-active' or not any(
                r.get('binding', {}).get('sessionKey') == key for r in demand.get('workloadReports', ())):
            continue
        if activation.get('cityScenario') == owned and native.get('session_key') == key:
            return
        if not activation and demand.get('branch') == 'reuse' and (demand.get('reuseObservation') or {}).get('sessionKey') == key:
            from backend.onprem.operations.deployment.qer_rollover import verify_managed_successor
            if verify_managed_successor(runner, producer, demand, key):
                return
    _need(False, 'scenario.ai_qos_foreign_session')


def _socket_path():
    path = Path(os.environ.get('CITYVERSE_MANAGED_QOS_SOCKET', ''))
    _need(path.is_absolute() and path.resolve() == path, 'scenario.ai_qos_socket_uncommissioned')
    info = path.stat()
    parent = path.parent.stat()
    _need(stat.S_ISSOCK(info.st_mode) and not info.st_mode & 0o077 and parent.st_uid == info.st_uid
          and info.st_uid in (os.geteuid(), 65532) and not parent.st_mode & 0o022,
          'scenario.ai_qos_socket_untrusted')
    return str(path), info.st_uid


def apply_with_guard(runner, request, before, guard, *, calibration_valid_until=None):
    from backend.onprem.runtime.scenarios.engine import remaining_timeout
    commission = runner.context.bootstrap_commission
    gate = runner.context.city_deployment_host_gate
    key, = request.session_keys
    old = before['sessions'][key]
    provider = runner.service.registry.get('update_qos').provider

    def write(identity, rates, *, owner_id, operation_id, expected_version, restore):
        guard()
        _need(not restore and operation_id == request.operation_id and owner_id == request.owner_id
              and expected_version == old['version'] and rates == request.parameters['rates_kbps']
              and identity == {f: old[f] for f in provider.identity_fields},
              'scenario.ai_qos_dispatch_changed')
        payload = dict(identity=identity, ratesKbps=rates, ownerId=owner_id, operationId=operation_id,
                       expectedVersion=expected_version, phase='apply')
        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as peer:
            peer.settimeout(remaining_timeout(5))
            path, server_uid = _socket_path()
            peer.connect(path)
            _, uid, _ = struct.unpack('3i', peer.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
            _need(uid == server_uid, 'scenario.ai_qos_peer_changed')
            raw = json.dumps(payload, allow_nan=False).encode()
            if calibration_valid_until is not None:
                _need(runner.service.clock() < calibration_valid_until, 'scenario.ai_path_calibration_expired')
            sent = peer.sendmsg([raw], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array('i', [fd]))])
            _need(sent == len(raw), 'scenario.ai_qos_dispatch_incomplete')
            return json.loads(peer.recv(65536))

    with gate.enter(mutation=True, commission_digest=commission.digest, context=commission.context,
                    namespace=commission.namespace) as fd:
        return runner.service.registry.apply(request, qos_writer=write)


def apply_qos(runner, intent, request, before, snapshot):
    key, = request.session_keys
    current = _ambr_qer(before['sessions'][key]['qers'])['mbrKbps']
    until = None
    if any(request.parameters['rates_kbps'][d] > current[d] for d in ('ul','dl')):
        until = _capacity_deadline(snapshot, key, runner.service.clock())
    return apply_with_guard(runner, request, before,
                            lambda: _owned_session(runner, intent, key), calibration_valid_until=until)


def _capacity_deadline(snapshot, key, now):
    import re
    import math
    proof = snapshot.spatial_context.get('nativePathCalibrations', {}).get(key, {})
    until = proof.get('calibration_valid_until')
    _need(type(until) in (int, float) and math.isfinite(until) and now < until
          and bool(proof.get('calibration_profile_id'))
          and bool(re.fullmatch('[0-9a-f]{64}', proof.get('calibration_evidence_sha256') or ''))
          and [s.path_revision for s in snapshot.sessions if s.key.token == key] == [proof.get('path_revision')],
          'scenario.ai_path_calibration_expired')
    return until


def _session_preflight(service, request):
    before = service.registry.preflight(request)['before']
    row = before['sessions'][request.session_keys[0]]
    _need(bool(row.get('sessionRuleId') and row.get('authorizedRatesKbps')),
          'scenario.ai_qos_session_authorization_missing')
    current = _ambr_qer(row['qers'])['mbrKbps']
    _need(all(current[d] <= row['authorizedRatesKbps'][d] for d in ('ul', 'dl')),
          'scenario.ai_qos_current_qer_exceeds_session_authorization')
    return before


def prepare_qos(runner, intent, operation_id, actions, snapshot):
    """Prepare every update_qos action of one plan as ONE shared claim.

    Returns ([(request, before, sessions)], (shared, state, scopes)), one item
    per action in plan order. A one-session action keeps its exact native
    request/before (sessions=None); a multi-session action carries a ledger
    request covering its sessions and sessions=((native request, before), ...).
    """
    service = runner.service
    runner._current_managed_intent(intent)
    actions = tuple(actions)
    keys = [key for action in actions for key in action.session_keys]
    _need(bool(actions) and all(action.session_keys for action in actions), 'scenario.ai_qos_sessions_required')
    _need(len(keys) == len(set(keys)), 'scenario.ai_session_in_multiple_actions')
    for key in keys:
        _owned_session(runner, intent, key)
    _socket_path()
    shared = SharedQoSRuntime(service.repository, service.registry, service.qos_claim_authorizer)
    state = shared.prepare(intent, actions, snapshot=snapshot)
    scopes = shared.scopes(state)
    service.repository.acquire(operation_id, scopes, intent_id=intent.intent_id, shared_scopes=scopes)
    try:
        state = shared.prepare(intent, actions, snapshot=snapshot)
        _need(set(scopes) == set(shared.scopes(state)), 'scenario.ai_qos_scope_changed')
        requests = shared.requests(intent, action_key(operation_id, actions[0].action_id), state)
        by_key = {request.session_keys[0]: request for request in requests if len(request.session_keys) == 1}
        _need(len(requests) == len(keys) and set(by_key) == set(keys), 'scenario.ai_qos_cohort_changed')
        items = []
        for action in actions:
            exact = [replace(by_key[key], operation_id=action_key(operation_id, action.action_id))
                     for key in action.session_keys]
            if len(exact) == 1:
                # Shared policy reconciliation reads the native row twice. The second
                # read cannot grant authority over a newer session policy version.
                _need(exact[0].expected_version == action.expected_version,
                      'scenario.ai_qos_authorized_version_changed')
                items.append((exact[0], _session_preflight(service, exact[0]), None))
                continue
            # The cohort version digests every session row: re-reading it after the
            # per-session reads proves none of them moved past the authorized version.
            cohort = ActionRequest('update_qos', action.target_id, intent.intent_id,
                                   action_key(operation_id, action.action_id), action.expected_version,
                                   action.parameters, action.session_keys)
            _need(service.registry.get('update_qos').provider.inspect(cohort)['version'] == action.expected_version,
                  'scenario.ai_qos_authorized_version_changed')
            pairs = tuple((request, _session_preflight(service, request)) for request in exact)
            # The ledger operation names the intent; each native write keeps its
            # per-session effective policy owner (see SharedQoSRuntime.requests).
            ledger = cohort
            before = dict(sessions={k: v for _, b in pairs for k, v in b['sessions'].items()},
                          sessionRequests=[request.to_dict() for request, _ in pairs])
            items.append((ledger, before, pairs))
        return items, (shared, state, scopes)
    except Exception:
        service.repository.release_leases(operation_id)
        raise


def apply_qos_action(runner, intent, request, before, sessions, snapshot):
    """One ledger action: its sessions are written in order; returns the native receipts."""
    from backend.onprem.orchestration.managed_rounds.common import (
        GATE_NOT_DISPATCHED, NativeNotDispatched, gate_refused)
    pairs = sessions if sessions is not None else ((request, before),)
    receipts = []
    for index, (native_request, native_before) in enumerate(pairs):
        try:
            receipt = apply_qos(runner, intent, native_request, native_before, snapshot)
        except Exception as error:
            if index == 0 and gate_refused(error):
                # The host gate refused entry before this action's first write.
                raise NativeNotDispatched(GATE_NOT_DISPATCHED) from None
            raise  # an earlier session may already be written: stays unknown
        receipts.append(receipt)
        if receipt.state != 'installation_confirmed':
            break  # no further write of this action after an unconfirmed one
    return receipts


def settle_unverified_qos(runner, intent, operation_id, effect, natives, qos_claim):
    """Verification did not pass: leave no written QER of this plan without a committed claim.

    Per session (one native receipt each): a session whose own objectives were all
    measured passed (protocol verified, protected services met) and whose native
    receipt verifies is kept and claimed; every other written session is restored
    to its pre-action QER. Only verified sessions are committed (commit_verified);
    claims of earlier rounds stay. Returns {'sessions', 'verified', 'failed'}; a
    failed restoration keeps the leases (fail closed).
    """
    shared, claim, scopes = qos_claim
    service = runner.service
    judged = effect.get('evaluation_protocol_verified') is True and effect.get('protected_services_met') is True
    verdicts = effect.get('objectives') or []
    rows, verified, failed = {}, {}, False
    for key, native in natives.items():
        if native.request.action != 'update_qos':
            continue
        session, = native.request.session_keys
        mine = [v for v in verdicts if session in (v.get('targets') or ())]
        if judged and mine and all(v.get('status') == 'passed' for v in mine):
            policy = claim['effective'][session]
            actual = service.registry.verify(native, dict(effect, met=True, operation_id=native.request.operation_id,
                evaluation_session_keys=effect.get('session_keys', ()), session_keys=[session],
                owner_id=policy.owner_id, intent_id=intent.intent_id, policy_revision=policy.desired_revision))
            if actual.state == 'effect_verified':
                shared.installed(claim, actual)
                verified[key] = actual.to_dict()
                rows[key] = dict(sessionKey=session, state='kept_verified')
                continue
        try:
            runner._current_managed_intent(intent)
            budget = NativeDeadline.at(service.clock() + rollback_budget_seconds(), clock=service.clock)
            with deadline_scope(budget, independent=True), host_gate(runner):
                restored = service.registry.release(native)
            state = 'restored' if restored.state == 'released' else 'recovery_required'
        except Exception:  # recorded, never raised: the write already happened
            state = 'recovery_required'
        rows[key] = dict(sessionKey=session, state=state)
        failed = failed or state != 'restored'
    if verified and not failed:
        shared.commit_verified(intent.intent_id, operation_id, claim, scopes)
    return dict(sessions=rows, verified=verified, failed=failed)
