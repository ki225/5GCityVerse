"""Revert managed actions when their measured effect fails verification."""
from backend.onprem.domain.intents import managed_actions as catalog
from backend.onprem.orchestration.managed_rounds.common import host_gate, rollback_budget_seconds
from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope

REVERTIBLE_KINDS = frozenset({'resize_nf', 'scale_nf', 'add_upf', 'assign_sessions', 'reattach_ue'})


def effect_outcome(effect, passed):
    if passed:
        return catalog.OUTCOME_EFFECTIVE
    if effect.get('evaluation_protocol_verified') is not True:
        return catalog.OUTCOME_UNMEASURED
    if effect.get('improved') is True and effect.get('protected_services_met') is True:
        return catalog.OUTCOME_IMPROVED_NOT_MET
    return 'ineffective'


def rollback_ineffective(runner, intent, natives):
    """Compensate every revertible native receipt, last dispatched first."""
    rows, failed = {}, False
    for key, native in reversed(list(natives.items())):
        kind = native.request.action
        if kind not in REVERTIBLE_KINDS:
            rows[key] = dict(action=kind, state='not_reverted', reason='kind_has_no_managed_rollback')
            failed = True
            continue
        try:
            runner._current_managed_intent(intent)
            budget = NativeDeadline.at(runner.service.clock() + rollback_budget_seconds(), clock=runner.service.clock)
            with deadline_scope(budget, independent=True), host_gate(runner):
                restored = runner.service.registry.compensate(native)
            rows[key] = dict(action=kind, state=restored.state,
                             restoration=restored.evidence.get('restoration'))
            failed = failed or restored.state != 'compensated'
        except Exception as error:  # recorded, never raised: the action already ran
            rows[key] = dict(action=kind, state='recovery_required',
                             reason=str(error)[:256] or type(error).__name__)
            failed = True
    outcome = catalog.OUTCOME_ROLLBACK_FAILED if failed else catalog.OUTCOME_REVERTED
    return outcome, rows

from backend.onprem.domain.intents.action_contracts import ActionReceipt

LOST_PREFIX = 'previously_met_target_lost:'


def round_natives(current):
    """Native receipts of the round's applied actions (key: op, or op|session)."""
    natives = {}
    for key, row in current['operations'].items():
        if row['state'] != 'succeeded':
            continue
        for proof in reversed(row['receipts']):
            if proof.get('nativeReceipt'):
                natives[key] = ActionReceipt.from_dict(proof['nativeReceipt'])
                break
            if proof.get('nativeReceipts'):
                for session, value in sorted(proof['nativeReceipts'].items()):
                    natives[key + '|' + session] = ActionReceipt.from_dict(value)
                break
    return natives


def _paths(current):
    """session token -> (upf, smf) from the round's own native input."""
    sessions = ((current.get('executionContext') or {}).get('nativeInput') or {}).get('sessions') or ()
    paths = {}
    for row in sessions:
        try:
            paths[row['key']['token'] if isinstance(row['key'], dict) and 'token' in row['key']
                  else _token(row['key'])] = (row['upf_id'], row['smf_id'])
        except (KeyError, TypeError):
            continue
    return paths


def _token(key):
    from backend.onprem.domain.intents.contracts import SessionKey
    return SessionKey(**key).token


def select_scope(current, victims, natives):
    """Keys of the actions reaching a victim UE, and why."""
    paths = _paths(current)
    if not victims or any(v not in paths for v in victims):
        return sorted(natives), 'victim_path_unknown_revert_all'
    reach = {v: set(paths[v]) for v in victims}
    selected = []
    for key, native in natives.items():
        sessions = set(native.request.session_keys)
        # A session's data-plane reach is its UPF; the action's own target names the NF it changes.
        touched = {paths[s][0] for s in sessions if s in paths} | {native.request.target_id}
        if sessions & set(victims) or any(touched & nodes for nodes in reach.values()):
            selected.append(key)
    return sorted(selected), 'victim_session_or_path_intersection'


def _revert_qos(runner, intent, operation_id, natives, prior):
    service = runner.service
    keys = [native.request.session_keys[0] for native in natives.values()]
    claims, effective = service.repository.qos_state(keys, intent_id=intent.intent_id)
    rows = {}
    for key, native in natives.items():
        session = native.request.session_keys[0]
        record = effective.get(session)
        if session not in prior and record is not None and (record['receipt'].get('request') or {}).get(
                'operation_id') != native.request.operation_id:
            # No pre-round ledger state was recorded and the row is not this round's.
            rows[key] = dict(action='update_qos', sessionKey=session, state='not_reverted',
                             reason='pre_round_qos_state_unrecorded')
    if rows:
        return rows, True
    scopes = sorted({'session:' + key for key in keys} | {'resource:' + n.request.target_id for n in natives.values()})
    service.repository.acquire(operation_id, scopes, intent_id=intent.intent_id, shared_scopes=scopes)
    failed, restored = False, []
    for key, native in natives.items():
        session = native.request.session_keys[0]
        try:
            runner._current_managed_intent(intent)
            budget = NativeDeadline.at(service.clock() + rollback_budget_seconds(), clock=service.clock)
            with deadline_scope(budget, independent=True), host_gate(runner):
                released = service.registry.release(native)   # QER back to this round's `before`
            state = 'compensated' if released.state == 'released' else 'recovery_required'
        except Exception:  # recorded, never raised: the action already ran
            state = 'recovery_required'
        rows[key] = dict(action='update_qos', sessionKey=session, state=state)
        if state == 'compensated':
            restored.append(session)
        failed = failed or state != 'compensated'
    if restored:
        kept = [row for row in claims if not (row['claim']['intent_id'] == intent.intent_id
                                              and row['claim']['member']['session_token'] in restored)]
        kept += [prior[s]['claim'] for s in restored if (prior.get(s) or {}).get('claim')]
        updates = {s: (prior.get(s) or {}).get('effective') for s in restored}
        service.repository.commit_qos(intent.intent_id, operation_id, kept, updates, scopes)
    if not failed:
        service.repository.release_leases(operation_id)
    return rows, failed


def revert_round(runner, intent, operation_id, current, reasons=()):
    """Compensate the actions of `current` that reach a victim UE; returns the receipt revert record."""
    natives = round_natives(current)
    verification = current.get('verification') or {}
    settled = verification.get('qosSettlement') or {}
    done = ((current.get('revert') or {}).get('actions') or {})
    # Sessions restored at verification, or by an earlier attempt of this revert, stay as they are.
    natives = {key: n for key, n in natives.items()
               if (settled.get(key) or {}).get('state') != 'restored'
               and (done.get(key) or {}).get('state') != 'compensated'}
    victims = sorted(r[len(LOST_PREFIX):] for r in reasons if r.startswith(LOST_PREFIX))
    selected, basis = select_scope(current, victims, natives)
    chosen = {key: natives[key] for key in selected}
    qos = {key: n for key, n in chosen.items() if n.request.action == 'update_qos'}
    others = {key: n for key, n in chosen.items() if n.request.action != 'update_qos'}
    rows, failed = {key: row for key, row in done.items() if row.get('state') == 'compensated'}, False
    if others:
        _, other_rows = rollback_ineffective(runner, intent, others)
        rows.update(other_rows)
        failed = any(row.get('state') != 'compensated' for row in other_rows.values())
    if qos:
        qos_rows, qos_failed = _revert_qos(runner, intent, operation_id, qos, verification.get('qosPrior') or {})
        rows.update(qos_rows)
        failed = failed or qos_failed
    return dict(state='failed' if failed else 'reverted', actions=rows,
                scope=dict(victims=victims, selected=selected, kept=sorted(set(natives) - set(selected)),
                           basis=basis))
