"""Derive the single system state the UI and the write guards read.

Nothing here stores state: every value is computed from the persisted round
snapshot, its AI decisions, the submission queue and the liveness of the
in-memory AI tasks. The only stored additions are the round's `editWindow`
flag and the service's revision counter.
"""
from __future__ import annotations

from datetime import datetime, timezone

SCHEMA = 'cityverse.system-state/v1'
STALE_AFTER_SECONDS = 10
# The city definition's scenarioLifecycle.userActionGate: operators may edit or submit only once the AI iteration has
# stopped. That gate IS the AI lock derived below (`lock.held`), and emergencyAbort 'manual-before-gate-allowed' is
# `allowed.stop` staying true while the lock is held. definitions.py accepts only this value, so the two cannot drift.
USER_ACTION_GATE = 'ai-iteration-stopped'
ACTIVE_PHASES = ('deciding', 'discussed', 'negotiated', 'applying')
AI_STATES = ('OBSERVING', 'AI_DECIDING', 'AI_APPLYING', 'AI_MEASURING')
CITY_STATES = {'ready': 'CITY_READY', 'absent': 'CITY_ABSENT', 'starting': 'CITY_STARTING',
               'partial': 'CITY_PARTIAL', 'failed': 'CITY_FAILED', 'blocked': 'CITY_BLOCKED'}
# Which user operations each state allows (design B.5). stop/retryAi also need a live round (roundSeq >= 1).
ALLOWED = {
    'NO_CITY': dict(editMap=False, submit=False, stop=False, retryAi=False, view=False),
    'EDITING': dict(editMap=True, submit=True, stop=True, retryAi=True, view=True),
    'SUBMITTING': dict(editMap=False, submit=False, stop=True, retryAi=False, view=True),
    'STARTING': dict(editMap=False, submit=False, stop=True, retryAi=False, view=True),
    'STOPPING': dict(editMap=False, submit=False, stop=False, retryAi=False, view=True),
    'FAILED_RECOVERABLE': dict(editMap=False, submit=False, stop=True, retryAi=False, view=True),
    'CLEANUP_BLOCKED': dict(editMap=False, submit=False, stop=True, retryAi=False, view=True),
}
for _state in AI_STATES:
    ALLOWED[_state] = dict(editMap=False, submit=False, stop=True, retryAi=False, view=True)


def _released(snapshot):
    return (snapshot.get('stage') == 'completed'
            or (snapshot.get('stage') == 'failed' and snapshot.get('cleanupStatus') == 'verified'))


def _age(stamp, now):
    try:
        return now - datetime.fromisoformat(stamp).astimezone(timezone.utc).timestamp()
    except (TypeError, ValueError):
        return 0


def lock_reason(state, cycle, maximum):
    """Operator-facing text; the UI shows it verbatim."""
    where = f'(第 {cycle}/{maximum} 輪)' if maximum else ''
    if state == 'AI_DECIDING':
        return f'AI 正在分析網路{where},完成後可編輯'
    if state == 'AI_APPLYING':
        return f'AI 正在調整網路{where},完成後可編輯'
    if state == 'AI_MEASURING':
        return f'AI 正在量測調整效果{where},完成後可編輯'
    return f'AI 迴圈進行中{where},完成後可編輯'


def derive(city, snapshot, entries, *, ai_alive=False, max_cycles=None, now=None, orphan_after=495, editable_draft=None):
    """Return the scenario/lock/ai/allowed/error members of the system state.

    city: bootstrap snapshot dict (needs `state`).  snapshot: current round snapshot or None.
    entries: queued / dispatching / blocked submissions.  ai_alive: an AI decision or schedule task exists.
    editable_draft: {runId, revision, editable} of the draft to continue, shown only while the system is EDITING.
    """
    now = now if now is not None else datetime.now(timezone.utc).timestamp()
    snapshot = snapshot or {}
    stage = snapshot.get('stage')
    live = bool(snapshot.get('roundId')) and stage not in (None, 'idle') and not _released(snapshot)
    pending = next((e for e in entries if e.get('status') in ('queued', 'dispatching')), None)
    decisions = snapshot.get('aiDecisions') or []
    last = decisions[-1] if decisions else None
    phase = last.get('phase') if last else None
    awaiting = bool(last and phase == 'applied' and last.get('measurementState') == 'awaiting_interval')
    cycle = snapshot.get('automaticDecisions', 0)
    error, orphaned = None, False
    if stage == 'running' and snapshot.get('editWindow') != 'open' and not ai_alive and (phase in ACTIVE_PHASES or awaiting):
        orphaned = _age(last.get('at'), now) > orphan_after
    window_open = snapshot.get('editWindow') == 'open' or orphaned
    if orphaned:
        error = dict(code='ai_lock_orphaned', scope='ai', retryable=True, at=now)

    if city.get('state') != 'ready':
        state = 'NO_CITY'
    elif live and snapshot.get('cleanupStatus') in ('blocked', 'verification_unavailable'):
        state = 'CLEANUP_BLOCKED'
    elif live and stage == 'cleaning':
        state = 'STOPPING'
    elif live and stage == 'failed':
        state = 'FAILED_RECOVERABLE'
    elif pending is not None or (live and stage == 'queued') or stage == 'queued':
        state = 'SUBMITTING'
    elif live and stage == 'starting':
        state = 'STARTING'
    elif live and stage == 'running':
        busy = phase in ACTIVE_PHASES or awaiting
        if window_open and not (busy and not orphaned) and not ai_alive:
            state = 'EDITING'
        elif phase in ('deciding', 'discussed', 'negotiated'):
            state = 'AI_DECIDING'
        elif phase == 'applying':
            state = 'AI_APPLYING'
        elif awaiting:
            state = 'AI_MEASURING'
        else:
            state = 'OBSERVING'
    else:
        state = 'EDITING'
    has_round = live and state not in ('NO_CITY',)
    round_seq = 1 if (state == 'EDITING' and live and stage == 'running') else 0
    allowed = dict(ALLOWED[state])
    if state == 'EDITING' and round_seq == 0:
        allowed.update(stop=False, retryAi=False)
    held = state in AI_STATES
    lock = dict(held=held, holder='ai' if held else None,
                reason=lock_reason(state, cycle, max_cycles) if held else None,
                sinceAt=(last or {}).get('at') if held and last else None,
                decisionId=(last or {}).get('id') if held and last else None,
                phase=phase if held else None)
    # EDITING: the newest editable draft is what the operator continues (so a refresh or another browser gets it back);
    # otherwise the draft of the current round, frozen. Not editing: the round's frozen draft only.
    if state == 'EDITING' and editable_draft:
        draft = dict(runId=editable_draft['runId'], revision=editable_draft['revision'], editable=editable_draft['editable'])
    elif has_round and snapshot.get('roundId'):
        draft = dict(runId=snapshot.get('roundId'), revision=None, editable=False)
    else:
        draft = None
    scenario = dict(state=state, roundSeq=round_seq, roundId=snapshot.get('roundId') if has_round else None,
                    stage=stage if has_round else None, draft=draft,
                    submission=dict(queueId=pending['queueId'], status=pending['status']) if pending else None)
    ai = dict(cycle=cycle, maxCycles=max_cycles, nextAt=None, phase=phase if has_round else None)
    # Whether the operator may edit the next scenario now (design B.8); the stored round flag alone
    # is not enough, because a first round has no snapshot and a live AI task keeps the window shut.
    edit_window = 'open' if state == 'EDITING' else 'closed'
    return dict(scenario=scenario, lock=lock, ai=ai, allowed=allowed, error=error, editWindow=edit_window,
                orphaned=orphaned)


def fingerprint(city, value):
    """What counts as a state change for stateRevision. Samples and draft saves do not."""
    s, lock = value['scenario'], value['lock']
    return (city.get('state'), s['state'], s['roundId'], s['roundSeq'], lock['held'], lock['decisionId'], lock['phase'],
            (s['submission'] or {}).get('queueId'), (s['submission'] or {}).get('status'))
