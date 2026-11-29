"""Define scenario lifecycle transitions and durable progress receipts."""
from __future__ import annotations
import json


def round_released(snapshot):
    return (snapshot.get('stage') == 'completed'
            or (snapshot.get('stage') == 'failed' and snapshot.get('cleanupStatus') == 'verified'))


def submission_receipt(record):
    """Project persisted queue and round records without exposing capture fields."""
    if record is None:
        return None
    result = dict(record)
    native = result.pop('_round_state', None)
    if native and native[1] and json.loads(native[0]).get('stage') == 'completed':
        result['status'] = 'completed'
    return result


def scenario_orchestration(operations):
    """Completion comes from formal operations, never UE readiness or a timer."""
    if operations is None:
        return 'unavailable'
    if not operations:
        return 'pending'
    for operation in operations:
        if operation.get('status') in {'queued', 'running'}:
            return 'running'
    # A completed newer submission may supersede a safely detached failed
    # definition. Historical failure is not an everlasting veto on this round.
    latest = operations[-1]
    if (latest.get('recovery_required') or latest.get('status') == 'recovery_required'
            or any(value for key, value in latest.items() if key.startswith('pending'))):
        return 'recovery_required'
    if latest.get('status') == 'completed' and latest.get('stage') == 'completed':
        return 'completed'
    return 'failed'


def scenario_lifecycle(snapshot, record, operations=None):
    """Derive display lifecycle from persisted metadata and native state."""
    stage, rid = snapshot.get('stage'), snapshot.get('roundId')
    value = {'schemaVersion': 'cityverse.scenario-lifecycle/v1', 'scenarioState': 'idle',
             'evaluationState': 'pending', 'resourceState': 'released', 'maximumCycles': 5,
             'cyclesAttempted': 0, 'cyclesCompleted': 0, 'stopReason': None,
             'canSubmitEvaluation': True, 'submissionMode': 'start', 'revision': 0}
    if not rid:
        return value
    value.update(record)
    orchestration = scenario_orchestration(operations)
    value['orchestrationState'] = orchestration
    # Formal operation updates can change without a native snapshot sequence.
    value['revision'] = max(value['revision'], max(
        (int(op.get('updated_at', 0) * 1_000_000) for op in operations or ()), default=0))
    released = round_released(snapshot)
    if released:
        value.update(scenarioState='failed' if stage == 'failed' else 'stopped',
                     resourceState='released' if snapshot.get('cleanupStatus') == 'verified' else 'unknown')
        if value['resourceState'] != 'released':
            value.update(canSubmitEvaluation=False, submissionMode='blocked')
        if value['evaluationState'] not in {'completed','failed','cancelled'}:
            value['evaluationState'] = 'cancelled' if snapshot.get('executionOutcome') == 'cancelled' else 'failed' if snapshot.get('executionOutcome') == 'failed' else 'completed'
    elif stage == 'cleaning':
        value.update(scenarioState='stopping', resourceState='releasing', canSubmitEvaluation=False, submissionMode='blocked')
    elif stage in {'preflight', 'allocating', 'registering', 'establishing_pdu', 'verifying_connectivity'}:
        value.update(scenarioState='preparing', resourceState='reserved', canSubmitEvaluation=False, submissionMode='blocked')
    else:
        complete = orchestration == 'completed'
        value.update(scenarioState='running', resourceState='held',
                     canSubmitEvaluation=complete, submissionMode='queue' if complete else 'blocked',
                     evaluationState='completed' if complete else 'pending' if orchestration == 'pending'
                     else 'running' if orchestration == 'running' else 'failed')
    if record.get('stopReason') == 'manual_stop' and not released:
        value.update(scenarioState='stopping', canSubmitEvaluation=False, submissionMode='blocked')
    if snapshot.get('cleanupStatus') in {'blocked', 'verification_unavailable'}:
        value.update(resourceState='unknown', canSubmitEvaluation=False, submissionMode='blocked')
    if snapshot.get('executionOutcome') == 'failed' and not released:
        value.update(canSubmitEvaluation=False, submissionMode='blocked')
    # Execution failure does not prove resource release or undo completed evaluation.
    if (snapshot.get('executionOutcome') == 'failed'
            and value['evaluationState'] in {'pending', 'running'}):
        value['evaluationState'] = 'failed'
    return value


def operation_progress(status, phase, *, waiting_for=None, retry_after=None, reason=None):
    """Entry accepted -> running; missing evidence -> waiting_evidence -> retrying.

    A successful fresh read returns retrying to running. needs_input pauses for
    an explicit caller correction. succeeded requires the actual result/proof;
    installed/registering alone never implies success. A total deadline or an
    explicit native rejection/ownership conflict ends the operation as failed.
    Failed work may still own quarantined resources: cleanup is a separate
    operation and must obtain its own proof, never inherit execution success.
    Legacy native stage remains a second axis, not a synonym for this status.
    """
    if status not in {'accepted', 'running', 'waiting_evidence', 'retrying',
                      'needs_input', 'succeeded', 'failed'}:
        raise ValueError('Unknown operation progress status')
    return {'status': status, 'phase': phase, 'waitingFor': waiting_for,
            'retryAfterSeconds': retry_after, 'reasonCode': reason}
