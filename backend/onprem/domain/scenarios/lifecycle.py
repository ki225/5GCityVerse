"""Define scenario lifecycle transitions and durable progress receipts."""
from __future__ import annotations
from backend.onprem.core.time_codec import iso_datetime
import math
import json


def submission_receipt(record):
    """Project persisted queue and round records without exposing capture fields."""
    if record is None:
        return None
    result = dict(record)
    native = result.pop('_round_state', None)
    if native and native[1] and json.loads(native[0]).get('stage') == 'completed':
        result['status'] = 'completed'
    return result


def validate_evaluation_patch(patch):
    allowed = {'evaluationState', 'cyclesAttempted', 'cyclesCompleted', 'stopReason'}
    if set(patch) - allowed:
        raise ValueError('Unknown evaluation lifecycle field')
    if any(type(patch[k]) is not int or not 0 <= patch[k] <= 5 for k in ('cyclesAttempted', 'cyclesCompleted') if k in patch):
        raise ValueError('Evaluation cycles must be within 0..5')
    if 'evaluationState' in patch and patch['evaluationState'] not in {'pending','running','completed','failed','cancelled'}:
        raise ValueError('Invalid evaluation state')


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
    if stage == 'completed':
        value.update(scenarioState='stopped', resourceState='released' if snapshot.get('cleanupStatus') == 'verified' else 'unknown')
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
    if record.get('stopReason') == 'manual_stop' and stage != 'completed':
        value.update(scenarioState='stopping', canSubmitEvaluation=False, submissionMode='blocked')
    if snapshot.get('cleanupStatus') in {'blocked', 'verification_unavailable'}:
        value.update(resourceState='unknown', canSubmitEvaluation=False, submissionMode='blocked')
    if snapshot.get('executionOutcome') == 'failed' and stage != 'completed':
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


def cleanup_progress(status, *, waiting_for=None, retry_after=None, reason=None):
    return operation_progress(status, 'cleanup', waiting_for=waiting_for,
                              retry_after=retry_after, reason=reason)


def validate_progress(value):
    if (type(value) is not dict or set(value) != {'status', 'phase', 'waitingFor', 'retryAfterSeconds', 'reasonCode'}
            or value.get('status') not in {'accepted', 'running', 'waiting_evidence', 'retrying', 'needs_input', 'succeeded', 'failed'}
            or type(value.get('phase')) is not str or not 1 <= len(value['phase']) <= 64):
        raise ValueError('Invalid operation progress')
    for key in ('waitingFor', 'reasonCode'):
        if value[key] is not None and (type(value[key]) is not str or not 1 <= len(value[key]) <= 96):
            raise ValueError('Invalid operation progress reason')
    retry = value['retryAfterSeconds']
    if retry is not None and (type(retry) not in (int, float) or not math.isfinite(retry) or not 0 <= retry <= 300):
        raise ValueError('Invalid operation retry delay')

from copy import deepcopy
from backend.onprem.core.errors import RoundConflict

def maintenance_pending(snapshot):
    """Unknown/malformed maintenance is quarantined, never automatically expired."""
    marker = snapshot.get("gen17PartialRelease", ...)
    gen17_pending = (marker is not ...
                     and (not isinstance(marker, dict) or marker.get("state") != "acknowledged"))
    gen34_marker = snapshot.get("gen34PartialRecovery", ...)
    gen34_pending = (gen34_marker is not ...
                     and (not isinstance(gen34_marker, dict)
                          or gen34_marker.get("state") != "acknowledged"))
    return (gen17_pending or gen34_pending
            or any("maintenance" in action and
               (not isinstance(action["maintenance"], dict) or
                action["maintenance"].get("state") != "acknowledged")
               for action in snapshot.get("actions", [])))

from backend.onprem.domain.scenarios.demand import STAGES, idle_snapshot, slice_counts


def validate_round_patch(patch):
    allowed = {"generation", "policyRevision", "observedAt", "stage", "executionOutcome",
               "cleanupStatus", "counts", "perUe", "actions", "measurements", "errors",
               "connectivityEvidence", "schemaVersion", "devices", "perSession", "spatialDemand",
               "connectionSetupStartedAt", "connectionSetupDeadlineAt", "operationProgress", "cleanupProgress",
               "continuityEvidence"}
    if set(patch) - allowed:
        raise ValueError("Patch attempts to change immutable allocation or ownership")
    for name in ('operationProgress', 'cleanupProgress'):
        if name in patch:
            validate_progress(patch[name])


def validate_continuity_evidence(snapshot, evidence):
    """Shape and pinned-budget fence; native proof remains the runtime writer's duty."""
    from datetime import timezone

    policy = snapshot.get('continuityPolicy')
    budget = policy.get('maximumInterruptionSeconds') if type(policy) is dict else None
    retain_only = (type(policy) is dict and policy.get('allowSessionRebuild') is False
                   and budget is None)
    if (snapshot.get('allocationMode') != 'continuous'
            or (not retain_only and (type(budget) is not int or not 1 <= budget <= 300))
            or type(evidence) is not dict
            or set(evidence) != {'maximumInterruptionSeconds', 'reconnections', 'reusedDeviceIds'}
            or evidence['maximumInterruptionSeconds'] != budget
            or type(evidence['reconnections']) is not list
            or type(evidence['reusedDeviceIds']) is not list):
        raise RoundConflict('Continuous reconstruction evidence differs from pinned policy')
    if retain_only and evidence['reconnections']:
        raise RoundConflict('session.rebuild_not_authorized')
    names = []
    for item in evidence['reconnections']:
        if (type(item) is not dict
                or set(item) != {'deviceId', 'startedAt', 'pduObservedAt', 'interruptionSeconds'}
                or type(item['deviceId']) is not str or not 1 <= len(item['deviceId']) <= 128
                or type(item['startedAt']) not in (int, float)
                or not math.isfinite(item['startedAt']) or item['startedAt'] <= 0
                or type(item['interruptionSeconds']) not in (int, float)
                or not math.isfinite(item['interruptionSeconds'])
                or not 0 <= item['interruptionSeconds'] <= budget
                or type(item['pduObservedAt']) is not str):
            raise RoundConflict('Continuous reconstruction timing is invalid')
        try:
            stamp = iso_datetime(item['pduObservedAt'])
        except ValueError as exc:
            raise RoundConflict('Continuous PDU observation timestamp is invalid') from exc
        if (stamp.tzinfo is None or stamp.utcoffset() != timezone.utc.utcoffset(None)
                or stamp.timestamp() < item['startedAt']):
            raise RoundConflict('Continuous PDU observation precedes reconstruction')
        names.append(item['deviceId'])
    reused = evidence['reusedDeviceIds']
    if (any(type(value) is not str or not 1 <= len(value) <= 128 for value in reused)
            or len(set(reused)) != len(reused) or len(set(names)) != len(names)
            or set(names) & set(reused)):
        raise RoundConflict('Continuous reconstruction device identity is ambiguous')


def continuous_drain_marker(snapshot):
    """The one durable fence against another continuous traffic producer."""
    actions = snapshot.get('actions')
    if type(actions) is not list:
        raise RoundConflict('Continuous traffic journal is unavailable')
    markers = [a for a in actions if type(a) is dict and a.get('kind') == 'demand_traffic_drain_requested']
    if not markers:
        return None
    if len(markers) != 1 or snapshot.get('allocationMode') != 'continuous':
        raise RoundConflict('Continuous traffic drain ownership is ambiguous')
    marker = markers[0]
    if (marker.get('schema') != 'cityverse.demand-traffic-drain/v1'
            or any(marker.get(field) != snapshot.get(source) for field, source in (
                ('roundId', 'roundId'), ('requestId', 'requestId'),
                ('allocationId', 'allocationId'), ('demandId', 'demandId'),
                ('generation', 'generation')))
            or type(marker.get('commandKey')) is not str
            or not 1 <= len(marker['commandKey']) <= 256
            or type(marker.get('id')) is not str or not marker['id']):
        raise RoundConflict('Continuous traffic drain fence is malformed')
    return marker


def validate_round_update(snapshot, patch, expected_sequence, released):
    if 'continuityEvidence' in patch:
        if ('continuityEvidence' in snapshot and snapshot['continuityEvidence'] != patch['continuityEvidence']):
            raise RoundConflict('Continuous reconstruction evidence is immutable')
        validate_continuity_evidence(snapshot, patch['continuityEvidence'])
    if any(key in patch and patch[key] != snapshot.get(key)
           for key in ('allocationMode', 'allocationId', 'demandId')):
        raise RoundConflict('Round allocation ownership cannot change')
    if (snapshot.get('schemaVersion') == 'cityverse.current-state/v2'
            and patch.get('schemaVersion', snapshot['schemaVersion']) != snapshot['schemaVersion']):
        raise RoundConflict('Current session schema cannot be downgraded')
    if any(key in patch for key in ('schemaVersion', 'devices', 'perSession')) or snapshot.get('schemaVersion') == 'cityverse.current-state/v2':
        from backend.onprem.domain.evidence.sessions import session_rows
        session_rows({**snapshot, **patch})
    if maintenance_pending(snapshot):
        raise RoundConflict("Maintenance reservation is unresolved")
    if "actions" in patch:
        before_fence = continuous_drain_marker(snapshot)
        after_fence = continuous_drain_marker({**snapshot, 'actions': patch['actions']})
        if before_fence is not None and before_fence != after_fence:
            raise RoundConflict('Continuous traffic drain fence cannot be removed')
        if after_fence is not None:
            before_windows = {a.get('id') for a in snapshot['actions']
                              if type(a) is dict and a.get('kind') == 'traffic_window'}
            if any(type(a) is dict and a.get('kind') == 'traffic_window'
                   and a.get('id') not in before_windows for a in patch['actions']):
                raise RoundConflict('Traffic window cannot start after demand drain fence')
        before = {a["id"]: a["maintenance"] for a in snapshot["actions"] if "maintenance" in a}
        after = {a["id"]: a["maintenance"] for a in patch["actions"] if "maintenance" in a}
        if before != after:
            raise RoundConflict("Maintenance requires a typed ledger transition")
    if released or snapshot["sequence"] != expected_sequence:
        raise RoundConflict("Round snapshot was superseded or already released")
    target = patch.get("stage", snapshot["stage"])
    if target not in STAGES or target == "completed":
        raise ValueError("Completion requires independently verified release")
    if STAGES.index(target) < STAGES.index(snapshot["stage"]):
        raise ValueError("Round stage cannot move backwards")
    outcome = patch.get("executionOutcome", snapshot["executionOutcome"])
    if outcome not in (None, "passed", "failed", "cancelled"):
        raise ValueError("Unknown execution outcome")
    if snapshot["executionOutcome"] is not None and outcome != snapshot["executionOutcome"]:
        raise ValueError("Cleanup must preserve execution outcome")


def validate_completion(snapshot, expected_sequence):
    if maintenance_pending(snapshot):
        raise RoundConflict("Maintenance reservation is unresolved")
    if snapshot["sequence"] != expected_sequence or snapshot["stage"] != "cleaning":
        raise RoundConflict("Completion requires current cleaning snapshot")
    if snapshot["executionOutcome"] is None:
        raise RoundConflict("Execution outcome must be recorded before completion")


def completed_round(snapshot, expected_sequence, release_proof):
    result = dict(snapshot)
    # This exact pending observation is resolved by the verified release;
    # preserve execution failures and all other cleanup diagnostics.
    result["errors"] = [error for error in result["errors"]
                          if error != "Cleanup probe: release.known_resources_remain"]
    result.update(stage="completed", cleanupStatus="verified", sequence=expected_sequence + 1,
                    releaseProof=deepcopy(release_proof))
    result['cleanupProgress'] = cleanup_progress('succeeded')
    if result['executionOutcome'] == 'passed':
        result['operationProgress'] = operation_progress('succeeded', 'results')
    return result


def prepare_round(body, capabilities, fleet_lease, fixed_population, qos_objectives, sequence, round_id, allocation_scope=None):
    snapshot = idle_snapshot()
    snapshot.update({"roundId": round_id, "stage": "preflight", "sequence": sequence,
                     "strategy": body["strategy"], "capabilities": deepcopy(capabilities),
                     "requestId": body["requestId"], "fleetLease": deepcopy(fleet_lease)})
    if allocation_scope is not None:
        snapshot.update(allocationMode='continuous', allocationId=allocation_scope.allocation_id,
                        demandId=allocation_scope.demand_id,
                        continuityPolicy=public_continuity_policy())
    if fixed_population is not None:
        if fixed_population.get('owner') != body['requestId']:
            raise RoundConflict('Exact independent fixed population reservation required')
        snapshot['fixedPopulation'] = deepcopy(fixed_population)
    snapshot["allocation"] = {"baselineUes": body["baselineUes"], "events": body["events"],
                              "total": body["baselineUes"] + sum(body["events"].values())}
    if "demandGroups" in body:
        snapshot["allocation"].update(topologyRevision=body["topologyRevision"],
            demandGroups=deepcopy(body["demandGroups"]))
        snapshot["spatialDemand"] = {"topologyRevision": body["topologyRevision"],
            "requestedGroups": deepcopy(body["demandGroups"]),
            "resolvedGroups": [], "actualBindings": []}
        if 'spatialContext' in body:
            snapshot['allocation']['spatialContext'] = deepcopy(body['spatialContext'])
            snapshot['spatialDemand']['spatialContext'] = deepcopy(body['spatialContext'])
    snapshot["requestedSliceUes"] = slice_counts(snapshot["allocation"])
    if "trafficMode" in body:
        snapshot["trafficMode"] = body["trafficMode"]
    if "serviceRequirements" in body:
        from backend.onprem.domain.scenarios.service_requirements import ServiceRequirementCompiler
        snapshot["serviceRequirements"] = deepcopy(body["serviceRequirements"])
        snapshot["resolvedRequirements"] = ServiceRequirementCompiler.compile(
            body["serviceRequirements"], snapshot["allocation"], traffic_mode=body.get("trafficMode"))
    from backend.onprem.domain.scenarios.objectives import freeze_objectives
    frozen = freeze_objectives(qos_objectives, snapshot["allocation"])
    if frozen is not None:
        snapshot["qosObjectives"] = frozen
    return snapshot



def current_reader(ledger):
    return ledger.queries.live_snapshot


def read_current(ledger):
    return current_reader(ledger)()


def read_cleanup(ledger):
    return ledger.queries.control_snapshot()


def mutate_current(ledger, patch=None, *, append=None, action_id=None, action_patch=None):
    """Preserve archived references while changing only explicitly owned state.

    Full reports are never reconstructed for a control mutation. The repository
    still validates bindings/references and its ordinary sequence/release fence.
    """
    snapshot = read_cleanup(ledger)
    changes = deepcopy(patch or {})
    if append is not None or action_id is not None:
        if 'actions' in changes:
            raise ValueError('Action mutation cannot replace the action journal')
        actions = deepcopy(snapshot['actions'])
        if append is not None:
            if any(a.get('id') == append.get('id') for a in actions):
                raise ValueError('Duplicate action identity')
            actions.append(deepcopy(append))
        else:
            matches = [a for a in actions if a.get('id') == action_id]
            if len(matches) != 1:
                raise ValueError('Action mutation requires an exact owned identity')
            matches[0].update(deepcopy(action_patch or {}))
        changes['actions'] = actions
    return ledger.commands.update(snapshot['roundId'], snapshot['sequence'], changes, current_only=True)


def complete_current(ledger, round_id, sequence, proof):
    return ledger.commands.complete(round_id, sequence, proof, current_only=True)


def replay_current(ledger, body):
    return ledger.commands.replay_request(body, current_only=True)


def reserve_current(ledger, body, **kwargs):
    kwargs['current_only'] = True
    return ledger.commands.reserve(body, **kwargs)

TRANSITIONS = {
    'idle': {'preparing_scenario', 'starting_traffic', 'shutting_down'},
    'preparing_scenario': {'starting_traffic', 'recovery_required', 'shutting_down'},
    'starting_traffic': {'baseline_measuring', 'optimizing', 'releasing_current', 'recovery_required', 'shutting_down'},
    'baseline_measuring': {'planning', 'applying', 'measuring', 'optimizing', 'settling',
                           'releasing_current', 'recovery_required', 'shutting_down'},
    'planning': {'applying', 'measuring', 'optimizing', 'steady', 'settling', 'releasing_current', 'recovery_required', 'shutting_down'},
    'applying': {'measuring', 'optimizing', 'settling', 'releasing_current', 'recovery_required', 'shutting_down'},
    'measuring': {'optimizing', 'steady', 'settling', 'releasing_current', 'recovery_required', 'shutting_down'},
    'optimizing': {'planning', 'applying', 'measuring', 'settling', 'releasing_current', 'recovery_required', 'shutting_down'},
    'settling': {'steady', 'releasing_current', 'recovery_required', 'shutting_down'},
    'steady': {'releasing_current', 'recovery_required', 'shutting_down'},
    'releasing_current': {'preparing_scenario', 'idle', 'recovery_required', 'shutting_down'},
    'recovery_required': {'idle', 'planning', 'applying', 'measuring', 'preparing_scenario', 'releasing_current', 'shutting_down'},
    'shutting_down': {'idle', 'recovery_required'},
}

ROUND_STATES = {
    'preflight': 'starting_traffic',
    'allocating': 'starting_traffic',
    'registering': 'starting_traffic',
    'establishing_pdu': 'starting_traffic',
    'verifying_connectivity': 'starting_traffic',
    'measuring_baseline': 'baseline_measuring',
    'applying_policy': 'applying',
    'verifying_policy': 'applying',
    'measuring_result': 'measuring',
    'results_ready': 'settling',
    'cleaning': 'releasing_current',
}


def require_transition(before: str, after: str) -> None:
    if before not in TRANSITIONS or after not in TRANSITIONS[before]:
        raise RoundConflict(f'Scenario authority transition {before!r} -> {after!r} is not allowed')

def public_continuity_policy():
    return {"allowSessionRebuild": False, "maximumInterruptionSeconds": None}


def require_continuity_policy(value, *, internal=False):
    expected = ({"allow_session_rebuild": False, "maximum_interruption_seconds": None}
                if internal else public_continuity_policy())
    flag = "allow_session_rebuild" if internal else "allowSessionRebuild"
    if (type(value) is not dict or set(value) != set(expected)
            or value.get(flag) is not False or value != expected):
        raise ValueError("session.rebuild_not_authorized")
    return dict(expected)


def internal_continuity_policy(value):
    require_continuity_policy(value)
    return {"allow_session_rebuild": False, "maximum_interruption_seconds": None}
