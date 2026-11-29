"""Product functions grouped by responsibility; composed by orchestration.composition.bootstrap."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceUnavailable, RoundRuntimeBlocked
import json
import subprocess




def native_window_reason(exc):
    """Classify only exact local failures; never persist subprocess output."""
    from backend.onprem.domain.intents.policy_errors import ManagerResponseRejected, PolicyBlocked
    from backend.onprem.domain.evidence.measurements import ReceiverWindowBlocked
    from backend.onprem.runtime.traffic.capability import ControlPlaneReadUnavailable
    from backend.onprem.runtime.scenarios.engine import ExecutionDeadlineExceeded
    cause = exc
    for _ in range(8):
        if type(cause) is ExecutionDeadlineExceeded:
            return 'traffic.original_deadline_exhausted'
        if type(cause) is TimeoutError:
            return 'traffic.native_read_timeout'
        from backend.onprem.core.errors import ContractError
        if type(cause) is ContractError and str(cause) == 'native_consistency_original_deadline_expired':
            return 'traffic.original_deadline_exhausted'
        if cause.__cause__ is None:
            break
        cause = cause.__cause__
    from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
    if isinstance(exc, EvidenceIntegrityFault):
        return 'MANUAL_INTERVENTION_REQUIRED'
    if isinstance(exc, EvidenceConflict):
        return 'EVIDENCE_CONFLICT'
    if type(exc) is EvidenceUnavailable:
        return 'traffic.native_evidence_unavailable'
    if type(exc) is ControlPlaneReadUnavailable:
        return 'traffic.control_plane_unavailable'
    if type(exc) in (PolicyBlocked, ManagerResponseRejected, ReceiverWindowBlocked):
        return {
            "Scoped traffic command failed; no retry": "traffic.command_failed",
            "Traffic Pod UID changed or is terminating": "traffic.pod_uid_changed",
            "Pinned traffic sidecar is not available": "traffic.sidecar_missing",
            "Fresh native PDU/TUN binding required": "traffic.binding_stale",
            "Traffic sample lost native ownership or failed": "traffic.ownership_or_iperf_failed",
            "iperf did not use the exact UE/N6 binding": "traffic.binding_mismatch",
            "Unexpected traffic direction/protocol": "traffic.direction_mismatch",
            "Incomplete receiver measurement window": "traffic.receiver_window_incomplete",
            "iperf receiver reported an error": "traffic.receiver_report_error",
            "Missing actual receiver summary": "traffic.receiver_summary_missing",
            "Invalid receiver measurements": "traffic.receiver_measurements_invalid",
            "Empty or inconsistent receiver window": "traffic.receiver_empty_or_inconsistent",
            "Missing actual sender summary": "traffic.sender_summary_missing",
            "Invalid actual offered-load measurements": "traffic.sender_measurements_invalid",
        }.get(str(exc), "traffic.policy_blocked")
    if type(exc) is subprocess.TimeoutExpired:
        return "traffic.command_timeout"
    if type(exc) is json.JSONDecodeError:
        return "traffic.result_json_invalid"
    if type(exc) is RoundRuntimeBlocked:
        return {
            "Traffic job no longer owns the immutable round lease": "round.lease_changed",
            "Receiver window identity or request does not match": "traffic.receipt_identity_mismatch",
            "Receiver window requires finite nonnegative measurements": "traffic.receipt_measurements_invalid",
            "Receiver window is stale, future-dated or incomplete": "traffic.receipt_window_invalid",
            "Continuous native stream unavailable; owner retained": "traffic.continuous_stream_unavailable",
            "Continuous launch outcome unknown; owner retained": "traffic.continuous_launch_unknown",
            "Continuous closing cohort identity changed": "traffic.continuous_cohort_changed",
            "Continuous closing producer changed": "traffic.continuous_producer_changed",
            "Continuous closing native process changed": "traffic.continuous_process_changed",
            "Continuous closing native source does not cover capture cutoff": "traffic.continuous_closing_incomplete",
        }.get(str(exc), "round.guard_rejected")
    if type(exc) is OSError:
        return "traffic.io_error"
    return "traffic.unexpected_failure"


def failure_code(exc):
    # Fixed local validation strings only. Never publish arbitrary remote
    # exceptions, stderr, commands, callback URLs or credentials.
    from backend.onprem.domain.intents.policy_errors import PolicyBlocked
    if isinstance(exc, RoundRuntimeBlocked) and str(exc) == 'ue.registration_rejected':
        return 'ue.registration_rejected'
    batch_codes = {
        "Invalid batch native UPF epoch": "batch.native_upf_epoch_invalid",
        "Aggregate offered load must be bounded integer kbps": "batch.aggregate_budget_invalid",
        "Per-UE offered load must fit the explicit aggregate budget": "batch.per_ue_budget_invalid",
        "Incomplete or malformed batch binding": "batch.binding_malformed",
        "Native DNN/S-NSSAI/UPF identity mismatch": "batch.native_identity_mismatch",
        "Fresh complete native binding required": "batch.native_binding_unavailable",
        "Fresh native batch snapshot required": "batch.native_snapshot_unavailable",
        "Exact batch token/job intent must be durably reserved before execution": "batch.intent_not_reserved",
        "Receiver worker failed before readiness": "batch.receiver_readiness_failed",
        "Batch receiver readiness deadline exceeded": "batch.receiver_readiness_timeout",
        "Malformed, foreign or duplicate worker output": "batch.worker_output_invalid",
        "Invalid actual worker record": "batch.worker_record_invalid",
        "Incomplete worker result set": "batch.worker_result_incomplete",
        "Native binding changed during actual batch traffic": "batch.native_binding_changed",
        "Batch cleanup remains unverified": "batch.cleanup_unverified",
        "Batch windows did not overlap or remain jointly fresh": "batch.windows_not_jointly_fresh",
        "Incomplete, future or stale batch window": "batch.window_stale_or_incomplete",
    }
    source_codes = {
        "batch.receiver_socket_identity_mismatch", "batch.client_socket_identity_mismatch",
        "batch.iperf_cookie_mismatch", "batch.worker_failed", "batch.worker_result_invalid",
        "batch.worker_timestamp_invalid", "batch.receiver_timestamp_invalid",
        "batch.native_binding_changed", "batch.cleanup_unverified", "batch.window_unverified",
        "batch.offered_load_mismatch", "batch.receiver_readiness_failed", "batch.failure_persistence_failed",
        "batch.native_snapshot_unavailable",
    }
    if isinstance(exc, RoundRuntimeBlocked):
        source_code = getattr(exc, "code", None)
        if isinstance(source_code, str) and source_code in source_codes | set(batch_codes.values()):
            return source_code
    if isinstance(exc, PolicyBlocked):
        # A source may attach a structured code, but its content is still
        # untrusted until explicitly allowlisted here.
        source_code = getattr(exc, "code", None)
        if isinstance(source_code, str) and source_code in source_codes | set(batch_codes.values()):
            return source_code
        return batch_codes.get(str(exc), "policy.blocked")
    return "runtime.guard_rejected" if isinstance(exc, RoundRuntimeBlocked) else "runtime.unexpected_failure"


def safe_reason(exc):
    from backend.onprem.domain.intents.policy_errors import PolicyBlocked
    if isinstance(exc, PolicyBlocked):
        code = failure_code(exc)
        return "PolicyBlocked" + (" [" + code + "]" if code != "policy.blocked" else "")
    return str(exc) if isinstance(exc, RoundRuntimeBlocked) else type(exc).__name__
