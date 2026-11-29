from __future__ import annotations

class ApplicationError(Exception):
    def __init__(self, status: int, code: str, detail: str, *, limits=None):
        super().__init__(detail)
        self.status = status
        self.code = code
        self.detail = detail
        self.limits = limits


class ContractError(ValueError):
    pass


class RoundConflict(ValueError):
    pass


class ActuationBlocked(RuntimeError):
    """A configuration, identity, ownership or resource prerequisite failed."""


class IntentNotFound(LookupError):
    pass

from typing import Any

class TeardownBlocked(RuntimeError):
    pass

class EvidenceError(RuntimeError):
    """Base for boundaries that handle all evidence failures identically."""


class EvidenceUnavailable(EvidenceError):
    """A new observation may produce the required evidence."""


class LocalRuntimeCaptureChanged(EvidenceUnavailable):
    """Physical state changed during capture within the same commissioned scope."""


class EvidenceConflict(EvidenceError):
    """The request no longer matches the current owner, revision or state."""


class EvidenceIntegrityFault(EvidenceError):
    """An inconsistent record or configuration needs operator intervention."""


class _RecoveryDiagnostic:
    """Fixed local recovery diagnostics; no native error body or UE identity."""
    def __init__(self, reason, *, target_index, state, attempt, maximum):
        reasons={'attempt-limit-exhausted','resident-not-failed'}
        if (reason not in reasons or type(target_index) is not int or target_index < 0
                or type(attempt) is not int or attempt < 0 or type(maximum) is not int or maximum < 1
                or state not in {'registered','absent','pending','failed','unknown',None}):
            raise ValueError('Invalid local bootstrap recovery diagnostic')
        super().__init__('Resident replacement attempt limit reached' if reason=='attempt-limit-exhausted'
            else 'Resident is not confirmed failed')
        self.reason_code='bootstrap.resident_recovery_'+reason.replace('-','_')
        self.safe_diagnostic=dict(targetIndex=target_index,state=state,attempt=attempt,
            maxAttempts=maximum,nativeMutationPerformed=False)

class BootstrapRecoveryBlocked(_RecoveryDiagnostic, EvidenceConflict):
    """The resident state does not authorize a replacement."""


class BootstrapRecoveryExhausted(_RecoveryDiagnostic, EvidenceIntegrityFault):
    """The durable recovery allowance is exhausted."""


class RetainedNetworkUnavailable(EvidenceUnavailable):
    """The whole-city retained-network census could not be settled in time; owned release does not depend on it."""

class ResidentReleaseConflict(EvidenceConflict):
    """Exact owner/generation/allocation conflict; never a retryable read."""

class LocalKubernetesError(RuntimeError):
    pass

class ScenarioRuntimeError(LocalKubernetesError):
    def __init__(self, message: str, evidence: dict[str, Any]):
        super().__init__(message)
        self.evidence = evidence

class RoundRuntimeBlocked(RuntimeError):
    pass

class NativeWindowFailure(RoundRuntimeBlocked):
    """Durable, fixed-code diagnostics for one owned receiver window."""
    def __init__(self, phase, reason_code, diagnostic=None):
        super().__init__("Native receiver window failed")
        self.phase, self.reason_code = phase, reason_code
        self.diagnostic = diagnostic

class ReleaseProofBlocked(RoundRuntimeBlocked):
    """Only locally assigned fixed codes, never remote exception text."""
    def __init__(self, code, proof_age=None):
        super().__init__("Native release proof blocked: " + code)
        self.code, self.proof_age = code, proof_age


class AttachmentConflict(Exception):
    code = 'SCENARIO_ATTACHMENT_CONFLICT'

    def __init__(self, detail):
        super().__init__(detail)
        self.detail = detail


import re

class AgentLoopBlocked(RuntimeError):
    """A required identity, observation, action, or restoration was not proven."""


class SafeModelFailure(AgentLoopBlocked):
    """Fixed public diagnostic fields without provider text or prompts."""
    reasons = frozenset({'transport', 'timeout', 'incomplete', 'refusal', 'tool', 'schema', 'validation', 'cancelled'})
    stages = frozenset({'transport', 'response', 'tool', 'proposal_schema', 'validation'})

    def __init__(self, reason, stage, *, http_status=None, response_id=None,
                 field_path=None, schema_failure_reason=None):
        if reason not in self.reasons or stage not in self.stages:
            raise ValueError('Invalid safe model diagnostic')
        super().__init__('model.response_unavailable')
        self.safe_evidence = {'status': 'unavailable', 'reason': reason, 'stage': stage}
        if type(http_status) is int and 400 <= http_status <= 599:
            self.safe_evidence['http_status'] = http_status
        if isinstance(response_id, str) and re.fullmatch(r'[A-Za-z0-9_-]{1,128}', response_id):
            self.safe_evidence['response_id'] = response_id
        if isinstance(field_path, str) and re.fullmatch(r'root(?:\.(?:field|item)\[[0-9]+\])*', field_path):
            self.safe_evidence['field_path'] = field_path[:256]
        if schema_failure_reason in ('schema_union', 'type', 'enum', 'object_fields', 'array_size',
                                     'numeric_range', 'string_length'):
            self.safe_evidence['schema_failure_reason'] = schema_failure_reason


# Domain exception -> (HTTP status, error code, fixed public detail).
# The single table behind the exception handlers api.app registers: a known domain
# exception that no endpoint mapped itself answers with these, never a bare 500.
# Endpoints that map an exception on their own keep doing so (they never reach the
# handler) and must agree with this table. Subclasses use the nearest base listed.
EVIDENCE_RETRY_AFTER_SECONDS = 5
HTTP_STATUS = {
    RoundConflict: (409, 'ROUND_CONFLICT', 'The scenario round changed; reload and retry'),
    EvidenceUnavailable: (503, 'EVIDENCE_UNAVAILABLE', 'Required current evidence is temporarily unavailable'),
    EvidenceConflict: (409, 'EVIDENCE_CONFLICT', 'Evidence changed or conflicts with the request. Reload the current state.'),
    EvidenceIntegrityFault: (409, 'MANUAL_INTERVENTION_REQUIRED', 'Evidence is inconsistent. Operator intervention is required.'),
    ActuationBlocked: (409, 'ACTUATION_BLOCKED', 'A native precondition or readback requires reconciliation'),
    IntentNotFound: (404, 'INTENT_NOT_FOUND', 'Intent or operation not found'),
}


def evidence_response(error):
    return next(HTTP_STATUS[cls] for cls in type(error).__mro__ if cls in HTTP_STATUS)


class NativeEvidenceUnavailable(EvidenceUnavailable):
    """A native observation is temporarily unavailable; authority is unchanged."""
