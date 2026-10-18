"""Shared runtime errors without importing any deployment implementation."""
from typing import Any

class EvidenceUnavailable(RuntimeError):
    pass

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

