"""Shared evidence semantics used by independent immutable fact modules."""
from datetime import datetime
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Literal

from .definitions import Value

_CURRENT_CAPTURE = ContextVar('city-current-capture', default=None)


@contextmanager
def current_capture_scope(capture, *, run_identity):
    """Read qualification for one operation, never reconstructed from JSON."""
    from backend.onprem.runtime.sources.services import CurrentSessionCapture
    if type(capture) is not CurrentSessionCapture:
        raise TypeError('Live current session capture required')
    capture.assert_current(run_identity=run_identity)
    token = _CURRENT_CAPTURE.set((capture, run_identity))
    try:
        yield capture
    finally:
        _CURRENT_CAPTURE.reset(token)


class Evidence(Value, omit_defaults=True):
    source: str
    observed_at: datetime
    valid_until: datetime | None
    revision: str
    scope: str
    completeness: Literal["complete", "partial", "missing", "conflicting"]
    evidence_refs: tuple[str, ...]
    source_cut_digest: str | None = None

    def freshness(self, now: datetime) -> str:
        if self.valid_until is None:
            active = _CURRENT_CAPTURE.get()
            if active is not None:
                capture, run_identity = active
                if current_evidence_problem(self, capture=capture, run_identity=run_identity,
                        revision=self.revision, scope=self.scope, now=now) is None:
                    return 'fresh'
            return "current-capture-required"
        for stamp in (now, self.observed_at, self.valid_until):
            if stamp.tzinfo is None or stamp.utcoffset() is None:
                raise ValueError("evidence timestamps must have UTC offsets")
        if self.valid_until < self.observed_at or self.observed_at > now:
            return "conflicting"
        if self.completeness in ("missing", "conflicting"):
            return self.completeness
        if not self.source or not self.evidence_refs or not self.revision:
            return "missing"
        return "fresh" if now < self.valid_until else "stale"


def current_evidence_problem(evidence: Evidence, *, capture, run_identity, revision: str,
                             scope: str, now: datetime) -> str | None:
    """Only a live, source-closed capture can qualify the common wire DTO.

    The None field and serialized digest are diagnostics, not capabilities.
    Import locally to keep the data-only legacy contracts dependency-free.
    """
    from backend.onprem.runtime.sources.services import CurrentSessionCapture
    if type(capture) is not CurrentSessionCapture:
        return "current-capture-required"
    active = _CURRENT_CAPTURE.get()
    if active is not None and active[0] is capture and active[1] is run_identity:
        # Scope entry and terminal closure verify the full immutable cut.
        capture._assert_live(run_identity=run_identity)
    else:
        capture.assert_current(run_identity=run_identity)
    if (type(evidence) is not Evidence or evidence.valid_until is not None
            or not capture.contains_proof(evidence)
            or evidence.source_cut_digest != capture.source_cut_digest
            or evidence.revision != revision or evidence.scope != scope
            or not evidence.source or not evidence.evidence_refs
            or evidence.completeness != "complete"):
        return "current-cut-mismatch"
    if (evidence.observed_at.tzinfo is None or now.tzinfo is None
            or evidence.observed_at > now):
        return "conflicting"
    return None


def evidence_problem(evidence: Evidence, revision: str, scope: str, now: datetime,
                     allow_city: bool = False) -> str | None:
    status = evidence.freshness(now)
    if status != "fresh" or evidence.completeness != "complete":
        return status + "/" + evidence.completeness
    if evidence.revision != revision:
        return "revision-mismatch"
    if evidence.scope != scope and not (allow_city and evidence.scope == "city"):
        return "scope-mismatch"
    return None
