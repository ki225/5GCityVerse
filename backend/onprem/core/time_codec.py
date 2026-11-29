"""Product functions grouped by responsibility; composed by orchestration.composition.bootstrap."""
from __future__ import annotations
from backend.onprem.core.errors import NativeEvidenceUnavailable
import math
from dataclasses import dataclass
from datetime import datetime
from datetime import timezone
from typing import Any
import time


def timestamp(value: float | None = None) -> str:
    return datetime.fromtimestamp(time.time() if value is None else value, timezone.utc).isoformat()


def iso_datetime(value: str, *, normalize_z=True) -> datetime:
    """Decode a wire timestamp using the caller's original ISO spelling policy."""
    return datetime.fromisoformat(value.replace("Z", "+00:00") if normalize_z else value)


def seconds(value: Any, *, measurement=False) -> float | None:
    if measurement:
        if type(value) in (int, float):
            return float(value) if math.isfinite(value) else None
        try:
            return iso_datetime(value).timestamp() if isinstance(value, str) else None
        except (ValueError, OverflowError, OSError):
            return None
    if not isinstance(value, str):
        raise ValueError("observation timestamp must be ISO 8601")
    dt = iso_datetime(value)
    if dt.tzinfo is None:
        raise ValueError("observation timestamp must include timezone")
    return dt.timestamp()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def epoch_millis() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


# --- Freshness windows: the single canonical definition ----------------------
# Every evidence-freshness decision, validUntil and age ceiling reads these names.
# Changing a number here is a behavior change (P2); call sites carry no literals.
EVIDENCE_MAX_AGE_SECONDS = 15          # default evidence window length
EXTENDED_MAX_AGE_SECONDS = 35          # multi-window readiness / publication window
COMMISSION_MAX_AGE_SECONDS = 30        # commissioned default observation age
# One ceiling for every `min(<ceiling>, configured)` clamp and every "reject a
# configured age above the ceiling" check. P2 changes this single name.
MAX_AGE_CEILING_SECONDS = 15
# Ceiling of the typed observer contract (domain.intents.action_contracts), kept distinct.
CONTRACT_MAX_AGE_CEILING_SECONDS = 30
# Age the measurement of a first-round AI decision input may have when it is published: the
# native city census alone runs up to ~75s (20 UEs, queued behind a foreground scope), and the
# probes, metric capture and snapshot publish follow the receiver window it is judged from.
# Bounded; the binding that follows the publish clears validUntil, so it only gates that step.
DECISION_INPUT_MAX_AGE_SECONDS = 90
TEARDOWN_MAX_AGE_SECONDS = 10          # teardown / owned-release source age
# Accepted future clock skew (observed later than now) per source class.
FUTURE_SKEW_SECONDS = 1
UE_UPF_FUTURE_SKEW_SECONDS = 5         # UE/UPF probes are sampled on separate VMs
GUEST_FUTURE_SKEW_SECONDS = 10
TICK_SKEW_SECONDS = 0.000001           # float-rounding tolerance only


@dataclass(frozen=True)
class FreshnessWindow:
    """Accepted age range `now - observed`: [-future_skew, max_age] (or `< max_age`)."""
    max_age: float
    future_skew: float = FUTURE_SKEW_SECONDS
    upper_inclusive: bool = True

    def contains_age(self, age: float) -> bool:
        if age < -self.future_skew:
            return False
        return age <= self.max_age if self.upper_inclusive else age < self.max_age

    def valid_until(self, observed: float) -> float:
        return observed + self.max_age


EVIDENCE_WINDOW = FreshnessWindow(EVIDENCE_MAX_AGE_SECONDS, FUTURE_SKEW_SECONDS)
NO_SKEW_WINDOW = FreshnessWindow(EVIDENCE_MAX_AGE_SECONDS, 0)
UE_UPF_WINDOW = FreshnessWindow(EVIDENCE_MAX_AGE_SECONDS, UE_UPF_FUTURE_SKEW_SECONDS)
GUEST_WINDOW = FreshnessWindow(EVIDENCE_MAX_AGE_SECONDS, GUEST_FUTURE_SKEW_SECONDS)
OPEN_UPPER_WINDOW = FreshnessWindow(EVIDENCE_MAX_AGE_SECONDS, 0, upper_inclusive=False)
TICK_WINDOW = FreshnessWindow(EVIDENCE_MAX_AGE_SECONDS, TICK_SKEW_SECONDS)
EXTENDED_WINDOW = FreshnessWindow(EXTENDED_MAX_AGE_SECONDS, FUTURE_SKEW_SECONDS)
COMMISSION_WINDOW = FreshnessWindow(COMMISSION_MAX_AGE_SECONDS, FUTURE_SKEW_SECONDS)
COMMISSION_NO_SKEW_WINDOW = FreshnessWindow(COMMISSION_MAX_AGE_SECONDS, 0)
TICK_COMMISSION_WINDOW = FreshnessWindow(COMMISSION_MAX_AGE_SECONDS, TICK_SKEW_SECONDS)
TICK_TEARDOWN_WINDOW = FreshnessWindow(TEARDOWN_MAX_AGE_SECONDS, TICK_SKEW_SECONDS)
EXTENDED_OPEN_WINDOW = FreshnessWindow(EXTENDED_MAX_AGE_SECONDS, 0, upper_inclusive=False)
# Observed-not-in-the-future with an upper bound supplied by the record itself (validUntil).
# The clock of the observer may run slightly ahead of this process: same skew as EVIDENCE_WINDOW.
SKEWED_UNBOUNDED_WINDOW = FreshnessWindow(float('inf'), FUTURE_SKEW_SECONDS)
DECISION_INPUT_WINDOW = FreshnessWindow(DECISION_INPUT_MAX_AGE_SECONDS, FUTURE_SKEW_SECONDS)


def age_fresh(age: float, window: FreshnessWindow = EVIDENCE_WINDOW) -> bool:
    return window.contains_age(age)


def is_fresh(observed: float, now: float, window: FreshnessWindow = EVIDENCE_WINDOW) -> bool:
    return window.contains_age(now - observed)


def valid_until(observed: float, window: FreshnessWindow = EVIDENCE_WINDOW) -> float:
    return window.valid_until(observed)


def clamp_max_age(maximum_age):
    """Clamp a configured age to the ceiling (single place for every min(15, ...)).

    A value at or under the ceiling is returned as given (type preserved: 15.0 stays 15.0).
    """
    return maximum_age if maximum_age <= MAX_AGE_CEILING_SECONDS else MAX_AGE_CEILING_SECONDS


def utc(value):
    if (not isinstance(value, datetime) or value.tzinfo is None
            or value.utcoffset() != timezone.utc.utcoffset(None)):
        raise ValueError("UTC datetime required")
    return value

def instant(value):
    if isinstance(value, datetime):
        return utc(value)
    if isinstance(value, str):
        return utc(iso_datetime(value))
    raise ValueError("UTC timestamp required")


def fresh(observed_at, now, deadline_at=None):
    utc(observed_at)
    utc(now)
    if not age_fresh((now - observed_at).total_seconds(), NO_SKEW_WINDOW):
        raise NativeEvidenceUnavailable("native evidence is unavailable or stale")
    if deadline_at is not None and (now > utc(deadline_at) or observed_at > deadline_at):
        raise ValueError("original deadline expired")

def current_observation(observed_at, now, deadline_at):
    """Current closed-cut evidence has identity fences, not an elapsed-age TTL."""
    if utc(observed_at) > utc(now):
        raise NativeEvidenceUnavailable('native evidence is future-dated')
    if now > utc(deadline_at):
        raise ValueError('original deadline expired')
