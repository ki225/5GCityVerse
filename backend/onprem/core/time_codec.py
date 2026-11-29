from __future__ import annotations
import math
from dataclasses import dataclass
from datetime import datetime
from datetime import timezone
from typing import Any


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


def epoch_millis() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


# --- Freshness windows: the single canonical definition ----------------------
# Every evidence-freshness decision, validUntil and age ceiling reads these names.
# Changing a number here is a behavior change (P2); call sites carry no literals.
COMMISSION_MAX_AGE_SECONDS = 30        # commissioned default observation age
# One ceiling for every `min(<ceiling>, configured)` clamp and every "reject a
# configured age above the ceiling" check. P2 changes this single name.
# Ceiling of the typed observer contract (domain.intents.action_contracts), kept distinct.
# Age the measurement of a first-round AI decision input may have when it is published: the
# native city census alone runs up to ~75s (20 UEs, queued behind a foreground scope), and the
# probes, metric capture and snapshot publish follow the receiver window it is judged from.
# Bounded; the binding that follows the publish clears validUntil, so it only gates that step.
# Accepted future clock skew (observed later than now) per source class.
FUTURE_SKEW_SECONDS = 1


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


COMMISSION_WINDOW = FreshnessWindow(COMMISSION_MAX_AGE_SECONDS, FUTURE_SKEW_SECONDS)
# Observed-not-in-the-future with an upper bound supplied by the record itself (validUntil).
# The clock of the observer may run slightly ahead of this process: same skew as EVIDENCE_WINDOW.


def utc(value):
    if (not isinstance(value, datetime) or value.tzinfo is None
            or value.utcoffset() != timezone.utc.utcoffset(None)):
        raise ValueError("UTC datetime required")
    return value
