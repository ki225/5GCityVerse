"""Candidate identifiers, thresholds and session QoS history shared by negotiation."""

from backend.onprem.core.decision_settings import (
    DEFAULT_SESSION_AMBR_KBPS, MIN_RTT_GAIN, POLICED_PERCENT,
)

HOLD_ID = "H"
OVERLOAD = 1.0


def session_of(demand):
    return (demand.get("ueId"), demand.get("pduSessionId"))


def may_have_run(decision):
    """Include actions with uncertain application status."""
    return (decision.get("choice") or {}).get("kind") not in (None, "hold") and decision.get("applied") is not False


def session_choices(history, demands, session, count=None):
    """List session QoS changes newest first."""
    ran = [d for d in history if may_have_run(d)]
    return [d["choice"] for d in reversed(ran[-count:] if count is not None else ran)
            if d["choice"].get("kind") == "update_qos" and d["choice"].get("demandId") in demands
            and session_of(demands[d["choice"]["demandId"]]) == session]


def current_ambr_kbps(history, demands, session):
    """Resolve the latest applied session AMBR."""
    latest = session_choices(history, demands, session)
    return latest[0].get("uplinkKbps", DEFAULT_SESSION_AMBR_KBPS) if latest else DEFAULT_SESSION_AMBR_KBPS
