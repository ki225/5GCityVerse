"""Validate measurements and native QER readback for observed service quality."""
from __future__ import annotations


from typing import Any
from backend.onprem.core.errors import LocalKubernetesError
from backend.onprem.core.time_codec import COMMISSION_WINDOW, seconds


def received(sample):
    return bool(sample and sample.get("receivedBytes", 0) > 0 and (
        sample.get("direction") != "bidirectional" or (sample.get("downlink") or {}).get("receivedBytes", 0) > 0))


def receiver_time(sample):
    interval = sample.get("receiverWindow") or sample.get("receiverInterval") or {}
    closed = seconds(interval.get("closedAt", sample.get("sampledAt", sample.get("observedAt"))), measurement=True)
    if sample.get("direction") != "bidirectional":
        return closed
    dl = sample.get("downlink") or {}
    if (dl.get("direction") != "dl" or not sample.get("nativeJobId")
            or dl.get("nativeJobId") != sample["nativeJobId"] + "-dl"
            or dl.get("jobStartedAt") != sample.get("jobStartedAt")):
        return None
    other = receiver_time(dl)
    if closed is not None and other is not None and abs(closed - other) <= 1:
        return min(closed, other)


def receiver_matches(row, sample):
    return not row.get("measurementError") and all(
        row.get(k) is None or row[k] == sample.get(field)
        for k, field in (("jobId", "nativeJobId"), ("jobStartedAt", "jobStartedAt"), ("direction", "direction"))
    ) and (sample.get("pduSessionId") is None or sample["pduSessionId"] == row.get("pduSessionId"))


def receiving_at(row, now):
    sample = row.get("receiverMeasurement") or {}
    closed = receiver_time(sample)
    if (row.get("receiverVerified") and not row.get("trafficStopped") and receiver_matches(row, sample)
            and closed is not None and COMMISSION_WINDOW.contains_age(now - closed)
            and received(sample)):
        return closed
    return None

def daily_observation_summary(observation: dict[str, Any]) -> dict[str, Any]:
    """Summarize the recorded state of the configured slices."""
    slices = observation.get("slices", {})
    observed_at = observation.get("observedAt")
    generation = observation.get("generation")
    bounded_slices = {}
    for name in ("embb", "urllc", "mmtc", "v2x"):
        value = slices.get(name)
        if not isinstance(value, dict):
            raise LocalKubernetesError("Daily native slice summary is incomplete")
        bounded_slices[name] = {
            "ueCount": value.get("ueCount", value.get("registered", 0)),
            "upfSessionCount": (value.get("upf") or {}).get("sessionCount", value.get("pduEstablished", 0)),
            "gnbSctpReciprocal": (value.get("gnb") or {}).get("sctpReciprocal"),
            "n6Observed": bool(value.get("n6")) if "n6" in value else value.get("n6Verified"),
            "available": value.get("available", True),
            "reason": value.get("reason"),
        }
    return {
        "snapshotId": observation["snapshotId"], "observedAt": observed_at,
        "generation": generation,
        "source": observation.get("source"), "availability": "available" if observation.get("available") else "unknown",
        "evidenceTrust": observation.get("evidenceTrust"),
        "criticalOperationEligible": False, "strongBinding": False,
        "ueCount": len(observation.get("ues", [])), "slices": bounded_slices,
    }
