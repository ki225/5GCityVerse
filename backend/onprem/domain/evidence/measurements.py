"""Validate measurements and native QER readback for observed service quality."""
from __future__ import annotations


from typing import Any
from backend.onprem.core.errors import LocalKubernetesError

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
