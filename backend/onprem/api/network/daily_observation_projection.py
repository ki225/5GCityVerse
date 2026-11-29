"""Public aggregate view of a completed native daily observation."""

from __future__ import annotations

from typing import Any

from backend.onprem.domain.evidence.measurements import daily_observation_summary


def public_daily_observation(observation: dict[str, Any], *, now: float) -> dict[str, Any]:
    """Expose aggregate evidence without subscriber identities."""
    result = {key: observation.get(key) for key in (
        "schemaVersion", "snapshotId", "available", "reason", "observedAt", "generation", "source", "evidenceTrust",
        "criticalOperationEligible", "strongBinding", "independentNgapProvenance", "mutationsPerformed",
        "diagnostic",
    )}
    result["ueCount"] = len(observation.get("ues", []))
    result["ues"] = []
    result["detailsRedacted"] = True
    if observation.get("available") is True:
        # This view reports evidence availability; it does not authorize AI work.
        result["slices"] = daily_observation_summary(observation, now=now, require_fresh=False)["slices"]
    else:
        result["slices"] = {}
    return result
