"""Public aggregate view of a completed daily observation."""

from __future__ import annotations

from typing import Any


def public_daily_observation(observation: dict[str, Any]) -> dict[str, Any]:
    """Expose aggregate evidence without subscriber identities."""
    result = {key: observation.get(key) for key in (
        "schemaVersion", "snapshotId", "available", "reason", "observedAt", "generation", "source", "evidenceTrust",
        "criticalOperationEligible", "strongBinding", "independentNgapProvenance", "mutationsPerformed",
        "diagnostic", "pduSessionCount",
    )}
    result["ueCount"] = len(observation.get("ues", []))
    result["ues"] = []
    result["detailsRedacted"] = True
    return result
