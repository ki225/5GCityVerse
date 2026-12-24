"""Project receiver fulfilment separately from the intent handling lifecycle (TS 28.312 sections 4.7 and 6.2)."""


def project(stage, verdict=None, *, contract=None, observed_at=None):
    """A completed operation, an incomplete set of demands, or no measurement cannot establish fulfilment."""
    readings = (verdict or {}).get("perUe", [])
    observed = {r["demandId"] for r in readings}
    expected = set((contract or {}).get("children", {}))
    overall = (verdict or {}).get("overall", "undecided")
    if not observed or (expected and expected != observed):
        overall = "undecided"
    if stage in ("completed", "failed", "released", "cancelled", "cleaning"):
        lifecycle = "TERMINATED"
    elif stage in ("suspended", "blocked"):
        lifecycle = "SUSPENDED"
    elif stage == "running":
        lifecycle = {"met": "FULFILLED", "not_met": "DEGRADED"}.get(overall, "FULFILLING")
    elif stage in ("starting", "needs_definition"):
        lifecycle = "EVALUATING"
    else:
        lifecycle = "RECEIVED"
    report = dict(fulfilmentStatus="FULFILLED" if lifecycle == "FULFILLED" else "NOT_FULFILLED",
                  measurementState=overall, scope="receiver_quality", observedAt=observed_at)
    if contract:
        report["intentId"] = contract["intentId"]
    return dict(intentLifecycleState=lifecycle, intentReport=report)
