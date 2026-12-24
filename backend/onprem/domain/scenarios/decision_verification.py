"""Evidence for a managed change. Unknown stays distinct from a negative result."""


def verification(decision):
    applied = decision.get("applied")
    accepted = True if decision.get("executionClaimedAt") or applied is True else False if applied is False else None
    measured = decision.get("measurementState") == "measured"
    return dict(accepted=accepted, applied=applied, dataPlaneEffective=decision.get("dataPlaneEffective") if measured else None,
                serviceFulfilled={"met": True, "not_met": False}.get(decision.get("fulfilment")) if measured else None)
