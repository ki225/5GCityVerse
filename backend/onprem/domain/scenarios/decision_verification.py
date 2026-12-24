"""Evidence for a managed change. Unknown stays distinct from a negative result."""

from backend.onprem.domain.intents.quality_targets import rate_direction


def receiver_matches(row, demand):
    """Bind receiver evidence to the active service, including a restart of the same traffic job."""
    if demand.get("ueId") and row.get("ueId") != demand["ueId"]:
        return False
    if demand.get("serviceId") and row.get("serviceId") is not None and row["serviceId"] != demand["serviceId"]:
        return False
    direction = rate_direction(demand.get("direction"))
    if direction and rate_direction(row.get("direction")) != direction:
        return False
    jobs = demand.get("trafficRunIds")
    if jobs and row.get("nativeJobId") not in jobs:
        return False
    return demand.get("jobStartedAt") is None or row.get("jobStartedAt") == demand["jobStartedAt"]


def data_plane_effect(decision, comparisons):
    """Verify traffic after a confirmed path change. A cap needs a visible rate change in the intended direction."""
    choice = decision.get("choice") or {}
    kind = choice.get("kind")
    if decision.get("applied") is not True or kind not in (
            "reattach_ue", "steer_session", "place_application", "reestablish_sessions", "start_service_flows", "update_qos"):
        return None
    metrics = comparisons.get(choice.get("demandId"), {}).get("metrics", ())
    rate = next((m for m in metrics if m["metric"] == "app_received_bps"), None)
    if not rate or rate["after"] is None:
        return None
    if kind != "update_qos":
        return rate["after"] > 0
    receipt = decision.get("readback") or {}
    key = (rate.get("direction") or "").lower()
    before = (receipt.get("beforeAmbrKbps") or {}).get(key)
    after = (receipt.get("afterAmbrKbps") or {}).get(key)
    if not before or not after or before == after or not rate["significant"]:
        return None
    return (after - before) * (rate["after"] - rate["before"]) > 0


def peer_regressions(decision):
    """A protected service may itself be included among the selected demands (e.g. an AMBR restriction)."""
    direct = (decision.get("choice") or {}).get("demandId")
    rows = {**decision.get("comparisons", {}), **decision.get("peerComparisons", {})}
    return [dict(demandId=key, ueId=row["ue"], metric=m["metric"], targetId=m.get("targetId"),
                 before=m["before"], after=m["after"], threshold=m["target"])
            for key, row in rows.items() if key != direct
            for m in row["metrics"] if m["metBefore"] is True and m["metAfter"] is False]


def verification(decision):
    applied = decision.get("applied")
    accepted = True if decision.get("executionClaimedAt") or applied is True else False if applied is False else None
    measured = decision.get("measurementState") == "measured"
    return dict(accepted=accepted, applied=applied, dataPlaneEffective=decision.get("dataPlaneEffective") if measured else None,
                serviceFulfilled={"met": True, "not_met": False}.get(decision.get("fulfilment")) if measured else None)
