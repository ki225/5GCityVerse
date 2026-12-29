from backend.onprem.domain.scenarios.spatial import SLOT_DEMAND_CODE


def assess(demands, resolved, catalog, *, capacity_bps=None, capacity_required=True):
    if capacity_bps is not None and (type(capacity_bps) is not int or capacity_bps <= 0):
        raise ValueError("Capacity must be a positive integer")
    limits = catalog["limits"]
    hard, unknown, rates = [], [], {}
    if not demands:
        hard.append("empty_demands")
    if resolved["resolutionStatus"] != "ready":
        unknown.extend(reason for reason in resolved["reasonCodes"] if reason != "execution_pipeline_not_commissioned")
    for i, demand in enumerate(resolved["serviceDemands"]):
        traffic = demand["resolvedTraffic"]
        if not traffic:
            continue
        rates[i] = traffic["targetSendRateBps"] * (2 if traffic.get("direction") == "bidirectional" else 1)
    slots = limits.get("maxDemands")
    if slots is None:
        unknown.append("slot_limit_unknown")
    elif len(demands) > slots:
        hard.append(SLOT_DEMAND_CODE)
    if slots is not None and limits.get("slotSource") != "commissioned":
        unknown.append("slots_not_commissioned")
    if not catalog["actionAvailability"]["execute"] or "execution_pipeline_not_commissioned" in catalog["reasonCodes"]:
        unknown.append("execution_pipeline_not_commissioned")
    requested = sum(rates.values()) if len(rates) == len(demands) else None
    if capacity_bps is None and capacity_required:
        unknown.append("capacity_unknown")
    if requested is not None and capacity_bps is not None and requested > capacity_bps:
        hard.append("capacity_exceeded")
    return {"status": "infeasible" if hard else "unknown" if unknown else "feasible",
            "reasons": list(dict.fromkeys(hard + unknown))}
