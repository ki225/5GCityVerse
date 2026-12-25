import math
from copy import deepcopy

from backend.onprem.domain.scenarios.spatial import SLOT_DEMAND_CODE


def _reduce(rates, floors, need, proportional, weights):
    new = dict(rates)
    headroom = {i: rates[i] - floors[i] for i in floors}
    if proportional:
        total = sum(headroom.values())
        for i in floors:
            step = weights[i] * 1000
            new[i] = min(rates[i], math.ceil((rates[i] - need * headroom[i] / total) / step) * step)
    remaining = need - sum(rates.values()) + sum(new.values())
    for i in sorted(floors, key=headroom.get, reverse=True):
        cut = min(remaining, new[i] - floors[i])
        if cut > 0:
            step = weights[i] * 1000
            next_rate = (new[i] - cut) // step * step
            remaining -= new[i] - next_rate
            new[i] = next_rate
    return new


def _alternative(demands, rates, new, reason, weights):
    changed = deepcopy(demands)
    for i, demand in enumerate(changed):
        if new[i] != rates[i]:
            demand["traffic"]["loadParameters"]["targetSendRateBps"] = new[i] // weights[i]
    return {"serviceDemands": changed, "totalBps": sum(new.values()),
            "costBps": sum(rates.values()) - sum(new.values()),
            "utility": sum(new[i] / rates[i] for i in rates) / len(rates), "reason": reason}


def assess(demands, resolved, catalog, negotiable_ids, *, capacity_bps=None, budget_bps=None, capacity_required=True):
    if any(type(x) is not int or x <= 0 for x in (capacity_bps, budget_bps) if x is not None):
        raise ValueError("Capacity and budget must be positive integers")
    bound = min((x for x in (capacity_bps, budget_bps) if x is not None), default=None)
    limits = catalog["limits"]
    hard, unknown, rates, floors, weights = [], [], {}, {}, {}
    if not demands:
        hard.append("empty_demands")
    if resolved["resolutionStatus"] != "ready":
        unknown.extend(reason for reason in resolved["reasonCodes"] if reason != "execution_pipeline_not_commissioned")
    for i, demand in enumerate(resolved["serviceDemands"]):
        traffic = demand["resolvedTraffic"]
        if not traffic:
            continue
        weights[i] = 2 if traffic.get("direction") == "bidirectional" else 1
        rates[i] = traffic["targetSendRateBps"] * weights[i]
        if traffic["supportsTargetSendRate"] and demand["demandId"] in negotiable_ids:
            floor = math.ceil(traffic["minBps"] / 1000) * 1000 * weights[i]
            if rates[i] > floor:
                floors[i] = floor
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
    shortfall, alternatives = None, []
    if requested is not None and bound is not None:
        shortfall = max(0, requested - bound)
    if shortfall:
        definitive = not hard
        hard.append("capacity_exceeded" if bound == capacity_bps else "budget_exceeded")
        if definitive:
            if sum(rates[i] - floors[i] for i in floors) >= shortfall:
                for proportional, reason in ((False, "fewest_changes"), (True, "proportional_concession")):
                    new = _reduce(rates, floors, shortfall, proportional, weights)
                    option = _alternative(demands, rates, new, reason, weights)
                    if option["totalBps"] <= bound and all(
                            option["serviceDemands"] != other["serviceDemands"] for other in alternatives):
                        alternatives.append(option)
            if not alternatives:
                hard.append("negotiable_headroom_insufficient")
    return {"status": "infeasible" if hard else "unknown" if unknown else "feasible",
            "reasons": list(dict.fromkeys(hard + unknown)), "requestedBps": requested,
            "capacityBps": capacity_bps, "budgetBps": budget_bps, "shortfallBps": shortfall, "demandCount": len(demands),
            "slotLimit": slots, "alternatives": alternatives}
