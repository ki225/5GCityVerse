"""Explain unmet targets and counteroffer management goals within their agreed limits."""
import math
from copy import deepcopy

from backend.onprem.domain.intents.quality_targets import is_loss_target, is_rate_target, is_rtt_target, target_met


OFFERED_REASON = "throughput_exceeds_offered"
# Measured evidence, not a feasibility bound: it allows a counteroffer and never blocks a start.
MEASURED_REASON = "rtt_p95_measured_exceeded"
_UNITS = {"rtt": "ms", "loss": "ratio", "throughput": "bps"}
_PATH_REASONS = {"rtt": "rtt_exceeded", "loss": "loss_exceeded", "throughput": "rate_exceeded"}


def _metric(target):
    for metric, matches in (("rtt", is_rtt_target), ("loss", is_loss_target), ("throughput", is_rate_target)):
        if matches(target):
            return metric


def _goal_targets(goals):
    return {(t["demandId"], t["metric"]): t for t in (goals or {}).get("targets", [])}


def goal_demands(goals):
    return {key for key, _ in _goal_targets(goals)}


def conflicts(resolved, goals, paths):
    """Target-level conflicts from the offered traffic and the observed serving path."""
    found = {}

    def add(demand_id, metric, reason, required, available):
        found[demand_id, metric] = dict(demandId=demand_id, metric=metric, reason=reason,
                                        required=required, available=available, unit=_UNITS[metric])

    wanted = _goal_targets(goals)
    for demand in resolved["serviceDemands"]:
        key, traffic = demand["demandId"], demand["resolvedTraffic"]
        goal = wanted.get((key, "throughput"))
        offered = traffic and traffic["targetSendRateBps"]
        if goal and offered and goal["threshold"] > offered:
            add(key, "throughput", OFFERED_REASON, goal["threshold"], offered)
        # Local: ordinary service has no goal, but a catalog minimum above the send rate is just as impossible.
        for target in (demand["resolvedQualityProfile"] or {}).get("targets", []):
            if not goal and offered and is_rate_target(target) and not target_met(target, offered):
                add(key, "throughput", OFFERED_REASON, target["threshold"], offered)
        path = paths.get(key)
        if not path:
            continue
        targets = (demand["resolvedQualityProfile"] or {}).get("targets", [])
        p95 = path.get("measuredP95RttMs")
        failed = [r for r in path["reasons"] if r in _PATH_REASONS.values()]
        if p95 is not None and "rtt_exceeded" not in failed:
            for target in targets:
                if is_rtt_target(target) and not target_met(target, p95):
                    add(key, "rtt", MEASURED_REASON, target["threshold"], p95)
        if path["status"] != "negotiate":
            continue
        loss = path.get("echoLossRatio")
        # The nominal echo RTT only screens out targets; it is never offered as an attainable P95.
        available = {"rtt": p95, "loss": loss,
                     "throughput": offered and math.floor(offered * math.sqrt(1 - (loss or 0)))}
        for target in targets:
            metric = _metric(target)
            if metric is None:
                continue
            if not failed:
                add(key, metric, next(iter(path["reasons"]), "unavailable_path"), target["threshold"], None)
            elif metric == "rtt" and "rtt_exceeded" in failed and not target_met(target, path.get("selectedRttMs")):
                # A measurement that meets the target contradicts the model: offer nothing.
                add(key, metric, "rtt_exceeded", target["threshold"],
                    None if p95 is None or target_met(target, p95) else p95)
            elif metric != "rtt" and _PATH_REASONS[metric] in failed and not target_met(target, available[metric]):
                add(key, metric, _PATH_REASONS[metric], target["threshold"], available[metric])
    return list(found.values())


def relax(goals, found):
    """Goals relaxed to what the evidence supports, or None if any conflict exceeds the agreed bounds.

    Returns (goals, impact, utility); utility is the priority-weighted share of the requested targets kept.
    """
    changed = deepcopy(goals)
    targets = _goal_targets(changed)
    impact, ratios = [], {}
    for conflict in found:
        key = conflict["demandId"], conflict["metric"]
        target, value = targets.get(key), conflict["available"]
        limit = target and target.get("limit")
        if limit is None or value is None:
            return None
        if conflict["metric"] == "throughput":
            new = int(value)
            if new <= 0 or new < limit:
                return None
            ratios[key] = new / target["threshold"]
        else:
            if value > limit:
                return None
            scale = 1000 if conflict["metric"] == "rtt" else 1_000_000
            new = min(math.ceil(value * scale) / scale, limit)
            ratios[key] = target["threshold"] / new
        impact.append({"demandId": key[0], "metric": key[1], "from": target["threshold"], "to": new,
                       "limit": limit, "priority": target["priority"], "unit": conflict["unit"]})
        target["threshold"] = new
    if not impact:
        return None
    total = sum(t["priority"] for t in targets.values())
    utility = sum(t["priority"] * ratios.get(key, 1) for key, t in targets.items()) / total
    return changed, impact, utility
