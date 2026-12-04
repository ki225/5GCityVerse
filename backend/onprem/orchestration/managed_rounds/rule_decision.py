"""Rule baseline of the decision loop (decisionPolicy "rule"): same inputs and output shape as the model, no model call.

For a demand that misses a target in its current window while its gNB is over capacity (utilization > 1.0), pick the other
eligible gNB with the lowest utilizationIfMoved (and a model RTT within the demand's RTT target, when it has one) and
reattach the UE there. One action per round, the demand with the largest shortfall first; no match means hold.
"""

DECISION_POLICIES = ("ai", "rule", "hold")
DEFAULT_DECISION_POLICY = "ai"
OVERLOAD = 1.0


def normalize_policy(value):
    return value if value in DECISION_POLICIES else DEFAULT_DECISION_POLICY


def shortfall(metrics):
    """Largest relative miss over the missed targets of one window (0 when none is missed)."""
    worst = 0.0
    for m in metrics or []:
        if m.get("met") is not False or type(m.get("value")) not in (int, float) or not m.get("target"):
            continue
        gap = (m["target"] - m["value"]) / m["target"] if m.get("key") == "rate" else (m["value"] - m["target"]) / m["target"]
        worst = max(worst, gap)
    return worst


def rtt_target(metrics):
    return next((m["target"] for m in metrics or [] if m.get("key") == "rtt_p95" and m.get("target") is not None), None)


def _destination(options, current_util, limit):
    """(option, utilizationIfMoved) of the best other gNB, or None."""
    found = []
    for o in options:
        moved = o.get("utilizationIfMoved")
        if o.get("current") or not o.get("eligible") or moved is None or (current_util is not None and moved >= current_util):
            continue
        rtt = o.get("modelRttMs")
        if limit is not None and rtt is not None and rtt > limit:
            continue
        found.append((moved, rtt if rtt is not None else float("inf"), o["gnbId"], o))
    return min(found, key=lambda f: f[:3])[3] if found else None


def rule_decision(demands, access, gnb_load):
    """(plan, detail): plan = dict(reason, choice={kind: ...}) in the model's output shape; detail says why for the log."""
    ranked = []
    for demand_id, d in demands.items():
        qos = d.get("windowQos") or {}
        if d.get("trafficStarted") is False or qos.get("stale"):
            continue
        gap = shortfall(qos.get("metrics"))
        if gap > 0:
            ranked.append((-gap, demand_id))
    for _, demand_id in sorted(ranked):
        info = access.get(demand_id) or {}
        current = info.get("currentGnbId")
        options = info.get("options") or []
        util = next((o.get("utilization") for o in options if o.get("current")), None)
        if util is None:
            util = (gnb_load.get(current) or {}).get("utilization")
        if util is None or util <= OVERLOAD:
            continue
        target = _destination(options, util, rtt_target((demands[demand_id].get("windowQos") or {}).get("metrics")))
        if target is None:
            continue
        reason = (f"規則:{demand_id} 未達標且所在 {current} 使用率 {util:g} 超過 1.0;"
                  f"{target['gnbId']} 搬入後使用率 {target['utilizationIfMoved']:g}"
                  + (f"、模型 RTT {target['modelRttMs']:g} ms" if target.get("modelRttMs") is not None else "")
                  + ",改連該 gNB。")
        return dict(reason=reason, choice=dict(reattach_ue=dict(demandId=demand_id, gnb=target["gnbId"]))), "reattach"
    return dict(reason="規則:沒有「未達標且所在 gNB 使用率 > 1.0」並有較空且 RTT 合格的 gNB 可搬,維持現狀。",
                choice=dict(hold={})), "no_match"
