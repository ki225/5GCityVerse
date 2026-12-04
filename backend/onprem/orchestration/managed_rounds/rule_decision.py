"""Rule baseline of the decision loop (decisionPolicy "rule"): the same candidates as the model, no model call.

For a UE with a demand that misses a target in its current window while its gNB is over capacity (utilization > 1.0),
pick the reattach_ue candidate with the lowest utilizationIfMoved (then the lowest model RTT). The candidates already
exclude destinations that would be overloaded, not lighter, or over the UE's RTT target. One action per round, the UE
with the largest shortfall first; no match means hold.
"""
from backend.onprem.orchestration.managed_rounds.action_candidates import HOLD_ID, OVERLOAD

DECISION_POLICIES = ("ai", "rule", "hold", "negotiate")
DEFAULT_DECISION_POLICY = "ai"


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


def rule_decision(demands, candidates, gnb_load):
    """(plan, detail): plan = dict(reason, candidateId) like the model's answer; detail says why for the log."""
    gaps = {}
    for d in demands.values():
        qos = d.get("windowQos") or {}
        if d.get("trafficStarted") is False or qos.get("stale"):
            continue
        gaps[d.get("ueId")] = max(gaps.get(d.get("ueId"), 0.0), shortfall(qos.get("metrics")))
    moves = [c for c in candidates if c["kind"] == "reattach_ue" and gaps.get(c.get("ueId"), 0) > 0
             and (c["expected"].get("utilizationNow") or 0) > OVERLOAD]
    if moves:
        best = min(moves, key=lambda c: (-gaps[c["ueId"]], c["expected"]["utilizationIfMoved"],
                                         c["expected"].get("modelRttMs") if c["expected"].get("modelRttMs") is not None
                                         else float("inf"), c["params"]["gnb"]))
        e = best["expected"]
        reason = (f"規則:{best['ueId']} 未達標且所在 {e['gnbNow']} 使用率 {e['utilizationNow']:g} 超過 1.0;"
                  f"{best['params']['gnb']} 搬入後使用率 {e['utilizationIfMoved']:g}"
                  + (f"、模型 RTT {e['modelRttMs']:g} ms" if e.get("modelRttMs") is not None else "")
                  + f",改連該 gNB(候選 {best['id']})。")
        return dict(reason=reason, candidateId=best["id"]), "reattach"
    return dict(reason="規則:沒有「未達標且所在 gNB 使用率 > 1.0」並有可搬入的 reattach_ue 候選,維持現狀。",
                candidateId=HOLD_ID), "no_match"
