"""Rule baseline of the decision loop (decisionPolicy "rule"): the same candidates as the model, no model call.

For a UE with a demand that misses a target in its current window while its gNB is over capacity (utilization > 1.0),
pick the reattach_ue candidate with the lowest utilizationIfMoved (then the lowest model RTT). The candidates already
exclude destinations that would be overloaded, not lighter, or over the UE's RTT target. One action per round, the UE
with the largest shortfall first; no match means hold.

Core actions follow when no cell is overloaded, in this order: relief of an overloaded UPF (docs/upf-capacity-design-2026-12-06.md
4.3; only when a UE sharing the UPF misses a target): steer_session of the lowest-priority, smallest UE that leaves it (one that
ends the overload first), else deploy_upf of a slot that takes such a UE; then steer_session of a UE that misses its RTT target
to an already deployed UPF slot (at least 10% lower model RTT), deploy_upf of a slot for UEs that miss their RTT target (only
when no slot is deployed and accepting to steer to), drain_upf of a deployed slot that holds no session and was deployed
at least MIN_SLOT_DECISIONS decisions ago.
"""
from backend.onprem.domain.city.priority import rank
from backend.onprem.orchestration.managed_rounds.action_candidates import (HOLD_ID, MIN_RTT_GAIN, MIN_SLOT_DECISIONS,
                                                                           OVERLOAD, UPF_OVERLOAD, rtt_missed)

DECISION_POLICIES = ("ai", "rule", "hold", "negotiate", "greedy", "hybrid", "proactive")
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
    # Equal shortfalls: the UE of the higher priority is moved first (a tie-break only; the rule never restricts a session).
    priority = {}
    for d in demands.values():
        priority[d.get("ueId")] = max(priority.get(d.get("ueId"), 0), rank(d.get("priority")))
    moves = [c for c in candidates if c["kind"] == "reattach_ue" and gaps.get(c.get("ueId"), 0) > 0
             and (c["expected"].get("utilizationNow") or 0) > OVERLOAD]
    if moves:
        best = min(moves, key=lambda c: (-gaps[c["ueId"]], -priority.get(c["ueId"], 0), c["expected"]["utilizationIfMoved"],
                                         c["expected"].get("modelRttMs") if c["expected"].get("modelRttMs") is not None
                                         else float("inf"), c["params"]["gnb"]))
        e = best["expected"]
        reason = (f"規則:{best['ueId']} 未達標且所在 {e['gnbNow']} 使用率 {e['utilizationNow']:g} 超過 1.0;"
                  f"{best['params']['gnb']} 搬入後使用率 {e['utilizationIfMoved']:g}"
                  + (f"、模型 RTT {e['modelRttMs']:g} ms" if e.get("modelRttMs") is not None else "")
                  + f",改連該 gNB(候選 {best['id']})。")
        return dict(reason=reason, candidateId=best["id"]), "reattach"
    def has(c, purpose):
        # a candidate lists the purposes it serves; one from before purposes (or with no capacity) is a latency move
        return purpose in (c["expected"].get("purposes") or [c["expected"].get("purpose") or "latency"])

    def relief(c):
        return has(c, "relief") and any(gaps.get(u, 0) > 0 for u in c["expected"].get("sharingUes") or [])
    inf = float("inf")
    relief_steers = [c for c in candidates if c["kind"] == "steer_session" and relief(c)]
    if relief_steers:
        # the one that ends the overload first, then the lowest priority, the smallest load, the UE id
        best = min(relief_steers, key=lambda c: (0 if (c["expected"].get("utilizationAfterLeaving") if c["expected"].get(
            "utilizationAfterLeaving") is not None else inf) <= UPF_OVERLOAD else 1, priority.get(c["ueId"], 0),
                                                 c["expected"].get("ueLoadMbps") or 0.0, c["ueId"]))
        e = best["expected"]
        reason = (f"規則:{e['upfNow']} 使用率 {e['utilizationNow']:g} 過載,與它共用的 UE 未達標;"
                  f"把負載較小、優先級較低的 {best['ueId']}({e['ueLoadMbps']:g} Mbit/s)的 PDU session 導到 {e['upf']},"
                  f"搬入後 {e['utilizationIfMoved'] if e['utilizationIfMoved'] is not None else 0:g}、{e['upfNow']} 降到 "
                  f"{e['utilizationAfterLeaving'] if e['utilizationAfterLeaving'] is not None else 0:g}(候選 {best['id']})。")
        return dict(reason=reason, candidateId=best["id"]), "relief_steer"
    relief_deploys = [c for c in candidates if c["kind"] == "deploy_upf" and relief(c)]
    if relief_deploys:
        best = min(relief_deploys, key=lambda c: (-len(c["expected"]["beneficiaries"]),
                                                  -sum((b["modelRttMsNow"] or 0) - (b["modelRttMsWithApp"] or 0)
                                                       for b in c["expected"]["beneficiaries"]), c["params"]["slot"]))
        e = best["expected"]
        ues = ", ".join(sorted({b["ueId"] for b in e["beneficiaries"]}))
        reason = (f"規則:{e['overloadedUpf']} 使用率 {e['utilizationNow']:g} 過載,與它共用的 UE 未達標,且沒有已部署可用的 UPF 槽位;"
                  f"在 {e['site']} 啟用 {e['slot']},{ues} 可搬入且不超過 0.8(候選 {best['id']});之後的輪次再 steer_session。")
        return dict(reason=reason, candidateId=best["id"]), "relief_deploy"
    missed = {d.get("ueId") for d in demands.values() if d.get("trafficStarted") is not False and rtt_missed(d)}

    steers = [c for c in candidates if c["kind"] == "steer_session" and c.get("ueId") in missed and c["expected"].get("toSlot")
              and has(c, "latency")
              and c["expected"].get("modelRttMsNow") is not None
              and c["expected"]["modelRttMs"] <= c["expected"]["modelRttMsNow"] * (1 - MIN_RTT_GAIN)]
    if steers:
        best = min(steers, key=lambda c: (c["expected"]["modelRttMs"] / c["expected"]["modelRttMsNow"], c["ueId"]))
        e = best["expected"]
        reason = (f"規則:{best['ueId']} 的 RTT 未達標,已部署的 {e['upf']} 模型 RTT {e['modelRttMs']:g} ms,"
                  f"低於目前 {e['upfNow']} 的 {e['modelRttMsNow']:g} ms 至少 10%,把它的 PDU session 導過去(候選 {best['id']})。")
        return dict(reason=reason, candidateId=best["id"]), "steer"
    usable = any(c["kind"] == "steer_session" and c["expected"].get("toSlot") and has(c, "latency") for c in candidates)
    deploys = [] if usable else [c for c in candidates if c["kind"] == "deploy_upf" and c["expected"].get("beneficiaries")
                                 and has(c, "latency")]
    if deploys:
        best = min(deploys, key=lambda c: (-len(c["expected"]["beneficiaries"]),
                                           -sum(b["modelRttMsNow"] - b["modelRttMsWithApp"] for b in c["expected"]["beneficiaries"]),
                                           c["params"]["slot"]))
        e = best["expected"]
        ues = ", ".join(sorted({b["ueId"] for b in e["beneficiaries"]}))
        reason = (f"規則:{ues} 的 RTT 未達標,且沒有已部署可用的 UPF 槽位;在 {e['site']} 啟用 {e['slot']} 並把應用一併搬到該 site,可讓模型 RTT 低至少 10%"
                  f"(候選 {best['id']});之後的輪次再 steer_session。")
        return dict(reason=reason, candidateId=best["id"]), "deploy"
    drains = [c for c in candidates if c["kind"] == "drain_upf" and c["expected"].get("sessions") == 0
              and (c["expected"].get("decisionsSinceDeploy") is None
                   or c["expected"]["decisionsSinceDeploy"] >= MIN_SLOT_DECISIONS)]
    if drains:
        best = min(drains, key=lambda c: c["params"]["slot"])
        reason = f"規則:{best['params']['slot']} 上已沒有 session 且部署已滿 {MIN_SLOT_DECISIONS} 次決策,收回槽位(候選 {best['id']})。"
        return dict(reason=reason, candidateId=best["id"]), "drain"
    return dict(reason="規則:沒有「未達標且所在 gNB 使用率 > 1.0」並有可搬入的 reattach_ue 候選,也沒有可用的 UPF 動作,維持現狀。",
                candidateId=HOLD_ID), "no_match"
