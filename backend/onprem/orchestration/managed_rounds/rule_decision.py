"""Select an offline baseline action."""
from backend.onprem.core.decision_settings import UPF_TARGET_MAX
from backend.onprem.domain.city.priority import rank
from backend.onprem.orchestration.managed_rounds.action_candidates import (HOLD_ID, MIN_RTT_GAIN, MIN_SLOT_DECISIONS,
                                                                           OVERLOAD, UPF_OVERLOAD, rtt_missed, running)


def shortfall(metrics):
    worst = 0.0
    for m in metrics or []:
        if m.get("met") is not False or type(m.get("value")) not in (int, float) or not m.get("target"):
            continue
        gap = (m["target"] - m["value"]) / m["target"] if m.get("key") == "rate" else (m["value"] - m["target"]) / m["target"]
        worst = max(worst, gap)
    return worst


def rule_decision(demands, candidates, gnb_load):
    gaps, priority, missed = {}, {}, set()
    for d in demands.values():
        if not running(d):
            continue
        ue = d.get("ueId")
        priority[ue] = max(priority.get(ue, 0), rank(d.get("priority")))
        qos = d.get("windowQos") or {}
        if qos.get("stale"):
            continue
        gaps[ue] = max(gaps.get(ue, 0.0), shortfall(qos.get("metrics")))
        if rtt_missed(d):
            missed.add(ue)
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
        return purpose in (c["expected"].get("purposes") or [c["expected"].get("purpose") or "latency"])

    def relief(c):
        return has(c, "relief") and any(gaps.get(u, 0) > 0 for u in c["expected"].get("sharingUes") or [])
    inf = float("inf")
    relief_steers = [c for c in candidates if c["kind"] == "steer_session" and relief(c)]
    if relief_steers:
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
                  f"在 {e['site']} 啟用 {e['slot']},{ues} 可搬入且不超過 {UPF_TARGET_MAX:g}(候選 {best['id']});之後的輪次再 steer_session。")
        return dict(reason=reason, candidateId=best["id"]), "relief_deploy"

    steers = [c for c in candidates if c["kind"] == "steer_session" and c.get("ueId") in missed and c["expected"].get("toSlot")
              and has(c, "latency")
              and c["expected"].get("modelRttMsNow") is not None
              and c["expected"]["modelRttMs"] <= c["expected"]["modelRttMsNow"] * (1 - MIN_RTT_GAIN)]
    if steers:
        best = min(steers, key=lambda c: (c["expected"]["modelRttMs"] / c["expected"]["modelRttMsNow"], c["ueId"]))
        e = best["expected"]
        reason = (f"規則:{best['ueId']} 的 RTT 未達標,已部署的 {e['upf']} 模型 RTT {e['modelRttMs']:g} ms,"
                  f"低於目前 {e['upfNow']} 的 {e['modelRttMsNow']:g} ms 至少 {MIN_RTT_GAIN * 100:g}%,把它的 PDU session 導過去(候選 {best['id']})。")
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
        reason = (f"規則:{ues} 的 RTT 未達標,且沒有已部署可用的 UPF 槽位;在 {e['site']} 啟用 {e['slot']} 並把應用一併搬到該 site,可讓模型 RTT 低至少 {MIN_RTT_GAIN * 100:g}%"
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
