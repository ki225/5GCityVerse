"""Shared, deterministic comparison of admissible changes. Scores are proxies, never measured gains.

Live rounds only record assess(). greedy, fast_path, reviewed_choice and the proactive forecast are offline baselines."""
from backend.onprem.agents.roles import DOMAIN_OF, PROPOSERS
from backend.onprem.domain.city.priority import rank
from backend.onprem.domain.intents.quality_targets import rate_direction
from .action_candidates import HOLD_ID, MIN_SLOT_DECISIONS, current_ambr_kbps, session_of
from .constraints import confirmed_met
from .negotiation import disruption
from .rule_decision import shortfall


def _reduction(current, projected):
    return max(0., 1 - projected / current) if current and projected is not None else 0.


def assess(demands, candidates, history, feasibility, *, proactive=False):
    """Weight relative deficits by priority. A sustained miss gets at most half a priority step."""
    gaps, weights, misses = {}, {}, {}
    by_ue, by_session = {}, {}
    previous = next((d.get("assessment", {}) for d in reversed(history) if d.get("assessment")), {})
    for key, d in demands.items():
        window = d.get("windowQos") or {}
        if not d.get("trafficStarted") or window.get("stale") or d.get("state") == "failed":
            continue
        deficit = {m["key"]: min(1., shortfall([m])) for m in window.get("metrics") or [] if m.get("key")}
        gaps[key] = deficit
        if any(deficit.values()):
            misses[key] = previous.get("misses", {}).get(key, 0) + 1
        weights[key] = rank(d.get("priority")) + min(5, max(0, misses.get(key, 0) - 1)) / 10
        by_ue.setdefault(d.get("ueId"), []).append(key)
        by_session.setdefault(session_of(d), []).append(key)

    can_forecast = proactive and not misses and all(map(confirmed_met, demands.values()))

    def need(key, *metrics):
        gaps_for_key = gaps.get(key, {})
        return weights.get(key, 0) * max((gaps_for_key.get(m, 0) for m in metrics or gaps_for_key), default=0.)

    def latency(key, facts):
        prediction = facts.get("modelRttMsWithApp", facts.get("modelRttMs"))
        return min(need(key, "rtt_p95"), weights.get(key, 0) * _reduction(facts.get("modelRttMsNow"), prediction))

    def evaluate(c):
        kind, params = c["kind"], c["params"]
        key = params.get("demandId")
        facts = c["expected"] if isinstance(c.get("expected"), dict) else {}
        gain = harm = forecast = 0.
        if kind == "update_qos":
            session = session_of(demands[key])
            shared = by_session.get(session, ())
            if params.get("restrict"):
                reduction = _reduction(facts.get("utilizationNow"), facts.get("utilizationIfRestricted"))
                gain = sum(min(need(k), weights.get(k, 0) * reduction) for k in params["protects"])
                harm = max((weights[k] for k in shared), default=0.) * _reduction(facts.get("offeredFloorKbps"), params["downlinkKbps"])
            elif facts.get("recovery"):
                gain = 1.
            elif ((facts.get("policedPercentNow") or 0) > 0
                  and params["downlinkKbps"] > current_ambr_kbps(history, demands, session)):
                gain = max((need(k, "rate", "loss") for k in shared), default=0.)
        elif kind in ("reattach_ue", "steer_session", "place_application"):
            # The first demand identifies a UE move, but a different flow may need it.
            moved = (key,) if kind == "place_application" else by_ue.get(c.get("ueId"), (key,))
            gain = max(latency(k, facts) for k in moved)
            if (facts.get("utilizationNow") or 0) > 1 or facts.get("purpose") == "relief" or facts.get("bottleneckNow") == "congested":
                relief = _reduction(facts.get("utilizationNow"), facts.get("utilizationIfMoved"))
                gain = max(gain, max(need(k) for k in moved) * relief)
            if facts.get("leavesDrainingSlot"):
                gain = max(gain, 1.)
            if can_forecast and kind == "reattach_ue":
                hotspots = feasibility["hotspots"]
                source = hotspots.get(facts.get("gnbNow"))
                if (source and params["gnb"] not in hotspots and facts.get("bottleneckIfMoved") == "not_congested"
                        and (not source.get("direction") or any(
                            rate_direction(demands[k].get("direction")) == source["direction"] and (demands[k].get("offeredBps") or 0) > 0
                            for k in moved))
                        and facts.get("modelRttMs") is not None and facts.get("modelRttMsNow") is not None
                        and facts["modelRttMs"] <= facts["modelRttMsNow"] and not c.get("controlPlaneRisk")):
                    forecast = min(source["predictedUtilization"] - 1,
                                   max(0, source["utilization"] - facts["utilizationIfMoved"]))
                    gain += forecast
        elif kind == "deploy_upf":
            # Discount a deployment which still needs a subsequent steer.
            for b in facts.get("beneficiaries", []):
                k = b["demandId"]
                gain += .5 * (need(k) if facts.get("purpose") == "relief" else latency(k, b))
        elif kind == "deploy_gnb":
            gain = .5 * max((need(k) for k, d in demands.items()
                             if d.get("actualGnbId") in facts["relievesOverloaded"]), default=0.)
        elif kind == "drain_upf":
            age = facts.get("decisionsSinceDeploy")
            if facts.get("sessions") == 0 and not facts.get("idleSessions") and (age is None or age >= MIN_SLOT_DECISIONS):
                gain = .2
        elif kind == "scale_nf" and facts.get("recovery"):
            gain = .2 if not misses else 0.
        elif kind in ("start_service_flows", "reestablish_sessions", "scale_nf"):
            gain = 1.  # The candidate builder already checks failed sessions or saturation.
        # Compare disruption, extra infrastructure and recent ineffective attempts in the same score units.
        cost = 0. if kind == "hold" else .02 * disruption(c)
        if kind in ("deploy_gnb", "deploy_upf", "scale_nf") and not facts.get("recovery"):
            cost += .05
        if c.get("controlPlaneRisk"):
            cost += 1.
        if any(d.get("choice") == dict(kind=kind, **params) and d.get("outcome") in ("mixed", "no-improvement")
               for d in history[-3:]):
            cost += 1.
        return dict(candidateId=c["id"], kind=kind, gain=round(gain, 5), harm=round(harm, 5),
                    cost=round(cost, 5), score=round(gain - harm - cost, 5), forecast=round(forecast, 5))

    ranking = sorted(map(evaluate, candidates), key=lambda r: (-r["score"], r["candidateId"] != HOLD_ID, r["cost"]))
    # Shadow choices only. Never dispatch an ablation or attach observed QoS to an untried option.
    domain_only = {agent: next(r["candidateId"] for r in ranking
                               if r["candidateId"] == HOLD_ID or DOMAIN_OF.get(r["kind"]) == agent)
                   for agent in PROPOSERS}
    return dict(feasibility=feasibility, misses=misses, ranking=ranking, domainOnly=domain_only)


def greedy(assessment):
    best = assessment["ranking"][0]
    reason = ("沒有正收益的可行方案，維持現狀。" if best["candidateId"] == HOLD_ID else
              f"選擇 {best['candidateId']} ({best['kind']})，預估收益 {best['gain']:g}、降級代價 {best['harm']:g}、操作成本 {best['cost']:g}。")
    if best["forecast"]:
        reason = "連續三輪負載上升，預估下一輪可能超載。" + reason
    return dict(candidateId=best["candidateId"], reason=reason)


def fast_path(assessment, by_id):
    """Only uncontested, reversible maintenance can bypass negotiation."""
    best = assessment["ranking"][0]
    if len(by_id) == 1:
        return True
    if best["score"] <= 0 or len({r["kind"] for r in assessment["ranking"] if r["score"] > 0}) > 1:
        return False
    c = by_id[best["candidateId"]]
    if best["kind"] == "drain_upf":
        return not assessment["misses"] and c["expected"].get("decisionsSinceDeploy") is not None
    if best["kind"] == "scale_nf":
        return bool(c["expected"].get("recovery"))
    # Policing alone does not establish that the cell has room for a higher AMBR.
    if best["kind"] != "update_qos" or not c["expected"].get("recovery"):
        return False
    return all(r["score"] <= 0 or by_id[r["candidateId"]]["ueId"] == c["ueId"] for r in assessment["ranking"])


def reviewed_choice(plan, record, assessment, by_id):
    """Only compare accepted alternatives for the same operation and beneficiary."""
    chosen = plan["candidateId"]
    if chosen == HOLD_ID:
        return plan
    scores = {r["candidateId"]: r for r in assessment["ranking"]}
    accepted = {r["candidateId"] for r in record["arbitration"]["ranking"]}
    selected = by_id[chosen]
    for row in assessment["ranking"]:
        cid = row["candidateId"]
        alternative = by_id[cid]
        if cid not in accepted or row["score"] <= scores[chosen]["score"]:
            continue
        if (alternative["kind"] == selected["kind"] and alternative.get("ueId") == selected.get("ueId")
                and alternative["params"].get("demandId") == selected["params"].get("demandId")
                and alternative["params"].get("protects") == selected["params"].get("protects")
                and selected.get("ueId") and row["harm"] <= scores[chosen]["harm"]):
            assessment.update(route="hybrid_fallback", originalCandidateId=chosen)
            return dict(candidateId=cid, reason=f"同一需求已通過審查的 {cid} 預估淨收益高於 {chosen}，且降級代價未增加。")
    return plan
