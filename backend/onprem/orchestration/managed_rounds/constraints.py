"""Directional rate bounds and reversible session caps for one managed decision. No I/O."""
from math import ceil, isfinite
import time

from backend.onprem.core.decision_settings import ITERATION_DEFAULTS
from backend.onprem.domain.scenarios.round_verdict import CONFIRM_EVALUATIONS
from backend.onprem.domain.intents.quality_targets import is_rate_target, rate_direction
from backend.onprem.orchestration.managed_rounds.action_candidates import (
    MIN_RESTRICT_KBPS, MIN_SLOT_DECISIONS, OVERLOAD, QOS_RESTRICT_COOLDOWN, RESTRICT_FRACTIONS, gnb_of, may_have_run, restrict_verdict,
    running, session_of, unmet,
)
from backend.onprem.runtime.observability.link_verdict import NOT_CONGESTED


def _number(value):
    return type(value) in (int, float) and isfinite(value) and value >= 0


def _rates(demands, loads):
    """Necessary rate bounds only. A cap is not a throughput guarantee or an RTT/loss prediction."""
    cells, targets, unknown, impossible = {}, {}, [], []
    for key, d in demands.items():
        if not running(d):
            continue
        direction = rate_direction(d.get("direction"))
        target = max((t["threshold"] for t in d.get("qualityTargets") or []
                      if is_rate_target(t) and t["direction"] == direction and _number(t.get("threshold"))), default=None)
        gnb, offered = gnb_of(d), d.get("offeredBps")
        capacity = (loads.get(gnb) or {}).get("capacityMbps")
        if target is None:
            unknown.append(key)
            continue
        targets[key] = direction, target
        if _number(offered) and target > offered:
            impossible.append(key)
        if not gnb or not _number(capacity) or not capacity:
            unknown.append(key)
            continue
        cell = cells.setdefault(gnb, {})
        row = cell.setdefault(direction, dict(capacityBps=round(capacity * 1e6), requiredBps=0,
                                              sourceGapBps=0, demandIds=[]))
        row["demandIds"].append(key)
        row["requiredBps"] += target
        # Missing sender data cannot erase a target from the shared cell or session floor.
        if not _number(offered):
            unknown.append(key)
            row["sourceGapBps"] = None
        elif row["sourceGapBps"] is not None:
            row["sourceGapBps"] += max(0, target - offered)
    crowded, gap = [], 0
    for cell in cells.values():
        for row in cell.values():
            row["capacityGapBps"] = max(0, row["requiredBps"] - row["capacityBps"])
            if row["capacityGapBps"]:
                crowded.extend(row["demandIds"])
            # The same missing bit can be limited by both the sender and the cell.
            if row["sourceGapBps"] is not None:
                gap += max(row["sourceGapBps"], row["capacityGapBps"])
    status = ("INFEASIBLE" if impossible else "RECONFIGURATION_REQUIRED" if crowded else
              "UNKNOWN" if unknown or not cells else "FEASIBLE")
    return dict(status=status, cells=cells, affectedDemandIds=sorted(set(crowded + impossible + unknown)),
                unknownDemandIds=unknown, sourceLimitedDemandIds=impossible,
                gapBps=None if unknown or not cells else gap), targets


def _hotspots(loads, history):
    """One decision ahead, extrapolating the smaller of two consecutive increases on the same capacity."""
    result = {}
    for gnb, load in loads.items():
        rows = [(d.get("gnbLoad") or {}).get(gnb) or {} for d in history[-2:]] + [load]
        capacity = load.get("capacityMbps")
        if (len(rows) < 3 or not _number(capacity) or not capacity or load.get("overCapacity")
                or any(r.get("capacityMbps") != capacity for r in rows)):
            continue
        for field, prefix in (("utilization", "offered"), ("measuredUtilization", "measured")):
            a, b, c = (r.get(field) for r in rows)
            if all(map(_number, (a, b, c))) and a < b < c <= OVERLOAD:
                # gnb_loads reports max(UL, DL). A switch of the dominant direction breaks that trend.
                rates = ((r.get(prefix + "UplinkBps") or 0, r.get(prefix + "DownlinkBps") or 0) for r in rows)
                directions = {"UL" if ul > dl else "DL" for ul, dl in rates if ul != dl}
                if len(directions) > 1:
                    continue
                predicted = round(c + min(b - a, c - b), 3)
                if predicted > OVERLOAD:
                    result[gnb] = dict(source=field, utilization=c, predictedUtilization=predicted,
                                       direction=next(iter(directions), None))
                    break
    return result


def recovery_clear(load):
    """Check full offered load, since measured downlink traffic still reflects the cap."""
    capacity = load.get("capacityMbps")
    return (restrict_verdict(load) == NOT_CONGESTED and _number(load.get("utilization"))
            and load["utilization"] <= OVERLOAD and not load.get("overCapacity")
            and _number(capacity) and capacity > 0)


def _restrictions(demands, loads, history, hotspots):
    active, uncertain = {}, set()
    for age, decision in enumerate(reversed(history)):
        choice = decision.get("choice") or {}
        if choice.get("kind") != "update_qos" or not may_have_run(decision):
            continue
        d = demands.get(choice.get("demandId"))
        if d is None or session_of(d) in active:
            continue
        if not choice.get("restrict") and decision.get("applied") is not True:
            uncertain.add(session_of(d))
            continue
        active[session_of(d)] = (age, decision, d)
    result = {}
    for session, (age, decision, d) in active.items():
        choice = decision["choice"]
        if not choice.get("restrict"):
            continue
        gnb, protected = d.get("actualGnbId"), choice.get("protects") or []
        readback = decision.get("readback") or {}
        rates = readback.get("afterAmbrKbps") or {}
        previous = (history[-1].get("gnbLoad") or {}).get(gnb) or {}
        load = loads.get(gnb) or {}
        reason = None
        if (session in uncertain or decision.get("applied") is not True or readback.get("pduSessionId") != session[1]
                or not rates.get("ul") or rates["ul"] != choice.get("uplinkKbps")
                or not rates.get("dl") or rates["dl"] != choice.get("downlinkKbps")):
            reason = "no confirmed restriction readback for this session"
        elif not protected or not all(confirmed_met(demands.get(k) or {}) for k in protected):
            reason = "protected demands have not confirmed recovery"
        elif previous.get("capacityMbps") != load.get("capacityMbps") or (
                "demandIds" in previous and choice["demandId"] not in (previous["demandIds"] or [])):
            reason = "cell capacity or serving cell changed since the previous observation"
        elif any(not _number(m.get("offeredBps")) for m in demands.values() if running(m) and gnb_of(m) == gnb):
            reason = "uncapped cell load is unknown"
        elif not age or not gnb or gnb in hotspots or not recovery_clear(previous) or not recovery_clear(load):
            reason = "need two clear downlink observations and room for the uncapped load"
        result[session] = dict(ueId=session[0], pduSessionId=session[1], demandId=choice["demandId"], gnbId=gnb,
                               protects=protected, appliedAt=decision.get("appliedAt"), decisionsSinceRestriction=age,
                               capKbps=choice.get("downlinkKbps"), recoveryBlocked=reason, recoveryCandidateId=None,
                               escalationRequired=age >= QOS_RESTRICT_COOLDOWN and any(
                                   unmet(m) for m in demands.values() if session_of(m) == session))
    return result


def confirmed_met(d):
    verdict = d.get("roundVerdict") or {}
    return (running(d) and verdict.get("state") == "met" and not verdict.get("pending")
            and not (d.get("windowQos") or {}).get("stale"))


def _reversal(candidate, demands, history):
    """Suppress a return to a recently vacated location without evidence of a new problem."""
    kind, params = candidate["kind"], candidate["params"]
    if kind == "drain_upf":
        age = candidate["expected"].get("decisionsSinceDeploy")
        return age is not None and age < MIN_SLOT_DECISIONS
    if kind not in ("reattach_ue", "steer_session", "place_application"):
        return False
    facts = candidate["expected"]
    if facts.get("leavesDrainingSlot") or facts.get("purpose") == "relief":
        return False
    ue = candidate.get("ueId")
    if any(d.get("ueId") == ue and unmet(d) for d in demands.values()):
        return False
    for decision in reversed(history[-MIN_SLOT_DECISIONS:]):
        if not decision.get("applied"):
            continue
        receipt = decision.get("readback") or {}
        if not ue or receipt.get("ueId") != ue:
            continue
        before = receipt.get("before") or {}
        if kind == "reattach_ue" and before.get("actualGnbId") == params["gnb"]:
            return True
        if kind == "steer_session" and (receipt.get("upf") or {}).get("before") == params["upf"]:
            return True
        if kind == "place_application":
            key = params.get("demandId")
            app = (receipt.get("applications") or {}).get(key)
            if app is not None:
                if app.get("before") == params["site"] and app.get("after") != params["site"]:
                    return True
            elif receipt.get("demandId") == key and before.get("applicationSite") == params["site"]:
                return True
    return False


def _resource(kind, params, demands):
    if kind in ("deploy_upf", "drain_upf"):
        return "slot", params.get("slot")
    if kind == "scale_nf":
        return "deployment", params.get("deployment")
    demand = demands.get(params.get("demandId"), {})
    if kind in ("reattach_ue", "steer_session", "place_application"):
        return "path", demand.get("ueId")
    if kind == "update_qos":
        return "session", session_of(demand)


def _recent_changes(history, demands):
    changes = {}
    for decision in history:
        at, choice = decision.get("appliedAt"), decision.get("choice") or {}
        if decision.get("applied") is not True or not _number(at):
            continue
        resource = _resource(choice.get("kind"), choice, demands)
        if resource:
            changes[resource] = at
    return changes


def _switch_guard(candidate, demands, changes, now, interval=ITERATION_DEFAULTS["intervalSeconds"]):
    params = candidate["params"]
    resource = _resource(candidate["kind"], params, demands)
    if resource not in changes or (candidate["kind"] == "steer_session" and candidate["expected"].get("leavesDrainingSlot")):
        return None
    if now - changes[resource] < interval * CONFIRM_EVALUATIONS:
        return "resource_cooldown"
    if resource[0] in ("path", "session"):
        ue = demands.get(params.get("demandId"), {}).get("ueId")
        relevant = [d for key, d in demands.items() if running(d)
                    and (d.get("ueId") == ue or key in (params.get("protects") or ()))]
        if any((d.get("roundVerdict") or {}).get("pending") or
               (d.get("roundVerdict") or {}).get("state") not in ("met", "not_met") for d in relevant):
            return "awaiting_stable_verdict"


def switch_rejection(candidate, demands, history, verdict, *, interval=ITERATION_DEFAULTS["intervalSeconds"]):
    current = {k: dict(d, roundVerdict=verdict.get(k)) for k, d in demands.items()}
    return _switch_guard(candidate, current, _recent_changes(history, current), time.time(), interval)


def constrain(demands, gnb_load, history, pool, *, interval=ITERATION_DEFAULTS["intervalSeconds"]):
    """Keep candidate IDs and executable parameters intact, including H and the existing catalog gates."""
    history = history or ()
    if history and history[-1].get("phase") == "deciding":
        history = history[:-1]
    report, targets = _rates(demands, gnb_load)
    hotspots = _hotspots(gnb_load, history)
    active = _restrictions(demands, gnb_load, history, hotspots)
    changes, now = _recent_changes(history, demands), time.time()
    kept, excluded = [], []
    for candidate in pool:
        if reason := _switch_guard(candidate, demands, changes, now, interval):
            params = candidate["params"]
            excluded.append(dict(kind=candidate["kind"], scope=candidate.get("ueId") or params.get("slot") or params.get("deployment"),
                                 reason=reason))
            continue
        if _reversal(candidate, demands, history):
            excluded.append(dict(kind=candidate["kind"], scope=candidate.get("ueId") or candidate["params"].get("slot"),
                                 reason="recently changed resource, no confirmed need to reverse it"))
            continue
        if candidate["kind"] != "update_qos":
            kept.append(candidate)
            continue
        params = candidate["params"]
        key = params["demandId"]
        d = demands[key]
        session = session_of(d)
        cap = params["downlinkKbps"]
        current = active.get(session)
        reason = None
        if params.get("restrict"):
            # The symmetric QER also caps uplink, which cannot relieve downlink pressure.
            rates = {"UL": 0, "DL": 0}
            for k, (direction, target) in targets.items():
                if session_of(demands[k]) == session:
                    rates[direction] += target
            floor = max(MIN_RESTRICT_KBPS, ceil(max(rates["UL"], rates["DL"] * min(RESTRICT_FRACTIONS)) / 1000))
            if current and current["escalationRequired"]:
                reason = "restricted session still misses its target; seek other relief before tightening"
            elif min(cap, params["uplinkKbps"]) < floor:
                reason = f"session degradation floor is {floor} kbps"
            else:
                candidate = dict(candidate, expected=dict(candidate["expected"], minimumCapKbps=floor,
                                                          targetAtRisk=cap * 1000 < rates["DL"]))
        elif current:
            reason = current["recoveryBlocked"]
            if not reason and (cap != d.get("minimumAmbrKbps") or cap <= current["capKbps"]):
                reason = "recover only to the session's offered floor"
            if not reason:
                current["recoveryCandidateId"] = candidate["id"]
                candidate = dict(candidate, expected=dict(candidate["expected"], recovery=True, gnbId=current["gnbId"],
                                                          pduSessionId=session[1], protects=current["protects"]))
        if reason:
            excluded.append(dict(kind="update_qos", scope=key, reason=reason))
        else:
            kept.append(candidate)
    restrictions = sorted(active.values(), key=lambda r: -r["decisionsSinceRestriction"])
    for row in restrictions:
        if not row["recoveryCandidateId"] and not row["recoveryBlocked"]:
            row["recoveryBlocked"] = "no admissible QoS recovery candidate"
    report.update(hotspots=hotspots, restrictions=restrictions,
                  recoveryCandidateId=next((r["recoveryCandidateId"] for r in restrictions if r["recoveryCandidateId"]), None))
    return kept, excluded, report
