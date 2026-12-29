"""Build and validate candidate actions for one round."""

from math import ceil

from backend.onprem.core.decision_settings import (
    AMBR_CEILING_KBPS, AMBR_HEADROOM, DEFAULT_SESSION_AMBR_KBPS, DRAIN_COOLDOWN, HOST_PRESSURE_LIMIT,
    MIN_RESTRICT_KBPS, MIN_RTT_GAIN, MIN_SLOT_DECISIONS, PLACEMENT_COOLDOWN, POLICED_PERCENT,
    QOS_RESTRICT_COOLDOWN, REATTACH_COOLDOWN, RESTRICT_FRACTIONS, SCALE_COOLDOWN, UPF_TARGET_MAX,
)
from backend.onprem.domain.intents.city_resolution import STRICT_CONTINUITY
from backend.onprem.domain.intents.quality_targets import rate_direction
from backend.onprem.domain.city.priority import PRIORITY_RANK, rank
from backend.onprem.runtime.observability.control_plane_verdict import registration_risk
from backend.onprem.runtime.observability.link_verdict import CONGESTED, NOT_CONGESTED, UNKNOWN
from backend.onprem.runtime.resources.site_budget import move_room, room as budget_room

HOLD_ID = "H"
NEVER_OFFERED = {
    "remove_application": "stops a requested service",
    "stop_service_flows": "stops requested traffic",
}
OVERLOAD = 1.0
UPF_OVERLOAD = OVERLOAD
UPF_KINDS = ("deploy_upf", "steer_session", "drain_upf")
REREGISTER_KINDS = ("reattach_ue", "steer_session", "reestablish_sessions")
DRAINABLE_SLOT_STATES = ("accepting", "draining")
QOS_LEVELS = (1, 2)


def priority_name(value):
    return next(k for k, v in PRIORITY_RANK.items() if v == rank(value))


def session_of(demand):
    return (demand.get("ueId"), demand.get("pduSessionId"))


def session_rank(demands, session):
    return max((rank(d.get("priority")) for d in demands.values() if running(d) and session_of(d) == session),
               default=rank(None))


def unmet(demand):
    """Check for a running demand below target."""
    return running(demand) and (demand.get("roundVerdict") or {}).get("state") == "not_met"


def gnb_of(demand):
    return demand.get("actualGnbId") or demand.get("expectedGnbId")


def rtt_target(demand):
    metrics = (demand.get("windowQos") or {}).get("metrics") or []
    return next((m["target"] for m in metrics if m.get("key") == "rtt_p95" and m.get("target") is not None), None)


def running(demand):
    return demand.get("trafficStarted") is not False and demand.get("state") != "failed"


def rtt_missed(demand):
    return any(m.get("key") == "rtt_p95" and m.get("met") is False for m in (demand.get("windowQos") or {}).get("metrics") or [])


def app_site_limits(compiled):
    return {k: (v.get("admissionBudget") or {}).get("maxApplicationInstances") or 0
            for k, v in ((compiled.get("city") or {}).get("sites") or {}).items()}


def upf_context(registry_view, compiled, core, shared, smf_sessions=None, loads=None, budget=None):
    """Collect slot, load and placement facts."""
    sites = {}
    city = (compiled or {}).get("city") or {}
    used = (core or {}).get("sites") or {}
    for slot in (registry_view or {}).values():
        site = slot["site"]
        site_budget = ((city.get("sites") or {}).get(site) or {}).get("admissionBudget") or {}
        row = dict(budgetMillicores=site_budget.get("cpuMillicores"),
                   usedMillicores=round(((used.get(site) or {}).get("cpuCores") or 0) * 1000))
        if budget is not None:
            row.update({k: ((budget.get("sites") or {}).get(site) or {}).get(k) for k in (
                "requestedMillicores", "budgetMemoryBytes", "requestedMemoryBytes", "unknown")})
        sites[site] = row
    pressure = ((core or {}).get("host") or {}).get("cpuPressurePercent")
    control_plane = (core or {}).get("controlPlane")
    return dict(shared=shared, slots=dict(registry_view or {}), sites=sites, hostCpuPressurePercent=pressure,
                smfSessions=dict(smf_sessions or {}), loads=dict(loads or {}), controlPlane=control_plane, budget=budget)


def attempted(decision):
    """Check whether execution reached the write stage."""
    if (decision.get("choice") or {}).get("kind") in (None, "hold"):
        return False
    applied = decision.get("applied")
    if applied is not None:
        return applied is True
    return (decision.get("phase") == "failed" and decision.get("failedPhase") == "execution"
            or decision.get("phase") == "cancelled" and decision.get("cancelledPhase") == "execution")


def recent_choices(history, kind, count):
    """Return the latest attempted choices."""
    ran = [d for d in history if attempted(d) and d["choice"].get("kind") == kind]
    return [d["choice"] for d in ran[-count:]][::-1]


def upf_option(demand, upf_id):
    return next((o for o in (demand.get("accessOptions") or {}).get("upfOptions") or [] if o.get("upfId") == upf_id), None)


def current_upf_option(demand):
    return next((o for o in (demand.get("accessOptions") or {}).get("upfOptions") or [] if o.get("current")), None)


def decisions_since(history, kind, slot):
    for index in range(len(history) - 1, -1, -1):
        d = history[index]
        choice = d.get("choice") or {}
        if d.get("applied") and choice.get("kind") == kind and choice.get("slot") == slot:
            return len(history) - 1 - index
    return None


def may_have_run(decision):
    """Include actions with uncertain application status."""
    return (decision.get("choice") or {}).get("kind") not in (None, "hold") and decision.get("applied") is not False


def session_choices(history, demands, session, count=None):
    """List session QoS changes newest first."""
    ran = [d for d in history if may_have_run(d)]
    return [d["choice"] for d in reversed(ran[-count:] if count is not None else ran)
            if d["choice"].get("kind") == "update_qos" and d["choice"].get("demandId") in demands
            and session_of(demands[d["choice"]["demandId"]]) == session]


def current_ambr_kbps(history, demands, session):
    """Resolve the latest applied session AMBR."""
    latest = session_choices(history, demands, session)
    return latest[0].get("uplinkKbps", DEFAULT_SESSION_AMBR_KBPS) if latest else DEFAULT_SESSION_AMBR_KBPS


def restrict_hold(history, demands, session):
    """Check the cooldown for relaxing a session cap."""
    latest = session_choices(history, demands, session)
    if not latest or not latest[0].get("restrict"):
        return None
    mine = session_rank(demands, session)
    for demand_id in latest[0].get("protects") or []:
        h = demands.get(demand_id)
        if h is not None and unmet(h) and rank(h.get("priority")) > mine:
            return f"restricted to protect {h.get('ueId')}, which still misses its target"
    return None


def downlink_pressure(load):
    """Check cell downlink load and congestion."""
    row = ((load.get("tcMeasured") or {}).get("directions") or {}).get("downlink") or {}
    verdict = row.get("bottleneck")
    if verdict == CONGESTED:
        return True
    if verdict == NOT_CONGESTED:
        return False
    capacity = (load.get("capacityMbps") or 0) * 1e6
    offered = load.get("offeredDownlinkBps")
    if offered is None or not capacity:
        return (load.get("utilization") or 0) > OVERLOAD
    return offered / capacity > OVERLOAD


def restrict_verdict(load):
    """Read the downlink congestion verdict."""
    row = ((load.get("tcMeasured") or {}).get("directions") or {}).get("downlink") or {}
    return row.get("bottleneck") or UNKNOWN


def cell_overloaded_for_restrict(load):
    verdict = restrict_verdict(load)
    if verdict == NOT_CONGESTED or not load.get("capacityMbps") or load.get("utilization") is None:
        return False
    return (verdict == CONGESTED or load["utilization"] > OVERLOAD) and downlink_pressure(load)


def not_congested_reason(gnb, load):
    tc = load.get("tcMeasured") or {}
    return (f"measured: {gnb} carries {tc.get('rateMbps') or 0:g} Mbit/s of {tc.get('capacityMbps') or load.get('capacityMbps') or 0:g} "
            f"Mbit/s with {tc.get('dropPct') or 0:g}% drops; the cell is not the bottleneck"
            + "".join(f" ({name}: {row['note']})" for name, row in sorted((tc.get("directions") or {}).items()) if row.get("note")))


def not_congested_upf_reason(upf_id, load):
    tc = load.get("tcMeasured") or {}
    return (f"measured: {upf_id} carries {tc.get('rateMbps') or 0:g} Mbit/s of {tc.get('capacityMbps') or load.get('capacityMbps') or 0:g} "
            f"Mbit/s with {tc.get('dropPct') or 0:g}% drops; the UPF is not the bottleneck"
            + "".join(f" ({name}: {row['note']})" for name, row in sorted((tc.get("directions") or {}).items()) if row.get("note")))


def upf_ue_mbps(load, ue):
    """The larger-direction offered rate (Mbit/s) of one UE on a UPF load row."""
    bps = (load.get("ueBps") or {}).get(ue)
    return max(bps.values()) / 1e6 if bps else 0.0


def restrict_candidates(demands, history, gnb_load, session, demand_id, floor):
    """Find eligible session caps and exclusion reasons."""
    d = demands[demand_id]
    mine = session_rank(demands, session)
    higher = sorted(k for k, h in demands.items() if unmet(h) and rank(h.get("priority")) > mine and h.get("ueId") != d.get("ueId"))
    if not higher:
        return [], []
    scope = d.get("ueId")
    gnb = gnb_of(d)
    load = gnb_load.get(gnb) or {}
    capacity = (load.get("capacityMbps") or 0) * 1e6
    if not gnb or load.get("utilization") is None or not capacity:
        return [], [f"cell load of {gnb} is unknown"]
    shared = [k for k in higher if gnb_of(demands[k]) == gnb]
    bottleneck = load.get("bottleneck") or UNKNOWN
    verdict = restrict_verdict(load)
    if not shared:
        return [], [f"{scope} and the unmet higher-priority {demands[higher[0]].get('ueId')} do not share an overloaded cell"]
    if verdict == NOT_CONGESTED:
        if bottleneck == CONGESTED:
            return [], [f"{gnb}: uplink congestion cannot be relieved by a UPF-side AMBR (the UPF drops uplink packets after the "
                        "cell, and the fixed-rate UDP sender keeps its rate)"]
        return [], [not_congested_reason(gnb, load)]
    if load["utilization"] <= OVERLOAD and verdict != CONGESTED:
        return [], [f"{scope} and the unmet higher-priority {demands[higher[0]].get('ueId')} do not share an overloaded cell"]
    if not downlink_pressure(load):
        return [], [f"{gnb}: uplink congestion cannot be relieved by a UPF-side AMBR (the UPF drops uplink packets after the "
                    "cell, and the fixed-rate UDP sender keeps its rate)"]
    if session_choices(history, demands, session, QOS_RESTRICT_COOLDOWN):
        return [], [f"restricted by one of the last {QOS_RESTRICT_COOLDOWN} decisions"]
    current = current_ambr_kbps(history, demands, session)
    offered_kbps = ceil(floor / AMBR_HEADROOM)
    downlink = sum(m.get("offeredBps") or 0 for m in demands.values()
                   if running(m) and session_of(m) == session and gnb_of(m) == gnb
                   and rate_direction(m.get("direction")) == "DL")
    protects = [dict(ueId=demands[k].get("ueId"), demandId=k, priority=priority_name(demands[k].get("priority")),
                     failedMetrics=list((demands[k].get("roundVerdict") or {}).get("failedMetrics") or []))
                for k in shared]
    result = []
    for level in sorted({max(MIN_RESTRICT_KBPS, ceil(offered_kbps * f)) for f in RESTRICT_FRACTIONS}):
        if level >= floor or level >= current:
            continue
        saved = downlink - level * 1000
        if saved <= 0:
            continue
        after = max(load.get("offeredUplinkBps", 0), load.get("offeredDownlinkBps", 0) - saved) / capacity
        if after >= load["utilization"]:
            continue
        result.append(dict(
            params=dict(demandId=demand_id, uplinkKbps=level, downlinkKbps=level, restrict=True, protects=list(shared)),
            expected=dict(sessionAmbrKbps=level, previousAmbrKbps=current, offeredFloorKbps=floor, restrict=True,
                          restricts=dict(ueId=scope, priority=priority_name(max(
                              (m.get("priority") for m in demands.values() if running(m) and session_of(m) == session),
                              key=rank))),
                          protects=protects, gnbId=gnb, utilizationNow=load["utilization"],
                          bottleneck=bottleneck, tcMeasured=load.get("tcMeasured"),
                          utilizationIfRestricted=after,
                          restrictedUeAlsoUnmet=any(unmet(m) for m in demands.values() if session_of(m) == session))))
    return result, []


def build_candidates(demands, catalog, history=(), gnb_load=None, deployable_facilities=(), ambr_ceiling_kbps=AMBR_CEILING_KBPS,
                     upf=None):
    """Build admissible actions and exclusions, with hold first."""
    gnb_load = gnb_load or {}
    upf = upf or {}
    result = [dict(id=HOLD_ID, kind="hold", params={}, expected="no change", cost="none")]
    excluded = [dict(kind=kind, scope="all", reason=reason) for kind, reason in NEVER_OFFERED.items() if kind in catalog]

    def add(kind, params, ue, expected, cost):
        result.append(dict(id=f"C{len(result)}", kind=kind, params=params, ueId=ue, expected=expected, cost=cost))

    if "scale_nf" in catalog:
        scaling = upf.get("scaling") or {}
        if not scaling:
            excluded.append(dict(kind="scale_nf", scope="all", reason="no saturated, ready NF with verified capacity or spare replica to recover"))
        for component, facts in scaling.items():
            blocked = facts["blocked"]
            if any(c["deployment"] == component for c in recent_choices(history[-SCALE_COOLDOWN:], "scale_nf", SCALE_COOLDOWN)):
                blocked = f"scale attempted in one of the last {SCALE_COOLDOWN} decisions"
            if blocked:
                excluded.append(dict(kind="scale_nf", scope=component, reason=blocked))
            elif facts.get("recovery"):
                add("scale_nf", dict(deployment=component, replicas=facts["replicas"] - 1, recovery=True), None,
                    facts, "release one extra control-plane Pod added in this round after three healthy observations")
            else:
                add("scale_nf", dict(deployment=component, replicas=facts["replicas"] + 1), None,
                    facts, "one more control-plane Pod; no direct user-plane throughput gain")

    by_ue = {}
    for demand_id, d in sorted(demands.items()):
        by_ue.setdefault(d.get("ueId"), []).append(demand_id)

    if "reattach_ue" in catalog:
        moved = {demands[c["demandId"]]["ueId"] for c in recent_choices(history, "reattach_ue", REATTACH_COOLDOWN)
                 if c.get("demandId") in demands}
        moved |= {demands[c["demandId"]]["ueId"] for c in recent_choices(history, "steer_session", REATTACH_COOLDOWN)
                  if c.get("demandId") in demands}
        for ue, ids in sorted(by_ue.items()):
            live = [k for k in ids if running(demands[k])]
            if not live:
                continue
            if ue in moved:
                excluded.append(dict(kind="reattach_ue", scope=ue, reason=f"moved by one of the last {REATTACH_COOLDOWN} decisions"))
                continue
            lead = live[0]
            access = demands[lead].get("accessOptions") or {}
            options = access.get("options") or []
            current = next((o for o in options if o.get("current")), {})
            now = current.get("utilization")
            limit = min((t for t in (rtt_target(demands[k]) for k in live) if t is not None), default=None)
            late = any(unmet(demands[k]) and rtt_missed(demands[k]) for k in live)
            current_rtt = current.get("modelRttMs")
            for o in options:
                moved_util = o.get("utilizationIfMoved")
                if o.get("current") or not o.get("eligible") or moved_util is None:
                    continue
                why = None
                if moved_util > OVERLOAD:
                    why = f"would overload {o['gnbId']} (utilization {moved_util:g})"
                elif now is not None and moved_util >= now and not (
                    moved_util == now and late and current_rtt and o.get("modelRttMs") is not None
                    and o["modelRttMs"] <= current_rtt * (1 - MIN_RTT_GAIN) and o.get("bottleneck") != CONGESTED
                ):
                    why = f"{o['gnbId']} would not be lighter than the current gNB ({moved_util:g} >= {now:g})"
                elif limit is not None and o.get("modelRttMs") is not None and o["modelRttMs"] > limit:
                    why = f"model RTT {o['modelRttMs']:g} ms at {o['gnbId']} exceeds the RTT target {limit:g} ms"
                if why:
                    excluded.append(dict(kind="reattach_ue", scope=ue, reason=why))
                    continue
                expected = dict(gnbNow=access.get("currentGnbId"), utilizationNow=now, utilizationIfMoved=moved_util,
                                modelRttMsNow=current.get("modelRttMs"), modelRttMs=o.get("modelRttMs"))
                if "bottleneck" in current or "bottleneck" in o:
                    expected.update(bottleneckNow=current.get("bottleneck", UNKNOWN), tcMeasuredNow=current.get("tcMeasured"),
                                    bottleneckIfMoved=o.get("bottleneck", UNKNOWN), tcMeasuredIfMoved=o.get("tcMeasured"))
                add("reattach_ue", dict(demandId=lead, gnb=o["gnbId"]), ue, expected,
                    "the UE re-registers on the new gNB and re-establishes its PDU session; its traffic pauses meanwhile")

    if "place_application" in catalog:
        placed = {c.get("demandId") for c in recent_choices(history, "place_application", PLACEMENT_COOLDOWN)}
        for demand_id, d in sorted(demands.items()):
            if not running(d) or not d.get("applicationSite"):
                continue
            if demand_id in placed:
                excluded.append(dict(kind="place_application", scope=demand_id,
                                     reason=f"placed by one of the last {PLACEMENT_COOLDOWN} decisions"))
                continue
            sites = (d.get("accessOptions") or {}).get("siteOptions") or []
            now = next((s.get("modelRttMs") for s in sites if s.get("current")), None)
            for s in sites:
                if s.get("current") or s.get("modelRttMs") is None or now is None:
                    continue
                if s["modelRttMs"] > now * (1 - MIN_RTT_GAIN):
                    continue
                if upf.get("budget") is not None:
                    full = move_room(upf["budget"], s["site"], [dict(d, demandId=demand_id)])
                    if full:
                        excluded.append(dict(kind="place_application", scope=demand_id, reason=full))
                        continue
                add("place_application", dict(demandId=demand_id, site=s["site"]), d.get("ueId"),
                    dict(siteNow=d.get("applicationSite"), modelRttMsNow=now, modelRttMs=s["modelRttMs"]),
                    "restarts this demand's application Pod; its traffic pauses meanwhile")

    if "update_qos" in catalog:
        seen = set()
        for demand_id, d in sorted(demands.items()):
            session = (d.get("ueId"), d.get("pduSessionId"))
            if not running(d) or not d.get("pduEstablished") or d.get("pduSessionId") is None or session in seen:
                continue
            seen.add(session)
            floor = d.get("minimumAmbrKbps")
            usage = d.get("upfUsage")
            if not floor or floor > ambr_ceiling_kbps:
                continue
            held = restrict_hold(history, demands, session)
            if held:
                excluded.append(dict(kind="update_qos", scope=demand_id, reason=held))
            elif usage is not None and (usage.get("policedPercent") or 0) < POLICED_PERCENT:
                excluded.append(dict(kind="update_qos", scope=demand_id,
                                     reason=f"the UPF shows no QER policing ({usage.get('policedPercent', 0):g}% dropped)"))
            else:
                for level in sorted({min(floor * n, ambr_ceiling_kbps) for n in QOS_LEVELS}):
                    add("update_qos", dict(demandId=demand_id, uplinkKbps=level, downlinkKbps=level), d.get("ueId"),
                        dict(sessionAmbrKbps=level, offeredFloorKbps=floor,
                             policedPercentNow=None if usage is None else usage.get("policedPercent")),
                        "PFCP session modification on the UPF; no traffic pause")
            options, reasons = restrict_candidates(demands, history, gnb_load, session, demand_id, floor)
            for option in options:
                add("update_qos", option["params"], d.get("ueId"), option["expected"],
                    "PFCP session modification on the UPF; no traffic pause, but the restricted UE's throughput is capped "
                    "below its offered rate")
            excluded += [dict(kind="update_qos", scope=d.get("ueId"), reason=r) for r in reasons]
        if len({rank(d.get("priority")) for d in demands.values()}) > 1 and not any(
                unmet(h) and rank(h.get("priority")) > session_rank(demands, session_of(d)) and h.get("ueId") != d.get("ueId")
                for h in demands.values() for d in demands.values() if running(d)):
            excluded.append(dict(kind="update_qos", scope="all", reason="no higher-priority UE misses its target"))

    slots = upf.get("slots") or {}
    shared = upf.get("shared")
    loads = upf.get("loads") or {}
    capacity_on = any(l.get("capacityMbps") for l in loads.values())
    over = sorted(u for u, l in loads.items() if l.get("overloaded") and l.get("capacityMbps"))

    def moved_utilization(upf_id, ue):
        return ((loads.get(upf_id) or {}).get("ifMoved") or {}).get(ue)

    for upf_id, load in sorted(loads.items()):
        if load.get("capacityMbps") and load.get("bottleneck") == NOT_CONGESTED and (load.get("utilization") or 0) > UPF_OVERLOAD:
            for kind in ("steer_session", "deploy_upf"):
                if kind in catalog:
                    excluded.append(dict(kind=kind, scope=upf_id, reason=not_congested_upf_reason(upf_id, load)))

    def with_app(demand, upf_id):
        option = upf_option(demand, upf_id)
        return option, (option or {}).get("modelRttMsWithApp")

    budget = upf.get("budget")

    def site_room(option, ue=None):
        if not option.get("appSiteAllowed"):
            return f"site {option.get('appSite')} allows no application"
        free, need = option.get("appSiteFree"), option.get("appsToMove") or 0
        if free is not None and free < need:
            return f"site {option.get('appSite')} has {free} free application places, {need} needed"
        if budget is not None and ue is not None and option.get("upfId") != upf.get("shared"):
            return move_room(budget, option.get("appSite"), [dict(demands[k], demandId=k) for k in by_ue.get(ue, [])])
        return None

    def relief_beneficiaries(slot_id):
        found, source, reasons = [], None, []
        cap = (loads.get(slot_id) or {}).get("capacityMbps")
        for u in over:
            fits = 0
            for ue in sorted(loads[u].get("ueBps") or {}):
                mine = upf_ue_mbps(loads[u], ue)
                ids = [k for k in by_ue.get(ue, []) if running(demands[k])]
                if mine <= 0 or not ids:
                    continue
                via, via_rtt = with_app(demands[ids[0]], slot_id)
                now = current_upf_option(demands[ids[0]])
                if via is None or now is None:
                    continue
                limit = min((t for t in (rtt_target(demands[k]) for k in ids) if t is not None), default=None)
                room = site_room(via, ue)
                if room:
                    reasons.append(room)
                elif limit is not None and (via_rtt is None or via_rtt > limit):
                    reasons.append(f"{slot_id}: modelRttMsWithApp {'unknown' if via_rtt is None else format(via_rtt, 'g') + ' ms'} "
                                   f"is above the RTT target {limit:g} ms")
                elif cap and mine / cap > UPF_TARGET_MAX:
                    reasons.append(f"{slot_id}: {ue} would load it to {mine / cap:g}, above {UPF_TARGET_MAX:g}")
                else:
                    fits += 1
                    source = source or u
                    found.append(dict(ueId=ue, demandId=ids[0], modelRttMsNow=now.get("modelRttMs"),
                                      modelRttMsViaSlot=via.get("modelRttMs"), modelRttMsWithApp=via_rtt))
            if not fits:
                reasons.append(f"no UE on {u} would fit {slot_id} at or below {UPF_TARGET_MAX:g}")
        return found, source, list(dict.fromkeys(reasons))

    if "deploy_upf" in catalog and slots:
        drained = any((d.get("choice") or {}).get("kind") == "drain_upf" for d in list(history)[-DRAIN_COOLDOWN:] if attempted(d))
        pressure = upf.get("hostCpuPressurePercent")
        for slot_id, slot in sorted(slots.items()):
            if slot.get("state") != "absent":
                continue
            helped, blocked = [], []
            for demand_id, d in sorted(demands.items()):
                via, via_rtt = with_app(d, slot_id)
                now = current_upf_option(d)
                if not (running(d) and rtt_missed(d) and via and now and via_rtt is not None
                        and now.get("modelRttMs") is not None and via_rtt <= now["modelRttMs"] * (1 - MIN_RTT_GAIN)):
                    continue
                entry = dict(ueId=d.get("ueId"), demandId=demand_id, modelRttMsNow=now["modelRttMs"],
                             modelRttMsViaSlot=via.get("modelRttMs"), modelRttMsWithApp=via_rtt)
                (blocked if site_room(via, d.get("ueId")) else helped).append(entry)
            relief, relief_upf, relief_why = relief_beneficiaries(slot_id) if over else ([], None, [])
            seen = {h["demandId"] for h in helped}
            benefit = helped + [r for r in relief if r["demandId"] not in seen]
            if over and not relief:
                excluded += [dict(kind="deploy_upf", scope=slot_id, reason=r) for r in relief_why]
            site = (upf.get("sites") or {}).get(slot["site"]) or {}
            cpu_budget, used = site.get("budgetMillicores"), site.get("usedMillicores") or 0
            need = slot.get("requestsCpuMillicores") or 0
            if budget is not None:
                slot_need = (budget.get("slotNeed") or {}).get(slot_id)
                need_room = (budget_room(budget, slot["site"], *slot_need) if slot_need is not None
                             else f"site {slot['site']}: the requests of {slot_id} are unknown")
            helped_before = helped
            helped = benefit
            if drained:
                why = f"a slot was drained by one of the last {DRAIN_COOLDOWN} decisions"
            elif not helped and blocked:
                why = (f"{slot['site']} cannot take the applications of the UEs it would help: "
                       + site_room(with_app(demands[blocked[0]['demandId']], slot_id)[0], demands[blocked[0]['demandId']].get("ueId")))
            elif not helped and any(running(d) and rtt_missed(d) and (upf_option(d, slot_id) or {}).get("appSiteAllowed") is False
                                    for d in demands.values()):
                why = f"site {slot['site']} allows no application, so a UE cannot have its application beside the slot"
            elif not helped:
                why = (f"no running UE misses its RTT target and would be at least {MIN_RTT_GAIN:.0%} faster with "
                       f"its application at {slot['site']} (modelRttMsWithApp through {slot_id})")
            elif budget is not None and need_room:
                why = need_room
            elif budget is None and cpu_budget is not None and used + need > cpu_budget:
                why = f"site {slot['site']} CPU budget: {used}m in use + {need}m requested > {cpu_budget}m"
            elif pressure is not None and pressure >= HOST_PRESSURE_LIMIT:
                why = f"host CPU pressure {pressure:g}% is at or above {HOST_PRESSURE_LIMIT:g}%"
            else:
                why = None
            if why:
                excluded.append(dict(kind="deploy_upf", scope=slot_id, reason=why))
                continue
            extra = {}
            if capacity_on:
                extra = dict(purpose="relief" if relief else "latency",
                             purposes=(["relief"] if relief else []) + (["latency"] if helped_before or not relief else []))
                if relief:
                    extra.update(overloadedUpf=relief_upf, utilizationNow=loads[relief_upf].get("utilization"),
                                 slotCapacityMbps=(loads.get(slot_id) or {}).get("capacityMbps"),
                                 sharingUes=sorted({ue for u in over for ue in loads[u].get("ueBps") or {}}),
                                 reasons=([f"RTT target missed by {len(helped_before)} UE(s)"] if helped_before else [])
                                 + [f"{relief_upf} is overloaded (utilization {loads[relief_upf].get('utilization'):g}); "
                                    f"{len(relief)} UE(s) fit {slot_id} at or below {UPF_TARGET_MAX:g}"])
            add("deploy_upf", dict(slot=slot_id), None,
                dict(slot=slot_id, site=slot["site"], tier=slot.get("tier"), beneficiaries=helped,
                     requestsCpuMillicores=need, applicationsMoveTo=slot["site"],
                     siteBudgetUtilization=round(((site["requestedMillicores"] if site.get("requestedMillicores") is not None else used) + need)
                                                 / cpu_budget, 3) if cpu_budget else None, **extra),
                "a new UPF Pod on the shared host (CPU and memory), about 60-120 s; UEs need a steer_session (which also "
                "moves their applications to the slot's site) to use it")

    def relief_steer(ue, live, lead, now, leaving):
        load = loads.get(now["upfId"]) or {}
        mine = upf_ue_mbps(load, ue)
        if not load.get("overloaded") or not load.get("capacityMbps") or mine <= 0:
            return None
        limit = min((t for t in (rtt_target(demands[k]) for k in live) if t is not None), default=None)
        fit = []
        for o in (lead.get("accessOptions") or {}).get("upfOptions") or []:
            t = o["upfId"]
            if o.get("current") or not o.get("accepting"):
                continue
            after = moved_utilization(t, ue)
            room = site_room(o, ue)
            if room:
                why = f"{t}: {room}"
            elif after is not None and after > UPF_TARGET_MAX:
                why = f"{t}: utilization if moved {after:g} is above {UPF_TARGET_MAX:g}"
            elif limit is not None and (o.get("modelRttMsWithApp") is None or o["modelRttMsWithApp"] > limit):
                why = (f"{t}: modelRttMsWithApp {'unknown' if o.get('modelRttMsWithApp') is None else format(o['modelRttMsWithApp'], 'g') + ' ms'}"
                       f" is above the RTT target {limit:g} ms")
            else:
                fit.append(o)
                continue
            excluded.append(dict(kind="steer_session", scope=ue, reason=why))
        if not fit:
            return None
        inf = float("inf")
        best = min(fit, key=lambda o: (moved_utilization(o["upfId"], ue) or 0.0,
                                       inf if o.get("modelRttMsWithApp") is None else o["modelRttMsWithApp"], o["upfId"]))
        return best, dict(purpose="relief", purposes=["relief"], upfNow=now["upfId"], upf=best["upfId"], toSlot=best["upfId"] in slots,
                          utilizationNow=load.get("utilization"), utilizationAfterLeaving=(load.get("afterLeaving") or {}).get(ue),
                          utilizationIfMoved=moved_utilization(best["upfId"], ue), ueLoadMbps=round(mine, 3),
                          modelRttMsNow=now.get("modelRttMs"), modelRtt=best.get("modelRttMs"),
                          modelRttMs=best.get("modelRttMsWithApp"), modelRttMsWithApp=best.get("modelRttMsWithApp"),
                          applicationsMoveTo=best.get("appSite"), applicationSiteNow=lead.get("applicationSite"),
                          targetSessions=best.get("sessions"), leavesDrainingSlot=leaving,
                          bottleneck=load.get("bottleneck", UNKNOWN), tcMeasured=load.get("tcMeasured"),
                          sharingUes=sorted(load.get("ueBps") or {}))

    if "steer_session" in catalog and slots is not None and shared:
        moved = {demands[c["demandId"]]["ueId"] for c in recent_choices(history, "reattach_ue", REATTACH_COOLDOWN)
                 + recent_choices(history, "steer_session", REATTACH_COOLDOWN) if c.get("demandId") in demands}
        for ue, ids in sorted(by_ue.items()):
            live = [k for k in ids if running(demands[k])]
            if not live:
                continue
            lead = demands[live[0]]
            now = current_upf_option(lead)
            if now is None:
                continue
            leaving = (slots.get(now["upfId"]) or {}).get("state") == "draining"
            if ue in moved:
                excluded.append(dict(kind="steer_session", scope=ue, reason=f"moved by one of the last {REATTACH_COOLDOWN} decisions"))
                continue
            missed = any(rtt_missed(demands[k]) for k in live)
            usable = []
            for o in (lead.get("accessOptions") or {}).get("upfOptions") or []:
                if not o.get("accepting") or o.get("current") or o.get("modelRttMsWithApp") is None and o.get("appSiteAllowed"):
                    continue
                if not o.get("appSiteAllowed"):
                    if missed:
                        excluded.append(dict(kind="steer_session", scope=ue, reason=f"{o['upfId']}: " + site_room(o)))
                    continue
                room = site_room(o, ue)
                if room:
                    excluded.append(dict(kind="steer_session", scope=ue, reason=f"{o['upfId']}: " + room))
                    continue
                after = moved_utilization(o["upfId"], ue)
                if after is not None and after > UPF_OVERLOAD:
                    excluded.append(dict(kind="steer_session", scope=ue, reason=f"{o['upfId']}: would be overloaded ({after:g})"))
                    continue
                usable.append(o)
            relief = relief_steer(ue, live, lead, now, leaving) if over else None
            latency = None
            if usable:
                best = min(usable, key=lambda o: (o["modelRttMsWithApp"], o["upfId"]))
                faster = now.get("modelRttMs") is not None and best["modelRttMsWithApp"] <= now["modelRttMs"] * (1 - MIN_RTT_GAIN)
                if faster or leaving:
                    latency = best
                elif missed:
                    excluded.append(dict(kind="steer_session", scope=ue,
                                         reason=f"{best['upfId']} would not be faster than {now['upfId']} with the application beside it "
                                                f"({best['modelRttMsWithApp']:g} ms vs {now.get('modelRttMs')} ms)"))
            if relief and latency is not None and relief[0]["upfId"] == latency["upfId"]:
                relief[1]["purposes"] = ["relief", "latency"]
            for target, extra in ([(relief[0], relief[1])] if relief else []) + (
                    [(latency, {})] if latency is not None and not (relief and relief[0]["upfId"] == latency["upfId"]) else []):
                if not extra:
                    extra = dict(purpose="latency", purposes=["latency"],
                                 utilizationIfMoved=moved_utilization(target["upfId"], ue)) if capacity_on else {}
                    expected = dict(upfNow=now["upfId"], upf=target["upfId"], toSlot=target["upfId"] in slots,
                                    modelRttMsNow=now.get("modelRttMs"), modelRtt=target.get("modelRttMs"),
                                    modelRttMs=target["modelRttMsWithApp"], modelRttMsWithApp=target["modelRttMsWithApp"],
                                    applicationsMoveTo=target.get("appSite"), applicationSiteNow=lead.get("applicationSite"),
                                    targetSessions=target.get("sessions"), leavesDrainingSlot=leaving, **extra)
                else:
                    expected = extra
                add("steer_session", dict(demandId=live[0], upf=target["upfId"]), ue, expected,
                    f"the UE's traffic pauses while its applications move to {target.get('appSite')} and it re-registers with its "
                    "PDU session on the new UPF")

    if "drain_upf" in catalog and slots:
        for slot_id, slot in sorted(slots.items()):
            if slot.get("state") not in DRAINABLE_SLOT_STATES:
                continue
            on_slot = {}
            for demand_id, d in sorted(demands.items()):
                if d.get("upfId") == slot_id and running(d):
                    on_slot.setdefault(d.get("ueId"), demand_id)
            since = decisions_since(history, "deploy_upf", slot_id)
            if on_slot and since is not None and since < MIN_SLOT_DECISIONS:
                excluded.append(dict(kind="drain_upf", scope=slot_id,
                                     reason=f"deployed only {since} decisions ago (at least {MIN_SLOT_DECISIONS} first)"))
                continue
            back_util = (loads.get(slot_id) or {}).get("utilizationIfDrained")
            if on_slot and back_util is not None and back_util > UPF_OVERLOAD:
                excluded.append(dict(kind="drain_upf", scope=slot_id,
                                     reason=f"moving {loads[slot_id].get('offeredMbps') or 0:g} Mbit/s back would put {shared} at "
                                            f"{back_util:g}"))
                continue
            back = []
            for ue, demand_id in on_slot.items():
                via, via_rtt = with_app(demands[demand_id], shared)
                back.append(dict(ueId=ue, demandId=demand_id, modelRttMsAfter=via_rtt,
                                 applicationsMoveTo=(via or {}).get("appSite")))
            idle = sorted({u for u in (upf.get("smfSessions") or {}).get(slot_id) or [] if u not in on_slot})
            add("drain_upf", dict(slot=slot_id), None,
                dict(slot=slot_id, sessions=len(on_slot), moveBack=back, decisionsSinceDeploy=since,
                     idleSessions=len(idle), idleUes=idle, releasedCpuMillicores=slot.get("requestsCpuMillicores"),
                     **({} if back_util is None else dict(utilizationIfDrained=back_util))),
                "one session re-establishment per UE with traffic on the slot, applications move back to their default "
                f"site; {len(idle)} idle session(s) ({', '.join(idle) or 'none'}) are released by re-attaching their UEs, "
                "which carry no traffic; no disturbance when nothing runs on it")

    if "deploy_gnb" in catalog and deployable_facilities:
        overloaded = sorted(g for g, load in gnb_load.items() if (load.get("utilization") or 0) > OVERLOAD)
        if overloaded:
            for facility in sorted(deployable_facilities):
                add("deploy_gnb", dict(facility=facility), None, dict(relievesOverloaded=overloaded),
                    "a new gNB Pod on the shared host; UEs must be reattached to use it")
        else:
            excluded.append(dict(kind="deploy_gnb", scope="all", reason="no deployed gNB is over its capacity"))

    if "start_service_flows" in catalog:
        for demand_id, d in sorted(demands.items()):
            if d.get("trafficStarted") is False and d.get("state") != "failed" and d.get("pduEstablished"):
                add("start_service_flows", dict(demandId=demand_id), d.get("ueId"), "the demand's traffic starts",
                    "none")

    if "reestablish_sessions" in catalog:
        for demand_id, d in sorted(demands.items()):
            stale = (d.get("windowQos") or {}).get("stale")
            if d.get("state") != "failed" and (stale or d.get("pduEstablished") is False):
                add("reestablish_sessions", dict(demandId=demand_id), d.get("ueId"),
                    "the UE's PDU session is set up again on its current gNB",
                    "the UE's traffic pauses while the session is re-established")
    strict = {d["ueId"] for d in demands.values() if d.get("continuityRequirement") == STRICT_CONTINUITY}
    if strict:
        allowed = []
        for c in result:
            affected = {c.get("ueId")} if c["kind"] in (*REREGISTER_KINDS, "place_application") else set()
            if c["kind"] == "drain_upf":
                affected = {d.get("ueId") for d in demands.values() if d.get("upfId") == c["params"]["slot"]}
            if strict & affected:
                excluded.append(dict(kind=c["kind"], scope=min(strict & affected), reason="strict continuity forbids interruption"))
            else:
                allowed.append(c)
        result = allowed
    risk = registration_risk(upf.get("controlPlane"))
    if risk:
        for candidate in result:
            if candidate["kind"] in REREGISTER_KINDS:
                candidate["controlPlaneRisk"] = dict(risk)
    return result, excluded


def candidate_view(candidates):
    """The decider-facing list: id, kind, parameters, expected effect, cost."""
    return [{k: c[k] for k in ("id", "kind", "params", "ueId", "expected", "cost", "controlPlaneRisk") if k in c}
            for c in candidates]


def choice_of(candidate):
    return dict(kind=candidate["kind"], **candidate["params"])


def validate_restrict(params, row, rows, floor, priority_of, cell_utilization, cell_overloaded=None):
    """Recheck a proposed session cap."""
    if priority_of is None:
        return "priority information is unavailable"
    if cell_utilization is None:
        return "cell load information is unavailable"
    protects = params.get("protects")
    if not isinstance(protects, list) or not protects:
        return "a restriction names no protected demand"
    session = [r for r in rows if r["ueId"] == row["ueId"] and r.get("pduSessionId") == row.get("pduSessionId")
               and r.get("trafficStarted") is not False and r.get("state") != "failed"]
    if not session or all(rate_direction(r.get("direction")) == "UL" for r in session):
        return "the session no longer carries downlink traffic"
    mine = max((rank(priority_of.get(r["demandId"])) for r in session), default=rank(None))
    for demand_id in protects:
        h = next((r for r in rows if r["demandId"] == demand_id), None)
        if h is None or h.get("state") == "failed" or h.get("trafficStarted") is False:
            return f"the higher-priority demand {demand_id} is no longer in the round"
        if h["ueId"] == row["ueId"] or rank(priority_of.get(demand_id)) <= mine:
            return f"the higher-priority demand {demand_id} no longer outranks the restricted session"
        gnb = row.get("actualGnbId")
        if not gnb or h.get("actualGnbId") != gnb:
            return f"the higher-priority demand {demand_id} no longer shares the restricted session's cell"
        if (not cell_overloaded.get(gnb)) if cell_overloaded is not None else (cell_utilization.get(gnb) or 0) <= OVERLOAD:
            return "the cell is no longer overloaded"
    levels = [params.get("uplinkKbps"), params.get("downlinkKbps")]
    if any(type(v) is not int for v in levels) or levels[0] != levels[1] or not MIN_RESTRICT_KBPS <= levels[0] < floor:
        return f"a restricted AMBR must be one value from {MIN_RESTRICT_KBPS} up to below {floor} kbps"
    return None


def validate_upf_load(candidate, row, upf_load, default_upf):
    """Check the current UPF load at dispatch."""
    kind, params = candidate["kind"], candidate["params"]
    expected = candidate.get("expected") if isinstance(candidate.get("expected"), dict) else {}
    relief = expected.get("purpose") == "relief"
    if kind == "steer_session":
        if relief and not (upf_load.get(expected.get("upfNow")) or {}).get("overloaded"):
            return f"{expected.get('upfNow')} is no longer overloaded"
        after = ((upf_load.get(params["upf"]) or {}).get("ifMoved") or {}).get(row["ueId"])
        if after is not None and after > (UPF_TARGET_MAX if relief else UPF_OVERLOAD):
            return f"{params['upf']} would be at {after:g} after the move"
    elif kind == "deploy_upf" and relief:
        if not (upf_load.get(expected.get("overloadedUpf")) or {}).get("overloaded"):
            return f"{expected.get('overloadedUpf')} is no longer overloaded"
    elif kind == "drain_upf":
        back = (upf_load.get(params["slot"]) or {}).get("utilizationIfDrained")
        if back is not None and back > UPF_OVERLOAD:
            return f"moving the sessions back would overload {default_upf}"
    return None


def validate(candidate, rows, history, catalog, minimum_ambr, upf_slots=None, default_upf=None, app_sites=None,
             home_site=None, priority_of=None, cell_utilization=None, upf_load=None, cell_overloaded=None, budget=None, scaling=None):
    """Recheck a candidate before dispatch."""
    kind, params = candidate["kind"], candidate["params"]
    if kind == "hold":
        return None
    if kind not in catalog:
        return f"{kind} is no longer available"
    if kind == "scale_nf":
        live = (scaling or {}).get(params.get("deployment"))
        recovery = bool(params.get("recovery"))
        if (not live or live["blocked"] or recovery != bool(live.get("recovery"))
                or params.get("replicas") != live["replicas"] + (-1 if recovery else 1)):
            return "NF saturation, replicas or site capacity no longer permit scaling"
        return None
    demand_id = params.get("demandId")
    row = next((r for r in rows if r["demandId"] == demand_id), None) if demand_id else None
    if demand_id and row is None:
        return f"demand {demand_id} is no longer in the round"
    if kind in ("reattach_ue", "place_application", "update_qos", "steer_session") and row.get("state") == "failed":
        return f"demand {demand_id} has failed"
    if kind == "reattach_ue":
        if row.get("actualGnbId") == params["gnb"]:
            return f"the UE already uses {params['gnb']}"
        ue = row["ueId"]
        ue_of = {r["demandId"]: r["ueId"] for r in rows}
        if any(ue_of.get(c.get("demandId")) == ue for c in recent_choices(history, "reattach_ue", REATTACH_COOLDOWN)):
            return "the UE was moved by a decision tried since the candidates were built"
    slots = upf_slots or {}

    def app_room(site, ue):
        if app_sites is None:
            return None
        maximum = app_sites.get(site) or 0
        if maximum <= 0:
            return f"site {site} allows no application"
        used = sum(1 for r in rows if r.get("applicationSite") == site)
        need = sum(1 for r in rows if r.get("ueId") == ue and r.get("applicationSite") and r["applicationSite"] != site)
        return None if maximum - used >= need else f"site {site} has {maximum - used} free application places, {need} needed"

    if kind == "deploy_upf":
        state = (slots.get(params["slot"]) or {}).get("state")
        if state is None:
            return f"{params['slot']} is not a declared UPF slot"
        if state != "absent":
            return f"UPF slot {params['slot']} is {state}, not absent"
        full = app_room(slots[params["slot"]].get("site"), None)
        if full and "allows no application" in full:
            return full
        if budget is not None:
            need = (budget.get("slotNeed") or {}).get(params["slot"])
            full = (budget_room(budget, slots[params["slot"]].get("site"), *need) if need is not None
                    else f"the requests of {params['slot']} are unknown")
            if full:
                return full
    if kind == "steer_session":
        target = params["upf"]
        if row.get("upfId") == target:
            return f"the UE already uses {target}"
        if target != default_upf and not (slots.get(target) or {}).get("accepting"):
            return f"{target} no longer accepts sessions"
        if target != default_upf and app_room((slots.get(target) or {}).get("site"), row["ueId"]):
            return app_room(slots[target]["site"], row["ueId"])
        if target != default_upf and budget is not None:
            full = move_room(budget, (slots.get(target) or {}).get("site"), [r for r in rows if r.get("ueId") == row["ueId"]])
            if full:
                return full
        ue = row["ueId"]
        ue_of = {r["demandId"]: r["ueId"] for r in rows}
        if any(ue_of.get(c.get("demandId")) == ue
               for c in recent_choices(history, "steer_session", REATTACH_COOLDOWN)
               + recent_choices(history, "reattach_ue", REATTACH_COOLDOWN)):
            return "the UE was moved by a decision tried since the candidates were built"
    if kind == "drain_upf":
        slot = params["slot"]
        if slot == default_upf:
            return f"{slot} is the shared UPF and cannot be drained"
        if (slots.get(slot) or {}).get("state") not in DRAINABLE_SLOT_STATES:
            return f"UPF slot {slot} is not deployed any more"
        if app_sites is not None and (not home_site or home_site not in app_sites):
            return "there is no site to move the applications back to"
    if upf_load is not None and kind in ("steer_session", "deploy_upf", "drain_upf"):
        reason = validate_upf_load(candidate, row, upf_load, default_upf)
        if reason:
            return reason
    if kind == "place_application" and row.get("applicationSite") == params["site"]:
        return f"the application already runs at {params['site']}"
    if kind == "place_application" and app_sites is not None:
        maximum = app_sites.get(params["site"]) or 0
        used = sum(1 for r in rows if r.get("applicationSite") == params["site"])
        if maximum - used < 1:
            return (f"site {params['site']} allows no application" if maximum <= 0
                    else f"site {params['site']} has {maximum - used} free application places, 1 needed")
    if kind == "place_application" and budget is not None:
        full = move_room(budget, params["site"], [row])
        if full:
            return full
    if kind == "update_qos":
        floor = minimum_ambr(row, rows)
        if params.get("restrict"):
            return validate_restrict(params, row, rows, floor, priority_of, cell_utilization, cell_overloaded)
        if params["uplinkKbps"] < floor or params["downlinkKbps"] < floor:
            return f"the session's offered traffic now needs at least {floor} kbps"
    return None
