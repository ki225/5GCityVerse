"""Admissible changes of one decision round.

The model and the rule baseline choose one candidate by its id; neither writes action parameters. Deterministic code
decides what is allowed: every candidate carries the parameters the executor needs, its expected effect (latency and
cell-capacity model, PFCP usage reports) and its cost. Changes that are never offered, and changes ruled out this round,
are listed with the reason so the round record shows why an option was missing. validate() re-checks the chosen
candidate against the round state at dispatch, just before anything is executed.
"""

from math import ceil

from backend.onprem.domain.intents.city_resolution import STRICT_CONTINUITY
from backend.onprem.domain.intents.quality_targets import rate_direction
from backend.onprem.domain.city.priority import PRIORITY_RANK, rank
from backend.onprem.runtime.observability.control_plane_verdict import registration_risk
from backend.onprem.runtime.observability.link_verdict import CONGESTED, NOT_CONGESTED, UNKNOWN
from backend.onprem.runtime.resources.site_budget import move_room, room as budget_room

HOLD_ID = "H"
# A decision may not stop requested services.
NEVER_OFFERED = {
    "remove_application": "stops a requested service",
    "stop_service_flows": "stops requested traffic",
}
OVERLOAD = 1.0  # cell utilization above this saturates the shared cell
UPF_OVERLOAD = OVERLOAD  # the same for a UPF's capacity (access_options.UPF_OVERLOAD)
UPF_TARGET_MAX = 0.8  # a relief move (steer or deploy) must leave the target UPF at or below this utilization
REATTACH_COOLDOWN = 2  # a UE moved by one of the last N applied decisions is not moved again (no A -> B -> A)
PLACEMENT_COOLDOWN = 2
MIN_RTT_GAIN = 0.10  # place_application, steer_session and deploy_upf must lower the model RTT by at least 10%
HOST_PRESSURE_LIMIT = 20.0  # deploy_upf is not offered while the host's CPU pressure (percent) is at or above this
DRAIN_COOLDOWN = 2  # deploy_upf is not offered right after one of the last N decisions drained a slot
MIN_SLOT_DECISIONS = 3  # a deployed slot is not drained before this many decisions followed its deployment
UPF_KINDS = ("deploy_upf", "steer_session", "drain_upf")
REREGISTER_KINDS = ("reattach_ue", "steer_session", "reestablish_sessions")  # replace the UE's Pod or session: it registers again
DRAINABLE_SLOT_STATES = ("accepting", "draining")
POLICED_PERCENT = 2.0  # update_qos is offered when the UPF shows the session QER dropping at least this share
QOS_LEVELS = (1, 2)  # AMBR levels as multiples of the session's floor (its offered traffic with headroom)
AMBR_HEADROOM = 1.25  # burst headroom of a session's floor over its offered traffic (decision_actions.minimum_ambr)
# update_qos in restrict mode: lower the AMBR of a lower-priority session so a higher-priority UE that misses its target gets room.
RESTRICT_FRACTIONS = (0.75, 0.5)  # restricted AMBR = this share of the session's offered traffic
MIN_RESTRICT_KBPS = 1000  # a session is never restricted below this
DEFAULT_SESSION_AMBR_KBPS = 100000  # the session AMBR when no applied update_qos says otherwise (subscribers.py: 100 Mbps)
QOS_RESTRICT_COOLDOWN = 2  # a session set by one of the last N applied update_qos decisions is not restricted again


def priority_name(value):
    """The priority string of a demand: a missing or invalid value counts as normal."""
    return next(k for k, v in PRIORITY_RANK.items() if v == rank(value))


def session_of(demand):
    return (demand.get("ueId"), demand.get("pduSessionId"))


def session_rank(demands, session):
    """Priority rank of a PDU session: the highest rank of the running demands that share it."""
    return max((rank(d.get("priority")) for d in demands.values() if running(d) and session_of(d) == session),
               default=rank(None))


def unmet(demand):
    """A running demand whose round verdict says not_met (the authority; a missing verdict is not a miss)."""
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
    """{site: maxApplicationInstances} of every compiled site (city.sites[site].admissionBudget)."""
    return {k: (v.get("admissionBudget") or {}).get("maxApplicationInstances") or 0
            for k, v in ((compiled.get("city") or {}).get("sites") or {}).items()}


def upf_context(registry_view, compiled, core, shared, smf_sessions=None, loads=None, budget=None):
    """The core-side facts upf candidates need: slot states, per-site CPU use against the admission budget, host pressure.

    budget = site_budget.budget_view(...): the Pod requests per site against the admission budget (CPU and memory), what every
    site judgement decides on. usedMillicores stays the measured CPU (Prometheus, for the agent to read); without budget (tests
    only) the old measured-CPU comparison is used.

    loads = access_options.upf_loads(...) {upfId: load} (capacity, offered rate per UE, overloaded, measured verdict); without it
    no UPF capacity is known and no relief is offered."""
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
    # smf_sessions = {slotId: [UE id (or supi) of each session the SMF lists on the slot]}
    return dict(shared=shared, slots=dict(registry_view or {}), sites=sites, hostCpuPressurePercent=pressure,
                smfSessions=dict(smf_sessions or {}), loads=dict(loads or {}), controlPlane=control_plane, budget=budget)


def attempted(decision):
    """A decision whose action ran or may have run to its end: applied is True, or applied is None because the execution
    failed, timed out or was cancelled after the write began (partial effects are possible). Not attempted: applied False (rejected before
    any write), holds and validation rejections, failures before execution, and decisions still in progress."""
    if (decision.get("choice") or {}).get("kind") in (None, "hold"):
        return False
    applied = decision.get("applied")
    if applied is not None:
        return applied is True
    # A failure or a cancellation while the action executed may have written part of it.
    return (decision.get("phase") == "failed" and decision.get("failedPhase") == "execution"
            or decision.get("phase") == "cancelled" and decision.get("cancelledPhase") == "execution")


def recent_choices(history, kind, count):
    """Choices of the last `count` attempted decisions of this kind (see attempted), newest first."""
    ran = [d for d in history if attempted(d) and d["choice"].get("kind") == kind]
    return [d["choice"] for d in ran[-count:]][::-1]


def upf_option(demand, upf_id):
    return next((o for o in (demand.get("accessOptions") or {}).get("upfOptions") or [] if o.get("upfId") == upf_id), None)


def current_upf_option(demand):
    return next((o for o in (demand.get("accessOptions") or {}).get("upfOptions") or [] if o.get("current")), None)


def decisions_since(history, kind, slot):
    """Decisions applied or not since the last applied `kind` of this slot (None when there was none in the history)."""
    for index in range(len(history) - 1, -1, -1):
        d = history[index]
        choice = d.get("choice") or {}
        if d.get("applied") and choice.get("kind") == kind and choice.get("slot") == slot:
            return len(history) - 1 - index
    return None


def may_have_run(decision):
    """A decision that changed something or may have: a real choice whose applied is not False (None = a timeout or a failure
    after the write began, unknown). Holds and decisions that did not run are not."""
    return (decision.get("choice") or {}).get("kind") not in (None, "hold") and decision.get("applied") is not False


def session_choices(history, demands, session, count=None):
    """update_qos choices of one session that may have run, newest first; with `count`, only those among the last `count`
    decisions that may have run (of any kind)."""
    ran = [d for d in history if may_have_run(d)]
    return [d["choice"] for d in reversed(ran[-count:] if count is not None else ran)
            if d["choice"].get("kind") == "update_qos" and d["choice"].get("demandId") in demands
            and session_of(demands[d["choice"]["demandId"]]) == session]


def current_ambr_kbps(history, demands, session):
    """The session's AMBR from the history: the latest applied update_qos of the session, else the 100 Mbps default."""
    latest = session_choices(history, demands, session)
    return latest[0].get("uplinkKbps", DEFAULT_SESSION_AMBR_KBPS) if latest else DEFAULT_SESSION_AMBR_KBPS


def restrict_hold(history, demands, session):
    """The reason a relaxing update_qos of this session is held back, None when it is not: the session's latest applied
    update_qos restricted it and a protected demand still outranks it and misses its target."""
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
    """Is the downlink of this cell overloaded or congested, the only direction a session AMBR can relieve?

    The scenario traffic is fixed-rate UDP (runtime/traffic/scenario_job.py:297, `-u -b <rate>`, no congestion control), and the
    UPF's QER drops downlink packets before the cell but uplink packets after it, so a lower AMBR frees cell capacity in the
    downlink only. The measured downlink verdict decides when there is one (congested: yes, not_congested: no); otherwise (no
    reading, or marginal) the offered downlink rate of the demands against the model capacity does."""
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
    """The tc verdict a restriction is gated by: the downlink row of the cell (an AMBR relieves the downlink only), unknown
    (fail open to the model) when that direction was not measured, whatever the uplink says."""
    row = ((load.get("tcMeasured") or {}).get("directions") or {}).get("downlink") or {}
    return row.get("bottleneck") or UNKNOWN


def cell_overloaded_for_restrict(load):
    """Is this cell overloaded in the sense restrict_candidates offers a restriction for: the downlink is measured congested, or
    (not measured / marginal) the offered rate is over the capacity; and an AMBR can relieve it (downlink_pressure). The one rule
    of both the offer and the check at dispatch."""
    verdict = restrict_verdict(load)
    if verdict == NOT_CONGESTED or not load.get("capacityMbps") or load.get("utilization") is None:
        return False
    return (verdict == CONGESTED or load["utilization"] > OVERLOAD) and downlink_pressure(load)


def not_congested_reason(gnb, load):
    """The exclusion text when the cell was measured and is not the bottleneck."""
    tc = load.get("tcMeasured") or {}
    return (f"measured: {gnb} carries {tc.get('rateMbps') or 0:g} Mbit/s of {tc.get('capacityMbps') or load.get('capacityMbps') or 0:g} "
            f"Mbit/s with {tc.get('dropPct') or 0:g}% drops; the cell is not the bottleneck"
            + "".join(f" ({name}: {row['note']})" for name, row in sorted((tc.get("directions") or {}).items()) if row.get("note")))


def not_congested_upf_reason(upf_id, load):
    """The exclusion text when the UPF was measured and is not the bottleneck."""
    tc = load.get("tcMeasured") or {}
    return (f"measured: {upf_id} carries {tc.get('rateMbps') or 0:g} Mbit/s of {tc.get('capacityMbps') or load.get('capacityMbps') or 0:g} "
            f"Mbit/s with {tc.get('dropPct') or 0:g}% drops; the UPF is not the bottleneck"
            + "".join(f" ({name}: {row['note']})" for name, row in sorted((tc.get("directions") or {}).items()) if row.get("note")))


def upf_ue_mbps(load, ue):
    """The larger-direction offered rate (Mbit/s) of one UE on a UPF load row."""
    bps = (load.get("ueBps") or {}).get(ue)
    return max(bps.values()) / 1e6 if bps else 0.0


def restrict_candidates(demands, history, gnb_load, session, demand_id, floor):
    """(candidates as dict(params, expected), exclusion reasons) of the restrict mode of update_qos for one session.

    The cell must be the bottleneck of the protected UE and the AMBR must be able to relieve it: the measured tc verdict of the
    cell (gnb_load[g].bottleneck) rules a cell that is not congested out; unknown (nothing measured) falls back to the offered
    rate against the model capacity (fail-open). Only downlink congestion is relieved by an AMBR (downlink_pressure)."""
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
        if bottleneck == CONGESTED:   # the uplink is what is congested: an AMBR cannot relieve it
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
    # The UPF polices uplink traffic only after it has crossed the cell.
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


def build_candidates(demands, catalog, history=(), gnb_load=None, deployable_facilities=(), ambr_ceiling_kbps=500000,
                     upf=None):
    """(candidates, excluded). candidates[0] is always hold. excluded = [dict(kind, scope, reason)].

    upf = upf_context(...) is needed for deploy_upf, steer_session and drain_upf; without it they are not offered."""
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
            if any(c["deployment"] == component for c in recent_choices(history[-2:], "scale_nf", 2)):
                blocked = "scale attempted in one of the last two decisions"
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
                if "bottleneck" in current or "bottleneck" in o:  # tc evidence beside the model; it does not choose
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
                    continue  # not a clear gain; too common to list as excluded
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
        """The UPF's utilization if the UE's started demands were served by it (None without a capacity)."""
        return ((loads.get(upf_id) or {}).get("ifMoved") or {}).get(ue)

    # A UPF that the offered rate puts over its capacity but tc measures as not congested is not relieved.
    for upf_id, load in sorted(loads.items()):
        if load.get("capacityMbps") and load.get("bottleneck") == NOT_CONGESTED and (load.get("utilization") or 0) > UPF_OVERLOAD:
            for kind in ("steer_session", "deploy_upf"):
                if kind in catalog:
                    excluded.append(dict(kind=kind, scope=upf_id, reason=not_congested_upf_reason(upf_id, load)))

    def with_app(demand, upf_id):
        """(option, modelRttMsWithApp) of a UPF for this demand: the UE's applications move to the UPF's site too."""
        option = upf_option(demand, upf_id)
        return option, (option or {}).get("modelRttMsWithApp")

    budget = upf.get("budget")

    def site_room(option, ue=None):
        """None when the UPF's site can take the UE's applications, else the reason it cannot (their count, and with the
        budget view their Pod requests against the site's CPU and memory budget)."""
        if not option.get("appSiteAllowed"):
            return f"site {option.get('appSite')} allows no application"
        free, need = option.get("appSiteFree"), option.get("appsToMove") or 0
        if free is not None and free < need:
            return f"site {option.get('appSite')} has {free} free application places, {need} needed"
        if budget is not None and ue is not None and option.get("upfId") != upf.get("shared"):
            return move_room(budget, option.get("appSite"), [dict(demands[k], demandId=k) for k in by_ue.get(ue, [])])
        return None

    def relief_beneficiaries(slot_id):
        """(beneficiaries, overloaded UPF of the first, exclusion reasons): the UEs of overloaded UPFs that would fit the absent
        slot at or below UPF_TARGET_MAX with their application beside it (one of them moves per decision)."""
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
        """The steer_session that takes this UE off an overloaded UPF (purpose relief), None when there is none; the targets that
        do not qualify are listed as excluded."""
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
                if after is not None and after > UPF_OVERLOAD:  # not for latency: a move never overloads the target UPF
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
                relief[1]["purposes"] = ["relief", "latency"]    # one move that serves both: the latency path may take it too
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
            # Sessions the SMF lists that no running demand explains (left over from an earlier scenario): drain frees them.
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
    """The reason a restrict-mode update_qos may not run now, None when it may.

    priority_of = {demandId: priority} and cell_utilization = {gnbId: utilization} at dispatch; without them it is refused (fail
    closed). That a protected demand still misses its target cannot be re-checked here: the rows carry no verdict (reattach and
    the other candidates do not re-check the miss either)."""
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
    """The reason a UPF action may not run on the load at dispatch, None when it may (upf_load = access_options.upf_loads of the
    dispatch-time rows, re-read with tc for a relief). A relief needs its UPF still overloaded; a steer must not push the target
    over UPF_OVERLOAD (UPF_TARGET_MAX for a relief); a drain must not push the shared UPF over it."""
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
    """None when the candidate may still be executed on the dispatch-time rows, else the reason it may not.

    upf_slots = the slot registry's view {slotId: dict(state, accepting)} at dispatch; default_upf = the shared UPF id;
    app_sites = {site: admissionBudget.maxApplicationInstances} of every site and home_site = the default application site, which
    steer_session (the applications follow the UPF) and drain_upf (they go back) need. priority_of = {demandId: priority} and
    cell_utilization = {gnbId: utilization} at dispatch are needed by the restrict mode of update_qos only. upf_load =
    {upfId: load} (access_options.upf_loads) at dispatch is checked by the UPF actions when given (see validate_upf_load).
    budget = site_budget.budget_view at dispatch: deploy_upf, steer_session and place_application must fit the Pod requests of
    the site (CPU and memory) as well; an unknown request or usage refuses."""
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
        """The reason the UE's applications cannot move to this site now, None when they can."""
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
