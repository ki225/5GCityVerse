"""Admissible changes of one decision round.

The model and the rule baseline choose one candidate by its id; neither writes action parameters. Deterministic code
decides what is allowed: every candidate carries the parameters the executor needs, its expected effect (latency and
cell-capacity model, PFCP usage reports) and its cost. Changes that are never offered, and changes ruled out this round,
are listed with the reason so the round record shows why an option was missing. validate() re-checks the chosen
candidate against the round state at dispatch, just before anything is executed.
"""

HOLD_ID = "H"
# Never offered to a decider: they stop service the scenario asked for, or have no observation that says when they help.
NEVER_OFFERED = {
    "remove_application": "stops a requested service",
    "stop_service_flows": "stops requested traffic",
    "scale_nf": "no control-plane load observation says when it helps",
}
OVERLOAD = 1.0  # cell utilization above this saturates the shared cell
REATTACH_COOLDOWN = 2  # a UE moved by one of the last N applied decisions is not moved again (no A -> B -> A)
PLACEMENT_COOLDOWN = 2
MIN_RTT_GAIN = 0.10  # place_application must lower the model RTT by at least 10%
POLICED_PERCENT = 2.0  # update_qos is offered when the UPF shows the session QER dropping at least this share
QOS_LEVELS = (1, 2)  # AMBR levels as multiples of the session's floor (its offered traffic with headroom)


def rtt_target(demand):
    metrics = (demand.get("windowQos") or {}).get("metrics") or []
    return next((m["target"] for m in metrics if m.get("key") == "rtt_p95" and m.get("target") is not None), None)


def running(demand):
    return demand.get("trafficStarted") is not False and demand.get("state") != "failed"


def recent_choices(history, kind, count):
    """Choices of the last `count` applied decisions of this kind, newest first."""
    applied = [d for d in history if d.get("applied") and (d.get("choice") or {}).get("kind") == kind]
    return [d["choice"] for d in applied[-count:]][::-1]


def build_candidates(demands, catalog, history=(), gnb_load=None, deployable_facilities=(), ambr_ceiling_kbps=500000):
    """(candidates, excluded). candidates[0] is always hold. excluded = [dict(kind, scope, reason)]."""
    gnb_load = gnb_load or {}
    result = [dict(id=HOLD_ID, kind="hold", params={}, expected="no change", cost="none")]
    excluded = [dict(kind=kind, scope="all", reason=reason) for kind, reason in NEVER_OFFERED.items() if kind in catalog]

    def add(kind, params, ue, expected, cost):
        result.append(dict(id=f"C{len(result)}", kind=kind, params=params, ueId=ue, expected=expected, cost=cost))

    by_ue = {}
    for demand_id, d in sorted(demands.items()):
        by_ue.setdefault(d.get("ueId"), []).append(demand_id)

    if "reattach_ue" in catalog:
        moved = {demands[c["demandId"]]["ueId"] for c in recent_choices(history, "reattach_ue", REATTACH_COOLDOWN)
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
            for o in options:
                moved_util = o.get("utilizationIfMoved")
                if o.get("current") or not o.get("eligible") or moved_util is None:
                    continue
                why = None
                if moved_util > OVERLOAD:
                    why = f"would overload {o['gnbId']} (utilization {moved_util:g})"
                elif now is not None and moved_util >= now:
                    why = f"{o['gnbId']} would not be lighter than the current gNB ({moved_util:g} >= {now:g})"
                elif limit is not None and o.get("modelRttMs") is not None and o["modelRttMs"] > limit:
                    why = f"model RTT {o['modelRttMs']:g} ms at {o['gnbId']} exceeds the RTT target {limit:g} ms"
                if why:
                    excluded.append(dict(kind="reattach_ue", scope=ue, reason=why))
                    continue
                add("reattach_ue", dict(demandId=lead, gnb=o["gnbId"]), ue,
                    dict(gnbNow=access.get("currentGnbId"), utilizationNow=now, utilizationIfMoved=moved_util,
                         modelRttMsNow=current.get("modelRttMs"), modelRttMs=o.get("modelRttMs")),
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
            if usage is not None and (usage.get("policedPercent") or 0) < POLICED_PERCENT:
                excluded.append(dict(kind="update_qos", scope=demand_id,
                                     reason=f"the UPF shows no QER policing ({usage.get('policedPercent', 0):g}% dropped)"))
                continue
            for level in sorted({min(floor * n, ambr_ceiling_kbps) for n in QOS_LEVELS}):
                add("update_qos", dict(demandId=demand_id, uplinkKbps=level, downlinkKbps=level), d.get("ueId"),
                    dict(sessionAmbrKbps=level, offeredFloorKbps=floor,
                         policedPercentNow=None if usage is None else usage.get("policedPercent")),
                    "PFCP session modification on the UPF; no traffic pause")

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
    return result, excluded


def candidate_view(candidates):
    """The decider-facing list: id, kind, parameters, expected effect, cost."""
    return [{k: c[k] for k in ("id", "kind", "params", "ueId", "expected", "cost") if k in c} for c in candidates]


def choice_of(candidate):
    return dict(kind=candidate["kind"], **candidate["params"])


def validate(candidate, rows, history, catalog, minimum_ambr):
    """None when the candidate may still be executed on the dispatch-time rows, else the reason it may not."""
    kind, params = candidate["kind"], candidate["params"]
    if kind == "hold":
        return None
    if kind not in catalog:
        return f"{kind} is no longer available"
    demand_id = params.get("demandId")
    row = next((r for r in rows if r["demandId"] == demand_id), None) if demand_id else None
    if demand_id and row is None:
        return f"demand {demand_id} is no longer in the round"
    if kind in ("reattach_ue", "place_application", "update_qos") and row.get("state") == "failed":
        return f"demand {demand_id} has failed"
    if kind == "reattach_ue":
        if row.get("actualGnbId") == params["gnb"]:
            return f"the UE already uses {params['gnb']}"
        ue = row["ueId"]
        ue_of = {r["demandId"]: r["ueId"] for r in rows}
        if any(ue_of.get(c.get("demandId")) == ue for c in recent_choices(history, "reattach_ue", REATTACH_COOLDOWN)):
            return "the UE was moved by a decision applied since the candidates were built"
    if kind == "place_application" and row.get("applicationSite") == params["site"]:
        return f"the application already runs at {params['site']}"
    if kind == "update_qos":
        floor = minimum_ambr(row, rows)
        if params["uplinkKbps"] < floor or params["downlinkKbps"] < floor:
            return f"the session's offered traffic now needs at least {floor} kbps"
    return None
