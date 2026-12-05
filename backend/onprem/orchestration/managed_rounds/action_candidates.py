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
MIN_RTT_GAIN = 0.10  # place_application, steer_session and deploy_upf must lower the model RTT by at least 10%
HOST_PRESSURE_LIMIT = 20.0  # deploy_upf is not offered while the host's CPU pressure (percent) is at or above this
DRAIN_COOLDOWN = 2  # deploy_upf is not offered right after one of the last N decisions drained a slot
MIN_SLOT_DECISIONS = 3  # a deployed slot is not drained before this many decisions followed its deployment
UPF_KINDS = ("deploy_upf", "steer_session", "drain_upf")
DRAINABLE_SLOT_STATES = ("accepting", "draining")
POLICED_PERCENT = 2.0  # update_qos is offered when the UPF shows the session QER dropping at least this share
QOS_LEVELS = (1, 2)  # AMBR levels as multiples of the session's floor (its offered traffic with headroom)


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


def upf_context(registry_view, compiled, core, shared, smf_sessions=None):
    """The core-side facts upf candidates need: slot states, per-site CPU use against the admission budget, host pressure."""
    sites = {}
    city = (compiled or {}).get("city") or {}
    used = (core or {}).get("sites") or {}
    for slot in (registry_view or {}).values():
        site = slot["site"]
        budget = ((city.get("sites") or {}).get(site) or {}).get("admissionBudget") or {}
        sites[site] = dict(budgetMillicores=budget.get("cpuMillicores"),
                           usedMillicores=round(((used.get(site) or {}).get("cpuCores") or 0) * 1000))
    pressure = ((core or {}).get("host") or {}).get("cpuPressurePercent")
    # smf_sessions = {slotId: [UE id (or supi) of each session the SMF lists on the slot]}
    return dict(shared=shared, slots=dict(registry_view or {}), sites=sites, hostCpuPressurePercent=pressure,
                smfSessions=dict(smf_sessions or {}))


def recent_choices(history, kind, count):
    """Choices of the last `count` applied decisions of this kind, newest first."""
    applied = [d for d in history if d.get("applied") and (d.get("choice") or {}).get("kind") == kind]
    return [d["choice"] for d in applied[-count:]][::-1]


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

    slots = upf.get("slots") or {}
    shared = upf.get("shared")

    def with_app(demand, upf_id):
        """(option, modelRttMsWithApp) of a UPF for this demand: the UE's applications move to the UPF's site too."""
        option = upf_option(demand, upf_id)
        return option, (option or {}).get("modelRttMsWithApp")

    def site_room(option):
        """None when the UPF's site can take the UE's applications, else the reason it cannot."""
        if not option.get("appSiteAllowed"):
            return f"site {option.get('appSite')} allows no application"
        free, need = option.get("appSiteFree"), option.get("appsToMove") or 0
        if free is not None and free < need:
            return f"site {option.get('appSite')} has {free} free application places, {need} needed"
        return None

    if "deploy_upf" in catalog and slots:
        drained = any((d.get("choice") or {}).get("kind") == "drain_upf" for d in list(history)[-DRAIN_COOLDOWN:] if d.get("applied"))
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
                (blocked if site_room(via) else helped).append(entry)
            site = (upf.get("sites") or {}).get(slot["site"]) or {}
            budget, used = site.get("budgetMillicores"), site.get("usedMillicores") or 0
            need = slot.get("requestsCpuMillicores") or 0
            if drained:
                why = f"a slot was drained by one of the last {DRAIN_COOLDOWN} decisions"
            elif not helped and blocked:
                why = (f"{slot['site']} cannot take the applications of the UEs it would help: "
                       + site_room(with_app(demands[blocked[0]['demandId']], slot_id)[0]))
            elif not helped and any(running(d) and rtt_missed(d) and (upf_option(d, slot_id) or {}).get("appSiteAllowed") is False
                                    for d in demands.values()):
                why = f"site {slot['site']} allows no application, so a UE cannot have its application beside the slot"
            elif not helped:
                why = (f"no running UE misses its RTT target and would be at least {MIN_RTT_GAIN:.0%} faster with "
                       f"its application at {slot['site']} (modelRttMsWithApp through {slot_id})")
            elif budget is not None and used + need > budget:
                why = f"site {slot['site']} CPU budget: {used}m in use + {need}m requested > {budget}m"
            elif pressure is not None and pressure >= HOST_PRESSURE_LIMIT:
                why = f"host CPU pressure {pressure:g}% is at or above {HOST_PRESSURE_LIMIT:g}%"
            else:
                why = None
            if why:
                excluded.append(dict(kind="deploy_upf", scope=slot_id, reason=why))
                continue
            add("deploy_upf", dict(slot=slot_id), None,
                dict(slot=slot_id, site=slot["site"], tier=slot.get("tier"), beneficiaries=helped,
                     requestsCpuMillicores=need, applicationsMoveTo=slot["site"],
                     siteBudgetUtilization=round((used + need) / budget, 3) if budget else None),
                "a new UPF Pod on the shared host (CPU and memory), about 60-120 s; UEs need a steer_session (which also "
                "moves their applications to the slot's site) to use it")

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
                room = site_room(o)
                if room:
                    excluded.append(dict(kind="steer_session", scope=ue, reason=f"{o['upfId']}: " + room))
                    continue
                usable.append(o)
            if not usable:
                continue
            best = min(usable, key=lambda o: (o["modelRttMsWithApp"], o["upfId"]))
            faster = now.get("modelRttMs") is not None and best["modelRttMsWithApp"] <= now["modelRttMs"] * (1 - MIN_RTT_GAIN)
            if not (faster or leaving):
                if missed:
                    excluded.append(dict(kind="steer_session", scope=ue,
                                         reason=f"{best['upfId']} would not be faster than {now['upfId']} with the application beside it "
                                                f"({best['modelRttMsWithApp']:g} ms vs {now.get('modelRttMs')} ms)"))
                continue
            add("steer_session", dict(demandId=live[0], upf=best["upfId"]), ue,
                dict(upfNow=now["upfId"], upf=best["upfId"], toSlot=best["upfId"] in slots,
                     modelRttMsNow=now.get("modelRttMs"), modelRtt=best.get("modelRttMs"),
                     modelRttMs=best["modelRttMsWithApp"], modelRttMsWithApp=best["modelRttMsWithApp"],
                     applicationsMoveTo=best.get("appSite"), applicationSiteNow=lead.get("applicationSite"),
                     targetSessions=best.get("sessions"), leavesDrainingSlot=leaving),
                f"the UE's traffic pauses while its applications move to {best.get('appSite')} and it re-registers with its "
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
            back = []
            for ue, demand_id in on_slot.items():
                via, via_rtt = with_app(demands[demand_id], shared)
                back.append(dict(ueId=ue, demandId=demand_id, modelRttMsAfter=via_rtt,
                                 applicationsMoveTo=(via or {}).get("appSite")))
            # Sessions the SMF lists that no running demand explains (left over from an earlier scenario): drain frees them.
            idle = sorted({u for u in (upf.get("smfSessions") or {}).get(slot_id) or [] if u not in on_slot})
            add("drain_upf", dict(slot=slot_id), None,
                dict(slot=slot_id, sessions=len(on_slot), moveBack=back, decisionsSinceDeploy=since,
                     idleSessions=len(idle), idleUes=idle, releasedCpuMillicores=slot.get("requestsCpuMillicores")),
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
    return result, excluded


def candidate_view(candidates):
    """The decider-facing list: id, kind, parameters, expected effect, cost."""
    return [{k: c[k] for k in ("id", "kind", "params", "ueId", "expected", "cost") if k in c} for c in candidates]


def choice_of(candidate):
    return dict(kind=candidate["kind"], **candidate["params"])


def validate(candidate, rows, history, catalog, minimum_ambr, upf_slots=None, default_upf=None, app_sites=None,
             home_site=None):
    """None when the candidate may still be executed on the dispatch-time rows, else the reason it may not.

    upf_slots = the slot registry's view {slotId: dict(state, accepting)} at dispatch; default_upf = the shared UPF id;
    app_sites = {site: admissionBudget.maxApplicationInstances} of every site and home_site = the default application site, which
    steer_session (the applications follow the UPF) and drain_upf (they go back) need."""
    kind, params = candidate["kind"], candidate["params"]
    if kind == "hold":
        return None
    if kind not in catalog:
        return f"{kind} is no longer available"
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
            return "the UE was moved by a decision applied since the candidates were built"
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
    if kind == "steer_session":
        target = params["upf"]
        if row.get("upfId") == target:
            return f"the UE already uses {target}"
        if target != default_upf and not (slots.get(target) or {}).get("accepting"):
            return f"{target} no longer accepts sessions"
        if target != default_upf and app_room((slots.get(target) or {}).get("site"), row["ueId"]):
            return app_room(slots[target]["site"], row["ueId"])
        ue = row["ueId"]
        ue_of = {r["demandId"]: r["ueId"] for r in rows}
        if any(ue_of.get(c.get("demandId")) == ue
               for c in recent_choices(history, "steer_session", REATTACH_COOLDOWN)
               + recent_choices(history, "reattach_ue", REATTACH_COOLDOWN)):
            return "the UE was moved by a decision applied since the candidates were built"
    if kind == "drain_upf":
        slot = params["slot"]
        if slot == default_upf:
            return f"{slot} is the shared UPF and cannot be drained"
        if (slots.get(slot) or {}).get("state") not in DRAINABLE_SLOT_STATES:
            return f"UPF slot {slot} is not deployed any more"
        if app_sites is not None and (not home_site or home_site not in app_sites):
            return "there is no site to move the applications back to"
    if kind == "place_application" and row.get("applicationSite") == params["site"]:
        return f"the application already runs at {params['site']}"
    if kind == "update_qos":
        floor = minimum_ambr(row, rows)
        if params["uplinkKbps"] < floor or params["downlinkKbps"] < floor:
            return f"the session's offered traffic now needs at least {floor} kbps"
    return None
