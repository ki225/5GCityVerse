"""Derive negotiation facts from the round snapshot. Model answers supply decisions only."""
from math import isfinite


def number(value):
    return type(value) in (int, float) and isfinite(value)


def service_gaps(view):
    issues, protected = [], set()
    for demand_id, demand in view.demands.items():
        ue, verdict = demand.get("ueId"), demand.get("roundVerdict") or {}
        window = demand.get("windowQos") or {}
        if not ue:
            continue
        if verdict.get("state") == "met" or demand.get("priority") == "high":
            protected.add(ue)
        if window.get("stale"):
            continue
        for row in window.get("metrics") or ():
            key, value, target = row.get("key"), row.get("value"), row.get("target")
            if key not in ("rate", "rtt_p95", "loss") or not number(value) or not number(target):
                continue
            confirmed = verdict.get("state") == "not_met" and key in (verdict.get("failedMetrics") or ())
            if confirmed or row.get("met") is False:
                issues.append(dict(ueId=ue, demandId=demand_id, metric=key, value=value, target=target,
                                   gap=max(0, target - value if key == "rate" else value - target), confirmed=confirmed))
    return dict(issues=issues, protectedUeIds=sorted(protected))


def service_brief(view, gaps, answer):
    """An omitted confirmed miss stays visible. A single crossing cannot be promoted to a sustained miss."""
    levels = {(i.get("ueId"), i.get("metric")): i["severity"] for i in answer.get("issues") or ()
              if i.get("severity") in ("critical", "major", "minor")}
    protected = set(gaps["protectedUeIds"])
    protected.update(set(view.ue_ids()).intersection(answer.get("protectedUeIds") or ()))
    issues = [dict(i, severity=levels.get((i["ueId"], i["metric"]), "major") if i["confirmed"] else "minor")
              for i in gaps["issues"]]
    return dict(issues=issues, protectedUeIds=sorted(protected))


def radio_reading(view, cell):
    load = view.gnb_load.get(cell) or {}
    measured, tc = load.get("measuredUtilization"), load.get("tcMeasured") or {}
    if number(measured):
        return dict(gnbId=cell, measuredUtilization=measured)
    if number(tc.get("rateMbps")):
        return dict(gnbId=cell, rateMbps=tc["rateMbps"], windowS=tc.get("windowS"))


def radio_facts(view, candidate):
    params = candidate["params"]
    if candidate["kind"] == "deploy_gnb":
        cells = [radio_reading(view, g) for g, load in view.gnb_load.items()
                 if number(load.get("utilization")) and load["utilization"] > 1]
        if any(cells) and params.get("facility"):
            return dict(radio=[row for row in cells if row], access=dict(facility=params["facility"], requiresLaterMove=True),
                        interruption=dict(pausesTraffic=False, basis="deployment_only"))
        return
    demand = view.demands.get(params.get("demandId")) or {}
    access = demand.get("accessOptions") or {}
    options = access.get("options") or ()
    current = next((o for o in options if o.get("current") and o.get("gnbId") == access.get("currentGnbId")), {})
    other = next((o for o in options if o.get("gnbId") == params.get("gnb") and not o.get("current")), {})
    reading = radio_reading(view, current.get("gnbId"))
    if (not reading or demand.get("ueId") != candidate.get("ueId") or other.get("eligible") is not True
            or current["gnbId"] == other["gnbId"] or not number(current.get("utilization"))
            or not number(other.get("utilizationIfMoved"))):
        return
    move = dict(gnbNow=current["gnbId"], gnb=other["gnbId"], eligible=True, utilizationNow=current["utilization"],
                utilizationIfMoved=other["utilizationIfMoved"], modelRttMsNow=current.get("modelRttMs"),
                modelRttMs=other.get("modelRttMs"))
    return dict(radio=reading, access=move,
                interruption=dict(pausesTraffic=True, basis="reregistration_and_pdu_reestablishment",
                                  continuity=demand.get("continuityRequirement")))


def site_quota(view, site):
    row = (view.core.get("siteBudgets") or {}).get(site) or view.upf_sites.get(site) or {}
    if not row.get("unknown") and number(row.get("budgetMillicores")) and number(row.get("requestedMillicores")):
        return dict(site=site, **{k: row.get(k) for k in ("budgetMillicores", "requestedMillicores",
                                                       "budgetMemoryBytes", "requestedMemoryBytes")})


def core_facts(view, candidate):
    """Use logical demand IDs for session membership. Never expose a subscriber, address or PDU session number."""
    kind, params = candidate["kind"], candidate["params"]
    if kind == "scale_nf":
        facts = candidate["expected"]
        quota = site_quota(view, facts.get("site"))
        if quota and facts.get("verdict") and not facts.get("blocked"):
            return dict(controlPlane=dict(deployment=params["deployment"], verdict=facts["verdict"],
                                          replicas=facts.get("replicas")), quota=quota)
        return
    if kind in ("deploy_upf", "drain_upf"):
        slot = view.upf_slots.get(params["slot"]) or {}
        state = slot.get("state")
        quota = site_quota(view, slot.get("site"))
        if not quota or state not in (("absent",) if kind == "deploy_upf" else ("accepting", "draining")):
            return
        members = [k for k, d in view.demands.items() if d.get("upfId") == params["slot"]]
        return dict(sessionPath=dict(onSlot=members), upf=dict(upfId=params["slot"], state=state), quota=quota)
    key = params.get("demandId")
    demand = view.demands.get(key) or {}
    ue, session = demand.get("ueId"), demand.get("pduSessionId")
    upf, established = demand.get("upfId"), demand.get("pduEstablished")
    if (not ue or ue != candidate.get("ueId") or not upf or session is None
            or established is not True and not (kind == "reestablish_sessions" and established is False)):
        return
    members = [k for k, d in view.demands.items() if d.get("ueId") == ue and d.get("pduSessionId") == session]
    access = demand.get("accessOptions") or {}
    target = params.get("upf", upf)
    option = next((o for o in access.get("upfOptions") or () if o.get("upfId") == target), {})
    if kind == "steer_session" and (option.get("deployed") is not True or option.get("accepting") is not True):
        return
    load = view.upf_load.get(target) or {}
    path = dict(demandIds=members, upfId=upf, pduEstablished=established, applicationSite=demand.get("applicationSite"))
    availability = dict(upfId=target, deployed=option.get("deployed"), accepting=option.get("accepting"),
                        serving=established and target == upf, policedPercent=(demand.get("upfUsage") or {}).get("policedPercent"))
    quota = dict(capacityMbps=load.get("capacityMbps"), utilization=load.get("utilization"),
                 minimumAmbrKbps=demand.get("minimumAmbrKbps"))
    if kind == "place_application":
        quota["placement"] = site_quota(view, params.get("site"))
        if not quota["placement"]:
            return
    elif not number(quota["capacityMbps"]) and not number(quota["minimumAmbrKbps"]):
        return
    return dict(sessionPath=path, upf=availability, quota=quota)


def proposal(view, candidate, facts):
    """Derive impacted parties and targets from authoritative candidate scope, never from provider text."""
    kind, params = candidate["kind"], candidate["params"]
    expected = candidate.get("expected")
    expected = expected if isinstance(expected, dict) else {}
    affected = {candidate["ueId"]} if candidate.get("ueId") else set()
    beneficiaries = set(affected)
    if params.get("restrict") or kind == "deploy_upf":
        rows = expected.get("protects" if params.get("restrict") else "beneficiaries") or ()
        beneficiaries = {row["ueId"] for row in rows if row.get("ueId")}
    elif kind == "deploy_gnb":
        cells = {row["gnbId"] for row in facts["radio"]}
        beneficiaries = {d["ueId"] for d in view.demands.values()
                         if (d.get("actualGnbId") or d.get("expectedGnbId")) in cells}
    elif kind == "drain_upf":
        affected.update(view.demands[k]["ueId"] for k in facts["sessionPath"]["onSlot"])
        affected.update(expected.get("idleUes") or ())
    elif kind == "steer_session" and expected.get("purpose") == "relief":
        beneficiaries = set(expected.get("sharingUes") or ()) - affected
    known = set(view.ue_ids())
    beneficiaries &= known
    targets = {target["targetId"] for d in view.demands.values() if d.get("ueId") in beneficiaries
               for target in d.get("qualityTargets") or () if target.get("targetId")}
    # Operational goals (e.g. release an idle slot) do not assert any receiver SLA.
    cid = candidate["id"]
    return dict(candidateId=cid, targetIds=sorted(targets) or ["operation:" + kind],
                beneficiaryUeIds=sorted(beneficiaries), affectedUeIds=sorted(affected),
                evidenceIds=[f"{view.version}:{cid}:{key}" for key in facts])
