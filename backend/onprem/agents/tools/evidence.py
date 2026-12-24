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
