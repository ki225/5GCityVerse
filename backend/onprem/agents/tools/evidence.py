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
