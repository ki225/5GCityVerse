"""Offer one additional replica only for an observed, saturated, commissioned stateless NF."""
from backend.onprem.domain.intents.managed_actions import scale_rejection
from backend.onprem.runtime.resources.site_budget import room, site_of, spec_requests


def scale_options(cache, spec, compiled, core, budget, pressure_limit):
    plane = core.get("controlPlane") or {}
    pressure = (core.get("host") or {}).get("cpuPressurePercent")
    if not plane.get("available") or pressure is None or not 0 <= pressure < pressure_limit:
        return {}
    readings = {r["nf"]: r for r in plane["nfs"]}
    options = {}
    for component, entry in spec.get("deployments", {}).items():
        nf = entry.get("nfType")
        if scale_rejection(nf):
            continue
        row = readings.get(nf.lower(), {})
        if row.get("verdict") != "saturated":
            continue
        obj = cache.get("Deployment", entry["deployment"]) or {}
        desired, status = obj.get("spec", {}), obj.get("status", {})
        count = desired.get("replicas")
        if not count or row.get("pods") != count or any(status.get(k) != count for k in ("replicas", "readyReplicas", "updatedReplicas")):
            continue
        template = desired.get("template") or {}
        site = site_of(template)
        limits = (compiled["city"]["sites"].get(site) or {}).get("instanceLimits", {})
        if count >= min(spec.get("max_replicas", 3), limits.get(nf, 0)):
            continue
        try:
            cpu, memory = spec_requests(template["spec"])
        except (KeyError, ValueError):
            continue
        capacity = budget["sites"].get(site) or {}
        if not cpu or not memory or not capacity.get("budgetMillicores") or not capacity.get("budgetMemoryBytes"):
            continue
        blocked = room(budget, site, cpu, memory)
        options[component] = dict(site=site, nf=nf, replicas=count, cpuMillicores=cpu, memoryBytes=memory,
                                  throttleRatio=row.get("throttleRatio"), cpuUtil=row.get("cpuUtil"),
                                  verdict=row["verdict"], blocked=blocked)
    return options
