"""Scale stateless NFs by one, reclaiming only confirmed additions from this round."""
from backend.onprem.core.decision_settings import SCALE_COOLDOWN, SCALE_DEFAULTS
from backend.onprem.domain.intents.managed_actions import scale_rejection
from backend.onprem.runtime.observability.control_plane_verdict import (
    ERROR_WARN, MIN_PERIODS, SLOW_BUSY, THROTTLE_BUSY, UTIL_BUSY,
)
from backend.onprem.runtime.resources.site_budget import room, site_of, spec_requests


def owns_replica(history, component, name, obj):
    """Trace consecutive, confirmed Deployment generations back to a smaller replica count."""
    meta = obj.get("metadata") or {}
    uid, generation = meta.get("uid"), meta.get("generation")
    count = (obj.get("spec") or {}).get("replicas")
    status = obj.get("status") or {}
    if (not uid or not generation or status.get("observedGeneration") != generation or not count
            or meta.get("deletionTimestamp") or status.get("availableReplicas", count) != count
            or status.get("unavailableReplicas")
            or any(status.get(k) != count for k in ("replicas", "readyReplicas", "updatedReplicas"))):
        return False
    expected = count
    for d in reversed(history or ()):
        choice = d.get("choice") or {}
        if choice.get("kind") != "scale_nf" or choice.get("deployment") != component or d.get("applied") is False:
            continue
        record = d.get("readback") or {}
        before, after = record.get("before") or {}, record.get("after") or {}
        previous = before.get("replicas")
        if (d.get("applied") is not True or record.get("deployment") != name or record.get("uid") != uid
                or record.get("generation") != generation or choice.get("replicas") != expected
                or after.get("replicas") != expected or after.get("readyReplicas") != expected
                or not previous or before.get("readyReplicas") != previous or abs(previous - expected) != 1):
            return False
        if previous < count:
            return True
        expected, generation = previous, generation - 1
    return False


def _healthy(core, nf, count, pressure_limit):
    plane = core.get("controlPlane") or {}
    row = next((r for r in plane.get("nfs") or [] if r.get("nf") == nf.lower()), {})
    pressure = (core.get("host") or {}).get("cpuPressurePercent")
    cpu, throttle = row.get("cpuUtil"), row.get("throttleRatio")
    requests, errors, slow = row.get("sbiRequests"), row.get("sbiErrorRatio"), row.get("sbiSlowRatio")
    # sbiRequests rounds to zero at low traffic even when the raw rate yielded an error ratio.
    idle = requests == 0 and errors is None and slow is None
    return (plane.get("available") and not plane.get("partialErrors") and row.get("verdict") == "ok"
            and pressure is not None and 0 <= pressure < pressure_limit and row.get("pods") == count
            and cpu is not None and 0 <= cpu * count / (count - 1) < UTIL_BUSY
            and (row.get("cfsPeriods") or 0) >= MIN_PERIODS and throttle is not None and 0 <= throttle < THROTTLE_BUSY
            and (idle or (requests is not None and requests >= 0 and errors is not None and 0 <= errors < ERROR_WARN
                          and slow is not None and 0 <= slow < SLOW_BUSY)))


def scale_options(cache, spec, compiled, core, budget, pressure_limit, history=()):
    plane = core.get("controlPlane") or {}
    pressure = (core.get("host") or {}).get("cpuPressurePercent")
    if not plane.get("available") or pressure is None or not 0 <= pressure < pressure_limit:
        return {}
    readings = {r["nf"]: r for r in plane.get("nfs") or []}
    history = history or ()
    if history and history[-1].get("phase") == "deciding":
        history = history[:-1]
    options = {}
    for component, entry in spec.get("deployments", {}).items():
        nf = entry.get("nfType")
        if scale_rejection(nf):
            continue
        row = readings.get(nf.lower(), {})
        recovery = row.get("verdict") == "ok"
        if not recovery and row.get("verdict") != "saturated":
            continue
        obj = cache.get("Deployment", entry["deployment"]) or {}
        desired, status = obj.get("spec", {}), obj.get("status", {})
        count = desired.get("replicas")
        if not count or row.get("pods") != count or any(status.get(k) != count for k in ("replicas", "readyReplicas", "updatedReplicas")):
            continue
        template = desired.get("template") or {}
        site = site_of(template)
        limits = (compiled["city"]["sites"].get(site) or {}).get("instanceLimits", {})
        if recovery:
            if (count <= max(1, spec.get("min_replicas", SCALE_DEFAULTS["min_replicas"])) or len(history) < 3
                    or any((d.get("choice") or {}).get("deployment") == component for d in history[-SCALE_COOLDOWN:])
                    or not owns_replica(history, component, entry["deployment"], obj)
                    or not all(_healthy(sample, nf, count, pressure_limit) for sample in
                               [history[-2].get("coreObservations") or {}, history[-1].get("coreObservations") or {}, core])):
                continue
        elif count >= min(spec.get("max_replicas", SCALE_DEFAULTS["max_replicas"]), limits.get(nf, 0)):
            continue
        try:
            cpu, memory = spec_requests(template["spec"])
        except (KeyError, ValueError):
            continue
        capacity = budget["sites"].get(site) or {}
        if not cpu or not memory or not capacity.get("budgetMillicores") or not capacity.get("budgetMemoryBytes"):
            continue
        blocked = None if recovery else room(budget, site, cpu, memory)
        options[component] = dict(site=site, nf=nf, replicas=count, cpuMillicores=cpu, memoryBytes=memory,
                                  throttleRatio=row.get("throttleRatio"), cpuUtil=row.get("cpuUtil"),
                                  verdict=row["verdict"], blocked=blocked)
        if recovery:
            options[component]["recovery"] = True
    return options
