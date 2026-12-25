from backend.onprem.domain.city.startup import deployed_gnb_cells, eligible_cells
from backend.onprem.runtime.ue.service_paths import serving_link
from backend.onprem.runtime.ue.gnb_deployment import ready


def ready_upfs(slots, pods):
    names = [slot["name"] for slot in slots]
    result = []
    for slot in slots:
        found = [p for p in pods
                 if p["metadata"].get("labels", {}).get("app.kubernetes.io/name") == slot["name"]
                 and not p["metadata"].get("deletionTimestamp")
                 and p.get("status", {}).get("phase") not in ("Failed", "Succeeded")]
        if (names.count(slot["name"]) == 1 and len(found) == 1 and ready(found[0])
                and found[0]["metadata"]["labels"].get("cityverse.io/site") == slot["site"]):
            result.append(slot["name"])
    return result


def available_cells(context, topology, position, services):
    cache = context.kube_cache
    if not cache or "Pod" not in cache.synced or "Pod" in cache.errors:
        return []
    policy = context.bootstrap_commission.city.definition.bootstrap
    pods = cache.list("Pod")
    live = {p["metadata"].get("labels", {}).get("app.kubernetes.io/name") for p in pods if ready(p)}
    cells = deployed_gnb_cells(topology)
    slots = topology["city"].get("upfs")
    if slots:
        selected = ready_upfs(slots, pods)
        sessions = getattr(getattr(context, "city_observation_configuration", None), "sessions", None)
        if sessions is not None:
            selected = [name for name in selected if name in sessions["targets"]]
        cells = [dict(c, readyUpfs=selected) for c in cells]
    active = [c for c in cells if c["workload"] in live
              and (link := serving_link(topology, c)) and link["targetId"] in live]
    return eligible_cells(policy, active, position, services)
