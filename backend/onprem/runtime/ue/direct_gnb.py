from backend.onprem.domain.city.startup import deployed_gnb_cells, eligible_cells
from backend.onprem.runtime.ue.service_paths import serving_link
from backend.onprem.runtime.ue.gnb_deployment import ready


def available_cells(context, topology, position, services):
    cache = context.kube_cache
    if not cache or "Pod" not in cache.synced or "Pod" in cache.errors:
        return []
    policy = context.bootstrap_commission.city.definition.bootstrap
    pods = cache.list("Pod")
    live = {p["metadata"].get("labels", {}).get("app.kubernetes.io/name") for p in pods if ready(p)}
    active = [c for c in deployed_gnb_cells(topology) if c["workload"] in live
              and (link := serving_link(topology, c)) and link["targetId"] in live]
    return eligible_cells(policy, active, position, services)
