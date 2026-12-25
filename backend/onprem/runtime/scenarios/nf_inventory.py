from collections import Counter

from backend.onprem.governance.managed_actions import SCALABLE_NF_TYPES, STATEFUL_NF_TYPES


def nf_role(labels):
    if labels.get("cityverse.io/role") in ("ran", "ue") or "cityverse.io/cell-id" in labels:
        return None
    role = labels.get("nf") or labels.get("cityverse.io/component")
    if not role and labels.get("cityverse.io/role") == "core":
        role = labels.get("app.kubernetes.io/name")
    return role


def nf_replicas(cache, sites):
    if not cache or "Deployment" not in cache.synced or "Deployment" in cache.errors:
        return None
    counts = {site: Counter() for site in sites}
    for obj in cache.list("Deployment"):
        try:
            labels = obj["spec"]["template"]["metadata"].get("labels", {})
            nf = str(nf_role(labels) or "").upper()
            if nf not in SCALABLE_NF_TYPES | STATEFUL_NF_TYPES:
                continue
            site = labels.get("cityverse.io/compute-site-id", labels.get("cityverse.io/site"))
            replicas = obj["spec"]["replicas"]
            if labels.get("cityverse.io/site", site) != site or type(replicas) is not int or replicas < 0:
                return None
            counts[site][nf] += replicas
        except (AttributeError, KeyError, TypeError):
            return None
    return counts
