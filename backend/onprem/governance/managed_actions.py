from backend.onprem.domain.intents.managed_actions import (
    SCALABLE_NF_TYPES, STATEFUL_NF_TYPES, scale_rejection,
)
from backend.onprem.domain.intents.contracts import closed

__all__ = ['SCALABLE_NF_TYPES', 'STATEFUL_NF_TYPES', 'scale_rejection', 'ACTION_FIELDS', 'RETIRED_ACTIONS', 'choices']

ACTION_FIELDS = {
    "scale_nf": {"deployment": str, "replicas": int},
}
RETIRED_ACTIONS = frozenset({
    "start_service_flows", "stop_service_flows", "remove_application", "reestablish_sessions",
    "reattach_ue", "place_application", "update_qos", "deploy_gnb",
})


def choices(catalog, demands, options, limits):
    branches = [closed({"hold": closed({})})]
    allowed = limits.get("allowed_ues")
    if "scale_nf" in catalog and (allowed is None or all(d["ueId"] in allowed for d in demands.values())):
        branches.extend(
            closed({"scale_nf": closed(dict(deployment={"type": "string", "enum": [name]},
                                            replicas={"type": "integer", "enum": list(counts)}))})
            for name, counts in sorted(options.items()) if counts)
    return {"anyOf": branches}
