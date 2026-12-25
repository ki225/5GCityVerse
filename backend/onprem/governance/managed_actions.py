from backend.onprem.domain.intents.contracts import closed

ACTION_FIELDS = {
    "scale_nf": {"deployment": str, "replicas": int},
}
RETIRED_ACTIONS = frozenset({
    "start_service_flows", "stop_service_flows", "remove_application", "reestablish_sessions",
    "reattach_ue", "place_application", "update_qos", "deploy_gnb",
})

SCALABLE_NF_TYPES = frozenset({'NRF', 'AUSF', 'UDM', 'UDR', 'PCF', 'NSSF'})
STATEFUL_NF_TYPES = frozenset({'AMF', 'SMF', 'UPF'})
STATEFUL_ALTERNATIVES = {'AMF': 'resize_nf', 'SMF': 'resize_nf', 'UPF': 'resize_nf or add_upf'}

SCALE_STATEFUL_REJECTED = 'scenario.ai_scale_nf_stateful_nf_rejected'
SCALE_NF_TYPE_UNSUPPORTED = 'scenario.ai_scale_nf_nf_type_unsupported'


def scale_rejection(nf_type):
    value = str(nf_type or '').upper()
    if value in STATEFUL_NF_TYPES:
        return f'{SCALE_STATEFUL_REJECTED}:{value}:use_{STATEFUL_ALTERNATIVES[value].replace(" ", "_")}'
    if value not in SCALABLE_NF_TYPES:
        return f'{SCALE_NF_TYPE_UNSUPPORTED}:{value or "unknown"}'
    return None


def choices(catalog, demands, options, limits):
    branches = [closed({"hold": closed({})})]
    allowed = limits.get("allowed_ues")
    if "scale_nf" in catalog and (allowed is None or all(d["ueId"] in allowed for d in demands.values())):
        branches.extend(
            closed({"scale_nf": closed(dict(deployment={"type": "string", "enum": [name]},
                                            replicas={"type": "integer", "enum": list(counts)}))})
            for name, counts in sorted(options.items()) if counts)
    return {"anyOf": branches}
