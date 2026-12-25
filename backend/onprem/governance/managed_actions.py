from backend.onprem.domain.city.startup import deployed_gnb_cells
from backend.onprem.domain.intents.contracts import closed

ACTION_FIELDS = {
    "start_service_flows": {"demandId": str},
    "stop_service_flows": {"demandId": str},
    "remove_application": {"demandId": str},
    "reestablish_sessions": {"demandId": str},
    "reattach_ue": {"demandId": str, "gnb": str},
    "place_application": {"demandId": str, "site": str},
    "update_qos": {"demandId": str, "uplinkKbps": int, "downlinkKbps": int},
    "deploy_gnb": {"facility": str},
    "scale_nf": {"deployment": str, "replicas": int},
}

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


def choices(catalog, demands, city, scale, facilities, limits):
    branches = [closed({"hold": closed({})})]
    allowed = limits.get("allowed_ues")
    ids = [key for key, demand in demands.items() if allowed is None or demand["ueId"] in allowed]
    active = [key for key in ids if demands[key].get("state") != "failed"]
    facilities = set(facilities).intersection(
        name for key in ids for name in demands[key].get("deployableGnbIds", facilities))
    rate = {"type": "integer", "minimum": 1, "maximum": min(500000, limits.get("max_rate_kbps", 500000))}
    fields = dict(
        demandId={"type": "string", "enum": active},
        facility={"type": "string", "enum": sorted(facilities)},
        deployment={"type": "string", "enum": sorted(name for name, nf in scale.get("deployments", {}).items()
                                                       if scale_rejection(nf) is None)},
        replicas={"type": "integer", "minimum": scale.get("min_replicas", 1), "maximum": scale.get("max_replicas", 3)},
        uplinkKbps=rate, downlinkKbps=rate,
    )
    if "reattach_ue" in catalog:
        fields["gnb"] = {"type": "string", "enum": [c["id"] for c in deployed_gnb_cells(city)]}
    if "place_application" in catalog:
        fields["site"] = {"type": "string", "enum": sorted(city["city"]["sites"])}
    for kind in catalog:
        if kind == "reattach_ue":
            for key in active:
                d = demands[key]
                targets = [g for g in d.get("eligibleGnbIds", fields["gnb"]["enum"]) if g != d.get("actualGnbId")]
                if targets:
                    branches.append(closed({kind: closed(dict(demandId=dict(type="string", enum=[key]),
                                                             gnb=dict(type="string", enum=targets)))}))
            continue
        if not active and kind != "deploy_gnb":
            continue
        params = {name: fields[name] for name in ACTION_FIELDS[kind]}
        if "demandId" not in params and len(ids) != len(demands):
            continue
        if any(field.get("enum") == [] for field in params.values()):
            continue
        branches.append(closed({kind: closed(params)}))
    return {"anyOf": branches}
