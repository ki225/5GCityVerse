from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
from backend.onprem.domain.intents.quality_targets import is_rate_target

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
_UE_WIDE = ("reattach_ue", "reestablish_sessions")
_DISRUPTIVE = ("stop_service_flows", "remove_application", "place_application", *_UE_WIDE)
_INFRASTRUCTURE = ("deploy_gnb", "scale_nf")


def _decline(status, reason, detail):
    raise ApplicationError(status, "policy." + reason, detail)


def evaluate(registry, catalog, body, current, action, *, allowed_actions=None, allowed_ues=None,
             max_rate_kbps=None):
    kind = action.get("kind") if type(action) is dict else None
    if type(kind) is not str or kind not in ACTION_FIELDS:
        _decline(403, "unknown_action", "The action is not recognized")
    fields = ACTION_FIELDS[kind]
    if set(action) != {"kind", *fields} or any(
        type(action[name]) is not expected or (expected is str and not action[name])
        or (expected is int and action[name] < 1)
        for name, expected in fields.items()
    ):
        _decline(403, "invalid_action", "The action fields are invalid")
    if allowed_actions is not None and kind not in allowed_actions:
        _decline(403, "action_not_allowed", "The action is outside the permitted scope")
    if kind not in catalog:
        _decline(409, "action_unavailable", "The action is not currently available")
    try:
        agent_id = registry.executor_for(kind)["id"]
    except (KeyError, PermissionError):
        _decline(403, "agent_unavailable", "No active agent may execute the action")

    try:
        definition = body["cityScenarioDefinition"]
        if (current["roundId"] != definition["scenarioRunId"]
                or current["cityScenarioDefinitionDigest"] != body["cityScenarioDefinitionDigest"]):
            _decline(409, "stale_run", "The scenario round changed")
        if current["stage"] != "running":
            _decline(409, "not_running", "The scenario round is not running")
        demands = {d["demandId"]: d for d in definition["demands"]}
        rows = {r["demandId"]: r for r in current["startupReceipt"]["demands"]}
        if (not demands or len(demands) != len(definition["demands"])
                or len(rows) != len(current["startupReceipt"]["demands"])
                or set(rows) != set(demands) or any(rows[k]["ueId"] != d["ueId"] for k, d in demands.items())):
            _decline(409, "stale_population", "The demand population changed")
    except (KeyError, TypeError):
        _decline(409, "invalid_state", "The scenario state is incomplete")

    def live(key):
        row = rows[key]
        return bool(row.get("trafficStarted") or row.get("resumeTraffic")
                    or (kind in _UE_WIDE and row.get("pduEstablished")))

    if kind in _INFRASTRUCTURE:
        affected = [key for key in demands if live(key)]
        ues = {d["ueId"] for d in demands.values()}
    else:
        target = action["demandId"]
        if target not in demands:
            _decline(403, "unknown_demand", "The demand is not part of this round")
        ue = demands[target]["ueId"]
        ues = {ue}
        affected = [target]
        if kind == "update_qos":
            session = rows[target].get("pduSessionId")
            if session is None or not rows[target].get("pduEstablished"):
                _decline(409, "no_session", "The demand has no active session")
            affected = [key for key in demands if key == target or (
                demands[key]["ueId"] == ue and rows[key].get("pduSessionId") == session and live(key))]
        elif kind in _UE_WIDE:
            affected = [key for key in demands if key == target or (demands[key]["ueId"] == ue and live(key))]

    if allowed_ues is not None and not ues <= set(allowed_ues):
        _decline(403, "ue_not_allowed", "The action affects devices outside the permitted scope")
    if kind == "update_qos" and max_rate_kbps is not None and max(
            action["uplinkKbps"], action["downlinkKbps"]) > max_rate_kbps:
        _decline(403, "rate_over_budget", "The requested rate exceeds the permitted budget")
    if kind in _DISRUPTIVE and any(
            live(key) and demands[key].get("continuityRequirement") != OBSERVE_CONTINUITY for key in affected):
        _decline(403, "continuity_protected", "The action would interrupt a protected connection")

    if kind == "update_qos":
        targets = body.get("qualityTargets", {})
        required = sum(max((t["threshold"] for t in targets.get(key, []) if is_rate_target(t)), default=0)
                       for key in affected)
        if action["uplinkKbps"] * 1000 < required:
            _decline(409, "shared_rate_conflict", "The rate would violate an affected service target")
    if kind == "start_service_flows" and rows[target].get("trafficStarted"):
        _decline(409, "already_active", "Traffic is already active")
    for previous in reversed(current.get("aiDecisions", [])):
        if previous.get("measurementState") != "awaiting_interval":
            continue
        unresolved = set(previous.get("targets", {})) - set(previous.get("comparisons", {}))
        if unresolved.intersection(affected):
            return dict(agentId=agent_id, requiresApproval=True, affectedDemands=affected,
                        reason="verification_pending")
    reason = ("infrastructure_change" if kind in _INFRASTRUCTURE
              else "disruptive_action" if kind in _DISRUPTIVE
              else "shared_effect" if len(affected) > 1 else "allowed")
    return dict(agentId=agent_id, requiresApproval=reason != "allowed", affectedDemands=affected, reason=reason)
