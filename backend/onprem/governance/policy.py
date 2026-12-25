from backend.onprem.core.errors import ApplicationError
from backend.onprem.governance.managed_actions import ACTION_FIELDS


def _decline(status, reason, detail):
    raise ApplicationError(status, "policy." + reason, detail)


def evaluate(registry, catalog, body, current, action, *, allowed_actions=None, allowed_ues=None):
    kind = action.get("kind") if type(action) is dict else None
    if type(kind) is not str or kind not in ACTION_FIELDS:
        _decline(403, "unknown_action", "The action is not recognized")
    fields = ACTION_FIELDS[kind]
    if set(action) != {"kind", *fields} or any(
        type(action[name]) is not expected or (expected is str and not action[name])
        or (expected is int and action[name] < 0)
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

    affected = [key for key in demands if rows[key].get("trafficStarted") or rows[key].get("resumeTraffic")]
    if allowed_ues is not None and not {d["ueId"] for d in demands.values()} <= set(allowed_ues):
        _decline(403, "ue_not_allowed", "The action affects devices outside the permitted scope")

    reason = "infrastructure_change"
    for previous in current.get("aiDecisions", []):
        if previous.get("measurementState") != "awaiting_interval":
            continue
        if (set(previous.get("targets", {})) - set(previous.get("comparisons", {}))).intersection(affected):
            reason = "verification_pending"
    return dict(agentId=agent_id, requiresApproval=True, affectedDemands=affected, reason=reason)
