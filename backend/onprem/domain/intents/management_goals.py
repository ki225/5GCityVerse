from backend.onprem.domain.intents.city_resolution import (
    MAX_SERVICE_DEMANDS, _fail, _number, _object,
)
from backend.onprem.domain.intents.quality_targets import is_loss_target, is_rate_target, is_rtt_target


_METRICS = {"rtt": is_rtt_target, "loss": is_loss_target, "throughput": is_rate_target}
_OBJECTIVES = ("quality", "cost", "balanced")


def _value(metric, value, path):
    if metric == "throughput":
        valid = type(value) is int and _number(value, positive=True)
    elif metric == "loss":
        valid = _number(value) and value <= 1
    else:
        valid = _number(value, positive=True)
    if not valid:
        _fail("invalid_target_value", path)


def validate_management_goals(value, demand_ids):
    path = "$.managementGoals"
    goals = _object(value, {"targets", "objective", "allowScaling", "allowReconnect", "maxDecisions"}, set(), path)
    if type(goals["objective"]) is not str or goals["objective"] not in _OBJECTIVES:
        _fail("invalid_objective", f"{path}.objective")
    for key in ("allowScaling", "allowReconnect"):
        if type(goals[key]) is not bool:
            _fail("boolean_required", f"{path}.{key}")
    if goals["allowReconnect"] and not goals["allowScaling"]:
        _fail("reconnect_requires_scaling", f"{path}.allowReconnect")
    if type(goals["maxDecisions"]) is not int or not 1 <= goals["maxDecisions"] <= 20:
        _fail("invalid_max_decisions", f"{path}.maxDecisions")
    targets = goals["targets"]
    if type(targets) is not list or len(targets) > MAX_SERVICE_DEMANDS:
        _fail("array_required", f"{path}.targets")
    seen = set()
    for index, row in enumerate(targets):
        row_path = f"{path}.targets[{index}]"
        target = _object(row, {"demandId", "metric", "threshold", "priority"}, {"limit"}, row_path)
        demand_id, metric = target["demandId"], target["metric"]
        if type(demand_id) is not str or demand_id not in demand_ids:
            _fail("unknown_target_demand", f"{row_path}.demandId")
        if type(metric) is not str or metric not in _METRICS:
            _fail("invalid_target_metric", f"{row_path}.metric")
        if (demand_id, metric) in seen:
            _fail("duplicate_target", row_path)
        seen.add((demand_id, metric))
        _value(metric, target["threshold"], f"{row_path}.threshold")
        if type(target["priority"]) is not int or not 1 <= target["priority"] <= 5:
            _fail("invalid_priority", f"{row_path}.priority")
        if "limit" in target:
            limit = target["limit"]
            _value(metric, limit, f"{row_path}.limit")
            if (limit > target["threshold"] if metric == "throughput" else limit < target["threshold"]):
                _fail("limit_stricter_than_target", f"{row_path}.limit")


def apply_management_goals(goals, demands):
    by_id = {demand["demandId"]: demand for demand in demands}
    validate_management_goals(goals, by_id)
    for index, goal in enumerate(goals["targets"]):
        profile = by_id[goal["demandId"]]["resolvedQualityProfile"] or {}
        matches = [t for t in profile.get("targets", ()) if _METRICS[goal["metric"]](t)]
        if not matches:
            _fail("unsupported_measurement", f"$.managementGoals.targets[{index}].metric")
        for target in matches:
            target["threshold"] = goal["threshold"]
