from backend.onprem.domain.intents.city_resolution import (
    MAX_SERVICE_DEMANDS, _fail, _number, _object,
)
from backend.onprem.domain.intents.quality_targets import is_loss_target, is_rate_target, is_rtt_target
from backend.onprem.domain.scenarios.n5_app_session import GBR_FIVE_QI, PROFILE_5QI


_METRICS = {"rtt": is_rtt_target, "loss": is_loss_target, "throughput": is_rate_target}
_OBJECTIVES = ("quality", "cost", "balanced")
_QOS_TRIGGERS = ("afterBaseline", "onViolation")


def _value(metric, value, path):
    if metric == "throughput":
        valid = type(value) is int and _number(value, positive=True)
    elif metric == "loss":
        valid = _number(value) and value <= 1
    else:
        valid = _number(value, positive=True)
    if not valid:
        _fail("invalid_target_value", path)


def _qos_policy(goals, demand_ids, path):
    """Explicit user consent to one PCC rule (TS 23.503 §6.3.1) or Session-AMBR (TS 23.503 §6.4) trial.

    The closed key set, rate ceilings, triggers, demand-count and exclusivity rules are local policy.
    "onContention" is separate consent to cap one named background demand to protect another; a fixed
    controller may request only its maxKbps. An agent may also be given retryMaxKbps, explicit consent
    to one stricter second cap (PCC rule MBR, TS 23.503 §6.3.1; consent rules are local policy).
    """
    value = goals["qosPolicy"]
    contention = type(value) is dict and value.get("trigger") == "onContention"
    roles = ("targetDemandId", "protectedDemandId")
    policy = _object(value, {"profile", "maxKbps", "allowGbr", "trigger", *((*roles, "controller") if contention else ())},
                     {"retryMaxKbps", "allowPathTrial", "allowDirectRetryCap"} if contention
                     else {"gbrKbps", "agentAlternative"}, path)
    profile = policy["profile"]
    if type(profile) is not str or profile not in PROFILE_5QI or contention and profile != "data":
        _fail("invalid_qos_profile", f"{path}.profile")
    # Local consent: one explicit Non-GBR alternative (TS 23.501 §5.7.4, Table 5.7.4-1) the service AI
    # may request instead. The session limit is not a PCC rule profile (TS 23.503 §6.4).
    if "agentAlternative" in policy and (
            profile == "session" or policy["agentAlternative"] not in ("data", "interactive")
            or policy["agentAlternative"] == profile):
        _fail("invalid_qos_alternative", f"{path}.agentAlternative")
    if not contention and (type(policy["trigger"]) is not str or policy["trigger"] not in _QOS_TRIGGERS):
        _fail("invalid_qos_trigger", f"{path}.trigger")
    gbr = GBR_FIVE_QI[PROFILE_5QI[profile]]
    # GFBR/MFBR apply to GBR QoS Flows only (TS 23.501 §5.7.2.5): consent must match the profile.
    if policy["allowGbr"] is not gbr or ("gbrKbps" in policy) is not gbr:
        _fail("qos_gbr_consent_mismatch", f"{path}.allowGbr")
    rates = {}
    for key, ceiling in (("maxKbps", 100000), ("gbrKbps", 20000), ("retryMaxKbps", 100000)):
        if key in policy:
            rates[key] = _object(policy[key], {"ul", "dl"}, set(), f"{path}.{key}")
            for direction, rate in rates[key].items():
                if type(rate) is not int or not 1 <= rate <= ceiling:
                    _fail("invalid_qos_rate", f"{path}.{key}.{direction}")
                # TS 24.501 §9.11.4.12, §9.11.4.14: NAS MFBR/GFBR and Session-AMBR have
                # 16-bit values. Within the local 100 Mbps limit, 1 or 4 kbps units suffice.
                if (gbr or profile == "session") and rate > 65535 and rate % 4:
                    _fail("qos_rate_not_representable", f"{path}.{key}.{direction}")
    if gbr and any(rates["gbrKbps"][d] > rates["maxKbps"][d] for d in ("ul", "dl")):
        _fail("qos_gbr_exceeds_maximum", f"{path}.gbrKbps")
    if contention:
        if type(policy["controller"]) is not str or policy["controller"] not in ("fixed", "agent"):
            _fail("invalid_qos_controller", f"{path}.controller")
        # Local policy: a second cap needs an agent with a decision left for it, and must tighten both directions.
        if "retryMaxKbps" in rates:
            if policy["controller"] != "agent" or goals["maxDecisions"] < 2:
                _fail("qos_retry_requires_agent_decisions", f"{path}.retryMaxKbps")
            for direction, rate in rates["retryMaxKbps"].items():
                if rate >= rates["maxKbps"][direction]:
                    _fail("qos_retry_not_stricter", f"{path}.retryMaxKbps.{direction}")
        # Local consent: the agent may request retryMaxKbps as its first cap. Agent mode and the
        # decision budget come from the retryMaxKbps checks above.
        if "allowDirectRetryCap" in policy and (
                policy["allowDirectRetryCap"] is not True or "retryMaxKbps" not in rates):
            _fail("invalid_qos_direct_retry_cap", f"{path}.allowDirectRetryCap")
        for key in roles:
            if type(policy[key]) is not str or policy[key] not in demand_ids:
                _fail("unknown_qos_demand", f"{path}.{key}")
        # Distinct known IDs imply two or more demands. UE and shared-path checks belong to runtime.
        if policy["targetDemandId"] == policy["protectedDemandId"]:
            _fail("qos_policy_requires_distinct_demands", f"{path}.protectedDemandId")
    elif len(demand_ids) != 1:
        _fail("qos_policy_requires_single_demand", path)
    if "allowPathTrial" in policy:
        # Local opt-in: only one protected-UE trial, after verified removal of the cap.
        if (policy["allowPathTrial"] is not True or policy["controller"] != "agent"
                or "retryMaxKbps" in policy or not goals["allowScaling"] or not goals["allowReconnect"]
                or goals["maxDecisions"] < 2):
            _fail("invalid_qos_path_trial", path)
    elif goals["allowScaling"] or goals["allowReconnect"]:
        _fail("qos_policy_excludes_other_changes", path)


def startup_contention(goals):
    """The one combination of pre-establishment UPF start (TS 23.501 §6.3.3) and a PCC cap (TS 23.503 §6.3.1).

    Local policy: exact consent shape only. Startup takes one decision, the cap one, its retry one more.
    """
    if type(goals) is not dict or type(policy := goals.get("qosPolicy")) is not dict:
        return False
    selection, budget = goals.get("initialUpfSelection"), goals.get("maxDecisions")
    return (goals.get("allowStartupUpf") is True and selection in ("fixed", "agent")
            and policy.get("trigger") == "onContention" and policy.get("controller") == selection
            and "allowPathTrial" not in policy
            and goals.get("allowScaling") is False and goals.get("allowReconnect") is False
            and type(budget) is int and budget >= (3 if "retryMaxKbps" in policy else 2))


def validate_management_goals(value, demand_ids):
    path = "$.managementGoals"
    goals = _object(value, {"targets", "objective", "allowScaling", "allowReconnect", "maxDecisions"},
                    {"qosPolicy", "initialUpfSelection", "allowStartupUpf"}, path)
    if type(goals["objective"]) is not str or goals["objective"] not in _OBJECTIVES:
        _fail("invalid_objective", f"{path}.objective")
    for key in ("allowScaling", "allowReconnect"):
        if type(goals[key]) is not bool:
            _fail("boolean_required", f"{path}.{key}")
    if goals["allowReconnect"] and not goals["allowScaling"]:
        _fail("reconnect_requires_scaling", f"{path}.allowReconnect")
    if type(goals["maxDecisions"]) is not int or not 1 <= goals["maxDecisions"] <= 20:
        _fail("invalid_max_decisions", f"{path}.maxDecisions")
    if "initialUpfSelection" in goals:
        # One startup strategy only. No change to already established PDU sessions.
        if (goals["initialUpfSelection"] not in ("fixed", "agent") or goals["allowScaling"]
                or "qosPolicy" in goals and not startup_contention(goals)):
            _fail("invalid_initial_upf_selection", f"{path}.initialUpfSelection")
    # Local consent: one spare UPF before establishment (UPF selection, TS 23.501 §6.3.3) and
    # re-registration of its UEs at teardown. It grants no in-round authority.
    if "allowStartupUpf" in goals and (goals["allowStartupUpf"] is not True or "initialUpfSelection" not in goals
                                       or goals["allowScaling"] or goals["allowReconnect"]):
        _fail("invalid_startup_upf", f"{path}.allowStartupUpf")
    if "qosPolicy" in goals:
        _qos_policy(goals, demand_ids, f"{path}.qosPolicy")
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
    policy = goals.get("qosPolicy")
    # Local policy (matches pcc.py): GBR and the session limit need both directions. An unresolved
    # direction is refused rather than accepted and then never applied.
    if (policy and (policy["allowGbr"] or policy["profile"] == "session")
            and any((d.get("resolvedTraffic") or {}).get("direction") != "bidirectional" for d in demands)):
        _fail("qos_policy_requires_bidirectional", "$.managementGoals.qosPolicy.profile")
    # Local policy: the direct stricter cap is only offered for a one-direction background demand.
    if (policy and "allowDirectRetryCap" in policy and (by_id[policy["targetDemandId"]].get("resolvedTraffic")
            or {}).get("direction") not in ("UL", "DL", "uplink", "downlink")):
        _fail("qos_direct_retry_requires_unidirectional", "$.managementGoals.qosPolicy.allowDirectRetryCap")
    # Local policy: the combined experiment protects one UE from another, never a UE from itself.
    if startup_contention(goals) and by_id[policy["targetDemandId"]]["ueId"] == by_id[policy["protectedDemandId"]]["ueId"]:
        _fail("qos_policy_requires_distinct_ues", "$.managementGoals.qosPolicy.protectedDemandId")
    for index, goal in enumerate(goals["targets"]):
        profile = by_id[goal["demandId"]]["resolvedQualityProfile"] or {}
        matches = [t for t in profile.get("targets", ()) if _METRICS[goal["metric"]](t)]
        if not matches:
            _fail("unsupported_measurement", f"$.managementGoals.targets[{index}].metric")
        for target in matches:
            target["threshold"] = goal["threshold"]
