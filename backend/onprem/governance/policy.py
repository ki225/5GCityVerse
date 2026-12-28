from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.scenarios.assurance import assurance
from backend.onprem.governance.managed_actions import ACTION_FIELDS
from backend.onprem.intents.planning.management_tasks import unverified


def _decline(status, reason, detail):
    raise ApplicationError(status, "policy." + reason, detail)


def _check_experiment(body, current, demands):
    try:
        definition = body["cityScenarioDefinition"]
        run, revision = definition["scenarioRunId"], definition["scenarioRevision"]
        goals = body["managementGoals"]
        if type(goals) is not dict or goals.get("allowScaling") is not True:
            _decline(403, "scaling_not_authorized", "管理目標未允許調整 NF 副本")
        report = current["managementReport"]
        if (not body.get("intentId") or report.get("intentId") != body["intentId"]
                or report["roundId"] != run or report["revision"] != revision
                or current["startupReceipt"]["scenarioRevision"] != revision):
            _decline(409, "stale_run", "實驗回合或版本已變更")
        if (report["baseline"] or {}).get("status") not in ("met", "violated"):
            _decline(409, "baseline_unavailable", "尚無有效的基準量測")
        if unverified(demands, assurance(current, body.get("qualityTargets", {}))):
            _decline(409, "stale_evidence", "部分需求的量測已過期或缺漏")
        decisions = current.get("aiDecisions") or [{}]
        if any(d.get("measurementState") == "awaiting_interval" for d in decisions):
            _decline(409, "verification_pending", "前一次調整尚未完成驗證")
        if decisions[-1].get("trigger") != "automatic":
            _decline(403, "not_automatic", "實驗進行中僅允許自動決策")
        if policy := goals.get("qosPolicy"):
            # The secondary grant cannot be used while the PCC policy is active or uncertain.
            qos = report.get("qosPolicy") or {}
            proof = qos.get("restored") or {}
            if (policy.get("allowPathTrial") is not True or policy != qos.get("requested")
                    or qos.get("status") != "restored" or proof.get("status") != "revoked"
                    or not all(proof.get(k) is True for k in ("verified", "pcfConfirmed", "upfVerified"))
                    or not qos.get("pathTrialReady") or len(decisions) != 1):
                _decline(403, "path_trial_not_authorized", "尚未驗證撤銷結果或無後續路徑試用授權")
        plan = decisions[-1].get("taskPlan") or {}
        if current.get("automaticDecisions", 0) > goals["maxDecisions"]:
            _decline(409, "decision_limit", "已達本次實驗的決策上限")
        if (plan.get("intentId") != body["intentId"] or plan.get("scenarioRunId") != run or plan.get("scenarioRevision") != revision
                or (plan.get("action") or {}).get("allowed") is not True):
            _decline(409, "plan_blocked", "目前的任務計畫不允許調整 NF 副本")
    except (KeyError, TypeError, AttributeError):
        _decline(409, "invalid_state", "實驗狀態不完整")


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

    if "managementGoals" in body:
        _check_experiment(body, current, demands)
        return dict(agentId=agent_id, requiresApproval=False, affectedDemands=affected,
                    reason="experiment_preauthorized")

    reason = "infrastructure_change"
    for previous in current.get("aiDecisions", []):
        if previous.get("measurementState") != "awaiting_interval":
            continue
        if (set(previous.get("targets", {})) - set(previous.get("comparisons", {}))).intersection(affected):
            reason = "verification_pending"
    return dict(agentId=agent_id, requiresApproval=True, affectedDemands=affected, reason=reason)
