"""Validate the policy for a new round."""
from backend.onprem.core.errors import ApplicationError, ContractError

DEFAULT_DECISION_POLICY = "negotiate"
REMOVED_POLICIES = ("ai", "rule", "hold", "greedy", "hybrid", "proactive")


def executable_policy(value):
    """Validate the submitted decision policy."""
    if value == DEFAULT_DECISION_POLICY:
        return DEFAULT_DECISION_POLICY
    if value in REMOVED_POLICIES:
        raise ApplicationError(422, "scenario.policy_removed", f"決策策略 {value} 已移除,請改用 negotiate 建立新的一輪")
    raise ContractError("decisionPolicy must be " + DEFAULT_DECISION_POLICY)
