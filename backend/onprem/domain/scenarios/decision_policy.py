"""The decision policy of a round."""
from backend.onprem.core.errors import ApplicationError, ContractError

DEFAULT_DECISION_POLICY = "negotiate"
# Stored rounds may still carry these names: readable history, never executable again.
REMOVED_POLICIES = ("ai", "rule", "hold", "greedy", "hybrid", "proactive")
DECISION_POLICIES = (DEFAULT_DECISION_POLICY, *REMOVED_POLICIES)


def executable_policy(value):
    """The policy to run. A removed or malformed one (null included) is refused, never replaced by another one.
    Only the caller can tell an omitted key, so the caller supplies the default."""
    if value == DEFAULT_DECISION_POLICY:
        return DEFAULT_DECISION_POLICY
    if value in REMOVED_POLICIES:
        raise ApplicationError(422, "scenario.policy_removed", f"決策策略 {value} 已移除,請改用 negotiate 建立新的一輪")
    raise ContractError("decisionPolicy must be " + DEFAULT_DECISION_POLICY)
