"""Demand priority levels: pure constants shared by the draft, the scenario and the decision."""

PRIORITY_LEVELS = ("high", "normal", "low")
DEFAULT_PRIORITY = "normal"
PRIORITY_RANK = {"low": 1, "normal": 2, "high": 3}


def rank(priority) -> int:
    """Ordinal of a priority; a missing or invalid value counts as normal."""
    if type(priority) is not str:
        return PRIORITY_RANK[DEFAULT_PRIORITY]
    return PRIORITY_RANK.get(priority, PRIORITY_RANK[DEFAULT_PRIORITY])
