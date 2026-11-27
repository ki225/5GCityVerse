"""Policy adapter errors shared by live and historical implementations."""

class PolicyBlocked(RuntimeError):
    pass

class ManagerResponseRejected(PolicyBlocked):
    """The traffic manager answered a control request with a non-200 status."""

class InvalidPolicyDecision(ValueError):
    pass
