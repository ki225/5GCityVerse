from __future__ import annotations

class ApplicationError(Exception):
    def __init__(self, status: int, code: str, detail: str, *, limits=None, body=None):
        super().__init__(detail)
        self.status = status
        self.code = code
        self.detail = detail
        self.limits = limits
        # Extra public JSON members merged into the error response (for example the latest system state).
        self.body = body


class ContractError(ValueError):
    pass


class RoundConflict(ValueError):
    pass


class IntentNotFound(LookupError):
    pass


class LocalKubernetesError(RuntimeError):
    pass


# Domain exception -> (HTTP status, error code, fixed public detail).
# The single table behind the exception handlers api.app registers: a known domain
# exception that no endpoint mapped itself answers with these, never a bare 500.
# Endpoints that map an exception on their own keep doing so (they never reach the
# handler) and must agree with this table. Subclasses use the nearest base listed.
HTTP_STATUS = {
    RoundConflict: (409, 'ROUND_CONFLICT', 'The scenario round changed; reload and retry'),
    IntentNotFound: (404, 'INTENT_NOT_FOUND', 'Intent or operation not found'),
}
