import time
from backend.onprem.core.errors import ContractError
from contextlib import contextmanager
from contextvars import ContextVar


class PlanningError(ContractError):
    pass


_current = ContextVar('intent_planning_timings', default=None)


class ReobserveBeforeWrite(ContractError):
    """Expected current-input change, with no current-plan native dispatch."""


class PlanningObservationUnavailable(ContractError):
    """Current native evidence is unavailable; changing intent cannot supply it."""


class ProposalInputExpired(ReobserveBeforeWrite):
    """Trusted pre-send gate; the model has NOT been invoked."""
    def __init__(self, reason, *, observed_at, checked_at):
        self.reason, self.observed_at, self.checked_at = reason, observed_at, checked_at
        super().__init__('proposal_input_expired')


@contextmanager
def capture():
    values={}
    token=_current.set(values)
    try:yield values
    finally:_current.reset(token)


@contextmanager
def phase(name):
    started=time.perf_counter()
    try:yield
    finally:
        values=_current.get()
        if values is not None:
            values[name]=values.get(name,0)+time.perf_counter()-started


def proposal_window(value):
    """Per-request trusted timing; never a shared last-model result."""
    values = _current.get()
    if values is not None:
        window = dict(value)
        checked = window.pop('send_checked_at',None)
        values['proposal_window'] = window
        if checked is not None:
            values['proposal_send_checked_at'] = checked


def retryable(error):
    if isinstance(error,ReobserveBeforeWrite) and str(error)=='proposal_expired_during_inference':
        return True
    if not isinstance(error,PlanningError):return False
    if 'stale_observation_or_plan' in str(error):return True
    cause=error
    for _ in range(5):
        if isinstance(cause,TimeoutError) or type(cause).__name__ in {
                'APITimeoutError','ReadTimeout','ConnectTimeout','WriteTimeout','PoolTimeout'}:
            return True
        cause=cause.__cause__
        if cause is None:break
    return False
