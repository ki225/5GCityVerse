from contextvars import ContextVar
from backend.onprem.core.errors import ActuationBlocked
from contextlib import contextmanager
from copy import copy
import subprocess


_collection_deadline=ContextVar('native_nf_collection_deadline',default=None)


@contextmanager
def collection_deadline(deadline):
    previous=_collection_deadline.get()
    token=_collection_deadline.set(min(deadline,previous) if previous is not None else deadline)
    try:yield
    finally:_collection_deadline.reset(token)


class ActuationObservationUnavailable(ActuationBlocked):
    """Fixed diagnostic codes only; never include native stdout or identity."""
    def __init__(self,code,stage):
        self.code,self.stage=code,stage
        super().__init__('Native observation unavailable: '+code)


def _remaining_timeout(client,clock,stage):
    from backend.onprem.runtime.scenarios.engine import remaining_timeout
    deadline=_collection_deadline.get()
    remaining=client.timeout+2 if deadline is None else deadline-clock()
    if remaining<=0:
        raise ActuationObservationUnavailable('deadline_exhausted',stage)
    return remaining_timeout(min(client.timeout+2,remaining))


def _run(client,clock,stage,command,**kwargs):
    timeout=_remaining_timeout(client,clock,stage)
    command=[f'--request-timeout={min(client.timeout,timeout)}s'
             if arg.startswith('--request-timeout=') else arg for arg in command]
    try:
        result=client.runner(command,timeout=timeout,**kwargs)
    except subprocess.TimeoutExpired:
        raise ActuationObservationUnavailable('transport_timeout',stage) from None
    except (OSError,ConnectionError):
        raise ActuationObservationUnavailable('transport_unavailable',stage) from None
    _remaining_timeout(client,clock,stage)
    return result


def _call(client,clock,stage,*args):
    # A private client copy keeps its normal validation without mutating the
    # shared client's runner or timeout while independent targets run together.
    _remaining_timeout(client,clock,stage)
    bounded=copy(client)
    failure=[]
    def runner(command,**kwargs):
        kwargs.pop('timeout',None)
        try:return _run(client,clock,stage,command,**kwargs)
        except ActuationObservationUnavailable as error:
            failure.append(error);raise
    bounded.runner=runner
    try:
        result=bounded.call(*args)
    except ActuationObservationUnavailable:
        raise
    except Exception:
        # KubectlResourceClient deliberately sanitizes subprocess exceptions.
        if failure:raise failure[0] from None
        _remaining_timeout(client,clock,stage)
        raise ActuationObservationUnavailable('transport_unavailable',stage) from None
    _remaining_timeout(client,clock,stage)
    return result


def _name(value):
    from backend.onprem.domain.intents.contracts import resource_name_match
    if not resource_name_match(value, 253):
        raise ActuationBlocked('Invalid commissioned native resource name')
    return value
