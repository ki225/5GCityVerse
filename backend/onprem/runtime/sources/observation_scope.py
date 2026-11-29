"""Fence a native observation and its single-use dispatch cut."""
import time
import json
from copy import deepcopy
from backend.onprem.core.errors import ContractError, LocalRuntimeCaptureChanged
from contextvars import ContextVar

_read=ContextVar('native_consistency_read',default=None)


RACES=frozenset({'current_upf_registry_changed_during_observation','registered_upf_kernel_census_differs'})


def checkpoint():
    state=_read.get()
    if state is not None and state['monotonic']()>=state['deadline']:
        raise ContractError('native_consistency_original_deadline_expired')


def census_fence(value):
    """Original complete native identity is a rejection fence, never a proof cache."""
    state=_read.get()
    if state is None:return
    checkpoint()
    fields=('session_key','smContextRef','pfcpSeid','upf_id','upfEpoch','smf_boot_epoch','establishedEpoch')
    if (value.get('complete') is not True or value.get('source')!='native-smf-active-sessions'
            or not value.get('smf_boot_epoch') or not isinstance(value.get('sessions'),list)
            or not isinstance(value.get('upfs'),list)):
        raise ContractError('native_consistency_complete_census_required')
    rows=[]
    for row in value['sessions']:
        if any(row.get(k) is None or row.get(k)=='' for k in fields):
            raise ContractError('native_consistency_complete_census_required')
        rows.append({k:row[k] for k in fields})
    native=[]
    for row in value['upfs']:
        keys=('target_id','node_ip','upf_id','upf_epoch')
        if any(not row.get(k) for k in keys):raise ContractError('native_consistency_complete_census_required')
        native.append({k:row[k] for k in keys})
    sort=lambda rows:sorted(rows,key=lambda r:json.dumps(r,sort_keys=True))
    identity=dict(network_scope=value.get('network_scope'),smf_boot_epoch=value['smf_boot_epoch'],sessions=sort(rows),upfs=sort(native))
    if state['census'] is None:state['census']=deepcopy(identity)
    elif identity!=state['census']:raise ContractError('native_consistency_census_identity_changed')


def read_consistently(read,authority,*,maximum_seconds=15,monotonic=time.monotonic,on_retry=None):
    if _read.get() is not None:
        checkpoint();return read()
    from backend.onprem.runtime.scenarios.engine import remaining_timeout
    state=dict(deadline=monotonic()+remaining_timeout(min(15,maximum_seconds)),monotonic=monotonic,census=None)
    token=_read.set(state)
    try:
        def current_authority():
            value=authority();checkpoint();return value
        original=deepcopy(current_authority())
        for attempt in range(2):
            checkpoint()
            if current_authority()!=original:raise ContractError('native_consistency_authority_changed')
            try:
                result=read()
            except ContractError as error:
                if (attempt or str(error) not in RACES or state['census'] is None):raise
                if on_retry is not None:
                    try:on_retry(error)
                    except Exception:pass
                checkpoint()
                if current_authority()!=original:raise ContractError('native_consistency_authority_changed')
                continue
            checkpoint()
            if current_authority()!=original:raise ContractError('native_consistency_authority_changed')
            return result
    finally:_read.reset(token)


def _may_retry(attempt, attempts, when, deadline, monotonic):
    return (attempt < attempts and (when is None or bool(when()))
            and not (deadline is not None and monotonic() >= deadline))


def _retriable(error, retry_on):
    return retry_on(error) if callable(retry_on) and not isinstance(retry_on, type) else isinstance(error, retry_on)


def retry_unsettled_capture(call, *, attempts=2, delay=0, deadline=None, when=None,
                            monotonic=time.monotonic, sleep=time.sleep, on_retry=None,
                            retry_on=(LocalRuntimeCaptureChanged,)):
    """The one retry policy for a read-only capture the runtime changed under.

    `attempts` is the total number of calls (1 means never retry). A retry needs
    attempts left, `when()` (when given) true and `deadline` (a monotonic instant,
    when given) not reached; otherwise the error propagates unchanged. `retry_on`
    names what counts as retriable: exception classes (default: the runtime changed
    under the capture) or a predicate taking the error. `on_retry()` runs, then
    `delay` seconds pass, before the next call.
    """
    attempt = 0
    while True:
        attempt += 1
        try:
            return call()
        except Exception as error:
            if not _retriable(error, retry_on) or not _may_retry(attempt, attempts, when, deadline, monotonic):
                raise
            if on_retry is not None:
                on_retry()
            if delay:
                sleep(delay)


async def retry_unsettled_capture_async(call, *, attempts=2, delay=0, deadline=None, when=None,
                                        monotonic=time.monotonic, sleep=None, on_retry=None,
                                        retry_on=(LocalRuntimeCaptureChanged,)):
    """Awaitable twin of retry_unsettled_capture (`call` returns an awaitable)."""
    import asyncio
    sleep = asyncio.sleep if sleep is None else sleep
    attempt = 0
    while True:
        attempt += 1
        try:
            return await call()
        except Exception as error:
            if not _retriable(error, retry_on) or not _may_retry(attempt, attempts, when, deadline, monotonic):
                raise
            if on_retry is not None:
                on_retry()
            if delay:
                await sleep(delay)

from backend.onprem.core.errors import EvidenceUnavailable

from backend.onprem.domain.evidence.bootstrap import BootstrapCensus


class DispatchObservation:
    """One already-complete cut carried into the first send of this locked pass.

    This is not native-write authority: current-basis/version, native and capacity
    closing guards still run in the executor. It cannot be restored from history.
    """
    def __init__(self, owner, census, states, record, *, target=None, kind=None):
        if (type(census) is not BootstrapCensus or census.commission_digest != owner.commission.digest
                or not census.source_cut_json or not census.revision):
            raise EvidenceUnavailable('Complete same-pass dispatch source cut required')
        # Protocol completeness is deliberately false for the fully fenced cold
        # infrastructure carrier. Only its exact existing domain inspector may
        # qualify it; generic partial evidence never becomes complete here.
        observed_now = owner.clock() if callable(getattr(owner,'clock',None)) else census.observed_at
        classified = (census.inspect_infrastructure(owner.commission,now=observed_now)
                      if census.infrastructure_evidence is not None else census.inspect(owner.commission,now=observed_now))
        if classified != states:
            raise EvidenceUnavailable('Same-pass dispatch domain classifications differ')
        self.owner, self.commission, self.census = owner, owner.commission, census
        self.sealed_census, self.states, self.record = deepcopy(census), deepcopy(states), deepcopy(record)
        self.target, self.kind, self.active = target, kind, True

    def close(self):
        self.active = False

    def take(self, owner, record, *, target=None, kind=None):
        valid = (self.active and owner is self.owner and owner.commission is self.commission
                 and getattr(owner, '_dispatch_observation', None) is self
                 and record == self.record and self.census == self.sealed_census
                 and (target, kind) == (self.target, self.kind))
        self.close()
        if not valid:
            raise EvidenceUnavailable('Same-pass dispatch observation source changed or closed')
        return self.census, deepcopy(self.states)
