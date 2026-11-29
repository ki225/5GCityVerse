"""Bound native scenario execution and identify owned cancellation requests."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict
from uuid import uuid4
import asyncio
import time
from contextvars import ContextVar
from contextlib import contextmanager
from dataclasses import dataclass
from threading import local
from backend.onprem.core.errors import ContractError


class MutationAuthority:
    """Borrow the controller's lifetime lock; never introduce a substitute gate."""
    def __init__(self, lock):
        self.lock = lock
        self._thread = local()

    @contextmanager
    def enter(self):
        if not self.lock.locked():
            raise EvidenceConflict('Native execution requires the controller mutation fence')
        previous = getattr(self._thread, 'authorized', False)
        self._thread.authorized = True
        try:
            yield
        finally:
            self._thread.authorized = previous

    @contextmanager
    def guard(self):
        if not self.lock.locked() or not getattr(self._thread, 'authorized', False):
            raise EvidenceConflict('Native teardown requires the existing controller mutation fence')
        yield


def action(kind, **details):
    from backend.onprem.core.time_codec import timestamp
    return {"id": str(uuid4()), "kind": kind, "requested": True,
            "accepted": False, "installed": False, "effectVerified": False,
            "requestedAt": timestamp(), **details}


async def drain_task(task, *, on_cancel=None):
    """Caller cancellation never releases ownership before its worker finishes."""
    interrupted = False
    while True:
        try:
            value = await asyncio.shield(task)
            break
        except asyncio.CancelledError:
            if task.cancelled():
                raise
            if not interrupted and on_cancel is not None:
                on_cancel()
            interrupted = True
    if interrupted:
        raise asyncio.CancelledError()
    return value


async def run_blocking(callback, *args, on_cancel=None, **kwargs):
    return await drain_task(asyncio.create_task(asyncio.to_thread(callback, *args, **kwargs)),
                            on_cancel=on_cancel)


async def bounded_workers(values, operation, *, concurrency, before_each=None):
    """One consistency cohort: stop dispatch on failure and drain started work."""
    if type(concurrency) is not int or not 1 <= concurrency <= 8:
        raise ValueError('Worker concurrency must be within 1..8')
    pending = iter(enumerate(values))
    results = [None] * len(values)
    stopped = False

    async def worker():
        nonlocal stopped
        while not stopped:
            try:
                index, value = next(pending)
            except StopIteration:
                return
            try:
                if before_each is not None:
                    before_each()
                results[index] = await operation(value)
            except BaseException as error:
                results[index] = error
                stopped = True

    tasks = [asyncio.create_task(worker()) for _ in range(min(concurrency, len(values)))]
    def stop_dispatch():
        nonlocal stopped
        stopped = True
    await drain_task(asyncio.gather(*tasks), on_cancel=stop_dispatch)
    for result in results:
        if isinstance(result, BaseException):
            raise result
    return results


async def observe_until(read, *, remaining, retryable, waiting, retrying,
                        before_read, interval, exhausted=TimeoutError):
    """Recheck evidence in one original budget; this port never retries writes."""
    while True:
        before_read()
        if remaining() <= 0:
            raise exhausted()
        try:
            value = await read()
            before_read()
            if remaining() <= 0:
                raise exhausted()
            return value
        except Exception as error:
            if not retryable(error):
                raise
            budget = remaining()
            if budget <= 0:
                raise exhausted() from error
            await waiting(error, budget)
            await asyncio.sleep(min(interval, budget))
            before_read()
            await retrying()


class ExecutionDeadlineExceeded(ContractError):
    def __init__(self):
        super().__init__('native_execution_deadline_exceeded')


@dataclass(frozen=True)
class NativeDeadline:
    wall_deadline: float
    monotonic_deadline: float
    clock: object
    monotonic: object

    @classmethod
    def at(cls, wall_deadline, *, clock=time.time, monotonic=time.monotonic):
        from backend.onprem.domain.intents.contracts import finite
        finite(wall_deadline,'native execution deadline')
        return cls(wall_deadline,monotonic()+max(0,wall_deadline-clock()),clock,monotonic)

    def remaining(self):
        return min(self.wall_deadline-self.clock(),self.monotonic_deadline-self.monotonic())


_deadlines=ContextVar('native_execution_deadlines',default=())


def current_deadline():
    return _deadlines.get()


@contextmanager
def deadline_scope(deadline, *, independent=False):
    """Cleanup explicitly receives its own budget; nested IO cannot extend one."""
    token=_deadlines.set((deadline,) if independent else (*_deadlines.get(),deadline))
    try:
        yield deadline
    finally:
        _deadlines.reset(token)


def remaining_timeout(configured_timeout):
    remaining=min((d.remaining() for d in _deadlines.get()),default=configured_timeout)
    if remaining<=0:
        raise ExecutionDeadlineExceeded()
    return min(configured_timeout,remaining)

from copy import deepcopy
import math
from uuid import UUID
from backend.onprem.core.time_codec import seconds
from backend.onprem.core.errors import RoundRuntimeBlocked




class OwnedRoundCancelled(RoundRuntimeBlocked):
    """A cancellation with current durable formal-drain lineage, not a guard failure."""
    def __init__(self, round_id, lease, permit):
        super().__init__('Owned traffic round cancelled')
        self.cancellation={'source':'owned-formal-round-cancel/v1','round_id':round_id,
            'lease_id':lease.lease_id,'owner_id':lease.owner_id,
            'release_operation_id':permit.release_operation_id}


class ScenarioRoundCancelled(RoundRuntimeBlocked):
    """Explicit durable scenario cancellation; grants no native drain authority."""
    def __init__(self, marker):
        super().__init__('Owned scenario round cancelled')
        self.cancellation = deepcopy(marker)


def _valid_scenario_cancel_marker(current, marker, now):
    owner = (current.get('fixedPopulation') or {}).get('owner') or current.get('requestId')
    try:
        at = seconds(marker.get('requestedAt'))
        valid = ({'schema','roundId','requestId','owner','generation','reason','accepted',
                  'requested','id','requestedAt'} <= marker.keys()
            and marker.get('schema') == 'cityverse.scenario-cancel/v1'
            and marker.get('roundId') == current.get('roundId') and marker.get('requestId') == current.get('requestId')
            and marker.get('owner') == owner and marker.get('reason') == 'explicit_scenario_cancel'
            and marker.get('accepted') is True and marker.get('requested') is True
            and isinstance(marker.get('id'), str) and str(UUID(marker['id'])) == marker['id']
            and (marker.get('generation') is None or type(marker.get('generation')) is int
                 and marker['generation'] > 0 and marker['generation'] == current.get('generation'))
            and math.isfinite(at) and 0 < at <= now + 1)
    except (ValueError, TypeError, OverflowError):
        valid = False
    return valid
