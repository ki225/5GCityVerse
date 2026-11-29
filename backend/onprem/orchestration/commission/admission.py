"""Product functions grouped by responsibility; composed by orchestration.composition.bootstrap."""
from __future__ import annotations
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import asyncio
import json
import math
import time


@dataclass
class AdmissionGate:
    """One gate per application; consumers retain the same lock for its lifetime."""
    lock: asyncio.Lock
    shutting_down: bool = False
    maintenance: bool = False

    @classmethod
    def create(cls):
        return cls(asyncio.Lock())


def operation_blockers(operations, *, terminal_states, released_reconcile_states=()):
    """Retire only the same owner's revision with a later completed release."""
    released = {}
    for operation in operations:
        if operation['kind'] == 'release' and operation['status'] == 'completed':
            identity = (operation['intent_id'], operation['owner'], operation['revision'])
            released[identity] = max(released.get(identity, float('-inf')), operation['created'])
    return [operation for operation in operations
            if operation['status'] not in terminal_states
            and not (operation['status'] in released_reconcile_states
                     and operation['kind'] == 'reconcile'
                     and released.get((operation['intent_id'], operation['owner'], operation['revision']),
                                      float('-inf')) > operation['updated'])]


_ADMISSION_PHASES = ('admission.lock_wait', 'admission.guards', 'admission.capacity_grant',
                     'admission.native_baseline', 'admission.db_reserve')


_ADMISSION_CONTEXT = ContextVar('onprem_admission_timing', default=None)


def _current_task():
    try:
        return asyncio.current_task()
    except RuntimeError:
        return None


class _AdmissionTiming:
    """Request-local fixed numeric aggregates, owned by exactly one ASGI task."""
    def __init__(self, started, owner):
        self.started, self.owner = started, owner
        self.closed, self.truncated, self.entries = False, False, {}

    def owns(self):
        return not self.closed and self.owner is not None and _current_task() is self.owner

    def add(self, phase, started, finished, failed, cancelled):
        if not self.owns():
            return
        numbers = ((finished-started)*1000, (started-self.started)*1000,
                   (finished-self.started)*1000)
        if not all(math.isfinite(value) and value >= 0 for value in numbers):
            self.truncated = True
            return
        elapsed, offset, end = numbers
        if any(value > 1e9 for value in numbers):
            self.truncated = True
        elapsed, offset, end = (min(value, 1e9) for value in numbers)
        entry = self.entries.get(phase)
        if entry is None:
            entry = dict(phase=phase, count=0, totalMs=0., minMs=elapsed, maxMs=elapsed,
                         firstStartOffsetMs=offset, lastFinishOffsetMs=end,
                         failedCount=0, cancelledCount=0)
            self.entries[phase] = entry
        if entry['count'] >= 1024:
            self.truncated = True
            return
        entry['count'] += 1
        total = entry['totalMs'] + elapsed
        self.truncated = self.truncated or total > 1e9
        entry['totalMs'] = min(total, 1e9)
        entry['minMs'], entry['maxMs'] = min(entry['minMs'],elapsed), max(entry['maxMs'],elapsed)
        entry['lastFinishOffsetMs'] = end
        entry['failedCount'] += int(failed)
        entry['cancelledCount'] += int(cancelled)

    def close(self):
        self.closed, self.owner = True, None
        rows = [{key:round(value,3) if type(value) is float else value for key,value in
                 self.entries[phase].items()} for phase in _ADMISSION_PHASES if phase in self.entries]
        if len(json.dumps(rows,separators=(',',':'),allow_nan=False).encode()) > 4096:
            rows, self.truncated = [], True
        return dict(admissionSpans=rows, admissionSpansTruncated=self.truncated)


class admission_span:
    """No-op outside the original HTTP task, including inherited child/thread context."""
    def __init__(self, phase):
        self.phase, self.state, self.done = phase, None, False

    def __enter__(self):
        try:
            state = _ADMISSION_CONTEXT.get()
            if (type(self.phase) is str and self.phase in _ADMISSION_PHASES
                    and state is not None and state.owns()):
                self.state, self.started = state, time.perf_counter()
        except Exception:
            pass
        return self

    def finish(self, error_type=None):
        if self.done:
            return
        self.done = True
        try:
            if self.state is not None and self.state.owns():
                cancelled = error_type is not None and issubclass(error_type,asyncio.CancelledError)
                self.state.add(self.phase,self.started,time.perf_counter(),
                               error_type is not None and not cancelled,cancelled)
        except Exception:
            pass  # Diagnostics cannot mask the original error/cancellation.

    def __exit__(self, error_type, error, traceback):
        self.finish(error_type)
        return False


@asynccontextmanager
async def timed_admission_lock(lock):
    with admission_span('admission.lock_wait') as waiting:
        async with lock:  # Preserve the original lock's enter/exit/cancellation behavior.
            waiting.finish()
            yield


async def scenario_admission(context):
    """Read-only prequeue wiring, never workload/flow or execution readiness."""
    authority = getattr(context, 'city_demand_authority', None)
    commissioned = getattr(authority, 'commissioned', None)
    try:
        configured = callable(commissioned) and await asyncio.to_thread(commissioned) is True
    except Exception:
        configured = False
    if not configured:
        return {'configured': False, 'reasonCode': 'infrastructure.not_configured'}
    coordinator = getattr(context, 'round_coordinator', None)
    resources = getattr(coordinator, 'resources', None)
    model = getattr(context, 'city_model_service', None)
    commands = getattr(context, 'scenario_service', None)
    capabilities = getattr(coordinator, 'capabilities', None)
    configured = (getattr(context, 'bootstrap_commission', None) is not None
        and callable(getattr(model, 'validate_scenario_references', None))
        and callable(getattr(context, 'city_observation_capture', None))
        and callable(getattr(commands, 'start', None))
        and callable(getattr(coordinator, 'start', None))
        and type(capabilities) is dict and capabilities.get('start') is True
        and getattr(resources, 'city_context', None) is context
        and callable(getattr(resources, 'start_city_scenario', None)))
    return {'configured': configured,
            'reasonCode': None if configured else 'scenario.city_runtime_unavailable'}

