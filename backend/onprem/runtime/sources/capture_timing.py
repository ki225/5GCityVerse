"""Schedule and time bounded native reads and record their failures."""
from contextlib import contextmanager
from contextvars import ContextVar
import json
import logging
import time
import uuid

logger = logging.getLogger(__name__)

_TIMING_ERROR_TYPES = frozenset({
    "EvidenceUnavailable", "EvidenceConflict", "EvidenceIntegrityFault", "TimeoutError", "OSError", "HTTPError", "URLError",
    "RemoteDisconnected", "ValueError", "TypeError", "KeyError", "AttributeError",
})

def timing_error_type(error):
    name = type(error).__name__
    if name in _TIMING_ERROR_TYPES:
        return name
    if isinstance(error, TimeoutError):
        return "TimeoutError"
    if isinstance(error, OSError):
        return "OSError"
    return "UnexpectedError"


capture_timing = ContextVar('native-city-capture-timing', default=None)


@contextmanager
def capture_phase(stage):
    """Payload-free diagnostics only; never change a deadline or source result.

    Start is emitted before IO so an externally cancelled synchronous worker
    remains identifiable even if it has not yet reached its finally block.
    """
    started = time.monotonic()
    inherited = capture_timing.get()
    capture = inherited or (uuid.uuid4().hex[:12], started)
    token = capture_timing.set(capture) if inherited is None else None
    phase_id = uuid.uuid4().hex[:12]

    def emit(state, error=None):
        try:
            now = time.monotonic()
            logger.warning('native_city_capture_timing %s', json.dumps(dict(
                observationId=capture[0], phaseId=phase_id, stage=stage, state=state,
                elapsedMs=max(0, round((now-started)*1000)),
                captureElapsedMs=max(0, round((now-capture[1])*1000)),
                errorType=timing_error_type(error) if error is not None else None), sort_keys=True))
        except Exception:
            pass  # Diagnostics cannot replace a result or an original failure.

    emit('running')
    try:
        yield
    except BaseException as error:
        emit('failed', error)
        raise
    else:
        emit('complete')
    finally:
        if token is not None:
            capture_timing.reset(token)


def timed_capture_call(stage, function, *args, **kwargs):
    with capture_phase(stage):
        return function(*args, **kwargs)

from backend.onprem.core.errors import EvidenceUnavailable
from contextvars import copy_context
from concurrent.futures import ThreadPoolExecutor

_native_cancel=ContextVar('native_device_read_cancel',default=None)
_native_phase=ContextVar('native_device_read_phase',default=None)
_native_seat=ContextVar('native_device_read_seat',default=None)

def native_checkpoint():
    from backend.onprem.runtime.scenarios.engine import remaining_timeout
    from backend.onprem.runtime.sources.observation_scope import checkpoint
    remaining_timeout(15)
    checkpoint()
    cancel=_native_cancel.get()
    if cancel is not None and cancel.is_set():
        raise EvidenceUnavailable('Native device read cancelled')

def map_native_reads(function, values):
    """Share four read seats across nested maps, without extending a budget.

    A parent waiting on a nested map lends its seat to the children. It
    takes a seat back before continuing. This avoids both nested-pool
    deadlock and multiplying native IO fan-out when sources run together.
    All submitted workers drain before a failure leaves this function.
    """
    from backend.onprem.runtime.scenarios.engine import remaining_timeout
    from threading import Event, BoundedSemaphore, Lock
    values=tuple(values)
    if not values:
        return []
    phase=_native_phase.get()
    token=None
    if phase is None:
        phase=(BoundedSemaphore(4),Event(),[],Lock())
        token=_native_phase.set(phase)
    slots,stopped,failures,failure_lock=phase
    parent=_native_seat.get()
    lent=parent is not None and parent['held']
    if lent:
        parent['held']=False
        slots.release()
    def acquire(seat):
        while True:
            if stopped.is_set():
                raise EvidenceUnavailable('Native observation phase stopped')
            native_checkpoint()
            if slots.acquire(timeout=min(.05,remaining_timeout(15))):
                seat['held']=True
                try:
                    if stopped.is_set():
                        raise EvidenceUnavailable('Native observation phase stopped')
                    native_checkpoint()
                except BaseException:
                    seat['held']=False
                    slots.release()
                    raise
                return
    def run(value):
        seat={'held':False}
        seat_token=_native_seat.set(seat)
        try:
            acquire(seat)
            result=function(value)
            # A final in-flight read may finish after cancellation or the
            # original deadline, even when no queued worker remains to
            # notice it. Never publish that read as a successful phase.
            native_checkpoint()
            return result
        except BaseException as error:
            with failure_lock:
                if not failures:failures.append(error)
                stopped.set()
            raise
        finally:
            if seat['held']:
                slots.release()
            _native_seat.reset(seat_token)
    try:
        with ThreadPoolExecutor(max_workers=min(4,len(values))) as workers:
            futures=[workers.submit(copy_context().run,run,value) for value in values]
            try:
                result=[future.result() for future in futures]
            except BaseException:
                stopped.set()
                for future in futures:future.cancel()
                # Input-order collection may encounter a cancelled sibling
                # first. Preserve the source failure that stopped the phase.
                if failures:raise failures[0]
                raise
        if lent:
            acquire(parent)
        return result
    finally:
        if token is not None:
            _native_phase.reset(token)

from threading import BoundedSemaphore
RAN_EXEC_SLOTS=BoundedSemaphore(2)

from functools import wraps
import math

_CURRENT = ContextVar('native_read_diagnostic', default=None)
_SOURCES = {'ue_read', 'ue_tun', 'oam'}
_STAGES = {'input_owner', 'epoch_preflight', 'dispatch', 'output_bound', 'wire_frame',
    'utf8_decode', 'epoch_postflight', 'deadline', 'logs_read', 'logs_validate',
    'addresses_read', 'addresses_decode', 'binding_match', 'ping_read', 'ping_decode',
    'population_check', 'pod_postflight', 'batch_wait', 'request', 'json_decode',
    'schema_validate', 'reference_join', 'reference_persist', 'context_wait',
    'boot_epoch_check', 'inventory_seal', 'context_schema'}
_KINDS = {'none', 'logs', 'addresses', 'ping', 'rtt', 'smf_health',
    'smf_inventory_open', 'amf_contexts', 'smf_context', 'smf_inventory_close'}
_ERRORS = {'EvidenceUnavailable', 'TimeoutError', 'TimeoutExpired', 'HTTPError',
    'URLError', 'RemoteDisconnected', 'ConnectionError', 'ConnectionResetError',
    'ConnectionRefusedError', 'BrokenPipeError', 'OSError', 'JSONDecodeError',
    'UnicodeDecodeError', 'ValueError', 'TypeError', 'KeyError', 'RuntimeError',
    'CancelledError', 'OperationalError'}


def stage(name, *, kind=None, deadline=None, **counts):
    """Call-site enum only; diagnostic failures cannot affect the native read."""
    try:
        current = _CURRENT.get()
        if current is None:
            return
        if name in _STAGES:
            if name != current['stage'] or kind in _KINDS and kind != current['kind']:
                now = time.monotonic()
                previous = current['stage']
                current['completed'][previous] = current['completed'].get(previous, 0.) + max(0., now-current['phaseStarted'])
                current['phaseStarted'] = now
            current['stage'] = name
        if kind in _KINDS:
            current['kind'] = kind
        if type(deadline) in (int, float) and math.isfinite(deadline):
            current['deadline'] = deadline
        for key in ('requestedCount', 'returnedCount', 'generation', 'returnCode', 'outputBytes'):
            value = counts.get(key)
            if type(value) is int and -(1 << 31) <= value < (1 << 63):
                current[key] = value
    except BaseException:
        pass


def failure(error, *, http_status=None):
    try:
        current = _CURRENT.get()
        if current is None or current.get('recorded'):
            return
        current['recorded'] = True
        now = time.monotonic()
        name = type(error).__name__
        reason = {'HTTPError': 'http_status', 'RemoteDisconnected': 'remote_disconnect',
            'JSONDecodeError': 'json_decode', 'TimeoutError': 'timeout',
            'TimeoutExpired': 'timeout', 'URLError': 'connection',
            'ConnectionResetError': 'connection', 'ConnectionRefusedError': 'connection',
            'OSError': 'connection', 'UnicodeDecodeError': 'decode'}.get(name, 'read_rejected')
        row = {'source': current['source'], 'stage': current['stage'], 'kind': current['kind'],
            'errorType': name if name in _ERRORS else 'UnexpectedError', 'reason': reason,
            'wallTimeUnixMs': round(time.time() * 1000),
            'elapsedMs': round((now-current['started']) * 1000, 3),
            'currentPhaseElapsedMs': round(max(0., now-current['phaseStarted']) * 1000, 3),
            'completedPhaseMs': {key: round(value*1000, 3) for key, value in current['completed'].items()}}
        if 'deadline' in current:
            row['remainingMs'] = round((current['deadline']-now) * 1000, 3)
        if type(http_status) is int and 100 <= http_status <= 599:
            row['httpStatus'] = http_status
        for key in ('requestedCount', 'returnedCount', 'generation', 'returnCode', 'outputBytes'):
            if key in current:
                row[key] = current[key]
        logging.getLogger('uvicorn.error').warning('native_read_failure %s', json.dumps(row, sort_keys=True, allow_nan=False))
    except BaseException:
        pass


def diagnosed(source):
    if source not in _SOURCES:
        raise ValueError('Unknown native diagnostic source')
    def decorate(function):
        @wraps(function)
        def invoke(*args, **kwargs):
            try:
                parent = _CURRENT.get()
                started = time.monotonic()
                current = {'source': source, 'stage': 'input_owner', 'phaseStarted': started, 'completed': {},
                           'kind': parent['kind'] if parent and parent['source'] == source else 'none',
                           'started': started}
                if parent and 'deadline' in parent:
                    current['deadline'] = parent['deadline']
                token = _CURRENT.set(current)
            except BaseException:
                return function(*args, **kwargs)
            try:
                return function(*args, **kwargs)
            except BaseException as error:
                failure(error)
                raise
            finally:
                try:
                    _CURRENT.reset(token)
                except BaseException:
                    pass
        return invoke
    return decorate
