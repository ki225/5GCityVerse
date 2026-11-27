"""Bounded diagnostics shared by observation collectors and native readers."""
from contextlib import contextmanager
from contextvars import ContextVar
import json
import logging
import time
import uuid

logger = logging.getLogger(__name__)

_TIMING_ERROR_TYPES = frozenset({
    "EvidenceUnavailable", "TimeoutError", "OSError", "HTTPError", "URLError",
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
