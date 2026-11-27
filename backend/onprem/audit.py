"""Operation correlation and spans; persistence is an injected non-throwing sink."""
from contextlib import contextmanager
from contextvars import ContextVar
import time

_audit = ContextVar('intent_execution_audit', default=None)


@contextmanager
def bind(sink):
    token = _audit.set(sink)
    try:
        yield
    finally:
        _audit.reset(token)


@contextmanager
def span(kind, role, phase, tool=None):
    audit = _audit.get()
    started, clock = time.time(), time.monotonic()
    metadata = dict(kind=kind, role=role, phase=phase, tool=tool, started_at=started)
    if audit:
        audit(**metadata, status='started')
    try:
        yield
    except BaseException as error:
        if audit:
            audit(**metadata, status='cancelled' if type(error).__name__ == 'CancelledError' else 'failed',
                  ended_at=time.time(), duration_ms=round((time.monotonic()-clock)*1000, 3))
        raise
    else:
        if audit:
            audit(**metadata, status='completed', ended_at=time.time(),
                  duration_ms=round((time.monotonic()-clock)*1000, 3))


