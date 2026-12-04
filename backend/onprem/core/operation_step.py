"""Identify the innermost native wait, including cancellation by an outer deadline."""
import asyncio
import logging
import time
from contextlib import contextmanager

LOG = logging.getLogger(__name__)


@contextmanager
def operation_step(name):
    try:
        yield
    except (Exception, asyncio.CancelledError) as error:
        if not getattr(error, 'operation_step', None):
            error.operation_step = name
        raise


@contextmanager
def logged_step(name, context=''):
    """operation_step that also logs the step's name and duration (INFO on success, WARNING on failure).

    context names the round and UE (e.g. 'round=sc08-x ue=ue-001') so concurrent steps can be told apart."""
    started = time.monotonic()
    suffix = f' [{context}]' if context else ''
    try:
        with operation_step(name):
            yield
    except (Exception, asyncio.CancelledError) as error:
        LOG.warning('step %s failed after %.1fs: %s%s', name, time.monotonic() - started, type(error).__name__, suffix)
        raise
    LOG.info('step %s done in %.1fs%s', name, time.monotonic() - started, suffix)
