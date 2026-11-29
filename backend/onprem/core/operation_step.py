"""Identify the innermost native wait, including cancellation by an outer deadline."""
import asyncio
from contextlib import contextmanager


@contextmanager
def operation_step(name):
    try:
        yield
    except (Exception, asyncio.CancelledError) as error:
        if not getattr(error, 'operation_step', None):
            error.operation_step = name
        raise
