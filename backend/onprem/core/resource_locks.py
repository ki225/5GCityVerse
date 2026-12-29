"""Serialize changes to shared resources."""
import asyncio
from contextlib import asynccontextmanager, contextmanager
from weakref import WeakValueDictionary

from backend.onprem.core.operation_step import operation_step


class ResourceLocks:
    def __init__(self):
        self._locks = WeakValueDictionary()
        self._claims = {}

    def locked(self, key):
        """Advisory only. Mutations must still use hold()."""
        lock = self._locks.get(key)
        return lock is not None and lock.locked()

    @asynccontextmanager
    async def hold(self, key, timeout=60):
        lock = self._locks.setdefault(key, asyncio.Lock())
        with operation_step(f'lock {key}'):
            try:
                async with asyncio.timeout(timeout):
                    await lock.acquire()
            except TimeoutError:
                raise TimeoutError(f'Timed out waiting for {key}') from None
        try:
            yield
        finally:
            lock.release()

    @contextmanager
    def claim(self, key, amount):
        """Reserve shared capacity for this operation."""
        before = [held for other, held in self._claims.values() if other == key]
        token = object()
        self._claims[token] = key, amount
        try:
            yield before
        finally:
            del self._claims[token]
