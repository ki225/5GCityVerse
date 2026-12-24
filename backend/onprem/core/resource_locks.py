"""Process-local locks for bootstrap, UE, application and interface mutations, and claims on the quotas they share."""
import asyncio
from contextlib import asynccontextmanager, contextmanager
from weakref import WeakValueDictionary

from backend.onprem.core.operation_step import operation_step


class ResourceLocks:
    def __init__(self):
        self._locks = WeakValueDictionary()
        self._claims = {}  # token -> (key, amount) of the actions running now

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
        """Claim `amount` of a shared quota until the block ends; gives the amounts others had claimed before.

        Nobody waits. Read the usage inside the block and add the claims given: an action that ended earlier shows in that
        reading, one still running is among the claims, and one that starts later counts this claim. So of two that only fit
        one at a time, the later one sees the earlier and is refused."""
        before = [held for other, held in self._claims.values() if other == key]
        token = object()
        self._claims[token] = key, amount
        try:
            yield before
        finally:
            del self._claims[token]
