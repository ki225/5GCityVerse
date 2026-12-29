"""Shared list/watch view of one deployment namespace and its cluster nodes."""
import asyncio
import json
import logging
from contextlib import aclosing, asynccontextmanager
from urllib.parse import quote, urlencode

from backend.onprem.core import agent_gateway

LOG = logging.getLogger(__name__)
MAX_CONCURRENT_KUBECTL = 6
RESOURCES = {
    'Pod': ('api/v1', 'pods'), 'Service': ('api/v1', 'services'),
    'Endpoints': ('api/v1', 'endpoints'), 'Node': ('api/v1', 'nodes'),
    'Deployment': ('apis/apps/v1', 'deployments'),
    'ReplicaSet': ('apis/apps/v1', 'replicasets'),
    'StatefulSet': ('apis/apps/v1', 'statefulsets'),
}


class KubectlError(RuntimeError):
    pass


class KubectlTimeout(KubectlError):
    """The command did not finish in time; the cluster may only be busy, so callers may retry."""


class ResourceExpired(KubectlError):
    pass


# Checked in order: a definitive answer wins over any timeout wording in the same message.
_FAILURES = (
    ('rejected', ('forbidden', 'unauthorized', 'rejected', 'denied', 'x509', 'certificate')),
    ('invalid', ('invalid', 'badrequest', 'bad request')),
    ('conflict', ('conflict', 'alreadyexists', 'already exists', 'has been modified')),
    ('not_found', ('notfound', 'not found')),
    ('timeout', ('timed out', 'timeout', 'deadline exceeded')),
    ('connection', ('connection refused', 'connection reset', 'unexpected eof', 'serviceunavailable',
                    'service unavailable', 'too many requests', 'error dialing backend',
                    'unable to connect to the server')),
)
TRANSIENT_FAILURES = ('timeout', 'connection')


def failure_category(error):
    """A fixed label safe to log and show; a kubectl message may quote identities or payloads."""
    if not isinstance(error, KubectlError):
        return type(error).__name__
    message = str(error).lower()
    return next((name for name, words in _FAILURES if any(w in message for w in words)), 'command_failed')


class Kubectl:
    def __init__(self, context, namespace):
        self.namespace = namespace
        self._limit = None
        self.argv = ('kubectl', '--context', context, '--namespace', namespace)

    @asynccontextmanager
    async def process(self, *args, stdin=None):
        with agent_gateway.attempt('kubectl', args[0]):
            proc = await asyncio.create_subprocess_exec(
                *self.argv, *args, stdin=stdin, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE, limit=8 * 1024 * 1024)
            try:
                yield proc
            finally:
                if proc.returncode is None:
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass
                    await proc.communicate()

    @staticmethod
    def check(proc, stderr):
        if proc.returncode:
            message = stderr.decode(errors='replace').strip()
            if any(word in message.lower() for word in ('(expired)', 'resourceexpired', 'too old resource version', '(gone)', '410 gone')):
                raise ResourceExpired('Kubernetes resourceVersion expired')
            raise KubectlError(message[:400] or f'kubectl exited with status {proc.returncode}')

    def _shared_limit(self):
        # Created lazily inside the running loop (this object may be built outside one); rebuilt if the loop changed.
        loop = asyncio.get_running_loop()
        if self._limit is None or self._limit[0] is not loop:
            self._limit = loop, asyncio.Semaphore(MAX_CONCURRENT_KUBECTL)
        return self._limit[1]

    async def run(self, *args, document=None, timeout=20, priority=False):
        """Run one kubectl command. timeout covers the command only, never the wait for a free slot.

        priority=True (stop, delete, cleanup) skips the shared limit so a teardown is never queued behind measurement
        reads; those calls are rare, so they cannot cause the burst the limit exists to prevent.
        """
        if priority:
            return await self._run(args, document, timeout)
        async with self._shared_limit():
            return await self._run(args, document, timeout)

    async def _run(self, args, document, timeout):
        data = json.dumps(document).encode() if document is not None else None
        async with self.process(*args, stdin=asyncio.subprocess.PIPE if data else None) as proc:
            try:
                stdout, stderr = await asyncio.wait_for(proc.communicate(data), timeout)
            except TimeoutError:
                raise KubectlTimeout(f'kubectl {args[0]} timed out after {timeout:g}s') from None
            if proc.returncode and document is not None and 'kind' in document:
                # Kubernetes validation errors can quote the submitted Secret or container environment.
                kind, name = document['kind'], document['metadata']['name']
                reason = stderr.decode(errors='replace')
                code = next((r for r in ('AlreadyExists', 'Forbidden', 'Unauthorized', 'Invalid', 'NotFound',
                                        'BadRequest', 'Conflict', 'Timeout') if r in reason), 'create failed')
                raise KubectlError(f'{kind}/{name}: {code}')
            self.check(proc, stderr)
            return stdout.decode()

    async def watch(self, url):
        async with self.process('get', '--raw', url, '--request-timeout=75s') as proc:
            stderr = asyncio.create_task(proc.stderr.read())
            try:
                async for line in proc.stdout:
                    yield json.loads(line)
                await proc.wait()
                self.check(proc, await stderr)
            finally:
                stderr.cancel()
                await asyncio.gather(stderr, return_exceptions=True)


class KubeCache:
    def __init__(self, client):
        self.client = client
        self.namespace = client.namespace
        self._objects = {}
        self._tasks = []
        self._changed = asyncio.Event()
        self.version = 0
        self.errors = {}
        self.receiver_tails = {}
        self.synced = set()
        self.observe = None

    def _notify(self):
        self.version += 1
        self._changed.set()
        self._changed = asyncio.Event()

    def list(self, kind, selector=None, *, namespace=None):
        namespace = ('' if kind == 'Node' else self.namespace) if namespace is None else namespace
        return [obj for (k, ns, _, _), obj in self._objects.copy().items() if (k, ns) == (kind, namespace)
                and all(obj['metadata'].get('labels', {}).get(key) == value
                        for key, value in (selector or {}).items())]

    def get(self, kind, name, *, namespace=None, uid=None):
        ns = namespace if namespace is not None else ('' if kind == 'Node' else self.namespace)
        if uid is not None:
            return self._objects.get((kind, ns, name, uid))
        return next((obj for (k, n, key, _), obj in self._objects.copy().items()
                     if (k, n, key) == (kind, ns, name)), None)

    async def wait_for(self, predicate, timeout):
        async def wait():
            while True:
                changed = self._changed
                result = predicate(self)
                if result:
                    return result
                await changed.wait()
        return await asyncio.wait_for(wait(), timeout)

    def _key(self, kind, obj):
        meta = obj['metadata']
        return kind, meta.get('namespace', ''), meta['name'], meta['uid']

    def _event(self, kind, event):
        obj = event['object']
        action = event['type']
        if action == 'ERROR':
            if obj.get('code') == 410 or obj.get('reason') in ('Expired', 'Gone'):
                raise ResourceExpired('Kubernetes resourceVersion expired')
            raise KubectlError(obj.get('message', 'Kubernetes watch failed'))
        rv = obj['metadata']['resourceVersion']
        if action == 'BOOKMARK':
            return rv
        key = self._key(kind, obj)
        if self.observe and action in ('DELETED', 'ADDED', 'MODIFIED'):
            self.observe(kind, action, self._objects.get(key), obj)
        if action == 'DELETED':
            self._objects.pop(key, None)
        elif action in ('ADDED', 'MODIFIED'):
            for old in tuple(self._objects):
                if old[:3] == key[:3] and old != key:
                    del self._objects[old]
            obj.setdefault('kind', kind)
            self._objects[key] = obj
        else:
            raise ValueError(f'Unknown Kubernetes watch event {action}')
        self._notify()
        return rv

    async def _follow(self, kind):
        group, plural = RESOURCES[kind]
        scope = '' if kind == 'Node' else '/namespaces/' + quote(self.namespace, safe='')
        route = f'/{group}{scope}/{plural}'
        rv, delay = None, 0.25
        expired = None
        while True:
            try:
                if rv is None:
                    listing = json.loads(await self.client.run('get', '--raw', route))
                    # A list response omits each item's kind (watch events carry it); restore it so
                    # cached objects look the same whichever way they arrived.
                    for obj in listing['items']:
                        obj.setdefault('kind', kind)
                    fresh = {self._key(kind, obj): obj for obj in listing['items']}
                    rv = listing['metadata']['resourceVersion']
                    self._objects = {k: v for k, v in self._objects.items() if k[0] != kind}
                    self._objects.update(fresh)
                    if self.observe and expired is not None:
                        for key in expired.keys() - fresh.keys():
                            self.observe(kind, 'DELETED', expired[key], expired[key])
                        for key, obj in fresh.items():
                            self.observe(kind, 'MODIFIED' if key in expired else 'ADDED', expired.get(key), obj)
                        self.observe(kind, 'RESUMED', None, None)
                        expired = None
                    self.synced.add(kind)
                    self.errors.pop(kind, None)
                    self._notify()
                query = urlencode(dict(watch='true', resourceVersion=rv,
                                       allowWatchBookmarks='true', timeoutSeconds=60))
                async with aclosing(self.client.watch(route + '?' + query)) as stream:
                    async for event in stream:
                        rv = self._event(kind, event)
                        self.errors.pop(kind, None)
                        delay = 0.25
            except ResourceExpired:
                if self.observe and expired is None:
                    expired = {key: obj for key, obj in self._objects.items() if key[0] == kind}
                    self.observe(kind, 'GAP', None, None)
                self.synced.discard(kind)
                rv = None
            except (OSError, RuntimeError, ValueError, KeyError) as error:
                self.errors[kind] = str(error)
                LOG.warning('Kubernetes %s watch reconnecting: %s', kind, error)
            await asyncio.sleep(delay)
            delay = min(8, delay * 2)

    def start(self):
        if not self._tasks:
            self._tasks = [asyncio.create_task(self._follow(kind)) for kind in RESOURCES]

    async def close(self):
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        self.synced.clear()
        self._objects.clear()
        self.errors.clear()
        self._notify()
