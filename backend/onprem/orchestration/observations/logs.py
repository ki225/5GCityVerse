import asyncio
import logging
import time
import sqlite3
from datetime import datetime, timezone
from contextlib import suppress

from backend.onprem.core.time_codec import seconds
from backend.onprem.storage.journals.logs import sanitize


def containers(cache):
    for pod in cache.list('Pod'):
        meta = pod['metadata']
        labels = meta.get('labels', {})
        name = meta['name']
        if not (labels.get('cityverse.io/runtime') or labels.get('cityverse.io/managed-by')
                or labels.get('nf') or labels.get('cityverse.io/site')
                or labels.get('app.kubernetes.io/name', '').startswith(('free5gc-', 'gnb-', 'upf-'))):
            continue
        for container in pod.get('status', {}).get('containerStatuses', ()):
            state = container.get('state', {})
            restarts = container.get('restartCount', 0)
            if not restarts and 'running' not in state and 'terminated' not in state:
                continue
            key = meta['uid'], container['name'], restarts
            yield key, (name, 'running' in state)


async def stream(cache, archive, key, name, running, previous):
    uid, container, restarts = key
    source = name + '/' + container
    args = ['logs', name, '-c', container, '--timestamps=true']
    since = await asyncio.to_thread(archive.checkpoint, uid, container, restarts - previous)
    if since is None:
        args.append('--tail=500')
    else:
        args.append('--since-time=' + datetime.fromtimestamp(since - 1, timezone.utc).isoformat())
    if previous:
        args.append('--previous')
    elif running:
        args.append('--follow')
    if not cache.get('Pod', name, uid=uid):
        return
    async with cache.client.process(*args) as proc:
        stderr = asyncio.create_task(proc.stderr.read())
        try:
            last, index = None, 0
            async for line in proc.stdout:
                stamp, _, body = line.decode(errors='replace').rstrip().partition(' ')
                at = seconds(stamp, measurement=True)
                if at is None:
                    continue
                if not previous and running:
                    tail = cache.receiver_tails.get((uid, container))
                    if tail is not None and (
                            not tail or at > seconds(tail[-1].split(' ', 1)[0], measurement=True)):
                        tail.append(line.decode(errors='replace'))
                index = index + 1 if stamp == last else 0
                last = stamp
                origin = f'{uid}/{container}/{restarts - previous}/{stamp}/{index}'
                archive.failures.discard(sanitize(source))
                archive.put(source, body, at, previous, origin)
            if await proc.wait():
                raise RuntimeError('log stream unavailable')
        finally:
            stderr.cancel()
            await asyncio.gather(stderr, return_exceptions=True)


async def collect(cache, archive, key, name, running):
    source = sanitize(name + '/' + key[1])
    if key[2]:
        try:
            await stream(cache, archive, key, name, running, True)
        except (OSError, RuntimeError, ValueError, sqlite3.Error):
            archive.put(source, 'previous container log unavailable', time.time(), level='warning')
    delay = 2
    while True:
        try:
            await stream(cache, archive, key, name, running, False)
            archive.failures.discard(source)
            if not running:
                return
        except (OSError, RuntimeError, ValueError, sqlite3.Error):
            archive.failures.add(source)
        await asyncio.sleep(delay)
        delay = min(delay * 2, 30)


async def run_logs(context, stop):
    cache, archive = context.kube_cache, context.logs
    tasks = {}
    loggers = [logging.getLogger(n) for n in ('backend.onprem', 'uvicorn.error')]
    for logger in loggers:
        logger.addHandler(archive)
    archive.put('backend', 'backend_started', time.time())
    try:
        while not stop.is_set():
            if cache and 'Pod' in cache.synced and 'Pod' not in cache.errors:
                current = dict(containers(cache))
                archive.active = {sanitize(name + '/' + k[1]) for k, (name, _) in current.items()}
                archive.failures.intersection_update(archive.active)
                for key in set(tasks) - current.keys():
                    task = tasks.pop(key)
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                for key, (name, running) in current.items():
                    if key not in tasks or (running and tasks[key].done()):
                        tasks[key] = asyncio.create_task(collect(cache, archive, key, name, running))
            await asyncio.to_thread(archive.flush)
            with suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), 1)
    finally:
        for logger in loggers:
            logger.removeHandler(archive)
        for task in tasks.values():
            task.cancel()
        await asyncio.gather(*tasks.values(), return_exceptions=True)
        archive.put('backend', 'backend_stopped', time.time())
        await asyncio.to_thread(archive.flush)
