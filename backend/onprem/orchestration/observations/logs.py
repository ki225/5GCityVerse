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


def group_pod_logs(cache, current):
    """One kubectl per running application or UE Pod. Restarts keep per-container replay."""
    for pod in cache.list('Pod'):
        meta, spec = pod['metadata'], pod['spec']
        if meta.get('deletionTimestamp'):
            continue
        uid, name = meta['uid'], meta['name']
        names = tuple(sorted(c['name'] for c in spec['containers']))
        if names == ('traffic', 'ue'):
            if any(c['name'] != 'config' or c.get('restartPolicy') for c in spec.get('initContainers', ())):
                continue
        elif not meta.get('labels', {}).get('cityverse.io/application-target') or spec.get('initContainers'):
            continue
        if (len(names) < 2 or spec.get('ephemeralContainers')
                or not all(current.get((uid, c, 0)) == (name, True) for c in names)):
            continue
        for c in names:
            del current[uid, c, 0]
        current[uid, names, 0] = name, True


async def stream(cache, archive, key, name, running, previous):
    uid, container, restarts = key
    args = ['logs', name, '--timestamps=true']
    grouped = isinstance(container, tuple)
    if grouped:
        args.extend(['--all-containers=true', '--prefix=true'])
        prefixes = {f'[pod/{name}/{c}]': c for c in container}
        marks = {c: await asyncio.to_thread(archive.checkpoint, uid, c, restarts) for c in container}
        checkpoints = set(marks.values())
        if len(checkpoints) == 1:
            since = checkpoints.pop()
        elif container == ('traffic', 'ue') and None in checkpoints:
            # The traffic sidecar is often silent. Replay its own tail before following both from
            # the other checkpoint; overlapping records share the same per-container origin key.
            missing = next(c for c, at in marks.items() if at is None)
            await stream(cache, archive, (uid, missing, restarts), name, False, False)
            since = marks['ue'] if missing == 'traffic' else marks['traffic']
        else:
            raise RuntimeError('log replay needs distinct checkpoints')
    else:
        args.extend(['-c', container])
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
            cursors = {}
            async for raw in proc.stdout:
                line = raw.decode(errors='replace')
                if grouped:
                    prefix, _, line = line.partition(' ')
                    if key[1] == ('traffic', 'ue') and prefix == f'[pod/{name}/config]':
                        continue  # Do not archive init-container output.
                    if prefix not in prefixes:
                        raise RuntimeError('unknown Pod log source')
                    container = prefixes[prefix]
                source = name + '/' + container
                stamp, _, body = line.rstrip().partition(' ')
                at = seconds(stamp, measurement=True)
                if at is None:
                    continue
                if not previous and running:
                    tail = cache.receiver_tails.get((uid, container))
                    if tail is not None and (
                            not tail or at > seconds(tail[-1].split(' ', 1)[0], measurement=True)):
                        tail.append(line)
                last, index = cursors.get(container, (None, 0))
                index = index + 1 if stamp == last else 0
                cursors[container] = stamp, index
                origin = f'{uid}/{container}/{restarts - previous}/{stamp}/{index}'
                archive.failures.discard(sanitize(source))
                archive.put(source, body, at, previous, origin)
            if await proc.wait():
                raise RuntimeError('log stream unavailable')
        finally:
            stderr.cancel()
            await asyncio.gather(stderr, return_exceptions=True)


async def collect(cache, archive, key, name, running):
    if isinstance(key[1], tuple):
        try:
            await stream(cache, archive, key, name, running, False)
        except (OSError, RuntimeError, ValueError, sqlite3.Error):
            pass
        # A failed or ended shared stream must not stall a surviving receiver.
        async with asyncio.TaskGroup() as group:
            for container in key[1]:
                group.create_task(collect(cache, archive, (key[0], container, 0), name, running))
        return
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
                group_pod_logs(cache, current)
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
