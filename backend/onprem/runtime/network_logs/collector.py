"""Collect the network logs of one active round (AMF, the gNBs, the round's UE pods) into the round event journal.

Process budget: one `kubectl logs -f` stream per AMF and per gNB (5 on the 4-gNB city), plus ONE short `kubectl logs -l`
poll of all UE pods every POLL_SECONDS under the shared kubectl semaphore. No per-UE process. Each stream resumes from its
last seen timestamp after a drop (exponential backoff); repeated lines are removed by an in-memory key set and, across
restarts, by the journal's dedupe key (`net:<pod>:<timestamp>:<length>:<first 40 characters>`).
"""
import asyncio
import json
import logging
import re
import time
from collections import OrderedDict
from datetime import datetime, timezone

from backend.onprem.domain.scenarios.lifecycle import round_released
from backend.onprem.runtime.network_logs.rules import RAW_LIMIT, classify, clean
from backend.onprem.runtime.resources.kube_cache import KubectlError

LOG = logging.getLogger(__name__)
POLL_SECONDS = 15
ERROR_WINDOW_MS = 30_000
UE_SELECTOR = 'cityverse.io/managed-by=onprem-ue-controller'
STAMP = re.compile(r'^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?(Z|[+-]\d\d:\d\d)$')
PODLINE = re.compile(r'^\[pod/([^/\]]+)/[^\]]+\] (.*)$')
SEEN_LIMIT = 4000


def stamp_ms(text):
    """Epoch milliseconds of a kubectl `--timestamps` stamp (nanosecond RFC 3339), or None."""
    found = STAMP.match(text)
    if not found:
        return None
    micro = ((found[2] or '') + '000000')[:6]
    zone = '+00:00' if found[3] == 'Z' else found[3]
    return int(datetime.fromisoformat(f'{found[1]}.{micro}{zone}').timestamp() * 1000)


def rfc3339(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ')


class RoundLogs:
    """Log collection of one round; `start()` is idempotent, `stop()` leaves no process behind."""

    def __init__(self, run, client, cache, store, residents, started_ms, released=None):
        self.run, self.client, self.cache, self.store = run, client, cache, store
        self.residents = residents  # callable: ueId -> resident dict (podName ...)
        self.started = started_ms
        self.released = released  # called once the round is released (its owner stops the collection)
        self.tasks = []
        self.queue = asyncio.Queue()
        self.writer = None
        self.imsi_ue, self.pod_ue = {}, {}  # imsi / UE pod name -> (ueId, demandId); sticky once learned
        self.refreshed = 0.0
        self.seen = OrderedDict()
        self.errors = {}  # stream -> [last emitted at ms, suppressed count]

    # ---- lifecycle ----
    async def start(self):
        if self.tasks:
            return
        await self.refresh(force=True)
        self.writer = asyncio.create_task(self._write())
        self.tasks = [asyncio.create_task(self._stream('amf', {'nf': 'amf'}, 'amf'))]
        for cell in sorted({p['metadata']['labels']['cityverse.io/cell-id'] for p in self.cache.list(
                'Pod', {'cityverse.io/component': 'gnb'}) if 'cityverse.io/cell-id' in p['metadata'].get('labels', {})}):
            self.tasks.append(asyncio.create_task(self._stream('gnb', {'cityverse.io/component': 'gnb', 'cityverse.io/cell-id': cell}, cell)))
        self.tasks.append(asyncio.create_task(self._poll_ues()))

    async def stop(self):
        tasks, self.tasks = self.tasks, []
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if self.writer:
            await self.queue.put(None)
            try:
                await asyncio.wait_for(self.writer, 5)
            except (TimeoutError, asyncio.CancelledError):
                self.writer.cancel()
            self.writer = None

    # ---- identity ----
    async def refresh(self, force=False):
        """Learn which IMSIs and UE pods belong to the round's UEs (pod annotation `cityverse.io/supis`)."""
        if not force and time.monotonic() - self.refreshed < 2:
            return
        self.refreshed = time.monotonic()
        snapshot = await asyncio.to_thread(self.store.current, self.run)
        for row in (snapshot or {}).get('startupReceipt', {}).get('demands', []):
            who = row['ueId'], row['demandId']
            for name in {row.get('podName'), (self.residents(row['ueId']) or {}).get('podName')} - {None}:
                self.pod_ue[name] = who
                pod = self.cache.get('Pod', name)
                try:
                    supis = json.loads(pod['metadata']['annotations']['cityverse.io/supis']) if pod else []
                except (KeyError, ValueError):
                    supis = []
                for supi in supis:
                    self.imsi_ue[supi] = who

    def _pod(self, selector):
        pods = [p for p in self.cache.list('Pod', selector) if p.get('status', {}).get('phase') == 'Running'
                and not p['metadata'].get('deletionTimestamp')]
        return max(pods, key=lambda p: p['metadata'].get('creationTimestamp', '')) if pods else None

    # ---- collection ----
    async def _stream(self, scope, selector, node):
        delay, since = 1, self.started
        while True:
            pod = self._pod(selector)
            began = time.monotonic()
            if pod:
                name = pod['metadata']['name']
                names = [c['name'] for c in pod['spec']['containers']]
                container = next((c for c in names if not c.endswith('evidence')), names[0])
                try:
                    async with self.client.process('logs', '-f', '--timestamps', f'--since-time={rfc3339(since)}',
                                                   '-c', container, name) as proc:
                        stderr = asyncio.create_task(proc.stderr.read())
                        try:
                            async for raw in proc.stdout:
                                at = await self.handle(scope, name, node, raw.decode(errors='replace'))
                                if at is not None:
                                    since = max(since, at)
                        finally:
                            stderr.cancel()
                            await asyncio.gather(stderr, return_exceptions=True)
                except (OSError, ValueError) as error:
                    LOG.warning('Network log stream %s/%s: %s', self.run, node, error)
            if time.monotonic() - began > 20:
                delay = 1
            await asyncio.sleep(delay)
            delay = min(30, delay * 2)

    async def _poll_ues(self):
        since = self.started
        while True:
            await asyncio.sleep(POLL_SECONDS)
            snapshot = await asyncio.to_thread(self.store.current, self.run)
            if self.released and (snapshot is None or round_released(snapshot)):
                self.released()
                return
            began = int(time.time() * 1000)
            try:
                output = await self.client.run('logs', '-l', UE_SELECTOR, '-c', 'ue', '--prefix', '--timestamps',
                                               f'--since-time={rfc3339(since)}', '--max-log-requests=30', timeout=20)
            except (KubectlError, OSError) as error:
                LOG.warning('Network log poll of UE pods (%s): %s', self.run, error)
                continue
            since = max(self.started, began - 2000)
            for raw in output.splitlines():
                found = PODLINE.match(raw)
                if found:
                    await self.handle('ue', found[1], found[1], found[2])

    async def handle(self, scope, stream, node, raw):
        """One `--timestamps` line; returns its timestamp (ms) so a stream can resume after it."""
        head, _, rest = raw.rstrip('\r\n').partition(' ')
        at = stamp_ms(head)
        if at is None:
            return None
        body = clean(rest)
        key = f'net:{stream}:{head}:{len(body)}:{body[:40]}'
        if key in self.seen:
            return at
        match = classify(scope, body)
        if match is None:
            return at
        self.seen[key] = None
        if len(self.seen) > SEEN_LIMIT:
            self.seen.popitem(last=False)
        who = self.pod_ue.get(stream) if scope == 'ue' else self.imsi_ue.get(match.imsi)
        if match.imsi and who is None and scope != 'ue':
            await self.refresh()
            who = self.imsi_ue.get(match.imsi)
        if scope == 'ue' and who is None:
            await self.refresh()
            who = self.pod_ue.get(stream)
        if (match.needs_ue or (match.error and match.imsi)) and who is None:
            return at  # a UE outside the round
        params = dict(match.params, scope=scope, node=node, raw=body[:RAW_LIMIT])
        if match.error:
            last = self.errors.setdefault(stream, [None, 0])
            if last[0] is not None and at - last[0] < ERROR_WINDOW_MS:
                last[1] += 1
                return at
            params['suppressed'] = last[1]
            self.errors[stream] = [at, 0]
        text = match.text.format_map({**params, 'ue': who[0] if who else ''})
        if params.get('suppressed'):
            text += f'(前 30 秒另有 {params["suppressed"]} 筆同類錯誤)'
        await self.queue.put(dict(kind=match.kind, text=text, level=match.level, source='net', ue=who[0] if who else None,
                                  demand=who[1] if who else None, params=params, dedupe=key, at=at))
        return at

    async def _write(self):
        done = False
        while not done:
            batch = [await self.queue.get()]
            while not self.queue.empty() and len(batch) < 200:
                batch.append(self.queue.get_nowait())
            if batch[-1] is None:
                done = True
            batch = [e for e in batch if e is not None]
            if batch:
                try:
                    await asyncio.to_thread(self.store.emit_many, self.run, batch)
                except Exception as error:  # a journal write never breaks the round
                    LOG.warning('Network log events of %s not journaled: %s', self.run, error)


class NetworkLogs:
    """One RoundLogs per active round; owned by CityScenarioExecution."""

    def __init__(self, context, store):
        self.context, self.store = context, store
        self.rounds = {}
        self.pending = set()

    def _release(self, run):
        task = asyncio.get_running_loop().create_task(self.stop(run))
        self.pending.add(task)
        task.add_done_callback(self.pending.discard)

    async def start(self, run):
        if run in self.rounds:
            return
        logs = None
        try:
            started = await asyncio.to_thread(self.store.round_started, run)
            cache = self.context.kube_cache
            residents = lambda ue: self.context.city_bootstrap.residents.get(ue)
            logs = self.rounds[run] = RoundLogs(run, cache.client, cache, self.store, residents,
                                                started or int(time.time() * 1000), lambda: self._release(run))
            await logs.start()
        except Exception as error:  # collection is optional: the round must run without it
            LOG.warning('Network log collection of %s did not start: %s', run, error)
            self.rounds.pop(run, None)
            if logs:
                await logs.stop()

    async def stop(self, run):
        logs = self.rounds.pop(run, None)
        if logs:
            await logs.stop()

    async def close(self):
        for run in list(self.rounds):
            await self.stop(run)
