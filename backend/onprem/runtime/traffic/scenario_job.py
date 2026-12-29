"""A run/demand scoped iperf client and its two native interval streams."""
import asyncio
import contextlib
import itertools
import json
import logging
import math
import time
from collections import deque
from datetime import datetime
from backend.onprem.domain.evidence.measurements import received
from backend.onprem.domain.scenarios.decision_results import echo_matches
from backend.onprem.domain.intents.quality_targets import is_loss_target
from backend.onprem.runtime.resources.kube_cache import TRANSIENT_FAILURES, KubectlError, failure_category
from backend.onprem.runtime.traffic.application_probe import (
    ECHO_PROBE_PROFILE, FULL_RESOLUTION_ECHO_PROFILE, PROFILE_FIELDS)

from backend.onprem.core import agent_gateway
from backend.onprem.runtime.resources.kube_cache import KubectlTimeout

LOG = logging.getLogger(__name__)
STOP_TIMEOUTS = (6, 15, 30)
ACTION_TIMEOUTS = (6, 15, 30)
READ_TIMEOUTS = (6, 12)

def context_text(run=None, row=None, **extra):
    """Who a log line is about: round id plus the UE and Pod of a demand row (and any extra name=value)."""
    parts = [] if run is None else [f'round={run}']
    for key, name in (('ueId', 'ue'), ('podName', 'pod')):
        if row and row.get(key):
            parts.append(f'{name}={row[key]}')
    parts.extend(f'{key}={value}' for key, value in extra.items() if value)
    return ' '.join(parts)


async def retry_timeouts(call, limits, label='kubectl', context=''):
    """await call(limit) for each limit in turn; only a KubectlTimeout moves on to the next, longer limit.

    The last timeout is raised. Any other failure surfaces at once. label (the command type, e.g. exec / logs) names
    the retries in the log: each timeout, and whether the retry that followed succeeded. context (see context_text)
    is appended so concurrent timeouts can be told apart."""
    suffix = f' [{context}]' if context else ''
    retried = False
    for attempt, limit in enumerate(limits, 1):
        try:
            with agent_gateway.kubectl_retry(attempt - 1):
                result = await call(limit)
        except KubectlTimeout:
            LOG.info('kubectl %s timed out on attempt %d/%d (limit %ss)%s', label, attempt, len(limits), limit, suffix)
            if attempt == len(limits):
                raise
            retried = True
        else:
            if retried:
                LOG.info('kubectl %s retry succeeded on attempt %d/%d (limit %ss)%s', label, attempt, len(limits), limit, suffix)
            return result


UDP_PAYLOAD_BYTES = 1200

LAUNCH = r'''
set -eu
dir=/tmp/cityverse-job-$1
shift
umask 077
if ! mkdir "$dir" 2>/dev/null; then
    pid=$(cat "$dir/pid" 2>/dev/null || true)
    if [ -n "$pid" ] && tr '\000' '\n' < "/proc/$pid/environ" 2>/dev/null | grep -Fxq "CITYVERSE_JOB=$dir"; then
        echo running
        exit 0
    fi
    if [ -f "$dir/done" ]; then
        rm -f "$dir/done" "$dir/pid" "$dir/stream" "$dir/last" "$dir/next" "$dir/error"
    else
        echo "iperf launch in progress or interrupted" >&2
        exit 1
    fi
fi
(
    mkfifo "$dir/stream"
    (lines=0
    while IFS= read -r line; do
        stamp=$(date +%s.%N)
        case "$stamp" in *N*) stamp=$(date +%s);; esac
        printf '%s %s\n' "$stamp" "$line" >> "$dir/last"
        lines=$((lines + 1))
        if [ "$lines" -ge 32 ]; then
            tail -n 16 "$dir/last" > "$dir/next" && mv "$dir/next" "$dir/last"
            lines=16
        fi
        case "$line" in *'"error"'*|iperf3:*|*'error - '*) printf '%s\n' "$line" > "$dir/error";; esac
    done < "$dir/stream") &
    reader=$!
    CITYVERSE_JOB="$dir" iperf3 "$@" > "$dir/stream" 2>&1 &
    pid=$!
    echo "$pid" > "$dir/pid"
    wait "$pid" || true
    wait "$reader"
    touch "$dir/done"
) </dev/null >/dev/null 2>&1 &
for n in 1 2 3 4 5 6 7 8 9 10; do
    if [ -s "$dir/pid" ] || [ -f "$dir/done" ]; then exit 0; fi
    sleep .1
done
echo 'iperf did not start' >&2
exit 1
'''

STOP = r'''
set -eu
dir=/tmp/cityverse-job-$1
[ -d "$dir" ] || exit 0
for n in 1 2 3 4 5 6 7 8 9 10; do
    [ -s "$dir/pid" ] && break
    sleep .1
done
pid=$(cat "$dir/pid")
owned() {
    [ -r "/proc/$pid/environ" ] && tr '\000' '\n' < "/proc/$pid/environ" | grep -Fxq "CITYVERSE_JOB=$dir"
}
if owned; then
    kill -TERM "$pid"
    for n in 1 2 3 4 5 6 7 8 9 10; do owned || break; sleep .1; done
    if owned; then kill -KILL "$pid"; fi
fi
for n in 1 2 3 4 5 6 7 8 9 10; do
    if ! owned; then
        for i in 1 2 3 4 5 6 7 8 9 10; do [ -f "$dir/done" ] && break; sleep .1; done
        rm -f "$dir/stream" "$dir/pid" "$dir/next" "$dir/last" "$dir/done" "$dir/error"
        rmdir "$dir"
        exit 0
    fi
    sleep .1
done
echo 'iperf still running' >&2
exit 1
'''


# One NUL-terminated frame per job id, so both directions share one exec without mixing their status.
READ = r'''
for id in "$@"; do
    d=/tmp/cityverse-job-$id
    if [ -f "$d/done" ]; then echo "iperf process exited"; fi
    if [ -f "$d/last" ]; then tail -n 16 "$d/last" || exit 1; fi
    if [ -f "$d/error" ]; then cat "$d/error" || exit 1; fi
    printf '\0'
done
'''

# One resident exec serves every status read: a request line gets one fresh reply, `probe` runs the echo first.
# A failed probe leaves its frame empty; its stderr is dropped.
# The sleep spans echo_matches' late edge (closedAt up to ~.7s past a 5.3s probe window) before reading.
STREAM = r'''
first=$1 tun=$2 ip=$3 address=$4 profile=$5
shift 5
set -- "$first" "$@"
while IFS= read -r request; do
if [ "$request" = probe ]; then
    if out=$(/usr/local/bin/cityverse-traffic-manager --round-probe "$tun" "$ip" "$address" "$profile" </dev/null 2>/dev/null); then
        printf '%s' "$out"
    fi
    printf '\0'
    sleep .8
fi
''' + READ + '''done
'''


# Local limit on concurrent kubectl/runc processes during multi-UE startup and stop.
SHORT_EXECS = asyncio.Semaphore(6)


class IperfEnded(RuntimeError):
    def __init__(self, message, *, client_ended=True):
        super().__init__(message)
        self.client_ended = client_ended


def events(output, since):
    for line in reversed(output.splitlines()):
        try:
            stamp = None
            if not line.startswith('{') and ' ' in line:
                prefix, line = line.split(' ', 1)
                stamp = float(prefix) if prefix.replace('.', '', 1).isdecimal() else datetime.fromisoformat(prefix.replace('Z', '+00:00')).timestamp()
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and (stamp is None or stamp >= since):
            yield stamp, event


def usable(value, sender):
    return (all(type(value.get(k)) in (int, float) and math.isfinite(value[k])
                for k in ('start', 'end', 'seconds', 'bits_per_second'))
            and value.get('sender') is sender and not value.get('omitted')
            and value['end'] > value['start'] >= 0 and value['seconds'] > 0
            and type(value.get('bytes')) is int and value['bytes'] >= 0
            and value['bits_per_second'] >= 0
            and (value['bytes'] > 0) == (value['bits_per_second'] > 0) and (sender or
                (type(value.get('packets')) is int and type(value.get('lost_packets')) is int
                 and 0 <= value['lost_packets'] <= value['packets']
                 and (value['bytes'] > 0) == (value['lost_packets'] < value['packets']))))


def latest_counter(output, sender, since=0):
    ended = None
    for stamp, event in events(output, since):
        kind = event.get('event')
        if kind in ('end', 'error'):
            if kind == 'error':
                raise IperfEnded(str(event.get('data') or 'iperf error')[:250])
            ended = str(event.get('data', ''))[:180]
            continue
        if ended is not None or kind == 'start':
            break
        if kind != 'interval':
            continue
        data = event.get('data')
        value = data.get('sum') if isinstance(data, dict) else None
        if not isinstance(value, dict):
            return None
        if value.get('sender') is not sender or value.get('omitted'):
            continue
        if not usable(value, sender):
            return None
        if not sender:
            value['lost_percent'] = 100 * value['lost_packets'] / value['packets'] if value['packets'] else None
        return dict(value, closedAt=stamp) if stamp else value
    if ended is not None:
        raise IperfEnded('iperf ended: ' + ended)
    return None


def interval_window(output, since, until=None, *, counts=False, sender=False):
    if not since:
        return None
    rows = []
    try:
        for stamp, event in events(output, since):
            kind = event.get('event')
            if kind in ('start', 'end', 'error'):
                return None
            if kind != 'interval' or (until and stamp and stamp > until):
                continue
            value = event['data']['sum']
            if not stamp or not usable(value, sender) or abs(value['end'] - value['start'] - value['seconds']) > .05:
                return None
            if rows:
                later, closed = rows[-1]
                if abs(later['start'] - value['end']) > .05 or abs(closed - stamp - later['seconds']) > .5:
                    return None
            rows.append((value, stamp))
            seconds = sum(row['seconds'] for row, _ in rows)
            if seconds > 5.05:
                return None
            if seconds >= 4.95:
                total = sum(row['bytes'] for row, _ in rows)
                window = dict(bytes=total, bits_per_second=total * 8 / seconds, seconds=seconds,
                              start=value['start'], end=rows[0][0]['end'], closedAt=rows[0][1])
                if counts:
                    packets, lost = (sum(row[key] for row, _ in rows) for key in ('packets', 'lost_packets'))
                    window.update(packets=packets, lost_packets=lost,
                                  lost_percent=100 * lost / packets if packets else None)
                return window
    except (KeyError, TypeError):
        return None
    return None


def paired_sender(output, since, window):
    """Local alignment bound: the same five iperf seconds on both clocks, or no sender evidence."""
    if not window:
        return None
    candidate = interval_window(output, since, window['closedAt'] + .5, sender=True)
    if candidate and all(abs(candidate[k] - window[k]) <= .5 for k in ('start', 'end', 'closedAt')):
        return candidate
    return None


def window_skew(window, echo):
    return max(abs(window['closedAt'] - echo['windowEnd']),
               abs(window['closedAt'] - window['seconds'] - echo['windowStart']))


def echo_windows(output, since, echo):
    """Every logged receiver window that echo_matches accepts for this probe."""
    end = echo.get('windowEnd') if echo else None
    if not since or not isinstance(end, (int, float)):
        return []
    # The stamp filter only skips re-parsing for windows echo_matches would reject on closedAt.
    return [w for stamp, _ in events(output, since)
            if stamp and abs(stamp - end) <= 1
            and (w := interval_window(output, since, stamp, counts=True))
            and echo_matches({'receiverWindow': w}, echo)]


def pick_windows(candidates, echo):
    """One window (or None) per leg, chosen jointly across legs."""
    def rank(choice):
        closed = [w['closedAt'] for w in choice if w]
        skews = [window_skew(w, echo) for w in choice if w]
        # Local choice: legs closing within 1s of each other first, then least endpoint skew.
        return bool(closed) and max(closed) - min(closed) > 1, max(skews, default=0), sum(skews)
    return min(itertools.product(*(windows or [None] for windows in candidates)), key=rank)


def echo_profile(template, targets=(), new=False):
    """The commissioned probe profile; only the two built-in profiles are ever substituted (local policy)."""
    source = template.get('application_probe', {})
    profile = {key: source[key] for key in PROFILE_FIELDS if key in source}
    # A loss target the low-load cohort cannot represent exactly needs the full one.
    steps = [t['threshold'] * ECHO_PROBE_PROFILE['count'] for t in targets if is_loss_target(t)]
    fine = any(step < 1 or abs(step - round(step)) > 1e-9 for step in steps)
    if fine and profile == ECHO_PROBE_PROFILE:
        return dict(FULL_RESOLUTION_ECHO_PROFILE)
    if new and not fine and profile == FULL_RESOLUTION_ECHO_PROFILE:
        return dict(ECHO_PROBE_PROFILE)
    return profile


def stalled_jobs(sample):
    # Local policy: a launch stall needs an observed zero-packet receiver AND no sender progress.
    # A sender with bytes means real loss; a missing receiver report proves nothing.
    return [leg['nativeJobId'] for leg in (sample, sample.get('downlink')) if leg
            and not leg['receivedBytes'] and leg['receiverInterval'].get('packets') == 0
            and not (leg.get('senderInterval') or {}).get('bytes')]


class ScenarioJob:
    def __init__(self, cache, row):
        self.cache, self.client, self.row = cache, cache.client, row
        self.channel = self.stream = None
        self.flowed = set()  # Jobs that ever reported bytes, including in samples missing another report.

    async def client_exec(self, script, *args, job=None, timeout=6):
        r = self.row
        # The queue wait is outside the exec timeout, which still bounds the command itself.
        async with SHORT_EXECS:
            return await self.client.run('exec', r['podName'], '-c', 'traffic', '--', 'sh', '-c',
                                         script, 'scenario-job', job or r['jobId'], *args, timeout=timeout)

    def legs(self):
        r = self.row
        if r['direction'] != 'bidirectional':
            return [(r['direction'], r['jobId'], r.get('port'), r.get('listener'))]
        return [('ul', r['jobId'], r.get('port'), r.get('listener')),
                ('dl', r['jobId'] + '-dl', r.get('dlPort'), r.get('dlListener'))]

    async def start(self):
        r = self.row
        started = time.time()
        running = True
        legs = self.legs()
        try:
            for direction, job, port, _ in legs:
                argv = ['-c', r['address'], '-p', str(port), '-u', '-b', str(r['offeredBps']),
                        '-l', str(UDP_PAYLOAD_BYTES), '-t', '0', '-B', r['ueIp'], '--bind-dev', r['tun'],
                        '--connect-timeout', '3000', '--json-stream', '--forceflush', '-i', '1']
                # Give the application UL receiver the same burst buffer as the UE DL receiver.
                # This leaves pacing, offered load and measured loss counters unchanged.
                argv.extend(('-w', '384K'))
                if direction == 'dl':
                    argv.append('-R')
                status = await self.client_exec(LAUNCH, *argv, job=job)
                running = running and status.strip() == 'running'
        except (Exception, asyncio.CancelledError):
            if len(legs) > 1:
                with contextlib.suppress(Exception):
                    await self.stop()
            raise
        if running:
            started = r.get('jobStartedAt') or started
        return dict(trafficStarted=True, trafficLaunchPending=False, jobStartedAt=started,
                    trafficRunIds=[job for _, job, _, _ in legs])

    @contextlib.contextmanager
    def tailing(self):
        """Ask the log collector to keep each listener's tail; only the registering owner removes it."""
        tails, owned = self.cache.receiver_tails, {}
        try:
            for _, _, _, listener in self.legs():
                key = (self.row['applicationPodUid'], listener)
                if key not in tails:
                    tails[key] = owned[key] = deque(maxlen=16)
            yield
        finally:
            for key, tail in owned.items():
                if tails.get(key) is tail:
                    del tails[key]

    @contextlib.asynccontextmanager
    async def monitoring(self):
        # Reuse one exec channel per active UE. A request gets exactly one reply, so
        # slow consumers cannot accumulate old replies and replay them as live evidence.
        if self.channel is not None:
            yield  # The outer owner closes it.
            return
        self.channel = contextlib.AsyncExitStack()
        try:
            async with self.channel:
                with self.tailing():
                    yield
        finally:
            self.channel = self.stream = None

    async def server_status(self, listener):
        """The tail the log collector keeps of the running listener; '' when it has nothing current.

        Waits a bounded time for a fresh line. Never substitutes an old interval on disconnect.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 3
        while True:
            lines = self.cache.receiver_tails.get((self.row['applicationPodUid'], listener)) or ()
            output = ''.join(lines)
            stamp, event = next(events(output, 0), (None, None))
            # A terminal event of this job never becomes a counter; latest_counter raises on it.
            if stamp and event.get('event') in ('end', 'error') and stamp >= self.row.get('jobStartedAt', 0):
                return output
            fresh = stamp and -1 <= time.time() - stamp < 2
            if fresh:
                return output
            if loop.time() >= deadline:
                return ''
            await asyncio.sleep(.2)

    async def read_status(self, probe=False):
        """One fresh NUL-framed reply over the resident exec; a partial reply discards the channel."""
        r = self.row
        legs = self.legs()
        try:
            async with asyncio.timeout(12):
                if not self.stream:
                    self.stream = await self.channel.enter_async_context(self.client.process(
                        'exec', '-i', r['podName'], '-c', 'traffic', '--', 'sh', '-c', STREAM, 'scenario-job',
                        r['jobId'], r['tun'], r['ueIp'], r['address'], json.dumps(r.get('echoProfile')),
                        *(job for _, job, _, _ in legs[1:]), stdin=asyncio.subprocess.PIPE))
                proc = self.stream
                try:
                    proc.stdin.write(b'probe\n' if probe else b'read\n')
                    await proc.stdin.drain()
                    parts = [await proc.stdout.readuntil(b'\0') for _ in range(len(legs) + probe)]
                except (ConnectionError, asyncio.IncompleteReadError):
                    stderr = await proc.stderr.read()
                    await proc.wait()
                    self.client.check(proc, stderr)  # Raises with kubectl's own reason on a non-zero exit.
                    raise KubectlError('unexpected EOF on kubectl exec stream') from None
                return b''.join(parts).decode()
        except BaseException as error:  # Includes cancellation: never reuse half-read framing.
            await self.channel.aclose()
            self.stream = None
            if isinstance(error, TimeoutError):
                raise KubectlError('kubectl exec timed out after 12s') from None
            if isinstance(error, (OSError, asyncio.LimitOverrunError, UnicodeError)):
                raise KubectlError('unexpected EOF on kubectl exec stream') from None
            raise

    async def client_status(self, probe):
        """Echo result (None when not probed) and the NUL-framed client status of every leg."""
        if not probe or not self.row.get('echoProfile'):
            return None, await self.read_status()
        # A broken exec fails this sample; the caller's next tick reconnects, never an extra exec here.
        frame, _, status = (await self.read_status(probe=True)).partition('\0')
        try:
            echo = json.loads(frame)
            loss = echo.get('lossRatio') if isinstance(echo, dict) else None
            if type(loss) not in (int, float) or not 0 <= loss <= 1:  # The range also rejects NaN and infinity.
                raise ValueError
            # Older probe images omit both; present counts must partition the sent cohort.
            if 'late' in echo or 'unseen' in echo:
                counts = [echo.get(key) for key in ('sent', 'received', 'late', 'unseen')]
                if (any(type(v) is not int or v < 0 for v in counts) or not counts[0]
                        or counts[0] != sum(counts[1:]) or loss != (counts[2] + counts[3]) / counts[0]):
                    raise ValueError
        except ValueError:
            echo = {'error': 'Application echo probe failed'}
        return echo, status

    async def sample(self, *, probe=False):
        async with self.monitoring():
            return await self._sample(probe)

    async def _sample(self, probe):
        r = self.row
        if not self.cache.get('Pod', r['podName'], uid=r['podUid']):
            raise RuntimeError('UE Pod disappeared')
        if not self.cache.get('Pod', r['applicationInstanceId'], uid=r['applicationPodUid']):
            raise RuntimeError('Application Pod disappeared')
        legs = self.legs()
        # No history wait before a probe: its ~5 s window is logged while it runs.
        echo, status = await self.client_status(probe)
        started = time.time()
        servers = await asyncio.gather(*(self.server_status(listener) for _, _, _, listener in legs))
        if (not self.cache.get('Pod', r['podName'], uid=r['podUid'])
                or not self.cache.get('Pod', r['applicationInstanceId'], uid=r['applicationPodUid'])):
            raise RuntimeError('Traffic endpoint changed during measurement')
        *clients, rest = status.split('\0')
        if rest or len(clients) != len(legs):
            raise RuntimeError('Invalid iperf client status framing')
        samples, errors, client_ended = [], [], False
        chosen = pick_windows([echo_windows(server if leg[0] == 'ul' else client, r.get('jobStartedAt'), echo)
                               for leg, client, server in zip(legs, clients, servers)], echo)
        for (direction, job, _, _), client, server, window in zip(legs, clients, servers, chosen):
            try:
                samples.append(self.measure(direction, job, client, server, window, started))
            except IperfEnded as error:
                errors.append((direction + ' ' if len(legs) > 1 else '') + str(error))
                client_ended = client_ended or error.client_ended
        if errors:
            raise IperfEnded(' | '.join(errors), client_ended=client_ended)
        if not all(samples):
            return None
        windows = [s.get('receiverWindow') or {} for s in samples]
        if echo and 'error' not in echo and (not all(echo_matches(s, echo) for s in samples)
                or (len(samples) == 2 and abs(windows[0].get('closedAt', 0) - windows[1].get('closedAt', 0)) > 1)):
            echo = {'error': 'Echo and receiver windows do not match'}
        for sample in samples:
            sample['applicationProbe'] = echo
        if len(samples) == 1:
            return samples[0]
        return dict(samples[0], direction='bidirectional', downlink=samples[1])

    def measure(self, direction, job, client, server, matched, sampled):
        r = self.row
        uplink = direction == 'ul'
        errors = []
        try:
            client_counter = latest_counter(client, uplink, r.get('jobStartedAt', 0))
        except IperfEnded as error:
            client_counter = None
            errors.append('client: ' + str(error))
        if client.startswith('iperf process exited'):
            lines = client.splitlines()
            errors.append('client exited: ' + (lines[-1][:250] if len(lines) > 1 else 'no output'))
        client_ended = bool(errors)
        try:
            server_counter = latest_counter(server, not uplink, r.get('jobStartedAt', 0))
        except IperfEnded as error:
            server_counter = None
            errors.append('server: ' + str(error))
        if any(counter and counter['bytes'] for counter in (client_counter, server_counter)):
            self.flowed.add(job)
        if errors:
            raise IperfEnded(' | '.join(errors), client_ended=client_ended)
        # Without a probe match keep the latest window; sample() then rejects the echo pairing.
        window = matched or interval_window(server if uplink else client, r.get('jobStartedAt'), counts=True)
        sent = paired_sender(client if uplink else server, r.get('jobStartedAt'), window)
        client, server = client_counter, server_counter
        sender, receiver = (client, server) if uplink else (server, client)
        if not receiver or (receiver.get('closedAt') and receiver['closedAt'] < r.get('jobStartedAt', 0)):
            return None
        counted = window or receiver
        return dict({'receiverWindow': window} if window else {}, nativeJobId=job,
                    jobStartedAt=r.get('jobStartedAt'), direction=direction, receivedBytes=counted['bytes'],
                    receivedMbps=counted['bits_per_second'] / 1e6, seconds=counted['seconds'],
                    packets=counted.get('packets'), lostPackets=counted.get('lost_packets'),
                    receiverInterval=receiver, senderInterval=sender, senderWindow=sent, sampledAt=sampled,
                    windowOpenedAt=(counted.get('closedAt') or 0) - counted['seconds'])

    async def first_interval(self):
        last_error = 'no receiver interval'
        restarted = {}
        restart = False
        restart_error = ''
        stalled_since, retry = {}, None
        reads = 0
        try:
            async with asyncio.timeout(30):
                async with self.monitoring():
                    # Local policy: a 1s interval cannot exist sooner, so do not spend execs looking.
                    await asyncio.sleep(1)
                    while True:
                        if restart:
                            await asyncio.sleep(2)
                            try:
                                await self.stop()
                                restarted = await self.start()
                            except (RuntimeError, TimeoutError) as error:
                                restart_error = f'; client restart: {str(error) or type(error).__name__}'
                                continue
                            self.row.update(restarted)
                            restart = False
                            restart_error = ''
                            await asyncio.sleep(1)
                        try:
                            sample = await self.sample()
                            reads += 1
                            if received(sample):
                                sample = await self.sample(probe=True)
                        except KubectlError as error:
                            # Retry only the read within the existing startup deadline. A slow
                            # exec is not evidence that the traffic process needs a restart.
                            category = failure_category(error)
                            if category not in TRANSIENT_FAILURES:
                                raise
                            last_error = f'receiver read: {category}'
                            stalled_since = {}
                            await asyncio.sleep(1)
                            continue
                        except IperfEnded as error:
                            last_error = str(error)
                            # Older receiver Pods can still emit probe-only end events.
                            restart = error.client_ended
                            stalled_since = {}
                            if not restart:
                                await asyncio.sleep(.5)
                            continue
                        if sample:
                            if received(sample):
                                break
                            last_error = 'receiver interval has zero throughput'
                        # Each job needs its own uninterrupted stall; alternating directions do not add up.
                        now = time.monotonic()
                        stalled_since = {job: stalled_since.get(job, now)
                                         for job in (stalled_jobs(sample) if sample else []) if job not in self.flowed}
                        jobs = [job for job, since in stalled_since.items() if now - since >= 10]
                        # Local policy: one relaunch attempt after 10s of stall, inside the same 30s limit.
                        # It acts at once on the sample just read, so there is no delay for traffic to start in.
                        if jobs and not retry:
                            retry = dict(reason='stalled_startup', jobIds=jobs, at=time.time(), relaunched=False)
                            try:
                                await self.stop(jobs)
                                restarted = await self.start()  # A leg still running is not relaunched.
                            except (RuntimeError, TimeoutError) as error:
                                restart_error = f'; stalled relaunch: {str(error) or type(error).__name__}'
                            else:
                                self.row.update(restarted)
                                retry['relaunched'] = True
                            continue
                        await asyncio.sleep(1)  # The receivers report once per second.
        except TimeoutError:
            attempted = (f"; stalled iperf relaunch attempted once ({', '.join(retry['jobIds'])}), "
                         f"{'relaunched' if retry['relaunched'] else 'not completed'}") if retry else ''
            raise TimeoutError(f"No valid receiver interval for job {self.row['jobId']} within 30s: "
                               f"{last_error} ({reads} reads completed){restart_error}{attempted}") from None

        return dict(restarted, receiverVerified=True, receiverMeasurement=sample, workloadReports=[sample],
                    **({'trafficStartupRetry': retry} if retry else {}))

    async def stop(self, jobs=None):
        r = self.row
        raw = await retry_timeouts(lambda limit: self.client.run('get', 'pod', r['podName'], '--ignore-not-found',
                                                                 '-o', 'json', timeout=limit, priority=True),
                                   STOP_TIMEOUTS, 'get-stop-pod', context_text(row=r))
        pod = json.loads(raw or 'null')
        if pod and pod['metadata']['uid'] == r['podUid'] and pod.get('status', {}).get('phase') == 'Running':
            results = await asyncio.gather(*(self.client_exec(STOP, job=job)
                                             for job in jobs or [leg[1] for leg in self.legs()]),
                                           return_exceptions=True)
            for result in results:
                if isinstance(result, BaseException):
                    raise result
