"""A run/demand scoped iperf client and its two interval streams."""
import asyncio
import json
import logging
import math
import time
from collections import deque
from datetime import datetime

from backend.onprem.core import agent_gateway
from backend.onprem.runtime.resources.kube_cache import KubectlTimeout

LOG = logging.getLogger(__name__)
STOP_TIMEOUTS = (6, 15, 30)
# A sampling read that misses its 6 s limit is tried once more with a longer one before the sample is skipped.
READ_TIMEOUTS = (6, 12)
# Round actions (tc reconcile, scale, application create / readback): a loaded host needs well over 5 s per exec.
ACTION_TIMEOUTS = (6, 15, 30)
# Each UE probes the application echo on its own timer, not on every receiver sample. Start times are spread over one
# interval so the UEs do not probe together.
ECHO_INTERVAL = 12

# Store the latest complete line atomically. An unlimited test must not fill the UE emptyDir.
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
    (while IFS= read -r line; do
        printf '%s %s\n' "$(date +%s)" "$line" > "$dir/next" && mv "$dir/next" "$dir/last"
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
epid=$(cat "$dir/echo.pid" 2>/dev/null || true)
if [ -n "$epid" ] && tr '\000' '\n' < "/proc/$epid/environ" 2>/dev/null | grep -Fxq "CITYVERSE_ECHO=$dir"; then
    kill -KILL "$epid" 2>/dev/null || true
fi
rm -f "$dir/echo.pid" "$dir/echo" "$dir/echo.next"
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
        rm -f "$dir/stream" "$dir/pid" "$dir/next" "$dir/last" "$dir/done" "$dir/error" "$dir/echo.pid" "$dir/echo" "$dir/echo.next"
        rmdir "$dir"
        exit 0
    fi
    sleep .1
done
echo 'iperf still running' >&2
exit 1
'''

# One exec per sample reads the iperf client's newest interval and, when an echo profile is given, the newest application
# echo result. Arguments: job id, ECHO_LOOP text, first delay, interval, tun, UE IP, address, profile JSON. Without
# arguments after the job id it reads the iperf state only.
READ = r'''
d=/tmp/cityverse-job-$1
if [ -f "$d/done" ]; then echo "iperf process exited"; fi
if [ -f "$d/error" ]; then cat "$d/error"; fi
if [ -f "$d/last" ]; then cat "$d/last"; fi
if [ -n "$2" ]; then
    echo '@@echo@@'
    pid=$(cat "$d/echo.pid" 2>/dev/null || true)
    if [ -d "$d" ] && [ ! -f "$d/done" ] && ! { [ -n "$pid" ] && tr '\000' '\n' < "/proc/$pid/environ" 2>/dev/null | grep -Fxq "CITYVERSE_ECHO=$d"; }; then
        CITYVERSE_ECHO="$d" sh -c "$2" echo-loop "$d" "$3" "$4" "$5" "$6" "$7" "$8" </dev/null >/dev/null 2>&1 &
        echo $! > "$d/echo.pid"
    fi
    if [ -f "$d/echo" ]; then cat "$d/echo"; fi
fi
exit 0
'''

# Runs inside the UE pod for the life of the job: the same probe the backend used to start with one exec every
# ECHO_INTERVAL seconds, now a loop of the pod's own. The newest result is one line: <epoch> ok|err <json or message>.
ECHO_LOOP = r'''
d=$1
sleep "$2"
while [ -d "$d" ] && [ ! -f "$d/done" ]; do
    t=$(date +%s)
    if out=$(/usr/local/bin/cityverse-traffic-manager --round-probe "$4" "$5" "$6" "$7" 2>&1); then kind=ok; else kind=err; fi
    out=$(printf '%s' "$out" | tr '\n' ' ')
    if [ -d "$d" ]; then
        printf '%s %s %s\n' "$(date +%s)" "$kind" "$out" > "$d/echo.next" && mv "$d/echo.next" "$d/echo"
    fi
    w=$(( $3 - ($(date +%s) - t) ))
    if [ "$w" -gt 0 ]; then sleep "$w"; fi
done
'''
ECHO_MARK = '@@echo@@'


class SampleSkipped(KubectlTimeout):
    """A sampling read timed out after its retries; the sample is dropped, which is not yet a measurement error."""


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


def echo_offset(index):
    """Start delay of the index-th UE's echo timer: a golden-ratio sequence spreads any number of UEs over the interval."""
    return (index * 0.6180339887 % 1) * ECHO_INTERVAL


class IperfEnded(RuntimeError):
    def __init__(self, message, *, client_ended=True):
        super().__init__(message)
        self.client_ended = client_ended


def latest_counter(output, sender, since=0):
    ended = None
    for line in reversed(output.splitlines()):
        try:
            stamp = None
            if not line.startswith('{') and ' ' in line:
                prefix, line = line.split(' ', 1)
                stamp = float(prefix) if prefix.isdecimal() else datetime.fromisoformat(prefix.replace('Z', '+00:00')).timestamp()
            event = json.loads(line)
        except ValueError:
            continue
        if not isinstance(event, dict):
            continue
        if stamp is not None and stamp < since:
            continue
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
        value = event['data']['sum']
        if (value.get('sender') is sender and not value.get('omitted')
                and value['end'] > value['start'] >= 0 and value['seconds'] > 0
                and value['bytes'] > 0 and math.isfinite(value['bits_per_second'])
                and value['bits_per_second'] > 0 and (sender or
                    (type(value.get('packets')) is int and type(value.get('lost_packets')) is int
                     and 0 <= value['lost_packets'] < value['packets']))):
            return dict(value, closedAt=stamp) if stamp else value
    if ended is not None:
        raise IperfEnded('iperf ended: ' + ended)
    return None


def echo_profile(template):
    profile = template.get('application_probe', {})
    return {key: profile[key] for key in ('port', 'count', 'intervalMs', 'responseTimeoutMs', 'lateGraceMs')
            if key in profile}


class ListenerTail:
    """The last LINES lines of one pod's log, kept current by a single `kubectl logs -f` process.

    text() is None until the stream has delivered a line (and again whenever it is down), so the caller falls back to a
    one-shot `kubectl logs --tail` and keeps its retry and error behaviour."""
    LINES = 12

    def __init__(self, client, pod, container):
        self.client, self.pod, self.container = client, pod, container
        self.lines, self.ready, self.task = deque(maxlen=self.LINES), False, None

    def start(self):
        if self.task is None:
            self.task = asyncio.create_task(self._run())

    def text(self):
        return ''.join(line + '\n' for line in self.lines) if self.ready else None

    async def close(self):
        task, self.task = self.task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _run(self):
        delay = 1
        while True:
            began = time.monotonic()
            try:
                async with self.client.process('logs', '-f', f'--tail={self.LINES}', '--timestamps=true',
                                               '-c', self.container, self.pod) as proc:
                    stderr = asyncio.create_task(proc.stderr.read())
                    try:
                        async for raw in proc.stdout:
                            self.lines.append(raw.decode(errors='replace').rstrip('\r\n'))
                            self.ready = True
                    finally:
                        stderr.cancel()
                        await asyncio.gather(stderr, return_exceptions=True)
            except (OSError, ValueError) as error:
                LOG.warning('Listener log stream %s: %s', self.pod, error)
            finally:
                self.ready = False
                self.lines.clear()
            if time.monotonic() - began > 20:
                delay = 1
            await asyncio.sleep(delay)
            delay = min(30, delay * 2)


class ScenarioJob:
    def __init__(self, cache, row, run=None):
        self.cache, self.client, self.row = cache, cache.client, row
        self.run = run  # round id, only for log context
        self._probe_seen = None  # stamp of the newest echo result already attached to a sample
        self.echo_delay = 0  # start delay of this UE's in-pod echo loop, spreading the UEs over one interval
        self.tail = None

    @property
    def tag(self):
        return context_text(self.run, self.row)

    def client_exec(self, script, *args, timeout=6, **options):
        r = self.row
        return self.client.run('exec', r['podName'], '-c', 'traffic', '--', 'sh', '-c',
                               script, 'scenario-job', r['jobId'], *args, timeout=timeout, **options)

    async def start(self):
        r = self.row
        argv = ['-c', r['address'], '-p', str(r['port']), '-u', '-b', str(r['offeredBps']),
                '-l', '1200', '-t', '0', '-B', r['ueIp'], '--bind-dev', r['tun'],
                '--connect-timeout', '3000', '--json-stream', '--forceflush', '-i', '1']
        if r['direction'] == 'dl':
            argv.append('-R')
        started = time.time()
        attempts = 0

        def launch(limit):
            nonlocal attempts
            attempts += 1
            return self.client_exec(LAUNCH, *argv, timeout=limit)

        # LAUNCH is idempotent (mkdir lock, then "running" while the job's process is alive), so a timeout is retried
        # with a longer limit. A retry that finds the job running means the timed-out attempt did launch it: keep
        # this call's start time, not a previous run's jobStartedAt.
        status = await retry_timeouts(launch, READ_TIMEOUTS, 'exec-start', self.tag)
        if status.strip() == 'running' and attempts == 1:
            started = r.get('jobStartedAt') or started
        return dict(trafficStarted=True, trafficLaunchPending=False, jobStartedAt=started, trafficRunIds=[r['jobId']])

    async def echo(self):
        r = self.row
        if not r.get('echoProfile'):
            return None
        try:
            raw = await self.client.run('exec', r['podName'], '-c', 'traffic', '--',
                '/usr/local/bin/cityverse-traffic-manager', '--round-probe', r['tun'], r['ueIp'],
                r['address'], json.dumps(r['echoProfile']), timeout=12)
            probe = json.loads(raw)
            if not isinstance(probe, dict) or not isinstance(probe.get('lossRatio'), (int, float)):
                raise ValueError('Invalid application echo result')
            return probe
        except (RuntimeError, ValueError, TimeoutError) as error:
            return {'error': str(error)[:300]}

    def open_tail(self):
        """Follow the application listener's log with one long-lived `kubectl logs -f` instead of a `logs --tail` per sample."""
        r = self.row
        if self.tail is None:
            self.tail = ListenerTail(self.client, r['applicationInstanceId'], r['listener'])
            self.tail.start()

    async def close(self):
        tail, self.tail = self.tail, None
        if tail is not None:
            await tail.close()

    def take_probe(self, text):
        """The echo result in the read's echo section, once: a result is attached to one sample so it is never counted
        twice in a window. None when the section holds nothing new (or nothing at all)."""
        fields = (text or '').strip().split(' ', 2)
        if len(fields) < 2 or not fields[0].isdecimal() or fields[1] not in ('ok', 'err') or fields[0] == self._probe_seen:
            return None
        self._probe_seen = fields[0]
        body = fields[2] if len(fields) > 2 else ''
        try:
            if fields[1] == 'err':
                raise ValueError(body or 'application echo failed')
            probe = json.loads(body)
            if not isinstance(probe, dict) or not isinstance(probe.get('lossRatio'), (int, float)):
                raise ValueError('Invalid application echo result')
            return probe
        except ValueError as error:
            return {'error': str(error)[:300]}

    async def sample(self, *, probe=False):
        started = time.time()
        r = self.row
        if not self.cache.get('Pod', r['podName'], uid=r['podUid']):
            raise RuntimeError('UE Pod disappeared')
        if not self.cache.get('Pod', r['applicationInstanceId'], uid=r['applicationPodUid']):
            raise RuntimeError('Application Pod disappeared')
        echo_args = ()
        if probe and r.get('echoProfile'):
            echo_args = (ECHO_LOOP, f'{self.echo_delay:g}', str(ECHO_INTERVAL), r['tun'], r['ueIp'], r['address'],
                         json.dumps(r['echoProfile']))

        async def listener():
            followed = self.tail.text() if self.tail else None
            if followed is not None:
                return followed
            return await retry_timeouts(lambda limit: self.client.run(
                'logs', r['applicationInstanceId'], '-c', r['listener'], '--tail=12', '--timestamps=true',
                timeout=limit), READ_TIMEOUTS, 'logs',
                f'{self.tag} listener={r["applicationInstanceId"]}')

        results = await asyncio.gather(
            retry_timeouts(lambda limit: self.client_exec(READ, *echo_args, timeout=limit), READ_TIMEOUTS, 'exec', self.tag),
            listener(), return_exceptions=True)
        failures = [x for x in results if isinstance(x, BaseException)]
        if failures:
            hard = next((x for x in failures if not isinstance(x, KubectlTimeout)), None)
            if hard is not None:
                raise hard
            raise SampleSkipped(str(failures[0]))
        (client, server), echo = results, None
        client, _, section = client.partition(ECHO_MARK + '\n')
        if probe:
            echo = self.take_probe(section)
        uplink = r['direction'] == 'ul'
        errors = []
        try:
            client_counter = latest_counter(client, uplink)
        except IperfEnded as error:
            client_counter = None
            errors.append('client: ' + str(error))
        if client.startswith('iperf process exited'):
            lines = client.splitlines()
            errors.append('client exited: ' + (lines[1][:250] if len(lines) > 1 else 'no output'))
        client_ended = bool(errors)
        try:
            server_counter = latest_counter(server, not uplink, r.get('jobStartedAt', 0))
        except IperfEnded as error:
            server_counter = None
            errors.append('server: ' + str(error))
        if errors:
            raise IperfEnded(' | '.join(errors), client_ended=client_ended)
        client, server = client_counter, server_counter
        sender, receiver = (client, server) if uplink else (server, client)
        if not receiver or (receiver.get('closedAt') and receiver['closedAt'] < r.get('jobStartedAt', 0)):
            return None
        return dict(nativeJobId=r['jobId'], jobStartedAt=r.get('jobStartedAt'), direction=r['direction'], receivedBytes=receiver['bytes'],
                    receivedMbps=receiver['bits_per_second'] / 1e6, seconds=receiver['seconds'],
                    packets=receiver.get('packets'), lostPackets=receiver.get('lost_packets'),
                    receiverInterval=receiver, senderInterval=sender, sampledAt=started, applicationProbe=echo,
                    windowOpenedAt=(receiver.get('closedAt') or 0) - receiver['seconds'])

    async def first_interval(self):
        last_error = 'no receiver interval'
        restarted = {}
        restart = False
        restart_error = ''
        try:
            async with asyncio.timeout(30):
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
                    try:
                        sample = await self.sample()
                    except SampleSkipped as error:
                        last_error = str(error)
                        continue
                    except IperfEnded as error:
                        last_error = str(error)
                        # Older receiver Pods can still emit probe-only end events.
                        restart = error.client_ended
                        if not restart:
                            await asyncio.sleep(.5)
                        continue
                    if sample:
                        break
                    await asyncio.sleep(.5)
        except TimeoutError:
            raise TimeoutError(f"No valid receiver interval for job {self.row['jobId']} within 30s: "
                               f"{last_error}{restart_error}") from None

        sample['applicationProbe'] = await self.echo()
        return dict(restarted, receiverVerified=True, receiverMeasurement=sample, workloadReports=[sample])

    async def stop(self):
        r = self.row
        raw = await retry_timeouts(lambda limit: self.client.run('get', 'pod', r['podName'], '--ignore-not-found',
                                                                 '-o', 'json', timeout=limit, priority=True),
                                   STOP_TIMEOUTS, 'get-stop-pod', self.tag)
        pod = json.loads(raw or 'null')
        if pod and pod['metadata']['uid'] == r['podUid'] and pod.get('status', {}).get('phase') == 'Running':
            # Releasing the job is idempotent. A busy node can exceed the 6s limit, so a timeout is retried with a
            # longer limit each time; any other failure still surfaces at once.
            await retry_timeouts(lambda limit: self.client_exec(STOP, timeout=limit, priority=True), STOP_TIMEOUTS, 'exec-stop', self.tag)
