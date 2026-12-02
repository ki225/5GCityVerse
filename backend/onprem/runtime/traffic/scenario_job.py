"""A run/demand scoped iperf client and its two native interval streams."""
import asyncio
import json
import logging
import math
import time
from datetime import datetime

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


class SampleSkipped(KubectlTimeout):
    """A sampling read timed out after its retries; the sample is dropped, which is not yet a measurement error."""


async def retry_timeouts(call, limits, label='kubectl'):
    """await call(limit) for each limit in turn; only a KubectlTimeout moves on to the next, longer limit.

    The last timeout is raised. Any other failure surfaces at once. label (the command type, e.g. exec / logs) names
    the retries in the log: each timeout, and whether the retry that followed succeeded."""
    retried = False
    for attempt, limit in enumerate(limits, 1):
        try:
            result = await call(limit)
        except KubectlTimeout:
            LOG.info('kubectl %s timed out on attempt %d/%d (limit %ss)', label, attempt, len(limits), limit)
            if attempt == len(limits):
                raise
            retried = True
        else:
            if retried:
                LOG.info('kubectl %s retry succeeded on attempt %d/%d (limit %ss)', label, attempt, len(limits), limit)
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


class ScenarioJob:
    def __init__(self, cache, row):
        self.cache, self.client, self.row = cache, cache.client, row
        self._probe = None  # newest completed echo result not yet attached to a sample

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
        status = await retry_timeouts(launch, READ_TIMEOUTS, 'exec-start')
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

    async def probe_loop(self, offset=0):
        """Probe on its own timer, keeping only the newest result for the next sample to carry."""
        await asyncio.sleep(offset)
        while True:
            started = time.monotonic()
            self._probe = await self.echo()
            await asyncio.sleep(max(0, ECHO_INTERVAL - (time.monotonic() - started)))

    def take_probe(self):
        """The newest probe result, once: a probe is attached to one sample so it is never counted twice in a window."""
        probe, self._probe = self._probe, None
        return probe

    async def sample(self, *, probe=False):
        started = time.time()
        r = self.row
        if not self.cache.get('Pod', r['podName'], uid=r['podUid']):
            raise RuntimeError('UE Pod disappeared')
        if not self.cache.get('Pod', r['applicationInstanceId'], uid=r['applicationPodUid']):
            raise RuntimeError('Application Pod disappeared')
        read = 'd=/tmp/cityverse-job-$1; if [ -f "$d/done" ]; then echo "iperf process exited"; fi; '                'if [ -f "$d/error" ]; then cat "$d/error"; fi; if [ -f "$d/last" ]; then cat "$d/last"; fi'
        results = await asyncio.gather(
            retry_timeouts(lambda limit: self.client_exec(read, timeout=limit), READ_TIMEOUTS, 'exec'),
            retry_timeouts(lambda limit: self.client.run('logs', r['applicationInstanceId'], '-c', r['listener'],
                                                         '--tail=12', '--timestamps=true', timeout=limit), READ_TIMEOUTS, 'logs'),
            return_exceptions=True)
        failures = [x for x in results if isinstance(x, BaseException)]
        if failures:
            hard = next((x for x in failures if not isinstance(x, KubectlTimeout)), None)
            if hard is not None:
                raise hard
            raise SampleSkipped(str(failures[0]))
        (client, server), echo = results, self.take_probe() if probe else None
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
        pod = json.loads(await self.client.run('get', 'pod', r['podName'], '--ignore-not-found',
                                               '-o', 'json', priority=True) or 'null')
        if pod and pod['metadata']['uid'] == r['podUid'] and pod.get('status', {}).get('phase') == 'Running':
            # Releasing the job is idempotent. A busy node can exceed the 6s limit, so a timeout is retried with a
            # longer limit each time; any other failure still surfaces at once.
            await retry_timeouts(lambda limit: self.client_exec(STOP, timeout=limit, priority=True), STOP_TIMEOUTS, 'exec-stop')
