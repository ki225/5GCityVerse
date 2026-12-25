"""A run/demand scoped iperf client and its two native interval streams."""
import asyncio
import contextlib
import json
import math
import time
from datetime import datetime
from backend.onprem.domain.evidence.measurements import received
from backend.onprem.domain.scenarios.decision_results import echo_matches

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
        stamp=$(date +%s.%N)
        case "$stamp" in *N*) stamp=$(date +%s);; esac
        { tail -n 15 "$dir/last" 2>/dev/null || true; printf '%s %s\n' "$stamp" "$line"; } > "$dir/next" && mv "$dir/next" "$dir/last"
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


def receiver_window(output, since, until=None, *, counts=False):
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
            if not stamp or not usable(value, False) or abs(value['end'] - value['start'] - value['seconds']) > .05:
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


def echo_profile(template):
    profile = template.get('application_probe', {})
    return {key: profile[key] for key in ('port', 'count', 'intervalMs', 'responseTimeoutMs', 'lateGraceMs')
            if key in profile}


class ScenarioJob:
    def __init__(self, cache, row):
        self.cache, self.client, self.row = cache, cache.client, row

    def client_exec(self, script, *args, job=None):
        r = self.row
        return self.client.run('exec', r['podName'], '-c', 'traffic', '--', 'sh', '-c',
                               script, 'scenario-job', job or r['jobId'], *args, timeout=6)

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
                        '-l', '1200', '-t', '0', '-B', r['ueIp'], '--bind-dev', r['tun'],
                        '--connect-timeout', '3000', '--json-stream', '--forceflush', '-i', '1']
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

    async def sample(self, *, probe=False):
        r = self.row
        if not self.cache.get('Pod', r['podName'], uid=r['podUid']):
            raise RuntimeError('UE Pod disappeared')
        if not self.cache.get('Pod', r['applicationInstanceId'], uid=r['applicationPodUid']):
            raise RuntimeError('Application Pod disappeared')
        echo = await self.echo() if probe else None
        started = time.time()
        legs = self.legs()
        outputs = await asyncio.gather(*(call for _, job, _, listener in legs for call in (
            self.client_exec('d=/tmp/cityverse-job-$1; '
                             'if [ -f "$d/done" ]; then echo "iperf process exited"; fi; '
                             'if [ -f "$d/last" ]; then cat "$d/last"; fi; '
                             'if [ -f "$d/error" ]; then cat "$d/error"; fi', job=job),
            self.client.run('logs', r['applicationInstanceId'], '-c', listener, '--tail=16',
                            '--timestamps=true', timeout=6))))
        samples, errors, client_ended = [], [], False
        for index, (direction, job, _, _) in enumerate(legs):
            try:
                samples.append(self.measure(direction, job, *outputs[index * 2:index * 2 + 2], echo, started))
            except IperfEnded as error:
                errors.append((direction + ' ' if len(legs) > 1 else '') + str(error))
                client_ended = client_ended or error.client_ended
        if errors:
            raise IperfEnded(' | '.join(errors), client_ended=client_ended)
        if not all(samples):
            return None
        if echo and 'error' not in echo and not all(
                echo_matches(s, echo)
                for s in samples):
            echo = {'error': 'Echo and receiver windows do not match'}
        for sample in samples:
            sample['applicationProbe'] = echo
        if len(samples) == 1:
            return samples[0]
        return dict(samples[0], direction='bidirectional', downlink=samples[1])

    def measure(self, direction, job, client, server, echo, sampled):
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
        if errors:
            raise IperfEnded(' | '.join(errors), client_ended=client_ended)
        ended = (echo or {}).get('windowEnd')
        window = receiver_window(server if uplink else client, r.get('jobStartedAt'),
                                 ended + 1 if ended else None, counts=True)
        client, server = client_counter, server_counter
        sender, receiver = (client, server) if uplink else (server, client)
        if not receiver or (receiver.get('closedAt') and receiver['closedAt'] < r.get('jobStartedAt', 0)):
            return None
        counted = window or receiver
        return dict({'receiverWindow': window} if window else {}, nativeJobId=job,
                    jobStartedAt=r.get('jobStartedAt'), direction=direction, receivedBytes=counted['bytes'],
                    receivedMbps=counted['bits_per_second'] / 1e6, seconds=counted['seconds'],
                    packets=counted.get('packets'), lostPackets=counted.get('lost_packets'),
                    receiverInterval=receiver, senderInterval=sender, sampledAt=sampled,
                    windowOpenedAt=(counted.get('closedAt') or 0) - counted['seconds'])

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
                        if received(sample):
                            sample = await self.sample(probe=True)
                    except IperfEnded as error:
                        last_error = str(error)
                        # Older receiver Pods can still emit probe-only end events.
                        restart = error.client_ended
                        if not restart:
                            await asyncio.sleep(.5)
                        continue
                    if sample:
                        if received(sample):
                            break
                        last_error = 'receiver interval has zero throughput'
                    await asyncio.sleep(.5)
        except TimeoutError:
            raise TimeoutError(f"No valid receiver interval for job {self.row['jobId']} within 30s: "
                               f"{last_error}{restart_error}") from None

        return dict(restarted, receiverVerified=True, receiverMeasurement=sample, workloadReports=[sample])

    async def stop(self):
        r = self.row
        pod = json.loads(await self.client.run('get', 'pod', r['podName'], '--ignore-not-found',
                                               '-o', 'json') or 'null')
        if pod and pod['metadata']['uid'] == r['podUid'] and pod.get('status', {}).get('phase') == 'Running':
            results = await asyncio.gather(*(self.client_exec(STOP, job=job) for _, job, _, _ in self.legs()),
                                           return_exceptions=True)
            for result in results:
                if isinstance(result, BaseException):
                    raise result
