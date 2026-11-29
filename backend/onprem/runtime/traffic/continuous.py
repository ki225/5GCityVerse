"""Native iperf streaming evidence, independent of observer/RTT cadence.

One collector owns one cookie for its entire lifetime. It never reconstructs
intervals from final summaries, fills gaps, or renews clocks on reads. A durable
claim remains after transport loss: an unknown remote outcome is not permission
to launch another job. Commissioned application routes need their own live
server stream; --get-server-output at client exit is insufficient.
"""

from copy import deepcopy
import json
import threading
import time
import subprocess
import re
import hashlib
import logging
from decimal import Decimal
from backend.onprem.domain.intents.policy_errors import PolicyBlocked
from backend.onprem.runtime.traffic.continuous_job_control import ContinuousClaim
from backend.onprem.runtime.traffic.interval_evidence import (
    GUARD_CHECKS,
    IntervalCollector,
    MAX_LINE,
    _number,
    _safe_guard_clock,
    _stream_failure,
    retained_sender_start,
)


# Positional argv avoids interpolating route or identity data into shell code.
# REQ-001: report the native PID before exec; exec preserves PID/starttime.
# [Ref: docs/bash-scripting-guide.md -> Strict Mode and Error Handling]
LAUNCH = '''set -euo pipefail
start=$(awk '{print $22}' /proc/$$/stat)
boot=$(cat /proc/sys/kernel/random/boot_id)
wall_before=$EPOCHREALTIME
uptime=$(cut -d' ' -f1 /proc/uptime)
wall_after=$EPOCHREALTIME
printf 'CITYVERSE_PROCESS %s %s %s %s %s %s\\n' "$$" "$start" "$boot" "$wall_before" "$uptime" "$wall_after"
exec "$@"
'''


STOP = '''set -euo pipefail
pid=$1; expected=$2; boot=$3
[[ $pid =~ ^[1-9][0-9]*$ && $expected =~ ^[0-9]+$ ]] || exit 2
[[ $(cat /proc/sys/kernel/random/boot_id) == "$boot" ]] || exit 3
[[ -e /proc/$pid/stat ]] || exit 0
[[ $(awk '{print $22}' /proc/$pid/stat) == "$expected" ]] || exit 3
[[ $(readlink /proc/$pid/exe) == */iperf3 ]] || exit 3
kill -INT "$pid"
for attempt in {1..40}; do
  [[ -e /proc/$pid/stat ]] || exit 0
  [[ $(awk '{print $22}' /proc/$pid/stat) == "$expected" ]] || exit 0
  [[ $(awk '{print $3}' /proc/$pid/stat) == Z ]] && exit 0
  sleep .1
done
exit 4
'''


def probe_stream(capability, pod, *, deadline):
    """Check actual executable help, before any listener/client mutation."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise PolicyBlocked('Continuous capability deadline expired')
    # Both immutable executable reads share one control connection. Separate
    # exec handshakes competed with the same Pod's long-lived traffic streams.
    marker = '\nCITYVERSE_IPERF_HELP_V1\n'
    output = capability._run(['exec', pod, '-c', 'traffic', '--', 'bash', '-c',
        'set -euo pipefail; iperf3 --version; printf "\\nCITYVERSE_IPERF_HELP_V1\\n"; exec iperf3 --help'],
        timeout=min(5, remaining))
    if time.monotonic() >= deadline or output.count(marker) != 1:
        raise PolicyBlocked('Continuous capability response incomplete or late')
    version, help_text = output.split(marker)
    if not version.strip():
        raise PolicyBlocked('Continuous executable version unavailable')
    if not all(flag in help_text for flag in ('--json-stream', '--forceflush', '--bind-dev', '--connect-timeout')):
        raise PolicyBlocked('Installed iperf lacks required native streaming capability')
    return {'version': version[:512], 'json_stream': True, 'forceflush': True}


class _ContinuousCohortProof:
    """Private, exact-cohort closing proof; cached Pod reads retain UID checks."""
    def __init__(self, jobs, *, pod, guard):
        self.jobs = {id(job): deepcopy(job.job) for job in jobs}
        self.reader, self.guard = pod, guard
        self.lock = threading.Lock()
        self.locks, self.pods = {}, {}

    def pod(self, *args, **kwargs):
        key = (args, tuple(sorted(kwargs.items())))
        with self.lock:
            lock = self.locks.setdefault(key, threading.Lock())
        with lock:
            if key not in self.pods:
                self.pods[key] = self.reader(*args, **kwargs)
            return self.pods[key]

    def verify(self, job):
        if self.jobs.get(id(job)) != job.job:
            raise PolicyBlocked('Continuous closing cohort identity changed')


class NativeContinuousJob:
    """One long native test; observers read it without starting traffic again.

    Application routes supply server_stream with probe(deadline),
    read(cookie,cursor,deadline)->{lines,cursor,process}, against the original
    listener. That adapter owns bounded logs and PodUID checks. A callback may
    not synthesize source intervals. No commissioned adapter means no launch.
    """
    def __init__(self, capability, job, *, guard, claim_directory, deadline,
                 lifetime_seconds=0, interval_seconds=5, server_stream=None,
                 popen=subprocess.Popen, transport_timeout=None):
        if (type(lifetime_seconds) is not int or not (lifetime_seconds == 0 or 60 <= lifetime_seconds <= 86400)
                or type(interval_seconds) is not int or not 1 <= interval_seconds <= 30
                or job.get('direction') not in ('ul', 'dl')
                or (job.get('serviceRoute') and lifetime_seconds != 0)):
            raise PolicyBlocked('Invalid continuous lifetime or observation interval')
        self.capability, self.job, self.guard = capability, deepcopy({k:v for k,v in job.items() if k not in {'scenarioTransition','nfCampaign'}}), guard
        campaign_identity = None
        if job.get('nfCampaign') is not None:
            from backend.onprem.runtime.resources.calibration import NfCampaignGrant
            if type(job['nfCampaign']) is not NfCampaignGrant or job.get('scenarioTransition') is not None:
                raise PolicyBlocked('NF campaign requires an exclusive trusted journal grant')
            campaign_identity = job['nfCampaign'].validate(job)
            self.job['nfCampaign'] = campaign_identity
        transition_grant = job.get('scenarioTransition')
        transition_identity = None
        if transition_grant is not None:
            from backend.onprem.intents.application.execution import ScenarioTransitionToken
            if type(transition_grant) is not ScenarioTransitionToken:
                raise PolicyBlocked('Scenario transition launch requires a trusted journal grant')
            transition_identity = transition_grant.validate(job)
            self.job['scenarioTransition'] = transition_identity
        self.server_stream, self.popen = server_stream, popen
        self.stop_event, self.processes, self.threads = threading.Event(), {}, []
        self.cursor = None
        binding = job['binding']
        bitrate = Decimal(str(job['offered_mbps'])) * 1_000_000
        if (not bitrate.is_finite() or not 1000 <= bitrate <= 20_000_000 or bitrate % 1000
                or re.fullmatch(r'(?:uesimtun|ueTun)[0-9]+', binding['tun']) is None):
            raise PolicyBlocked('Invalid continuous offered rate or TUN')
        identity = {'ue_pod_uid': binding['podUid'], 'server_pod_uid': job['receiver_uid'],
                    'session_key': binding.get('sessionKey') or binding.get('sessionId'),
                    'direction': job['direction'], 'offered_bps': int(bitrate),
                    'generation': binding.get('generation'), 'binding': deepcopy(binding),
                    # Never copy the entire cohort fence into every interval.
                    'round_fence': {k: (job.get('roundFence') or {}).get(k)
                                    for k in ('roundId', 'generation', 'populationRevision')},
                    'route': job.get('serviceRoute')}
        if transition_identity is not None:
            identity['scenario_transition'] = transition_identity
        if campaign_identity is not None:
            identity['nf_campaign'] = campaign_identity
        self._verify()
        if transport_timeout is not None:
            # Opening readback and the native send have different bounds.
            deadline = min(deadline, time.monotonic() + transport_timeout)
        self.probes = {'client': probe_stream(capability, job['ue_pod'], deadline=deadline)}
        if job.get('serviceRoute'):
            if server_stream is None:
                raise PolicyBlocked('Commissioned application native stream reader required')
            self.probes['server'] = server_stream.probe(deadline=deadline)
            if not self.probes['server'].get('json_stream'):
                raise PolicyBlocked('Commissioned receiver lacks native streaming support')
        else:
            self.probes['server'] = probe_stream(capability, job['receiver_pod'], deadline=deadline)
        # Claim is committed BEFORE the first process; never retry an uncertain launch.
        self.claim = ContinuousClaim(claim_directory, identity)
        self.claim.data['job'] = deepcopy(self.job)
        self.claim.data['job']['roundFence'] = deepcopy(identity['round_fence'])
        self.claim.data['dispatch']={'schema':'cityverse.continuous-dispatch/v1','roles':{'client':False,'server':False}}
        self.collector = IntervalCollector({**identity, 'job_id': self.claim.data['job_id']})
        self.claim.update('starting')
        try:
            if not job.get('serviceRoute'):
                self._launch('server', job['receiver_pod'], ['iperf3', '-s', '-1', '-B', job['endpoint'],
                    '-p', str(job['port']), '--json-stream', '--forceflush', '-i', str(interval_seconds)])
                # Readiness is a bounded socket read, never evidence of throughput.
                capability._run(['exec', job['receiver_pod'], '-c', 'traffic', '--', 'bash', '-c',
                    'set -euo pipefail; for n in {1..30}; do iperf_port=$1; '
                    'awk -v p="$(printf "%04X" "$iperf_port")" \'$2 ~ ":"p"$" && $4=="0A" {found=1} END {exit !found}\' '
                    '/proc/net/tcp /proc/net/tcp6 && exit 0; sleep .1; done; exit 1', 'cityverse', str(job['port'])],
                    timeout=max(.1, min(5, deadline - time.monotonic())))
            if time.monotonic() >= deadline:
                raise PolicyBlocked('Continuous launch deadline expired')
            client = ['iperf3', '-c', job['endpoint'], '-p', str(job['port']), '-u', '-b', str(identity['offered_bps']),
                      '-t', str(lifetime_seconds), '-l', '1200', '-B', binding['ip'], '--bind-dev', binding['tun'],
                      '--connect-timeout', str(max(1, int((deadline-time.monotonic())*1000))),
                      '--json-stream', '--forceflush', '-i', str(interval_seconds)]
            if job['direction'] == 'dl':
                client.append('-R')
            if job.get('serviceRoute'):
                self._launch_managed(interval_seconds, deadline)
            else:
                self._launch('client', job['ue_pod'], client)
            if server_stream is not None:
                thread = threading.Thread(target=self._read_application, daemon=True)
                self.threads.append(thread)
                thread.start()
            self.claim.update('running', processes=self.collector.native_processes)
        except BaseException:
            self.claim.update('unknown', processes=self.collector.native_processes)
            raise

    def _verify(self, *, proof=None, read_route=False):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        remaining_timeout(10)
        if proof is not None:
            if type(proof) is not _ContinuousCohortProof:
                raise PolicyBlocked('Continuous closing cohort proof required')
            proof.verify(self)
        pod = self.capability.pod if proof is None else proof.pod
        guard = self.guard if proof is None else proof.guard
        binding = self.job['binding']
        pod(self.job['ue_pod'], binding['podUid'])
        pod(self.job['receiver_pod'], self.job['receiver_uid'],
                            required_container=None if self.job.get('serviceRoute') else 'traffic')
        remaining_timeout(10)
        metadata=getattr(guard,'__dict__',None)
        owner=metadata if type(metadata) is dict else self.__dict__
        lock=owner.setdefault('_continuous_guard_evaluation_lock',threading.RLock())
        with lock:
            current_route = guard.read_route(binding) if read_route else None
            verified = isinstance(current_route, dict) if read_route else guard(binding)
            ordinal=owner.get('_continuous_guard_ordinal',0)+1
            owner['_continuous_guard_ordinal']=ordinal
            captured_at=time.time()
            reason=getattr(guard,'last_reason','unknown')
            raw=getattr(guard,'last_readback',None)
            readback=_safe_guard_clock(raw)
            candidates=raw.get('ownershipChecks',{}) if type(raw) is dict else {}
            checks={k:candidates[k] for k in GUARD_CHECKS if k in candidates
                and (type(candidates[k]) is bool or candidates[k] is None)} if type(candidates) is dict else {}
        if verified is not True:
            from backend.onprem.runtime.traffic.capability import OWNERSHIP_REASONS
            reason=reason if type(reason) is str and reason in OWNERSHIP_REASONS else 'unknown'
            logging.getLogger(__name__).warning('Continuous guard failed reason=%s ordinal=%s',reason,ordinal)
            error=PolicyBlocked('Continuous native PDU/session owner changed')
            error.traffic_ownership_diagnostic=dict(schemaVersion='cityverse.traffic-ownership-failure/v1',
                closingGuardVerified=False,clientReportedError=False,serverReportedError=False,
                clientErrorClass='none',serverErrorClass='none',guardReason=reason)
            error.continuous_guard_failure=dict(schemaVersion='cityverse.continuous-guard-failure/v1',
                phase='continuous_verify',ordinal=ordinal,capturedAt=captured_at,guardReason=reason,
                checks=checks)
            error.continuous_guard_readback=readback
            sink=getattr(self.capability,'failure_sink',None)
            if callable(sink):
                try:sink(dict(schema='cityverse.private-traffic-failure/v1',observed_at=captured_at,
                    generation=binding.get('generation'),direction=self.job['direction'],port=self.job['port'],
                    diagnostic=error.traffic_ownership_diagnostic,client_error=None,server_error=None,
                    guard_readback=error.continuous_guard_readback))
                except Exception:logging.getLogger(__name__).warning('Private continuous guard capture unavailable')
            raise error
        route = self.job.get('serviceRoute')
        if route and (route['address'] != self.job['endpoint']
                      or (route.get('direction_ports') or {}).get(self.job['direction'], route['port']) != self.job['port']
                      or route['application_pod_uid'] != self.job['receiver_uid']
                      or route['generation'] != binding['generation']
                      or str(route['pfcp_seid']) != str(binding['pfcpSeid'])
                      or route['upf_epoch'] != binding['upfEpoch']):
            raise PolicyBlocked('Continuous commissioned route identity changed')
        return current_route

    def _launch(self, role, pod, argv):
        self.claim.mark_dispatched(role)
        proc = self.popen(self.capability.prefix + ['exec', pod, '-c', 'traffic', '--', 'bash', '-c', LAUNCH,
                          'cityverse', *argv], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          text=True, bufsize=1)
        self.processes[role] = proc
        thread = threading.Thread(target=self._consume, args=(role, proc), daemon=True)
        self.threads.append(thread)
        thread.start()

    def _manager_transport(self):
        from backend.onprem.runtime.traffic.manager import TrafficManagerTransport
        if not hasattr(self, 'manager_transport'):
            self.manager_transport = TrafficManagerTransport()
        return self.manager_transport

    def _managed_call(self, action, *, deadline, cursor=0):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise PolicyBlocked('Continuous manager deadline expired')
        manager = self.claim.data['manager']
        reservation = manager['reservation']
        digest = hashlib.sha256(json.dumps(reservation, sort_keys=True,
            separators=(',', ':'), allow_nan=False).encode()).hexdigest()
        fence = self.claim.data['identity']['round_fence']
        if (digest != manager.get('reservationDigest') or reservation.get('token') != self.claim.data['job_id']
                or reservation.get('roundId') != fence['roundId'] or reservation.get('generation') != fence['generation']
                or reservation.get('selectedPodUid') != self.job['binding']['podUid']):
            raise PolicyBlocked('Continuous manager reservation claim changed')
        pod = self.capability.pod(self.job['ue_pod'], self.job['binding']['podUid'])
        return self._manager_transport().continuous(action, pod,
            reservation=reservation, cursor=cursor,
            timeout=min(10, remaining))

    def _launch_managed(self, interval_seconds, deadline):
        """Persist the one dispatch before the manager can own a child."""
        pod = self.capability.pod(self.job['ue_pod'], self.job['binding']['podUid'])
        transport = self._manager_transport()
        raw = transport.execute('identity', pod, timeout=min(10, max(.001, deadline-time.monotonic())),
                                maximum=256).split()
        if (len(raw) != 3 or raw[0] != 'IDENTITYv1'
                or re.fullmatch(r'[a-f0-9-]{36}', raw[1]) is None):
            raise PolicyBlocked('Continuous manager native identity unavailable')
        statuses = [s for s in pod['status']['containerStatuses'] if s['name'] == 'traffic']
        if len(statuses) != 1:
            raise PolicyBlocked('Continuous manager incarnation ambiguous')
        status, binding, job = statuses[0], self.job['binding'], self.job
        fence = self.claim.data['identity']['round_fence']
        if type(fence.get('roundId')) is not str or not fence['roundId'] or type(fence.get('generation')) is not int or fence['generation'] < 1:
            raise PolicyBlocked('Continuous manager round authority unavailable')
        reservation = dict(schemaVersion='cityverse.continuous/v1', token=self.claim.data['job_id'],
            roundId=fence['roundId'], generation=fence['generation'], intervalSeconds=interval_seconds,
            selectedRole='client', selectedPodUid=binding['podUid'], selectedBootId=raw[1], selectedNetns=raw[2],
            roles=[dict(role='client', pod=job['ue_pod'], namespace=pod['metadata']['namespace'],
                podUid=binding['podUid'], bootId=raw[1], netns=raw[2],
                containerID=status['containerID'], restartCount=status['restartCount'])],
            jobs=[dict(key=hashlib.sha256(str(self.claim.data['identity']['session_key']).encode()).hexdigest()[:32],
                endpoint=job['endpoint'], port=job['port'], ueIp=binding['ip'], tun=binding['tun'],
                direction=job['direction'], offeredKbps=self.claim.data['identity']['offered_bps']//1000,
                uePod=job['ue_pod'], ueUid=binding['podUid'], receiverPod=job['receiver_pod'], receiverUid=job['receiver_uid'])])
        digest = hashlib.sha256(json.dumps(reservation, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()
        with self.claim.lock:
            self.claim.data = self.claim._latest()
            self.claim.data['manager'] = dict(reservation=reservation, reservationDigest=digest, cursor=0)
            self.claim._persist()
        self.claim.mark_dispatched('client')
        result = self._managed_call('start', deadline=deadline)
        self._accept_managed_result(result, ingest=False)
        thread = threading.Thread(target=self._read_managed, daemon=True)
        self.threads.append(thread)
        thread.start()

    def _accept_managed_result(self, result, *, ingest):
        native, clock = result.get('process'), result.get('clock')
        if (type(native) is not dict or type(native.get('pid')) is not int or native['pid'] < 1
                or type(native.get('starttime')) is not str or not native['starttime'].isdigit()
                or native.get('processGroup') != str(native['pid'])
                or native.get('boot_id') != self.claim.data['manager']['reservation']['selectedBootId']
                or type(clock) is not dict or clock.get('boot_id') != native['boot_id']):
            raise PolicyBlocked('Continuous manager process identity invalid')
        for field in ('wall_before', 'wall_after', 'boottime_before', 'boottime_after'):
            _number(clock.get(field))
        if clock['wall_after'] < clock['wall_before'] or clock['boottime_after'] < clock['boottime_before']:
            raise PolicyBlocked('Continuous manager clock invalid')
        with self.collector.lock:
            previous = self.collector.native_processes.get('client')
            if previous is not None and previous != native:
                raise PolicyBlocked('Continuous manager native child changed')
            original = self.collector.clock_mappings.get('client')
            if original is not None:
                old = (original['wall_before']-original['boottime_after'],
                       original['wall_after']-original['boottime_before'])
                new = (clock['wall_before']-clock['boottime_after'],
                       clock['wall_after']-clock['boottime_before'])
                if max(old[0], new[0]) > min(old[1], new[1]) + .000001:
                    raise PolicyBlocked('Continuous manager wall/boot offset changed')
            self.collector.native_processes['client'] = deepcopy(native)
            self.collector.clock_mappings.setdefault('client', deepcopy(clock))
            self.claim.update(None, processes=self.collector.native_processes)
            with self.claim.lock:
                self.claim.data = self.claim._latest()
                self.claim.data['manager']['lastReadback'] = dict(clock=deepcopy(clock),
                    requestClock=deepcopy(result.get('requestClock')), state=result['state'],
                    absenceProven=result['absenceProven'], reservationDigest=result['reservationDigest'])
                self.claim._persist()
            if ingest:
                for line in result['lines']:
                    event = json.loads(line)
                    if event.get('event') == 'start':
                        connected = event['data']['connected']
                        if (len(connected) != 1 or connected[0]['local_host'] != self.job['binding']['ip']
                                or connected[0]['remote_host'] != self.job['endpoint']
                                or connected[0]['remote_port'] != self.job['port']):
                            raise PolicyBlocked('Continuous client socket binding mismatch')
                    self.collector.ingest('client', line)
                with self.claim.lock:
                    self.claim.data = self.claim._latest()
                    self.claim.data['manager']['cursor'] = result['cursor']
                    self.claim._persist()

    def _read_managed(self):
        try:
            interval = self.claim.data['manager']['reservation']['intervalSeconds']
            while not self.stop_event.wait(min(2, interval/4)):
                try:
                    result = self._managed_call('read', deadline=time.monotonic()+10,
                        cursor=self.claim.data['manager']['cursor'])
                except (TimeoutError,subprocess.TimeoutExpired):
                    # A cursor-indexed read does not start or alter the producer.
                    # Keep its last confirmed cursor and suppress publication
                    # until the same reservation and process answer again.
                    with self.collector.lock:
                        self.collector.pending_reads.add('client')
                    continue
                if result['state'] != 'RUNNING':
                    raise PolicyBlocked('Continuous manager job ended')
                self._accept_managed_result(result, ingest=True)
                with self.collector.lock:
                    self.collector.pending_reads.discard('client')
                sampler = getattr(self, 'application_probe_sampler', None)
                if callable(sampler) and not self.stop_event.is_set():
                    sampler()
        except Exception as error:
            if not self.stop_event.is_set():
                _stream_failure(error, 'client')
                self.collector.fail('native_stream_unavailable')
                self.claim.update('unknown', processes=self.collector.native_processes)

    def confirm_managed(self, *, absent, deadline):
        """Read-only native ownership confirmation, including cold recovery."""
        result = self._managed_call('status', deadline=deadline)
        self._accept_managed_result(result, ingest=False)
        if ((absent and (result['state'] != 'STOPPED' or result['absenceProven'] is not True))
                or (not absent and (result['state'] != 'RUNNING' or result['absenceProven']))):
            raise PolicyBlocked('Continuous manager current process state is unproven')
        return deepcopy(self.collector.native_processes['client'])

    def _consume(self, role, proc):
        try:
            while not self.stop_event.is_set():
                line = proc.stdout.readline(MAX_LINE + 1)
                if not line or self.stop_event.is_set():
                    break
                if line.startswith('CITYVERSE_PROCESS '):
                    fields = line.split()
                    if (len(fields) != 7 or not fields[1].isdigit() or not fields[2].isdigit()
                            or re.fullmatch(r'[a-f0-9-]{36}', fields[3]) is None
                            or role in self.collector.native_processes):
                        raise PolicyBlocked('Invalid native process receipt')
                    with self.collector.lock:
                        self.collector.native_processes[role] = dict(pid=int(fields[1]), starttime=fields[2], boot_id=fields[3])
                        uptime = _number(float(fields[5]))
                        self.collector.clock_mappings[role] = dict(boot_id=fields[3],
                            wall_before=_number(float(fields[4])), wall_after=_number(float(fields[6])),
                            boottime_before=uptime, boottime_after=uptime+.01)
                        self.claim.update(None, processes=self.collector.native_processes)
                    continue
                event = json.loads(line)
                if role == 'client' and event.get('event') == 'start':
                    connected = event['data']['connected']
                    if (len(connected) != 1 or connected[0]['local_host'] != self.job['binding']['ip']
                            or connected[0]['remote_host'] != self.job['endpoint']
                            or connected[0]['remote_port'] != self.job['port']):
                        raise PolicyBlocked('Continuous client socket binding mismatch')
                self.collector.ingest(role, line)
            if not self.stop_event.is_set():
                self.collector.fail('native_transport_ended')
        except Exception as error:
            if not self.stop_event.is_set():
                _stream_failure(error, role)
                self.collector.fail('native_stream_unavailable')
        finally:
            if not self.stop_event.is_set():
                self.claim.update('unknown', processes=self.collector.native_processes)

    def _read_application(self):
        from backend.onprem.runtime.resources.application_readback import ApplicationStreamReadTimeout
        try:
            interval = (self.claim.data.get('manager') or {}).get('reservation',{}).get('intervalSeconds',1)
            while not self.stop_event.wait(min(2,interval/4)):
                start = self.collector.starts.get('client')
                if start is None:
                    continue
                try:
                    result = self.server_stream.read(start['cookie'], self.cursor, deadline=time.monotonic() + 10)
                except (ApplicationStreamReadTimeout,TimeoutError,subprocess.TimeoutExpired):
                    with self.collector.lock:
                        self.collector.pending_reads.add('server')
                    continue
                lines = result['lines']
                if len(lines) > 128 or sum(len(line) for line in lines) > MAX_LINE:
                    raise PolicyBlocked('Unbounded application stream read')
                self._accept_application_result(result)
                with self.collector.lock:
                    self.collector.pending_reads.discard('server')
        except Exception as error:
            _stream_failure(error, 'application')
            self.collector.fail('application_stream_unavailable')
            self.claim.update('unknown', processes=self.collector.native_processes)

    def _accept_application_result(self,result):
        """Keep the process's first mapping; re-reads never retime history."""
        native=result['process'];previous=self.collector.native_processes.get('server')
        if previous is not None and previous!=native:
            raise PolicyBlocked('Native receiver process identity changed')
        mapping=result.get('clock_mapping') or native.get('clock_mapping')
        original=self.collector.clock_mappings.get('server')
        if mapping is not None:
            if mapping.get('boot_id')!=native.get('boot_id'):
                raise PolicyBlocked('Native receiver mapping boot changed')
            if original is not None:
                def offset(value):
                    resolution=0 if value.get('resolution_applied') is True else value.get('resolution_seconds',0)
                    return (value['wall_before']-value['boottime_after']-resolution,
                            value['wall_after']-value['boottime_before'])
                old,new=offset(original),offset(mapping)
                if max(old[0],new[0])>min(old[1],new[1])+.000001:
                    raise PolicyBlocked('Native receiver wall/boot offset changed')
            else:self.collector.clock_mappings['server']=deepcopy(mapping)
        self.collector.native_processes['server']=deepcopy(native)
        self.claim.update(None,processes=self.collector.native_processes)
        for line in result['lines']:self.collector.ingest('server',line)
        self.cursor=result['cursor']

    def read(self, *, not_before, count=6, now=None):
        self._verify()
        return self.collector.read(not_before=not_before, count=count, now=now)

    def stop(self, *, deadline):
        """Only scenario cancellation stops traffic. Intent completion must not."""
        self.stop_event.set()
        try:
            if self.claim.data.get('manager') is not None:
                # Cold recovery is readback only. A lost start reply never grants
                # another start or permission to kill an unverified PID.
                result = self._managed_call('status', deadline=deadline)
                self._accept_managed_result(result, ingest=False)
                result = self._managed_call('stop', deadline=deadline)
                self._accept_managed_result(result, ingest=False)
                if result['state'] != 'STOPPED' or result['absenceProven'] is not True:
                    raise PolicyBlocked('Continuous manager absence unproven')
                self.claim.update('stopped', processes=self.collector.native_processes)
                return
            roles = ('client',) if self.job.get('serviceRoute') else ('client', 'server')
            for role in roles:
                proc = self.processes.get(role)
                native = self.collector.native_processes.get(role)
                dispatch = self.claim.data.get('dispatch',{})
                if (native is None and dispatch.get('schema')=='cityverse.continuous-dispatch/v1'
                        and dispatch.get('roles',{}).get(role) is False):
                    continue  # A durable non-dispatch is not a missing receipt.
                if native is None or deadline <= time.monotonic():
                    raise PolicyBlocked('Remote native process outcome unknown')
                pod = self.job['ue_pod'] if role == 'client' else self.job['receiver_pod']
                self.capability.pod(pod, self.job['binding']['podUid'] if role == 'client' else self.job['receiver_uid'])
                self.capability._run(['exec', pod, '-c', 'traffic', '--', 'bash', '-c', STOP, 'cityverse',
                    str(native['pid']), native['starttime'], native['boot_id']], timeout=min(5, deadline - time.monotonic()))
                if proc is not None:
                    proc.terminate()
                    proc.wait(timeout=max(.1, min(2, deadline - time.monotonic())))
            self.claim.update('stopped', processes=self.collector.native_processes)
        except Exception:
            self.claim.update('unknown', processes=self.collector.native_processes)
            raise

    @classmethod
    def observe_running(cls, capability, claim, job, guard, stream, *, deadline, anchor_report=None):
        """Reattach readers to one existing managed UL process. No native launch is issued."""
        if (not job.get('serviceRoute') or job['direction'] != 'ul' or not claim.data.get('manager')
                or claim.data.get('state') not in {'running','unknown'}
                or claim.data['dispatch']['roles'].get('client') is not True):
            raise PolicyBlocked('A previously dispatched managed application workload is required')
        value = cls.resume_for_stop(capability,claim.path)
        value.job, value.guard, value.server_stream = job, guard, stream
        from backend.onprem.runtime.resources.application_readback import ApplicationStreamReadTimeout
        def probe(read, *args):
            try:
                return read(*args, deadline=deadline)
            except (ApplicationStreamReadTimeout,TimeoutError,subprocess.TimeoutExpired):
                if time.monotonic() >= deadline:
                    raise
                return read(*args, deadline=deadline)
        value.probes = {'client': probe(probe_stream,capability,job['ue_pod']),
                        'server': probe(stream.probe)}
        original = claim.data['processes']['client']
        anchor=retained_sender_start(claim.data,job,anchor_report)
        cursor=claim.data['manager']['cursor'] if anchor else 0
        first = value._managed_call('read',deadline=deadline,cursor=cursor)
        if (first.get('state') != 'RUNNING' or first.get('absenceProven') is not False
                or first.get('process') != original or (not anchor and
                    (not first.get('lines') or json.loads(first['lines'][0]).get('event') != 'start'))):
            raise PolicyBlocked('Original running sender and first stream record required')
        if anchor and cursor:
            value.collector.starts['client']=anchor
            # The manager's saved byte cursor opens a new observed segment.
            # No interval is inferred for the gap between the durable report
            # and these new bytes. Every subsequent interval must be contiguous.
            value.collector.retained_interval_floor['client']=_number(anchor_report['senderInterval']['relative_end'])
        value._accept_managed_result(first,ingest=True)
        start = value.collector.starts['client']
        lines,process,_ = stream.read_current_interval(start['cookie'],start['epoch'],deadline)
        # Recover every retained interval from the original start, then resume
        # ordinary bounded log polling at the exact last line hash.
        cursor = dict(count=len(lines),sha256=hashlib.sha256(('\n'+'\n'.join(lines)).encode()).hexdigest(),
                      process=process,start_line=lines[0],last_line_sha256=hashlib.sha256(lines[-1].encode()).hexdigest())
        value._accept_application_result(dict(process=process,lines=lines,cursor=cursor,clock_mapping=stream.clock_mapping))
        if value.confirm_managed(absent=False,deadline=deadline) != original:
            raise PolicyBlocked('Original workload changed while reopening observation')
        value.claim.update('running',processes=value.collector.native_processes)
        for reader in (value._read_managed,value._read_application):
            thread = threading.Thread(target=reader,daemon=True)
            value.threads.append(thread)
            thread.start()
        return value

    @classmethod
    def resume_for_stop(cls, capability, path):
        """Recover cancellation ownership from disk, without launching a job."""
        claim = ContinuousClaim.resume(path)
        if not isinstance(claim.data.get('job'), dict):
            raise PolicyBlocked('Continuous claim lacks immutable native job')
        value = cls.__new__(cls)
        value.capability, value.claim = capability, claim
        value.job = claim.data['job']
        value.stop_event, value.processes, value.threads = threading.Event(), {}, []
        value.collector = IntervalCollector({**claim.data['identity'], 'job_id': claim.data['job_id']})
        value.collector.native_processes = deepcopy(claim.data['processes'])
        # No read/start API is granted on this recovered object. Only exact-PID
        # cancellation is possible; missing receipts keep outcome unknown.
        value.guard = lambda _: False
        return value
