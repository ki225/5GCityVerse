"""Actual UDP iperf3 UL/reverse-DL diagnostics and owned scenario streams.

Requires optional pinned `traffic` sidecars in UE and N6 Pods. No synthetic
rates, Pod creation or interface changes. Persistent jobs have separate durable
ownership and exact-process cancellation in continuous.py. Effectful
commands are never retried; fixed read preflights share one bounded deadline.
"""
from backend.onprem.domain.evidence.measurements import (
    ReceiverWindowBlocked,
    receiver_summary,
    sender_summary,
    sender_window_diagnostic,
)
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import ipaddress
import json
import math
import logging
import os
import re
import subprocess
import time

from backend.onprem.domain.intents.policy_errors import PolicyBlocked


# Inner IPv4/UDP is 28 bytes; 1200 + 28 stays below the current upfgtp MTU 1464.
UDP_PAYLOAD_BYTES = 1200
COMMAND_DIAGNOSTIC_SCHEMA = 'cityverse.traffic-command-failure/v1'
COMMAND_OUTPUT_LIMIT = 512
COMMAND_STAGES = frozenset({'scoped_command', 'pod_read', 'ue_address_read',
    'ue_iperf_version', 'receiver_iperf_version', 'receiver_server', 'ue_client'})


class ControlPlaneReadUnavailable(PolicyBlocked):
    """A fixed read preflight could not reach the Kubernetes API; no flow result."""


def _retryable_read_transport(args,stderr):
    # Match exact read argv shapes, not a caller-controlled stage label.
    read=(len(args)==5 and args[:2]==['get','pod'] and args[3:]==['-o','json'])
    if len(args)>=7 and args[0]=='exec' and args[2:4]==['-c','traffic'] and args[4]=='--':
        read=args[5:]==['iperf3','--version']
    if len(args)>=7 and args[0]=='exec' and args[2:4]==['-c','ue'] and args[4]=='--':
        read=args[5:]==['ip','-j','addr','show']
    text=stderr.lower() if isinstance(stderr,str) else ''
    return bool(read and len(text)<=65536 and 'dial tcp' in text
        and any(marker in text for marker in ('unable to connect to the server','couldn\'t get current server api group list'))
        and any(reason in text for reason in ('no route to host','connection refused','i/o timeout','network is unreachable')))


def _command_stage(args):
    """Classify fixed operations without retaining a command or its arguments."""
    if args[:2] == ['get', 'pod']:
        return 'pod_read'
    if args[:1] != ['exec'] or '--' not in args:
        return 'scoped_command'
    command = args[args.index('--') + 1:]
    if command[:3] == ['ip', '-j', 'addr']:
        return 'ue_address_read'
    if command[:2] == ['iperf3', '--version']:
        return 'ue_iperf_version' if str(args[1]).startswith('cv-ue-') else 'receiver_iperf_version'
    if command[:1] == ['timeout'] and command[2:3] == ['iperf3']:
        if '-s' in command:
            return 'receiver_server'
        if '-c' in command:
            return 'ue_client'
    return 'scoped_command'


def _redacted_output(value):
    if isinstance(value, bytes):
        value = value.decode('utf-8', errors='replace')
    if not isinstance(value, str):
        value = ''
    # Bound sanitization work as well as the final public excerpt. Redaction
    # precedes output truncation so a long credential cannot leak its prefix.
    input_truncated = len(value) > 65536
    text = value[:65536]
    text = re.sub(r'\x1b\[[0-?]*[ -/]*[@-~]', '', text)
    text = re.sub(r'[\x00-\x08\x0b-\x1f\x7f]', '', text)
    text = re.sub(r'-----BEGIN [^-]*(?:KEY|CERTIFICATE)-----.*?(?:-----END [^-]+-----|$)',
                  '[REDACTED]', text, flags=re.S)
    text = re.sub(r'(?i)(https?://)[^/@\s]+@', r'\1[REDACTED]@', text)
    text = re.sub(r'(?i)\bbearer\s+[^\s,\"\'}]+', 'Bearer [REDACTED]', text)
    text = re.sub(r'(?i)(\bauthorization\b[\"\']?\s*[:=]\s*)[^\r\n,}]+', r'\1[REDACTED]', text)
    text = re.sub(r'(?i)(\b(?:authorization|api[-_ ]?key|token|password|secret|credential|client-key-data|cookie)'
                  r'\b[\"\']?\s*[:=]\s*)(?:\"[^\"\r\n]*\"?|\'[^\'\r\n]*\'?|[^\s,}\]]+)',
                  r'\1[REDACTED]', text)
    text = re.sub(r'\bsk-[A-Za-z0-9_-]{8,}\b', '[REDACTED]', text)
    text = re.sub(r'[A-Za-z0-9_+/=-]{24,}', '[REDACTED]', text)
    return text[:COMMAND_OUTPUT_LIMIT], input_truncated or len(text) > COMMAND_OUTPUT_LIMIT


def _command_diagnostic(args, *, returncode=None, timeout=None, timed_out=False, stdout='', stderr=''):
    out, out_cut = _redacted_output(stdout)
    err, err_cut = _redacted_output(stderr)
    return {'schemaVersion': COMMAND_DIAGNOSTIC_SCHEMA, 'commandStage': _command_stage(args),
        'returnCode': returncode if type(returncode) is int and -255 <= returncode <= 255 else None,
        'timedOut': timed_out is True,
        'timeoutSeconds': timeout if type(timeout) in (int, float) and math.isfinite(timeout) and 0 <= timeout <= 300 else None,
        'stdout': out, 'stderr': err, 'stdoutTruncated': out_cut, 'stderrTruncated': err_cut}


def native_command_diagnostic(error):
    """Accept only our exact local exception types and bounded scalar schema."""
    if type(error) not in (PolicyBlocked, ControlPlaneReadUnavailable, subprocess.TimeoutExpired):
        return None
    data = getattr(error, 'traffic_command_diagnostic', None)
    fields = {'schemaVersion', 'commandStage', 'returnCode', 'timedOut', 'timeoutSeconds',
              'stdout', 'stderr', 'stdoutTruncated', 'stderrTruncated'}
    if (not isinstance(data, dict) or set(data) != fields
            or data['schemaVersion'] != COMMAND_DIAGNOSTIC_SCHEMA
            or not isinstance(data['commandStage'], str) or data['commandStage'] not in COMMAND_STAGES
            or any(type(data[k]) is not bool for k in ('timedOut', 'stdoutTruncated', 'stderrTruncated'))
            or any(not isinstance(data[k], str) or len(data[k]) > COMMAND_OUTPUT_LIMIT for k in ('stdout', 'stderr'))
            or data['returnCode'] is not None and (type(data['returnCode']) is not int or not -255 <= data['returnCode'] <= 255)
            or data['timeoutSeconds'] is not None and (type(data['timeoutSeconds']) not in (int, float)
                or not math.isfinite(data['timeoutSeconds']) or not 0 <= data['timeoutSeconds'] <= 300)):
        return None
    result=dict(data)
    if type(error) is ControlPlaneReadUnavailable:
        attempts=getattr(error,'traffic_command_attempts',())
        if not isinstance(attempts,tuple) or not 1<=len(attempts)<=2:return None
        checked=[]
        for attempt in attempts:
            item=PolicyBlocked('Bounded read attempt');item.traffic_command_diagnostic=attempt
            value=native_command_diagnostic(item)
            if value is None:return None
            checked.append(value)
        result['attempts']=checked
    return result


IPERF_ERROR_CLASSES = frozenset({'none', 'connection_refused', 'server_busy', 'timeout', 'stream_failure', 'other'})


def iperf_error_class(value):
    if not value:
        return 'none'
    if not isinstance(value, str):
        return 'other'
    text = value.lower()
    if 'refused' in text:
        return 'connection_refused'
    if 'busy' in text or 'already running' in text:
        return 'server_busy'
    if 'timed out' in text or 'timeout' in text:
        return 'timeout'
    if 'stream' in text or 'control socket' in text or 'broken pipe' in text:
        return 'stream_failure'
    return 'other'


OWNERSHIP_REASONS = frozenset({'verified', 'unknown', 'round_fence_changed', 'generation_changed',
    'source_not_fresh', 'schema_invalid', 'session_missing', 'traffic_unverified',
    'identity_changed', 'route_changed', 'route_unavailable', 'native_read_unavailable'})


def native_ownership_diagnostic(error):
    """Only our exact failure and finite scalar flags may cross the API boundary."""
    if type(error) is not PolicyBlocked:
        return None
    data = getattr(error, 'traffic_ownership_diagnostic', None)
    if (type(data) is not dict or set(data) != {'schemaVersion', 'closingGuardVerified',
            'clientReportedError', 'serverReportedError', 'guardReason', 'clientErrorClass', 'serverErrorClass'}
            or data.get('schemaVersion') != 'cityverse.traffic-ownership-failure/v1'
            or any(type(data.get(k)) is not bool for k in
                ('closingGuardVerified', 'clientReportedError', 'serverReportedError'))
            or any(type(data.get(k)) is not str or data[k] not in IPERF_ERROR_CLASSES
                for k in ('clientErrorClass', 'serverErrorClass'))
            or type(data.get('guardReason')) is not str or data['guardReason'] not in OWNERSHIP_REASONS):
        return None
    return dict(data)


class IperfCapabilityTraffic:
    def start_continuous(self, job, *, guard, claim_directory, deadline,
                         lifetime_seconds=0, interval_seconds=5, server_stream=None, transport_timeout=None):
        """Start exactly one owned native test; sampling and RTT never restart it."""
        from backend.onprem.runtime.traffic.continuous import NativeContinuousJob
        return NativeContinuousJob(self, job, guard=guard, claim_directory=claim_directory,
            deadline=deadline, lifetime_seconds=lifetime_seconds, interval_seconds=interval_seconds,
            server_stream=server_stream, transport_timeout=transport_timeout)

    def __init__(self, kubectl, kubeconfig, context, namespace="free5gc-onprem", runner=subprocess.run):
        if not context or any(v in context.lower() for v in ("eks", "arn:", "minikube")):
            raise PolicyBlocked("Explicit dedicated kubeadm context required")
        self.prefix = [str(kubectl), "--kubeconfig", str(kubeconfig), "--context", context, "-n", namespace]
        self.runner = runner
        transport = os.environ.get('CITYVERSE_ONPREM_K8S_POD_READ_TRANSPORT', 'kubectl')
        if transport not in {'kubectl', 'api-https'}:
            raise PolicyBlocked('Unsupported trusted Kubernetes Pod read transport')
        self._metadata_pod_reader = None
        if transport == 'api-https':
            from backend.onprem.runtime.sources.kubernetes import KubernetesPodRead
            self._metadata_pod_reader = KubernetesPodRead(context, namespace, kubeconfig=kubeconfig, capacity=4)

    def close(self):
        reader = getattr(self, '_metadata_pod_reader', None)
        if reader is not None:
            reader.close()

    def _run(self, args, timeout=10):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        timeout=remaining_timeout(timeout)
        attempts=[]
        deadline=time.monotonic()+timeout
        for index in range(2):
            budget=remaining_timeout(min(timeout,deadline-time.monotonic()))
            if budget<=0:
                error=ControlPlaneReadUnavailable('Kubernetes read preflight unavailable')
                error.traffic_command_attempts=tuple(attempts)
                error.traffic_command_diagnostic=attempts[-1]
                raise error
            try:
                result = self.runner(self.prefix + args, text=True, capture_output=True, timeout=budget, check=False)
            except subprocess.TimeoutExpired as error:
                error.traffic_command_diagnostic = _command_diagnostic(args, timeout=budget,
                    timed_out=True, stdout=error.output, stderr=error.stderr)
                if attempts:logging.getLogger(__name__).warning('Native read preflight timed out attempts=%s',json.dumps(attempts+[error.traffic_command_diagnostic]))
                raise
            diagnostic=_command_diagnostic(args,returncode=result.returncode,timeout=budget,stdout=result.stdout,stderr=result.stderr)
            attempts.append(diagnostic)
            if not result.returncode:
                if index:logging.getLogger(__name__).warning('Native read preflight recovered attempts=%s',json.dumps(attempts))
                return result.stdout
            retryable=_retryable_read_transport(args,result.stderr)
            if retryable and index==0:
                time.sleep(min(.2,max(0,deadline-time.monotonic())))
                continue
            if retryable:
                error=ControlPlaneReadUnavailable('Kubernetes read preflight unavailable')
                error.traffic_command_attempts=tuple(attempts)
            else:error=PolicyBlocked("Scoped traffic command failed; no retry")
            if index:logging.getLogger(__name__).warning('Native read preflight failed attempts=%s',json.dumps(attempts))
            error.traffic_command_diagnostic=diagnostic
            raise error

    def pod(self, name, uid, *, required_container="traffic"):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        budget=remaining_timeout(5)
        reader = getattr(self, '_metadata_pod_reader', None)
        if reader is None:
            pod = json.loads(self._run(["get", "pod", name, "-o", "json"]))
        else:
            from backend.onprem.core.errors import EvidenceUnavailable
            try:
                pod = reader.pod(name, deadline=time.monotonic() + budget)
            except EvidenceUnavailable:
                error = PolicyBlocked('Scoped traffic command failed; no retry')
                error.traffic_command_diagnostic = _command_diagnostic(['get', 'pod'], timeout=5,
                    stderr='Native Pod metadata read unavailable')
                raise error from None
        if pod["metadata"].get("uid") != uid or pod["metadata"].get("deletionTimestamp"):
            raise PolicyBlocked("Traffic Pod UID changed or is terminating")
        if required_container is not None and not any(c["name"] == required_container for c in pod["spec"]["containers"]):
            raise PolicyBlocked("Pinned traffic sidecar is not available")
        return pod

    def sample(self, binding, ue_pod, receiver_pod, receiver_uid, endpoint, port,
               *, direction, offered_mbps=4, duration=10, guard, service_route=None, allow_zero=False):
        if service_route is not None:
            return self._sample_service(binding, ue_pod, receiver_pod, receiver_uid, endpoint, port,
                direction=direction, offered_mbps=offered_mbps, duration=duration, guard=guard, route=service_route, allow_zero=allow_zero)
        if direction not in {"ul", "dl"} or type(duration) is not int or not 5 <= duration <= 30:
            raise PolicyBlocked("Invalid fixed measurement window")
        if (type(offered_mbps) not in (int,float) or not .001 <= offered_mbps <= 20
                or not math.isfinite(offered_mbps)
                or type(port) is not int or not 1024 <= port <= 65535):
            raise PolicyBlocked("Invalid bounded traffic request")
        # Shared workload contracts use integer kbps; avoid float Mbps on the CLI.
        bitrate=Decimal(str(offered_mbps))*1_000_000
        if bitrate % 1000:
            raise PolicyBlocked("Traffic rate must be representable as integer kbps")
        ipaddress.IPv4Address(endpoint)
        ipaddress.IPv4Address(binding["ip"])
        if not re.fullmatch(r"(?:uesimtun|ueTun)[0-9]+", binding["tun"]) or not re.fullmatch(r"cv-ue-g[0-9]+-[0-9]+", ue_pod) or not re.fullmatch(r"n6-[a-z0-9-]+", receiver_pod):
            raise PolicyBlocked("Invalid traffic resource identity")
        before = self.pod(ue_pod, binding["podUid"])
        self.pod(receiver_pod, receiver_uid)
        labels = before["metadata"].get("labels", {})
        supis = json.loads(before["metadata"].get("annotations", {}).get("cityverse.io/supis", "[]"))
        if (labels.get("cityverse.io/managed-by") != "onprem-ue-controller" or
                labels.get("cityverse.io/generation") != str(binding["generation"]) or binding["supi"] not in supis):
            raise PolicyBlocked("UE traffic ownership mismatch")
        addresses = json.loads(self._run(["exec", ue_pod, "-c", "ue", "--", "ip", "-j", "addr", "show"]))
        matches = [a["ifname"] for a in addresses if any(v.get("local") == binding["ip"] for v in a.get("addr_info", []))]
        addresses_matched = matches == [binding["tun"]]
        opening_verified = guard(binding) is True if addresses_matched else False
        if not addresses_matched or not opening_verified:
            sink=getattr(self,'failure_sink',None)
            if callable(sink):
                readback=getattr(guard,'last_readback',None) if addresses_matched else None
                reason=getattr(guard,'last_reason','unknown') if addresses_matched else 'not_evaluated'
                try:
                    sink({'schema':'cityverse.private-traffic-failure/v1','phase':'opening',
                        'observed_at':readback.get('checkedAt') if isinstance(readback,dict) else None,
                        'generation':binding['generation'],'direction':direction,'port':port,
                        'diagnostic':{'schemaVersion':'cityverse.traffic-opening-failure/v1',
                            'addressesMatched':addresses_matched,'guardEvaluated':addresses_matched,
                            'guardVerified':opening_verified,'guardReason':reason if reason in OWNERSHIP_REASONS|{'not_evaluated'} else 'unknown'},
                        'client_error':None,'server_error':None,'guard_readback':readback})
                except Exception:
                    logging.getLogger(__name__).warning('Private opening traffic failure capture unavailable')
            raise PolicyBlocked("Fresh native PDU/TUN binding required")
        # Verify the executable on both targets before starting any listener.
        for name in (ue_pod, receiver_pod):
            self._run(["exec", name, "-c", "traffic", "--", "iperf3", "--version"])
        server = ["exec", receiver_pod, "-c", "traffic", "--", "timeout", str(duration + 15),
                  "iperf3", "-s", "-1", "-B", endpoint, "-p", str(port), "-J"]
        client = ["exec", ue_pod, "-c", "traffic", "--", "timeout", str(duration + 10), "iperf3",
                  "-c", endpoint, "-p", str(port), "-u", "-b", str(int(bitrate)), "-t", str(duration),
                  "-l", str(UDP_PAYLOAD_BYTES),
                  "-B", binding["ip"], "--bind-dev", binding["tun"], "-J", "--get-server-output"]
        if direction == "dl":
            client.append("-R")
        started = time.time()
        with ThreadPoolExecutor(max_workers=1) as executor:
            server_future = executor.submit(self._run, server, duration + 18)
            # Listener startup delay is not success evidence; any race fails,
            # and timeout owns termination of this one-shot server process.
            time.sleep(0.5)
            client_raw = json.loads(self._run(client, duration + 13))
            server_raw = json.loads(server_future.result(timeout=duration + 18))
        self.pod(ue_pod, binding["podUid"])
        self.pod(receiver_pod, receiver_uid)
        closing_verified = getattr(guard, 'closing', guard)(binding) is True
        client_error, server_error = bool(client_raw.get("error")), bool(server_raw.get("error"))
        if not closing_verified or client_error or server_error:
            error = PolicyBlocked("Traffic sample lost native ownership or failed")
            reason = getattr(guard, 'last_reason', 'unknown')
            error.traffic_ownership_diagnostic = {
                'schemaVersion': 'cityverse.traffic-ownership-failure/v1',
                'closingGuardVerified': closing_verified, 'clientReportedError': client_error,
                'serverReportedError': server_error,
                'clientErrorClass': iperf_error_class(client_raw.get('error')),
                'serverErrorClass': iperf_error_class(server_raw.get('error')),
                'guardReason': reason if type(reason) is str and reason in OWNERSHIP_REASONS else 'unknown'}
            sink = getattr(self, 'failure_sink', None)
            if callable(sink):
                try:
                    sink({'schema': 'cityverse.private-traffic-failure/v1', 'observed_at': time.time(),
                        'generation': binding['generation'], 'direction': direction, 'port': port,
                        'diagnostic': error.traffic_ownership_diagnostic,
                        'client_error': client_raw.get('error'), 'server_error': server_raw.get('error'),
                        'guard_readback': getattr(guard,'last_readback',None)})
                except Exception:
                    logging.getLogger(__name__).warning('Private traffic failure capture unavailable')
            raise error
        connected = client_raw.get("start", {}).get("connected", [])
        if len(connected) != 1 or connected[0].get("local_host") != binding["ip"] or connected[0].get("remote_host") != endpoint:
            raise PolicyBlocked("iperf did not use the exact UE/N6 binding")
        test = client_raw.get("start", {}).get("test_start", {})
        if (test.get("protocol") != "UDP" or test.get("reverse") != int(direction == "dl")
                or test.get("blksize") != UDP_PAYLOAD_BYTES):
            raise PolicyBlocked("Unexpected traffic direction/protocol")
        try:
            receiver = receiver_summary(server_raw if direction == "ul" else client_raw, allow_zero=allow_zero)
        except ReceiverWindowBlocked as exc:
            if direction == "dl":
                try:
                    exc.diagnostic["serverSender"] = sender_window_diagnostic(sender_summary(server_raw))
                except PolicyBlocked:
                    pass
            raise
        sender = sender_summary(client_raw if direction == "ul" else server_raw, allow_zero=allow_zero)
        if not duration - 2 <= receiver["seconds"] <= duration + 3:
            raise PolicyBlocked("Incomplete receiver measurement window")
        return {"binding": binding, "receiverPodUid": receiver_uid, "endpoint": endpoint, "port": port,
                "direction": direction, "startedAt": started, "finishedAt": time.time(), "durationSeconds": duration,
                "offeredTargetMbps": offered_mbps, "receivedMbps": receiver["bits_per_second"] / 1_000_000,
                "offeredObservedMbps": sender["bits_per_second"] / 1_000_000,
                "receivedBytes": receiver["bytes"], "packets": receiver["packets"], "lostPackets": receiver["lost_packets"],
                "client": client_raw, "server": server_raw, "source": "native-iperf3-receiver"}

    def _sample_service(self, binding, ue_pod, receiver_pod, receiver_uid, endpoint, port,
                        *, direction, offered_mbps, duration, guard, route, allow_zero=False):
        """Measure an existing commissioned persistent application iperf server."""
        if (direction not in {'ul','dl'} or type(duration) is not int or not 5<=duration<=30
                or type(offered_mbps) not in (int,float) or not math.isfinite(offered_mbps) or not .001<=offered_mbps<=20
                or type(port) is not int or not 1024<=port<=65535
                or endpoint!=route['address'] or port!=route['port']
                or receiver_uid!=route['application_pod_uid'] or receiver_pod!=route['receiver_pod']
                or route['generation']!=binding['generation'] or route['upf_epoch']!=binding['upfEpoch']
                or route['upf_target_id']!=binding['upf'] or str(route['pfcp_seid'])!=str(binding['pfcpSeid'])):
            raise PolicyBlocked('Invalid commissioned persistent application flow')
        for address in (endpoint, route['receiver_address'], route['receiver_peer'], binding['ip']):
            ipaddress.IPv4Address(address)
        if (re.fullmatch(r'cv-ue-g[0-9]+-[0-9]+',ue_pod) is None
                or re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}',receiver_pod) is None
                or re.fullmatch(r'(?:uesimtun|ueTun)[0-9]+',binding['tun']) is None):
            raise PolicyBlocked('Invalid native service flow Pod/TUN identity')
        before=self.pod(ue_pod,binding['podUid'])
        self.pod(receiver_pod,receiver_uid,required_container=None)
        labels=before['metadata'].get('labels',{})
        supis=json.loads(before['metadata'].get('annotations',{}).get('cityverse.io/supis','[]'))
        if (labels.get('cityverse.io/managed-by')!='onprem-ue-controller'
                or labels.get('cityverse.io/generation')!=str(binding['generation']) or binding['supi'] not in supis):
            raise PolicyBlocked('UE service flow ownership mismatch')
        addresses=json.loads(self._run(['exec',ue_pod,'-c','ue','--','ip','-j','addr','show']))
        matches=[a['ifname'] for a in addresses if any(v.get('local')==binding['ip'] for v in a.get('addr_info',[]))]
        if matches!=[binding['tun']] or guard(binding) is not True:
            raise PolicyBlocked('Fresh native service PDU/TUN route required')
        bitrate=Decimal(str(offered_mbps))*1_000_000
        if bitrate%1000:raise PolicyBlocked('Service offered load must use integer kbps')
        client=['exec',ue_pod,'-c','traffic','--','timeout',str(duration+10),'iperf3',
            '-c',endpoint,'-p',str(port),'-u','-b',str(int(bitrate)),'-t',str(duration),
            '-l',str(UDP_PAYLOAD_BYTES),'-B',binding['ip'],'--bind-dev',binding['tun'],'-J','--get-server-output']
        if direction=='dl':client.append('-R')
        started=time.time()
        client_raw=json.loads(self._run(client,duration+13))
        server_raw=client_raw.get('server_output_json')
        self.pod(ue_pod,binding['podUid']);self.pod(receiver_pod,receiver_uid,required_container=None)
        if (guard(binding) is not True or client_raw.get('error') or not isinstance(server_raw,dict) or server_raw.get('error')):
            raise PolicyBlocked('Persistent application receiver evidence unavailable or ownership changed')
        connected=client_raw.get('start',{}).get('connected',[])
        peer=server_raw.get('start',{}).get('connected',[])
        cookie=client_raw.get('start',{}).get('cookie')
        if (len(connected)!=1 or connected[0].get('local_host')!=binding['ip'] or connected[0].get('remote_host')!=endpoint
                or connected[0].get('remote_port')!=port or len(peer)!=1
                or peer[0].get('local_host')!=route['receiver_address'] or peer[0].get('local_port')!=port
                or peer[0].get('remote_host')!=route['receiver_peer'] or not isinstance(cookie,str) or not cookie
                or server_raw.get('start',{}).get('cookie')!=cookie):
            raise PolicyBlocked('Native application receiver socket/cookie route mismatch')
        test=client_raw.get('start',{}).get('test_start',{})
        if test.get('protocol')!='UDP' or test.get('reverse')!=int(direction=='dl') or test.get('blksize')!=UDP_PAYLOAD_BYTES:
            raise PolicyBlocked('Unexpected native service flow protocol or direction')
        receiver=receiver_summary(server_raw if direction=='ul' else client_raw, allow_zero=allow_zero)
        sender=sender_summary(client_raw if direction=='ul' else server_raw, allow_zero=allow_zero)
        if not duration-2<=receiver['seconds']<=duration+3:
            raise PolicyBlocked('Incomplete native application receiver window')
        return {'binding':binding,'receiverPodUid':receiver_uid,'endpoint':endpoint,'port':port,'direction':direction,
            'startedAt':started,'finishedAt':time.time(),'durationSeconds':duration,'offeredTargetMbps':offered_mbps,
            'receivedMbps':receiver['bits_per_second']/1_000_000,'offeredObservedMbps':sender['bits_per_second']/1_000_000,
            'receivedBytes':receiver['bytes'],'packets':receiver['packets'],'lostPackets':receiver['lost_packets'],
            'client':client_raw,'server':server_raw,'source':'native-iperf3-receiver','serviceRoute':route,
            'flow_id':cookie+':'+direction}
