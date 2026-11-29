"""Read and verify native application Pods against their manifests."""
from backend.onprem.core.time_codec import iso_datetime
import ipaddress
import hashlib
import json
import math
import re
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from backend.onprem.domain.city.profiles import DIRECTIONAL_RECEIVER_INTERVAL_SECONDS
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.domain.intents.contracts import compact_json_digest as digest
from backend.onprem.domain.capacity.pod_requests import _cpu_millis, _memory_bytes
from copy import deepcopy

ACTIVITY_SCRIPT = r'''set -eu
port=$(printf '%04X' "$1")
owners=""
if [ "$(cat /proc/1/comm)" = iperf3 ]; then
    for fd in /proc/1/fd/*; do
        link=$(readlink "$fd") || continue
        case "$link" in socket:\[*\]) owners="$owners ${link#socket:}" ;; esac
    done
fi
awk -v port="$port" -v owners="$owners " '
FNR>1 {
    split($2, local, ":"); split($3, remote, ":")
    if (toupper(local[2]) != port) next
    owned = index(owners, " [" $10 "] ") > 0
    if (FILENAME ~ /tcp/ && $4 == "0A") { listening=1; if (owned) listener=1; next }
    if (FILENAME ~ /tcp/ && $4 != "01") next
    active++
    if (!owned || $4 != "01" || remote[2] == "0000") next
    pair=local[1] "/" remote[1]
    if (FILENAME ~ /udp/) datagrams[pair]++
    else controls[pair]++
}
END {
    # One commissioned iperf3 test uses one TCP control socket and one
    # connected UDP socket. Require the listener and both inodes to be owned
    # by this container and the native local/peer address pair to agree.
    for (p in controls) if (listener && controls[p] == 1 && datagrams[p] == 1) pairs++
    printf "%d %d %d\n", active-pairs, listening, pairs
}' /proc/net/tcp /proc/net/tcp6 /proc/net/udp /proc/net/udp6
'''


INTERFACE_SCRIPT = "import socket,fcntl,struct,sys;s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM);print(socket.inet_ntoa(fcntl.ioctl(s.fileno(),0x8915,struct.pack('256s',sys.argv[1].encode()))[20:24]))"


INTERFACE_PERL = 'use Socket; socket(my $s,AF_INET,SOCK_DGRAM,0) or die; my $r=pack("a16a24",$ARGV[0],""); ioctl($s,0x8915,$r) or die; print inet_ntoa(substr($r,20,4));'


class ApplicationStreamReadTimeout(ActuationBlocked):
    """A bounded read can be repeated with the same cookie and cursor."""


class ApplicationReadback:
    def __init__(self, client, *, clock=time.time):
        self.client, self.clock = client, clock

    def _pod(self, name):
        rows = self.client.call('get', 'pods', '--field-selector', 'metadata.name=' + name, '-o', 'json')['items']
        if len(rows) > 1:
            raise ActuationBlocked('Ambiguous native application Pod')
        return rows[0] if rows else None

    def stream_reader(self, slot, template, expected_uid, *, direction=None):
        """Read the original commissioned listener; never start another server."""
        listeners = template.get('direction_listeners')
        if listeners:
            if direction not in listeners:
                raise ActuationBlocked('Exact commissioned receiver direction required')
            template = {**template, **listeners[direction]}
        elif direction is not None:
            raise ActuationBlocked('Legacy listener has no commissioned concurrent direction capability')
        return ApplicationStreamReader(self, slot, template, expected_uid)

    def _identity(self, pod, container):
        meta, status = pod.get('metadata', {}), pod.get('status', {})
        rows = [r for r in status.get('containerStatuses', []) if r.get('name') == container]
        if (not meta.get('uid') or meta.get('deletionTimestamp') or status.get('phase') != 'Running'
                or len(rows) != 1 or not rows[0].get('containerID') or type(rows[0].get('restartCount')) is not int):
            raise ActuationBlocked('Native application process incarnation unavailable')
        return {'pod_uid': meta['uid'], 'pod_resource_version': meta.get('resourceVersion'), 'container_id': rows[0]['containerID'], 'restart_count': rows[0]['restartCount'],
                'ready': rows[0].get('ready') is True, 'node_id': pod.get('spec', {}).get('nodeName')}

    def endpoint(self, slot, template, *, scenario_receiver=False):
        if not template.get('direction_listeners'):
            return self._endpoint_single(slot, template)
        # Both directional listeners have independent native reads. The
        # subsequent common Pod/UID/incarnation close still fences both.
        with ThreadPoolExecutor(max_workers=2) as pool:
            reads = {direction: pool.submit(copy_context().run,self._endpoint_single,
                slot,{**template,**listener},iperf_data=True)
                for direction,listener in template['direction_listeners'].items()}
            endpoints = {direction: read.result() for direction,read in reads.items()}
        result = dict(endpoints['ul'])
        result['ready'] = result['endpoint_verified'] = all(e.get('ready') and e.get('endpoint_verified') for e in endpoints.values())
        if not result['ready']:
            return result
        if any(e['pod_uid'] != result['pod_uid'] or e['address'] != result['address']
                or e['receiver_address'] != result['receiver_address'] for e in endpoints.values()):
            raise ActuationBlocked('Directional listeners do not share the approved application path')
        closing = self._pod(slot['pod_name'])
        for direction, listener in template['direction_listeners'].items():
            identity = self._identity(closing, listener['container'])
            if any(identity[k] != endpoints[direction][k] for k in identity):
                raise ActuationBlocked('Directional application incarnation changed during endpoint read')
        result.update(direction_ports={d: v['port'] for d, v in template['direction_listeners'].items()},
            direction_containers={d: v['container'] for d, v in template['direction_listeners'].items()},
            direction_incarnations={d: {k: e[k] for k in ('pod_uid', 'container_id', 'restart_count')}
                for d, e in endpoints.items()},
            endpoint_revision=digest({d: e['endpoint_revision'] for d, e in endpoints.items()}))
        if scenario_receiver and result['address'] != result['receiver_address']:
            # This round owns the unique Ready endpoint and its UID. Address it
            # directly so kube-proxy does not masquerade the verified N6 peer.
            result['address'] = result['receiver_address']
            result['endpoint_revision'] = digest([result['endpoint_revision'], result['pod_uid'], result['address']])
        return result

    def _endpoint_single(self, slot, template, *, iperf_data=False):
        pod = self._pod(slot['pod_name'])
        if pod is None:
            return {'exists': False, 'ready': False, 'endpoint_verified': False, 'pod_uid': None,
                    'endpoint_revision': None, 'observed_at': self.clock()}
        expected = next(c for c in template['pod']['spec']['containers'] if c['name'] == template['container'])
        actual = [c for c in pod.get('spec', {}).get('containers', []) if c.get('name') == template['container']]
        if (len(actual) != 1 or any(actual[0].get(k) != expected.get(k) for k in ('image', 'command', 'args'))):
            raise ActuationBlocked('Native application image or process differs from approved template')
        if (pod.get('metadata', {}).get('deletionTimestamp') or pod.get('status', {}).get('phase') != 'Running'
                or not pod.get('status', {}).get('containerStatuses')):
            if not pod.get('metadata', {}).get('uid'):
                raise ActuationBlocked('Native pending application UID unavailable')
            return {'exists': True, 'ready': False, 'endpoint_verified': False,
                'pod_uid': pod['metadata']['uid'], 'pod_resource_version': pod['metadata'].get('resourceVersion'),
                'node_id': pod.get('spec', {}).get('nodeName'), 'container_id': None,
                'endpoint_revision': None, 'observed_at': self.clock()}
        identity = self._identity(pod, template['container'])
        service_rows = self.client.call('get', 'services', '--field-selector', 'metadata.name=' + slot['service_name'], '-o', 'json')['items']
        if len(service_rows) != 1:
            return dict(identity, exists=True, ready=False, endpoint_verified=False, endpoint_revision=None, observed_at=self.clock())
        service = service_rows[0]
        selectors = service.get('spec', {}).get('selector', {})
        labels = pod['metadata'].get('labels', {})
        protocol = template['protocol'].upper()
        ports = [r for r in service['spec'].get('ports', []) if r.get('port') == template['port'] and r.get('protocol', 'TCP') == protocol]
        slices = self.client.call('get', 'endpointslices', '-l', 'kubernetes.io/service-name=' + slot['service_name'], '-o', 'json')['items']
        endpoints = [(ep, sl) for sl in slices for ep in sl.get('endpoints', []) if ep.get('conditions', {}).get('ready') is True]
        exact = [(ep, sl) for ep, sl in endpoints if ep.get('targetRef', {}).get('uid') == identity['pod_uid']]
        verified = (bool(selectors) and all(labels.get(k) == v for k, v in selectors.items()) and len(ports) == 1
                    and len(exact) == 1 and len(endpoints) == 1 and identity['ready'])
        address = None
        receiver_address = None
        if verified:
            address = str(ipaddress.ip_address(service['spec']['clusterIP']))
            addresses = exact[0][0].get('addresses', [])
            if len(addresses) != 1 or addresses[0] != pod.get('status', {}).get('podIP'):
                verified = False
            else:
                receiver_address = str(ipaddress.ip_address(addresses[0]))
            endpoint_ports = exact[0][1].get('ports', [])
            verified = verified and any(r.get('port') == template['port'] and r.get('protocol', 'TCP') == protocol for r in endpoint_ports)
            if verified and iperf_data:
                # iperf3 negotiates over TCP and sends the measured stream over UDP.
                # Both transports must lead to this exact directional listener.
                for transport in ('TCP', 'UDP'):
                    matches = [p for p in service['spec'].get('ports', []) if p.get('protocol', 'TCP') == transport
                               and p.get('port') == p.get('targetPort') == template['port']]
                    verified = (verified and len(matches) == 1 and any(p.get('port') == template['port']
                        and p.get('protocol', 'TCP') == transport for p in endpoint_ports))
            if verified and template.get('endpoint_interface'):
                interface = template['endpoint_interface']
                configured = json.loads(pod['metadata'].get('annotations', {}).get('k8s.v1.cni.cncf.io/network-status', '[]'))
                networks = [n for n in configured if n.get('interface') == interface and n.get('name') in
                    (template['network_attachment'], self.client.namespace + '/' + template['network_attachment'])]
                if len(networks) != 1 or len(networks[0].get('ips', [])) != 1:
                    raise ActuationBlocked('Application commissioned N6 attachment is not installed')
                native_ip = str(ipaddress.IPv4Address(networks[0]['ips'][0]))
                expected_networks = json.loads(template['pod']['metadata']['annotations']['k8s.v1.cni.cncf.io/networks'])
                pinned = next(n for n in expected_networks if n.get('name') == template['network_attachment'] and n.get('interface') == interface)
                expected_ip = str(ipaddress.IPv4Interface(slot.get('n6_ip_cidr', pinned['ips'][0])).ip)
                if native_ip != expected_ip:
                    raise ActuationBlocked('Application N6 address differs from commissioned slot')
                argv = ['kubectl', '--context', self.client.context, '--namespace', self.client.namespace,
                    'exec', slot['pod_name'], '-c', template['container'], '--', 'ip', '-4', '-o', 'address', 'show', 'dev', interface]
                observed = self.client.runner(argv, capture_output=True, text=True, timeout=self.client.timeout, check=False)
                ips = re.findall(r'\binet ([0-9.]+)/[0-9]+\b', observed.stdout) if not observed.returncode else []
                if not ips:
                    fallback = argv[:argv.index('--') + 1] + ['python3', '-c', INTERFACE_SCRIPT, interface]
                    observed = self.client.runner(fallback, capture_output=True, text=True, timeout=self.client.timeout, check=False)
                    ips = [observed.stdout.strip()] if not observed.returncode else []
                if not ips:
                    fallback = argv[:argv.index('--') + 1] + ['perl', '-e', INTERFACE_PERL, interface]
                    observed = self.client.runner(fallback, capture_output=True, text=True, timeout=self.client.timeout, check=False)
                    ips = [observed.stdout.strip()] if not observed.returncode else []
                if ips != [native_ip]:
                    raise ActuationBlocked('Application N6 kernel interface address differs')
                address = receiver_address = native_ip
        closing = self._pod(slot['pod_name'])
        if closing is None or self._identity(closing, template['container']) != identity:
            raise ActuationBlocked('Application incarnation changed during endpoint read')
        result = dict(identity, exists=True, ready=bool(verified), endpoint_verified=bool(verified),
            endpoint_id=slot['endpoint_id'], address=address, receiver_address=receiver_address, port=template['port'], protocol=protocol.lower(), receiver_pod=slot['pod_name'],
            endpoint_revision=digest([service['metadata'].get('uid'), service['metadata'].get('resourceVersion'),
                [(s['metadata'].get('uid'), s['metadata'].get('resourceVersion')) for s in slices], receiver_address]), observed_at=self.clock())
        if iperf_data and verified:
            result['workload_protocol'] = 'udp'
        if template.get('application_probe') and verified:
            profile = template['application_probe']
            expected_probe = next(c for c in template['pod']['spec']['containers'] if c['name'] == profile['container'])
            actual_probe = next((c for c in closing['spec']['containers'] if c['name'] == profile['container']), {})
            incarnation = self._identity(closing, profile['container'])
            probe_ports = all(any(p.get('port') == profile['port'] and p.get('targetPort') == profile['port'] and p.get('protocol') == protocol
                for p in service['spec'].get('ports', [])) for protocol in ('TCP', 'UDP'))
            probe_endpoints = all(any(p.get('port') == profile['port'] and p.get('protocol', 'TCP') == protocol
                for p in exact[0][1].get('ports', [])) for protocol in ('TCP', 'UDP'))
            if (not incarnation['ready'] or not probe_ports or not probe_endpoints
                    or any(actual_probe.get(k) != expected_probe.get(k) for k in ('image', 'command', 'args'))):
                raise ActuationBlocked('Commissioned application echo listener unavailable')
            result['application_probe'] = dict(profile, **{k: incarnation[k] for k in ('pod_uid', 'container_id', 'restart_count')})
        return result

    def activity(self, slot, template, expected_uid):
        if template.get('direction_listeners'):
            def capture(direction, listener):
                reader = self.stream_reader(slot, template, expected_uid, direction=direction)
                probe, activity = reader.probe_activity(deadline)
                return dict(activity, port=listener['port'], container=listener['container'], native_tool=probe)

            deadline = time.monotonic() + self.client.timeout
            with ThreadPoolExecutor(max_workers=2) as workers:
                futures = {direction: workers.submit(copy_context().run, capture, direction, listener)
                           for direction, listener in template['direction_listeners'].items()}
                directional = {direction: future.result() for direction, future in futures.items()}
            values = list(directional.values())
            return dict(active_connections=sum(v['active_connections'] for v in values),
                listening=all(v['listening'] for v in values), pod_uid=expected_uid,
                observed_at=min(v['observed_at'] for v in values), source='native-iperf-proc-net-sockets',
                per_direction=directional)
        return self._activity_single(slot, template, expected_uid)

    def _activity_single(self, slot, template, expected_uid):
        pod = self._pod(slot['pod_name'])
        if pod is None or pod['metadata'].get('uid') != expected_uid:
            raise ActuationBlocked('Application activity Pod changed')
        before = self._identity(pod, template['container'])
        argv = ['kubectl', '--context', self.client.context, '--namespace', self.client.namespace,
                'exec', slot['pod_name'], '-c', template['container'], '--',
                '/bin/sh', '-c', ACTIVITY_SCRIPT, 'activity-read', str(template['port'])]
        try:
            result = self.client.runner(argv, capture_output=True, text=True, timeout=self.client.timeout, check=False)
            if result.returncode or len(result.stdout) > 4096:
                raise ValueError()
            fields = result.stdout.strip().split()
            if len(fields) != 3 or not fields[0].isdigit() or fields[1] not in ('0', '1') or not fields[2].isdigit():
                raise ValueError()
            value = {'active_connections': int(fields[0]), 'listening': fields[1] == '1',
                     'owned_udp_workloads': int(fields[2])}
            if self._identity(self._pod(slot['pod_name']), template['container']) != before:
                raise ValueError()
            return dict(value, pod_uid=expected_uid, observed_at=self.clock(), source='native-iperf-proc-net-sockets')
        except Exception:
            raise ActuationBlocked('Independent application activity unavailable') from None

    def capacity(self, node_id, template):
        nodes = self.client.call('get', 'nodes', '--field-selector', 'metadata.name=' + node_id, '-o', 'json')['items']
        if len(nodes) != 1 or nodes[0].get('spec', {}).get('unschedulable'):
            return False
        node = nodes[0]
        if not any(r.get('type') == 'Ready' and r.get('status') == 'True' for r in node.get('status', {}).get('conditions', [])):
            return False
        cpu, memory = 0, 0
        pods = self.client.call('get', 'pods', '--all-namespaces', '--field-selector', 'spec.nodeName=' + node_id, '-o', 'json')['items']
        for pod in pods:
            if pod.get('status', {}).get('phase') in ('Succeeded', 'Failed'):
                continue
            pod_cpu, pod_memory = 0, 0
            for c in pod['spec'].get('containers', []):
                req = c.get('resources', {}).get('requests', {})
                pod_cpu += _cpu_millis(req.get('cpu', '0'))
                pod_memory += _memory_bytes(req.get('memory', '0'))
            # Conservatively include every init request; restartable sidecars
            # and admission-injected work must not vanish from capacity checks.
            for c in pod['spec'].get('initContainers', []):
                req = c.get('resources', {}).get('requests', {})
                pod_cpu += _cpu_millis(req.get('cpu', '0'))
                pod_memory += _memory_bytes(req.get('memory', '0'))
            overhead = pod['spec'].get('overhead', {})
            cpu += pod_cpu + _cpu_millis(overhead.get('cpu', '0'))
            memory += pod_memory + _memory_bytes(overhead.get('memory', '0'))
        for c in template['pod']['spec']['containers']:
            req = c.get('resources', {}).get('requests', {})
            if not req.get('cpu') or not req.get('memory'):
                return False
            cpu += _cpu_millis(req['cpu'])
            memory += _memory_bytes(req['memory'])
        alloc = node['status']['allocatable']
        return cpu <= _cpu_millis(alloc['cpu']) and memory <= _memory_bytes(alloc['memory'])


class ApplicationStreamReader:
    """Bounded native stdout from the same UID and persistent iperf listener.

    The monotonic deadline bounds IO only. Native JSON timestamps are returned
    verbatim; no host timestamp is used to invent a receiver interval.
    """
    def __init__(self, readback, slot, template, expected_uid):
        self.readback, self.slot, self.template = readback, slot, template
        self.expected_uid = expected_uid

    def _run(self, args, deadline, *, maximum=65536):
        remaining = deadline - time.monotonic()
        if not math.isfinite(remaining) or remaining <= 0:
            raise ActuationBlocked('Application stream read deadline expired')
        client = self.readback.client
        argv = ['kubectl', '--context', client.context, '--namespace', client.namespace,
            '--request-timeout=5s', *args]
        try:
            result = client.runner(argv, capture_output=True, text=True,
                timeout=min(client.timeout, remaining), check=False)
        except subprocess.TimeoutExpired as error:
            raise ApplicationStreamReadTimeout('Application stream native read timed out') from error
        except OSError:
            raise ActuationBlocked('Application stream native read unavailable') from None
        if result.returncode or len(result.stdout.encode()) > maximum:
            raise ActuationBlocked('Application stream native read unavailable or oversized')
        return result.stdout

    def _exec(self, command, deadline):
        return self._run(['exec', self.slot['pod_name'], '-c', self.template['container'], '--', *command], deadline)

    def _identity(self, deadline):
        try:
            pod = json.loads(self._run(['get', 'pod', self.slot['pod_name'], '-o', 'json'], deadline))
        except (ValueError, TypeError):
            raise ActuationBlocked('Native application Pod identity unavailable') from None
        if not isinstance(pod, dict) or pod.get('metadata', {}).get('uid') != self.expected_uid:
            raise ActuationBlocked('Application stream Pod UID changed')
        identity = self.readback._identity(pod, self.template['container'])
        if not identity['ready']:
            raise ActuationBlocked('Native application streaming listener is not Ready')
        actual = next((c for c in pod['spec']['containers'] if c['name'] == self.template['container']), {})
        expected = next(c for c in self.template['pod']['spec']['containers'] if c['name'] == self.template['container'])
        if any(actual.get(k) != expected.get(k) for k in ('image', 'command', 'args')):
            raise ActuationBlocked('Application stream approved listener changed')
        command = expected.get('command', []) + expected.get('args', [])
        if (not command or command[0] != 'iperf3' or '-s' not in command
                or '--json-stream' not in command or '--forceflush' not in command):
            raise ActuationBlocked('Commissioned native JSON streaming listener required')
        # The approved template executes iperf3 directly as PID 1, without a
        # wrapper/daemon. A different process cannot supply listener evidence.
        raw = self._exec(['/bin/sh', '-c',
            "cat /proc/sys/kernel/random/boot_id; cat /proc/1/stat; tr '\\000' '\\n' < /proc/1/cmdline; "
            "printf '\\n__CLOCK__\\n'; date +%s.%N; cut -d' ' -f1 /proc/uptime; "
            "cut -d' ' -f1 /proc/uptime; date +%s.%N"], deadline)
        try:
            identity_raw, clock_raw = raw.split('\n__CLOCK__\n')
            boot, stat, *argv = identity_raw.rstrip('\n').splitlines()
            fields = stat[stat.rindex(')') + 2:].split()
            if (not re.fullmatch(r'[a-f0-9-]{36}', boot) or stat[:stat.index(' ')] != '1'
                    or argv != command or len(fields) < 20 or not fields[19].isdigit()):
                raise ValueError()
            wall_before, boottime_before, boottime_after, wall_after = map(float, clock_raw.splitlines())
            if (not all(math.isfinite(v) and v > 0 for v in (wall_before, wall_after, boottime_before, boottime_after))
                    or wall_after < wall_before or boottime_after < boottime_before
                    or wall_after - wall_before > 2 or boottime_after - boottime_before > 2):
                raise ValueError()
            self.clock_mapping = dict(boot_id=boot, wall_before=wall_before, wall_after=wall_after,
                boottime_before=boottime_before, boottime_after=boottime_after + .01,
                raw_boottime_after=boottime_after,
                source='native-date+proc-uptime/v1', resolution_seconds=.01, resolution_applied=True)
        except (ValueError, IndexError):
            raise ActuationBlocked('Native persistent application process identity unavailable') from None
        return dict(pid=1, starttime=fields[19], boot_id=boot, pod_uid=self.expected_uid,
                    container_id=identity['container_id'], restart_count=identity['restart_count'])

    def probe(self, deadline):
        proof, _ = self.probe_activity(deadline)
        return proof

    def probe_activity(self, deadline):
        before = self._identity(deadline)
        version = self._exec(['iperf3', '--version'], deadline).splitlines()
        help_text = self._exec(['iperf3', '--help'], deadline)
        activity = self._exec(['/bin/sh', '-c', ACTIVITY_SCRIPT, 'stream-listener-read', str(self.template['port'])], deadline).split()
        observed_at = self.readback.clock()
        if (not version or '--json-stream' not in help_text or '--forceflush' not in help_text
                or len(activity) != 3 or not activity[0].isdigit() or activity[1] != '1' or not activity[2].isdigit()
                or self._identity(deadline) != before):
            raise ActuationBlocked('Actual application binary lacks stable native streaming capability')
        proof = dict(json_stream=True, forceflush=True, version=version[0], process=before, clock_mapping=self.clock_mapping)
        counters = dict(active_connections=int(activity[0]), listening=True, owned_udp_workloads=int(activity[2]),
            pod_uid=self.expected_uid, observed_at=observed_at, source='native-iperf-proc-net-sockets')
        return proof, counters

    def read_history(self, cookie, connection_epoch, deadline):
        """Read the first complete native interval for one retained connection."""
        from datetime import datetime, timezone
        if (not isinstance(cookie, str) or not 1 <= len(cookie) <= 128
                or type(connection_epoch) not in (int, float) or not math.isfinite(connection_epoch)
                or not 0 < connection_epoch <= time.time()):
            raise ActuationBlocked('Exact historical iperf connection required')
        start = datetime.fromtimestamp(max(0, math.floor(connection_epoch) - 2), timezone.utc)
        since = start.isoformat(timespec='seconds').replace('+00:00', 'Z')
        before = self._identity(deadline)
        maximum = 512 * 1024
        raw = self._run(['logs', self.slot['pod_name'], '-c', self.template['container'],
            '--since-time=' + since, '--limit-bytes=' + str(maximum + 1)], deadline, maximum=maximum)
        selected = []
        for line in raw.splitlines():
            if not line:
                continue
            event = json.loads(line)
            if event.get('event') == 'start':
                if selected:
                    break
                if event.get('data', {}).get('cookie') == cookie:
                    selected.append(line)
            elif selected:
                if event.get('event') in {'end', 'error'}:
                    break
                if event.get('event') == 'interval':
                    selected.append(line)
                    break
        if len(selected) != 2 or self._identity(deadline) != before:
            raise ActuationBlocked('Exact historical receiver window unavailable')
        return tuple(selected), before

    def read_current_interval(self, cookie, connection_epoch, deadline):
        """Recover the latest interval of a still-open exact-cookie stream."""
        from datetime import datetime, timezone
        if (not isinstance(cookie, str) or not 1 <= len(cookie) <= 128
                or type(connection_epoch) not in (int, float) or not math.isfinite(connection_epoch)
                or not 0 < connection_epoch <= time.time()):
            raise ActuationBlocked('Exact retained stream identity required')
        start = datetime.fromtimestamp(max(0, math.floor(connection_epoch) - 2), timezone.utc)
        since = start.isoformat(timespec='seconds').replace('+00:00', 'Z')
        before = self._identity(deadline)
        maximum = 2 * 1024 * 1024
        raw = self._run(['logs', self.slot['pod_name'], '-c', self.template['container'],
            '--timestamps=true', '--since-time=' + since, '--limit-bytes=' + str(maximum + 1)],
            deadline, maximum=maximum)
        selected = []
        published_interval = None
        for record in raw.splitlines():
            stamp, _, line = record.partition(' ')
            try:
                event = json.loads(line)
                kind = event['event']
                published = iso_datetime(stamp)
                if published.utcoffset() is None:
                    raise ValueError('Native log timestamp must have an offset')
                published = published.timestamp()
            except (ValueError, TypeError, KeyError) as error:
                raise ActuationBlocked('Malformed retained stream log') from error
            if not selected:
                if kind == 'start' and event['data'].get('cookie') == cookie:
                    selected.append(line)
            elif kind in {'start', 'end', 'error'}:
                raise ActuationBlocked('Exact receiver connection no longer open')
            elif kind == 'interval':
                if published_interval is not None and published <= published_interval:
                    raise ActuationBlocked('Native receiver log timestamps are out of order')
                selected.append(line)
                published_interval = published
        if published_interval is None or self._identity(deadline) != before:
            raise ActuationBlocked('Exact current receiver window unavailable')
        return tuple(selected), before, published_interval

    def read(self, cookie, cursor, deadline):
        if not isinstance(cookie, str) or not 1 <= len(cookie) <= 128:
            raise ActuationBlocked('Exact native iperf cookie required')
        before = self._identity(deadline)
        # The kubelet may truncate the final line at limitBytes. Shrink the
        # tail and repeat the read until a complete bounded response is available.
        for count in (128, 32):
            raw = self._run(['logs', self.slot['pod_name'], '-c', self.template['container'],
                '--tail=' + str(count), '--limit-bytes=65536'], deadline)
            if len(raw.encode()) < 65536:
                break
        else:
            raise ActuationBlocked('Native receiver log exceeds bounded continuation window')
        records = raw.splitlines()
        events = []
        for line in records:
            if not line.strip():
                continue
            try:
                event = json.loads(line)
                if not isinstance(event, dict):
                    raise ValueError()
                if not isinstance(event.get('data'), dict) and not (
                        event.get('event') == 'error' and isinstance(event.get('data'), str)):
                    raise ValueError()
            except (ValueError, TypeError):
                raise ActuationBlocked('Native application JSON stream incomplete or malformed') from None
            events.append((line, event))
        if cursor is None:
            starts = [i for i, (_, event) in enumerate(events)
                if event.get('event') == 'start' and event['data'].get('cookie') == cookie]
            if len(starts) != 1:
                raise ActuationBlocked('Exact-cookie application native start unavailable')
            selected = []
            for line, event in events[starts[0]:]:
                if event.get('event') in {'error','end'} or selected and event.get('event') == 'start':
                    raise ActuationBlocked('Exact application receiver connection is closed')
                selected.append(line)
            start_line, count, previous_sha = selected[0], 0, ''
        else:
            if (not isinstance(cursor, dict) or set(cursor) != {'count', 'sha256', 'process', 'start_line', 'last_line_sha256'}
                    or type(cursor['count']) is not int or cursor['count'] < 1 or cursor['process'] != before
                    or not isinstance(cursor['start_line'], str) or len(cursor['start_line'].encode()) > 32768):
                raise ActuationBlocked('Application stream cursor or process changed')
            try:
                start = json.loads(cursor['start_line'])
                if start.get('event') != 'start' or start['data'].get('cookie') != cookie:
                    raise ValueError()
            except (ValueError, TypeError, KeyError):
                raise ActuationBlocked('Application stream original native start changed') from None
            anchors = [i for i, (line, _) in enumerate(events)
                if hashlib.sha256(line.encode()).hexdigest() == cursor['last_line_sha256']]
            if len(anchors) != 1:
                raise ActuationBlocked('Application stream native continuation anchor unavailable')
            anchor = anchors[0]
            prior_starts = [line for line, event in events[:anchor + 1] if event.get('event') == 'start']
            if prior_starts and prior_starts[-1] != cursor['start_line']:
                raise ActuationBlocked('Application stream cookie changed before continuation')
            if any(event.get('event') in {'start','end','error'} for _, event in events[anchor + 1:]):
                raise ActuationBlocked('Application stream receiver closed or was reused by another test')
            selected = [line for line, _ in events[anchor + 1:]]
            start_line = cursor['start_line']
            count = cursor['count']
            previous_sha = cursor['sha256']
        if self._identity(deadline) != before:
            raise ActuationBlocked('Application stream process changed during native read')
        next_cursor = dict(count=count + len(selected),
            sha256=hashlib.sha256((previous_sha + '\n' + '\n'.join(selected)).encode()).hexdigest() if selected else previous_sha,
            process=before, start_line=start_line,
            last_line_sha256=hashlib.sha256(selected[-1].encode()).hexdigest() if selected else cursor['last_line_sha256'])
        return dict(lines=tuple(selected), cursor=next_cursor, process=before, clock_mapping=self.clock_mapping)


def _name(value):
    from backend.onprem.domain.intents.contracts import resource_name_match
    if not resource_name_match(value, 63):
        raise ValueError('Fixed application identity required')
    return value


def application_echo_container(application_probe, probe_image):
    """The commissioned UDP echo sidecar (same traffic-manager image, distinct port)."""
    echo_port = str(application_probe['port'])
    return dict(name='application-echo', image=probe_image,
        command=['/usr/local/bin/cityverse-traffic-manager', '--application-echo', ':'+echo_port],
        securityContext=dict(allowPrivilegeEscalation=False, readOnlyRootFilesystem=True,
            runAsNonRoot=True, runAsUser=65532, seccompProfile=dict(type='RuntimeDefault'),
            capabilities=dict(drop=['ALL'])),
        readinessProbe=dict(exec=dict(command=['/usr/local/bin/cityverse-traffic-manager', '--application-echo-check', '127.0.0.1:'+echo_port]),
            periodSeconds=2, timeoutSeconds=1),
        resources=dict(requests=dict(cpu='10m',memory='16Mi'),limits=dict(cpu='100m',memory='32Mi')))


def application_echo_service_ports(application_probe):
    port = application_probe['port']
    return [dict(name='application-probe',port=port,targetPort=port,protocol='UDP'),
            dict(name='application-cohort',port=port,targetPort=port,protocol='TCP')]


def controlled_receiver_template(image=None, *, port=5201, network_attachment=None, n6_ip_cidr=None, directional=False,
                                 application_probe=None, probe_image=None):
    """An actual idle iperf3 receiver; its native socket census is observable.

    Use a digest already approved and cached by the infrastructure. This does
    not select an image from an AI proposal or create any Kubernetes resource.
    """
    from backend.onprem.core.settings import traffic_image
    image = traffic_image() if image is None else image
    result = {'container': 'receiver', 'port': port, 'protocol': 'UDP',
        'pod': {'apiVersion': 'v1', 'kind': 'Pod', 'spec': {'containers': [{
            'name': 'receiver', 'image': image, 'command': ['iperf3', '-s', '-p', str(port),
                '--json-stream', '--forceflush', '-i', str(DIRECTIONAL_RECEIVER_INTERVAL_SECONDS)],
            'env': [{'name': 'TMPDIR', 'value': '/dev/shm'}],
            'securityContext': {'allowPrivilegeEscalation': False, 'readOnlyRootFilesystem': True,
                                'capabilities': {'drop': ['ALL']}},
            'readinessProbe': {'tcpSocket': {'port': port}, 'periodSeconds': 2, 'timeoutSeconds': 1},
            'resources': {'requests': {'cpu': '50m', 'memory': '32Mi'}, 'limits': {'cpu': '1', 'memory': '128Mi'}}}]}},
        'service': {'apiVersion': 'v1', 'kind': 'Service', 'spec': {'ports': [
            {'name': 'control', 'port': port, 'targetPort': port, 'protocol': 'TCP'},
            {'name': 'data', 'port': port, 'targetPort': port, 'protocol': 'UDP'}]}}}
    if directional:
        if type(port) is not int or not 1 <= port < 65535:
            raise ValueError('Two fixed distinct directional listener ports required')
        # Split the existing whole-application budget; adding a receiver cannot
        # silently double CPU/RAM reservations or hard limits.
        primary = result['pod']['spec']['containers'][0]
        primary['resources'] = {'requests': {'cpu': '25m', 'memory': '16Mi'},
            'limits': {'cpu': '500m', 'memory': '64Mi'}}
        secondary = deepcopy(primary)
        secondary['name'] = 'receiver-dl'
        secondary['command'][secondary['command'].index('-p') + 1] = str(port + 1)
        secondary['readinessProbe']['tcpSocket']['port'] = port + 1
        result['pod']['spec']['containers'].append(secondary)
        result['direction_listeners'] = {'ul': {'container': 'receiver', 'port': port},
            'dl': {'container': 'receiver-dl', 'port': port + 1}}
        result['service']['spec']['ports'].extend([
            {'name': 'control-dl', 'port': port + 1, 'targetPort': port + 1, 'protocol': 'TCP'},
            {'name': 'data-dl', 'port': port + 1, 'targetPort': port + 1, 'protocol': 'UDP'}])
    if application_probe is not None:
        from backend.onprem.runtime.traffic.application_probe import validate_profile
        validate_profile(application_probe)
        if not re.fullmatch(r'[^@]+@sha256:[a-f0-9]{64}', str(probe_image)):
            raise ValueError('Explicit pinned image containing the application echo binary required')
        if application_probe['port'] in {port, port+1 if directional else port}:
            raise ValueError('Application echo requires a distinct commissioned port')
        result['application_probe'] = dict(application_probe, container='application-echo',
            measurementDefinitionRef='udp-application-echo-roundtrip-v1')
        result['pod']['spec']['containers'].append(application_echo_container(application_probe, probe_image))
        result['service']['spec']['ports'].extend(application_echo_service_ports(application_probe))
    if network_attachment is not None:
        _name(network_attachment)
        import ipaddress
        address = str(ipaddress.IPv4Interface(n6_ip_cidr))
        result.update(endpoint_interface='n6', network_attachment=network_attachment)
        result['pod']['metadata'] = {'annotations': {'k8s.v1.cni.cncf.io/networks': json.dumps([
            {'name': network_attachment, 'interface': 'n6', 'ips': [address]}])}}
    return result

from backend.onprem.storage.intents.applications import command_key


class ApplicationDeletionPending(ActuationBlocked):
    pass


class ApplicationNotSettled(ActuationBlocked):
    """The created application did not reach identity+Ready+probe evidence in time."""


class ApplicationPodNotReady(ApplicationNotSettled):
    """The exact Pod identity never became Ready; the Service was never created."""


_TRANSIENT_CENSUS_PREFIXES = (
    'Complete native source owner census required',
    'Native source claim or owner incarnation changed during capture',
    'deployment_population_incomplete',
    'deployment_complete_native_census_required',
)


def pod_process_identity_matches(readback, pod, native, container):
    """Process incarnation of an owned application Pod against its endpoint readback.

    A Running Pod with container statuses must match exactly. A Pod that has not
    started a container has no process incarnation to bind; it matches only when
    the readback also reports no container and not-ready. UID/name/labels are
    checked separately by the caller.
    """
    status = pod.get('status', {})
    if status.get('phase') == 'Running' and status.get('containerStatuses'):
        return readback._identity(pod, container) == {key: native.get(key) for key in (
            'pod_uid', 'pod_resource_version', 'container_id', 'restart_count', 'ready', 'node_id')}
    return native.get('container_id') is None and native.get('ready') is False


def transient_census_failure(exc):
    """A namespace-wide census that merely raced a kubelet status write.

    Only the admission READ failed; nothing was dispatched, so the same
    admission may be read again once the namespace is quiet.
    """
    return any(str(exc).startswith(prefix) for prefix in _TRANSIENT_CENSUS_PREFIXES)


def application_manifest(slot, template, *, target, owner_id, operation_id, node_id,
                         namespace, kind, node_hostname=None):
    """The same pure render is used for dispatch and exact capacity parent joins."""
    manifest = deepcopy(template['pod' if kind == 'Pod' else 'service'])
    labels = {'cityverse.io/application-target': target,
              'cityverse.io/application-owner': digest(owner_id)[:32],
              'cityverse.io/application-operation': digest(operation_id)[:32]}
    annotations = deepcopy(manifest.get('metadata', {}).get('annotations', {}))
    if kind == 'Pod' and slot.get('n6_ip_cidr'):
        networks = json.loads(annotations['k8s.v1.cni.cncf.io/networks'])
        for network in networks:
            if network['name'] == template['network_attachment'] and network['interface'] == 'n6':
                network['ips'] = [slot['n6_ip_cidr']]
        annotations['k8s.v1.cni.cncf.io/networks'] = json.dumps(networks)
    manifest['metadata'] = dict(name=slot['pod_name' if kind == 'Pod' else 'service_name'],
                               namespace=namespace, labels=labels, annotations=annotations)
    if kind == 'Pod':
        manifest['spec'].pop('nodeName', None)
        manifest['spec'].setdefault('affinity', {})['nodeAffinity'] = {
            'requiredDuringSchedulingIgnoredDuringExecution': {'nodeSelectorTerms': [
                {'matchFields': [{'key': 'metadata.name', 'operator': 'In', 'values': [node_id]}]}]}}
        manifest['spec']['automountServiceAccountToken'] = False
        manifest['spec']['restartPolicy'] = 'Never'
        if node_hostname:
            manifest['spec'].setdefault('nodeSelector', {})['kubernetes.io/hostname'] = node_hostname
    else:
        manifest['spec']['selector'] = dict(labels)
    return manifest


def unsent_scenario_application(value, *, journal, repository, client):
    """Prove that an existing command never reached either native CREATE."""
    if value['state'] not in {'pending', 'unknown'}:
        return None
    instance, request = value['instanceId'], value['request']
    if any(repository.deployment_claim('app-' + digest([instance, kind])[:48]) is not None
           for kind in ('Pod', 'Service')):
        return None
    record = journal.target(instance)
    commands = [(key, command) for key, command in journal.commands()
                if command['target_id'] == instance and command['action'] == 'deploy'
                and command['authority']['operation_id'] == request['operationId']]
    if len(commands) != 1:
        return None
    key, command = commands[0]
    authority = command['authority']
    slot = value['slot']
    parameters = dict(template_id=slot['template_id'], node_id=request['nodeId'],
                      allocation_id=request['allocationId'], site_id=request['siteId'],
                      node_hostname=request['nodeHostname'])
    restored = (command['phase'] == 'restored' and record['busy'] is None
                and record['owner_id'] is None and record['operation_id'] is None)
    pending = (command['phase'] in {'prepared', 'dispatching_pod', 'recovery_required'}
               and record['busy'] == key
               and (record['owner_id'], record['operation_id']) == (value['scenarioRunId'], request['operationId']))
    if (not (restored or pending)
            or command['resources'] or record['resources'] or command['before'].get('exists') is not False
            or (authority['owner_id'], authority['operation_id']) != (value['scenarioRunId'], request['operationId'])
            or command['parameters'] != parameters
            or key != command_key(instance, 'deploy', authority, parameters)):
        return None
    for resource, name in (('pods', slot['pod_name']), ('services', slot['service_name'])):
        if client.call('get', resource, '--field-selector', 'metadata.name=' + name, '-o', 'json')['items']:
            raise ActuationBlocked('Unsent application names are already present')
    return key, authority, restored
