from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, seconds
import ipaddress
import json
import logging
import math
import re
import shlex
import time
import traceback
from copy import deepcopy
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.runtime.scenarios.engine import ExecutionDeadlineExceeded, remaining_timeout


def _session_read_failure(stage, error):
    frames = traceback.extract_tb(error.__traceback__)
    logging.getLogger(__name__).warning('native_session_source_refused stage=%s errorType=%s frames=%s',
        stage, type(error).__name__, [(frame.name, frame.lineno) for frame in frames[-6:]])


def _stamp(value):
    if type(value) in (int, float) and math.isfinite(value):
        return value
    return seconds(value)


class NativeServiceSessionReader:
    def __init__(self, api, readback, client, targets, *, clock=time.time, maximum_age=EVIDENCE_MAX_AGE_SECONDS):
        self.api, self.readback, self.client, self.targets = api, readback, client, dict(targets)
        self.clock, self.maximum_age = clock, maximum_age

    def _run(self, pod, container, *command):
        budget = remaining_timeout(7)
        request_ns = math.floor(min(5, budget) * 1_000_000_000)
        if request_ns <= 0:
            # Go duration zero means unbounded; never round a tiny budget to it.
            raise ExecutionDeadlineExceeded()
        argv = ['kubectl', '--context', self.client.context, '--namespace', self.client.namespace,
            f'--request-timeout={request_ns}ns', 'exec', pod, '-c', container, '--', *command]
        result = self.client.runner(argv, capture_output=True, text=True, timeout=budget, check=False)
        if result.returncode or len(result.stdout) > 65536:
            raise ActuationBlocked('Bounded native N6 route read unavailable')
        return result.stdout

    def __call__(self, session_key):
        return self._read(session_key)

    def for_endpoint(self, session_key, address):
        return self._read(session_key, str(ipaddress.IPv4Address(address)))

    def _read(self, session_key, destination=None):
        census = self.api.active_inventory()
        if (census.get('source') != 'native-smf-active-sessions' or census.get('complete') is not True
                or not census.get('smf_boot_epoch') or not self._current_stamp(census.get('observed_at'))):
            raise ActuationBlocked('Fresh complete SMF census required')
        matches = [r for r in census.get('sessions', ()) if r.get('session_key') == session_key]
        if len(matches) != 1:
            raise ActuationBlocked('Exact native route session required')
        native = matches[0]
        live_upfs = {r.get('target_id'): r.get('upf_id') for r in census.get('upfs', ())}
        selected = [(target, spec) for target, spec in self.targets.items()
            if spec.get('native_upf_id', live_upfs.get(target)) == native.get('upf_id')]
        if len(selected) != 1:
            raise ActuationBlocked('Native route UPF is not uniquely commissioned')
        target, spec = selected[0]
        pod_name = self.readback._pod_name(target)
        pod = self.client.call('get', 'pod', pod_name, '-o', 'json')
        uid = pod['metadata']['uid']
        def incarnation(value):
            statuses=[r for r in value.get('status',{}).get('containerStatuses',()) if r.get('name')==spec['container']]
            if (len(statuses)!=1 or not statuses[0].get('containerID') or type(statuses[0].get('restartCount')) is not int
                    or not statuses[0].get('state',{}).get('running',{}).get('startedAt')):
                raise ActuationBlocked('Native UPF container incarnation evidence unavailable')
            row=statuses[0]
            return row['containerID'],row['restartCount'],row['state']['running']['startedAt']
        before_incarnation=incarnation(pod)
        kernel = self._kernel(target, uid)
        if kernel.get('epoch') != native.get('upfEpoch'):
            raise ActuationBlocked('UPF kernel incarnation differs from SMF census')
        sessions = [r for r in kernel.get('sessions', ()) if str(r.get('pfcpSeid')) == str(native.get('pfcpSeid'))
            and r.get('evidence') == 'kernel-installed-pdr-far']
        if len(sessions) != 1:
            raise ActuationBlocked('Exact installed PDR/FAR path required')
        pdrs = [r for r in kernel.get('pdrs', ()) if str(r.get('seid', r.get('pfcpSeid'))) == str(native['pfcpSeid'])]
        if (len(pdrs)<2 or any(type(r.get('id')) is not int or type(r.get('farId')) is not int for r in pdrs)
                or len({r['id'] for r in pdrs})!=len(pdrs)):
            raise ActuationBlocked('Exact installed native PDR/FAR identifiers required')
        pdr_ids=tuple(sorted(r['id'] for r in pdrs))
        far_ids=tuple(sorted({r['farId'] for r in pdrs}))
        interface = spec.get('n6_interface', 'n6')
        container = spec['container']
        if any(re.fullmatch(r'[a-zA-Z0-9_.-]{1,63}', value) is None for value in (interface, container)):
            raise ActuationBlocked('Pinned native N6 interface/container required')
        addresses = json.loads(self._run(pod_name, container, 'ip', '-j', '-4', 'address', 'show', 'dev', interface))
        actual = [r['local'] for row in addresses for r in row.get('addr_info', ()) if r.get('family') == 'inet']
        if len(actual) != 1:
            raise ActuationBlocked('Unique native N6 IPv4 address required')
        n6_ip = str(ipaddress.IPv4Address(actual[0]))
        ue_ip = str(ipaddress.IPv4Address(sessions[0].get('ip')))
        if destination is not None:
            # A forwarded PDU packet is routed by its UE source before N6
            # masquerade. A local lookup uses the Pod's management source.
            route = json.loads(self._run(pod_name, container, 'ip', '-j', '-4', 'route', 'get',
                destination, 'from', ue_ip, 'iif', 'upfgtp'))
            if (len(route) != 1 or route[0].get('dst') != destination or route[0].get('from') != ue_ip
                    or route[0].get('iif') != 'upfgtp' or route[0].get('dev') != interface
                    or route[0].get('type', 'unicast') != 'unicast'):
                raise ActuationBlocked('Application endpoint is not on the commissioned native N6 path')
        rules = self._run(pod_name, container, 'iptables-save', '-t', 'nat')
        peer = None
        # Accept only a plain complete MASQUERADE rule for this UE source and
        # exact N6 interface. Unknown NAT chains/options never become evidence.
        for line in rules.splitlines():
            fields = shlex.split(line)
            if fields[:2] != ['-A', 'POSTROUTING'] or '-s' not in fields or '-o' not in fields or '-j' not in fields:
                continue
            if len(fields) != 8:
                continue
            if (ipaddress.IPv4Address(ue_ip) in ipaddress.IPv4Network(fields[fields.index('-s') + 1], strict=False)
                    and fields[fields.index('-o') + 1] == interface and fields[fields.index('-j') + 1] == 'MASQUERADE'):
                if peer is not None:
                    raise ActuationBlocked('Ambiguous native N6 NAT route')
                peer = n6_ip
        if peer is None:
            raise ActuationBlocked('Exact native N6 MASQUERADE rule unavailable')
        closing = self.client.call('get', 'pod', pod_name, '-o', 'json')
        final = self.api.active_inventory()
        final_matches = [r for r in final.get('sessions', ()) if r.get('session_key') == session_key]
        if (closing['metadata']['uid'] != uid or incarnation(closing)!=before_incarnation or final.get('source') != 'native-smf-active-sessions'
                or final.get('complete') is not True or final.get('smf_boot_epoch') != census['smf_boot_epoch']
                or final.get('census_revision') != census.get('census_revision')
                or not self._current_stamp(final.get('observed_at'))
                or len(final_matches) != 1
                or _native_session_facts(final_matches[0]) != _native_session_facts(native)
                or not all('observed_at' not in row or self._current_stamp(row['observed_at'])
                           for row in (native, final_matches[0]))
                or not self._current_stamp(kernel.get('observedAt'))):
            raise ActuationBlocked('Native route evidence changed during read')
        final_kernel=self._kernel(target,uid)
        def installed(value):
            return (value.get('epoch'),
                [_without_kernel_clock(r) for r in value.get('sessions', ())
                 if str(r.get('pfcpSeid')) == str(native['pfcpSeid'])],
                [r for r in value.get('pdrs', ()) if str(r.get('seid', r.get('pfcpSeid'))) == str(native['pfcpSeid'])])
        if (installed(final_kernel) != installed(kernel)
                or not all(self._kernel_clocks_valid(value) for value in (kernel, final_kernel))):
            raise ActuationBlocked('Native UPF kernel changed during route read')
        result = {'source': 'native-smf+gtp5g-pdr-far+n6-nat/v1', 'session_key': session_key,
            'upf_target_id': target, 'upf_epoch': kernel['epoch'], 'pfcp_seid': str(native['pfcpSeid']),
            'path_revision': ':'.join((census['smf_boot_epoch'], native['upf_id'], kernel['epoch'], str(native['pfcpSeid']))),
            'pdr_far_verified': True, 'pdr_ids': pdr_ids, 'far_ids': far_ids, 'receiver_peer': peer, 'pod_uid': uid,
            'observed_at': min(_stamp(census['observed_at']), _stamp(kernel['observedAt'])),
            'valid_until': self._path_expiry(min(_stamp(census['observed_at']), _stamp(kernel['observedAt']))),
            'smf_boot_epoch': census['smf_boot_epoch'], 'native_session': deepcopy(native),
            'kernel_session': deepcopy(sessions[0])}
        return self._close_result(result, census, final, kernel, final_kernel, pod, closing)

    def _current_stamp(self, value):
        return 0 <= self.clock() - _stamp(value) <= self.maximum_age

    def _kernel_clocks_valid(self, value):
        children = [*value.get('sessions', ()), *value.get('qers', ())]
        children.extend(value[field] for field in ('policyEvidence', 'qosObservation')
                        if isinstance(value.get(field), dict))
        return (self._current_stamp(value.get('observedAt'))
                and all('observedAt' not in row or self._current_stamp(row['observedAt']) for row in children))

    def _path_expiry(self, observed):
        return observed + self.maximum_age

    def _close_result(self, result, *sources):
        return result

    def _kernel(self, target, uid):
        return self.readback.kernel(target, uid)


def _native_session_facts(row):
    """Only the known per-read sampling clock is outside path identity."""
    return {k: v for k, v in row.items() if k != 'observed_at'}


def _without_kernel_clock(row):
    return {k: v for k, v in row.items() if k != 'observedAt'}


class _CurrentNativeServiceSessionReader(NativeServiceSessionReader):
    @classmethod
    def from_reader(cls, reader):
        value = cls(reader.api, reader.readback, reader.client, reader.targets,
                    clock=reader.clock, maximum_age=reader.maximum_age)
        value.source_cuts = []
        value.path_results = []
        return value

    def _current_stamp(self, value):
        stamp = _stamp(value)
        return type(stamp) in (int, float) and math.isfinite(stamp) and stamp <= self.clock()

    def _path_expiry(self, observed):
        return None

    def _kernel(self, target, uid):
        reader = getattr(self.readback, 'kernel_current', None)
        if not callable(reader):
            raise ActuationBlocked('Current native UPF kernel reader required')
        return reader(target, uid)

    @staticmethod
    def stable(row):
        result = {k: v for k, v in row.items() if k not in {'observed_at', 'observedAt'}}
        if row.get('source') == 'native-smf-active-sessions' and isinstance(row.get('upfs'), list):
            # These are independently sampled UPF observation clocks, not
            # membership/incarnation. Never normalize session epochs, resource
            # fields, unknown fields, or arbitrary nested timestamp-looking keys.
            result['upfs'] = [{k: v for k, v in upf.items() if k != 'observed_at'}
                              for upf in row['upfs']]
            result['sessions'] = [_native_session_facts(session) for session in row['sessions']]
        if row.get('source') == 'native-smf+gtp5g-pdr-far+n6-nat/v1':
            result['native_session'] = _native_session_facts(row['native_session'])
            result['kernel_session'] = _without_kernel_clock(row['kernel_session'])
        if row.get('source') == 'gtp5g-netlink':
            for field in ('sessions', 'qers'):
                if field in row:
                    result[field] = [_without_kernel_clock(item) for item in row[field]]
            for field in ('policyEvidence', 'qosObservation'):
                if isinstance(row.get(field), dict):
                    result[field] = _without_kernel_clock(row[field])
        return result

    def _inventory_clocks_valid(self, census):
        return (self._current_stamp(census.get('observed_at'))
                and all('observed_at' not in upf or self._current_stamp(upf['observed_at'])
                        for upf in census.get('upfs', ()))
                and all('observed_at' not in row or self._current_stamp(row['observed_at'])
                        for row in census.get('sessions', ())))

    def read_current_inventory(self, scope):
        census = self.api.active_inventory()
        keys = [row.get('session_key') for row in census.get('sessions', ())]
        if (census.get('source') != 'native-smf-active-sessions' or census.get('complete') is not True
                or not census.get('smf_boot_epoch') or census.get('census_revision') is None
                or census.get('network_scope') != scope or not self._inventory_clocks_valid(census)
                or len(set(keys)) != len(keys) or set(keys) != self.expected_session_keys):
            raise ActuationBlocked('Complete exact current native session inventory required')
        return census

    def _close_result(self, result, census, final, kernel, final_kernel, pod, closing):
        # Complete native membership, not only the selected session, must close.
        if not self._inventory_clocks_valid(census) or not self._inventory_clocks_valid(final):
            raise ActuationBlocked('Valid current native inventory sampling clocks required')
        if self.stable(census) != self.stable(final) or self.stable(kernel) != self.stable(final_kernel):
            raise ActuationBlocked('Current native session universe changed during read')
        keys = [row.get('session_key') for row in final.get('sessions', ())]
        if (len(set(keys)) != len(keys) or set(keys) != self.expected_session_keys
                or final.get('network_scope') != json.loads(result['session_key'])[0]):
            raise ActuationBlocked('Current native and population session universes differ')
        self.source_cuts.append(deepcopy(dict(smf=(census, final), kernel=(kernel, final_kernel),
                                             pod=(pod, closing))))
        result.pop('valid_until', None)
        self.path_results.append(deepcopy(result))
        return result

    def recheck_sources(self):
        """Read the real API/kernel/N6/Pod sources again, never saved JSON."""
        reader = type(self).from_reader(self)
        reader.expected_session_keys = set(self.expected_session_keys)
        for previous in self.path_results:
            current = reader(previous['session_key'])
            if self.stable(current) != self.stable(previous):
                raise ActuationBlocked('Current installed session path changed')
        # Even an empty complete inventory must be read again.
        for cut in self.source_cuts:
            if 'inventory' not in cut:
                continue
            expected = cut['inventory'][1]
            current = reader.read_current_inventory(expected['network_scope'])
            if self.stable(current) != self.stable(expected):
                raise ActuationBlocked('Current native session membership changed')
