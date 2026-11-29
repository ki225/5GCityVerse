"""upf control responsibilities."""
from backend.onprem.runtime.sources.upf_url import UPF_STATE_SUFFIX, upf_state_path
from backend.onprem.core.time_codec import NO_SKEW_WINDOW, is_fresh
from backend.onprem.domain.capacity.configuration import node_hardware, image_digest
from backend.onprem.domain.intents.contracts import spaced_json_digest as digest
from backend.onprem.domain.capacity.pod_requests import parse_cpu_millis, parse_memory_bytes
from backend.onprem.domain.capacity.path_calibration import resource_class
import ipaddress
import json
import math
import re
import subprocess
import logging
from copy import deepcopy
from threading import Lock
import time
from urllib.request import Request, build_opener, ProxyHandler
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.domain.intents.contracts import timestamp
from backend.onprem.runtime.resources.clients import KubectlResourceClient
from backend.onprem.runtime.clients.native_http import NoRedirect as _NoRedirect
from backend.onprem.domain.intents.action_contracts import _upf_name

class NativeSmfUpfClient:
    """Fixed-origin bounded client for the local native SMF extension."""
    def __init__(self, origin, *, timeout=5, opener=None):
        from urllib.parse import urlsplit
        parsed = urlsplit(origin)
        if (parsed.scheme not in {'http', 'https'} or not parsed.hostname or parsed.username
                or parsed.password or parsed.path not in {'', '/'} or parsed.query
                or parsed.fragment or not 0 < timeout <= 10):
            raise ValueError('Fixed native SMF origin and bounded timeout required')
        self.origin, self.timeout = origin.rstrip('/'), timeout
        self.opener = opener or build_opener(ProxyHandler({}), _NoRedirect())

    def _call(self, route, value=None):
        request = Request(self.origin + '/nsmf-oam/v1/' + route,
            data=None if value is None else json.dumps(value, allow_nan=False).encode(),
            method='GET' if value is None else 'POST',
            headers={'Content-Type':'application/json'})
        try:
            from backend.onprem.runtime.clients.native_http import open_native_read
            readonly = route in {'upf-control-capability', 'session-active-inventory', 'upf-control/read'}
            response = (open_native_read(self.opener, request, self.timeout) if readonly
                        else self.opener.open(request, timeout=self.timeout))
            with response:
                raw = response.read(1_048_577)
                if response.status not in {200,201} or len(raw) > 1_048_576:
                    raise ValueError()
            result = json.loads(raw)
            if not isinstance(result, dict):
                raise ValueError()
            return result
        except Exception:
            raise ActuationBlocked('Native SMF readback required') from None

    def capabilities(self):
        return self._call('upf-control-capability')

    def active_inventory(self):
        return self._call('session-active-inventory')

    def read(self, target):
        return self._call('upf-control/read', {'targetId':target})

    def _authority(self, target, authority):
        return dict(targetId=target, ownerId=authority['owner_id'],
                    operationId=authority['operation_id'], expectedVersion=authority['expected_version'])

    def register(self, target, **authority):
        return self._call('upf-control/register', self._authority(target, authority))

    def selection(self, target, *, accepting, **authority):
        return self._call('upf-control/selection', self._authority(target, authority) | {'accepting':accepting})

    def unregister(self, target, **authority):
        return self._call('upf-control/unregister', self._authority(target, authority))

    def admission_api(self):
        from backend.onprem.runtime.resources.clients import FixedOriginSmfAdmissionApi
        return FixedOriginSmfAdmissionApi(self.origin,
                                         timeout=self.timeout,opener=self.opener)


class KubectlUpfReadback:
    """Read the existing native gtp5g exporter through an exact-UID Pod proxy.

The optional path reader must supply independent receiver/probe evidence. Kernel
rules and Pod readiness alone cannot stand in for that evidence.
"""
    def __init__(self, client, *, path_reader=None, probe_target=None, clock=time.time,pinned_pods=None):
        self.client, self.path_reader, self.probe_target, self.clock = client, path_reader, probe_target, clock
        self.pinned_pods=deepcopy(pinned_pods or {})

    def _pod_name(self,target,uid=None):
        pin=self.pinned_pods.get(target)
        if pin is None:
            return _upf_name(target)
        if uid is not None and pin['pod_uid']!=uid:
            raise ActuationBlocked('Commissioned existing Pod UID changed')
        return _upf_name(pin['pod_name'])

    def _raw_state(self,route):
        reader=getattr(getattr(self.client,'metadata_reader',None),'upf_state',None)
        if callable(reader):
            from backend.onprem.runtime.scenarios.engine import remaining_timeout
            prefix=f'/api/v1/namespaces/{self.client.namespace}/pods/'
            suffix=UPF_STATE_SUFFIX
            if not route.startswith(prefix) or not route.endswith(suffix):
                raise ActuationBlocked('Native UPF exporter route changed')
            name=route[len(prefix):-len(suffix)]
            return reader(name,deadline=time.monotonic()+remaining_timeout(min(self.client.timeout,5)))
        if not isinstance(self.client,KubectlResourceClient):
            return self.client.call('get','--raw',route)
        # kubectl appends --request-timeout as ?timeout=... to raw proxy URLs.
        # The native exporter deliberately accepts exact routes; bound the
        # subprocess itself without changing the upstream request target.
        argv=['kubectl','--context',self.client.context,'--namespace',self.client.namespace,'get','--raw',route]
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        for attempt in (1, 2):
            budget = remaining_timeout(min(self.client.timeout, 5))
            try:
                result = self.client.runner(argv, capture_output=True, text=True, timeout=budget, check=False)
            except subprocess.TimeoutExpired:
                logging.getLogger(__name__).warning('Native UPF read timeout attempt=%d budgetSeconds=%.3f',attempt,budget)
                if attempt == 1:
                    continue
                raise ActuationBlocked('Bounded native UPF raw read unavailable') from None
            except OSError:
                raise ActuationBlocked('Bounded native UPF raw read unavailable') from None
            if result.returncode or len(result.stdout)>4*1024*1024 or len(result.stderr)>4096:
                logging.getLogger(__name__).warning('Native UPF read refused exit=%d outputBytes=%d stderrBytes=%d',
                    result.returncode,len(result.stdout),len(result.stderr))
                raise ActuationBlocked('Bounded native UPF raw read unavailable')
            try:
                value = json.loads(result.stdout)
            except ValueError:
                raise ActuationBlocked('Bounded native UPF raw read unavailable') from None
            if not isinstance(value,dict):
                raise ActuationBlocked('Bounded native UPF raw read unavailable')
            return value

    def kernel(self, target, uid):
        return self._kernel(target, uid, self._kernel_clock)

    def _kernel_clock(self, value):
        return _fresh(value, self.clock())

    def kernel_current(self, target, uid):
        """Raw current native evidence; qualification belongs to its capture.

        Retains the original exporter, UID, complete kernel and error checks.
        Only the acquisition-age predicate differs; this grants no mutation.
        """
        def chronology(value):
            stamp = timestamp(value)
            return type(stamp) in (int, float) and math.isfinite(stamp) and stamp <= self.clock()
        return self._kernel(target, uid, chronology)

    def _kernel(self, target, uid, clock_valid):
        target = _upf_name(target)
        pod_name=self._pod_name(target,uid)
        before = self.client.call('get', 'pod', pod_name, '-o', 'json')
        if before['metadata']['uid'] != uid:
            raise ActuationBlocked('UPF Pod identity changed')
        route = upf_state_path(self.client.namespace, pod_name)
        value = self._raw_state(route)
        after = self.client.call('get', 'pod', pod_name, '-o', 'json')
        if (after['metadata']['uid'] != uid or value.get('schemaVersion') != 'cityverse.upf/v1'
                or value.get('source') != 'gtp5g-netlink' or value.get('available') is not True
                or value.get('upf') != target or value.get('errors') != [] or value.get('residuals') != []
                or not clock_valid(value.get('observedAt')) or not value.get('epoch')
                or not isinstance(value.get('sessions'), list) or len(value['sessions']) > 4096):
            raise ActuationBlocked('Fresh complete native UPF kernel evidence required')
        for row in value['sessions']:
            if (row.get('evidence') != 'kernel-installed-pdr-far'
                    or row.get('upf') != target or not str(row.get('pfcpSeid', '')).isdigit()
                    or not 0 < int(row['pfcpSeid']) < 2**64):
                raise ActuationBlocked('Native PFCP session evidence incomplete')
        return value

    def capabilities(self):
        if self.path_reader is None or self.probe_target is None:
            return {}
        pod_name=self._pod_name(self.probe_target)
        pod = self.client.call('get', 'pod', pod_name, '-o', 'json')
        kernel = self.kernel(self.probe_target, pod['metadata']['uid'])
        proof = self.path_reader.read(pod_name, pod['metadata']['uid'],kernel['epoch'])
        if (proof.get('verified') is True and proof.get('source') in {'native-receiver-path/v1','native-upf-path-probe/v1'}
                and proof.get('target_id') == pod_name and proof.get('pod_uid') == pod['metadata']['uid']
                and proof.get('upf_epoch') == kernel['epoch']
                and _fresh(proof.get('observed_at'), self.clock())):
            return dict(verified=True, kernel_inventory=True, path_probe=True,
                        receiver_counters=proof.get('receiver_counters') is True,
                        observed_at=self.clock())
        return {}

    def read(self, target, uid):
        try:
            kernel = self.kernel(target, uid)
        except Exception:
            return dict(kernel={},path={},diagnostics=['kernel_readback_missing'])
        pod_name=self._pod_name(target,uid)
        try:
            path = {} if self.path_reader is None else self.path_reader.read(pod_name, uid, kernel['epoch'])
        except Exception as exc:
            reason='path_probe_permission_unavailable' if type(exc) is ActuationBlocked and str(exc)=='Native UPF ICMP permission unavailable' else 'path_probe_failed'
            return dict(kernel=kernel,path={},diagnostics=[reason])
        valid = (path.get('verified') is True and path.get('source') in {'native-receiver-path/v1','native-upf-path-probe/v1'} and path.get('target_id') == pod_name
            and path.get('pod_uid') == uid and path.get('upf_epoch') == kernel['epoch']
            and _fresh(path.get('observed_at'), self.clock()))
        if valid and path.get('verified') is True:
            try:
                closing=self.kernel(target,uid)
                if closing['epoch']!=kernel['epoch']:
                    raise ValueError()
            except Exception:
                return dict(kernel={},path={},diagnostics=['kernel_epoch_changed'])
        return dict(kernel=kernel, path=path if valid else {},diagnostics=[] if valid else ['path_probe_missing'])


class KubectlUpfPathProbe:
    """Actual fixed-argv interface and ICMP checks in the exact new UPF network namespace.

These checks establish path reachability only. They never produce session traffic
counters or service-effect success. All peers/interfaces are operator-pinned.
"""
    def __init__(self, client, targets, *, clock=time.time):
        self.client,self.targets,self.clock = client,deepcopy(targets),clock
        self._path_cache, self._path_cache_lock = {}, Lock()
        self._local_cri_runner = None
        for target,spec in self.targets.items():
            _upf_name(target)
            _upf_name(spec['container'])
            if spec.get('method','ip-ping') not in {'ip-ping','python-icmp'}:
                raise ValueError('Explicit supported native path probe method required')
            if spec.get('transport','kubectl') not in {'kubectl','local-cri'}:
                raise ValueError('Explicit supported native path probe transport required')
            if set(spec['interfaces']) != {'n3','n4','n6'} or set(spec['peers']) != {'n3','n6'}:
                raise ValueError('Pin N3/N4/N6 addresses and N3/N6 peer probes')
            for address in (*spec['interfaces'].values(),*spec['peers'].values()):
                ipaddress.IPv4Address(address)
        if any(spec.get('transport') == 'local-cri' for spec in self.targets.values()):
            from backend.onprem.runtime.traffic.cri import configured_read_transport, READ_ENVIRONMENT_KEY
            # The digest-pinned operator configuration explicitly selects this
            # root WSL profile. The shared gate verifies the actual host/runtime.
            checked = configured_read_transport({'CITYVERSE_ONPREM_PROFILE':'wsl-kubeadm',
                READ_ENVIRONMENT_KEY:'local-cri'}, client, detached_enabled=True)
            self._local_cri_runner = checked.runner

    def _exec(self,target,container,*command):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        if self.targets[target].get('transport') == 'local-cri':
            from backend.onprem.runtime.traffic.cri import _execute_sync
            from backend.onprem.runtime.scenarios.engine import remaining_timeout
            pod=self.client.call('get','pod',target,'-o','json')
            statuses=[c for c in pod.get('status',{}).get('containerStatuses',()) if c.get('name')==container]
            specs=[c for c in pod.get('spec',{}).get('containers',()) if c.get('name')==container]
            if (pod.get('metadata',{}).get('namespace')!=self.client.namespace
                    or pod.get('metadata',{}).get('name')!=target
                    or pod.get('metadata',{}).get('deletionTimestamp')
                    or pod.get('status',{}).get('phase')!='Running'
                    or len(statuses)!=1 or statuses[0].get('ready') is not True or len(specs)!=1
                    or re.fullmatch(r'containerd://[0-9a-f]{64}',str(statuses[0].get('containerID'))) is None
                    or re.fullmatch(r'.+@sha256:[0-9a-f]{64}',str(specs[0].get('image'))) is None
                    or not statuses[0].get('imageID','').endswith('@'+specs[0]['image'].rsplit('@',1)[1])):
                raise ActuationBlocked('Exact local UPF probe container unavailable')
            try:
                return _execute_sync(self._local_cri_runner,statuses[0]['containerID'],list(command),
                    timeout=remaining_timeout(7),maximum=16384,stderr_maximum=4096,
                    timeout_label='upf-path-read',dispatch_error='Local UPF path read unavailable',
                    result_error='Local UPF path read failed',framing_error='Local UPF path framing invalid').decode('utf-8')
            except Exception:
                raise ActuationBlocked('Bounded local UPF path probe unavailable; no fallback') from None
        argv=['kubectl','--context',self.client.context,'--namespace',self.client.namespace,
            f'--request-timeout={max(1, int(min(5, remaining_timeout(7))*1_000_000_000))}ns',
            'exec',target,'-c',container,'--',*command]
        try:
            result=self.client.runner(argv,capture_output=True,text=True,timeout=remaining_timeout(7),check=False)
            if result.returncode and any(code in result.stderr for code in
                    ('PermissionError: [Errno 1]', 'PermissionError: [Errno 13]')):
                raise ActuationBlocked('Native UPF ICMP permission unavailable')
            if result.returncode or len(result.stdout)>16384 or len(result.stderr)>4096:
                raise ValueError()
            return result.stdout
        except ActuationBlocked:
            raise
        except Exception:
            raise ActuationBlocked('Bounded native UPF path probe unavailable') from None

    def read(self,target,uid,epoch):
        spec=self.targets.get(target)
        if spec is None:
            raise ActuationBlocked('Native UPF path probe target is not configured')
        before=self.client.call('get','pod',target,'-o','json')
        if before['metadata']['uid']!=uid or before.get('spec',{}).get('hostNetwork') is True:
            raise ActuationBlocked('Native path Pod UID changed')
        def identity(pod):
            statuses=[c for c in pod.get('status',{}).get('containerStatuses',()) if c.get('name')==spec['container']]
            if (len(statuses)!=1 or type(statuses[0].get('restartCount')) is not int
                    or statuses[0]['restartCount']<0 or not statuses[0].get('containerID')):
                raise ActuationBlocked('Native selected-container restart identity is unavailable')
            return pod['metadata']['uid'],statuses[0]['restartCount'],statuses[0]['containerID']
        before_identity=identity(before)
        cache_key=(before_identity,epoch,json.dumps(spec,sort_keys=True))
        with self._path_cache_lock:
            cached=deepcopy(self._path_cache.get(target))
        # Local CRI avoids the remote exec handshake. Start each coherent
        # registry read with a fresh probe so reuse does not consume its
        # consumer's original 15-second source window before capture begins.
        reuse = spec.get('transport','kubectl') != 'local-cri'
        if reuse and cached and cached[0]==cache_key and 0<=self.clock()-cached[1]['observed_at']<=5:
            after=self.client.call('get','pod',target,'-o','json')
            if before_identity!=identity(after):
                raise ActuationBlocked('Native UPF restarted during path probe')
            if 0<=self.clock()-cached[1]['observed_at']<=5:
                return cached[1]  # Preserve the actual probe's source clock.
        if spec.get('method','ip-ping')=='python-icmp':
            # Existing evidence sidecars have Python but no iputils binaries.
            # This fixed program reads real interface addresses and requires an
            # exact nonce-bearing ICMP reply on each pinned network interface.
            program="""import socket,fcntl,struct,json,sys,os
spec=json.loads(sys.argv[1])
for interface,address in spec['interfaces'].items():
 with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
  actual=socket.inet_ntoa(fcntl.ioctl(sock.fileno(),0x8915,struct.pack('256s',interface.encode()))[20:24])
  if actual!=address: raise RuntimeError('interface_address_mismatch')
for interface,peer in spec['peers'].items():
 payload=b'cityverse-path-v1'+os.urandom(16)
 packet=struct.pack('!BBHHH',8,0,0,0x4356,1)+payload
 checksum_packet=packet+(b'\\0' if len(packet)%2 else b'')
 words=struct.unpack('!%dH'%(len(checksum_packet)//2),checksum_packet)
 total=sum(words); total=(total&65535)+(total>>16); total=(total&65535)+(total>>16)
 packet=struct.pack('!BBHHH',8,0,(~total)&65535,0x4356,1)+payload
 with socket.socket(socket.AF_INET,socket.SOCK_DGRAM,socket.IPPROTO_ICMP) as sock:
  sock.settimeout(1)
  sock.setsockopt(socket.SOL_SOCKET,socket.SO_BINDTODEVICE,(interface+'\\0').encode())
  sock.bind((spec['interfaces'][interface],0))
  sock.sendto(packet,(peer,0))
  identifier=sock.getsockname()[1]
  reply,address=sock.recvfrom(256)
  if address[0]!=peer or len(reply)!=len(packet) or reply[0:2]!=b'\\0\\0' or reply[8:]!=payload:
   raise RuntimeError('icmp_reply_mismatch')
  if struct.unpack('!HH',reply[4:8])!=(identifier,1): raise RuntimeError('icmp_identifier_mismatch')
print('native-interface-icmp-verified')
"""
            output=self._exec(target,spec['container'],'python','-c',program,json.dumps({k:spec[k] for k in ('interfaces','peers')}))
            if output.strip()!='native-interface-icmp-verified':
                raise ActuationBlocked('Native UPF ICMP path proof missing')
        else:
            for interface,address in spec['interfaces'].items():
                rows=json.loads(self._exec(target,spec['container'],'ip','-j','-4','addr','show','dev',interface))
                actual={r.get('local') for row in rows for r in row.get('addr_info',()) if r.get('family')=='inet'}
                if address not in actual:
                    raise ActuationBlocked('Native UPF attachment address differs from pinned template')
            for interface,address in spec['peers'].items():
                self._exec(target,spec['container'],'ping','-n','-I',interface,'-c','1','-W','1',address)
        after=self.client.call('get','pod',target,'-o','json')
        if before_identity!=identity(after):
            raise ActuationBlocked('Native UPF restarted during path probe')
        result=dict(source='native-upf-path-probe/v1',target_id=target,pod_uid=uid,upf_epoch=epoch,
            observed_at=self.clock(),verified=True,probe_method=spec.get('method','ip-ping'),
            receiver_counters=False,receiver_bytes_by_session={})
        if reuse:
            with self._path_cache_lock:
                self._path_cache[target]=(cache_key,deepcopy(result))
        return result


class _RegistryPodReadClient(KubectlResourceClient):
    """One registry request's Pod census, sealed by a fresh closing census."""
    def __init__(self,client,opening):
        self.context,self.namespace=client.context,client.namespace
        self.timeout=getattr(client,'timeout',5)
        self.runner=getattr(client,'runner',None)
        self.metadata_reader=getattr(client,'metadata_reader',None)
        self._real=client
        self._opening=self._map(opening)
        self._used=set();self._lock=Lock()

    def _map(self,value):
        if not isinstance(value,dict) or not isinstance(value.get('items'),list) or len(value['items'])>4096:
            raise ActuationBlocked('Complete registry Pod census required')
        result={};uids=set()
        for pod in value['items']:
            meta=pod.get('metadata',{})
            name,uid=meta.get('name'),meta.get('uid')
            if (not isinstance(name,str) or not name or not isinstance(uid,str) or not uid
                    or meta.get('namespace')!=self.namespace or name in result or uid in uids):
                raise ActuationBlocked('Ambiguous registry Pod census identity')
            result[name]=deepcopy(pod);uids.add(uid)
        return result

    def call(self,*args,body=None):
        name=None;single=False
        if len(args)==5 and args[:2]==('get','pod') and args[3:]==('-o','json'):
            name=args[2];single=True
        elif (len(args)==6 and args[:3]==('get','pods','--field-selector')
                and isinstance(args[3],str) and args[3].startswith('metadata.name=') and args[4:]==('-o','json')):
            name=args[3].removeprefix('metadata.name=')
        if name is None:
            if args[:2] in (('get','pod'),('get','pods')):
                raise ActuationBlocked('Exact registry Pod read required')
            return self._real.call(*args,body=body)
        from backend.onprem.domain.intents.contracts import resource_name_match
        if body is not None or not resource_name_match(name, 63):
            raise ActuationBlocked('Exact registry Pod read required')
        with self._lock:self._used.add(name)
        value=self._opening.get(name)
        if value is None:
            if single:raise ActuationBlocked('Registry Pod missing from opening census')
            return {'items':[]}
        if value['metadata'].get('deletionTimestamp'):
            raise ActuationBlocked('Registry Pod is terminating')
        return deepcopy(value) if single else {'items':[deepcopy(value)]}

    def finish(self,closing):
        current=self._map(closing)
        with self._lock:used=tuple(sorted(self._used))
        if any(current.get(name)!=self._opening.get(name) for name in used):
            raise ActuationBlocked('Registry Pod identity or metadata changed during readback')


def _fresh(value, now):
    try:
        return is_fresh(timestamp(value), now, NO_SKEW_WINDOW)
    except (ValueError, TypeError):
        return False



def placement_description(target,template_id,template,client,capacity,*,clock=time.time):
    spec=template['pod']['spec'];slice_id=template['pod']['metadata'].get('labels',{}).get('cityverse.io/slice')
    containers=[c for c in spec['containers'] if c.get('name') in {'upf','upf-'+str(slice_id)}]
    if len(containers)!=1 or not slice_id:raise ActuationBlocked('Exact slice NF container required')
    container=containers[0];limits=container['resources']['limits'];nodes=[]
    for name in template['node_ids']:
        node=client.call('get','node',name,'-o','json');hardware=node_hardware(node)
        available=capacity(name,template,raise_error=False)
        closing=client.call('get','node',name,'-o','json')
        if hardware!=node_hardware(closing):raise ActuationBlocked('Destination hardware changed during read')
        nodes.append(dict(node_id=name,hardware_id=digest(hardware),capacity_verified=available is True))
    return dict(schema='cityverse.nf-placement-calibration/v1',target_id=target,template_id=template_id,
        slice=slice_id,image_digest=image_digest(container['image']),cpu_cores=parse_cpu_millis(limits['cpu'])/1000,
        memory_bytes=parse_memory_bytes(limits['memory']),resource_class=resource_class(container['resources']),nodes=nodes,observed_at=clock())
