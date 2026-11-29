"""Read commissioned teardown proofs through bounded native SBI transports."""
from __future__ import annotations
from backend.onprem.runtime.clients.native_http import NoRedirect
from dataclasses import dataclass
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.parse import urlsplit
from urllib.request import HTTPHandler
from urllib.request import HTTPSHandler
from urllib.request import ProxyHandler
from urllib.request import Request
from urllib.request import build_opener
import http.client
import io
import ipaddress
import math
import time




class _DeadlineRaw(io.RawIOBase):
    def __init__(self,sock,deadline):
        self.sock,self.deadline=sock,deadline
        self.raw=sock.makefile('rb',buffering=0)

    def readable(self):
        return True

    def readinto(self,buffer):
        remaining=self.deadline-time.monotonic()
        if remaining<=0:
            raise TimeoutError('Standard SBI total response deadline exceeded')
        self.sock.settimeout(remaining)
        return self.raw.readinto(buffer)

    def close(self):
        try:
            self.raw.close()
        finally:
            super().close()


class _DeadlineSocket:
    def __init__(self,sock,deadline):
        self.sock,self.deadline=sock,deadline

    def __getattr__(self,name):
        return getattr(self.sock,name)

    def makefile(self,mode,*args,**kwargs):
        if mode!='rb':
            raise ValueError('Unexpected standard SBI socket mode')
        return io.BufferedReader(_DeadlineRaw(self.sock,self.deadline))


class _DeadlineConnection:
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs)
        self.response_deadline=time.monotonic()+self.timeout

    def send(self,data):
        # OS DNS resolution is synchronous; an expired resolution never permits a late write.
        if self.sock is None:
            self.connect()
        remaining=self.response_deadline-time.monotonic()
        if remaining<=0:
            self.close()
            raise TimeoutError('Standard SBI total request deadline exceeded')
        self.sock.settimeout(remaining)
        return super().send(data)

    def getresponse(self):
        if self.sock is not None:
            self.sock=_DeadlineSocket(self.sock,self.response_deadline)
        return super().getresponse()


class _HttpConnection(_DeadlineConnection,http.client.HTTPConnection):
    pass


class _HttpsConnection(_DeadlineConnection,http.client.HTTPSConnection):
    def connect(self):
        http.client.HTTPConnection.connect(self)
        remaining=self.response_deadline-time.monotonic()
        if remaining<=0:
            self.close()
            raise TimeoutError('Standard SBI TLS deadline exceeded')
        self.sock.settimeout(remaining)
        self.sock=self._context.wrap_socket(self.sock,server_hostname=self.host)


class _DeadlineHTTPHandler(HTTPHandler):
    def http_open(self,request):
        return self.do_open(_HttpConnection,request)


class _DeadlineHTTPSHandler(HTTPSHandler):
    def https_open(self,request):
        return self.do_open(_HttpsConnection,request,context=self._context,check_hostname=self._check_hostname)


@dataclass(frozen=True)
class SbiEndpoint:
    origin: str
    timeout_seconds: float = 10

    def __post_init__(self):
        parsed=urlsplit(self.origin)
        if parsed.scheme not in {'http','https'} or not parsed.netloc or parsed.username or parsed.password or parsed.path not in {'','/'} or parsed.query or parsed.fragment:
            raise ValueError('SBI endpoint must be a fixed origin')
        try:
            ipaddress.ip_address(parsed.hostname)
            if '%' in parsed.hostname:
                raise ValueError()
        except ValueError:
            raise ValueError('Private SBI writes require a pinned numeric IP origin') from None
        if type(self.timeout_seconds) not in {int,float} or not math.isfinite(self.timeout_seconds) or not 0<self.timeout_seconds<=60:
            raise ValueError('Invalid SBI timeout')


class StandardSbiTeardownHttp:
    """Fixed local service endpoints without operator login or redirects."""
    def __init__(self,smf:SbiEndpoint,pcf:SbiEndpoint,amf:SbiEndpoint | None=None):
        self.smf,self.pcf,self.amf=smf,pcf,amf
        self.opener=build_opener(ProxyHandler({}),NoRedirect(),_DeadlineHTTPHandler(),_DeadlineHTTPSHandler())

    def _request(self,endpoint,path,method,data=None):
        headers={'Content-Type':'application/json'}
        request=Request(endpoint.origin.rstrip('/')+path,data=data,headers=headers,method=method)
        try:
            with self.opener.open(request,timeout=endpoint.timeout_seconds) as response:
                # Only status is needed. A trickled/invalid response body cannot hold ownership.
                return response.status
        except HTTPError as error:
            status=error.code
            error.close()
            return status

    def release_session(self,session):
        return self._request(self.smf,'/nsmf-pdusession/v1/sm-contexts/'+quote(session.sm_context_ref,safe='')+'/release','POST',b'{}')

    def delete_association(self,association):
        return self._request(self.pcf,'/npcf-am-policy-control/v1/policies/'+quote(association.association_id,safe=''),'DELETE')

    def release_amf_context(self,context):
        from backend.onprem.core.errors import TeardownBlocked
        if self.amf is None:
            raise TeardownBlocked('Standard AMF SBI capability is not configured')
        return self._request(self.amf,'/namf-comm/v1/ue-contexts/'+quote(context.supi,safe='')+'/release',
            'POST',b'{"ngapCause":{"group":0,"value":0}}')

from backend.onprem.core.time_codec import TEARDOWN_MAX_AGE_SECONDS, TICK_SKEW_SECONDS, TICK_TEARDOWN_WINDOW, age_fresh
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
import json


class CurrentOwnedTopology:
    """One authoritative registry pair, original process clocks, no stored history."""
    def __init__(self,source,expected=None):
        from backend.onprem.core.errors import TeardownBlocked
        self.source=source;self.scope=source.current_upfs.proof();self.expected=expected
        self.rows=dict(self.scope.rows)
        for row in self.scope.snapshot.observations:
            if row.native_registered:continue
            if row.binding is not None:self.rows[row.slot.target_id]=row
            elif row.inflight_pod_uid or row.state not in {'reserved','retired'}:
                # Pod loss is not proof that journal-owned resources/kernel
                # state disappeared. Only the producer's verified no-resource
                # states may leave the immutable physical cleanup scope.
                raise TeardownBlocked('Unresolved owned lifecycle has no complete native incarnation pin')
        self.logical={}
        for target,row in self.rows.items():
            matches=[b for b in source.upfs if b.census_target_id==target]
            if matches:
                configured=matches[0]
                if (configured.native_upf_id,configured.node_ip)!=(row.binding.native_upf_id,row.binding.native_node_ip):
                    raise TeardownBlocked('Original commissioned native UPF changed')
                self.logical[target]=configured.logical_target
            else:self.logical[target]=target
            route=row.slot.evidence_route
            if (route is None or (route.context,route.namespace)!=(source.driver.context,source.driver.namespace)):
                raise TeardownBlocked('Current teardown topology route scope changed')
        if not {b.census_target_id for b in source.upfs}<={r.slot.target_id for r in self.scope.rows.values()}:
            raise TeardownBlocked('Original commissioned UPF membership is incomplete')
        self.pin=None

    def capture_processes(self,protected,protected_at):
        from backend.onprem.domain.evidence.teardown import OwnedUpfMember
        from backend.onprem.domain.evidence.teardown import OwnedUpfTopology
        from backend.onprem.core.errors import TeardownBlocked
        from backend.onprem.domain.evidence.teardown import _fresh
        identities=dict(protected);extra=[]
        for target,row in self.rows.items():
            logical=self.logical[target]
            if logical not in identities:extra.append(ProtectedNf(logical,row.slot.pod_name,'upf',1))
        extra_at=protected_at
        if extra:
            extra_identities,_,extra_at=self.source.nf_identities(selectors=tuple(extra))
            identities.update(extra_identities)
        self.extra_selectors=tuple(extra)
        self.extra_identities=tuple(extra_identities) if extra else ()
        members=[]
        for target,row in sorted(self.rows.items()):
            b=row.binding;identity=identities[self.logical[target]]
            if json.loads(identity)[0]!=b.pod_uid:raise TeardownBlocked('Topology process Pod UID differs from registry')
            members.append(OwnedUpfMember(self.logical[target],target,row.slot.pod_name,b.pod_uid,identity,
                b.native_upf_id,b.native_node_ip,b.smf_boot_epoch,b.kernel_epoch,asdict(row.slot.evidence_route),
                b.owner_id or '',b.operation_id or '',b.journal_revision,b.version,row.state,row.native_registered,b.admission_ready))
        self.pin=OwnedUpfTopology(tuple(members),self.scope.revision,
            min(protected_at,extra_at,self.scope.snapshot.observed_at,*[r.binding.observed_at for r in self.rows.values()]))
        if self.expected is not None and self.pin.identity!=self.expected.identity:
            raise TeardownBlocked('Immutable pre-stop UPF topology or lifecycle authority changed')
        _fresh(self.pin.observed_at,self.source.clock())
        return self.pin

    def finish(self):
        from backend.onprem.core.errors import TeardownBlocked
        from backend.onprem.domain.evidence.teardown import _fresh
        if self.pin is None:raise TeardownBlocked('Complete topology process proof is missing')
        if self.extra_selectors:
            current,_,at=self.source.nf_identities(selectors=self.extra_selectors)
            if current!=self.extra_identities:raise TeardownBlocked('Added UPF process incarnation changed during proof')
            _fresh(at,self.source.clock())
        self.scope.finish(maximum_age_seconds=TEARDOWN_MAX_AGE_SECONDS)
        _fresh(self.pin.observed_at,self.source.clock())
        return self.pin

    def current_target(self,logical):
        return next(target for target,name in self.logical.items() if name==logical)


@dataclass(frozen=True)
class UpfReadBinding:
    logical_target: str
    census_target_id: str
    native_upf_id: str
    node_ip: str
    evidence_origin: str
    current_session_target_id: str

    def __post_init__(self):
        from backend.onprem.domain.evidence.teardown import CommissionedUpfBinding
        CommissionedUpfBinding(self.logical_target,self.native_upf_id,self.node_ip,'configuration-check')
        SbiEndpoint(self.evidence_origin)
        if not self.census_target_id or not self.current_session_target_id:
            raise ValueError('Explicit native census target identity required')


@dataclass(frozen=True)
class ProtectedNf:
    role: str
    pod_name: str
    container_name: str
    process_pid: int
    process_identity: str='container_proc'

    def __post_init__(self):
        if not all(isinstance(x,str) and x for x in (self.role,self.pod_name,self.container_name)) or type(self.process_pid) is not int or not 1<=self.process_pid<=4194304:
            raise ValueError('Commissioned native process selector required')
        if (self.process_identity not in {'container_proc','host_cri'}
                or (self.process_identity=='host_cri' and (self.role!='smf' or self.container_name!='smf' or self.process_pid!=1))):
            raise ValueError('Only explicitly selected SMF PID1 can use the commissioned host CRI reader')


class FixedOriginOamRead:
    """Bounded-size, explicit-origin native OAM reads; no public URL arguments."""
    def __init__(self,amf:SbiEndpoint,pcf:SbiEndpoint):
        from backend.onprem.runtime.clients.native_http import NoRedirect as _NoRedirect
        self.amf,self.pcf=amf,pcf
        self.opener=build_opener(ProxyHandler({}),_NoRedirect(),_DeadlineHTTPHandler(),_DeadlineHTTPSHandler())

    def _get(self,endpoint,path):
        from backend.onprem.core.errors import TeardownBlocked
        headers={}
        try:
            with self.opener.open(Request(endpoint.origin.rstrip('/')+path,headers=headers),timeout=min(5,endpoint.timeout_seconds)) as response:
                raw=response.read(2*1024*1024+1)
                if response.status!=200 or len(raw)>2*1024*1024:
                    raise ValueError()
            return json.loads(raw)
        except Exception:
            raise TeardownBlocked('Current native OAM read unavailable') from None

    def amf_contexts(self):
        from backend.onprem.core.errors import TeardownBlocked
        value=self._get(self.amf,'/namf-oam/v1/registered-ue-context')
        if value is None:
            return []
        if not isinstance(value,list) or len(value)>1000:
            raise TeardownBlocked('Complete AMF native census unavailable')
        return value

    def pcf_associations(self,supi):
        from backend.onprem.core.errors import TeardownBlocked
        value=self._get(self.pcf,'/npcf-oam/v1/am-policy/'+quote(supi,safe=''))
        if not isinstance(value,list) or len(value)>30:
            raise TeardownBlocked('Exact native PCF association census unavailable')
        return value


class NativeTeardownSource:
    """Actual SMF/OAM/kernel/Kubernetes readers; all selectors are private configuration."""
    def __init__(self,*,smf_api,oam,collector,driver,upfs,protected_nfs,configuration_seal,
                 configuration_seal_reader,clock=time.time,host_process_reader=None,current_upfs=None):
        self.smf_api,self.oam,self.collector,self.driver=smf_api,oam,collector,driver
        self.upfs,self.protected_nfs=tuple(upfs),tuple(protected_nfs)
        self.configuration_seal,self.configuration_seal_reader=configuration_seal,configuration_seal_reader
        self.clock=clock
        self.host_process_reader=host_process_reader
        self.current_upfs=current_upfs
        if current_upfs is not None:
            from backend.onprem.runtime.sources.upf import CurrentUpfSource
            if type(current_upfs) is not CurrentUpfSource:raise ValueError('Trusted current registry topology source required')
        if len(self.upfs)!=4 or {u.logical_target for u in self.upfs}!={'embb','urllc','mmtc','v2x'}:
            raise ValueError('Four commissioned native UPF read bindings required')
        if any(collector.upf_urls.get(u.logical_target,'').rstrip('/')!=u.evidence_origin.rstrip('/') for u in self.upfs):
            raise ValueError('Collector UPF origins must match the commissioned crosswalk')
        if not {'amf','smf','pcf','embb','urllc','mmtc','v2x'}<={n.role for n in self.protected_nfs} or len({n.role for n in self.protected_nfs})!=len(self.protected_nfs):
            raise ValueError('Complete exact protected NF process selectors required')
        if (sum(n.process_identity=='host_cri' for n in self.protected_nfs)>1
                or any(n.process_identity=='host_cri' for n in self.protected_nfs)!=(host_process_reader is not None)):
            raise ValueError('Host process reader must match one explicit protected SMF selector')

    def pods(self,*,deadline=None):
        from backend.onprem.core.errors import TeardownBlocked
        if deadline is None:
            result=self.driver.read_pods()
        else:
            reader=getattr(self.driver,'_metadata_pod_reader',None)
            if (type(deadline) not in {int,float} or not math.isfinite(deadline)
                    or time.monotonic()>=deadline or reader is None
                    or not callable(getattr(reader,'pods',None))):
                raise TeardownBlocked('Deadline-aware native Pod census reader required')
            # Never call the driver's convenience method here: it issues a new
            # five-second budget, which can extend this original census window.
            result=reader.pods(deadline=deadline)
            if time.monotonic()>=deadline:
                raise TeardownBlocked('Original native Pod census deadline expired')
        if (not isinstance(result,dict) or not isinstance(result.get('items'),list)
                or len(result['items'])>4096 or result.get('metadata',{}).get('continue')):
            raise TeardownBlocked('Current Kubernetes Pod census unavailable')
        return result['items']

    def validate_inventory(self,pods,devices,topology=None):
        from backend.onprem.core.errors import TeardownBlocked
        owned={d['podUid'] for d in devices}
        protected={s.pod_name for s in self.protected_nfs}
        if topology is not None:
            for row in topology.rows.values():
                matches=[p for p in pods if p.get('metadata',{}).get('name')==row.slot.pod_name]
                if len(matches)!=1 or matches[0]['metadata'].get('uid')!=row.binding.pod_uid:
                    raise TeardownBlocked('Owned topology Pod incarnation missing from complete census')
                protected.add(row.slot.pod_name)
        if (len({p.get('metadata',{}).get('name') for p in pods})!=len(pods)
                or any(p.get('metadata',{}).get('namespace')!=self.driver.namespace for p in pods)
                or {p['metadata']['name'] for p in pods if p.get('metadata',{}).get('uid') not in owned}!=protected):
            raise TeardownBlocked('Protected NF and exact owned UE selectors do not cover complete namespace census')

    def nf_identities(self,*,selectors=None):
        from backend.onprem.core.errors import TeardownBlocked
        selectors=self.protected_nfs if selectors is None else tuple(selectors)
        if not selectors or len(selectors)>64:raise TeardownBlocked('Bounded explicit native process scope required')
        observed_at=self.clock()
        deadline=time.monotonic()+8
        opening_pods=self.pods(deadline=deadline)
        pods={p['metadata']['name']:p for p in opening_pods}
        if len(pods)!=len(opening_pods) or any(not p.get('metadata',{}).get('uid') for p in opening_pods):
            raise TeardownBlocked('Complete opening Pod identities are unavailable')
        def read(selector):
            if time.monotonic()>=deadline:raise TeardownBlocked('Protected NF process budget expired')
            pod=pods.get(selector.pod_name,{})
            meta=pod.get('metadata',{})
            statuses=[c for c in pod.get('status',{}).get('containerStatuses',()) if c.get('name')==selector.container_name]
            if meta.get('namespace')!=self.driver.namespace or not meta.get('uid') or meta.get('deletionTimestamp') or len(statuses)!=1:
                raise TeardownBlocked('Protected native NF Pod identity unavailable')
            status=statuses[0]
            if not status.get('containerID') or not status.get('state',{}).get('running') or status.get('ready') is not True:
                raise TeardownBlocked('Protected native NF process is not running')
            # PID is commissioned explicitly; neither nfInstanceId nor Pod age is a process epoch.
            if selector.process_identity=='host_cri':
                from backend.onprem.runtime.sources.host_cri import HostCriProcessProof
                proof=self.host_process_reader.read(pod,selector,deadline=deadline)
                if type(proof) is not HostCriProcessProof:
                    raise TeardownBlocked('Typed original host process observation proof required')
                if (proof.opening_observed_at<observed_at-TICK_SKEW_SECONDS
                        or not age_fresh(self.clock()-proof.closing_observed_at, TICK_TEARDOWN_WINDOW)):
                    raise TeardownBlocked('Host process source clock is stale or predates this census')
                epoch=proof.identity
            else:
                script=f"set -eu; cat /proc/sys/kernel/random/boot_id; awk '{{print $22}}' /proc/{selector.process_pid}/stat; readlink /proc/{selector.process_pid}/exe"
                result=self.driver.runner(['kubectl','--context',self.driver.context,'--namespace',self.driver.namespace,
                    'exec',selector.pod_name,'-c',selector.container_name,'--','sh','-ec',script],
                    text=True,capture_output=True,timeout=max(.001,min(5,deadline-time.monotonic())),check=False)
                values=result.stdout.strip().splitlines()
                if result.returncode or len(values)!=3 or not values[1].isdigit() or not values[0] or not values[2].startswith('/'):
                    raise TeardownBlocked('Protected native NF process epoch unavailable')
                epoch=json.dumps(values,separators=(',',':'))
            if time.monotonic()>deadline:raise TeardownBlocked('Protected NF process budget expired')
            return selector.role,epoch,json.dumps([meta['uid'],status['containerID'],epoch],separators=(',',':'))
        # Bound parallel reads, drain every future, preserve the original window
        # start. The complete closing Pod census below supplies every selected
        # process's post-read UID/full-container-status fence, after ALL process
        # futures have drained; do not issue a redundant per-role Pod GET.
        with ThreadPoolExecutor(max_workers=4) as pool:
            rows=list(pool.map(read,selectors))
        closing_pods=self.pods(deadline=deadline)
        def membership(values):
            return sorted((p.get('metadata',{}).get('namespace'),p.get('metadata',{}).get('name'),
                p.get('metadata',{}).get('uid')) for p in values)
        if membership(closing_pods)!=membership(list(pods.values())) or time.monotonic()>deadline:
            raise TeardownBlocked('Complete namespace Pod membership changed during NF process census')
        closing_by_name={p['metadata']['name']:p for p in closing_pods}
        for selector in selectors:
            def container(pod):return [s for s in pod.get('status',{}).get('containerStatuses',[]) if s.get('name')==selector.container_name]
            if container(closing_by_name[selector.pod_name])!=container(pods[selector.pod_name]):
                raise TeardownBlocked('Protected native container changed at complete census closing fence')
        epochs={role:epoch for role,epoch,identity in rows}
        identities={role:identity for role,epoch,identity in rows}
        if self.configuration_seal_reader()!=self.configuration_seal:
            raise TeardownBlocked('Private native cleanup configuration seal changed')
        return tuple(sorted(identities.items())),epochs,observed_at

    def topology_read(self,expected=None):
        from backend.onprem.core.errors import TeardownBlocked
        if self.current_upfs is None:
            if expected is not None:raise TeardownBlocked('Pinned topology reader is no longer configured')
            return None
        return CurrentOwnedTopology(self,expected)

    def census(self,topology=None):
        from backend.onprem.domain.evidence.teardown import CommissionedUpfBinding
        from backend.onprem.domain.evidence.teardown import OwnedSession
        from backend.onprem.core.errors import TeardownBlocked
        from backend.onprem.domain.evidence.teardown import _fresh
        value=self.smf_api.active_inventory()
        if (not isinstance(value,dict) or value.get('source')!='native-smf-active-sessions' or value.get('complete') is not True
                or not isinstance(value.get('sessions'),list) or len(value['sessions'])>3000 or not isinstance(value.get('upfs'),list)):
            raise TeardownBlocked('Complete current native SMF census unavailable')
        at=_fresh(value['observed_at'],self.clock())
        bindings=[]
        if topology is not None:
            from backend.onprem.domain.evidence.teardown import PinnedCommissionedUpfBinding, PinnedOwnedSession
            topology.scope.validate_census(value)
            if topology.pin is None:raise TeardownBlocked('Topology process identity must be pinned before census')
            for member in topology.pin.members:
                bindings.append(PinnedCommissionedUpfBinding(member.logical_target,member.native_upf_id,member.node_ip,member.kernel_epoch))
            active={m.native_upf_id for m in topology.pin.registered}
            if any(row.get('upf_id') not in active for row in value['sessions']):
                raise TeardownBlocked('Session is outside registered physical topology')
            session_type=PinnedOwnedSession
        else:session_type=OwnedSession
        for configured in (() if topology is not None else self.upfs):
            rows=[u for u in value['upfs'] if (u.get('target_id'),u.get('upf_id'),u.get('node_ip'))==
                (configured.census_target_id,configured.native_upf_id,configured.node_ip)]
            if len(rows)!=1:
                raise TeardownBlocked('Current native UPF crosswalk differs from commissioning')
            at=min(at,_fresh(rows[0]['observed_at'],self.clock()))
            bindings.append(CommissionedUpfBinding(configured.logical_target,configured.native_upf_id,configured.node_ip,rows[0]['upf_epoch']))
        sessions=tuple(session_type.from_native_row(row,smf_epoch=value['smf_boot_epoch'],upf_bindings=bindings) for row in value['sessions'])
        for row in value['sessions']:
            at=min(at,_fresh(row['observed_at'],self.clock()))
        return value,sessions,tuple(bindings),at

    def verify_running_device(self,pod,device):
        from backend.onprem.core.errors import TeardownBlocked
        name=pod['metadata']['name']
        script="readlink /proc/1/exe; awk '{print $22}' /proc/1/stat; cat /proc/sys/kernel/random/boot_id; /ueransim/nr-cli --dump"
        result=self.driver.runner(['kubectl','--context',self.driver.context,'--namespace',self.driver.namespace,
            'exec',name,'-c','ue','--','sh','-ec',script],text=True,capture_output=True,timeout=5,check=False)
        values=result.stdout.strip().splitlines()
        if (result.returncode or len(values)!=4 or values[0]!='/ueransim/nr-ue' or not values[1].isdigit()
                or values[2]+':'+values[1]!=device['processEpoch'] or values[3]!=device['supi']):
            raise TeardownBlocked('Current UE process incarnation or native SUPI differs from the round')
        after=self.driver.read_pod(name)
        statuses=[c for c in after.get('status',{}).get('containerStatuses',()) if c.get('name')=='ue']
        if (after.get('metadata',{}).get('uid')!=device['podUid'] or len(statuses)!=1
                or statuses[0].get('containerID')!=device['containerId'] or not statuses[0].get('state',{}).get('running')):
            raise TeardownBlocked('Owned UE changed during baseline process observation')

    def kernels(self,bindings,topology=None):
        from backend.onprem.domain.evidence.teardown import KernelView
        from backend.onprem.domain.evidence.teardown import _fresh
        views=[]
        for binding in bindings:
            # Reuse the commissioned collector validation and native gtp5g source.
            if topology is None:row=self.collector._upf(binding.logical_target)
            else:
                from backend.onprem.runtime.resources.clients import KubectlResourceClient
                target=topology.current_target(binding.logical_target)
                row=topology.scope.kernel(target,KubectlResourceClient(context=self.driver.context,
                    namespace=self.driver.namespace,runner=self.driver.runner,timeout=5),
                    cleanup=not topology.rows[target].native_registered)
            at=_fresh(row['observedAt'],self.clock())
            views.append(KernelView(binding.logical_target,row['epoch'],at,len(row['sessions']),len(row['residuals']),
                available=row['available'],source=row['source'],errors=tuple(row['errors']),
                native_upf_id=binding.native_upf_id,node_ip=binding.node_ip))
        return tuple(views)
