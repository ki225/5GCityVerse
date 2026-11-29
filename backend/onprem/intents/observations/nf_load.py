"""Measure NF resource use and qualify its telemetry."""
from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.runtime.sources.upf_url import upf_state_path
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, NO_SKEW_WINDOW, is_fresh
import math
import time
import json
import re
from contextvars import copy_context
from backend.onprem.domain.evidence.observations import Metric
from backend.onprem.core.errors import ActuationBlocked
from concurrent.futures import ThreadPoolExecutor
from copy import copy
from threading import RLock
from backend.onprem.intents.observations.native_collection import (
    ActuationObservationUnavailable,
    _call,
    _collection_deadline,
    _name,
    _remaining_timeout,
    _run,
    collection_deadline,
)


class NativeUpfKernelEpochReader:
    """Bind fixed evidence Service -> exactly one Pod UID -> native netns/epoch."""
    def __init__(self,client,targets,*,clock=time.time,maximum_age_seconds=EVIDENCE_MAX_AGE_SECONDS):
        self.client,self.targets,self.clock=client,dict(targets),clock
        self.maximum_age=maximum_age_seconds

    def __call__(self,target,pod):
        return self.read_epoch(target,pod,self.service_binding(target))

    def service_binding(self,target):
        service=_name(self.targets[target]['evidence_service'])
        def read(kind,stage):
            return _call(self.client,self.clock,stage,'get',kind,service,'-o','json')
        if len(self.targets)==1:
            with ThreadPoolExecutor(max_workers=2) as pool:
                endpoints=pool.submit(copy_context().run,read,'endpoints','kernel_endpoints')
                return read('service','kernel_service'),endpoints.result()
        return read('service','kernel_service'),read('endpoints','kernel_endpoints')

    def read_epoch(self,target,pod,binding):
        spec=self.targets[target];service=_name(spec['evidence_service'])
        actual,endpoints=binding
        selector=actual.get('spec',{}).get('selector',{})
        if (actual.get('metadata',{}).get('namespace')!=self.client.namespace or not selector
            or not all(pod['metadata'].get('labels',{}).get(k)==v for k,v in selector.items())
            or not any(p.get('port')==9081 for p in actual['spec'].get('ports',()))):
            raise ActuationObservationUnavailable('service_identity_mismatch','kernel_service')
        addresses=[]
        for subset in endpoints.get('subsets',()):
            if subset.get('notReadyAddresses'):
                raise ActuationObservationUnavailable('endpoint_not_ready','kernel_endpoints')
            addresses.extend(subset.get('addresses',()))
        if (len(addresses)!=1 or addresses[0].get('targetRef',{}).get('uid')!=pod['metadata']['uid']
            or addresses[0].get('ip')!=pod.get('status',{}).get('podIP')):
            raise ActuationObservationUnavailable('endpoint_identity_mismatch','kernel_endpoints')
        # kubectl's request-timeout adds a query that the fixed legacy evidence
        # handler does not accept. The process timeout still bounds this IO.
        path=upf_state_path(self.client.namespace, service, service=True)
        result=_run(self.client,self.clock,'kernel_state',['kubectl','--context',self.client.context,'--namespace',self.client.namespace,
            'get','--raw',path],capture_output=True,text=True,check=False)
        if result.returncode or len(result.stdout.encode())>8*1024*1024:
            raise ActuationObservationUnavailable('transport_or_response_limit','kernel_state')
        try:dump=json.loads(result.stdout)
        except ValueError:raise ActuationObservationUnavailable('response_invalid','kernel_state') from None
        try:
            at=iso_datetime(dump['observedAt'])
            if at.tzinfo is None:raise ValueError()
            at=at.timestamp()
        except (KeyError,ValueError,TypeError):
            raise ActuationObservationUnavailable('source_clock_invalid','kernel_state') from None
        if not 0<=self.clock()-at<=self.maximum_age:
            raise ActuationObservationUnavailable('source_clock_stale_or_invalid','kernel_state')
        if (dump.get('source')!='gtp5g-netlink' or dump.get('schemaVersion')!='cityverse.upf/v1'
            or dump.get('available') is not True or dump.get('upf')!=spec['native_upf_name']
            or not dump.get('epoch') or not re.fullmatch(r'net:\[[0-9]+\]',dump.get('netns',''))
            or not 0<=self.clock()-at<=self.maximum_age):
            raise ActuationObservationUnavailable('kernel_identity_invalid','kernel_state')
        return {'source':'gtp5g-netlink','pod_uid':pod['metadata']['uid'],'upf_epoch':dump['epoch'],
            'netns':dump['netns'],'observed_at':at,'evidence_service_uid':actual['metadata']['uid']}


class NativeNfLoadReader:
    """Two actual counter samples, fenced by Pod/container/config/kernel/interface.

    RX counts include native netdev framing and encapsulation as Linux reports
    them, plus unrelated traffic. They exclude eth0 and do not count TX again.
    Capacity calibration must use this same metric/source/interface definition.
    """
    metric_name='nf_ingress_wire_bps'
    source='native-upf-interface-rx'

    def __init__(self,client,targets,*,epoch_reader=None,clock=time.time,
                 minimum_window_seconds=.1,maximum_window_seconds=30,maximum_sample_seconds=10,
                 maximum_parallel_targets=4):
        self.client,self.targets,self.clock=client,dict(targets),clock
        self.minimum_window,self.maximum_window=minimum_window_seconds,maximum_window_seconds
        self.maximum_sample=maximum_sample_seconds
        if type(maximum_parallel_targets) is not int or not 1<=maximum_parallel_targets<=4:
            raise ActuationBlocked('Native read concurrency must be bounded to 1..4 targets')
        self.parallel_targets=maximum_parallel_targets
        self.previous={};self.lock=RLock()
        if not self.targets or len(self.targets)>64 or not 0<self.minimum_window<self.maximum_window:
            raise ActuationBlocked('Bounded native load scope required')
        physical_targets=[(spec.get('pod') or spec.get('evidence_service'),spec['container']) for spec in self.targets.values()]
        if len(set(physical_targets))!=len(physical_targets):
            raise ActuationBlocked('A native NF cannot be counted under multiple load targets')
        for target,spec in self.targets.items():
            _name(target);_name(spec.get('pod') or spec.get('evidence_service'));_name(spec['container'])
            if not spec.get('pod') and not spec.get('evidence_service_uid'):
                raise ActuationBlocked('Commissioned evidence service UID required for Pod resolution')
            interfaces=(spec['n3_interface'],spec['n6_interface'])
            if (len(set(interfaces))!=2 or any(not re.fullmatch(r'[a-zA-Z0-9_.-]{1,15}',i) or i in {'eth0','lo'} for i in interfaces)
                or not spec.get('n3_network') or not spec.get('n6_network')):
                raise ActuationBlocked('Commissioned distinct N3/N6 data interfaces required')
        self.epoch_reader=epoch_reader or NativeUpfKernelEpochReader(client,self.targets,clock=clock)

    def resolved_target(self,target,*,binding=None):
        spec=self.targets[target]
        if spec.get('pod'):
            return spec
        service=spec['evidence_service']
        actual=(binding[0] if binding else
                _call(self.client,self.clock,'kernel_service','get','service',service,'-o','json'))
        if (actual.get('metadata',{}).get('uid')!=spec['evidence_service_uid']
                or actual['metadata'].get('namespace')!=self.client.namespace or actual['metadata'].get('deletionTimestamp')):
            raise ActuationObservationUnavailable('service_identity_mismatch','kernel_service')
        endpoints=(binding[1] if binding else
                   _call(self.client,self.clock,'kernel_endpoints','get','endpoints',service,'-o','json'))
        subsets=endpoints.get('subsets',[])
        refs=[a.get('targetRef',{}) for s in subsets for a in s.get('addresses',())]
        if (len(refs)!=1 or any(s.get('notReadyAddresses') for s in subsets)
                or refs[0].get('namespace')!=self.client.namespace or refs[0].get('kind')!='Pod'
                or not refs[0].get('uid')):
            raise ActuationObservationUnavailable('endpoint_identity_mismatch','kernel_endpoints')
        return dict(spec,pod=_name(refs[0].get('name')),pod_uid=refs[0]['uid'])

    def _pod(self,spec):
        pod=_call(self.client,self.clock,'pod_identity','get','pod',spec['pod'],'-o','json')
        meta=pod.get('metadata',{})
        states=[s for s in pod.get('status',{}).get('containerStatuses',()) if s.get('name')==spec['container']]
        containers=[s for s in pod.get('spec',{}).get('containers',()) if s.get('name')==spec['container']]
        if (meta.get('name')!=spec['pod'] or meta.get('namespace')!=self.client.namespace or not meta.get('uid') or not meta.get('resourceVersion') or meta.get('deletionTimestamp')
            or spec.get('pod_uid',meta['uid'])!=meta['uid']
            or len(states)!=1 or len(containers)!=1 or states[0].get('ready') is not True
            or 'running' not in states[0].get('state',{}) or not states[0].get('containerID')
            or type(states[0].get('restartCount')) is not int or states[0]['restartCount']<0):
            raise ActuationObservationUnavailable('container_identity_invalid','pod_identity')
        networks=json.loads(meta.get('annotations',{}).get('k8s.v1.cni.cncf.io/network-status','[]'))
        for role in ('n3','n6'):
            matches=[n for n in networks if n.get('interface')==spec[role+'_interface'] and n.get('name')==spec[role+'_network']]
            if len(matches)!=1 or not matches[0].get('ips'):
                raise ActuationObservationUnavailable('interface_role_mismatch','pod_identity')
        identity={'pod_uid':meta['uid'],'resource_version':meta['resourceVersion'],'container_id':states[0]['containerID'],
            'restart_count':states[0]['restartCount'],'resources':containers[0].get('resources',{}),
            'image':containers[0].get('image'),'image_id':states[0].get('imageID')}
        return pod,identity

    def _exec(self,spec,*args):
        command=['kubectl','--context',self.client.context,'--namespace',self.client.namespace,
            f'--request-timeout={self.client.timeout}s','exec',spec['pod'],'-c',spec['container'],'--',*args]
        result=_run(self.client,self.clock,'counter_exec',command,capture_output=True,text=True,check=False)
        if result.returncode or len(result.stdout.encode())>4096:
            raise ActuationObservationUnavailable('transport_or_response_limit','counter_exec')
        return result.stdout.strip()

    def sample(self,target):
        started=self.clock()
        binding=(self.epoch_reader.service_binding(target)
                 if type(self.epoch_reader) is NativeUpfKernelEpochReader and not self.targets[target].get('pod')
                 else None)
        spec=self.resolved_target(target,binding=binding) if binding else self.resolved_target(target)
        pod,identity=self._pod(spec)
        epoch=(self.epoch_reader.read_epoch(target,pod,binding) if binding else self.epoch_reader(target,pod))
        netns=self._exec(spec,'readlink','/proc/self/ns/net')
        paths=[]
        for role in ('n3','n6'):
            base='/sys/class/net/'+spec[role+'_interface']
            paths.extend((base+'/ifindex',base+'/address',base+'/statistics/rx_bytes'))
        # Both timestamps originate inside the counter namespace. Host receipt
        # time must never freshen a delayed counter response.
        script='date -u +%s.%N && cat "$@" && date -u +%s.%N'
        raw=self._exec(spec,'sh','-c',script,'native-counter',*paths)
        values=raw.splitlines()
        if len(values)!=8:raise ActuationObservationUnavailable('counter_fields_missing','counter_parse')
        try:read_started,observed=float(values[0]),float(values[-1])
        except ValueError:raise ActuationObservationUnavailable('source_clock_invalid','counter_parse') from None
        if (not all(math.isfinite(v) for v in (read_started,observed))
            or not 0<=observed-read_started<=self.maximum_sample
            or not is_fresh(observed, self.clock(), NO_SKEW_WINDOW)):
            raise ActuationObservationUnavailable('source_clock_stale_or_invalid','counter_parse')
        values=values[1:-1]
        interfaces={}
        for offset,role in ((0,'n3'),(3,'n6')):
            index,mac,counter=values[offset:offset+3]
            if not index.isascii() or not index.isdecimal() or not counter.isascii() or not counter.isdecimal():
                raise ActuationBlocked('Native interface counter is invalid')
            if not 0<int(index)<2**31 or not 0<=int(counter)<2**64 or not re.fullmatch(r'(?:[0-9a-fA-F]{2}:){5}[0-9a-fA-F]{2}',mac):
                raise ActuationBlocked('Native interface identity is invalid')
            interfaces[role]={'name':spec[role+'_interface'],'ifindex':int(index),'mac':mac.lower(),'rx_bytes':int(counter)}
        after,current=self._pod(spec);last_epoch=self.epoch_reader(target,after)
        for proof in (epoch,last_epoch):
            at=proof.get('observed_at')
            if (proof.get('source')!='gtp5g-netlink' or proof.get('pod_uid')!=identity['pod_uid']
                or proof.get('netns')!=netns or not proof.get('upf_epoch') or not proof.get('evidence_service_uid')
                or spec.get('evidence_service_uid',proof['evidence_service_uid'])!=proof['evidence_service_uid']
                or type(at) not in (int,float) or not math.isfinite(at) or not is_fresh(at, self.clock(), NO_SKEW_WINDOW)):
                raise ActuationObservationUnavailable('kernel_counter_binding_mismatch','sample_fence')
        if identity!=current:
            raise ActuationObservationUnavailable('container_generation_changed','sample_fence')
        if any(epoch[k]!=last_epoch[k] for k in ('upf_epoch','netns','evidence_service_uid')):
            raise ActuationObservationUnavailable('kernel_generation_changed','sample_fence')
        if not 0<=self.clock()-started<=self.maximum_sample:
            raise ActuationObservationUnavailable('sample_duration_invalid','sample_fence')
        if not is_fresh(observed, self.clock(), NO_SKEW_WINDOW):
            raise ActuationObservationUnavailable('source_clock_stale_or_invalid','sample_fence')
        return {'target_id':target,**identity,'upf_epoch':epoch['upf_epoch'],'netns':netns,
            'evidence_service_uid':epoch['evidence_service_uid'],'interfaces':interfaces,'observed_at':observed,
            'collector_received_at':self.clock(),'source_clock':'native-container-unix-seconds',
            'read_started_at':read_started,'sampling_started_at':started,'sampling_finished_at':self.clock(),
            'source':self.source,'definition':'sum Linux N3+N6 rx_bytes deltas; all netdev traffic; not service payload'}

    def calibration_holdout(self, target):
        """Read one independent pair on the cadence used by the managed wire trials."""
        from backend.onprem.domain.capacity.path_calibration import MANAGED_WIRE_TRIAL_PAUSE
        if target not in self.targets:
            raise ActuationBlocked('Uncommissioned calibration target')
        # Keep regular background observations and their predecessor untouched.
        # Both reads still use collect's native epoch, reset, window and time limits.
        pair = copy(self)
        pair.targets = {target:self.targets[target]}
        pair.previous, pair.lock = {}, RLock()
        opened = pair.collect()['observations']
        if len(opened) != 1 or opened[0].get('status') != 'awaiting_second_sample':
            raise ActuationObservationUnavailable('native_evidence_inconsistent','counter_pair')
        deadline = _collection_deadline.get()
        if deadline is not None and self.clock()+MANAGED_WIRE_TRIAL_PAUSE >= deadline:
            raise ActuationObservationUnavailable('deadline_exhausted','counter_pair')
        time.sleep(MANAGED_WIRE_TRIAL_PAUSE)
        closed = pair.collect()['observations']
        if (len(closed) != 1 or closed[0].get('status') != 'measured'
                or closed[0]['window_started_at'] != opened[0]['observed_at']):
            raise ActuationObservationUnavailable('native_evidence_inconsistent','counter_pair')
        return {target:closed[0]}

    def collect(self, *, initialize_pair=False):
        with self.lock:
            outer_deadline=_collection_deadline.get()
            deadline=min(self.clock()+15,outer_deadline if outer_deadline is not None else float('inf'))
            metrics=[];measurements=[];observations=[];missing=[];diagnostics=[]
            def read(target):
                try:
                    # ThreadPoolExecutor does not copy ContextVars. Explicitly
                    # install the original absolute deadline in every worker.
                    with collection_deadline(deadline):
                        _remaining_timeout(self.client,self.clock,'sample_start')
                        return self.sample(target)
                except Exception as error:
                    return error
            def batch(targets):
                if len(targets)>1 and self.parallel_targets>1:
                    # Independent NFs retain their own real read windows and fences.
                    with ThreadPoolExecutor(max_workers=min(self.parallel_targets,len(targets)),
                                             thread_name_prefix='native-nf-read') as pool:
                        return dict(zip(targets,pool.map(read,targets)))
                return {target:read(target) for target in targets}
            def state(row):
                fields={k:v for k,v in row.items() if k in ('pod_uid','resource_version','container_id','restart_count','resources','image','image_id','upf_epoch','netns','evidence_service_uid')}
                fields['interfaces']={role:{k:v for k,v in value.items() if k!='rx_bytes'} for role,value in row['interfaces'].items()}
                return fields
            samples=batch(tuple(self.targets))
            # A slow model can leave the last real counter outside the permitted
            # pair window. Acquire one new pair, never widen that window or reuse
            # its old rate. Reset/identity failures do not qualify for this read.
            stale=[]
            for target,current in samples.items():
                before=self.previous.get(target)
                if initialize_pair and before is None and not isinstance(current,Exception):
                    stale.append(target)
                elif (not isinstance(current,Exception) and before is not None
                        and state(before)==state(current)
                        and current['observed_at']-before['observed_at']>self.maximum_window
                        and all(current['interfaces'][role]['rx_bytes']>=before['interfaces'][role]['rx_bytes'] for role in ('n3','n6'))):
                    stale.append(target)
            renewed=batch(tuple(stale)) if stale and self.clock()<deadline else {}
            for target in self.targets:
                try:
                    current=samples[target]
                    if isinstance(current,Exception):
                        raise current
                    if self.clock()>=deadline:
                        raise ActuationObservationUnavailable('deadline_exhausted','sample_finish')
                    # A verified native source fixes the measurement identity;
                    # counter-pair availability governs values, not this binding.
                    resource=target+':nf-ingress-wire'
                    measurements.append((target,(resource,)))
                    before=self.previous.get(target)
                    if target in renewed:
                        before,current=current,renewed[target]
                        if isinstance(current,Exception):raise current
                        if self.clock()>=deadline:
                            raise ActuationObservationUnavailable('deadline_exhausted','counter_pair')
                    self.previous[target]=current
                    if before is None or state(before)!=state(current):
                        diagnostics.append(dict(target_id=target,code='awaiting_second_sample' if before is None else 'generation_changed',stage='counter_pair'))
                        current['status']='awaiting_second_sample';observations.append(current);missing.append(target+':native_nf_load:awaiting_second_sample');continue
                    window=current['observed_at']-before['observed_at']
                    deltas={role:current['interfaces'][role]['rx_bytes']-before['interfaces'][role]['rx_bytes'] for role in ('n3','n6')}
                    if not self.minimum_window<=window<=self.maximum_window or any(d<0 for d in deltas.values()):
                        diagnostics.append(dict(target_id=target,code='counter_reset' if any(d<0 for d in deltas.values()) else 'counter_window_invalid',stage='counter_pair'))
                        current['status']='counter_reset_or_window_invalid';observations.append(current);missing.append(target+':native_nf_load:counter_reset_or_window_invalid');continue
                    value=sum(deltas.values())*8/window
                    if not math.isfinite(value):raise ActuationBlocked('Native counter rate is invalid')
                    metrics.append(Metric(self.metric_name,value,'bps',self.source,current['observed_at'],window,resource,'valid',scope='resource'))
                    current.update(status='measured',window_started_at=before['observed_at'],window_seconds=window,
                        rx_byte_deltas=deltas,ingress_wire_bps=value,read_uncertainty_seconds=(current['observed_at']-current['read_started_at'])+(before['observed_at']-before['read_started_at']))
                    observations.append(current)
                except Exception as error:
                    diagnostics.append(dict(target_id=target,
                        code=error.code if isinstance(error,ActuationObservationUnavailable) else 'native_evidence_inconsistent' if isinstance(error,ActuationBlocked) else 'transport_or_invalid_response',
                        stage=error.stage if isinstance(error,ActuationObservationUnavailable) else 'native_sample'))
                    self.previous.pop(target,None);missing.append(target+':native_nf_load:unavailable')
            return {'metrics':tuple(metrics),'target_measurement_ids':tuple(measurements),'observations':observations,'missing':tuple(missing),'diagnostics':tuple(diagnostics)}

from backend.onprem.domain.capacity.path_calibration import _require
from backend.onprem.domain.capacity.path_calibration import _validate_resource_sample

class NativeNfResourceReader:
    """Read fixed cgroup-v1/v2 paths inside the already pinned NF container."""
    def __init__(self, nf_load_reader, *, clock=time.time):
        self.reader, self.clock = nf_load_reader, clock

    def sample(self,target):
        spec=self.reader.targets[target]
        _,before=self.reader._pod(spec)
        started=self.clock()
        # Constant command: no target, path, traffic or shell expression from HTTP.
        script=('if test -f /sys/fs/cgroup/cpu.max; then '
            'for f in cpu.max cpu.stat cpu.weight memory.current memory.max memory.events; do echo __$f; cat /sys/fs/cgroup/$f || exit 1; done; '
            'else for f in cpu/cpu.cfs_quota_us cpu/cpu.cfs_period_us cpu/cpu.shares cpu/cpu.stat cpuacct/cpuacct.usage memory/memory.limit_in_bytes memory/memory.usage_in_bytes memory/memory.failcnt memory/memory.oom_control; '
            'do echo __$f; cat /sys/fs/cgroup/$f || exit 1; done; fi')
        raw=self.reader._exec(spec,'sh','-c',script)
        _,after=self.reader._pod(spec)
        _require(before==after,'container_changed_during_cgroup_read')
        sections={}
        for line in raw.splitlines():
            if line.startswith('__'):
                key=line[2:]; _require(key not in sections,'duplicate_cgroup_section'); sections[key]=[]
            else:
                _require(bool(sections),'invalid_cgroup_response'); sections[key].append(line)
        def scalar(key):
            _require(len(sections[key])==1,'invalid_cgroup_scalar'); return sections[key][0]
        def counters(key):
            result={}
            for line in sections[key]:
                parts=line.split(); _require(len(parts)==2 and parts[0] not in result and parts[1].isdigit(),'invalid_cgroup_counter')
                result[parts[0]]=int(parts[1])
            return result
        v2='cpu.max' in sections
        expected=({'cpu.max','cpu.stat','cpu.weight','memory.current','memory.max','memory.events'} if v2 else
            {'cpu/cpu.cfs_quota_us','cpu/cpu.cfs_period_us','cpu/cpu.shares','cpu/cpu.stat','cpuacct/cpuacct.usage',
             'memory/memory.limit_in_bytes','memory/memory.usage_in_bytes','memory/memory.failcnt','memory/memory.oom_control'})
        _require(set(sections)==expected,'complete_cgroup_sections_required')
        quota=scalar('cpu.max').split() if v2 else [scalar('cpu/cpu.cfs_quota_us'),scalar('cpu/cpu.cfs_period_us')]
        _require(len(quota)==2 and all(x.isdigit() and int(x)>0 for x in quota),'finite_cpu_quota_required')
        memory=scalar('memory.max' if v2 else 'memory/memory.limit_in_bytes'); current=scalar('memory.current' if v2 else 'memory/memory.usage_in_bytes')
        _require(memory.isdigit() and current.isdigit(),'finite_memory_limit_required')
        scheduling=scalar('cpu.weight' if v2 else 'cpu/cpu.shares')
        _require(scheduling.isdigit(),'native_cpu_scheduling_required')
        if v2:
            cpu=counters('cpu.stat');events=counters('memory.events')
        else:
            cpu=counters('cpu/cpu.stat');usage=scalar('cpuacct/cpuacct.usage');failcnt=scalar('memory/memory.failcnt')
            _require(usage.isdigit() and failcnt.isdigit(),'invalid_cgroup_counter')
            cpu['usage_usec']=int(usage)/1000
            cpu['throttled_usec']=cpu.pop('throttled_time')/1000
            oom=counters('memory/memory.oom_control')
            _require('oom_kill' in oom and oom.get('under_oom')==0,'native_oom_counter_required')
            events=dict(max=int(failcnt),oom=oom['oom_kill'],oom_kill=oom['oom_kill'])
        result=dict(source='native-nf-cgroup-v2/v1' if v2 else 'native-nf-cgroup-v1/v1',target_id=target,identity=before,
            started_at=started,observed_at=self.clock(),cpu_quota_usec=int(quota[0]),cpu_period_usec=int(quota[1]),
            cpu=cpu,memory_current=int(current),memory_limit=int(memory),memory_events=events,
            cpu_scheduling=dict(kind='weight' if v2 else 'shares',value=int(scheduling)))
        _validate_resource_sample(result)
        return result

from backend.onprem.core.time_codec import MAX_AGE_CEILING_SECONDS
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.capacity.pod_requests import parse_cpu_millis, parse_memory_bytes
from backend.onprem.domain.intents.action_contracts import ActionRequest
from backend.onprem.domain.intents.contracts import spaced_json_digest as _version
from backend.onprem.domain.evidence.measurements import _ambr_qer

class NativeResourceTelemetry:
    def __init__(self, providers, *, qos_targets=None, nf_targets=None,
                 path_capacity_reader=None, resource_metric_reader=None, clock=time.time,
                 maximum_age_seconds=EVIDENCE_MAX_AGE_SECONDS):
        self.providers = providers
        self.qos_targets, self.nf_targets = qos_targets or {}, nf_targets or {}
        self.path_capacity_reader = path_capacity_reader
        self.resource_metric_reader = resource_metric_reader
        self.clock = clock
        if type(maximum_age_seconds) not in (int, float) or not 0 < maximum_age_seconds <= MAX_AGE_CEILING_SECONDS:
            raise ContractError('native_resource_freshness_outside_bound')
        self.maximum_age = maximum_age_seconds
        self._cpu_previous = {}
        self._lock = RLock()
        self._nf_collectors = {}
        self._skip_nodes = False

    def collect(self, session_bindings, current_receiver_rows=(), *, nf_observations=None):
        with self._lock:
            return self._collect(session_bindings, current_receiver_rows,nf_observations=nf_observations)

    def _collect(self, session_bindings, current_receiver_rows, *, nf_observations=None):
        now = self.clock()
        sessions = tuple(session_bindings)
        by_key = {s.key.token: s for s in sessions}
        metrics, versions, resources, missing, target_identities = [], {}, {}, [], {}
        path_calibrations = {}

        def emit(name, value, unit, source, stamp, target, window=1, scope="resource"):
            if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                missing.append(f"{target}:{name}:invalid")
                return
            valid = "valid" if 0 <= self.clock() - stamp <= self.maximum_age else "stale"
            metrics.append(Metric(name, value, unit, source, stamp, window, target, valid, scope=scope))

        from backend.onprem.domain.intents.managed_actions import QOS_VERSION_UNAVAILABLE
        for target,selector in self.qos_targets.items():
            if any(all(getattr(session,field,None)==value for field,value in selector.items())
                    for session in by_key.values()):
                # Explicit modern namespace even when the native QER read fails.
                # This sentinel cannot authorize a plan or be mistaken for NF RV.
                versions['update_qos:'+target]=QOS_VERSION_UNAVAILABLE
        qos = self.providers.get("qos")
        if qos and by_key:
            try:
                request = ActionRequest("update_qos", "native-current-sessions", "telemetry",
                    "read-only", "read-only", session_keys=tuple(sorted(by_key)))
                inventory = qos.inspect(request)
                rows = inventory["sessions"]
                stamp = inventory["observed_at"]
                if set(rows) != set(by_key) or not 0 <= self.clock() - stamp <= self.maximum_age:
                    raise ValueError('Incomplete or stale native QER cohort')
                for key, row in rows.items():
                    rates = _ambr_qer(row["qers"])["mbrKbps"]
                    emit("qer_cap_bps", (rates["ul"] + rates["dl"]) * 1000,
                         "bps", "native-upf-qer", stamp, key, scope="per_session")
                    for direction in ("ul", "dl"):
                        emit(f"qer_{direction}_cap_bps", rates[direction] * 1000,
                             "bps", "native-upf-qer", stamp, key, scope="per_session")
                for target, selector in self.qos_targets.items():
                    selected = tuple(sorted(key for key, session in by_key.items()
                        if all(getattr(session, field, None) == value for field, value in selector.items())))
                    if selected:
                        versions[target] = _version({key: rows[key] for key in selected})
                        versions['update_qos:'+target] = versions[target]
                for key in rows:
                    versions[key] = _version({key: rows[key]})
            except Exception:
                missing.append("native-qer-inventory:unavailable")
        elif by_key:
            missing.append("native-qer-inventory:not_configured")

        # Offered load is emitted only for explicitly accepted, current, exact-session rows.
        for row in current_receiver_rows:
            key = row.get("session_key")
            stamp = row.get("observed_at")
            if (key not in by_key or row.get("accepted") is not True
                    or row.get("source") != "native-accepted-traffic-window"
                    or type(stamp) not in (int, float) or not 0 <= now - stamp <= self.maximum_age):
                continue
            for name in ("offered_bps", "received_bps"):
                if name in row:
                    emit(name, row[name], "bps", row["source"], stamp, key,
                         row.get("window_seconds", 1), "per_session")

        if self.path_capacity_reader:
            from backend.onprem.runtime.resources.path_capacity import NativeCalibratedPathCapacityReader
            batch_reader = getattr(self.path_capacity_reader, 'current_capacities', None)
            batch_capacities = None
            if callable(batch_reader):
                try:
                    options=({'nf_observations':nf_observations} if nf_observations is not None
                        and isinstance(self.path_capacity_reader,NativeCalibratedPathCapacityReader) else {})
                    batch_capacities = batch_reader(sessions,**options)
                except Exception:
                    batch_capacities = {}
            for session in sessions:
                try:
                    proof = (batch_capacities[session.key.token] if batch_capacities is not None
                             else self.path_capacity_reader(session))
                    stamp = proof.get("observed_at")
                    if (proof.get("source") != "commissioned-path-capacity"
                            or proof.get("session_key") != session.key.token
                            or proof.get("path_revision") != session.path_revision
                            or proof.get("verified") is not True
                            or type(stamp) not in (int, float) or not 0 <= self.clock() - stamp <= self.maximum_age):
                        raise ValueError("Unbound path capacity")
                    if isinstance(self.path_capacity_reader, NativeCalibratedPathCapacityReader):
                        path_calibrations[session.key.token] = {
                            k: proof[k] for k in ('path_revision', 'calibration_profile_id',
                                'calibration_evidence_sha256', 'calibration_valid_until')}
                    if "capacity_bps" in proof:
                        emit("path_capacity_bps", proof["capacity_bps"], "bps", proof["source"],
                             stamp, session.key.token, scope="per_session")
                    for direction in ("ul", "dl"):
                        if direction + "_capacity_bps" in proof:
                            emit(f"path_{direction}_capacity_bps", proof[direction + "_capacity_bps"],
                                 "bps", proof["source"], stamp, session.key.token, scope="per_session")
                except Exception:
                    missing.append(f"{session.key.token}:path_capacity_bps:unavailable")
        elif sessions:
            missing.append("path_capacity_bps:not_configured")

        kubernetes = self.providers.get("kubernetes")
        collected_nodes = set()
        if kubernetes:
            nodes = set()
            current_cpu = {}
            parallel = len(self.nf_targets) > 1
            if parallel:
                def read_nf(item):
                    target, specification = item
                    child = self._nf_collectors.get(target)
                    if child is None:
                        child = NativeResourceTelemetry({'kubernetes': kubernetes},
                            nf_targets={target: specification}, clock=self.clock,
                            maximum_age_seconds=self.maximum_age)
                        child._skip_nodes = True
                        self._nf_collectors[target] = child
                    return child.collect(())
                with ThreadPoolExecutor(max_workers=min(4, len(self.nf_targets)),
                                        thread_name_prefix='native-resource-read') as pool:
                    parts = list(pool.map(read_nf, self.nf_targets.items()))
                for part in parts:
                    metrics.extend(part['metrics'])
                    versions.update(part['target_versions'])
                    target_identities.update(part['target_identities'])
                    missing.extend(part['missing'])
                    nodes.update(part['_nodes'])
            for nf_id, specification in (() if parallel else self.nf_targets.items()):
                pod = specification.get("pod") if isinstance(specification, dict) else specification
                selected_container = specification.get("container") if isinstance(specification, dict) else None
                try:
                    pod_started = self.clock()
                    req = ActionRequest("resize_nf", pod, "telemetry", "read-only", "read-only")
                    native = kubernetes.inspect(req)
                    versions[pod] = str(native["version"])
                    versions[nf_id] = str(native["version"])
                    target_identities[nf_id] = target_identities[pod] = dict(
                        logicalNfId=nf_id,pod=pod,podUid=native['uid'],container=selected_container,
                        resourceVersion=str(native['version']))
                    if native.get("node"):
                        nodes.add(native["node"])
                    statuses = native.get("status", {}).get("containerStatuses", [])
                    if (len([row for row in native['containers'] if row.get('name')==selected_container])!=1
                            or len([row for row in statuses if row.get('name')==selected_container
                                and row.get('containerID')])!=1):
                        target_identities[nf_id]['container']=None
                    from backend.onprem.domain.intents.infrastructure import digest as fact_digest
                    if statuses and all(row.get('containerID') for row in statuses):
                        epoch = fact_digest(sorted((row.get('name'), row.get('containerID'), row.get('restartCount'))
                            for row in statuses))
                        target_identities[nf_id]['incarnation'] = fact_digest(dict(podUid=native['uid'], containerEpoch=epoch))
                    selected_statuses = [s for s in statuses
                        if selected_container is None or s.get("name") == selected_container]
                    if selected_statuses:
                        ready = all(s.get("ready") is True for s in selected_statuses)
                        restarts = sum(s.get("restartCount", 0) for s in selected_statuses)
                        for target in set((nf_id, pod)):
                            emit("nf_ready", int(ready), "ratio", "kubernetes-pod-status", pod_started, target)
                            emit("nf_restarts", restarts, "count", "kubernetes-pod-status", pod_started, target)
                    # A city batch is not proof of every user of a shared NF.
                    # Only a complete native-cohort collector may emit NF total load.
                    for container in native["containers"]:
                        for category in ("requests", "limits"):
                            values = container.get("resources", {}).get(category, {})
                            target = f"{nf_id}/{container['name']}"
                            if "cpu" in values:
                                emit(f"cpu_{category}", parse_cpu_millis(values["cpu"]) / 1000,
                                     "cores", "kubernetes-pod-spec", pod_started, target)
                            if "memory" in values:
                                emit(f"memory_{category}", parse_memory_bytes(values["memory"]),
                                     "bytes", "kubernetes-pod-spec", pod_started, target)
                        try:
                            if (selected_container and container["name"] != selected_container):
                                continue
                            if not selected_container and len(native["containers"]) != 1:
                                raise ValueError("NF container selection is ambiguous")
                            if kubernetes.memory_reader is not None:
                                try:
                                    memory = kubernetes.memory_reader(pod, container["name"])
                                    if (memory.get("fresh") is not True or memory.get("uid") != native["uid"]
                                            or memory.get("source") != "native-container-cgroup"
                                            or type(memory.get("observed_at")) not in (int, float)
                                            or memory.get('container') != container['name']
                                            or not 0 <= self.clock() - memory["observed_at"] <= self.maximum_age):
                                        raise ValueError("Unbound memory sample")
                                    for target in set((nf_id, pod)):
                                        emit("memory_working_set_bytes", memory["working_set_bytes"], "bytes",
                                             memory["source"], memory["observed_at"], target)
                                except Exception:
                                    missing.append(f"{nf_id}:memory_working_set_bytes:unavailable")
                            else:
                                missing.append(f"{nf_id}:memory_working_set_bytes:not_configured")
                            counter = kubernetes.client.cpu_stat(pod, container["name"])
                            counter_at = self.clock()
                            statuses = native.get("status", {}).get("containerStatuses", [])
                            restart = next((s.get("restartCount", 0) for s in statuses
                                            if s["name"] == container["name"]), 0)
                            after = kubernetes.inspect(req)
                            after_restart = next((s.get("restartCount", 0) for s in after.get("status", {}).get("containerStatuses", [])
                                                  if s["name"] == container["name"]), 0)
                            if (after["uid"] != native["uid"] or restart != after_restart
                                    or after['version'] != native['version']
                                    or not 0 <= self.clock() - pod_started <= self.maximum_age):
                                raise ValueError("Pod identity changed during cgroup read")
                            container_id = next((s.get('containerID') for s in statuses
                                                 if s['name'] == container['name']), None)
                            identity = (pod, native["uid"], container["name"], restart, container_id)
                            old = self._cpu_previous.get(identity)
                            current_cpu[identity] = (counter_at, counter)
                            if old and counter_at > old[0]:
                                periods = counter["nr_periods"] - old[1]["nr_periods"]
                                throttled = counter["nr_throttled"] - old[1]["nr_throttled"]
                                if periods > 0 and 0 <= throttled <= periods:
                                    for target in set((nf_id, pod)):
                                        emit("cpu_throttled_percent", throttled * 100 / periods,
                                             "percent", "native-container-cgroup", counter_at, target, counter_at - old[0])
                                else:
                                    missing.append(f"{nf_id}:cpu_throttled_percent:counter_reset")
                                usage, previous_usage = counter.get('usage_usec'), old[1].get('usage_usec')
                                if (type(usage) is int and type(previous_usage) is int and usage >= previous_usage
                                        and periods >= 0 and throttled >= 0):
                                    for target in set((nf_id, pod)):
                                        emit('cpu_usage_cores', (usage - previous_usage) / 1_000_000 / (counter_at - old[0]),
                                             'cores', 'native-container-cgroup', counter_at, target, counter_at - old[0])
                                else:
                                    missing.append(f"{nf_id}:cpu_usage_cores:" + ('counter_reset' if usage is not None and previous_usage is not None else 'unsupported'))
                            else:
                                missing.append(f"{nf_id}:cpu_throttled_percent:needs_second_sample")
                                missing.append(f"{nf_id}:cpu_usage_cores:needs_second_sample")
                        except Exception:
                            missing.append(f"{nf_id}:cpu_throttled_percent:unavailable")
                    closing_nf = kubernetes.inspect(req)
                    if (closing_nf['uid'] != native['uid'] or closing_nf['version'] != native['version']
                            or sorted((s.get('name'),s.get('containerID'),s.get('restartCount')) for s in
                                closing_nf.get('status',{}).get('containerStatuses',[]))
                            != sorted((s.get('name'),s.get('containerID'),s.get('restartCount')) for s in statuses)
                            or not 0 <= self.clock() - pod_started <= self.maximum_age):
                        raise ValueError('NF changed during acquisition')
                except Exception:
                    metrics = [m for m in metrics if m.resource_id not in {nf_id, pod}
                               and not m.resource_id.startswith(nf_id + '/')]
                    versions.pop(nf_id, None)
                    versions.pop(pod, None)
                    target_identities.pop(nf_id, None)
                    target_identities.pop(pod, None)
                    missing.append(f"{nf_id}:native_nf:unavailable")
            self._cpu_previous = current_cpu
            collected_nodes = nodes
            for node in (() if self._skip_nodes else sorted(nodes)):
                try:
                    node_started = self.clock()
                    native = kubernetes.client.call("get", "node", node, "-o", "json")
                    pods = kubernetes.client.call("get", "pods", "--all-namespaces",
                        "--field-selector", "spec.nodeName=" + node, "-o", "json")
                    closing = kubernetes.client.call("get", "node", node, "-o", "json")
                    def identity(value):
                        return (value.get('metadata', {}).get('uid'), value.get('spec'), value.get('status'))
                    if (not native.get('metadata', {}).get('uid') or identity(native) != identity(closing)
                            or native.get('metadata', {}).get('deletionTimestamp')
                            or closing.get('metadata', {}).get('deletionTimestamp')
                            or not 0 <= self.clock() - node_started <= self.maximum_age):
                        raise ValueError('Node identity or capacity changed during acquisition')
                    total = native["status"]["allocatable"]
                    cpu = parse_cpu_millis(total["cpu"]) / 1000
                    memory = parse_memory_bytes(total["memory"])
                    for pod in pods.get("items", []):
                        if pod.get("status", {}).get("phase") in {"Failed", "Succeeded"}:
                            continue
                        spec = pod.get("spec", {})
                        for container in spec.get("containers", []) + spec.get("initContainers", []):
                            reserved = container.get("resources", {}).get("requests", {})
                            cpu -= parse_cpu_millis(reserved.get("cpu", "0")) / 1000
                            memory -= parse_memory_bytes(reserved.get("memory", "0"))
                        cpu -= parse_cpu_millis(spec.get("overhead", {}).get("cpu", "0")) / 1000
                        memory -= parse_memory_bytes(spec.get("overhead", {}).get("memory", "0"))
                    conditions = {c.get("type"): c.get("status") for c in native["status"].get("conditions", [])}
                    healthy = (conditions.get("Ready") == "True"
                               and native.get("spec", {}).get("unschedulable") is not True
                               and not any(t.get("effect") in {"NoSchedule", "NoExecute"}
                                           for t in native.get("spec", {}).get("taints", []))
                               and all(conditions.get(k) != "True" for k in ("MemoryPressure", "DiskPressure", "PIDPressure")))
                    if healthy:
                        resources[f"{node}:cpu_cores"] = max(0., cpu)
                        resources[f"{node}:memory_bytes"] = max(0., memory)
                        emit("node_free_cpu", max(0., cpu), "cores", "kubernetes-allocatable-minus-requests", node_started, node)
                        emit("node_free_memory", max(0., memory), "bytes", "kubernetes-allocatable-minus-requests", node_started, node)
                    else:
                        missing.append(f"{node}:node_capacity:not_ready")
                except Exception:
                    missing.append(f"{node}:node_capacity:unavailable")
        elif self.nf_targets:
            missing.extend(f'{target}:native_nf:not_configured' for target in self.nf_targets)

        if self.resource_metric_reader:
            try:
                for raw in self.resource_metric_reader(sessions):
                    # Unit-qualified samples must come from a trusted, current native collector.
                    if (raw.get("source") and raw.get("validity", "valid") == "valid"
                            and raw.get("name") in {"cpu_throttled_percent", "nf_pending_cpu",
                                "link_utilization_percent", "rtt", "rtt_target", "memory_working_set_bytes"}):
                        metric = Metric(**raw)
                        if metric.usable(self.clock(), self.maximum_age):
                            metrics.append(metric)
            except Exception:
                missing.append("native-resource-metrics:unavailable")

        # Multiple sources cannot silently compete for the same semantic metric.
        identities, unique = set(), []
        for metric in metrics:
            if not metric.usable(self.clock(), self.maximum_age):
                missing.append(f'{metric.resource_id}:{metric.name}:stale')
                continue
            identity = (metric.name, metric.resource_id, metric.statistic, metric.scope)
            if identity in identities:
                missing.append(f"{metric.resource_id}:{metric.name}:ambiguous")
                unique = [m for m in unique if (m.name, m.resource_id, m.statistic, m.scope) != identity]
            else:
                identities.add(identity)
                unique.append(metric)
        for key in tuple(resources):
            node, resource = key.rsplit(':', 1)
            name = 'node_free_cpu' if resource == 'cpu_cores' else 'node_free_memory'
            if not any(m.resource_id == node and m.name == name for m in unique):
                resources.pop(key)
        return {"metrics": tuple(unique), "available_resources": resources,
                "target_versions": versions, "missing": tuple(sorted(set(missing))),
                "target_identities": target_identities, "path_calibrations": path_calibrations,
                "_nodes": tuple(sorted(collected_nodes))}
