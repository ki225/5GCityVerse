"""upf execution responsibilities."""
from backend.onprem.core.time_codec import NO_SKEW_WINDOW, age_fresh, is_fresh
import ipaddress
import json
import uuid
from copy import deepcopy
from pathlib import Path
import re
from threading import Lock, Thread
import time
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.domain.capacity.pod_requests import parse_cpu_millis, parse_memory_bytes
from backend.onprem.domain.intents.contracts import spaced_json_digest as _hash
from backend.onprem.runtime.resources.clients import KubectlResourceClient
from backend.onprem.runtime.resources.upf_control import NativeSmfUpfClient
from backend.onprem.runtime.resources.upf_control import _fresh
from backend.onprem.domain.intents.action_contracts import _upf_name
from backend.onprem.runtime.resources.upf_registry import _UpfRegistryMixin
from backend.onprem.runtime.resources.upf_registry import _UpfRemovalMixin

OWNER = 'cityverse.io/upf-owner'


OPERATION = 'cityverse.io/upf-operation'


class UpfLifecycleController(
    _UpfRegistryMixin,
    _UpfRemovalMixin,
):
    """CAS journal plus real kubectl creation/deletion for fixed UPF Pod templates."""
    def __init__(self, client: 'KubectlResourceClient', journal, *, templates, smf=None,
                 readback=None, clock=time.time, removal_timeout=30, admission_coordinator=None,existing_targets=None,
                 initialize_journal=True):
        self.client, self.path, self.smf, self.readback, self.clock = client, Path(journal), smf, readback, clock
        self.templates = deepcopy(templates)
        self.existing_targets=deepcopy(existing_targets or {})
        self.admissions=admission_coordinator
        if self.admissions is None and isinstance(smf,NativeSmfUpfClient):
            from backend.onprem.runtime.policy.pending_admission import PendingAdmissionCoordinator
            self.admissions=PendingAdmissionCoordinator(smf.admission_api(),clock=clock)
        if not 0 < removal_timeout <= 120:
            raise ValueError('Bounded removal deadline required')
        self.removal_timeout,self._workers,self._workers_lock=removal_timeout,{},Lock()
        self._read_workers,self._read_cache,self._read_lock={},{},Lock()
        if not 1 <= len(self.templates)+len(self.existing_targets) <= 64:
            raise ValueError('Configure 1..64 fixed UPF templates or commissioned existing targets')
        self.by_target = {}
        object_names, prefixes, n3_n4_addresses = set(), [], set()
        for key, template in self.templates.items():
            _upf_name(key)
            target = _upf_name(template['pod']['metadata']['name'])
            if target in self.by_target or template['pod'].get('kind') != 'Pod':
                raise ValueError('Each template needs a distinct exact Pod')
            if not 1 <= len(template['node_ids']) <= 4:
                raise ValueError('Configure exact allowed nodes')
            for node in template['node_ids']:
                _upf_name(node)
            objects = [*template.get('configmaps', ()), template['pod']]
            for obj in objects:
                if obj['kind'] not in {'Pod','ConfigMap'} or obj.get('apiVersion') != 'v1':
                    raise ValueError('Only pinned v1 Pod and ConfigMap objects are supported')
                _upf_name(obj['metadata']['name'])
                identity = obj['kind'],obj['metadata']['name']
                if identity in object_names:
                    raise ValueError('Template object names must be globally unique')
                object_names.add(identity)
                if obj['metadata'].get('namespace', client.namespace) != client.namespace:
                    raise ValueError('Template namespace mismatch')
                if any(k in obj['metadata'] for k in ('uid','resourceVersion','generateName','ownerReferences')):
                    raise ValueError('Template must be an unowned new object')
            for container in (*template['pod']['spec']['containers'],*template['pod']['spec'].get('initContainers',())):
                if not re.search(r'@sha256:[0-9a-f]{64}$', container.get('image','')):
                    raise ValueError('UPF template images must be immutable digests')
            if target not in {'upf-embb','upf-urllc','upf-mmtc','upf-v2x'}:
                def commissioned_collector(container):
                    command=[*container.get('command',()),*container.get('args',())]
                    env={row.get('name'):row for row in container.get('env',())}
                    return (any(command[i:i+2]==['--upf',target] for i in range(len(command)-1))
                        and any(command[i:i+2]==['--commissioned-upf',target] for i in range(len(command)-1))
                        and env.get('POD_UID',{}).get('valueFrom',{}).get('fieldRef',{}).get('fieldPath')=='metadata.uid')
                if not any(commissioned_collector(c) for c in template['pod']['spec']['containers']):
                    raise ValueError('Dynamic UPF collector requires exact opt-in and Downward API Pod UID')
            networks = template['pod']['metadata'].get('annotations',{}).get('k8s.v1.cni.cncf.io/networks')
            parsed = json.loads(networks or '[]')
            if not parsed or not all(isinstance(n,dict) and n.get('name') and n.get('ips') for n in parsed):
                raise ValueError('Pin exact Multus attachments and IP addresses')
            for network in parsed:
                _upf_name(network['name'])
                for address in network['ips']:
                    ipaddress.ip_interface(address)
            interfaces = {n.get('interface'):str(ipaddress.ip_interface(n['ips'][0]).ip) for n in parsed}
            if set(interfaces) != {'n3','n4','n6'}:
                raise ValueError('Pin one N3/N4/N6 attachment per UPF')
            for interface in ('n3','n4'):
                if interfaces[interface] in n3_n4_addresses:
                    raise ValueError('UPF N3/N4 addresses must be unique')
                n3_n4_addresses.add(interfaces[interface])
            expected_prefixes = tuple(ipaddress.ip_network(p,strict=True) for p in template['ue_prefixes'])
            if (not expected_prefixes or any(a.overlaps(b) for a in expected_prefixes for b in prefixes)
                    or any(a.overlaps(b) for i,a in enumerate(expected_prefixes) for b in expected_prefixes[i+1:])):
                raise ValueError('UPF UE address prefixes must be distinct')
            prefixes.extend(expected_prefixes)
            native = self._upf_config(template.get('configmaps',()))
            if (str(native['pfcp']['addr']) != interfaces['n4']
                    or {str(r['addr']) for r in native['gtpu']['ifList'] if r.get('type')=='N3'} != {interfaces['n3']}
                    or {ipaddress.ip_network(r['cidr'],strict=True) for r in native['dnnList']} != set(expected_prefixes)):
                raise ValueError('Pinned native UPF config, attachments and UE prefixes differ')
            self.by_target[target] = (key, template)
        for target,pin in self.existing_targets.items():
            _upf_name(target)
            if target in self.by_target or set(pin)!={'pod_name','pod_uid','smf_target_id','native_upf_id','node_ip'}:
                raise ValueError('Exact distinct existing UPF pins required')
            _upf_name(pin['pod_name'])
            if not isinstance(pin['smf_target_id'],str) or not re.fullmatch('[A-Za-z0-9_.-]{1,128}',pin['smf_target_id']):
                raise ValueError('Pinned native SMF topology name required')
            for field in ('pod_uid','native_upf_id'):
                if str(uuid.UUID(pin[field]))!=pin[field]:
                    raise ValueError('Canonical existing UPF UUIDs required')
            ipaddress.IPv4Address(pin['node_ip'])
            self.by_target[target]=(None,None)
        from backend.onprem.storage.journals.native import UpfJournal
        self.journal=UpfJournal(self.path,self.by_target,initialize=initialize_journal)
    def recover_pending(self):
        """Read back unknown writes; advance only untouched owned removal steps."""
        for target in self.by_target:
            record=self._record(target)
            if record.get('busy') and record.get('deletion_phase'):
                self._start_removal_finalizer(target,record['busy'])
            elif record.get('busy') and record.get('removal_native_phase'):
                try:
                    self._continue_native_removal(target,record['busy'],record)
                except Exception:
                    self._mark_removal_recovery(target,record['busy'])
        queued=self.journal.recover_deployments()
        for identifier,target in queued:
            self._start_deploy_worker(target,identifier)

    def _check_facility(self, template_id, facility_id):
        if facility_id is not None:
            labels = self.templates[template_id]['pod']['metadata'].get('labels', {})
            if not isinstance(facility_id, str) or not facility_id or labels.get('cityverse.io/compute-site-id') != facility_id:
                raise ActuationBlocked('UPF facility differs from the commissioned template')

    def enqueue_deploy(self,target,*,template_id,node_id,facility_id=None,**authority):
        if (template_id not in self.templates or self.by_target.get(target,(None,))[0]!=template_id
                or node_id not in self.templates[template_id]['node_ids']):
            raise ActuationBlocked('Fixed target/template/node mapping required')
        if set(authority)!={'owner_id','operation_id','expected_version'} or any(
                not isinstance(v,str) or not 1<=len(v)<=1024 for v in authority.values()):
            raise ActuationBlocked('Exact owner, operation and expected version required')
        identifier=_hash([target,authority['operation_id'],'deploy'])
        request=dict(target=target,template_id=template_id,node_id=node_id,authority=authority)
        self._check_facility(template_id, facility_id)
        if facility_id is not None:
            request['facility_id'] = facility_id
        fingerprint=_hash(request)
        previous=self.journal.enqueue_deploy(target,identifier,fingerprint,request,authority)
        if previous is not None:return previous
        self._start_deploy_worker(target,identifier)
        return dict(accepted=True,target_id=target,operation_id=authority['operation_id'],
            deployment_state='queued',installation_pending=True,service_effect_verified=False)

    def _start_deploy_worker(self,target,identifier):
        with self._workers_lock:
            previous=self._workers.get(target)
            if previous is not None and previous.is_alive():
                return
            thread=Thread(target=self._run_deploy,args=(identifier,),daemon=True,name='upf-deploy-'+target)
            self._workers[target]=thread
            thread.start()

    def _run_deploy(self,identifier):
        request=self.journal.claim_deploy(identifier)
        if request is None:return
        try:
            result=self.deploy(request['target'],template_id=request['template_id'],node_id=request['node_id'],
                               facility_id=request.get('facility_id'),**request['authority'])
            state='complete'
        except Exception:
            record=self._record(request['target'])
            uncertain=bool(record.get('busy') or record.get('resources'))
            state='recovery_required' if uncertain else 'rejected'
            result={'error':'native_deployment_requires_owner_safe_recovery' if uncertain else 'native_precondition_rejected'}
        self.journal.complete_deploy(identifier,state,result)

    def poll_readback(self,target):
        """Bounded HTTP read port; background work is current native reads only.

        A cached proof is usable only within the native 15-second age budget,
        measured from the start of collection, and the same journal revision.
        No result is stamped fresh when it merely finishes a slow collection.
        """
        revision=self._record(target)['revision']
        now=self.clock()
        with self._read_lock:
            cached=self._read_cache.get(target)
            usable=(cached is not None and age_fresh(now-cached['observed_at'], NO_SKEW_WINDOW)
                and cached['journal_revision']==revision)
            previous=self._read_workers.get(target)
            if (previous is None or not previous.is_alive()) and (not usable or time.monotonic()-cached['_completed']>=.5):
                thread=Thread(target=self._refresh_readback,args=(target,),daemon=True,name='upf-read-'+target)
                self._read_workers[target]=thread
                thread.start()
            if usable:
                return {k:deepcopy(v) for k,v in cached.items() if not k.startswith('_')}|{
                    'readback_pending':False,'readback_age_seconds':now-cached['observed_at']}
        return dict(target_id=target,readback_pending=True,service_effect_verified=False)

    def _refresh_readback(self,target):
        started=self.clock()
        revision=self._record(target)['revision']
        try:
            observed=self.inspect(target)
            if (observed['journal_revision']!=revision or self._record(target)['revision']!=revision
                    or not is_fresh(started, self.clock(), NO_SKEW_WINDOW)):
                return
            observed.update(observed_at=started,_completed=time.monotonic())
            with self._read_lock:
                self._read_cache[target]=observed
        except Exception:
            # Do not publish partial inventory, errors, or a synthetic success.
            return

    @staticmethod
    def _upf_config(configmaps):
        import yaml
        values = [yaml.safe_load(obj['data']['upfcfg.yaml']) for obj in configmaps if 'upfcfg.yaml' in obj.get('data',{})]
        if len(values)!=1 or not isinstance(values[0],dict):
            raise ValueError('Pin exactly one native upfcfg.yaml ConfigMap')
        return values[0]


    def _record(self,target):
        return self.journal.record(target)

    def _save(self,target,value):
        return self.journal.save(target,value)

    def capabilities(self):
        enabled = False
        assignment=False
        try:
            smf, readback = self.smf.capabilities(), self.readback.capabilities()
            enabled = (bool(self.templates) and smf.get('verified') is True and smf.get('compare_and_swap') is True
                and _fresh(smf.get('observed_at'), self.clock())
                and all(smf.get(k) is True for k in ('register','selection','drain'))
                and readback.get('verified') is True and readback.get('kernel_inventory') is True
                and readback.get('path_probe') is True and _fresh(readback.get('observed_at'),self.clock()))
            assignment=(smf.get('verified') is True and smf.get('compare_and_swap') is True
                and smf.get('session_admissions') is True and _fresh(smf.get('observed_at'),self.clock())
                and self.admissions is not None and readback.get('verified') is True
                and readback.get('kernel_inventory') is True and readback.get('path_probe') is True
                and _fresh(readback.get('observed_at'),self.clock()))
        except Exception:
            pass
        return dict(verified=enabled or assignment, compare_and_swap=True, add_upf=enabled, place_nf=enabled,
            assign_sessions=assignment,
            drain_and_remove=enabled, session_migration=False, observed_at=self.clock(),
            source='native-upf-controller', service_effect_verified=False)

    def _pin_registered(self,target,record,smf,pod,kernel=None):
        """Pin real register readback in the existing target ownership record."""
        if target in self.existing_targets:return
        resources=[r for r in record['resources'] if r['kind']=='Pod']
        meta=pod.get('metadata',{}) if pod else {}
        identifier=smf.get('target_upf_id')
        try:canonical=str(uuid.UUID(identifier))==identifier
        except (ValueError,TypeError,AttributeError):canonical=False
        boot=smf.get('smf_boot_epoch',smf.get('boot_epoch'))
        if (not canonical or not boot or smf.get('registered') is not True
                or len(resources)!=1 or meta.get('uid')!=resources[0]['uid']
                or meta.get('annotations',{}).get(OWNER)!=record['owner_id']
                or smf.get('owner_id')!=record['owner_id']
                or smf.get('operation_id') not in {record['operation_id'],(record.get('native_pin') or {}).get('last_operation_id')}
                or not _fresh(smf.get('observed_at'),self.clock())):
            raise ActuationBlocked('Owned native UPF registration identity incomplete')
        value=dict(pod_uid=meta['uid'],native_upf_id=identifier,native_node_ip=smf['node_ip'],
            smf_boot_epoch=boot,owner_id=record['owner_id'],
            registration_operation_id=(record.get('native_pin') or {}).get('registration_operation_id',smf['operation_id']),
            last_operation_id=(record.get('native_pin') or {}).get('last_operation_id',smf['operation_id']),
            kernel_epoch=None)
        previous=record.get('native_pin')
        if previous:
            if any(value[k]!=previous[k] for k in value if k!='kernel_epoch'):
                raise ActuationBlocked('Pinned native UPF incarnation changed')
            value['kernel_epoch']=previous.get('kernel_epoch')
        if kernel:
            if (kernel.get('source')!='gtp5g-netlink' or kernel.get('upf')!=target
                    or kernel.get('available') is not True or not kernel.get('epoch')
                    or kernel.get('errors')!=[] or kernel.get('residuals')!=[]
                    or not _fresh(kernel.get('observedAt'),self.clock())):
                raise ActuationBlocked('Pinned native UPF kernel evidence incomplete')
            if value['kernel_epoch'] not in (None,kernel['epoch']):
                raise ActuationBlocked('Pinned native UPF kernel incarnation changed')
            value['kernel_epoch']=kernel['epoch']
        if value!=previous:
            self.journal.pin_registered(target,record,value)
            record['native_pin']=value

    def _capacity(self, node_id, template, *, raise_error=True):
        try:
            if node_id not in template['node_ids']:
                raise ValueError()
            node = self.client.call('get','node',node_id,'-o','json')
            conditions = {c['type']:c['status'] for c in node['status']['conditions']}
            if (conditions.get('Ready') != 'True' or node.get('spec',{}).get('unschedulable') is True
                    or any(conditions.get(k) == 'True' for k in ('MemoryPressure','DiskPressure','PIDPressure'))
                    or node['metadata'].get('labels',{}).get('cityverse.io/gtp5g-ready') != 'true'
                    or any(t.get('effect') in {'NoSchedule','NoExecute'} for t in node.get('spec',{}).get('taints',()))):
                raise ValueError()
            if any(node['metadata'].get('labels',{}).get(k)!=v
                    for k,v in template['pod']['spec'].get('nodeSelector',{}).items()):
                raise ValueError()
            rows = self.client.call('get','pods','--all-namespaces','--field-selector','spec.nodeName='+node_id,'-o','json')['items']
            specs = [p['spec'] for p in rows if p.get('status',{}).get('phase') not in {'Succeeded','Failed'}]
            specs.append(template['pod']['spec'])
            cpu = memory = 0
            for spec in specs:
                requests = [c.get('resources',{}).get('requests',{}) for c in (*spec.get('containers',()),*spec.get('initContainers',()))]
                requests.append(spec.get('overhead',{}))
                cpu += sum(parse_cpu_millis(r.get('cpu','0')) for r in requests)
                memory += sum(parse_memory_bytes(r.get('memory','0')) for r in requests)
            total = node['status']['allocatable']
            if cpu > parse_cpu_millis(total['cpu']) or memory > parse_memory_bytes(total['memory']):
                raise ValueError()
            return True
        except Exception:
            if raise_error:
                raise ActuationBlocked('Exact target node lacks verified UPF capacity') from None
            return False

    def _reserve(self, action, target, params, authority):
        owner, operation, expected = (authority[k] for k in ('owner_id','operation_id','expected_version'))
        if any(not isinstance(v,str) or not 1 <= len(v) <= 1024 for v in (owner,operation,expected)):
            raise ActuationBlocked('Owner, operation and expected version required')
        identifier = _hash([target,operation,action])
        fingerprint = _hash([params,authority])
        previous=self.journal.command_status(target,action,operation,identifier)
        if previous:
            if previous[0] != fingerprint:
                raise ActuationBlocked('Operation requires readback or has an idempotency conflict')
            if previous[1] != 'complete':
                record=self._record(target)
                if action=='remove' and record.get('deletion_phase') and record.get('busy')==identifier:
                    return identifier,None,dict(accepted=True,target_id=target,operation_id=operation,
                        cleanup_pending=True,service_effect_verified=False)
                raise ActuationBlocked('Operation requires readback or has an idempotency conflict')
            return identifier,None,json.loads(previous[2])
        current = self.inspect(target)
        if current['version'] != expected:
            raise ActuationBlocked('Native UPF version changed')
        required='assign_sessions' if target in self.existing_targets and action in {'assign','quiesce','restore-existing-admissions'} else 'add_upf'
        if target in self.existing_targets and action not in {'assign','quiesce','restore-existing-admissions'}:
            raise ActuationBlocked('Existing NF ownership and lifecycle cannot be changed')
        if not self.capabilities().get(required):
            raise ActuationBlocked('Required native UPF primitives are not commissioned')
        record=self.journal.reserve(action,target,owner,operation,identifier,fingerprint,current)
        return identifier,record,None

    def _execute(self, action, target, params, authority, function):
        identifier,record,cached = self._reserve(action,target,params,authority)
        if record is None:
            return cached
        try:
            function(record)
            record.update(busy=None,revision=record['revision']+1)
            value=self.journal.complete_command(target,record,authority,identifier)
            return value
        except Exception:
            # Preserve uncertain ownership. There is no automatic replay of native writes.
            record['recovery_required'] = True
            self._save(target,record)
            raise ActuationBlocked('Native UPF operation requires readback/recovery') from None

    def _owned(self, resource, record):
        obj = self.client.call('get',resource['kind'],resource['name'],'-o','json')
        meta = obj['metadata']
        if (meta.get('uid') != resource['uid'] or meta.get('annotations',{}).get(OWNER) != record['owner_id']
                or meta.get('annotations',{}).get(OPERATION) != resource['operation_id']):
            raise ActuationBlocked('Exact created-resource UID and ownership required')
        return obj

    def _delete(self, resource, record):
        actual = self._owned(resource,record)
        meta = actual['metadata']
        # Kubernetes DeleteOptions preconditions protect against name reuse after this read.
        plural = {'Pod':'pods','ConfigMap':'configmaps'}[resource['kind']]
        route = f'/api/v1/namespaces/{self.client.namespace}/{plural}/{resource["name"]}'
        self.client.call('delete','--raw',route,'-f','-',body={'apiVersion':'v1','kind':'DeleteOptions',
            'preconditions':{'uid':meta['uid'],'resourceVersion':meta['resourceVersion']},'propagationPolicy':'Foreground'})

    def deploy(self, target, *, template_id, node_id, facility_id=None, **authority):
        if template_id not in self.templates or self.by_target.get(target,(None,))[0] != template_id:
            raise ActuationBlocked('Fixed target/template mapping required')
        self._check_facility(template_id, facility_id)
        template = self.templates[template_id]
        def install(record):
            record['deployment_phase']='preflight'
            self._save(target,record)
            self._capacity(node_id,template)
            if self._pod(target) is not None:
                raise ActuationBlocked('Existing Pod cannot be replaced')
            networks = json.loads(template['pod']['metadata']['annotations']['k8s.v1.cni.cncf.io/networks'])
            desired_ips = {str(ipaddress.ip_interface(ip).ip) for net in networks for ip in net['ips']}
            for network in networks:
                self.client.call('get','network-attachment-definition',network['name'],'-o','json')
            pods = self.client.call('get','pods','--all-namespaces','-o','json')['items']
            for pod in pods:
                annotations = pod.get('metadata',{}).get('annotations',{})
                observed = json.loads(annotations.get('k8s.v1.cni.cncf.io/network-status','[]'))
                observed += json.loads(annotations.get('k8s.v1.cni.cncf.io/networks','[]'))
                if desired_ips & {str(ipaddress.ip_interface(ip).ip) for net in observed for ip in net.get('ips',())}:
                    raise ActuationBlocked('Pinned Multus address is already in use')
            configmaps = self.client.call('get','configmaps','-o','json')['items']
            import yaml
            desired_prefixes = tuple(ipaddress.ip_network(p) for p in template['ue_prefixes'])
            for obj in configmaps:
                if 'upfcfg.yaml' not in obj.get('data',{}):
                    continue
                native = yaml.safe_load(obj['data']['upfcfg.yaml'])
                if not isinstance(native,dict) or not isinstance(native.get('dnnList'),list):
                    raise ActuationBlocked('Existing native UPF prefix configuration is unreadable')
                for row in native['dnnList']:
                    prefix = ipaddress.ip_network(row['cidr'],strict=True)
                    if any(prefix.overlaps(p) for p in desired_prefixes):
                        raise ActuationBlocked('Pinned UE prefix overlaps an existing native UPF')
            record.update(template_id=template_id,node_id=node_id)
            if record.get('native_pin'):
                absent=self._smf(target)
                if (record['resources'] or absent.get('registered') is not False
                        or absent.get('active_session_keys')!=[] or absent.get('active_pfcp_seids')!=[]
                        or absent.get('inflight_session_keys')!=[]):
                    raise ActuationBlocked('Previous UPF incarnation has not retired')
                record['native_pin']=None
                record['quiesced']=False
            self._save(target,record)
            for manifest in (*template.get('configmaps',()),template['pod']):
                obj = deepcopy(manifest)
                obj['metadata'].update(namespace=self.client.namespace)
                obj['metadata'].setdefault('annotations',{}).update({OWNER:authority['owner_id'],OPERATION:authority['operation_id']})
                if obj['kind'] == 'Pod':
                    obj['spec']['nodeName'] = node_id
                record['deployment_phase']='create_started:'+obj['kind']+':'+obj['metadata']['name']
                self._save(target,record)
                created = self.client.call('create','-f','-','-o','json',body=obj)
                meta = created['metadata']
                if meta.get('name') != obj['metadata']['name'] or not meta.get('uid'):
                    raise ActuationBlocked('Native create identity missing')
                record['resources'].append(dict(kind=obj['kind'],name=meta['name'],uid=meta['uid'],operation_id=authority['operation_id']))
                record['deployment_phase']='created:'+obj['kind']+':'+meta['name']
                self._save(target,record)
            smf = self._smf(target)
            record['deployment_phase']='register_started'
            self._save(target,record)
            self.smf.register(target,**(authority | {'expected_version':smf['version']}))
            registered=self._smf(target)
            if (registered.get('registered') is not True or registered.get('owner_id')!=authority['owner_id']
                    or registered.get('operation_id')!=authority['operation_id']):
                raise ActuationBlocked('Native SMF registration readback did not confirm ownership')
            pod=self._pod(target)
            try:kernel=self.readback.read(target,pod['metadata']['uid']).get('kernel',{})
            except Exception:kernel={}
            self._pin_registered(target,record,registered,pod,kernel or None)
            record['deployment_phase']='registered'
            self._save(target,record)
        params = dict(template_id=template_id, node_id=node_id)
        if facility_id is not None:
            params['facility_id'] = facility_id
        return self._execute('deploy',target,params,authority,install)

    def configure_smf(self, target, *, accepting, **authority):
        if type(accepting) is not bool:
            raise ActuationBlocked('Accepting must be a boolean')
        def select(record):
            actual = self.inspect(target)
            if accepting and not all(actual[k] is True for k in ('ready','pfcp_associated','path_verified')):
                raise ActuationBlocked('Native PFCP and independent path proof required before selection')
            smf = self._smf(target)
            if target not in self.existing_targets:
                pod=self._pod(target)
                proof=self.readback.read(target,pod['metadata']['uid'])
                self._pin_registered(target,record,smf,pod,proof.get('kernel'))
            self.smf.selection(target,accepting=accepting,**(authority | {'expected_version':smf['version']}))
            observed = self._smf(target)
            if (observed.get('accepting') is not accepting or observed.get('owner_id')!=authority['owner_id']
                    or observed.get('operation_id')!=authority['operation_id']):
                raise ActuationBlocked('SMF selection readback did not confirm')
            if record.get('native_pin'):
                record['native_pin']['last_operation_id']=observed['operation_id']
            record['quiesced']=not accepting
        return self._execute('smf',target,{'accepting':accepting},authority,select)
