"""intent sources responsibilities."""

from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, MAX_AGE_CEILING_SECONDS
import math
import time
import json
import hashlib
import re
from copy import deepcopy
from backend.onprem.core.errors import ContractError, ActuationBlocked
from backend.onprem.domain.intents.contracts import configured_profile
from backend.onprem.domain.intents.contracts import SessionBinding
from backend.onprem.domain.intents.scope import MembershipResolver
from backend.onprem.intents.observations.session_bindings import NativeSessionBindingReader
from backend.onprem.intents.observations.nf_load import NativeUpfKernelEpochReader
from backend.onprem.intents.observations.native_collection import _name, _remaining_timeout


class NativeUeClassificationReader:
    """One Pod list per snapshot; exact generation/UID, pinned code and image fences.

    The fixed init script renders a private config on a memory volume. We verify
    that actual init command and successful exit, never read the credential file
    or return authentication fields. The native SMF census supplies actual PDU ID.
    """
    def __init__(self, client, *, generation_reader, service_mapping, image,
                 init_image, configuration_source):
        self.client,self.generation_reader=client,generation_reader
        self.services=dict(service_mapping)
        self.image,self.init_image=image,init_image
        self.script=configuration_source
        self.digest=hashlib.sha256(configuration_source.encode()).hexdigest()
        for ref in (image,init_image):
            if not re.fullmatch(r'[^@]+@sha256:[0-9a-f]{64}',ref):
                raise ContractError('ue_classification_requires_pinned_images')
        if not self.services or len(self.services)>100 or any(not v.get('service_type') or not v.get('region') for v in self.services.values()):
            raise ContractError('ue_service_classification_not_commissioned')

    @staticmethod
    def _clock(value):
        stamp=iso_datetime(value)
        if stamp.tzinfo is None:
            raise ValueError('Native launch clock must have timezone')
        return stamp.timestamp()

    @staticmethod
    def _running(pod,name,image):
        states=[s for s in pod.get('status',{}).get('containerStatuses',()) if s['name']==name]
        return (len(states)==1 and states[0].get('ready') is True
            and 'running' in states[0].get('state',{})
            and states[0].get('imageID','').endswith(image.split('@')[1])
            and states[0].get('restartCount')==0)

    def current_classifications(self,raw,native_rows):
        try:
            generation=raw['generation']
            if type(generation) is not int or generation<=0:
                raise ValueError('generation')
            before=self.generation_reader()
            if before['generation']!=generation or len(before['allocation'])>1000 or len(raw.get('perUe',()))>1000:
                raise ValueError('generation changed')
            allocation={row['supi']:row for row in before['allocation']}
            if len(allocation)!=len(before['allocation']):
                raise ValueError('duplicate allocation')
            response=self.client.call('get','pods','-l',
                f'cityverse.io/managed-by=onprem-ue-controller,cityverse.io/generation={generation}',
                '-o','json')
            if len(response['items'])>1000:
                raise ValueError('unbounded Pod census')
            pods={}
            for pod in response['items']:
                meta=pod['metadata']; uid=meta['uid']
                if (uid in pods or meta.get('deletionTimestamp') or
                    meta.get('labels',{}).get('cityverse.io/generation')!=str(generation)
                    or meta.get('labels',{}).get('cityverse.io/managed-by')!='onprem-ue-controller'
                    or not re.fullmatch(f'cv-ue-g{generation}-[0-9]+',meta['name'])):
                    raise ValueError('pod identity')
                pods[uid]=pod
            result={}
            # Derive city profiles from the exact reserved allocation and full
            # server round contract, never from an editable per-UE label alone.
            from backend.onprem.domain.scenarios.demand import bind_scenarios
            profile_owners = {r['supi']:r for r in bind_scenarios(raw['allocation'],
                [{'supi':r['supi'],'slice':r['slice']} for r in before['allocation']])}
            for owner in raw.get('perUe',()):
                supi=owner['supi']; native=native_rows[(supi,str(owner['sessionId']))]
                row=allocation[supi]; pod=pods[owner['podUid']]
                meta,spec=pod['metadata'],pod['spec']
                supis=json.loads(meta['annotations']['cityverse.io/supis'])
                if (not isinstance(supis,list) or not 1<=len(supis)<=250 or len(set(supis))!=len(supis)
                    or supi not in supis or any(s not in allocation for s in supis)
                    or any(allocation[s]['slice']!=row['slice'] for s in supis)
                    or meta['labels'].get('cityverse.io/slice')!=row['slice']):
                    raise ValueError('allocation differs')
                init=[c for c in spec['initContainers'] if c['name']=='config']
                containers=[c for c in spec['containers'] if c['name']=='ue']
                if len(init)!=1 or len(containers)!=1:
                    raise ValueError('container identity')
                init,ue=init[0],containers[0]
                from backend.onprem.core.settings import SLICES
                env={e['name']:e['value'] for e in init['env'] if 'value' in e}
                config_volumes=[v for v in spec.get('volumes',()) if v['name']=='config']
                ue_mounts=[m for m in ue.get('volumeMounts',()) if m['name']=='config']
                init_mounts=[m for m in init.get('volumeMounts',()) if m['name']=='config']
                foreign_writers=[c for c in (*spec.get('containers',()),*spec.get('initContainers',()))
                    if c['name'] not in {'ue','config'} and
                    any(m['name']=='config' for m in c.get('volumeMounts',()))]
                states=[s for s in pod['status']['initContainerStatuses'] if s['name']=='config']
                terminated=states[0].get('state',{}).get('terminated',{}) if len(states)==1 else {}
                ue_states=[s for s in pod['status'].get('containerStatuses',()) if s['name']=='ue']
                started=ue_states[0].get('state',{}).get('running',{}).get('startedAt') if len(ue_states)==1 else None
                init_finished=self._clock(terminated['finishedAt'])
                ue_started=self._clock(started)
                created=native['created_at']
                expected_init_mounts=[{'name':'credentials','mountPath':'/credentials','readOnly':True},
                    {'name':'config','mountPath':'/run/fru'}]
                expected_ue_mounts=[{'name':'config','mountPath':'/run/fru','readOnly':True},
                    {'name':'tun','mountPath':'/dev/net/tun'}]
                if (init['image']!=self.init_image or init['command']!=['python','-c',self.script]
                    or len(states)!=1 or terminated.get('exitCode')!=0
                    or terminated.get('reason')!='Completed'
                    or type(created) not in (int,float) or not math.isfinite(created)
                    or not 0<init_finished<=ue_started<=created
                    or init.get('args') or init.get('envFrom') or ue.get('envFrom') or ue.get('env')
                    or set(env)!={'GROUP','SST','SD','MSIN','GNB_HOST'}
                    or init.get('volumeMounts')!=expected_init_mounts or ue.get('volumeMounts')!=expected_ue_mounts
                    or init.get('workingDir') or ue.get('workingDir') not in (None,'/free-ran-ue')
                    or spec.get('hostPID') is True or spec.get('shareProcessNamespace') is True
                    or not states[0].get('imageID','').endswith(self.init_image.split('@')[1])
                    or states[0].get('restartCount')!=0
                    or len(env)!=len(init['env']) or foreign_writers
                    or config_volumes!=[{'name':'config','emptyDir':{'medium':'Memory'}}]
                    or ue_mounts!=[{'name':'config','mountPath':'/run/fru','readOnly':True}]
                    or init_mounts!=[{'name':'config','mountPath':'/run/fru'}]
                    or ue['image']!=self.image or not self._running(pod,'ue',self.image)
                    or ue.get('command')!=['/bin/sh','-c']
                    or ue.get('args')!=[f'exec ./free-ran-ue ue -c /run/fru/ue.json -n {len(supis)} -p 1']
                    or env['MSIN']!=supis[0][10:]
                    or any(int(s[5:])!=int(supis[0][5:])+i for i,s in enumerate(supis))
                    or str(row['credentialGroup'])!=env['GROUP']
                    or any(str(allocation[s]['credentialGroup'])!=env['GROUP'] for s in supis)
                    or env['GNB_HOST']!='gnb-'+row['slice']
                    or str(SLICES[row['slice']]['sst'])!=env['SST'] or SLICES[row['slice']]['sd']!=env['SD']
                    or str(native['sst'])!=str(env['SST']) or native['sd']!=env['SD']
                    or native['dnn']!='internet'):
                    raise ValueError('launched configuration differs')
                # The exact immutable initializer is the evidence for DNN/S-NSSAI.
                # Region/service labels come from the server-owned scenario policy.
                scenario=profile_owners[supi]['scenario']
                if owner['scenario'] != scenario:
                    raise ValueError('Reserved service demand differs')
                classification=self.services[scenario]
                result[(supi,str(native['sessionId']))]=dict(source='ue-configuration',
                    configuration_id=f"{meta['uid']}:{self.digest}:{self.image.split('@')[1]}",
                    supi=supi,pdu_session_id=native['sessionId'],native_generation=generation,
                    s_nssai=f"{native['sst']}-{native['sd']}",dnn=native['dnn'],
                    region=classification['region'],service_type=classification['service_type'],
                    service_profile_id=configured_profile(scenario,classification['service_type'],row['slice']))
            after=self.generation_reader()
            if after['generation']!=generation or after['allocation']!=before['allocation']:
                raise ValueError('generation changed')
            return result
        except Exception:
            raise ContractError('native_ue_classification_not_verified') from None


class NativeNfServiceInventoryReader:
    """Unknown native users fail closed; city membership never limits the census.

    Only UPFs with exact Pod/UID, native SMF identity and independent kernel
    epoch commissioning are supported. Other NF types remain unconfigured.
    """
    def __init__(self,client,binding_reader,*,targets,city_bindings_reader,active_intents,
                 epoch_reader=None,clock=time.time,maximum_age_seconds=EVIDENCE_MAX_AGE_SECONDS,registry_container=None,
                 registry_containers=None):
        if not isinstance(binding_reader,NativeSessionBindingReader) or not callable(city_bindings_reader) or not callable(active_intents):
            raise ActuationBlocked('Configured native binding and current intent readers required')
        self.client,self.bindings,self.targets=client,binding_reader,deepcopy(targets)
        self.city_bindings_reader,self.active_intents,self.clock=city_bindings_reader,active_intents,clock
        self.maximum_age=maximum_age_seconds
        self.current_upfs=binding_reader.current_upfs
        self.registry_container=registry_container
        self.registry_containers=deepcopy(registry_containers or {})
        if (not isinstance(self.registry_containers,dict) or len(self.registry_containers)>64):
            raise ActuationBlocked('Bounded exact registry container scope required')
        for target,container in self.registry_containers.items():
            _name(target);_name(container)
        if self.current_upfs is not None and not self.registry_containers:_name(registry_container)
        if (not self.targets or len(self.targets)>64 or type(maximum_age_seconds) not in (int,float)
                or not math.isfinite(maximum_age_seconds) or not 0<maximum_age_seconds<=MAX_AGE_CEILING_SECONDS):
            raise ActuationBlocked('Bounded exact NF service inventory scope required')
        for pod,spec in self.targets.items():
            _name(pod);_name(spec['container'])
            if (set(spec)!={'target_id','pod_uid','container','evidence_service','native_upf_name'}
                    or spec['target_id'] not in self.bindings.upfs or not spec['pod_uid']):
                raise ActuationBlocked('Exact commissioned UPF service identity required')
        self.epoch_reader=epoch_reader or NativeUpfKernelEpochReader(client,self.targets,clock=clock,
            maximum_age_seconds=maximum_age_seconds)

    def _pod(self,name,spec):
        pod=self.client.call('get','pod',name,'-o','json')
        states=[s for s in pod.get('status',{}).get('containerStatuses',()) if s.get('name')==spec['container']]
        if (pod.get('metadata',{}).get('name')!=name or pod['metadata'].get('namespace')!=self.client.namespace
                or pod['metadata'].get('uid')!=spec['pod_uid'] or pod['metadata'].get('deletionTimestamp')
                or len(states)!=1 or states[0].get('ready') is not True
                or 'running' not in states[0].get('state',{}) or not states[0].get('containerID')
                or type(states[0].get('restartCount')) is not int):
            raise ActuationBlocked('Exact running NF generation required')
        return pod,(pod['metadata']['uid'],states[0]['containerID'],states[0]['restartCount'])

    @staticmethod
    def _seal(inventory):
        return (inventory.get('smf_boot_epoch'),inventory.get('census_revision'),
            sorted(json.dumps(r,sort_keys=True,allow_nan=False) for r in inventory.get('sessions',())),
            sorted(json.dumps({k:v for k,v in r.items() if k!='observed_at'},sort_keys=True,allow_nan=False)
                for r in inventory.get('upfs',())))

    def _scope_targets(self, scope):
        """Keep exact existing container commissioning within live lifecycle scope."""
        targets = {}
        for name, row in scope.rows.items():
            pod = row.slot.pod_name
            known = self.targets.get(pod)
            if known is not None:
                if known['target_id'] != name or known['pod_uid'] != row.binding.pod_uid:
                    raise ActuationBlocked('Commissioned NF identity differs from lifecycle registry')
                container = known['container']
            else:
                container = self.registry_containers.get(name, self.registry_container)
                _name(container)
            targets[pod] = {'target_id': name, 'pod_uid': row.binding.pod_uid,
                            'container': container, 'native_upf_name': name}
        return targets

    def __call__(self,pod_name):
        try:
            scope=self.current_upfs.proof() if self.current_upfs is not None else None
            upfs=scope.bindings() if scope is not None else self.bindings.upfs
            targets=(self._scope_targets(scope)
                if scope is not None else self.targets)
            spec=targets[pod_name]
            def epoch_read(name,pod):
                if scope is None:return self.epoch_reader(name,pod)
                dump=scope.kernel(spec['target_id'],self.client)
                return {'source':dump['source'],'pod_uid':pod['metadata']['uid'],'upf_epoch':dump['epoch'],
                    'observed_at':iso_datetime(dump['observedAt']).timestamp()}
            before,identity=self._pod(pod_name,spec)
            epoch=epoch_read(pod_name,before)
            inventory=self.bindings.api.active_inventory()
            if scope is not None:scope.validate_census(inventory)
            sessions=tuple(self.city_bindings_reader(inventory,upfs,
                deadline=time.monotonic()+_remaining_timeout(self.client,self.clock,'city_service_scope')))
            if any(not isinstance(row,SessionBinding) for row in sessions):
                raise ActuationBlocked('Typed complete city service bindings required')
            native_keys={row['session_key'] for row in inventory['sessions']}
            if {row.key.token for row in sessions}!=native_keys:
                raise ActuationBlocked('Unclassified foreign native NF users remain')
            contracts=tuple(self.active_intents())
            if len(contracts)>10000:
                raise ActuationBlocked('Active service contract scope exceeds bound')
            identifiers={row.key.token:set() for row in sessions}
            for intent in contracts:
                if not intent.is_active(self.clock()):continue
                membership=MembershipResolver().resolve(intent,tuple(sessions))
                if membership.rejected:
                    raise ActuationBlocked('Active native application membership is not classifiable')
                for member in membership.members:
                    identifiers[member.session_token].add(intent.intent_id)
            selected=[]
            for row in sessions:
                if row.upf_id!=spec['target_id']:continue
                ids=identifiers[row.key.token] or {'service-type:'+row.service_type}
                selected.append(dict(session_key=row.key.token,service_ids=sorted(ids),service_type=row.service_type))
            native_upfs=[row for row in inventory['upfs']
                if row['node_ip']==upfs[spec['target_id']]['native_node_ip']]
            closing=self.bindings.api.active_inventory()
            if scope is not None:scope.validate_census(closing)
            after,current=self._pod(pod_name,spec)
            final_epoch=epoch_read(pod_name,after)
            times=(inventory['observed_at'],epoch['observed_at'],final_epoch['observed_at'])
            if any(type(at) not in (int,float) or not math.isfinite(at)
                    or not 0<=self.clock()-at<=self.maximum_age for at in times):
                raise ActuationBlocked('Native NF observation clocks are unavailable')
            stamp=min(*times,scope.snapshot.observed_at) if scope is not None else min(times)
            closing_at=closing.get('observed_at')
            if (identity!=current or len(native_upfs)!=1 or self._seal(inventory)!=self._seal(closing)
                    or closing.get('source')!='native-smf-active-sessions'
                    or closing.get('complete') is not True or closing.get('network_scope')!=self.bindings.scope
                    or type(closing_at) not in (int,float) or not math.isfinite(closing_at)
                    or not 0<=self.clock()-closing_at<=self.maximum_age
                    or epoch.get('source')!='gtp5g-netlink' or final_epoch.get('source')!='gtp5g-netlink'
                    or epoch.get('pod_uid')!=identity[0] or final_epoch.get('pod_uid')!=identity[0]
                    or not epoch.get('upf_epoch') or epoch['upf_epoch']!=final_epoch.get('upf_epoch')
                    or epoch['upf_epoch']!=native_upfs[0]['upf_epoch']
                    or type(stamp) not in (int,float) or not math.isfinite(stamp)
                    or not 0<=self.clock()-stamp<=self.maximum_age):
                raise ActuationBlocked('NF identity or full native census changed during classification')
            if scope is not None:scope.finish()
            return dict(source='native-smf-active-sessions',complete=True,pod_uid=identity[0],
                upf_epoch=epoch['upf_epoch'],smf_boot_epoch=inventory['smf_boot_epoch'],
                observed_at=stamp,census_revision=inventory['census_revision'],sessions=selected,
                **({'registry_revision':scope.revision} if scope is not None else {}),
                classification_scope='complete-native-census; active intent IDs or commissioned service type')
        except ActuationBlocked:
            raise
        except Exception:
            raise ActuationBlocked('Complete current native NF service inventory unavailable') from None
