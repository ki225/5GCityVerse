#!/usr/bin/env python3
"""Compile fresh native resource identities from Kubernetes and native SMF.

Operator inputs are policy/configuration templates, never proof of execution.
This command only reads the cluster and writes a new private run directory.
"""
import argparse,copy,hashlib,json,os,subprocess,sys
from pathlib import Path
import yaml
ROOT=Path(__file__).resolve().parents[2];sys.path.insert(0,str(ROOT))
from backend.onprem.intents.upf_controller import NativeSmfUpfClient
from backend.onprem.intents.resource_controller_commissioning import compile_controller_configuration, compile_capacity_presets
from backend.onprem.intents.resource_operator_manifest import build_operator_manifest
from backend.onprem.intents.resource_enablement import compile_resource_configuration
from backend.onprem.operations.deployment.native_teardown_configuration import compile_configuration as compile_teardown,validate_configuration as validate_teardown,private_json

def current_service_catalog(base):
 """Canonical profile labels over the same trusted single-PDU launch contract.

 No historical witness, HTTP label or city building changes native class/region.
 The canonical catalog key disambiguates shared native classes such as web/video.
 """
 from dataclasses import asdict
 from types import SimpleNamespace
 from backend.onprem.runtime.device_sessions import DeviceDriverProfile,FREE_RAN_DEVICE_CONFIG_PATCH
 from backend.onprem.runtime.free_ran_ue import CONFIG_INIT,UE_IMAGE
 from backend.onprem.runtime.current_launch import current_device_launch_contract
 from backend.onprem.scenarios.profiles import PROFILE_IDS,PROFILE_SLICES
 values=base.get('ue_device_profile')
 if not isinstance(values,dict):raise RuntimeError('Current server-owned device profile required for service catalog')
 profile=DeviceDriverProfile(**values)
 digest=hashlib.sha256((CONFIG_INIT+FREE_RAN_DEVICE_CONFIG_PATCH+json.dumps(asdict(profile),sort_keys=True)).encode()).hexdigest()
 # This is configuration derivation only. The existing contract function checks
 # supported compiler/image/profile and produces requested identities, not proof.
 driver=SimpleNamespace(backend='free-ran-ue',device_profile=profile,image=UE_IMAGE,reservation_configuration_digest=digest)
 contract=current_device_launch_contract(driver);sessions=dict(contract.device_sessions);catalog={}
 for name in PROFILE_IDS:
  candidates=sessions.get(PROFILE_SLICES[name],())
  if len(candidates)!=1:raise RuntimeError('Canonical service requires one exact current launch session')
  spec=candidates[0]
  identifier=hashlib.sha256(json.dumps({'profile_id':name,'launch_contract':contract.contract_id,'session':asdict(spec)},sort_keys=True).encode()).hexdigest()
  catalog[name]={'service_type':spec.service_type,'region':spec.region,'configuration_id':'current-service-'+identifier}
 return catalog

def main():
 p=argparse.ArgumentParser(description=__doc__)
 for key in ('intent-config','upf-config','render-values','state-directory'):p.add_argument('--'+key,required=True,type=Path)
 p.add_argument('--bootstrap-directory',type=Path,default=Path('/var/lib/cityverse/operator-native'))
 p.add_argument('--teardown-auth',type=Path,help='Optional private AMF/SMF/PCF standard SBI authentication map; otherwise actual NRF oauth must be explicitly false')
 p.add_argument('--kubeconfig',type=Path,default=Path('/etc/kubernetes/admin.conf'));p.add_argument('--context')
 p.add_argument('--capacity-presets',type=Path,help='Optional absolute private measured-receipt preset catalog; never inferred from CPU limits')
 p.add_argument('--capacity-presets-sha256',help='SHA256 of the exact private capacity preset catalog')
 a=p.parse_args();B=a.state_directory
 if bool(a.capacity_presets)!=bool(a.capacity_presets_sha256):p.error('Capacity preset path and SHA256 are required together')
 if not B.is_absolute() or B.exists() or B.parent.is_symlink():p.error('New absolute private state directory required')
 base=json.loads(a.intent_config.read_text());seed=json.loads(a.upf_config.read_text())
 base['service_catalog']=current_service_catalog(base)
 k=['kubectl','--kubeconfig',str(a.kubeconfig)]
 def command(args):return subprocess.check_output(args,text=True,timeout=45)
 context=a.context or command(k+['config','current-context']).strip();k+=['--context',context]
 def get(*args):return json.loads(command(k+['-n','free5gc-onprem','get',*args,'-o','json']))
 pods=get('pods')['items'];nodes=get('nodes')['items'];cms=get('configmaps')['items'];nads=get('network-attachment-definitions')['items']
 namespace=get('namespace','free5gc-onprem')
 if namespace['metadata'].get('labels',{}).get('cityverse.io/platform')!='kubeadm':raise RuntimeError('Namespace owner differs')
 replicas={r['metadata']['name']:r for r in get('replicasets')['items']};deployments={d['metadata']['name']:d for d in get('deployments')['items']}
 for pod in pods:
  if not pod['metadata']['name'].startswith(('upf-','smf-','n6-')):continue
  owner=next((r for r in pod['metadata'].get('ownerReferences',[]) if r.get('controller') and r['kind']=='ReplicaSet'),None)
  rs=replicas.get(owner['name']) if owner else None
  deployment_ref=next((r for r in (rs or {}).get('metadata',{}).get('ownerReferences',[]) if r.get('controller') and r['kind']=='Deployment'),None)
  deployment=deployments.get(deployment_ref['name']) if deployment_ref else None
  annotations=(deployment or {}).get('metadata',{}).get('annotations',{})
  if not rs or rs['metadata']['uid']!=owner['uid'] or not deployment or deployment['metadata']['uid']!=deployment_ref['uid'] or annotations.get('meta.helm.sh/release-name')!='cityverse' or annotations.get('meta.helm.sh/release-namespace')!='free5gc-onprem':raise RuntimeError('Native workload is not owned by cityverse Helm release')
 source=next(c for c in cms if c['metadata']['name']=='cityverse-upf-collector-source')
 city=next(c for c in cms if c['metadata']['name']=='cityverse-city-inventory')
 placement=yaml.safe_load(a.render_values.read_text())['city']['placement'];resources=[]
 for pod in pods:
  if not pod['metadata']['name'].startswith('upf-'):continue
  container=next(c for c in pod['spec']['containers'] if c['name'].startswith('upf-') and c['name']!='upf-evidence')
  if pod['status']['phase']!='Running' or not all(c['ready'] for c in pod['status'].get('containerStatuses',[])):raise RuntimeError('UPF not ready')
  role=container['name']
  for target,provider,actions in ((role,'qos',['update_qos']),(pod['metadata']['name'],'kubernetes',['resize_nf'])):
   resources.append(dict(target_id=target,provider=provider,actions=actions,namespace='free5gc-onprem',pod_name=pod['metadata']['name'],pod_uid=pod['metadata']['uid'],container=role,node_id=pod['spec']['nodeName'],slice=role[4:],resources=container['resources']))
 if len(resources)!=8:raise RuntimeError('Expected four exact baseline UPFs')
 inventory=dict(schema='cityverse.resource-inventory/v1',resources=resources,nodes=[dict(node_id=n['metadata']['name'],uid=n['metadata']['uid'],allocatable=n['status']['allocatable']) for n in nodes],city=json.loads(city['data']['city.json']),city_resource_version=city['metadata']['resourceVersion'],placement=placement,network_attachments=[dict(name=n['metadata']['name'],uid=n['metadata']['uid'],config=json.loads(n['spec']['config'])) for n in nads])
 smfcfg=yaml.safe_load(next(c for c in cms if c['metadata']['name']=='smf-config')['data']['smfcfg.yaml'])
 origin='http://'+get('service','smf')['spec']['clusterIP']+':8000'
 api=NativeSmfUpfClient(origin);active=api.active_inventory()
 if active['complete'] is not True or active['sessions']:raise RuntimeError('Complete empty native session inventory required before commissioning')
 seed.update(context=context,smf_origin=origin);pins={}
 base['providers']['qos'].pop('token_file',None)
 base['providers']['qos'].update(origin=origin)
 for target,prior in seed['existing_targets'].items():
  pod=next(pod for pod in pods if pod['metadata']['name'].startswith(target+'-'));read=api.read(target)
  if read['registered'] is not True or read['pfcp_associated'] is not True or read['active_session_keys'] or read['inflight_session_keys']:raise RuntimeError('Native UPF not empty and PFCP ready')
  if prior['pod_name'] in seed.get('path_probes',{}):seed['path_probes'][pod['metadata']['name']]=seed['path_probes'].pop(prior['pod_name'])
  prior.update(pod_name=pod['metadata']['name'],pod_uid=pod['metadata']['uid'],native_upf_id=read['target_upf_id'],node_ip=read['node_ip']);pins[target]=prior
 safe=copy.deepcopy([pod for pod in pods if pod['metadata']['name'].startswith(('upf-','n6-','smf-'))])
 for pod in safe:
  for c in pod['spec'].get('containers',[])+pod['spec'].get('initContainers',[]):c['env']=[e for e in c.get('env',[]) if not any(s in e['name'].lower() for s in ('token','secret','password','key'))]
 native=dict(pods=safe,configmaps=[c for c in cms if c['metadata']['name'].startswith(('upf-','n6-')) or c['metadata']['name']=='cityverse-upf-collector-source'],smf_userplane=smfcfg['configuration']['userplaneInformation'])
 compiled=compile_controller_configuration(inventory,native,seed,base,state_directory=str(B),collector_source=(ROOT/'backend/onprem/integrations/upf.py').read_text())
 inventory['resources'].extend(compiled['resources'])
 for row in inventory['resources']:row['commissioned']=True
 manifest,inventory=build_operator_manifest(inventory);upf=compiled['upf_controller'];provider=compiled['provider_fragment'];provider['providers']['applications']['timeout']=30
 if a.capacity_presets:
  manifest=compile_capacity_presets(manifest,inventory,a.capacity_presets,a.capacity_presets_sha256)
 evidence={key:copy.deepcopy(base[key]) for key in ('native_nf_load','nf_telemetry_targets','native_nf_services','qos_telemetry_targets','path_capacity_publication') if key in base}
 services={};bindings={}
 for target,pin in pins.items():
  evidence['native_nf_load']['targets'][target]['pod']=pin['pod_name'];evidence['nf_telemetry_targets'][target]['pod']=pin['pod_name']
  services[pin['pod_name']]=dict(target_id=target,pod_uid=pin['pod_uid'],container=target,evidence_service=target+'-evidence',native_upf_name=target)
  row=next(r for r in inventory['resources'] if r['target_id']==target)
  bindings[target]=dict(collector_target=target,native_node_ip=pin['node_ip'],native_upf_id=pin['native_upf_id'],slice_instance_id=row['slice'])
 evidence['native_nf_services']['targets']=services
 for target,template in upf['templates'].items():
  row=next(r for r in inventory['resources'] if r['target_id']==target)
  cfg=yaml.safe_load(next(c['data']['upfcfg.yaml'] for c in template['configmaps'] if 'upfcfg.yaml' in c['data']))
  bindings[target]=dict(collector_target=target,native_node_ip=cfg['pfcp']['addr'],slice_instance_id=row['slice'])
 base['session_inventory']['upf_bindings']=bindings;base['commissioned_upfs']={'enabled':True}
 config,report=compile_resource_configuration(base,manifest,inventory,{**provider,**evidence})
 smf=compiled['smf_environment'];templates=json.loads(smf['SMF_DYNAMIC_UPF_TEMPLATES']);origins=smf['SMF_SESSION_QER_UPF_ORIGINS_ADDITIONS']
 values={'nativeRuntime':{'smf':{'dynamicUpfTemplates':templates,'extraUpfOrigins':origins}}}
 teardown,teardown_pins=compile_teardown(get=get,active=active,upf_pins=pins,
  upf_evidence={target:'http://'+get('service',target+'-evidence')['spec']['clusterIP']+':9081' for target in pins},
  auth=private_json(a.teardown_auth) if a.teardown_auth else None,profile=base['ue_device_profile'],
  state_directory=B,smf_origin=origin,local_boot_id=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
  registry_read={key:provider['providers']['upf'][key] for key in ('origin',)})
 closing=get('pods')['items']
 identity=lambda rows:{pod['metadata']['name']:pod['metadata']['uid'] for pod in rows if pod['metadata']['name'].startswith(('smf-','upf-'))}
 if identity(pods)!=identity(closing):raise RuntimeError('Native Pod identity changed while compiling')
 closing_active=api.active_inventory()
 epochs=lambda value:sorted((row['node_ip'],row['upf_id'],row['upf_epoch']) for row in value['upfs'])
 if closing_active['complete'] is not True or closing_active['sessions'] or active['smf_boot_epoch']!=closing_active['smf_boot_epoch'] or epochs(active)!=epochs(closing_active):raise RuntimeError('Native session or boot scope changed while compiling')
 for target,pin in pins.items():
  native_read=api.read(target)
  if native_read['target_upf_id']!=pin['native_upf_id'] or native_read['node_ip']!=pin['node_ip']:raise RuntimeError('Native UPF boot changed while compiling')
 source_after=get('configmap','cityverse-upf-collector-source')
 if source['metadata']['uid']!=source_after['metadata']['uid'] or source['metadata']['resourceVersion']!=source_after['metadata']['resourceVersion'] or source['data']!=source_after['data']:raise RuntimeError('Collector source changed while compiling')
 if namespace['metadata']['uid']!=get('namespace','free5gc-onprem')['metadata']['uid']:raise RuntimeError('Namespace identity changed while compiling')
 local_sha=hashlib.sha256((ROOT/'backend/onprem/integrations/upf.py').read_text(encoding='utf-8').encode()).hexdigest()
 remote_sha=hashlib.sha256(source_after['data']['onprem__integrations__upf.py'].encode()).hexdigest()
 if local_sha!=remote_sha:raise RuntimeError('Deployed collector source differs from local compiler')
 validate_teardown(get=get,config=teardown,proof=teardown_pins,active=closing_active,profile=base['ue_device_profile'])
 proof=dict(namespace_uid=namespace['metadata']['uid'],release='cityverse',pod_uids=identity(closing),native_zero=closing_active,
            source_configmap_uid=source_after['metadata']['uid'],source_configmap_resource_version=source_after['metadata']['resourceVersion'],
            collector_source_sha256=local_sha,deployed_collector_sha256=remote_sha,
            hardware=[dict(node_id=n['metadata']['name'],uid=n['metadata']['uid'],boot_id=n['status']['nodeInfo']['bootID']) for n in nodes])
 B.mkdir(mode=0o700,parents=True)
 def write(name,value):
  raw=(json.dumps(value,indent=2,sort_keys=True)+'\n').encode();f=B/name
  with os.fdopen(os.open(f,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'wb') as stream:stream.write(raw)
  return hashlib.sha256(raw).hexdigest()
 hashes={}
 for name,value in [('intent-config.json',config),('upf-controller.json',upf),('application-controller.json',compiled['application_controller']),('provider-fragment.json',provider),('smf-environment.json',smf),('smf-values.json',values),('inventory.json',inventory),('manifest.json',manifest),('evidence-fragment.json',evidence),('authority-report.json',report),('native-zero.json',active),('native-pins.json',proof),('native-teardown.json',teardown),('native-teardown-pins.json',teardown_pins)]:hashes[name]=write(name,value)
 write('pins.json',hashes)
 print(json.dumps({'state_directory':str(B),'files':hashes,'targets':len(config['targets']),'native_execution_verified':False}))
if __name__=='__main__':main()
