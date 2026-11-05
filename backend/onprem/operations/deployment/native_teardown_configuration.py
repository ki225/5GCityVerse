"""Fresh server-owned native teardown configuration, without session proof.

This compiler enables a reader/writer composition, never an accepted PDU baseline.
Standard SBI authentication is an explicit private operator input, separate from
the SMF QER read credential. Nothing here sends NAS, deletes Pods or changes claims.
"""
import hashlib
import json
import os
from pathlib import Path
import time

import yaml

from backend.onprem.runtime.owned_native_teardown import SbiEndpoint
from backend.onprem.runtime.owned_native_teardown_adapter import ProtectedNf, UpfReadBinding
from backend.onprem.runtime.host_cri_process_identity import HostCriBinding


def private_json(path):
    path=Path(path)
    if not path.is_absolute() or path.is_symlink() or path.resolve()!=path:
        raise ValueError('Absolute private regular configuration required')
    fd=os.open(path,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0))
    try:
        import stat
        meta=os.fstat(fd)
        if (not stat.S_ISREG(meta.st_mode) or meta.st_mode&0o077 or meta.st_size>1024*1024
                or meta.st_uid not in {0,os.geteuid()}):
            raise ValueError('Private bounded regular configuration required')
        with os.fdopen(fd,'rb') as stream:
            fd=None
            return json.loads(stream.read())
    finally:
        if fd is not None:os.close(fd)


def digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def _owned(pod,replicas,deployments):
    ref=next((r for r in pod['metadata'].get('ownerReferences',[]) if r.get('controller') and r['kind']=='ReplicaSet'),None)
    rs=replicas.get(ref['name']) if ref else None
    dr=next((r for r in (rs or {}).get('metadata',{}).get('ownerReferences',[]) if r.get('controller') and r['kind']=='Deployment'),None)
    deployment=deployments.get(dr['name']) if dr else None
    annotations=(deployment or {}).get('metadata',{}).get('annotations',{})
    if (not rs or rs['metadata']['uid']!=ref['uid'] or not deployment
            or deployment['metadata']['uid']!=dr['uid']
            or annotations.get('meta.helm.sh/release-name')!='cityverse'
            or annotations.get('meta.helm.sh/release-namespace')!='free5gc-onprem'):
        raise ValueError('Protected native NF is not owned by the cityverse Helm release')


def _scope(get):
    namespace=get('namespace','free5gc-onprem')
    if namespace['metadata'].get('labels',{}).get('cityverse.io/platform')!='kubeadm':
        raise ValueError('Native teardown namespace owner differs')
    pods=get('pods')['items'];nodes=get('nodes')['items']
    replicas={x['metadata']['name']:x for x in get('replicasets')['items']}
    deployments={x['metadata']['name']:x for x in get('deployments')['items']}
    protected=[];pins={}
    for role in ('amf','smf','pcf','embb','urllc','mmtc','v2x'):
        container=role if role in ('amf','smf','pcf') else 'upf-'+role
        matches=[(p,c) for p in pods for c in p['spec']['containers'] if c['name']==container]
        if len(matches)!=1:raise ValueError('Exactly one protected native NF required')
        pod,c=matches[0];_owned(pod,replicas,deployments)
        statuses=[s for s in pod.get('status',{}).get('containerStatuses',[]) if s['name']==container]
        if (pod['metadata'].get('deletionTimestamp') or pod.get('status',{}).get('phase')!='Running'
                or len(statuses)!=1 or statuses[0].get('ready') is not True
                or not statuses[0].get('state',{}).get('running') or not statuses[0].get('containerID')
                or '@sha256:' not in c['image']):
            raise ValueError('Protected native NF is not ready with a pinned image')
        status=statuses[0]
        protected.append(dict(role=role,pod_name=pod['metadata']['name'],container_name=container,
                              process_pid=1,process_identity='host_cri' if role=='smf' else 'container_proc'))
        pins[role]=dict(pod_name=pod['metadata']['name'],pod_uid=pod['metadata']['uid'],container=container,
                       image=c['image'],container_id=status['containerID'],node_name=pod['spec']['nodeName'])
    node_names={p['node_name'] for p in pins.values()}
    node_pins={n['metadata']['name']:dict(uid=n['metadata']['uid'],boot_id=n['status']['nodeInfo']['bootID'],
              runtime=n['status']['nodeInfo']['containerRuntimeVersion']) for n in nodes if n['metadata']['name'] in node_names}
    if set(node_pins)!=node_names:raise ValueError('Protected native node census incomplete')
    return namespace,protected,pins,node_pins


def compile_configuration(*,get,active,upf_pins,upf_evidence,profile,state_directory,smf_origin,local_boot_id,smf_token_file=None,registry_read=None,auth=None):
    default_auth_source=None
    if auth is None:
        auth={role:{'auth_mode':'none'} for role in ('amf','smf','pcf')}
    if not isinstance(auth,dict) or set(auth)!={'amf','smf','pcf'}:
        raise ValueError('Explicit standard SBI authentication for AMF, SMF and PCF required')
    namespace,protected,pins,node_pins=_scope(get)
    if active.get('complete') is not True or active.get('sessions') or not active.get('smf_boot_epoch'):
        raise ValueError('Complete current native zero inventory required for commissioning')
    endpoints={};cm_pins={};service_pins={}
    for role in ('amf','smf','pcf'):
        cmname='smf-config' if role=='smf' else 'cityverse-free5gc-'+role+'-configmap'
        cm=get('configmap',cmname)
        text=cm['data'][role+'cfg.yaml'];sbi=yaml.safe_load(text)['configuration']['sbi']
        service=get('service',sbi['registerIPv4']);selector=service['spec'].get('selector',{})
        pod=get('pod',pins[role]['pod_name'])
        if not selector or any(pod['metadata'].get('labels',{}).get(k)!=v for k,v in selector.items()):
            raise ValueError('Standard SBI Service does not select the protected NF')
        port=next((p['port'] for p in service['spec']['ports'] if p.get('targetPort',p['port'])==sbi['port']),None)
        if port is None:raise ValueError('Exact standard SBI Service port required')
        authority=auth[role]
        if not isinstance(authority,dict) or set(authority)-{'auth_mode','token_file'} or authority.get('auth_mode') not in ('none','bearer'):
            raise ValueError('Explicit bounded standard SBI authentication required')
        if authority['auth_mode']=='none' and set(authority)!={'auth_mode'}:
            raise ValueError('Unauthenticated standard SBI must not carry a credential reference')
        if authority['auth_mode']=='bearer':
            token=Path(authority.get('token_file',''))
            if (not token.is_absolute() or token.is_symlink() or not token.is_file() or token.stat().st_mode&0o077
                    or (smf_token_file is not None and token.resolve()==Path(smf_token_file).resolve())):
                raise ValueError('Separate private standard SBI credential required; QER token cannot substitute')
        endpoint={'origin':str(sbi['scheme'])+'://'+service['spec']['clusterIP']+':'+str(port),**authority}
        SbiEndpoint(endpoint['origin'],endpoint['auth_mode'],(lambda:'configured-private-reference') if authority['auth_mode']=='bearer' else None)
        endpoints[role]=endpoint
        cm_pins[cmname]=dict(uid=cm['metadata']['uid'],resource_version=cm['metadata']['resourceVersion'],data_sha256=digest(cm['data']))
        service_pins[service['metadata']['name']]=dict(uid=service['metadata']['uid'],spec_sha256=digest(service['spec']))
    if default_auth_source is not None:
        cm=default_auth_source
        cm_pins[cm['metadata']['name']]=dict(uid=cm['metadata']['uid'],resource_version=cm['metadata']['resourceVersion'],data_sha256=digest(cm['data']))
    smf_node=pins['smf']['node_name'];node=node_pins[smf_node]
    if node['boot_id']!=local_boot_id:raise ValueError('SMF host CRI must use this exact native host boot')
    host=dict(node_name=smf_node,node_uid=node['uid'],runtime_version=node['runtime'])
    HostCriBinding(**host)
    upfs=[]
    logical_targets={'upf-embb':'embb','upf-urllc':'urllc','upf-mmtc':'mmtc','upf-v2x':'v2x'}
    if set(upf_pins)!=set(logical_targets):raise ValueError('Exact baseline UPF target set required')
    for target,pin in upf_pins.items():
        service=get('service',target+'-evidence')
        selector=service['spec'].get('selector',{})
        pod=get('pod',pins[logical_targets[target]]['pod_name'])
        expected_origin='http://'+service['spec']['clusterIP']+':9081'
        if (not selector or any(pod['metadata'].get('labels',{}).get(k)!=v for k,v in selector.items())
                or not any(p.get('port')==9081 and p.get('targetPort',9081)==9081 for p in service['spec']['ports'])
                or upf_evidence[target]!=expected_origin):
            raise ValueError('Exact protected UPF evidence Service required')
        service_pins[service['metadata']['name']]=dict(uid=service['metadata']['uid'],spec_sha256=digest(service['spec']))
        upfs.append(dict(logical_target=logical_targets[target],census_target_id=target,native_upf_id=pin['native_upf_id'],node_ip=pin['node_ip'],
                         evidence_origin=upf_evidence[target],current_session_target_id=target))
    if len(upfs)!=4:raise ValueError('Four exact original native UPF bindings required')
    for row in upfs:UpfReadBinding(**row)
    for row in protected:ProtectedNf(**row)
    value=dict(schema='owned-native-teardown-configuration/v1',
               native=dict(journal_file=str(Path(state_directory)/'native-teardown.sqlite3'),**{r+'_sbi':endpoints[r] for r in endpoints}),
               smf_read=dict(origin=smf_origin),amf_read=endpoints['amf'],pcf_read=endpoints['pcf'],
               upfs=upfs,protected_nfs=protected,host_cri=host)
    if registry_read is not None:
        if set(registry_read)-{'token_file'}!={'origin'}:raise ValueError('Exact private commissioned registry binding required')
        SbiEndpoint(registry_read['origin'],'none')
        value['registry_read']={'origin':registry_read['origin']}
    proof=dict(schema='cityverse.native-teardown-configuration-pins/v1',observed_at=time.time(),
               namespace_uid=namespace['metadata']['uid'],pods=pins,nodes=node_pins,configmaps=cm_pins,services=service_pins,
               smf_boot_epoch=active['smf_boot_epoch'],upf_epochs=sorted((r['node_ip'],r['upf_id'],r['upf_epoch']) for r in active['upfs']),
               current_device_profile_sha256=digest(profile),configuration_sha256=digest(value),session_proof=False)
    return value,proof


def validate_configuration(*,get,config,proof,active,profile,clock=None):
    now=time.time() if clock is None else clock
    if (proof.get('schema')!='cityverse.native-teardown-configuration-pins/v1'
            or proof.get('session_proof') is not False or not 0<=now-proof['observed_at']<=300
            or digest(config)!=proof['configuration_sha256'] or digest(profile)!=proof['current_device_profile_sha256']):
        raise ValueError('Native teardown configuration pin/profile/clock changed')
    namespace,_,pins,nodes=_scope(get)
    if namespace['metadata']['uid']!=proof['namespace_uid'] or pins!=proof['pods'] or nodes!=proof['nodes']:
        raise ValueError('Native teardown protected Pod/node identity changed')
    for name,pin in proof['configmaps'].items():
        value=get('configmap',name)
        if dict(uid=value['metadata']['uid'],resource_version=value['metadata']['resourceVersion'],data_sha256=digest(value['data']))!=pin:
            raise ValueError('Native teardown configuration source changed')
    for name,pin in proof['services'].items():
        value=get('service',name)
        if dict(uid=value['metadata']['uid'],spec_sha256=digest(value['spec']))!=pin:
            raise ValueError('Native teardown standard SBI Service changed')
    if (active.get('complete') is not True or active.get('sessions') or active.get('smf_boot_epoch')!=proof['smf_boot_epoch']
            or sorted((r['node_ip'],r['upf_id'],r['upf_epoch']) for r in active['upfs'])!=[tuple(r) for r in proof['upf_epochs']]):
        raise ValueError('Native teardown original SMF/UPF epoch or empty startup scope changed')
    return True


def bind_environment(directory,environment,*,get,active,profile):
    """Fail closed before process launch, then pass the exact private seal."""
    directory=Path(directory)
    manifest=private_json(directory/'pins.json')
    for name in ('native-teardown.json','native-teardown-pins.json'):
        # private_json checks file identity/permissions before hashing/using it.
        private_json(directory/name)
        if hashlib.sha256((directory/name).read_bytes()).hexdigest()!=manifest.get(name):
            raise ValueError('Native teardown compiled file SHA256 differs')
    path=directory/'native-teardown.json'
    config=private_json(path);proof=private_json(directory/'native-teardown-pins.json')
    validate_configuration(get=get,config=config,proof=proof,active=active,profile=profile)
    from backend.onprem.runtime.owned_native_teardown_adapter import configured_owned_native_teardown_factory
    from types import SimpleNamespace
    values={'CITYVERSE_ONPREM_NATIVE_TEARDOWN_CONFIG_FILE':str(path),
            'CITYVERSE_ONPREM_NATIVE_TEARDOWN_CONFIG_SHA256':hashlib.sha256(path.read_bytes()).hexdigest()}
    if not callable(configured_owned_native_teardown_factory(SimpleNamespace(),values)):
        raise ValueError('Native teardown consumer composition is unavailable')
    environment.update(values)
    return values
