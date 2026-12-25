"""Provision cluster runtime inputs outside the Helm chart; never launch UEs.

The chart owns NF workloads. This operator command owns private credentials,
the existing stdlib UPF exporter source, retained local storage prerequisites
and the existing AF callback deployment helper. Secret values never print.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import socket
import base64
import re
import stat
import sys
from pathlib import Path

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[4]))

from backend.onprem.core.config_files import NETWORK_NAMESPACE

def ue_credentials_source(explicit, state_directory):
    """Use the exact backend credential source, never generate new keys."""
    if explicit is not None:
        return explicit
    arguments=state_directory/'backend-arguments.json'
    if arguments.exists():
        values=json.loads(arguments.read_text())
        if not isinstance(values,list) or values.count('--credentials')!=1:
            raise RuntimeError('Backend arguments must name one credential source')
        index=values.index('--credentials')
        if index+1>=len(values) or not isinstance(values[index+1],str):
            raise RuntimeError('Backend credential source is incomplete')
        return Path(values[index+1])
    return Path(__file__).resolve().parents[4]/'.cache/kubeadm-lab/groups.json'


def commission_ue_credentials(source,namespace,call,create):
    """Seed the four already-commissioned subscriber groups into the UE mount."""
    if not source.is_absolute() or source.is_symlink():
        raise RuntimeError('UE credential source must be an absolute regular private file')
    fd=os.open(source,os.O_RDONLY|os.O_NOFOLLOW)
    try:
        info=os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
            raise RuntimeError('UE credential source must be a private regular file')
        with os.fdopen(fd,'r',encoding='utf-8',closefd=False) as stream:
            text=stream.read(65537)
        if len(text)>65536:raise RuntimeError('UE credential source exceeds its bound')
        groups=json.loads(text)
    finally:os.close(fd)
    if (not isinstance(groups,list) or len(groups)!=4 or any(
            not isinstance(g,dict) or set(g)!={'key','opc'} or any(
                not isinstance(g[k],str) or re.fullmatch(r'[0-9a-fA-F]{32}',g[k]) is None
                for k in ('key','opc')) for g in groups)):
        raise RuntimeError('Four commissioned subscriber credential groups are required')
    raw=call(['-n',namespace,'get','secret','cityverse-ue-credentials','--ignore-not-found','-o','json'])
    if raw.strip():
        existing=json.loads(raw)
        if existing.get('metadata',{}).get('labels',{}).get('app.kubernetes.io/part-of')!='cityverse':
            raise RuntimeError('Existing UE credential Secret has foreign ownership')
        try:current=json.loads(base64.b64decode(existing['data']['groups.json'],validate=True))
        except (KeyError,ValueError,TypeError):
            raise RuntimeError('Existing UE credential Secret has an invalid contract') from None
        if current!=groups:
            raise RuntimeError('Existing UE credential Secret differs; explicit reconciliation is required')
        return {'configured':True,'existing':True,'group_count':4}
    create({'apiVersion':'v1','kind':'Secret','metadata':{'name':'cityverse-ue-credentials','namespace':namespace,
           'labels':{'app.kubernetes.io/part-of':'cityverse'}},'type':'Opaque',
           'stringData':{'groups.json':json.dumps(groups,separators=(',',':'))}})
    return {'configured':True,'existing':False,'group_count':4}


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--kubeconfig',default=Path('/etc/kubernetes/admin.conf'),type=Path)
    p.add_argument('--context')
    p.add_argument('--namespace',default=NETWORK_NAMESPACE,choices=[NETWORK_NAMESPACE])
    p.add_argument('--node',default=socket.gethostname())
    p.add_argument('--state-directory',default=Path('/var/lib/cityverse/operator-native'),type=Path)
    p.add_argument('--ue-credentials-source',type=Path,help='Same private groups.json used by the backend; defaults to backend-arguments.json --credentials')
    p.add_argument('--callback-pcf-ip')
    p.add_argument('--callback-pcf-port',type=int,default=8080)
    p.add_argument('--provision-mongo-pv',action='store_true',help='Only when Helm localStorage.mongodb.enabled is false')
    p.add_argument('--mongo-data-directory', type=Path, default=Path('/var/lib/cityverse-mongodb'))
    p.add_argument('--smf-state-directory', type=Path, default=Path('/var/lib/cityverse/smf-intent-state'))
    p.add_argument('--unbound-pv-owner', help='Commission identity for a fresh script-owned local PV awaiting its claim')
    p.add_argument('--apply',action='store_true')
    a=p.parse_args(argv)
    if os.geteuid()!=0 or not a.kubeconfig.is_absolute() or not a.state_directory.is_absolute():
        p.error('Root and explicit absolute kubeconfig/private state directory are required')
    if a.state_directory.is_symlink():p.error('Private state directory cannot be a symlink')
    a.state_directory.mkdir(parents=True,exist_ok=True,mode=0o700)
    if a.state_directory.stat().st_mode & 0o077:p.error('Private state directory must have mode 0700')
    if not a.context:
        a.context=subprocess.run(['kubectl','--kubeconfig',str(a.kubeconfig),'config','current-context'],capture_output=True,text=True,check=True,timeout=10).stdout.strip()
    k=['kubectl','--kubeconfig',str(a.kubeconfig),'--context',a.context]
    def call(args,value=None):
        r=subprocess.run(k+args,input=None if value is None else json.dumps(value),text=True,capture_output=True,timeout=30)
        if r.returncode:raise RuntimeError('Prerequisite Kubernetes command failed: '+r.stderr[-800:])
        return r.stdout
    def apply(obj):
        if a.apply:call(['apply','-f','-'],obj)
    raw=call(['get','namespace',a.namespace,'--ignore-not-found','-o','json'])
    if raw.strip():
        ns=json.loads(raw)
        if ns['metadata'].get('labels',{}).get('cityverse.io/platform')!='kubeadm':
            raise RuntimeError('Existing namespace is not commissioned for this runtime')
    else:apply({'apiVersion':'v1','kind':'Namespace','metadata':{'name':a.namespace,'labels':{'cityverse.io/platform':'kubeadm'}}})
    node=json.loads(call(['get','node',a.node,'-o','json']))
    if node['metadata'].get('labels',{}).get('kubernetes.io/hostname')!=a.node:raise RuntimeError('Exact node hostname label required')
    def create_ue_secret(value):
        # Server-side create is atomic: a racing foreign writer cannot be
        # overwritten after our absent read, including on repeated bootstrap.
        if a.apply:
            try:call(['create','-f','-'],value)
            except RuntimeError:
                raise RuntimeError('UE credential Secret create failed; existing objects were not overwritten') from None
    ue_credentials=commission_ue_credentials(ue_credentials_source(a.ue_credentials_source,a.state_directory),a.namespace,call,create_ue_secret)
    source=Path(__file__).resolve().parents[2]/'operations/collectors/upf.py'
    raw=source.read_text(encoding='utf-8');tc_raw=(source.parent/'tc_stats.py').read_text(encoding='utf-8')
    revision=hashlib.sha256((raw+tc_raw).encode()).hexdigest()  # tc exporter source rides in both Pods
    apply({'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'cityverse-upf-collector-source','namespace':a.namespace,'labels':{'app.kubernetes.io/part-of':'cityverse'}},'data':{'onprem__operations__collectors__upf.py':raw}})
    ran_source=source.parents[2]/'api/network/evidence_endpoint.py'
    ran_raw=ran_source.read_text(encoding='utf-8')
    ran_revision=hashlib.sha256((ran_raw+tc_raw).encode()).hexdigest()
    apply({'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'cityverse-ran-evidence-source','namespace':a.namespace,'labels':{'app.kubernetes.io/part-of':'cityverse'}},'data':{'onprem__api__network__evidence_endpoint.py':ran_raw}})
    apply({'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'cityverse-tc-exporter-source','namespace':a.namespace,'labels':{'app.kubernetes.io/part-of':'cityverse'}},'data':{'tc_stats.py':tc_raw}})
    scraw=call(['get','storageclass','cityverse-local','--ignore-not-found','-o','json'])
    if scraw.strip():
        sc=json.loads(scraw)
        if sc['provisioner']!='kubernetes.io/no-provisioner' or sc['volumeBindingMode']!='WaitForFirstConsumer':raise RuntimeError('Local StorageClass contract differs')
    else:apply({'apiVersion':'storage.k8s.io/v1','kind':'StorageClass','metadata':{'name':'cityverse-local'},'provisioner':'kubernetes.io/no-provisioner','volumeBindingMode':'WaitForFirstConsumer','reclaimPolicy':'Retain'})
    data=a.mongo_data_directory
    if not data.is_absolute() or data.resolve() != data:raise RuntimeError('Canonical absolute MongoDB directory required')
    if data.is_symlink():raise RuntimeError('MongoDB data path cannot be a symlink')
    if not data.exists() and a.apply:
        data.mkdir(mode=0o2775);os.chown(data,1001,1001)
    pv={'apiVersion':'v1','kind':'PersistentVolume','metadata':{'name':'cityverse-mongodb','labels':{'app.kubernetes.io/part-of':'cityverse'}},'spec':{'capacity':{'storage':'10Gi'},'volumeMode':'Filesystem','accessModes':['ReadWriteOnce'],'persistentVolumeReclaimPolicy':'Retain','storageClassName':'cityverse-local','local':{'path':str(data)},'claimRef':{'apiVersion':'v1','kind':'PersistentVolumeClaim','namespace':a.namespace,'name':'datadir-mongodb-0'},'nodeAffinity':{'required':{'nodeSelectorTerms':[{'matchExpressions':[{'key':'kubernetes.io/hostname','operator':'In','values':[a.node]}]}]}}}}
    old=call(['get','pv','cityverse-mongodb','--ignore-not-found','-o','json'])
    if old.strip():
        existing=json.loads(old);s=existing['spec']
        unbound = (a.unbound_pv_owner and existing['metadata'].get('labels',{}).get('cityverse.io/commission-owner') == a.unbound_pv_owner
                   and not s.get('claimRef') and existing.get('status',{}).get('phase') in ('Available','Pending'))
        if (s.get('local',{}).get('path') != str(data) or s.get('persistentVolumeReclaimPolicy') != 'Retain'
                or not (unbound or s.get('claimRef',{}).get('namespace') == a.namespace)):
            raise RuntimeError('Existing MongoDB PV ownership differs')
    elif a.provision_mongo_pv:apply(pv)
    state=a.smf_state_directory
    if not state.is_absolute() or state.resolve() != state:raise RuntimeError('Canonical absolute SMF directory required')
    if state.is_symlink():raise RuntimeError('SMF state path cannot be a symlink')
    if a.apply:
        state.mkdir(parents=True,exist_ok=True,mode=0o700)
        # The SMF image runs as distroless nonroot and creates its selection journal here.
        os.chown(state,65532,65532,follow_symlinks=False)
    if a.callback_pcf_ip:
        from backend.onprem.operations.deployment.policy_callback import objects
        directory=Path('/var/lib/cityverse-af-callback')
        if directory.is_symlink():raise RuntimeError('Callback data path cannot be a symlink')
        if not directory.exists() and a.apply:directory.mkdir(mode=0o770);os.chown(directory,1337,1337)
        if not 1 <= a.callback_pcf_port <= 65535:p.error('Invalid PCF service port')
        for obj in objects(a.callback_pcf_ip,a.namespace,a.node,'http://'+a.callback_pcf_ip+':'+str(a.callback_pcf_port)+'/npcf-policyauthorization/v1'):apply(obj)
    report={'namespace':a.namespace,'node':a.node,'applied':a.apply,'upf_source_sha256':revision,'ran_source_sha256':ran_revision,'runtime_values':{'nativeRuntime':{'enabled':True,'upfEvidence':{'sourceRevision':revision},'ranEvidence':{'sourceRevision':ran_revision}}},'private_state_directory':str(a.state_directory),'retained_mongo_path':str(data),'callback_configured':bool(a.callback_pcf_ip),'no_ue_or_traffic':True}
    report['ue_credentials']=ue_credentials
    output=a.state_directory/'bootstrap-values.json'
    if a.apply:
        output.write_text(json.dumps(report['runtime_values'],indent=2)+'\n');output.chmod(0o600)
        proof=a.state_directory/'bootstrap-report.json';proof.write_text(json.dumps(report,indent=2));proof.chmod(0o600)
    print(json.dumps(report))


if __name__=='__main__':raise SystemExit(main())
