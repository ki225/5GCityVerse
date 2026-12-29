"""Remove exactly the cluster and network resources of one B commission."""
import argparse
import json
from pathlib import Path
import stat
import subprocess
import time

from backend.onprem.operations.deployment.commission_city import Cluster, OWNER, ROOT
from backend.onprem.core.config_files import NETWORK_NAMESPACE, require


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--state-dir', required=True, type=Path)
    p.add_argument('--kubeconfig', required=True, type=Path)
    p.add_argument('--apply', action='store_true')
    a = p.parse_args()
    state = a.state_dir.resolve(strict=True)
    owner = json.loads((state/'ownership.json').read_bytes())
    kube = Cluster(a.kubeconfig,owner['context'],owner['namespace'])
    ns = kube.get('Namespace',owner['namespace'])
    receipt_path = state/'namespace.json'
    if receipt_path.exists():
        receipt = json.loads(receipt_path.read_bytes())
        require(kube.get('Namespace','kube-system')['metadata']['uid'] == receipt['clusterUid'],
                'Kubernetes cluster identity changed')
        require(ns is None or ns['metadata']['uid'] == receipt['uid'], 'Namespace identity changed')
    def remove(kind, name, resource_path, obj):
        if obj is None:
            return
        require(obj['metadata'].get('labels',{}).get(OWNER) == owner['id'], f'Foreign {kind}/{name}')
        uid = obj['metadata']['uid']
        print(f'{"Remove" if a.apply else "Would remove"} {kind}/{name} uid={uid}',flush=True)
        if a.apply:
            kube.call(['delete','--raw',resource_path,'-f','-'], dict(apiVersion='v1',kind='DeleteOptions',
                      preconditions=dict(uid=uid),propagationPolicy='Foreground'))
            deadline = time.monotonic()+150
            while time.monotonic()<deadline:
                observed = kube.get(kind,name)
                if observed is None or observed['metadata']['uid'] != uid:
                    return
                time.sleep(1)
            raise ValueError('Timed out waiting for deletion of '+kind+'/'+name)
    require(owner['namespace'] == NETWORK_NAMESPACE, 'Unexpected namespace')
    remove('Namespace', owner['namespace'], '/api/v1/namespaces/'+owner['namespace'], ns)
    pv = kube.get('PersistentVolume','cityverse-mongodb')
    if pv and pv['metadata'].get('labels',{}).get(OWNER) == owner['id']:
        require(pv['spec'].get('local',{}).get('path') == str(state/'mongodb'), 'Volume directory changed')
        remove('PersistentVolume','cityverse-mongodb','/api/v1/persistentvolumes/cityverse-mongodb',pv)
    sc = kube.get('StorageClass','cityverse-local')
    if sc and sc['metadata'].get('labels',{}).get(OWNER) == owner['id']:
        volumes = kube.call(['get','pv','-o','json'])['items']
        require(not any(v['spec'].get('storageClassName') == 'cityverse-local' and
                    v['metadata'].get('labels',{}).get(OWNER) != owner['id'] for v in volumes),
                'Other volumes use the storage class')
        remove('StorageClass','cityverse-local','/apis/storage.k8s.io/v1/storageclasses/cityverse-local',sc)
    if (state/'links.json').is_file():
        print('Host links recorded for cleanup:', json.loads((state/'links.json').read_bytes())['links'])
        if a.apply:
            subprocess.run(['bash',str(ROOT/'infrastructure/onprem/scripts/remove-host-network.sh'),
                '--kubeconfig',str(a.kubeconfig),'--context',owner['context'],
                '--owned-links-file',str(state/'links.json'),'--apply'],check=True)
    directory = state / 'managed-qos'
    if directory.is_dir() and not directory.is_symlink():
        socket_path = directory / 'smf.sock'
        if socket_path.exists():
            require(stat.S_ISSOCK(socket_path.lstat().st_mode), 'Unexpected file at the SMF socket path')
            print('Remove SMF socket' if a.apply else 'Would remove SMF socket', socket_path)
            if a.apply:
                socket_path.unlink()
        if a.apply and not any(directory.iterdir()):
            directory.rmdir()
    print('Private installation records, artifacts and databases retained at', state)


if __name__ == '__main__':
    main()
