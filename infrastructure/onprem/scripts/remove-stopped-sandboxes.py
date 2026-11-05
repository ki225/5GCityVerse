#!/usr/bin/env python3
"""Remove only stopped CRI sandboxes pinned by a retained project Pod inventory."""
import argparse,json,re,subprocess,time
from pathlib import Path

def clean(kubeconfig,context,inventory,apply=False,run=subprocess.run,gc_wait_seconds=15):
    def command(args):
        p=run(args,capture_output=True,text=True,timeout=45)
        if p.returncode:raise RuntimeError('Scoped sandbox command failed: '+args[0])
        return json.loads(p.stdout) if p.stdout.strip() else None
    data=json.loads(Path(inventory).read_text())
    if data.get('kind')!='List' or not isinstance(data.get('items'),list) or len(data['items'])>1000:
        raise ValueError('Expected retained kubectl Pod List, maximum1000 items')
    pins={}
    for pod in data['items']:
        m=pod['metadata'];namespace=m['namespace'];uid=m['uid'];name=m['name']
        if namespace not in {'free5gc-onprem','cityverse-device-canary'} or not re.fullmatch(r'[a-f0-9-]{36}',uid):
            raise ValueError('Foreign Pod inventory')
        if uid in pins:raise ValueError('Duplicate Pod identity')
        pins[uid]=(namespace,name)
    k=['kubectl','--kubeconfig',str(kubeconfig),'--context',context]
    def absent():
        for ns in {'free5gc-onprem','cityverse-device-canary'}:
            if command(k+['get','namespace',ns,'--ignore-not-found','-o','json']):
                raise ValueError('Project namespace still exists')
    absent()
    cri=['crictl','--runtime-endpoint','unix:///run/containerd/containerd.sock']
    def gone(sandbox_id):
        return all(row['id']!=sandbox_id for row in command(cri+['pods','-o','json'])['items'])
    def gone_after_gc(sandbox_id):
        deadline=time.monotonic()+gc_wait_seconds
        while not gone(sandbox_id):
            if time.monotonic()>=deadline:return False
            time.sleep(.5)
        return True
    removed=[]
    for pod in command(cri+['pods','-o','json'])['items']:
        m=pod['metadata']
        if m.get('namespace') not in {'free5gc-onprem','cityverse-device-canary'}:continue
        if pins.get(m['uid'])!=(m['namespace'],m['name']) or pod['state']!='SANDBOX_NOTREADY':
            raise ValueError('Unpinned or running project sandbox; refusing removal')
        try:
            inspected=command(cri+['inspectp',pod['id']])['status']
        except RuntimeError:
            if gone_after_gc(pod['id']):continue  # Concurrent kubelet GC completed the same scoped deletion.
            raise
        if inspected['id']!=pod['id'] or inspected['metadata']!=m or inspected['state']!='SANDBOX_NOTREADY':
            raise ValueError('Sandbox identity changed')
        absent()
        if apply:
            p=run(cri+['rmp',pod['id']],capture_output=True,text=True,timeout=45)
            if p.returncode and not gone_after_gc(pod['id']):raise RuntimeError('Exact sandbox removal failed; sandbox still present: '+p.stderr[-800:])
        removed.append(pod['id'])
    return {'pinned_pods':len(pins),'matched_stopped_sandboxes':len(removed),'applied':apply}

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--kubeconfig',required=True,type=Path)
    p.add_argument('--context',required=True);p.add_argument('--pod-inventory',required=True,type=Path)
    p.add_argument('--apply',action='store_true');a=p.parse_args()
    print(json.dumps(clean(a.kubeconfig,a.context,a.pod_inventory,a.apply)))
if __name__=='__main__':main()
