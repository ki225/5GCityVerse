"""One disposable K8s Pod verifies the production persistent HTTP adapter."""
from __future__ import annotations

import argparse
from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from backend.onprem.runtime.traffic_manager import manager_container
from backend.onprem.traffic.transports.manager import TrafficManagerTransport
from backend.onprem.policy.errors import PolicyBlocked


def run(args):
    name = 'n6-manager-smoke-' + uuid4().hex[:12]
    namespace = args.namespace
    def kubectl(*argv, body=None, timeout=10):
        return subprocess.run(['kubectl', '--kubeconfig', args.kubeconfig, '--context', args.context,
            '-n', namespace, '--request-timeout=8s', *argv], input=json.dumps(body) if body else None,
            capture_output=True, text=True, check=False, timeout=timeout)
    container = manager_container({'name': 'traffic', 'imagePullPolicy': 'Never',
        'securityContext': {'runAsNonRoot': True, 'runAsUser': 1337, 'allowPrivilegeEscalation': False,
                            'readOnlyRootFilesystem': True, 'capabilities': {'drop': ['ALL']}},
        'resources': {'requests': {'cpu': '10m', 'memory': '16Mi'}, 'limits': {'memory': '64Mi'}},
        'volumeMounts': [{'name': 'tmp', 'mountPath': '/tmp'}]}, image=args.image)
    manifest = {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': name, 'namespace': namespace,
                'labels': {'cityverse.io/test': 'traffic-manager-smoke'}},
                'spec': {'restartPolicy': 'Never', 'automountServiceAccountToken': False,
                         'containers': [container], 'volumes': [{'name': 'tmp', 'emptyDir': {'sizeLimit': '64Mi'}}]}}
    result = {'scope': 'k8s-manager-adapter-smoke', 'image': args.image, 'passed': False,
              'ueAllocated': 0, 'aiInvoked': False, 'podRemoved': False}
    transport = TrafficManagerTransport()
    uid = None
    try:
        created = kubectl('create', '-f', '-', '-o', 'json', body=manifest)
        if created.returncode:
            raise RuntimeError('Disposable manager Pod creation failed')
        uid = json.loads(created.stdout)['metadata']['uid']
        ready = kubectl('wait', '--for=condition=Ready', 'pod/'+name, '--timeout=45s', timeout=50)
        if ready.returncode:
            raise RuntimeError('Disposable manager Pod readiness failed')
        pod = json.loads(kubectl('get', 'pod', name, '-o', 'json').stdout)
        if pod['metadata']['uid'] != uid:
            raise RuntimeError('Disposable Pod UID changed')
        latencies = []
        for _ in range(20):
            started = time.monotonic()
            raw = transport.execute('identity', pod, timeout=2, maximum=128)
            assert raw.startswith('IDENTITYv1 ') and raw.endswith('\n')
            latencies.append(time.monotonic()-started)
        entries = list(transport._connections.values())
        assert len(entries) == 1 and entries[0][1] is not None and entries[0][1].sock is not None
        foreign = deepcopy(pod)
        foreign['metadata']['uid'] = str(uuid4())
        try:
            transport.execute('identity', foreign, timeout=2, maximum=128)
        except PolicyBlocked:
            result['foreignPodRejected'] = True
        else:
            raise RuntimeError('Foreign Pod identity accepted')
        after = json.loads(kubectl('get', 'pod', name, '-o', 'json').stdout)
        assert after['metadata']['uid'] == uid
        assert after['status']['containerStatuses'][0]['containerID'] == pod['status']['containerStatuses'][0]['containerID']
        result.update(passed=True, connectionCount=1, samples=20,
            medianSeconds=sorted(latencies)[10], p95Seconds=sorted(latencies)[18])
    finally:
        transport.close()
        if uid is not None:
            observed = kubectl('get', 'pod', name, '-o', 'json')
            if observed.returncode == 0 and json.loads(observed.stdout)['metadata']['uid'] == uid:
                removed = kubectl('delete', 'pod', name, '--wait=true', '--timeout=20s', timeout=25)
                result['podRemoved'] = removed.returncode == 0
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2)+'\n')
    if not result['passed'] or not result['podRemoved']:
        raise RuntimeError('K8s manager smoke incomplete')
    print(json.dumps(result))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--image', required=True)
    parser.add_argument('--kubeconfig', required=True)
    parser.add_argument('--context', required=True)
    parser.add_argument('--namespace', required=True)
    parser.add_argument('--output', required=True, type=Path)
    run(parser.parse_args())
