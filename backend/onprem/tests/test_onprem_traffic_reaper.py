"""Template contract only; actual PID1 orphan behavior has separate Docker evidence."""
from copy import deepcopy
from pathlib import Path
import runpy

import pytest

from backend.onprem.runtime.kubeadm import KubeadmDriver, TRAFFIC_IMAGE
from backend.onprem.runtime.ue import SLICES

COMMAND = ['bash', '-c', "trap 'exit 0' TERM INT; while :; do sleep 1 & wait $!; done"]
ROOT = Path(__file__).parents[3]


@pytest.mark.parametrize('slice_name', SLICES)
def test_ue_traffic_reaper_preserves_main_and_network(slice_name):
    shard = {'slice': slice_name, 'credentialGroup': 0, 'supis': ['imsi-208930000000001']}
    disabled = KubeadmDriver('cityverse-kubeadm-lab').pod_manifest(1, 0, shard)
    enabled = KubeadmDriver('cityverse-kubeadm-lab', traffic_enabled=True).pod_manifest(1, 0, shard)
    traffic = enabled['spec']['containers'][-1]
    assert traffic['name'] == 'traffic' and traffic['image'] == TRAFFIC_IMAGE
    assert traffic['command'] == COMMAND
    assert traffic['resources'] == {'requests': {'cpu': '50m', 'memory': '32Mi'}, 'limits': {'memory': '128Mi'}}
    assert traffic['securityContext'] == {'allowPrivilegeEscalation': False, 'readOnlyRootFilesystem': True,
                                         'capabilities': {'drop': ['ALL'], 'add': ['NET_RAW']}}
    restored = deepcopy(enabled)
    restored['spec']['containers'].pop()
    assert restored['spec']['volumes'].pop() == {'name': 'traffic-tmp', 'emptyDir': {'sizeLimit': '16Mi'}}
    assert restored == disabled


@pytest.mark.parametrize('slice_name', SLICES)
def test_n6_traffic_reaper_preserves_main_and_network(slice_name):
    r = runpy.run_path(str(ROOT / 'infrastructure/onprem/kubeadm/runtime.py'))
    original = r['deployment']('n6-' + slice_name, 'upf', r['LOCK']['images']['probe'],
                              ['/bin/sh', '-ec', 'exec sleep infinity'], {})
    enabled = r['add_n6_traffic_worker'](deepcopy(original))
    spec = enabled['spec']['template']['spec']
    traffic = spec['containers'][-1]
    assert traffic['name'] == 'traffic' and traffic['image'] == TRAFFIC_IMAGE
    assert traffic['command'] == COMMAND
    assert traffic['resources'] == {'requests': {'cpu': '25m', 'memory': '32Mi'}, 'limits': {'cpu': '1000m', 'memory': '128Mi'}}
    assert traffic['securityContext'] == {'runAsNonRoot': True, 'runAsUser': 1337, 'allowPrivilegeEscalation': False,
                                         'readOnlyRootFilesystem': True, 'capabilities': {'drop': ['ALL']}}
    assert traffic['readinessProbe'] == {'exec': {'command': ['iperf3', '--version']}, 'periodSeconds': 10}
    spec['containers'].pop()
    assert spec['volumes'].pop() == {'name': 'traffic-tmp', 'emptyDir': {'sizeLimit': '32Mi'}}
    assert enabled == original
