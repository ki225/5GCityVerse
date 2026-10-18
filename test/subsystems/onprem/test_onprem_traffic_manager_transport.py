"""Necessary control transport and provider integration regression cases."""
import base64
import asyncio
from copy import deepcopy
import hashlib
import json
from types import SimpleNamespace

import pytest

from backend.onprem.policy.errors import PolicyBlocked
from backend.onprem.runtime.traffic_manager import manager_container, traffic_image, LEGACY_TRAFFIC_IMAGE
from backend.onprem.traffic.transports.manager import TrafficManagerTransport, configured_manager_transport
from backend.onprem.runtime.errors import RoundRuntimeBlocked
from backend.onprem.traffic.batch import parse_detached_response
from test.subsystems.onprem.test_onprem_detached_read_transport import selected_reservation, BOOT
from test.subsystems.onprem.test_onprem_round_batch import rig

IMAGE = 'cityverse/traffic-manager@sha256:' + 'd'*64


def pod_fixture():
    _, reservation, selected = selected_reservation(True)
    container = manager_container({'name': 'traffic'}, image=IMAGE)
    return {'metadata': {'uid': selected['podUid'], 'name': selected['pod'], 'namespace': selected['namespace']},
            'spec': {'containers': [container]},
            'status': {'podIP': '10.244.0.10', 'containerStatuses': [dict(name='traffic', ready=True,
                containerID=selected['containerID'], restartCount=selected['restartCount'])]}}, reservation


class Connection:
    def __init__(self, *args, **kwargs):
        self.sock = None
        self.timeout = kwargs['timeout']
        self.calls = []
        self.closed = False
        self.failure = None

    def request(self, method, path, *, body, headers):
        self.calls.append((method, path, json.loads(body)))
        if self.failure:
            raise self.failure

    def getresponse(self):
        raw = b'IDENTITYv1 ' + BOOT.encode() + b' net:[4026532999]\n'
        response = SimpleNamespace(status=200, length=len(raw))
        def read1(size):
            response.length = 0
            return raw
        response.read1 = read1
        return response

    def close(self):
        self.closed = True


def test_persistent_connection_reused_and_failure_never_replays():
    pod, _ = pod_fixture()
    created = []
    def factory(*args, **kwargs):
        connection = Connection(*args, **kwargs)
        created.append(connection)
        return connection
    transport = TrafficManagerTransport(connection_factory=factory)
    for _ in range(2):
        assert transport.execute('identity', pod, timeout=2, maximum=128).startswith('IDENTITYv1 ')
    assert len(created) == 1 and len(created[0].calls) == 2
    created[0].failure = ConnectionResetError('private details')
    with pytest.raises(PolicyBlocked, match='no replay'):
        transport.execute('identity', pod, timeout=2, maximum=128)
    assert len(created) == 1 and len(created[0].calls) == 3 and created[0].closed
    transport.close()


def test_foreign_container_epoch_rejected_before_connection_and_pod_config_is_pinned():
    pod, reservation = pod_fixture()
    pod['status']['containerStatuses'][0]['restartCount'] += 1
    transport = TrafficManagerTransport(connection_factory=lambda *a, **kw: pytest.fail('foreign request dispatched'))
    with pytest.raises(PolicyBlocked, match='epoch changed'):
        transport.execute('status', pod, reservation=reservation, timeout=5, maximum=1024)
    with pytest.raises(ValueError):
        traffic_image({'CITYVERSE_ONPREM_TRAFFIC_MANAGER_IMAGE': 'latest'})
    assert manager_container({'name': 'traffic'}, image=LEGACY_TRAFFIC_IMAGE) == {'name': 'traffic'}
    with pytest.raises(PolicyBlocked):
        configured_manager_transport({'CITYVERSE_ONPREM_TRAFFIC_MANAGER_IMAGE': IMAGE}, detached_enabled=True)


def test_write_timeout_discards_connection_without_replaying():
    pod, reservation = pod_fixture()
    created = []
    def factory(*args, **kwargs):
        connection = Connection(*args, **kwargs)
        connection.failure = TimeoutError('private details')
        created.append(connection)
        return connection
    transport = TrafficManagerTransport(connection_factory=factory)
    with pytest.raises(TimeoutError, match='request deadline'):
        transport.execute('start', pod, reservation=reservation, timeout=8, maximum=1024)
    assert len(created) == 1 and len(created[0].calls) == 1 and created[0].closed


def test_small_cohort_long_workers_use_separate_connection_from_release_and_ready():
    from backend.onprem.traffic.protocol import worker_command, build_jobs
    from test.subsystems.onprem.test_onprem_batch_traffic import binding
    pod, _ = pod_fixture()
    row = binding(0)
    jobs = build_jobs([row], aggregate_kbps=100, offered_by_supi={row['supi']:100})
    created = []
    def factory(*args, **kwargs):
        peer = Connection(*args, **kwargs)
        created.append(peer)
        return peer
    transport = TrafficManagerTransport(connection_factory=factory)
    for mode in ['server','ready','release']:
        argv = worker_command(mode, 'a'*32, jobs if mode != 'ready' else (), epoch=7 if mode=='release' else 0)
        transport.execute_batch(argv, pod, timeout=38 if mode=='server' else 5, maximum=1024)
    assert len(created) == 3
    assert all(peer.calls[0][2]['mode'] == 'batch' for peer in created)


def test_small_cohort_provider_routes_all_control_and_keeps_durable_results(rig):
    original = rig.traffic._run
    seen = []
    # The fixture runner returns synthetic measurement evidence. This test
    # verifies routing and ledger fences, not a live UE or network claim.
    def execute_batch(argv, pod, *, timeout, maximum):
        seen.append(argv[4])
        return original(['exec', pod['metadata']['name'], '-c', 'traffic', '--', *argv], timeout)
    rig.provider.manager_transport = SimpleNamespace(execute_batch=execute_batch)
    for pod in rig.pods:
        pod['status']['containerStatuses'][0].update(containerID='containerd://'+'a'*64,restartCount=0)
    rig.traffic._run = lambda *a, **kw: pytest.fail('small cohort fell back to exec')
    asyncio.run(rig.worker._measure('measuring_baseline'))
    result = rig.ledger.current()
    assert result['actions'][-1]['cleanupVerified'] is True
    assert len(result['measurements']) == 1
    assert {'server','client','ready','client_ready','release','cancel'} <= set(seen)


def test_global_traffic_absence_uses_manager_with_exact_container_fences(rig):
    seen = []
    for pod in rig.pods:
        pod['status']['containerStatuses'][0].update(containerID='containerd://'+'a'*64,restartCount=0)
    def absence(pod):
        seen.append(pod['metadata']['uid'])
        return 'absent'
    rig.provider.manager_transport = SimpleNamespace(absence=absence)
    rig.traffic._run = lambda *a, **kw: pytest.fail('absence check fell back to exec')
    assert rig.resources._traffic_absent(rig.pods) is True
    assert len(seen) == 5 and len(set(seen)) == 5


def test_n6_commission_patch_preserves_nontraffic_fields_and_requires_exact_old_runtime():
    from scripts.onprem.commission_traffic_manager import patch_for, REAPER
    old = {'metadata': {'name': 'n6-embb', 'uid': 'owned', 'resourceVersion': '123'},
           'spec': {'replicas': 1, 'strategy': {'type': 'Recreate'}, 'template': {'spec': {'containers': [
               {'name': 'n6', 'image': 'unrelated'}, {'name': 'traffic', 'image': LEGACY_TRAFFIC_IMAGE,
                'command': REAPER, 'securityContext': {'runAsUser': 1337},
                'resources': {'limits': {'memory': '2Gi'}}, 'volumeMounts': [{'name': 'tmp', 'mountPath': '/tmp'}]}]}}}}
    patch = patch_for(old, IMAGE)
    assert [p['op'] for p in patch] == ['test', 'test', 'test', 'replace']
    replacement = patch[-1]['value']
    for field in ['securityContext', 'resources', 'volumeMounts']:
        assert replacement[field] == old['spec']['template']['spec']['containers'][1][field]
    assert replacement['command'] == ['/usr/local/bin/cityverse-traffic-manager']
    already = deepcopy(old)
    already['spec']['template']['spec']['containers'][1] = replacement
    assert patch_for(already, IMAGE) == []
    changed = deepcopy(old)
    changed['spec']['strategy']['type'] = 'RollingUpdate'
    with pytest.raises(RuntimeError, match='Recreate'):
        patch_for(changed, IMAGE)


@pytest.mark.parametrize('action', ['capability', 'start', 'status', 'release', 'collect', 'cancel'])
@pytest.mark.parametrize('restart', [False, True])
def test_provider_all_actions_use_manager_and_keep_epoch_fences(rig, monkeypatch, action, restart):
    jobs, reservation, selected = selected_reservation(True)
    base = {k: v for k, v in reservation.items() if not k.startswith('selected')}
    snapshot = {'roundId': base['roundId'], 'generation': base['generation']}
    record = dict(executionMode='detached-shard-v1', detachedReservation=base,
                  shardIndex=base['shardIndex'], shardCount=base['shardCount'], token=base['token'])
    monkeypatch.setattr(rig.provider, '_owned', lambda _: True)
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime', lambda: base['createdMonotonic']+1)
    calls = []
    def pod(*args):
        calls.append('pod')
        return {'status': {'containerStatuses': [{'name': 'traffic', 'ready': True,
            'containerID': selected['containerID'], 'restartCount': int(restart and calls.count('pod') == 2)}]}}
    monkeypatch.setattr(rig.provider, '_pod', pod)
    def execute(name, observed, *, reservation, epoch, timeout, maximum):
        calls.append(name)
        sha = hashlib.sha256(json.dumps(reservation, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        prefix = f"{base['token']} {sha}"
        if name == 'capability': return f'CAPABLEv1 {prefix}\n'
        if name == 'start': return f'STARTEDv1 {prefix} 101 202 101 {BOOT} {selected["netns"]}\n'
        if name == 'status': return f'STATUSv1 {base["token"]} LISTENING {sha} 101 202 101 {BOOT} {selected["netns"]} -\n'
        if name == 'release': return f'RELEASEDv1 {prefix} {epoch}\n'
        if name == 'cancel': return f'ABSENTv2 {prefix} {"c"*64}\n'
        raw = 'BATCHv1\tfake\n'
        return f'SEALEDv1 {prefix} {hashlib.sha256(raw.encode()).hexdigest()} 1\n{raw}'
    rig.provider.manager_transport = SimpleNamespace(execute=execute)
    rig.traffic._run = lambda *a, **kw: pytest.fail('manager fell back to exec')
    call = lambda: rig.provider._detached_control(action, record, jobs, snapshot, role=selected['role'],
        name=selected['pod'], uid=selected['podUid'], epoch=7 if action == 'release' else 0)
    if restart:
        with pytest.raises(RoundRuntimeBlocked, match='postflight identity'):
            call()
    else:
        assert call()['token'] == base['token']
    assert calls == ['pod', action, 'pod']
