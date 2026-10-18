"""Native admission keeps exact Pod fences while avoiding CLI startup costs."""
from copy import deepcopy
import time
from types import SimpleNamespace

import pytest

from backend.onprem.runtime.kubeadm import KubeadmDriver
from backend.onprem.runtime.ue import EvidenceUnavailable
from backend.onprem.policy.errors import PolicyBlocked
from backend.onprem.traffic.capability import IperfCapabilityTraffic
from backend.onprem.runtime.round_resources import NativeRoundResources
from test.subsystems.onprem.test_onprem_kubernetes_pod_read import connections, reader


def pod(uid='first'):
    return {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {
        'name': 'n6-receiver', 'namespace': 'free5gc-onprem', 'uid': uid},
        'spec': {'containers': [{'name': 'traffic'}]}}


def test_pod_read_is_fixed_namespace_name_and_always_fresh(monkeypatch):
    calls, created, _ = connections(monkeypatch, [pod(), pod('new')])
    value = reader()
    assert value.pod('n6-receiver', deadline=time.monotonic()+5)['metadata']['uid'] == 'first'
    assert value.pod('n6-receiver', deadline=time.monotonic()+5)['metadata']['uid'] == 'new'
    assert len(created) == 1
    assert [c for c in calls if c[0] == 'GET'] == [
        ('GET', '/api/v1/namespaces/free5gc-onprem/pods/n6-receiver', {'Accept': 'application/json'})] * 2


@pytest.mark.parametrize('fault', ['namespace', 'name', 'kind', 'version'])
def test_foreign_or_malformed_pod_is_never_identity_evidence(monkeypatch, fault):
    value = pod()
    if fault in {'namespace', 'name'}: value['metadata'][fault] = 'foreign'
    elif fault == 'kind': value['kind'] = 'PodList'
    else: value['apiVersion'] = 'apps/v1'
    connections(monkeypatch, [value, value])
    with pytest.raises(EvidenceUnavailable):
        reader().pod('n6-receiver', deadline=time.monotonic()+5)


@pytest.mark.parametrize('name', ['', '..', '../other', 'a/b', 'UPPER', 'a..b', 'x'*254])
def test_invalid_pod_path_never_opens_connection(monkeypatch, name):
    calls, _, _ = connections(monkeypatch, [])
    with pytest.raises(EvidenceUnavailable): reader().pod(name, deadline=time.monotonic()+5)
    assert not calls


def test_traffic_native_uid_change_is_rejected_without_cli_fallback(monkeypatch):
    connections(monkeypatch, [pod(), pod('replaced')])
    traffic = IperfCapabilityTraffic.__new__(IperfCapabilityTraffic)
    traffic._metadata_pod_reader = reader()
    traffic._run = lambda *_args: pytest.fail('no CLI fallback for metadata')
    assert traffic.pod('n6-receiver', 'first')['metadata']['uid'] == 'first'
    with pytest.raises(PolicyBlocked, match='UID changed'):
        traffic.pod('n6-receiver', 'first')


@pytest.mark.parametrize('fault', ['terminating', 'sidecar'])
def test_traffic_retains_termination_and_sidecar_guards(monkeypatch, fault):
    value = pod()
    if fault == 'terminating': value['metadata']['deletionTimestamp'] = 'now'
    else: value['spec']['containers'] = []
    connections(monkeypatch, [value])
    traffic = IperfCapabilityTraffic.__new__(IperfCapabilityTraffic)
    traffic._metadata_pod_reader = reader()
    with pytest.raises(PolicyBlocked): traffic.pod('n6-receiver', 'first')


def test_default_driver_reads_and_traffic_exec_keep_original_runner():
    driver = KubeadmDriver.__new__(KubeadmDriver)
    calls = []
    driver.kubectl = lambda *args: calls.append(args) or {'items': []}
    driver.read_pods(); driver.read_pod('gnb-embb-example')
    assert calls == [('get', 'pods', '-o', 'json'), ('get', 'pod', 'gnb-embb-example', '-o', 'json')]
    runs = []
    traffic = IperfCapabilityTraffic('/kubectl', '/config', 'onprem', runner=lambda cmd, **kw:
        runs.append((cmd, kw)) or SimpleNamespace(returncode=0, stdout='original-exec'))
    assert traffic._run(['exec', 'n6-receiver', '-c', 'traffic', '--', 'sh', '-c', 'true']) == 'original-exec'
    assert runs[0][0][-7:] == ['n6-receiver', '-c', 'traffic', '--', 'sh', '-c', 'true']


def test_release_scope_pod_list_uses_explicit_read_path():
    resource = NativeRoundResources.__new__(NativeRoundResources)
    resource.controller = SimpleNamespace(driver=SimpleNamespace(read_pods=lambda: {'items': [pod()]},
        kubectl=lambda *_: pytest.fail('metadata must use the selected transport')))
    assert resource._pods() == [pod()]
