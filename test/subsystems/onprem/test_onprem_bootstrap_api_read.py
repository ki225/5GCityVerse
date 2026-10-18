"""Bootstrap reads the real native resource schemas through fixed API paths."""
from copy import deepcopy
import time

import pytest

from backend.onprem.runtime.ue import EvidenceUnavailable
from test.subsystems.onprem.test_onprem_bootstrap import Driver, bootstrap
from test.subsystems.onprem.test_onprem_kubernetes_pod_read import connections, reader


@pytest.mark.parametrize('resource,kind', [('deployments', 'DeploymentList'), ('statefulsets', 'StatefulSetList')])
def test_fixed_apps_resource_fresh_reads(monkeypatch, resource, kind):
    payload = {'apiVersion': 'apps/v1', 'kind': kind, 'items': [
        {'metadata': {'namespace': 'free5gc-onprem', 'name': 'original'}}]}
    next_payload = deepcopy(payload)
    next_payload['items'][0]['metadata']['name'] = 'new'
    calls, created, _ = connections(monkeypatch, [payload, next_payload])
    value = reader()
    assert value.workloads(resource, deadline=time.monotonic()+5) == payload
    assert value.workloads(resource, deadline=time.monotonic()+5) == next_payload
    assert len(created) == 1
    requests = [c for c in calls if c[0] == 'GET']
    assert requests == [('GET', '/apis/apps/v1/namespaces/free5gc-onprem/' + resource,
                         {'Accept': 'application/json'})] * 2


@pytest.mark.parametrize('fault', ['version', 'kind', 'namespace', 'items'])
def test_workload_wrong_native_schema_never_grants_readiness(monkeypatch, fault):
    payload = {'apiVersion': 'apps/v1', 'kind': 'DeploymentList', 'items': [
        {'metadata': {'namespace': 'free5gc-onprem', 'name': 'core'}}]}
    if fault == 'version': payload['apiVersion'] = 'v1'
    if fault == 'kind': payload['kind'] = 'PodList'
    if fault == 'namespace': payload['items'][0]['metadata']['namespace'] = 'foreign'
    if fault == 'items': payload['items'] = {}
    calls, _, _ = connections(monkeypatch, [payload, payload])
    with pytest.raises(EvidenceUnavailable):
        reader().workloads('deployments', deadline=time.monotonic()+5)
    assert len([c for c in calls if c[0] == 'GET']) == 2


@pytest.mark.parametrize('resource', ['secrets', '../pods', '/apis/apps/v1', 'deployment'])
def test_no_arbitrary_resource_path(monkeypatch, resource):
    calls, _, _ = connections(monkeypatch, [])
    with pytest.raises(EvidenceUnavailable):
        reader().workloads(resource, deadline=time.monotonic()+5)
    assert not calls


@pytest.mark.parametrize('state,expected', [('ready', 'ready'), ('absent', 'absent'), ('partial', 'failed'), ('degraded', 'failed')])
def test_bootstrap_transport_preserves_actual_readiness_and_no_mutation(state, expected):
    source = Driver(state)
    driver = Driver(state)
    calls = []
    class FixedReader:
        def namespace_record(self, *, deadline):
            calls.append(('namespace', deadline-time.monotonic()))
            return source.kubectl('get', 'namespace', source.namespace, '-o', 'json')
        def workloads(self, resource, *, deadline):
            calls.append((resource, deadline-time.monotonic()))
            return source.kubectl('get', resource, '-o', 'json')
    driver._metadata_pod_reader = FixedReader()
    city, controller = bootstrap(driver)
    result = city.infrastructure()
    assert result['state'] == expected
    assert [c[0] for c in calls] == ['namespace', 'deployments', 'statefulsets']
    assert all(0 < c[1] <= 5 for c in calls)
    assert not driver.calls and not controller.requests
    legacy, _ = bootstrap(Driver(state))
    assert legacy.infrastructure() == result


def test_unapproved_namespace_stops_before_workload_reads():
    driver = Driver()
    class ForeignNamespace:
        def namespace_record(self, **_):
            return {'metadata': {'labels': {'cityverse.io/platform': 'foreign'}}}
        def workloads(self, *_args, **_kwargs):
            raise AssertionError('must not read workloads')
    driver._metadata_pod_reader = ForeignNamespace()
    city, _ = bootstrap(driver)
    with pytest.raises(EvidenceUnavailable, match='not approved'):
        city.infrastructure()
    assert not driver.calls
