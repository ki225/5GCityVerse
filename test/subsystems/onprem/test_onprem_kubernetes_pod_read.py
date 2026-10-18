"""Fixed, fresh Pod GETs: synthetic config and local sockets only."""
import base64
from copy import deepcopy
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import ssl
import stat
import subprocess
from threading import Event, Lock, Thread
import time
from types import SimpleNamespace

import pytest
import yaml

from backend.onprem.evidence import collector as collector_module
from backend.onprem.evidence import kubernetes_pod_read as module
from backend.onprem.runtime.kubeadm import LABEL
from backend.onprem.runtime.kubeadm import KubeadmDriver
from backend.onprem.runtime import kubeadm as driver_module
from backend.onprem.runtime.ue import EvidenceUnavailable
from test.subsystems.onprem.test_onprem_collector import fixture_collector
from test.subsystems.onprem.test_onprem_ran_http_transport import fixture as ran_fixture


def reader():
    value = module.KubernetesPodRead.__new__(module.KubernetesPodRead)
    value.host, value.port, value.context = 'k8s.test', 6443, object()
    value.path, value.namespace = '/api/v1/namespaces/free5gc-onprem/pods', 'free5gc-onprem'
    value._lock, value._connection = Lock(), None
    return value


def body(uid='one'):
    return {'apiVersion': 'v1', 'kind': 'PodList', 'items': [
        {'metadata': {'name': 'synthetic', 'namespace': 'free5gc-onprem', 'uid': uid}}]}


class Response:
    status = 200
    def __init__(self, value):
        self.raw = json.dumps(value).encode()
        self.length = len(self.raw)
        self.closed = False
    def read1(self, count):
        value, self.raw = self.raw[:count], self.raw[count:]
        self.length -= len(value)
        return value
    def close(self): self.closed = True


def connections(monkeypatch, values):
    calls, created, responses = [], [], []
    class Connection:
        def __init__(self, host, port, *, context, timeout):
            assert (host, port) == ('k8s.test', 6443)
            assert context is not None and 0 < timeout <= 5
            self.sock = SimpleNamespace(settimeout=lambda t: calls.append(('timeout', t)))
            self.closed = False
            created.append(self)
        def request(self, method, path, headers):
            calls.append((method, path, headers))
        def getresponse(self):
            value = values.pop(0)
            if isinstance(value, Exception): raise value
            response = value if isinstance(value, Response) else Response(value)
            responses.append(response)
            return response
        def close(self): self.closed = True
    monkeypatch.setattr(module, 'HTTPSConnection', Connection)
    return calls, created, responses


def test_every_call_is_fresh_fixed_get_and_connection_reuse_is_not_response_cache(monkeypatch):
    calls, created, responses = connections(monkeypatch, [body('first'), body('second')])
    value = reader()
    assert value.pods(deadline=time.monotonic()+5)['items'][0]['metadata']['uid'] == 'first'
    assert value.pods(deadline=time.monotonic()+5, managed=True)['items'][0]['metadata']['uid'] == 'second'
    requests = [x for x in calls if x[0] == 'GET']
    assert requests == [('GET', value.path, {'Accept': 'application/json'}),
        ('GET', value.path+'?labelSelector=cityverse.io%2Fmanaged-by%3Donprem-ue-controller',
         {'Accept': 'application/json'})]
    assert len(created) == 1 and all(r.closed for r in responses)


@pytest.mark.parametrize('fault', ['kind', 'version', 'items', 'namespace', 'json', 'redirect', 'oversize', 'partial'])
def test_invalid_responses_fail_closed_with_two_attempts_and_safe_error(monkeypatch, fault):
    value = body()
    if fault == 'kind': value['kind'] = 'SecretList'
    if fault == 'version': value['apiVersion'] = 'v99'
    if fault == 'items': value['items'] = {}
    if fault == 'namespace': value['items'][0]['metadata']['namespace'] = 'foreign'
    responses = [Response(value), Response(value)]
    for response in responses:
        if fault == 'json': response.raw = b'PRIVATE-SECRET'; response.length = len(response.raw)
        if fault == 'redirect': response.status = 302
        if fault == 'oversize': response.length = module.MAX_BODY_BYTES + 1
        if fault == 'partial': response.length += 1
    calls, created, _ = connections(monkeypatch, list(responses))
    with pytest.raises(EvidenceUnavailable, match='^Explicit-target Kubernetes Pod read unavailable$') as error:
        reader().pods(deadline=time.monotonic()+5)
    assert error.value.__suppress_context__
    assert len([x for x in calls if x[0] == 'GET']) == 2
    assert len(created) == 2 and all(c.closed for c in created)
    assert all(r.closed for r in responses)


def test_timeout_has_no_kubectl_fallback_and_second_read_is_fresh(monkeypatch):
    calls, created, _ = connections(monkeypatch, [TimeoutError('PRIVATE-SECRET'), body('new')])
    assert reader().pods(deadline=time.monotonic()+5)['items'][0]['metadata']['uid'] == 'new'
    assert len(created) == 2 and created[0].closed
    assert len([x for x in calls if x[0] == 'GET']) == 2


@pytest.mark.parametrize('remaining', [0, -1, float('nan'), float('inf'), 1e30])
def test_bad_or_expired_deadlines_never_open_transport(monkeypatch, remaining):
    calls, _, _ = connections(monkeypatch, [])
    with pytest.raises(EvidenceUnavailable): reader().pods(deadline=time.monotonic()+remaining)
    assert calls == []


def test_attempt_budget_is_original_deadline_and_late_body_cannot_pass(monkeypatch):
    clock = [100.0]
    calls, created, _ = connections(monkeypatch, [body()])
    original = Response.read1
    def late(self, n):
        result = original(self, n); clock[0] += 1
        return result
    monkeypatch.setattr(Response, 'read1', late)
    monkeypatch.setattr(module.time, 'monotonic', lambda: clock[0])
    with pytest.raises(EvidenceUnavailable): reader().pods(deadline=100.25)
    assert len(created) == 1 and created[0].closed
    assert all(0 < c[1] <= .25 for c in calls if c[0] == 'timeout')


def test_lock_wait_consumes_original_deadline_without_starting_request(monkeypatch):
    value = reader(); value._lock.acquire()
    calls, _, _ = connections(monkeypatch, [])
    start = time.monotonic()
    with pytest.raises(EvidenceUnavailable): value.pods(deadline=start+.03)
    assert .02 <= time.monotonic()-start < .5 and calls == []
    value._lock.release()


def test_failure_releases_lock_for_later_fresh_request(monkeypatch):
    _, _, _ = connections(monkeypatch, [RuntimeError('PRIVATE'), RuntimeError('PRIVATE'), body()])
    value = reader()
    with pytest.raises(EvidenceUnavailable): value.pods(deadline=time.monotonic()+5)
    assert value.pods(deadline=time.monotonic()+5) == body()


def config_fixture(tmp_path, monkeypatch):
    encode = lambda value: base64.b64encode(value).decode()
    config = {'contexts': [{'name': 'exact-context', 'context': {'cluster': 'one', 'user': 'one'}}],
        'current-context': 'ignored', 'clusters': [{'name': 'one', 'cluster': {
            'server': 'https://k8s.test:6443', 'certificate-authority-data': encode(b'CA')}}],
        'users': [{'name': 'one', 'user': {'client-certificate-data': encode(b'CERT'),
                                        'client-key-data': encode(b'KEY')}}]}
    path = tmp_path/'kubeconfig'; path.write_text(yaml.safe_dump(config)); path.chmod(0o600)
    # Windows has no uid security semantics; simulate the Linux file contract.
    original = os.fstat
    def fstat(fd):
        metadata = original(fd)
        return SimpleNamespace(st_mode=stat.S_IFREG | 0o600, st_uid=0, st_size=metadata.st_size)
    monkeypatch.setattr(module.os, 'fstat', fstat)
    monkeypatch.setattr(module.os, 'geteuid', lambda: 0, raising=False)
    loads = []
    monkeypatch.setattr(module, '_tls_context', lambda *values: loads.append(values) or object())
    return path, config, loads


def test_exact_context_x509_config_is_explicit_and_no_current_context_fallback(tmp_path, monkeypatch):
    path, _, loads = config_fixture(tmp_path, monkeypatch)
    value = module.KubernetesPodRead('exact-context', 'free5gc-onprem', kubeconfig=path)
    assert (value.host, value.port) == ('k8s.test', 6443)
    assert loads == [(b'CA', b'CERT', b'KEY')]
    with pytest.raises(EvidenceUnavailable):
        module.KubernetesPodRead('ignored', 'free5gc-onprem', kubeconfig=path)


@pytest.mark.parametrize('fault', ['exec', 'token', 'insecure', 'proxy', 'namespace', 'duplicate',
    'http', 'userinfo', 'query', 'path', 'bad_host', 'bad_pem', 'missing_context'])
def test_unsupported_auth_or_config_cannot_downgrade_or_expose_private_error(tmp_path, monkeypatch, fault):
    path, config, loads = config_fixture(tmp_path, monkeypatch)
    cluster, user = config['clusters'][0]['cluster'], config['users'][0]['user']
    if fault in {'exec', 'token'}: user[fault] = 'PRIVATE-SECRET'
    elif fault == 'insecure': cluster['insecure-skip-tls-verify'] = True
    elif fault == 'proxy': cluster['proxy-url'] = 'http://private-secret'
    elif fault == 'namespace': config['contexts'][0]['context']['namespace'] = 'foreign'
    elif fault == 'duplicate': config['contexts'].append(deepcopy(config['contexts'][0]))
    elif fault == 'bad_pem': user['client-key-data'] = 'PRIVATE-SECRET'
    elif fault == 'missing_context': config['contexts'] = []
    else:
        cluster['server'] = {'http': 'http://k8s.test', 'userinfo': 'https://secret@k8s.test',
            'query': 'https://k8s.test?PRIVATE-SECRET', 'path': 'https://k8s.test/other',
            'bad_host': 'https://bad_host'}[fault]
    path.write_text(yaml.safe_dump(config))
    with pytest.raises(EvidenceUnavailable, match='^Explicit-target Kubernetes Pod read unavailable$'):
        module.KubernetesPodRead('exact-context', 'free5gc-onprem', kubeconfig=path)
    assert loads == []


@pytest.mark.skipif(not hasattr(os, 'memfd_create'), reason='Linux anonymous X509 files')
@pytest.mark.parametrize('fail', [False, True])
def test_x509_load_uses_ca_hostname_defaults_and_closes_anonymous_files(monkeypatch, fail):
    opened, ca = [], []
    class Context:
        check_hostname, verify_mode = True, ssl.CERT_REQUIRED
        def load_cert_chain(self, certificate, key, *, password):
            with pytest.raises(ValueError): password()
            for path, expected in [(certificate, b'CERT'), (key, b'KEY')]:
                fd = int(path.rsplit('/', 1)[1]); opened.append(fd)
                assert Path(path).read_bytes() == expected
                assert stat.S_IMODE(os.fstat(fd).st_mode) == 0o600
            if fail: raise RuntimeError('PRIVATE-KEY')
    context = Context()
    monkeypatch.setattr(module.ssl, 'create_default_context',
                        lambda **kwargs: ca.append(kwargs) or context)
    if fail:
        with pytest.raises(RuntimeError): module._tls_context(b'CA', b'CERT', b'KEY')
    else:
        assert module._tls_context(b'CA', b'CERT', b'KEY') is context
    assert ca == [{'cadata': 'CA'}] and context.check_hostname and context.verify_mode == ssl.CERT_REQUIRED
    assert context.minimum_version == ssl.TLSVersion.TLSv1_2
    for fd in opened:
        with pytest.raises(OSError): os.fstat(fd)


def test_default_collector_route_and_optin_are_explicit_no_socket_on_default(tmp_path, monkeypatch):
    monkeypatch.delenv('CITYVERSE_ONPREM_K8S_POD_READ_TRANSPORT', raising=False)
    calls = []
    monkeypatch.setattr(collector_module, 'KubernetesPodRead', lambda *args: calls.append(args) or object())
    value, _, _, _ = fixture_collector(tmp_path)
    assert value.pod_reader is None and calls == []
    requests = []
    value.driver.kubectl = lambda *args: requests.append(args) or {'items': []}
    value._pod_list(deadline=time.monotonic()+12)
    value._pod_list(deadline=time.monotonic()+12, managed=True)
    assert requests == [('get', 'pods', '-o', 'json'), ('get', 'pods', '-l', LABEL, '-o', 'json')]
    monkeypatch.setenv('CITYVERSE_ONPREM_K8S_POD_READ_TRANSPORT', 'api-https')
    driver_calls = []
    monkeypatch.setattr(module, 'KubernetesPodRead', lambda *args: driver_calls.append(args) or object())
    value, _, _, _ = fixture_collector(tmp_path/'optin')
    assert calls == [('onprem-test', 'free5gc-onprem')] and value.pod_reader is not None
    assert driver_calls == [('onprem-test', 'free5gc-onprem')]


@pytest.mark.parametrize('fault', ['uid', 'generation', None])
def test_real_release_observation_keeps_final_uid_generation_fence_and_timing(tmp_path, fault):
    value, _, _, pods = fixture_collector(tmp_path)
    requests = []
    def fresh(*, deadline, managed=False):
        assert 0 < deadline-time.monotonic() <= 12
        requests.append(managed)
        current = deepcopy(pods)
        if managed and fault == 'uid': current[0]['metadata']['uid'] = 'new'
        if not managed and fault == 'generation': value.store.request(dict(embb=0, urllc=0, mmtc=0, v2x=0))
        return {'items': current}
    value.pod_reader = SimpleNamespace(pods=fresh)
    value.driver.kubectl = lambda *args: pytest.fail('API opt-in must not spawn kubectl Pod reads')
    if fault:
        with pytest.raises(EvidenceUnavailable): value.observe_release(1)
    else:
        assert value.observe_release(1)['ues']
    assert requests == [False, True]


def test_actual_observation_all_three_fixed_reads_are_fresh_without_pod_subprocess(tmp_path, monkeypatch, caplog):
    value, _, _, _ = fixture_collector(tmp_path, count=0)
    ran, _, fresh, _, commands, http_reads = ran_fixture(monkeypatch)
    value.driver, value.runner = ran.driver, ran.runner
    value.ran_evidence_transport = 'pod-http'
    reads = []
    def pods(*, deadline, managed=False):
        reads.append((managed, deadline))
        return {'items': [] if managed else deepcopy(fresh)}
    value.pod_reader = SimpleNamespace(pods=pods)
    value.driver.kubectl = lambda *args: pytest.fail('No Pod subprocess allowed')
    observed = value.observe(1)
    assert [managed for managed, _ in reads] == [False, False, True]
    assert reads[0][1] == reads[2][1]  # same immutable overall 12s budget
    assert 0 < reads[1][1]-time.monotonic() <= 15
    assert len(http_reads) == 5 and commands == []
    assert all(row['available'] for row in observed['sources'].values()
               if row.get('source') != 'none')


@pytest.mark.parametrize('key', ['uid', 'containerID', 'imageID', 'restartCount', 'ready', 'podIP', None])
def test_ran_postlist_api_removes_only_metadata_subprocess_and_keeps_identity_fences(monkeypatch, key):
    value, pods, fresh, _, commands, requests = ran_fixture(monkeypatch)
    value.ran_evidence_transport = 'pod-http'
    reads = []
    value.pod_reader = SimpleNamespace(pods=lambda **kwargs: reads.append(kwargs) or {'items': fresh})
    if key == 'uid': fresh[1]['metadata']['uid'] = 'new'
    elif key == 'podIP': fresh[1]['status']['podIP'] = '10.244.0.99'
    elif key is not None:
        fresh[1]['status']['containerStatuses'][0][key] = (1 if key == 'restartCount' else
                                                         False if key == 'ready' else 'new')
    proof = value._gnb(pods)
    assert proof['embb']['available'] is (key is None)
    assert len(reads) == 1 and 0 < reads[0]['deadline']-time.monotonic() <= 15
    assert len(requests) == 5 and commands == []


@pytest.mark.parametrize('fault', [None, 'redirect', 'partial', 'oversize'])
def test_real_local_http_body_and_connection_close_semantics(monkeypatch, fault):
    paths = []
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            paths.append(self.path)
            raw = json.dumps(body()).encode() if fault != 'oversize' else b'x'*(module.MAX_BODY_BYTES+1)
            self.send_response(302 if fault == 'redirect' else 200)
            self.send_header('Location', 'https://other.invalid/private')
            self.send_header('Content-Length', str(len(raw)+(1 if fault == 'partial' else 0)))
            self.end_headers()
            try: self.wfile.write(raw)
            except OSError: pass
        def log_message(self, *_): pass
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    worker = Thread(target=server.serve_forever, kwargs={'poll_interval': .01}, daemon=True); worker.start()
    def local(host, port, *, context, timeout):
        assert (host, port) == ('k8s.test', 6443) and context is not None
        return HTTPConnection('127.0.0.1', server.server_port, timeout=timeout)
    monkeypatch.setattr(module, 'HTTPSConnection', local)
    # http.client does not consult these; no ambient proxy or redirect target used.
    monkeypatch.setenv('HTTPS_PROXY', 'https://not-used.invalid')
    try:
        if fault:
            with pytest.raises(EvidenceUnavailable): reader().pods(deadline=time.monotonic()+2)
            assert paths == [reader().path]*2
        else:
            assert reader().pods(deadline=time.monotonic()+2) == body()
            assert paths == [reader().path]
    finally:
        server.shutdown(); server.server_close(); worker.join(timeout=2)


def namespace_body():
    return {'apiVersion': 'v1', 'kind': 'Namespace', 'metadata': {
        'name': 'free5gc-onprem', 'labels': {'cityverse.io/platform': 'kubeadm'}}}


def zero_reconcile_evidence():
    from backend.onprem.runtime.ue import timestamp
    stamp = timestamp()
    return ({'generation': 1, 'desired': dict(embb=0, urllc=0, mmtc=0, v2x=0), 'allocation': []},
            {'generation': 1, 'observedAt': stamp, 'ues': [], 'sources': {
                name: {'available': True, 'observedAt': stamp} for name in ('ue', 'amf', 'smf', 'upf')}})


def direct_driver(monkeypatch, value):
    monkeypatch.setenv('CITYVERSE_ONPREM_K8S_POD_READ_TRANSPORT', 'api-https')
    factory_calls = []
    monkeypatch.setattr(module, 'KubernetesPodRead',
                        lambda *args: factory_calls.append(args) or value)
    operations = []
    def runner(command, **kwargs):
        operations.append((command, kwargs))
        return subprocess.CompletedProcess(command, 0, '{}', '')
    driver = KubeadmDriver('onprem-test', runner=runner)
    assert factory_calls == [('onprem-test', 'free5gc-onprem')]
    return driver, operations


def test_native_namespace_get_is_fixed_configured_name_and_reuses_fresh_connection(monkeypatch):
    calls, created, _ = connections(monkeypatch, [namespace_body(), body()])
    value = reader()
    assert value.namespace_record(deadline=time.monotonic()+5) == namespace_body()
    assert value.pods(deadline=time.monotonic()+5, managed=True) == body()
    assert [(x[0], x[1]) for x in calls if x[0] == 'GET'] == [
        ('GET', '/api/v1/namespaces/free5gc-onprem'),
        ('GET', '/api/v1/namespaces/free5gc-onprem/pods?labelSelector=cityverse.io%2Fmanaged-by%3Donprem-ue-controller')]
    assert len(created) == 1


@pytest.mark.parametrize('fault', ['name', 'kind', 'version', 'missing', 'redirect', 'oversize'])
def test_namespace_failure_is_closed_without_other_resource_or_fallback(monkeypatch, fault):
    response = namespace_body()
    if fault == 'name': response['metadata']['name'] = 'foreign'
    if fault == 'kind': response['kind'] = 'PodList'
    if fault == 'version': response['apiVersion'] = 'v99'
    values = [Response(response), Response(response)]
    for value in values:
        if fault == 'missing': value.status = 404
        if fault == 'redirect': value.status = 302
        if fault == 'oversize': value.length = module.MAX_BODY_BYTES+1
    calls, _, _ = connections(monkeypatch, values)
    driver, operations = direct_driver(monkeypatch, reader())
    generation, evidence = zero_reconcile_evidence()
    with pytest.raises(EvidenceUnavailable, match='^Explicit-target Kubernetes operation failed$'):
        driver.reconcile(generation, evidence)
    assert operations == []
    assert [x[1] for x in calls if x[0] == 'GET'] == ['/api/v1/namespaces/free5gc-onprem']*2


def test_real_zero_reconcile_reads_native_namespace_then_managed_pods_no_mutation(monkeypatch):
    empty = {'apiVersion': 'v1', 'kind': 'PodList', 'items': []}
    calls, _, _ = connections(monkeypatch, [namespace_body(), empty])
    driver, operations = direct_driver(monkeypatch, reader())
    generation, evidence = zero_reconcile_evidence()
    original = deepcopy(evidence)
    driver.reconcile(generation, evidence)
    assert [x[1] for x in calls if x[0] == 'GET'] == ['/api/v1/namespaces/free5gc-onprem',
        '/api/v1/namespaces/free5gc-onprem/pods?labelSelector=cityverse.io%2Fmanaged-by%3Donprem-ue-controller']
    assert operations == [] and evidence == original


def test_retirement_required_uses_fresh_exact_managed_selector(monkeypatch):
    empty = {'apiVersion': 'v1', 'kind': 'PodList', 'items': []}
    value = body()
    value['items'][0]['metadata']['labels'] = {'cityverse.io/generation': '0'}
    calls, _, _ = connections(monkeypatch, [empty, value])
    driver, operations = direct_driver(monkeypatch, reader())
    generation, _ = zero_reconcile_evidence()
    assert driver.retirement_required(generation) is False
    assert driver.retirement_required(generation) is True
    generation['desired']['embb'] = 1
    assert operations == []
    assert all(x[1].endswith('?labelSelector=cityverse.io%2Fmanaged-by%3Donprem-ue-controller')
               for x in calls if x[0] == 'GET')


def test_each_driver_metadata_read_gets_one_total_five_second_budget(monkeypatch):
    deadlines = []
    class Reader:
        def namespace_record(self, *, deadline):
            deadlines.append((time.monotonic(), deadline))
            return namespace_body()
        def pods(self, *, deadline, managed):
            assert managed is True
            deadlines.append((time.monotonic(), deadline))
            return {'apiVersion': 'v1', 'kind': 'PodList', 'items': []}
    driver, operations = direct_driver(monkeypatch, Reader())
    generation, evidence = zero_reconcile_evidence()
    driver.retirement_required(generation)
    driver.reconcile(generation, evidence)
    assert len(deadlines) == 3 and operations == []
    assert all(4.9 < deadline-start <= 5 for start, deadline in deadlines)


@pytest.mark.parametrize('resource', ['namespace', 'pods'])
def test_driver_two_attempts_share_total_five_seconds_and_reject_late_result(monkeypatch, resource):
    clock = [100.0]
    calls, _, _ = connections(monkeypatch, [TimeoutError('PRIVATE'),
        namespace_body() if resource == 'namespace' else body()])
    # A failed first attempt consumes four seconds. The second result arrives
    # after the original five seconds and must not be accepted or fall back.
    original_type = module.HTTPSConnection
    class Connection(original_type):
        def getresponse(self):
            clock[0] += 4 if clock[0] == 100 else 2
            return super().getresponse()
    monkeypatch.setattr(module, 'HTTPSConnection', Connection)
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(driver_module, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
    driver, operations = direct_driver(monkeypatch, reader())
    with pytest.raises(EvidenceUnavailable, match='^Explicit-target Kubernetes operation failed$'):
        driver._reconcile_metadata(namespace=resource == 'namespace')
    assert operations == [] and len([x for x in calls if x[0] == 'GET']) == 2
    assert [x[1] for x in calls if x[0] == 'timeout'][-1] <= 1


def test_default_driver_keeps_namespace_and_managed_kubectl_shapes(monkeypatch):
    monkeypatch.delenv('CITYVERSE_ONPREM_K8S_POD_READ_TRANSPORT', raising=False)
    monkeypatch.setattr(module, 'KubernetesPodRead', lambda *args: pytest.fail('Default must not load X509'))
    calls = []
    def runner(command, **kwargs):
        calls.append((command, kwargs))
        value = namespace_body() if command[5:7] == ['get', 'namespace'] else {'items': []}
        return subprocess.CompletedProcess(command, 0, json.dumps(value), '')
    driver = KubeadmDriver('onprem-test', runner=runner)
    generation, evidence = zero_reconcile_evidence()
    assert driver.retirement_required(generation) is False
    driver.reconcile(generation, evidence)
    assert [c[0][5:] for c in calls] == [
        ['get', 'pods', '-l', LABEL, '-o', 'json'],
        ['get', 'namespace', 'free5gc-onprem', '-o', 'json'],
        ['get', 'pods', '-l', LABEL, '-o', 'json']]
    assert all(c[1]['timeout'] == 30 and c[1]['input'] is None for c in calls)


def test_driver_other_get_exec_body_and_mutations_keep_original_runner(monkeypatch):
    class NoReads:
        def pods(self, **kwargs): pytest.fail('Unexpected direct Pod read')
        def namespace_record(self, **kwargs): pytest.fail('Unexpected direct namespace read')
    driver, operations = direct_driver(monkeypatch, NoReads())
    requests = [('get', 'pods', '-l', LABEL+',cityverse.io/generation=1', '-o', 'json'),
        ('get', 'namespace', 'free5gc-onprem', '-o', 'json'),
        ('get', 'pods', '-l', LABEL, '-o', 'json'),
        ('exec', 'synthetic-pod', '--', 'true'), ('delete', 'pod', 'synthetic-pod'),
        ('apply', '-f', '-')]
    for args in requests:
        driver.kubectl(*args, body={'synthetic': True})
    assert [c[0][5:] for c in operations] == [list(args) for args in requests]
    assert all(json.loads(c[1]['input']) == {'synthetic': True} and c[1]['timeout'] == 30
               for c in operations)


def test_namespace_platform_label_still_blocks_before_managed_read(monkeypatch):
    value = namespace_body(); value['metadata']['labels']['cityverse.io/platform'] = 'foreign'
    calls, _, _ = connections(monkeypatch, [value])
    driver, operations = direct_driver(monkeypatch, reader())
    generation, evidence = zero_reconcile_evidence()
    with pytest.raises(EvidenceUnavailable, match='Namespace has not passed kubeadm platform preflight'):
        driver.reconcile(generation, evidence)
    assert operations == [] and len([x for x in calls if x[0] == 'GET']) == 1
