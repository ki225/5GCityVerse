"""Fixed RAN read transport: synthetic identities and local HTTP only."""
from copy import deepcopy
from http.client import HTTPConnection as RealConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import subprocess
from threading import Barrier, Lock, Thread
import time
from types import SimpleNamespace

import pytest

from backend.onprem.evidence import collector as module
from backend.onprem.runtime.ue import EvidenceUnavailable, SLICES
from test.subsystems.onprem.test_onprem_free_ran_collector import HEADER, assoc, pod


STAMP = '2026-10-17T00:00:00Z'


def fixture(monkeypatch):
    names = list(SLICES)
    pods = [pod('free5gc-amf', 'amf'), *(pod('gnb-' + n, 'gnb-' + n) for n in names)]
    for index, p in enumerate(pods): p['status']['podIP'] = f'10.244.0.{index + 1}'
    bodies = {'10.244.0.1': {'schemaVersion': 'cityverse.ran-evidence/v1', 'role': 'amf',
        'observedAt': STAMP, 'sctp': HEADER + ''.join(assoc('172.22.2.10', f'172.22.2.{31+i}', 38412, 40000+i, 10+i) for i in range(4))}}
    for i, n in enumerate(names):
        bodies[f'10.244.0.{i+2}'] = {'schemaVersion': 'cityverse.ran-evidence/v1', 'role': 'gnb', 'observedAt': STAMP,
            'config': {'gnbName': 'cv-fru-' + n, 'ranN2Ip': f'172.22.2.{31+i}', 'amfN2Ip': '172.22.2.10', 'amfN2Port': 38412},
            'info': {'gnbInfo': {'gnbName': 'cv-fru-' + n, 'plmnId': '20893',
                               'snssai': {'sst': str(SLICES[n]['sst']), 'sd': SLICES[n]['sd']}, 'ranUeList': []}},
            'sctp': HEADER + assoc(f'172.22.2.{31+i}', '172.22.2.10', 40000+i, 38412, 20+i)}
    commands, requests = [], []
    fresh = deepcopy(pods)
    def runner(command, **kwargs):
        commands.append(command)
        if '--raw' in command:
            name = command[-1].split('/pods/')[1].split(':')[0]
            address = next(p['status']['podIP'] for p in pods if p['metadata']['name'] == name)
            raw = json.dumps(bodies[address])
        else:
            raw = json.dumps({'items': fresh})
        return subprocess.CompletedProcess(command, 0, raw, '')
    class Connection:
        def __init__(self, host, port, timeout):
            assert host in bodies and port == 9083 and 0 < timeout <= 5
            self.host = host; self.sock = SimpleNamespace(settimeout=lambda value: None)
        def connect(self): pass
        def request(self, method, path):
            assert (method, path) == ('GET', '/v1/evidence')
            requests.append((self.host, method, path))
        def getresponse(self): return Response(json.dumps(bodies[self.host]).encode())
        def close(self): pass
    monkeypatch.setattr(module, 'HTTPConnection', Connection)
    monkeypatch.setattr(module, 'timestamp', lambda: STAMP)
    collector = module.NativeCollector.__new__(module.NativeCollector)
    collector.driver = SimpleNamespace(context='synthetic', namespace='free5gc-onprem', backend='free-ran-ue')
    collector.runner = runner
    return collector, pods, fresh, bodies, commands, requests


class Response:
    status = 200
    def __init__(self, raw): self.raw = raw; self.length = len(raw)
    def read1(self, n):
        data, self.raw = self.raw[:n], self.raw[n:]; self.length -= len(data)
        return data
    def close(self): pass


def test_default_proxy_and_optin_http_have_identical_facts_without_five_proxy_subprocesses(monkeypatch):
    c, pods, _, _, commands, requests = fixture(monkeypatch)
    legacy = c._gnb(pods)
    assert all(r['available'] for r in legacy.values()) and sum('--raw' in x for x in commands) == 5
    commands.clear(); c.ran_evidence_transport = 'pod-http'
    direct = c._gnb(pods)
    assert direct == legacy
    assert len(requests) == 5 and len(commands) == 1 and '--raw' not in commands[0]
    assert commands[0][-4:] == ['get', 'pods', '-o', 'json']  # fixed fresh identity list only


def test_default_transport_does_not_require_a_pod_ip(monkeypatch):
    c, pods, _, bodies, _, _ = fixture(monkeypatch)
    # Preserve legacy runner data without relying on addresses in supplied Pods.
    names = {p['metadata']['name']: json.dumps(bodies[p['status']['podIP']]) for p in pods}
    for p in pods: del p['status']['podIP']
    c.runner = lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0,
        names[cmd[-1].split('/pods/')[1].split(':')[0]] if '--raw' in cmd else json.dumps({'items': pods}), '')
    assert all(r['available'] for r in c._gnb(pods).values())


@pytest.mark.parametrize('key', ['podIP', 'uid', 'containerID', 'imageID', 'restartCount', 'ready'])
@pytest.mark.parametrize('role', ['amf', 'gnb'])
def test_direct_transport_rejects_changed_post_read_identity(monkeypatch, key, role):
    c, pods, fresh, _, _, _ = fixture(monkeypatch); c.ran_evidence_transport = 'pod-http'
    item = fresh[0 if role == 'amf' else 1]
    if key == 'podIP': item['status']['podIP'] = '10.244.0.99'
    elif key == 'uid': item['metadata']['uid'] = 'replacement'
    else: item['status']['containerStatuses'][0][key] = 1 if key == 'restartCount' else False if key == 'ready' else 'replacement'
    proof = c._gnb(pods)
    assert not proof['embb']['available']
    if role == 'amf': assert all(not r['available'] for r in proof.values())


@pytest.mark.parametrize('address', [None, 1234, True, '', '127.0.0.1', '0.0.0.0', '224.1.2.3',
    '169.254.1.2', '8.8.8.8', 'localhost', 'http://10.0.0.1', '10.0.0.1:9083', '10.0.0.1?token=x',
    '10.0.0.01', ' 10.0.0.1', '::1'])
def test_malformed_or_host_target_ip_is_rejected_without_transport(monkeypatch, address):
    calls = []
    monkeypatch.setattr(module, 'HTTPConnection', lambda *a, **k: calls.append(a))
    with pytest.raises(EvidenceUnavailable):
        module._ran_http_evidence({'status': {'podIP': address}}, time.monotonic() + 15)
    assert calls == []


@pytest.mark.parametrize('fault', ['schema', 'stale', 'missing_sctp'])
def test_http_keeps_original_evidence_checks(monkeypatch, fault):
    c, pods, _, bodies, _, _ = fixture(monkeypatch); c.ran_evidence_transport = 'pod-http'
    if fault == 'schema': bodies['10.244.0.2']['schemaVersion'] = 'not-native'
    elif fault == 'stale': bodies['10.244.0.2']['observedAt'] = '2026-10-16T00:00:00Z'
    else: bodies['10.244.0.2']['sctp'] = HEADER
    assert not c._gnb(pods)['embb']['available']


def test_http_gnb_fanout_remains_two(monkeypatch):
    c, pods, _, bodies, _, _ = fixture(monkeypatch); c.ran_evidence_transport = 'pod-http'
    gate, lock, active, maximum = Barrier(2), Lock(), [0], [0]
    class Connection:
        def __init__(self, host, port, timeout):
            self.host = host; self.sock = SimpleNamespace(settimeout=lambda value: None)
        def connect(self):
            if self.host != '10.244.0.1':
                with lock:
                    active[0] += 1; maximum[0] = max(maximum[0], active[0])
        def request(self, *_): pass
        def getresponse(self):
            if self.host != '10.244.0.1': gate.wait(timeout=2)
            return Response(json.dumps(bodies[self.host]).encode())
        def close(self):
            if self.host != '10.244.0.1':
                with lock: active[0] -= 1
    monkeypatch.setattr(module, 'HTTPConnection', Connection)
    assert all(r['available'] for r in c._gnb(pods).values())
    assert maximum == [2] and active == [0]


@pytest.mark.parametrize('fault', ['redirect', 'oversize', 'partial'])
def test_actual_local_http_rejects_noncomplete_bounded_responses_without_redirect(monkeypatch, fault):
    calls = []
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            calls.append(self.path)
            raw = b'x' * (1024 * 1024 + 1) if fault == 'oversize' else b'{}'
            self.send_response(302 if fault == 'redirect' else 200)
            self.send_header('Location', 'http://invalid.example/private')
            self.send_header('Content-Length', str(len(raw) + (1 if fault == 'partial' else 0)))
            self.end_headers()
            try: self.wfile.write(raw)
            except OSError: pass
        def log_message(self, *_): pass
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = Thread(target=server.serve_forever, kwargs={'poll_interval': .01}, daemon=True); thread.start()
    def local(host, port, timeout):
        assert (host, port) == ('10.244.0.1', 9083)
        return RealConnection('127.0.0.1', server.server_port, timeout=timeout)
    monkeypatch.setattr(module, 'HTTPConnection', local)
    monkeypatch.setenv('HTTP_PROXY', 'http://invalid.example:1')
    try:
        with pytest.raises(EvidenceUnavailable):
            module._ran_http_evidence({'status': {'podIP': '10.244.0.1'}}, time.monotonic() + 15)
        assert calls == ['/v1/evidence', '/v1/evidence']
    finally:
        server.shutdown(); server.server_close(); thread.join(timeout=2)


def test_actual_http10_closing_socket_can_return_a_complete_body(monkeypatch):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200); self.send_header('Content-Length', '2'); self.end_headers(); self.wfile.write(b'{}')
        def log_message(self, *_): pass
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = Thread(target=server.serve_forever, kwargs={'poll_interval': .01}, daemon=True); thread.start()
    monkeypatch.setattr(module, 'HTTPConnection', lambda host, port, timeout: RealConnection('127.0.0.1', server.server_port, timeout=timeout))
    try:
        assert module._ran_http_evidence({'status': {'podIP': '10.244.0.1'}}, time.monotonic() + 15) == '{}'
    finally:
        server.shutdown(); server.server_close(); thread.join(timeout=2)


@pytest.mark.parametrize('remaining, attempts', [(15, 2), (3, 1), (0, 0)])
def test_timeouts_keep_two_attempts_and_original_remaining_deadline(monkeypatch, remaining, attempts):
    now, limits, closed = [0.], [], []
    monkeypatch.setattr(module.time, 'monotonic', lambda: now[0])
    class Connection:
        def __init__(self, host, port, timeout): self.timeout = timeout; limits.append(timeout)
        def connect(self): now[0] += self.timeout; raise TimeoutError()
        def close(self): closed.append(1)
    monkeypatch.setattr(module, 'HTTPConnection', Connection)
    with pytest.raises(EvidenceUnavailable): module._ran_http_evidence({'status': {'podIP': '10.244.0.1'}}, remaining)
    assert len(limits) == len(closed) == attempts and all(0 < n <= 5 for n in limits)
    assert now[0] <= remaining


def test_trusted_env_is_optin_and_unknown_values_reject(tmp_path, monkeypatch):
    from test.subsystems.onprem.test_onprem_collector import fixture_collector
    monkeypatch.delenv('CITYVERSE_ONPREM_RAN_EVIDENCE_TRANSPORT', raising=False)
    assert fixture_collector(tmp_path)[0].ran_evidence_transport == 'kubectl'
    monkeypatch.setenv('CITYVERSE_ONPREM_RAN_EVIDENCE_TRANSPORT', 'pod-http')
    assert fixture_collector(tmp_path)[0].ran_evidence_transport == 'pod-http'
    monkeypatch.setenv('CITYVERSE_ONPREM_RAN_EVIDENCE_TRANSPORT', 'http://arbitrary')
    with pytest.raises(ValueError, match='trusted RAN'): fixture_collector(tmp_path)


def test_late_body_is_never_accepted_and_retry_uses_remaining_global_budget(monkeypatch):
    now, limits, reads = [0.], [], []
    monkeypatch.setattr(module.time, 'monotonic', lambda: now[0])
    class Connection:
        def __init__(self, host, port, timeout):
            limits.append(timeout); self.sock = SimpleNamespace(settimeout=lambda value: None)
        def connect(self): pass
        def request(self, *_): pass
        def getresponse(self):
            class Late(Response):
                def read1(self, n):
                    reads.append(1); now[0] += 5
                    return super().read1(n)
            return Late(b'{}')
        def close(self): pass
    monkeypatch.setattr(module, 'HTTPConnection', Connection)
    with pytest.raises(EvidenceUnavailable): module._ran_http_evidence({'status': {'podIP': '10.244.0.1'}}, 7)
    assert limits == [5, 2] and len(reads) == 2


def test_one_transport_timeout_can_retry_the_same_fixed_read_without_proxy_fallback(monkeypatch):
    attempts, calls = [], []
    class Connection:
        def __init__(self, host, port, timeout):
            attempts.append((host, port)); self.sock = SimpleNamespace(settimeout=lambda value: None)
        def connect(self):
            if len(attempts) == 1: raise TimeoutError()
        def request(self, method, path): calls.append((method, path))
        def getresponse(self): return Response(b'{}')
        def close(self): pass
    monkeypatch.setattr(module, 'HTTPConnection', Connection)
    assert module._ran_http_evidence({'status': {'podIP': '10.244.0.1'}}, time.monotonic() + 15) == '{}'
    assert attempts == [('10.244.0.1', 9083)] * 2 and calls == [('GET', '/v1/evidence')]
