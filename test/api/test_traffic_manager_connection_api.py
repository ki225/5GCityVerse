"""HTTP connection lifecycle at the Pod manager API boundary; no Kubernetes."""
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time

import pytest

from backend.onprem.policy.errors import PolicyBlocked
from backend.onprem.traffic.protocol import WORKER_SCRIPT
from backend.onprem.traffic.transports.manager import TrafficManagerTransport


def manager_pod():
    return {
        "metadata": {"name": "n6-embb-test", "namespace": "free5gc-onprem", "uid": "test-pod-uid"},
        "spec": {"containers": [{"name": "traffic", "image": "cityverse/manager@sha256:" + "1" * 64,
            "command": ["/usr/local/bin/cityverse-traffic-manager"],
            "env": [{"name": "CITYVERSE_TRAFFIC_MANAGER_TOKEN", "value": "0" * 64}]}]},
        "status": {"podIP": "10.1.1.2", "containerStatuses": [{"name": "traffic", "ready": True,
            "containerID": "containerd://" + "2" * 64, "restartCount": 0}]},
    }


@contextmanager
def manager_endpoint(*, close_after_reply=False, drop_reply=False):
    class Server(ThreadingHTTPServer):
        daemon_threads = True

        def get_request(self):
            pair = super().get_request()
            self.connections += 1
            return pair

        def shutdown_request(self, request):
            super().shutdown_request(request)
            self.closed.set()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self):
            assert self.path == "/v1/control"
            assert self.headers["Authorization"] == "Bearer " + "0" * 64
            self.server.requests.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            if drop_reply:
                self.close_connection = True
                return
            self.send_response(200)
            self.send_header("Content-Length", "6")
            self.end_headers()
            self.wfile.write(b"absent")
            self.wfile.flush()
            # Emulate an idle TCP close without a Connection: close response.
            self.close_connection = close_after_reply

        def log_message(self, *_args):
            pass

    server = Server(("127.0.0.1", 0), Handler)
    server.connections = 0
    server.requests = []
    server.closed = threading.Event()
    thread = threading.Thread(target=lambda: server.serve_forever(poll_interval=.01), daemon=True)
    thread.start()
    factory = lambda _host, _port, *, timeout: HTTPConnection("127.0.0.1", server.server_port, timeout=timeout)
    try:
        yield server, factory
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_recent_manager_http_connection_is_reused():
    with manager_endpoint() as (server, factory):
        client = TrafficManagerTransport(connection_factory=factory)
        try:
            assert client.absence(manager_pod()) == "absent"
            assert client.absence(manager_pod()) == "absent"
            assert server.connections == 1
            assert len(server.requests) == 2
        finally:
            client.close()


def test_idle_closed_connection_is_replaced_before_next_request():
    with manager_endpoint(close_after_reply=True) as (server, factory):
        client = TrafficManagerTransport(connection_factory=factory, idle_timeout_seconds=.01)
        try:
            assert client.absence(manager_pod()) == "absent"
            assert server.closed.wait(timeout=2)
            time.sleep(.02)
            assert client.absence(manager_pod()) == "absent"
            assert server.connections == 2
            assert len(server.requests) == 2
        finally:
            client.close()


def test_ambiguous_write_response_is_not_replayed():
    with manager_endpoint(drop_reply=True) as (server, factory):
        client = TrafficManagerTransport(connection_factory=factory)
        argv = ["bash", "-c", WORKER_SCRIPT, "cityverse-batch", "cancel", "a" * 32, "0", "e30="]
        try:
            with pytest.raises(PolicyBlocked, match="no replay"):
                client.execute_batch(argv, manager_pod(), timeout=1, maximum=128)
            assert server.connections == 1
            assert len(server.requests) == 1
            assert server.requests[0]["action"] == "cancel"
        finally:
            client.close()
