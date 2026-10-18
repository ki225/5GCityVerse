"""Opt-in, fixed PodList/namespace GETs using explicit kubeconfig X509.

This is deliberately not a general Kubernetes client. Mutations and exec keep
their existing transport. Responses are never cached.
"""
from __future__ import annotations

import base64
from http.client import HTTPSConnection
import ipaddress
import json
import os
from pathlib import Path
import re
import ssl
import stat
from threading import Lock, TIMEOUT_MAX
import time
from urllib.parse import quote, urlsplit

import yaml

from backend.onprem.runtime.kubeadm import LABEL
from backend.onprem.runtime.ue import EvidenceUnavailable

MAX_BODY_BYTES = 1024 * 1024
_FAILURE = 'Explicit-target Kubernetes Pod read unavailable'


def _one(values, name, field):
    if not isinstance(values, list):
        raise ValueError()
    matches = [item[field] for item in values if isinstance(item, dict)
               and item.get('name') == name and isinstance(item.get(field), dict)]
    if len(matches) != 1:
        raise ValueError()
    return matches[0]


def _pem(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 128 * 1024:
        raise ValueError()
    decoded = base64.b64decode(value, validate=True)
    if not decoded or len(decoded) > 96 * 1024:
        raise ValueError()
    return decoded


def _tls_context(ca, certificate, key):
    """OpenSSL reads anonymous Linux files; no persistent key file is created."""
    context = ssl.create_default_context(cadata=ca.decode('ascii'))
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    descriptors = []
    try:
        for value in (certificate, key):
            fd = os.memfd_create('cityverse-k8s-x509', os.MFD_CLOEXEC)
            descriptors.append(fd)
            os.fchmod(fd, 0o600)
            with os.fdopen(os.dup(fd), 'wb') as stream:
                stream.write(value)
        def no_password():
            raise ValueError()
        context.load_cert_chain(f'/proc/self/fd/{descriptors[0]}',
                                f'/proc/self/fd/{descriptors[1]}', password=no_password)
    finally:
        for fd in descriptors:
            os.close(fd)
    return context


class KubernetesPodRead:
    def __init__(self, context, namespace, *, kubeconfig=None):
        try:
            if (not isinstance(context, str) or not context
                    or not isinstance(namespace, str)
                    or not re.fullmatch(r'[a-z0-9][a-z0-9-]*', namespace)):
                raise ValueError()
            raw_path = kubeconfig if kubeconfig is not None else os.environ.get('KUBECONFIG')
            if not isinstance(raw_path, (str, Path)) or not raw_path:
                raise ValueError()
            path = Path(raw_path)
            if not path.is_absolute():
                raise ValueError()
            with path.open('rb') as stream:
                metadata = os.fstat(stream.fileno())
                if (not stat.S_ISREG(metadata.st_mode) or metadata.st_size > MAX_BODY_BYTES
                        or metadata.st_mode & 0o022 or metadata.st_uid not in {0, os.geteuid()}):
                    raise ValueError()
                raw = stream.read(MAX_BODY_BYTES + 1)
            if len(raw) > MAX_BODY_BYTES:
                raise ValueError()
            document = yaml.safe_load(raw)
            selected = _one(document['contexts'], context, 'context')
            if (set(selected) - {'cluster', 'user', 'namespace'}
                    or selected.get('namespace', namespace) != namespace):
                raise ValueError()
            cluster = _one(document['clusters'], selected['cluster'], 'cluster')
            user = _one(document['users'], selected['user'], 'user')
            # No exec/token providers, insecure TLS, proxy, or implicit context.
            if (set(cluster) != {'server', 'certificate-authority-data'}
                    or set(user) != {'client-certificate-data', 'client-key-data'}):
                raise ValueError()
            raw_server = cluster['server']
            if not isinstance(raw_server, str) or any(ord(c) <= 32 or ord(c) >= 127 for c in raw_server):
                raise ValueError()
            server = urlsplit(raw_server)
            if (server.scheme != 'https' or not server.hostname or server.username is not None
                    or server.password is not None or server.path not in {'', '/'}
                    or server.query or server.fragment):
                raise ValueError()
            host = server.hostname
            try:
                address = ipaddress.ip_address(host)
            except ValueError:
                if (len(host) > 253 or not re.fullmatch(r'[A-Za-z0-9.-]+', host)
                        or any(not re.fullmatch(r'[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?',
                                              part) for part in host.rstrip('.').split('.'))):
                    raise ValueError()
            else:
                if address.is_unspecified or address.is_multicast:
                    raise ValueError()
            self.host, self.port = host, server.port or 443
            self.context = _tls_context(_pem(cluster['certificate-authority-data']),
                                        _pem(user['client-certificate-data']),
                                        _pem(user['client-key-data']))
            self.path = '/api/v1/namespaces/' + namespace + '/pods'
            self.namespace = namespace
            self._lock = Lock()
            self._connection = None
        except Exception:
            raise EvidenceUnavailable(_FAILURE) from None

    def _discard(self):
        if self._connection is not None:
            try:
                self._connection.close()
            except Exception:
                pass
            self._connection = None

    def pods(self, *, deadline, managed=False):
        """Only all namespace Pods or the controller's fixed managed selector."""
        return self._read(deadline=deadline, managed=managed, namespace=False)

    def namespace_record(self, *, deadline):
        """Only the configured namespace; no caller-provided resource path."""
        return self._read(deadline=deadline, managed=False, namespace=True)

    def pod(self, name, *, deadline):
        if (type(name) is not str or len(name) > 253
                or any(not re.fullmatch(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?', label)
                       for label in name.split('.'))):
            raise EvidenceUnavailable(_FAILURE)
        return self._read(deadline=deadline, managed=False, namespace=False, pod_name=name)

    def workloads(self, resource, *, deadline):
        """Only native deployments/statefulsets for city bootstrap readiness."""
        if type(resource) is not str or resource not in {'deployments', 'statefulsets'}:
            raise EvidenceUnavailable(_FAILURE)
        return self._read(deadline=deadline, managed=False, namespace=False, resource=resource)

    def _read(self, *, deadline, managed, namespace, resource=None, pod_name=None):
        if type(managed) is not bool or type(deadline) not in {int, float}:
            raise EvidenceUnavailable(_FAILURE)
        remaining = deadline - time.monotonic()
        if not 0 < remaining <= TIMEOUT_MAX or not self._lock.acquire(timeout=remaining):
            raise EvidenceUnavailable(_FAILURE)
        try:
            path = ('/api/v1/namespaces/' + self.namespace if namespace else
                    self.path + ('?labelSelector=' + quote(LABEL, safe='') if managed else ''))
            if resource is not None:
                path = '/apis/apps/v1/namespaces/' + self.namespace + '/' + resource
            elif pod_name is not None:
                path = self.path + '/' + quote(pod_name, safe='')
            for _ in range(2):
                response = None
                transport_socket = None
                attempt_deadline = min(deadline, time.monotonic() + 5)
                try:
                    def budget():
                        left = attempt_deadline - time.monotonic()
                        if left <= 0:
                            raise TimeoutError()
                        active_socket = transport_socket or self._connection.sock
                        if active_socket is not None:
                            active_socket.settimeout(left)
                        self._connection.timeout = left

                    if self._connection is None:
                        self._connection = HTTPSConnection(self.host, self.port,
                            context=self.context, timeout=max(0.001, attempt_deadline - time.monotonic()))
                    budget()
                    self._connection.request('GET', path, headers={'Accept': 'application/json'})
                    transport_socket = self._connection.sock
                    budget()
                    response = self._connection.getresponse()
                    if response.status != 200 or (response.length is not None
                                                 and response.length > MAX_BODY_BYTES):
                        raise ValueError()
                    body = bytearray()
                    while response.length != 0:
                        budget()
                        chunk = response.read1(min(65536, MAX_BODY_BYTES + 1 - len(body)))
                        if not chunk:
                            if response.length not in {None, 0}:
                                raise ValueError()
                            break
                        body.extend(chunk)
                        if len(body) > MAX_BODY_BYTES:
                            raise ValueError()
                    data = json.loads(body)
                    if (time.monotonic() >= attempt_deadline or not isinstance(data, dict)
                            or data.get('apiVersion') != ('apps/v1' if resource else 'v1')):
                        raise ValueError()
                    if namespace:
                        valid = (data.get('kind') == 'Namespace'
                                 and data.get('metadata', {}).get('name') == self.namespace)
                    elif pod_name is not None:
                        valid = (data.get('kind') == 'Pod'
                                 and data.get('metadata', {}).get('name') == pod_name
                                 and data.get('metadata', {}).get('namespace') == self.namespace)
                    else:
                        expected_kind = ({'deployments': 'DeploymentList', 'statefulsets': 'StatefulSetList'}[resource]
                                         if resource else 'PodList')
                        valid = (data.get('kind') == expected_kind and isinstance(data.get('items'), list)
                                 and all(isinstance(item, dict)
                                         and item.get('metadata', {}).get('namespace') == self.namespace
                                         for item in data['items']))
                    if not valid:
                        raise ValueError()
                    return data
                except Exception:
                    self._discard()
                finally:
                    if response is not None:
                        try:
                            response.close()
                        except Exception:
                            pass
                if time.monotonic() >= deadline:
                    break
            raise EvidenceUnavailable(_FAILURE) from None
        finally:
            self._lock.release()
