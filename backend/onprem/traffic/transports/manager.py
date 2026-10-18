"""Persistent, exact-Pod HTTP control. No exec or automatic write retry."""
from __future__ import annotations

from collections import OrderedDict
import hashlib
from http.client import HTTPConnection
import ipaddress
import json
import re
import threading
import time

from backend.onprem.policy.errors import PolicyBlocked
from backend.onprem.runtime.traffic_manager import LEGACY_TRAFFIC_IMAGE, PORT
from backend.onprem.traffic.worker import command as worker_command


class TrafficManagerTransport:
    def __init__(self, *, connection_factory=HTTPConnection, idle_timeout_seconds=60):
        # The Pod server closes idle connections after 120 seconds. Retire
        # cached connections earlier, before sending any new operation.
        if type(idle_timeout_seconds) not in (int, float) or not 0 < idle_timeout_seconds <= 60:
            raise ValueError('Traffic manager client idle timeout must be in (0, 60] seconds')
        self._factory = connection_factory
        self._idle_timeout_seconds = idle_timeout_seconds
        self._lock = threading.Lock()
        self._connections = OrderedDict()

    def execute_batch(self, argv, pod, *, timeout, maximum):
        return self.execute('batch', pod, timeout=timeout, maximum=maximum, _batch_argv=argv)

    def absence(self, pod):
        return self.execute('absence', pod, timeout=5, maximum=128)

    def execute(self, action, pod, *, reservation=None, epoch=0, timeout, maximum, _batch_argv=None):
        # Always revalidate using the same closed builder as the exec path.
        if _batch_argv is None:
            argv = worker_command('identity' if action == 'absence' else action, reservation, epoch=epoch)
        else:
            from backend.onprem.traffic.protocol import (WORKER_SCRIPT, FREE_RAN_WORKER_SCRIPT,
                SHARD_WORKER_SCRIPT, FREE_RAN_SHARD_WORKER_SCRIPT)
            argv = _batch_argv
            if (action != 'batch' or not isinstance(argv, list) or len(argv) != 8
                    or argv[:2] != ['bash', '-c'] or argv[3] != 'cityverse-batch'
                    or argv[2] not in {WORKER_SCRIPT, FREE_RAN_WORKER_SCRIPT, SHARD_WORKER_SCRIPT, FREE_RAN_SHARD_WORKER_SCRIPT}
                    or argv[4] not in {'server','client','ready','client_ready','release','cancel','status'}
                    or not re.fullmatch(r'[a-f0-9]{32}', str(argv[5]))
                    or not re.fullmatch(r'[0-9]{1,15}', str(argv[6]))):
                raise PolicyBlocked('Traffic manager batch command is not immutable')
        meta = pod.get('metadata', {})
        containers = [c for c in pod.get('spec', {}).get('containers', []) if c.get('name') == 'traffic']
        statuses = [s for s in pod.get('status', {}).get('containerStatuses', []) if s.get('name') == 'traffic']
        if len(containers) != 1 or len(statuses) != 1:
            raise PolicyBlocked('Traffic manager container is ambiguous')
        container, status = containers[0], statuses[0]
        auth = [e.get('value') for e in container.get('env', [])
                if e.get('name') == 'CITYVERSE_TRAFFIC_MANAGER_TOKEN']
        try:
            address = ipaddress.ip_address(pod['status']['podIP'])
        except (ValueError, KeyError, TypeError):
            raise PolicyBlocked('Traffic manager Pod address unavailable') from None
        if (address.is_unspecified or address.is_multicast or address.is_loopback
                or len(auth) != 1 or not isinstance(auth[0], str)
                or not re.fullmatch(r'[a-f0-9]{64}', auth[0])
                or container.get('image') == LEGACY_TRAFFIC_IMAGE
                or not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}', str(container.get('image')))
                or container.get('command') != ['/usr/local/bin/cityverse-traffic-manager']
                or status.get('ready') is not True
                or not re.fullmatch(r'containerd://[a-f0-9]{64}', str(status.get('containerID')))
                or type(status.get('restartCount')) is not int
                or type(timeout) not in {int, float} or not 0 < timeout <= (52 if _batch_argv is not None else 10)
                or type(maximum) is not int or not 0 < maximum <= 7*1024*1024+512):
            raise PolicyBlocked('Traffic manager identity or bounds invalid')
        if reservation is not None:
            selected = next(r for r in reservation['roles']
                            if r['podUid'] == reservation['selectedPodUid'] and r['role'] == reservation['selectedRole'])
            if (selected['podUid'] != meta.get('uid') or selected['pod'] != meta.get('name')
                    or selected['namespace'] != meta.get('namespace')
                    or selected['containerID'] != status['containerID']
                    or selected['restartCount'] != status['restartCount']):
                raise PolicyBlocked('Traffic manager reservation epoch changed')
        key = (meta.get('uid'), status['containerID'], status['restartCount'], str(address), auth[0])
        deadline = time.monotonic() + timeout
        with self._lock:
            # Two lanes keep quick status reads independent of slow start/collect.
            control = argv[4] if _batch_argv is not None else action
            lane = (2 if control in {'server','client'} else
                    0 if control in {'identity','absence','status','ready','client_ready'} else 1)
            cache_key = key + (lane,)
            if cache_key not in self._connections:
                # Remove retired epochs of this Pod, without touching in-flight lanes.
                for old in list(self._connections):
                    if (old[0] == key[0] and old[:5] != key) or len(self._connections) >= 128:
                        lock, conn, _last_used = self._connections[old]
                        if lock.acquire(blocking=False):
                            try:
                                if conn is not None:
                                    conn.close()
                                del self._connections[old]
                            finally:
                                lock.release()
                if len(self._connections) >= 128:
                    raise PolicyBlocked('Traffic manager connection capacity exhausted')
                self._connections[cache_key] = [threading.Lock(), None, 0.0]
            entry = self._connections[cache_key]
            self._connections.move_to_end(cache_key)
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not entry[0].acquire(timeout=remaining):
            raise TimeoutError('Traffic manager request deadline')
        try:
            if entry[1] is not None and time.monotonic() - entry[2] >= self._idle_timeout_seconds:
                entry[1].close()
                entry[1] = None
            def budget():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError('Traffic manager request deadline')
                if entry[1] is not None:
                    entry[1].timeout = remaining
                    if entry[1].sock is not None:
                        entry[1].sock.settimeout(remaining)
                return remaining
            if entry[1] is None:
                entry[1] = self._factory(str(address), PORT, timeout=budget())
            payload = {'action': action, 'encoded': argv[-2], 'epoch': epoch,
                               'scriptSha256': hashlib.sha256(argv[2].encode()).hexdigest(),
                               'timeout': budget(), 'podUid': meta.get('uid')}
            if _batch_argv is not None:
                payload.update(mode='batch', token=argv[5], action=argv[4], epoch=int(argv[6]), encoded=argv[7])
            body = json.dumps(payload,
                              separators=(',', ':'), allow_nan=False).encode()
            entry[1].request('POST', '/v1/control', body=body,
                             headers={'Authorization': 'Bearer ' + auth[0], 'Content-Type': 'application/json'})
            budget()
            response = entry[1].getresponse()
            if response.status != 200 or response.length is None or response.length > maximum:
                raise PolicyBlocked('Traffic manager response rejected')
            output = bytearray()
            while response.length:
                budget()
                chunk = response.read1(min(65536, maximum + 1 - len(output)))
                if not chunk or len(output) + len(chunk) > maximum:
                    raise PolicyBlocked('Traffic manager response incomplete or oversized')
                output.extend(chunk)
            budget()
            entry[2] = time.monotonic()
            return output.decode('ascii')
        except TimeoutError:
            if entry[1] is not None:
                entry[1].close()
            entry[1] = None
            raise TimeoutError('Traffic manager request deadline') from None
        except Exception:
            if entry[1] is not None:
                entry[1].close()
            entry[1] = None
            raise PolicyBlocked('Traffic manager request failed; no replay') from None
        finally:
            entry[0].release()

    def close(self):
        with self._lock:
            entries = list(self._connections.values())
        for lock, connection, _last_used in entries:
            with lock:
                if connection is not None:
                    connection.close()


def configured_manager_transport(environment, *, detached_enabled):
    image = environment.get('CITYVERSE_ONPREM_TRAFFIC_MANAGER_IMAGE')
    if image is None:
        return None
    if (not detached_enabled or environment.get('CITYVERSE_ONPREM_PROFILE') != 'wsl-kubeadm'
            or not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}', image) or image == LEGACY_TRAFFIC_IMAGE):
        raise PolicyBlocked('Traffic manager requires a pinned image and WSL detached profile')
    return TrafficManagerTransport()
