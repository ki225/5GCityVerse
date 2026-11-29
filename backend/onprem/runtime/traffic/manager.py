"""Persistent, exact-Pod HTTP control. No exec or automatic write retry."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict

from collections import OrderedDict
import base64
import hashlib
from http.client import HTTPConnection
import ipaddress
import json
import logging
import math
import re
import threading
import time

from backend.onprem.domain.intents.policy_errors import ManagerResponseRejected, PolicyBlocked
from backend.onprem.core.settings import LEGACY_TRAFFIC_IMAGE
from backend.onprem.runtime.traffic.pod import PORT
from backend.onprem.runtime.traffic.worker import command as worker_command


def _discard_connection(entry):
    connection, entry[1] = entry[1], None
    if connection is not None:
        try:
            connection.close()
        except Exception:
            pass  # Disposal cannot replace the original request failure.


class _TokenLocks:
    """Only active holders/waiters exist; register before waiting, release last."""
    def __init__(self):
        self._lock = threading.Lock()
        self._entries = {}

    def acquire(self, key, deadline):
        with self._lock:
            gate = self._entries.get(key)
            if gate is None:
                if len(self._entries) >= 256:
                    raise PolicyBlocked('Traffic manager token capacity exhausted')
                gate = [threading.Lock(), 0]
                self._entries[key] = gate
            gate[1] += 1

        def unref():
            with self._lock:
                gate[1] -= 1
                if gate[1] == 0 and self._entries.get(key) is gate:
                    del self._entries[key]

        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not gate[0].acquire(timeout=remaining):
                raise TimeoutError('Traffic manager request deadline')
        except BaseException:
            unref()
            raise

        def release():
            gate[0].release()
            unref()
        return release


class _MutationPool:
    """Four reserved connection seats for independent tokens in one Pod epoch."""
    def __init__(self):
        self.entries = [[threading.Lock(), None, 0.0, 0] for _ in range(4)]
        self.users = 0  # Transport lock protects holders AND token/lane waiters.
        self._condition = threading.Condition()
        self._available = list(range(4))
        self._closing = False

    def closing(self, value):
        with self._condition:
            self._closing = value
            self._condition.notify_all()

    def acquire(self, deadline):
        with self._condition:
            while True:
                if self._closing:
                    raise PolicyBlocked('Traffic manager transport is closing')
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError('Traffic manager request deadline')
                if self._available:
                    return self._available.pop(0)
                self._condition.wait(timeout=remaining)

    def release(self, index):
        with self._condition:
            self._available.append(index)
            self._condition.notify()


class TrafficManagerTransport:
    def __init__(self, *, connection_factory=HTTPConnection, idle_timeout_seconds=60):
        # The Pod server closes idle connections after 120 seconds. Retire
        # cached connections earlier, before sending any new operation.
        if type(idle_timeout_seconds) not in (int, float) or not 0 < idle_timeout_seconds <= 60:
            raise ValueError('Traffic manager client idle timeout must be in (0, 60] seconds')
        self._factory = connection_factory
        self._idle_timeout_seconds = idle_timeout_seconds
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
        self._connections = OrderedDict()
        self._mutation_pools = {}
        self._token_locks = _TokenLocks()
        self._active_requests = 0
        self._closing = False

    def _evict_idle(self, key, needed):
        """Under the transport lock, retire complete idle pools or plain lanes."""
        for old in list(self._connections):
            if old not in self._connections:
                continue
            if not ((old[0] == key[0] and old[:-1] != key)
                    or len(self._connections) + needed > 128):
                continue
            if isinstance(old[-1], tuple):
                pool = self._mutation_pools[old[:-1]]
                if pool.users:
                    continue
                # A pool with zero users has no waiters or leased seats.
                for index, entry in enumerate(pool.entries):
                    _discard_connection(entry)
                    del self._connections[old[:-1] + (('mutation', index),)]
                del self._mutation_pools[old[:-1]]
            else:
                entry = self._connections[old]
                if entry[3]:
                    continue
                _discard_connection(entry)
                del self._connections[old]

    def _lease_connection(self, key, lane, token, deadline, diagnostic):
        """Pin before waiting so eviction/close cannot replace a waiter's mutex."""
        pool = None
        entry = None
        with self._condition:
            if self._closing:
                raise PolicyBlocked('Traffic manager transport is closing')
            if token is not None:
                pool = self._mutation_pools.get(key)
                self._evict_idle(key, 0 if pool is not None else 4)
                if pool is None:
                    if len(self._connections) + 4 > 128:
                        raise PolicyBlocked('Traffic manager connection capacity exhausted')
                    pool = _MutationPool()
                    self._mutation_pools[key] = pool
                    for index, seat in enumerate(pool.entries):
                        self._connections[key + (('mutation', index),)] = seat
                pool.users += 1
            else:
                cache_key = key + (lane,)
                entry = self._connections.get(cache_key)
                self._evict_idle(key, 0 if entry is not None else 1)
                if entry is None:
                    if len(self._connections) >= 128:
                        raise PolicyBlocked('Traffic manager connection capacity exhausted')
                    entry = [threading.Lock(), None, 0.0, 0]
                    self._connections[cache_key] = entry
                entry[3] += 1
                self._connections.move_to_end(cache_key)
            self._active_requests += 1

        def unpin():
            with self._condition:
                if pool is not None:
                    pool.users -= 1
                else:
                    entry[3] -= 1
                self._active_requests -= 1
                self._condition.notify_all()

        release_token, index, locked = None, None, False
        try:
            if pool is not None:
                diagnostic.update(phase='mutation_token_wait', reason='deadline')
                release_token = self._token_locks.acquire(key + (token,), deadline)
                diagnostic.update(phase='mutation_lane_wait', reason='deadline')
                index = pool.acquire(deadline)
                entry = pool.entries[index]
                locked = entry[0].acquire(blocking=False)
                if not locked:
                    raise PolicyBlocked('Traffic manager connection seat unavailable')
                with self._condition:
                    self._connections.move_to_end(key + (('mutation', index),))
            else:
                diagnostic.update(phase='lane_wait', reason='deadline')
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not entry[0].acquire(timeout=remaining):
                    raise TimeoutError('Traffic manager request deadline')
                locked = True
                with self._condition:
                    if self._closing:
                        raise PolicyBlocked('Traffic manager transport is closing')
        except BaseException:
            if locked:
                entry[0].release()
            if index is not None:
                pool.release(index)
            if release_token is not None:
                release_token()
            unpin()
            raise

        def release():
            try:
                entry[0].release()
                if pool is not None:
                    pool.release(index)
                    release_token()
            finally:
                unpin()
        return entry, release

    def absence(self, pod):
        return self.execute('absence', pod, timeout=5, maximum=128)

    def census(self, pod, *, timeout):
        """Full native runtime read; unsupported old producers fail closed."""
        return json.loads(self.execute('census', pod, timeout=timeout, maximum=1024*1024))

    def application_probe(self, pod, *, reservation, profile, binding, timeout=10):
        from backend.onprem.runtime.traffic.application_probe import validate_profile, validate_receipt, valid_probe_binding
        validate_profile(profile, timeout)
        if not valid_probe_binding(binding):
            raise PolicyBlocked('Invalid application probe binding')
        encoded = base64.b64encode(json.dumps(reservation, sort_keys=True,
            separators=(',', ':'), allow_nan=False).encode()).decode('ascii')
        started = time.time()
        raw = self.execute('probe', pod, reservation=reservation, epoch=0, timeout=timeout,
            maximum=1024*1024, _continuous_encoded=encoded, _application_probe=profile, _probe_binding=binding)
        return validate_receipt(json.loads(raw), reservation, profile, binding=binding,
            request_start=started, request_end=time.time())

    def continuous(self, action, pod, *, reservation, cursor=0, timeout=10):
        """The native manager owns the reservation; never replay a write."""
        if (action not in {'start', 'read', 'status', 'stop'} or type(cursor) is not int
                or cursor < 0 or (action != 'read' and cursor != 0)
                or type(reservation) is not dict
                or reservation.get('schemaVersion') != 'cityverse.continuous/v1'
                or not re.fullmatch(r'[a-f0-9]{32}', str(reservation.get('token')))):
            raise PolicyBlocked('Invalid continuous manager request')
        encoded = base64.b64encode(json.dumps(reservation, sort_keys=True,
            separators=(',', ':'), allow_nan=False).encode()).decode('ascii')
        requested_at = time.time()
        raw = self.execute(action, pod, reservation=json.loads(base64.b64decode(encoded)),
            epoch=cursor, timeout=timeout, maximum=1024*1024, _continuous_encoded=encoded)
        received_at = time.time()
        result = json.loads(raw)
        if (type(result) is not dict or result.get('schemaVersion') != 'cityverse.continuous-receipt/v1'
                or result.get('token') != reservation['token']
                or result.get('reservationDigest') != hashlib.sha256(base64.b64decode(encoded)).hexdigest()
                or result.get('state') not in {'RUNNING', 'STOPPED'}
                or type(result.get('absenceProven')) is not bool
                or type(result.get('cursor')) is not int or result['cursor'] < cursor
                or type(result.get('lines')) is not list or len(result['lines']) > 128
                or any(type(line) is not str or not line.endswith('\n') for line in result['lines'])
                or sum(len(line.encode()) for line in result['lines']) > 65536
                or (action == 'read' and result['cursor'] != cursor + sum(len(line.encode()) for line in result['lines']))
                or (action != 'read' and result['lines'])
                or (action == 'start' and (result['state'] != 'RUNNING' or result['absenceProven']))):
            raise PolicyBlocked('Invalid continuous manager receipt')
        clock = result.get('clock')
        try:
            resolution = time.get_clock_info('time').resolution
        except (AttributeError, ValueError, OSError):
            raise PolicyBlocked('Local wall-clock resolution unavailable') from None
        if (type(clock) is not dict or clock.get('boot_id') != reservation.get('selectedBootId')
                or type(resolution) not in (int, float) or not math.isfinite(resolution) or not 0 < resolution < timeout
                or any(type(clock.get(k)) not in (int, float) or not math.isfinite(clock[k])
                       for k in ('wall_before', 'wall_after', 'boottime_before', 'boottime_after'))
                or not requested_at-resolution <= clock['wall_before'] <= clock['wall_after'] <= received_at+resolution
                or not 0 <= clock['boottime_before'] <= clock['boottime_after']):
            # Only the measured local wall-clock sampling resolution expands
            # this bracket; raw native times remain unchanged. No skew policy.
            raise PolicyBlocked('Continuous manager observation clock is not fresh')
        result['requestClock'] = dict(wallBefore=requested_at, wallAfter=received_at,
                                     resolutionSeconds=resolution)
        return result

    def execute(self, action, pod, *, reservation=None, epoch=0, timeout, maximum,
                _continuous_encoded=None, _application_probe=None, _probe_binding=None):
        diagnostic = {'phase': 'command', 'reason': 'command', 'httpStatus': None,
                      'responseBytes': None, 'receivedBytes': 0, 'errorType': None}
        started = time.monotonic()
        deadline = started + timeout if type(timeout) in {int, float} else started
        try:
            if type(timeout) not in {int, float} or not 0 < timeout <= 10:
                raise PolicyBlocked('Traffic manager identity or bounds invalid')
            for attempt in range(2):
                try:
                    remaining = min(timeout, deadline - time.monotonic())
                    if remaining <= 0:
                        raise PolicyBlocked('Traffic manager request deadline expired')
                    return self._execute(action, pod, reservation=reservation, epoch=epoch,
                        timeout=remaining, maximum=maximum,
                        _diagnostic=diagnostic, _continuous_encoded=_continuous_encoded,
                        _application_probe=_application_probe, _probe_binding=_probe_binding)
                except PolicyBlocked:
                    # These two commands only observe the same exact reservation.
                    # A transient manager refusal is confirmed once inside the
                    # original budget; every new request rechecks the Pod epoch.
                    remaining = deadline-time.monotonic()
                    if (attempt or _continuous_encoded is not None or action not in {'status', 'capability'}
                            or diagnostic.get('httpStatus') != 409 or remaining <= .05):
                        raise
                    logging.getLogger(__name__).warning(
                        'Traffic manager read confirmation action=%s priorHttpStatus=409 attempt=2', action)
                    time.sleep(.025)
                    diagnostic.update(phase='command', reason='command', httpStatus=None,
                                      responseBytes=None, receivedBytes=0, errorType=None)
        except Exception as error:
            # Failure-only telemetry must not replace the original exception,
            # serialize remote values, or accidentally expose the bearer token.
            known = {'PolicyBlocked', 'TimeoutError', 'RemoteDisconnected', 'ConnectionRefusedError',
                     'ConnectionResetError', 'BrokenPipeError', 'IncompleteRead', 'OSError',
                     'UnicodeDecodeError', 'JSONDecodeError', 'ValueError', 'TypeError', 'KeyError'}
            category = diagnostic['errorType'] or type(error).__name__
            control = action
            control = control if type(control) is str and control in {'identity', 'absence', 'capability', 'start', 'status',
                'release', 'collect', 'cancel'} else 'unknown'
            role = reservation.get('selectedRole') if isinstance(reservation, dict) else None
            role = role if type(role) is str and role in {'client', 'server'} else 'unknown'
            try:
                logging.getLogger(__name__).warning(
                    'Traffic manager request failure phase=%s reasonCode=%s errorType=%s '
                    'httpStatus=%s responseBytes=%s receivedBytes=%s elapsedSeconds=%.6f action=%s role=%s',
                    diagnostic['phase'], 'timeout' if isinstance(error, TimeoutError) else diagnostic['reason'],
                    category if category in known else 'other', diagnostic['httpStatus'],
                    diagnostic['responseBytes'], diagnostic['receivedBytes'], time.monotonic() - started,
                    control, role)
            except Exception:
                pass
            raise

    def _execute(self, action, pod, *, reservation, epoch, timeout, maximum,
                 _diagnostic, _continuous_encoded=None, _application_probe=None, _probe_binding=None):
        # Always revalidate using the same closed builder as the exec path.
        argv = (worker_command('identity', None) if _continuous_encoded is not None else
                worker_command('identity' if action in {'absence', 'census'} else action, reservation, epoch=epoch))
        _diagnostic.update(phase='metadata', reason='metadata')
        meta = pod.get('metadata', {})
        containers = [c for c in pod.get('spec', {}).get('containers', []) if c.get('name') == 'traffic']
        statuses = [s for s in pod.get('status', {}).get('containerStatuses', []) if s.get('name') == 'traffic']
        if len(containers) != 1 or len(statuses) != 1:
            raise PolicyBlocked('Traffic manager container is ambiguous')
        container, status = containers[0], statuses[0]
        try:
            address = ipaddress.ip_address(pod['status']['podIP'])
        except (ValueError, KeyError, TypeError):
            raise PolicyBlocked('Traffic manager Pod address unavailable') from None
        if (address.is_unspecified or address.is_multicast or address.is_loopback
                or container.get('image') == LEGACY_TRAFFIC_IMAGE
                or not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}', str(container.get('image')))
                or container.get('command') != ['/usr/local/bin/cityverse-traffic-manager']
                or status.get('ready') is not True
                or not re.fullmatch(r'containerd://[a-f0-9]{64}', str(status.get('containerID')))
                or type(status.get('restartCount')) is not int
                or type(timeout) not in {int, float} or not 0 < timeout <= 10
                or type(maximum) is not int or not 0 < maximum <= 7*1024*1024+512):
            raise PolicyBlocked('Traffic manager identity or bounds invalid')
        if reservation is not None:
            _diagnostic.update(phase='reservation', reason='reservation_epoch')
            selected = next(r for r in reservation['roles']
                            if r['podUid'] == reservation['selectedPodUid'] and r['role'] == reservation['selectedRole'])
            if (selected['podUid'] != meta.get('uid') or selected['pod'] != meta.get('name')
                    or selected['namespace'] != meta.get('namespace')
                    or selected['containerID'] != status['containerID']
                    or selected['restartCount'] != status['restartCount']):
                raise PolicyBlocked('Traffic manager reservation epoch changed')
        key = (meta.get('uid'), status['containerID'], status['restartCount'], str(address))
        deadline = time.monotonic() + timeout
        _diagnostic.update(phase='connection_pool', reason='connection_capacity')
        control = action
        lane = 0 if control in {'identity','absence','census','status'} else 1
        token = None
        if _continuous_encoded is not None:
            token = reservation['token'].encode('ascii')
        elif (reservation is not None
                and control in {'capability','start','release','collect','cancel'}):
            # Bind serialization to the closed command bytes, not a caller's
            # mutable reservation after the validated builder returned.
            matches = re.findall(rb'"token":"([a-f0-9]{32})"',
                                 base64.b64decode(argv[-2], validate=True))
            if len(matches) != 1:
                raise PolicyBlocked('Traffic manager command token is ambiguous')
            token = matches[0]
        entry, release_connection = self._lease_connection(key, lane, token, deadline, _diagnostic)
        try:
            _diagnostic.update(phase='connection', reason='connection')
            if entry[1] is not None and time.monotonic() - entry[2] >= self._idle_timeout_seconds:
                _discard_connection(entry)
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
            _diagnostic.update(phase='payload_encode', reason='json_encode')
            payload = {'action': action, 'encoded': argv[-2], 'epoch': epoch,
                               'scriptSha256': hashlib.sha256(argv[2].encode()).hexdigest(),
                               'timeout': budget(), 'podUid': meta.get('uid')}
            if _continuous_encoded is not None:
                payload.update(mode='continuous', encoded=_continuous_encoded, scriptSha256='')
            if _application_probe is not None:
                payload['probe'] = _application_probe
                payload['probeBinding'] = _probe_binding
            body = json.dumps(payload,
                              separators=(',', ':'), allow_nan=False).encode()
            _diagnostic.update(phase='request', reason='connection')
            entry[1].request('POST', '/v1/control', body=body,
                             headers={'Content-Type': 'application/json'})
            budget()
            _diagnostic.update(phase='response_headers', reason='connection')
            response = entry[1].getresponse()
            _diagnostic.update(httpStatus=response.status if type(response.status) is int else None,
                responseBytes=response.length if type(response.length) is int else None)
            if response.status != 200 or response.length is None or response.length > maximum:
                _diagnostic['reason'] = 'http_status' if response.status != 200 else 'response_size'
                raise PolicyBlocked('Traffic manager response rejected')
            output = bytearray()
            _diagnostic.update(phase='response_body', reason='response_incomplete')
            while response.length:
                budget()
                chunk = response.read1(min(65536, maximum + 1 - len(output)))
                _diagnostic['receivedBytes'] = len(output) + len(chunk)
                if not chunk or len(output) + len(chunk) > maximum:
                    _diagnostic['reason'] = 'response_incomplete' if not chunk else 'response_size'
                    raise PolicyBlocked('Traffic manager response incomplete or oversized')
                output.extend(chunk)
            # Some Python 3.11 builds leave fully consumed read1() responses
            # open. Release the response wrapper before reusing its TCP socket.
            response.close()
            budget()
            entry[2] = time.monotonic()
            _diagnostic.update(phase='response_decode', reason='response_encoding')
            return output.decode('ascii')
        except TimeoutError as error:
            _diagnostic['errorType'] = type(error).__name__
            _discard_connection(entry)
            raise TimeoutError('Traffic manager request deadline') from None
        except Exception as error:
            _diagnostic['errorType'] = type(error).__name__
            _discard_connection(entry)
            if _diagnostic['reason'] == 'http_status':
                raise ManagerResponseRejected('Traffic manager rejected the request; no replay') from None
            raise PolicyBlocked('Traffic manager request failed; no replay') from None
        finally:
            release_connection()

    def close(self):
        # Block new admissions and wake lane waiters; drain original calls.
        # Once closed/drained, a later call can open a fresh connection as before.
        with self._condition:
            while self._closing:
                self._condition.wait()
            self._closing = True
            for pool in self._mutation_pools.values():
                pool.closing(True)
            while self._active_requests:
                self._condition.wait()
            entries = list(self._connections.values())
        try:
            for entry in entries:
                _discard_connection(entry)
        finally:
            with self._condition:
                for pool in self._mutation_pools.values():
                    pool.closing(False)
                self._closing = False
                self._condition.notify_all()


def configured_manager_transport(environment, *, detached_enabled):
    image = environment.get('CITYVERSE_ONPREM_TRAFFIC_MANAGER_IMAGE')
    if image is None:
        return None
    if (not detached_enabled or environment.get('CITYVERSE_ONPREM_PROFILE') != 'wsl-kubeadm'
            or not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}', image) or image == LEGACY_TRAFFIC_IMAGE):
        raise PolicyBlocked('Traffic manager requires a pinned image and WSL detached profile')
    return TrafficManagerTransport()


class ConfiguredManagerCensusTransport:
    """Only the read operation, pinned to the operator-selected manager image."""
    def __init__(self, image):
        if type(image) is not str or re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', image) is None:
            raise ValueError('Pinned traffic manager image required for native census')
        self.image, self.transport = image, TrafficManagerTransport()

    def census(self, pod, *, timeout):
        rows = [c for c in pod.get('spec', {}).get('containers', ()) if c.get('name') == 'traffic']
        if len(rows) != 1 or rows[0].get('image') != self.image:
            raise EvidenceConflict('Native census manager image differs from the configured source')
        return self.transport.census(pod, timeout=timeout)
