"""Default-OFF, fixed K8s-exec worker. Frames are observations, never QoS proof.

The parent must durably claim its journal BEFORE exec and independently fence
Pod UID/image, validate paired iperf receipts, and prove process absence after
exit. Local Downward API identity is not Kubernetes attestation.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import re
import selectors
import stat
import sys
import time
from urllib.request import urlopen

from backend.onprem.evidence.capture_contract import canonical, verify_intent, verify_status_intent, PROFILE_BIDIR
from backend.onprem.policy.policy_observer import CaptureBlocked, FixedNetnsObserver, namespace_inode

SCHEMA = 'cityverse.capture-worker/v1'
STATE_ROOT = Path('/run/cityverse-capture')
KEY_FILE = Path('/run/cityverse-capture-key/key')
POD_UID_FILE = Path('/etc/cityverse/pod-uid')
MAX_FRAME = 8 * 1024 * 1024


def require(value, code):
    if not value:
        raise CaptureBlocked(code)


def decode_line(raw, limit):
    require(type(raw) is bytes and len(raw) <= limit and raw.endswith(b'\n'), 'capture.input_bound')
    def pairs(items):
        result = {}
        for key, value in items:
            require(key not in result, 'capture.duplicate_key')
            result[key] = value
        return result
    try:
        value = json.loads(raw, object_pairs_hook=pairs,
                           parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
        require(canonical(value) + b'\n' == raw, 'capture.noncanonical_input')
        return value
    except (ValueError, TypeError, UnicodeError):
        raise CaptureBlocked('capture.invalid_json') from None


def private_file(path, bound):
    require(os.path.realpath(path) == os.path.abspath(path), 'capture.symlink_parent')
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_size <= bound, 'capture.private_file_invalid')
        value = os.read(fd, bound + 1)
        require(len(value) <= bound, 'capture.private_file_bound')
        return value
    finally:
        os.close(fd)


class ClaimStore:
    """Permanent action-keyed claims; never prune/rearm expired/failed tokens."""
    def __init__(self, root=STATE_ROOT):
        import fcntl
        self.fcntl = fcntl
        require(os.path.realpath(root) == os.path.abspath(root), 'capture.symlink_parent')
        self.fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        info = os.fstat(self.fd)
        if info.st_uid != os.geteuid() or info.st_mode & 0o022:
            os.close(self.fd)
            raise CaptureBlocked('capture.state_root_not_private')

    def close(self):
        os.close(self.fd)

    def _lock(self, mode):
        deadline = time.monotonic() + 2
        while True:
            try:
                self.fcntl.flock(self.fd, mode | self.fcntl.LOCK_NB)
                return
            except BlockingIOError:
                require(time.monotonic() < deadline, 'capture.claim_lock_timeout')
                time.sleep(.01)

    def claim(self, intent, token, process, key, *, now=time.time):
        validate_process(process)
        name = hashlib.sha256(canonical([intent['roundId'], intent['actionId']])).hexdigest()
        self._lock(self.fcntl.LOCK_EX)
        try:
            require(now() < intent['expiresAt'], 'capture.expired')
            require(len(os.listdir(self.fd)) < 512, 'capture.claim_capacity')
            value = {'token': token, 'actionId': intent['actionId'],
                'roundId': intent['roundId'], 'expiresAt': intent['expiresAt'], 'state': 'claimed',
                'intentSha256': hashlib.sha256(canonical(intent)).hexdigest(), 'process': process}
            require(type(key) is bytes and len(key) >= 32, 'capture.key_invalid')
            self._create(name + '.claim', {**value, 'claimHmac': hmac.new(key, canonical(value), hashlib.sha256).hexdigest()})
        finally:
            self.fcntl.flock(self.fd, self.fcntl.LOCK_UN)
        return name

    def _create(self, name, value):
        try:
            fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=self.fd)
        except FileExistsError:
            raise CaptureBlocked('capture.action_already_claimed') from None
        try:
            data = canonical(value)
            while data:
                data = data[os.write(fd, data):]
            os.fsync(fd)
        finally:
            os.close(fd)
        os.fsync(self.fd)

    def terminal(self, name, state):
        require(re.fullmatch('[a-f0-9]{64}', name) is not None and state in {'sealed', 'unknown'}, 'capture.terminal_invalid')
        self._lock(self.fcntl.LOCK_EX)
        try:
            self._create(name + '.closed', {'state': state})
        finally:
            self.fcntl.flock(self.fd, self.fcntl.LOCK_UN)

    def status(self, intent, token, key):
        """Read existing ownership only. Partial/missing claims stay unknown."""
        name = hashlib.sha256(canonical([intent['roundId'], intent['actionId']])).hexdigest()
        def read(suffix):
            fd = os.open(name + suffix, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=self.fd)
            try:
                info = os.fstat(fd)
                require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
                        and not info.st_mode & 0o077 and info.st_size <= 4096, 'capture.claim_file_invalid')
                raw = os.read(fd, 4097)
                return decode_line(raw + b'\n', 4097)
            finally:
                os.close(fd)
        self._lock(self.fcntl.LOCK_SH)
        try:
            value = read('.claim')
            signature = value.pop('claimHmac', None)
            require(type(key) is bytes and len(key) >= 32 and isinstance(signature, str)
                    and hmac.compare_digest(signature, hmac.new(key, canonical(value), hashlib.sha256).hexdigest()),
                    'capture.claim_authentication_invalid')
            require(set(value) == {'token', 'actionId', 'roundId', 'expiresAt', 'state', 'intentSha256', 'process'}
                    and value['token'] == token and value['actionId'] == intent['actionId']
                    and value['roundId'] == intent['roundId'] and value['expiresAt'] == intent['expiresAt']
                    and value['intentSha256'] == hashlib.sha256(canonical(intent)).hexdigest()
                    and value['state'] == 'claimed', 'capture.claim_identity_mismatch')
            validate_process(value['process'])
            try:
                closed = read('.closed')
            except FileNotFoundError:
                closed = None
            if closed is not None:
                require(set(closed) == {'state'} and closed['state'] in {'sealed', 'unknown'}, 'capture.terminal_invalid')
                value['state'] = closed['state']
            return value
        finally:
            self.fcntl.flock(self.fd, self.fcntl.LOCK_UN)


class PipeChannel:
    """Linux nonblocking stdin/stdout; deadlines bound stalled parent pipes."""
    def __init__(self):
        self.buffer = bytearray()
        os.set_blocking(0, False)
        os.set_blocking(1, False)

    def read(self, deadline, *, wait=False, limit=16384):
        while True:
            if b'\n' in self.buffer:
                line, _, rest = self.buffer.partition(b'\n')
                self.buffer = bytearray(rest)
                return decode_line(bytes(line) + b'\n', limit)
            require(len(self.buffer) <= limit and time.monotonic() < deadline, 'capture.input_deadline')
            try:
                data = os.read(0, min(4096, limit + 1))
                require(data != b'', 'capture.parent_eof')
                self.buffer.extend(data)
            except BlockingIOError:
                if not wait:
                    return None
                time.sleep(.01)

    def write(self, frame, deadline):
        data = canonical(frame) + b'\n'
        require(len(data) <= MAX_FRAME, 'capture.output_bound')
        while data:
            require(time.monotonic() < deadline, 'capture.output_deadline')
            try:
                data = data[os.write(1, data):]
            except BlockingIOError:
                time.sleep(.005)


def process_identity():
    fields = Path('/proc/self/stat').read_text().rsplit(')', 1)[1].split()
    return {'pid': os.getpid(), 'startTicks': int(fields[19]),
            'bootId': Path('/proc/sys/kernel/random/boot_id').read_text().strip()}


def validate_process(value):
    require(isinstance(value, dict) and set(value) == {'pid', 'startTicks', 'bootId'}
            and type(value['pid']) is int and value['pid'] > 0
            and type(value['startTicks']) is int and value['startTicks'] > 0
            and isinstance(value['bootId'], str) and 1 <= len(value['bootId']) <= 128,
            'capture.process_identity_invalid')


def local_identity():
    from datetime import datetime
    pod_uid = private_file(POD_UID_FILE, 128).decode().strip()
    with urlopen('http://127.0.0.1:9081/v1/upf-state', timeout=2) as response:
        raw = response.read(2 * 1024 * 1024 + 1)
    require(len(raw) <= 2 * 1024 * 1024, 'capture.identity_bound')
    value = json.loads(raw)
    inode = namespace_inode()
    require(value.get('available') is True and value.get('source') == 'gtp5g-netlink'
            and value.get('upf') == 'upf-embb' and value.get('errors') == []
            and value.get('netns') == f'net:[{inode}]', 'capture.local_identity_unavailable')
    observed = datetime.fromisoformat(value['observedAt'].replace('Z', '+00:00'))
    require(observed.tzinfo is not None, 'capture.identity_clock_invalid')
    return {'podUid': pod_uid, 'epoch': value['epoch'], 'netns': inode, 'observedAt': observed.timestamp()}


def run_worker(channel, store, keys, observer, *, clock=time.time, monotonic=time.monotonic,
               process=process_identity):
    """One arm only. Lost stdin/socket/frame/fence never returns sealed success."""
    arm = channel.read(monotonic() + 5, wait=True)
    require(isinstance(arm, dict) and set(arm) == {'type', 'envelope'} and arm['type'] == 'arm', 'capture.arm_required')
    intent = verify_intent(arm['envelope'], keys=keys, now=clock())
    require(intent['profileId'] == PROFILE_BIDIR, 'capture.fixed_profile_required')
    token = hashlib.sha256(canonical(arm['envelope'])).hexdigest()
    identity = process()
    validate_process(identity)
    name = store.claim(intent, token, identity, keys[arm['envelope']['keyId']], now=clock)
    require(clock() < intent['expiresAt'], 'capture.expired')  # Recheck after bounded claim I/O.
    deadline = monotonic() + min(60, intent['expiresAt'] - clock())
    sequence = 0
    windows = None
    checkpoint = False
    def emit(kind, **fields):
        nonlocal sequence
        sequence += 1
        channel.write({'schema': SCHEMA, 'type': kind, 'sequence': sequence,
            'actionId': intent['actionId'], 'token': token, 'policyEffectClaimed': False, **fields}, deadline)
    def ready(value):
        emit('ready', process=identity, **value)
    def accepted(value):
        nonlocal checkpoint
        require(not checkpoint, 'capture.multiple_transactions')
        emit('pfcp_accepted', transaction=value)
        checkpoint = True
    def seal():
        nonlocal windows
        require(monotonic() < deadline and clock() < intent['expiresAt'], 'capture.expired')
        value = channel.read(deadline, limit=4096)
        if value is None:
            return False
        require(isinstance(value, dict) and value.get('token') == token, 'capture.control_identity')
        if value.get('type') == 'cancel' and set(value) == {'type', 'token'}:
            raise CaptureBlocked('capture.cancelled')
        require(set(value) == {'type', 'token', 'windows'} and value['type'] == 'seal' and checkpoint, 'capture.seal_order')
        windows = value['windows']
        require(isinstance(windows, list) and len(windows) == 4, 'capture.window_count')
        identities = set()
        for row in windows:
            require(isinstance(row, dict) and set(row) == {'role', 'direction', 'startedAt', 'finishedAt'}, 'capture.window_schema')
            pair = (row['role'], row['direction'])
            require(pair in {('target', 'ul'), ('target', 'dl'), ('control', 'ul'), ('control', 'dl')}
                    and pair not in identities, 'capture.window_identity')
            identities.add(pair)
            start, end = row['startedAt'], row['finishedAt']
            require(all(type(v) in (int, float) and math.isfinite(v) for v in (start, end))
                    and intent['issuedAt'] <= start < end <= clock() and 10 <= end - start <= 11, 'capture.window_clock')
        require(min(w['finishedAt'] for w in windows) - max(w['startedAt'] for w in windows) >= 9, 'capture.window_overlap')
        return True
    try:
        registration = {'actionId': intent['actionId'], 'tokenSha256': hashlib.sha256(token.encode()).hexdigest(),
            'podUid': intent['upfPodUid'], 'epoch': intent['upfEpoch'], 'netns': intent['netns'],
            'receiverPodUid': intent['receiverPodUid'], 'expiresAt': intent['expiresAt'],
            'profileId': intent['profileId'],
            **{role: {k: intent[role][k] for k in ('ip', 'seid', 'ulTeid', 'dlTeid')} for role in ('target', 'control')}}
        observer.register(registration)
        result = observer.capture(intent['actionId'], token, duration=min(59, int(intent['expiresAt'] - clock())),
                                  per_packet=True, seal_requested=seal, on_ready=ready, on_pfcp=accepted)
        require(checkpoint and windows is not None, 'capture.missing_checkpoint_or_seal')
        require(all(result['startedAt'] <= w['startedAt'] < w['finishedAt'] <= result['finishedAt'] for w in windows), 'capture.window_outside_socket_interval')
        result.pop('bins', None)
        # capture() returned only after its finally closed all sockets.
        emit('sealed', observation=result, windows=windows, socketsClosed=True)
        store.terminal(name, 'sealed')
        return 0
    except Exception:
        store.terminal(name, 'unknown')
        try:
            emit('failed', code='capture.unverified', socketsClosed=True)
        except Exception:
            pass
        return 2


def main():
    if os.environ.get('CITYVERSE_ONPREM_CAPTURE_WORKER_ENABLED') != 'true' or sys.argv[1:] not in ([], ['--status']):
        return 2
    store = None
    try:
        key = private_file(KEY_FILE, 64)
        require(len(key) == 32, 'capture.key_invalid')
        store = ClaimStore()
        if sys.argv[1:] == ['--status']:
            return run_status(PipeChannel(), store, {'capture-v2': key})
        return run_worker(PipeChannel(), store, {'capture-v2': key}, FixedNetnsObserver(local_identity, enabled=True))
    except Exception:
        return 2  # Never print secret-bearing raw input/traceback/errors.
    finally:
        if store is not None:
            store.close()


def run_status(channel, store, keys, *, clock=time.time, monotonic=time.monotonic):
    """No sockets, claims, terminal writes or re-arm; parent proves absence."""
    deadline = monotonic() + 5
    request = channel.read(deadline, wait=True)
    require(isinstance(request, dict) and set(request) == {'type', 'envelope'}
            and request['type'] == 'status', 'capture.status_required')
    intent = verify_status_intent(request['envelope'], keys=keys, now=clock())
    require(intent['profileId'] == PROFILE_BIDIR, 'capture.fixed_profile_required')
    token = hashlib.sha256(canonical(request['envelope'])).hexdigest()
    value = store.status(intent, token, keys[request['envelope']['keyId']])
    channel.write({'schema': 'cityverse.capture-status/v1', 'actionId': intent['actionId'],
        'roundId': intent['roundId'], 'token': token, 'intentSha256': value['intentSha256'],
        'process': value['process'], 'state': value['state'], 'observedAt': clock(),
        'policyEffectClaimed': False}, deadline)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
