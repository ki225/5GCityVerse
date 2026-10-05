"""Default-OFF capture lifecycle only; NOT a RoundPolicyBridge implementation.

Trusted startup supplies cluster coordinates, HMAC keys and registered journal.
No HTTP caller can supply commands, container names or remote paths. A sealed
worker frame is retained evidence, NOT installation, selected-PDR or QoS proof.
The bridge must separately implement a final global ownership guard before N5.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime
import hashlib
import hmac
import json
import math
from pathlib import Path
import queue
import re
import subprocess
import threading
import time

from backend.onprem.evidence.capture_contract import canonical, verify_intent, verify_status_intent, PROFILE_BIDIR
from backend.onprem.policy.policy import PolicyBlocked

MAX_FRAME = 8 * 1024 * 1024
CONTAINER = 'policy-capture'
WORKER = ('python', '-m', 'backend.onprem.evidence.capture_worker')
NATIVE_READ = "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:9081/v1/upf-state',timeout=3).read(8388609).decode())"
PROCESS_READ = r"""import json,pathlib,sys
p=pathlib.Path('/proc')/sys.argv[1]
boot=pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip()
try:
 s=(p/'stat').read_text(); ticks=int(s[s.rfind(')')+2:].split()[19])
 cmd=(p/'cmdline').read_bytes().split(b'\x00')
 match=len(cmd)==4 and cmd[0].split(b'/')[-1] in (b'python',b'python3',b'python3.11') and cmd[1:3]==[b'-m',b'backend.onprem.evidence.capture_worker']
 print(json.dumps({'present':True,'startTicks':ticks,'bootId':boot,'workerMatch':match}))
except FileNotFoundError:
 print(json.dumps({'present':False,'bootId':boot}))
"""


def require(condition, code):
    if not condition:
        raise PolicyBlocked(code)


class ExecChannel:
    """Bounded canonical NDJSON; transport loss never means remote absence."""
    def __init__(self, argv):
        self.process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.DEVNULL)
        self.frames = queue.Queue(maxsize=4)
        self.reader_done, self.protocol_error = threading.Event(), threading.Event()
        self.write_lock = threading.Lock()
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        try:
            while True:
                raw = self.process.stdout.readline(MAX_FRAME + 1)
                if not raw:
                    return
                if len(raw) > MAX_FRAME or not raw.endswith(b'\n'):
                    raise ValueError()
                value = json.loads(raw)
                if canonical(value) + b'\n' != raw:
                    raise ValueError()
                self.frames.put_nowait(value)
        except Exception:
            self.protocol_error.set()
        finally:
            self.reader_done.set()

    def send(self, value, *, timeout=5):
        raw = canonical(value) + b'\n'
        require(len(raw) <= 16384 and 0 < timeout <= 5, 'capture.control_bound')
        require(not self.protocol_error.is_set() and self.write_lock.acquire(blocking=False), 'capture.write_inflight')
        finished = threading.Event()
        def write_once():
            try:
                self.process.stdin.write(raw)
                self.process.stdin.flush()
            except Exception:
                self.protocol_error.set()
            finally:
                self.write_lock.release()
                finished.set()
        threading.Thread(target=write_once, daemon=True).start()
        if not finished.wait(timeout):
            self.protocol_error.set()
            raise PolicyBlocked('capture.write_timeout')
        require(not self.protocol_error.is_set(), 'capture.write_failed')

    def receive(self, timeout):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            require(not self.protocol_error.is_set(), 'capture.transport_invalid')
            try:
                value = self.frames.get(timeout=min(.05, max(.001, deadline-time.monotonic())))
                require(isinstance(value, dict), 'capture.transport_invalid')
                return value
            except queue.Empty:
                require(not self.reader_done.is_set(), 'capture.transport_eof')
        raise PolicyBlocked('capture.read_timeout')

    def exited(self):
        return self.process.poll() is not None

    def clean_eof(self):
        self.reader.join(timeout=.2)
        return (self.reader_done.is_set() and not self.protocol_error.is_set()
                and self.frames.empty() and self.process.poll() == 0)


class FixedKubernetesCapture:
    """Concrete fixed exec transport; coordinates are trusted startup config."""
    def __init__(self, *, kubectl, kubeconfig, context, pod, image, clock=time.time):
        require(Path(kubectl).is_absolute() and Path(kubeconfig).is_absolute(), 'capture.local_config')
        require(bool(re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}', context)), 'capture.context')
        require(bool(re.fullmatch(r'[a-z0-9][a-z0-9-]{0,252}', pod)), 'capture.pod')
        require(bool(re.fullmatch(r'[^\s]+@sha256:[0-9a-f]{64}', image)), 'capture.image_pin')
        self.base = [str(kubectl), '--kubeconfig', str(kubeconfig), '--context', context,
                     '--namespace', 'free5gc-onprem']
        self.pod, self.image, self.clock = pod, image, clock

    def _json(self, args):
        result = subprocess.run(self.base + list(args), capture_output=True, timeout=5, check=True)
        require(len(result.stdout) <= MAX_FRAME, 'capture.read_bound')
        return json.loads(result.stdout)

    def _exec(self, args):
        return ['exec', self.pod, '-c', CONTAINER, '--', *args]

    def pod_identity(self):
        pod = self._json(['get', 'pod', self.pod, '-o', 'json'])
        statuses = [v for v in pod.get('status', {}).get('containerStatuses', []) if v.get('name') == CONTAINER]
        specs = [v for v in pod.get('spec', {}).get('containers', []) if v.get('name') == CONTAINER]
        require(len(statuses) == len(specs) == 1, 'capture.container_missing')
        status = statuses[0]
        require(specs[0].get('image') == self.image and 'running' in status.get('state', {})
                and type(status.get('restartCount')) is int and status['restartCount'] == 0
                and status.get('imageID', '').endswith('@sha256:' + self.image.rsplit(':', 1)[1])
                and not pod['metadata'].get('deletionTimestamp'), 'capture.container_identity')
        return {'podUid': pod['metadata']['uid'], 'containerID': status['containerID'],
                'image': self.image, 'observedAt': self.clock()}

    def native(self):
        return self._json(self._exec(['python', '-c', NATIVE_READ]))

    def launch(self):
        return ExecChannel(self.base + ['exec', '-i', self.pod, '-c', CONTAINER, '--', *WORKER])

    def process(self, identity):
        require(type(identity.get('pid')) is int and identity['pid'] > 0, 'capture.process_pid')
        result = self._json(self._exec(['python', '-c', PROCESS_READ, str(identity['pid'])]))
        result['observedAt'] = self.clock()
        return result

    def status(self, envelope):
        result = subprocess.run(self.base + ['exec', '-i', self.pod, '-c', CONTAINER, '--', *WORKER, '--status'],
            input=canonical({'type': 'status', 'envelope': envelope}) + b'\n',
            capture_output=True, timeout=5, check=True)
        require(len(result.stdout) <= 16384, 'capture.status_bound')
        value = json.loads(result.stdout)
        require(canonical(value) + b'\n' == result.stdout, 'capture.status_noncanonical')
        return value


class CaptureResources:
    def __init__(self, *, journal, inventory, transport, keys, enabled=False, clock=time.time):
        self.journal, self.inventory, self.transport = journal, inventory, transport
        self.keys, self.enabled, self.clock = dict(keys), enabled is True, clock
        self.channels, self.pods = {}, {}

    @staticmethod
    def baseline(*args, **kwargs):
        raise PolicyBlocked('capture.baseline_provider_unavailable')

    @staticmethod
    def effect_windows(*args, **kwargs):
        raise PolicyBlocked('capture.effect_provider_unavailable')

    def _fence(self, intent, *, baseline=False):
        before = self.transport.pod_identity()
        native = self.transport.native()
        after = self.transport.pod_identity()
        require({k: before[k] for k in ('podUid', 'containerID', 'image')} ==
                {k: after[k] for k in ('podUid', 'containerID', 'image')}
                and before['podUid'] == intent['upfPodUid'], 'capture.pod_changed')
        now = self.clock()
        require(native.get('schemaVersion') == 'cityverse.upf/v1' and native.get('source') == 'gtp5g-netlink'
                and native.get('upf') == 'upf-embb' and native.get('errors') == []
                and native.get('available') is True and native.get('epoch') == intent['upfEpoch']
                and native.get('netns') == f"net:[{intent['netns']}]", 'capture.native_identity')
        stamp = native.get('observedAt')
        require(isinstance(stamp, str) and bool(re.fullmatch(
                r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|\+00:00)', stamp)),
                'capture.native_timestamp')
        # Preserve the exporter fact's time. Never stamp receipt time onto it.
        stamp = datetime.fromisoformat(stamp.replace('Z', '+00:00')).timestamp()
        require(0 <= now - stamp <= 15, 'capture.native_stale')
        if baseline:
            require(native.get('residuals') == [], 'capture.native_baseline_residuals')
            for role in ('target', 'control'):
                owner = intent[role]
                matches = [s for s in native.get('sessions', []) if s.get('pfcpSeid') == owner['seid']]
                require(len(matches) == 1 and all(matches[0].get(k) == owner[v] for k, v in
                        (('ip', 'ip'), ('uplinkTeid', 'ulTeid'), ('downlinkTeid', 'dlTeid'))),
                        'capture.native_session_changed')
        return after

    def _unknown(self, capture_id):
        self.journal.mark_capture_unknown(self.inventory, capture_id, now=self.clock())

    def prepare(self, envelope):
        require(self.enabled, 'capture.disabled')
        intent = verify_intent(deepcopy(envelope), keys=self.keys, now=self.clock())
        require(intent['profileId'] == PROFILE_BIDIR, 'capture.profile_unavailable')
        pod = self._fence(intent, baseline=True)
        token = hashlib.sha256(canonical(envelope)).hexdigest()
        record, _ = self.journal.reserve_capture(self.inventory, intent['actionId'], intent, token,
                                               self.transport.image, now=self.clock())
        self.journal.bind_capture_execution(self.inventory, record['id'], pod, now=self.clock())
        record, launch = self.journal.claim_capture(self.inventory, record['id'], now=self.clock())
        require(launch, 'capture.claim_not_launchable')
        capture_id = record['id']
        try:
            require(self._fence(intent, baseline=True)['containerID'] == pod['containerID'], 'capture.container_changed')
            require(self.clock() < intent['expiresAt'], 'capture.intent_expired')
            self.pods[capture_id] = pod
            channel = self.transport.launch()
            self.channels[capture_id] = channel
            channel.send({'type': 'arm', 'envelope': envelope}, timeout=min(5, intent['expiresAt']-self.clock()))
            return self.checkpoint(capture_id, expected='ready')
        except Exception:
            self._unknown(capture_id)
            raise PolicyBlocked('capture.prepare_unknown') from None

    def checkpoint(self, capture_id, *, expected='pfcp_accepted'):
        require(self.enabled, 'capture.disabled')
        record = self.journal.get(capture_id)
        try:
            require(expected in ('ready', 'pfcp_accepted', 'sealed'), 'capture.checkpoint_type')
            remaining = record['intent']['expiresAt'] - self.clock()
            require(remaining > 0, 'capture.intent_expired')
            frame = self.channels[capture_id].receive(min(5, remaining))
            # Preserve authentic failure frames before surfacing a bounded error.
            updated = self.journal.checkpoint_capture(self.inventory, capture_id, frame, now=self.clock())
            require(frame['type'] == expected, 'capture.unexpected_checkpoint')
            if expected == 'sealed':
                observation = frame.get('observation', {})
                require(frame.get('socketsClosed') is True and observation.get('source') == 'native-af-packet'
                        and all(observation.get(k) == record['intent'][v] for k, v in
                                (('actionId', 'actionId'), ('upfPodUid', 'upfPodUid'),
                                 ('upfEpoch', 'upfEpoch'), ('netns', 'netns'),
                                 ('expectedReceiverPodUid', 'receiverPodUid'))), 'capture.sealed_identity')
                drops = observation.get('kernelDrops', {})
                require(set(drops) == {'n3', 'n4', 'n6'} and all(type(v) is int and v == 0 for v in drops.values()),
                        'capture.sealed_drops')
            pod = self._fence(record['intent'])
            require(pod['containerID'] == self.pods[capture_id]['containerID'], 'capture.container_changed')
            if expected == 'ready':
                actual = self.transport.process(updated['process'])
                require(actual.get('present') is True and actual.get('workerMatch') is True and all(actual.get(k) == updated['process'][k]
                        for k in ('startTicks', 'bootId')), 'capture.process_changed')
            return updated
        except Exception:
            self._unknown(capture_id)
            raise PolicyBlocked('capture.checkpoint_unknown') from None

    def seal(self, capture_id, windows):
        require(self.enabled, 'capture.disabled')
        record = self.journal.get(capture_id)
        try:
            require(record['state'] == 'capture_pfcp_accepted', 'capture.seal_order')
            require(isinstance(windows, list) and len(windows) == 4, 'capture.window_count')
            identities = set()
            for window in windows:
                require(isinstance(window, dict) and set(window) == {'role', 'direction', 'startedAt', 'finishedAt'},
                        'capture.window_schema')
                identity = (window['role'], window['direction'])
                require(identity in {('target', 'ul'), ('target', 'dl'), ('control', 'ul'), ('control', 'dl')}
                        and identity not in identities, 'capture.window_identity')
                identities.add(identity)
                start, end = window['startedAt'], window['finishedAt']
                require(all(type(v) in (int, float) and math.isfinite(v) for v in (start, end))
                        and record['intent']['issuedAt'] <= start < end <= self.clock()
                        and 10 <= end - start <= 11, 'capture.window_clock')
            require(min(w['finishedAt'] for w in windows) - max(w['startedAt'] for w in windows) >= 9,
                    'capture.window_overlap')
            self.channels[capture_id].send({'type': 'seal', 'token': record['envelopeDigest'], 'windows': windows},
                                           timeout=min(5, record['intent']['expiresAt']-self.clock()))
            updated = self.checkpoint(capture_id, expected='sealed')
            require(updated['checkpoints'][-1]['frame'].get('windows') == windows, 'capture.sealed_windows_changed')
            return updated
        except Exception:
            self._unknown(capture_id)
            raise PolicyBlocked('capture.seal_unknown') from None

    def reconcile_closed(self, capture_id):
        require(self.enabled, 'capture.disabled')
        self.journal.get(capture_id)  # Unknown IDs cannot cause a write.
        try:
            return self._reconcile_closed(capture_id)
        except Exception:
            self._unknown(capture_id)
            raise PolicyBlocked('capture.closure_unknown') from None

    def _reconcile_closed(self, capture_id):
        """Read-only status can recover identity, never re-exec/rearm a capture.

        Failed protocol evidence stays invalid after physical resource release.
        The separate parent N5 action is NEVER changed by this method.
        """
        require(self.enabled, 'capture.disabled')
        record = self.journal.get(capture_id)
        if record['state'] == 'released':
            return record
        expected = record.get('executionFence')
        require(expected, 'capture.execution_fence_missing')
        channel = self.channels.get(capture_id)
        valid = (record['state'] == 'capture_sealed' and channel is not None
                 and channel.exited() and channel.clean_eof())
        reason = ('clean_complete_capture' if valid else
                  'capture_restart_unknown' if channel is None else 'capture_protocol_unknown')
        if not valid:
            self._unknown(capture_id)
        # Reconstruct ONLY the original signed bytes; key rotation/missing key
        # cannot produce a new action, extend expiry or trigger worker ARM.
        envelope = None
        for key_id, key in self.keys.items():
            body = {'keyId': key_id, 'intent': record['intent']}
            candidate = {**body, 'signature': hmac.new(key, canonical(body), hashlib.sha256).hexdigest()}
            if hashlib.sha256(canonical(candidate)).hexdigest() == record['envelopeDigest']:
                verify_status_intent(candidate, keys=self.keys, now=self.clock())
                envelope = candidate
                break
        require(envelope is not None, 'capture.original_signature_unavailable')
        pod = self._fence(record['intent'])
        require(all(pod[k] == expected[k] for k in ('podUid', 'containerID', 'image')), 'capture.container_changed')
        status = self.transport.status(envelope)
        after_status = self._fence(record['intent'])
        require(all(after_status[k] == expected[k] for k in ('podUid', 'containerID', 'image')), 'capture.container_changed')
        record = self.journal.attest_capture_process(self.inventory, capture_id, status, after_status, now=self.clock())
        actual = self.transport.process(record['process'])
        require(actual.get('present') is False and actual.get('bootId') == record['process']['bootId'],
                'capture.process_not_absent')
        require(channel is None or channel.exited(), 'capture.exec_still_active')
        after = self._fence(record['intent'])
        require(all(after[k] == expected[k] for k in ('podUid', 'containerID', 'image')), 'capture.container_changed')
        proof = {'actionId': record['policyActionId'], 'token': record['envelopeDigest'],
                 'upfPodUid': record['intent']['upfPodUid'], 'epoch': record['intent']['upfEpoch'],
                 'process': record['process'], 'processAbsent': True, 'socketsClosed': True,
                 'observedAt': actual['observedAt'], 'executionFence': expected,
                 'evidenceValidity': valid, 'evidenceReason': reason}
        return self.journal.close_capture(self.inventory, capture_id, proof, now=self.clock())

    def cancel(self, capture_id):
        """Request bounded worker shutdown once; ACK never releases ownership."""
        require(self.enabled, 'capture.disabled')
        record = self.journal.get(capture_id)
        require(record['state'] in ('capture_ready', 'capture_pfcp_accepted'), 'capture.cancel_not_sendable')
        # Record uncertainty BEFORE remote control; repeats cannot resend.
        self._unknown(capture_id)
        try:
            self.channels[capture_id].send({'type': 'cancel', 'token': record['envelopeDigest']},
                                           timeout=min(5, record['intent']['expiresAt']-self.clock()))
        except Exception:
            raise PolicyBlocked('capture.cancel_unknown') from None
        return self.journal.get(capture_id)
