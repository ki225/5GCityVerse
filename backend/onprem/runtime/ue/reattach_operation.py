"""Run the fenced resident reattachment protocol."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from dataclasses import dataclass, field
from typing import Mapping, Protocol



class ReattachRefused(EvidenceConflict):
    """Raised before any mutation: owner conflict or expected_serving_gnb_id (CAS) mismatch."""


class ReattachNotConfigured(EvidenceIntegrityFault):
    """No commissioned reattach ports were installed for the module-level entry point."""


class ReattachTimeout(EvidenceUnavailable):
    """The operation deadline passed before the target attachment was confirmed."""


@dataclass(frozen=True)
class GnbAccess:
    """A deployed gNB the UE can register through."""
    gnb_id: str            # city facility id, e.g. gnb-2
    endpoint: str          # Kubernetes Service/workload the UE config resolves (GNB_HOST)
    ready: bool            # gNB Pod Running and Ready
    pod_uid: str | None = None
    evidence_ref: str = ''


@dataclass(frozen=True)
class UeAttachment:
    """Observed native state of one resident UE."""
    supi: str
    serving_gnb_id: str | None      # city gNB id reported by the RAN source that holds the UE
    pod_name: str | None            # None when no resident Pod exists
    registration_state: str         # registered / registering / deregistered / absent / unknown
    session_state: str = 'absent'   # absent / pending / active / unknown
    ue_ip: str | None = None
    evidence_ref: str = ''
    pod_uid: str | None = None
    service: tuple[str, int, str] | None = None

    @property
    def attached(self):
        return self.registration_state == 'registered' and self.serving_gnb_id is not None

    def on(self, gnb_id, *, with_session):
        return (self.attached and self.serving_gnb_id == gnb_id
                and (not with_session or (self.session_state == 'active' and bool(self.ue_ip))))


@dataclass(frozen=True)
class StepReceipt:
    step: str
    ok: bool
    at_seconds: float
    detail: Mapping = field(default_factory=dict)


class ReattachPorts(Protocol):
    """Native operations. All deadlines are time.monotonic() values."""

    def gnb(self, gnb_id: str) -> GnbAccess | None: ...

    def attachment(self, supi: str, *, deadline: float) -> UeAttachment: ...

    def deregister(self, attachment: UeAttachment, *, operation_id: str, deadline: float) -> Mapping: ...

    def register(self, supi: str, gnb: GnbAccess, *, operation_id: str, deadline: float) -> Mapping: ...

    def activate_session(self, supi: str, *, operation_id: str, deadline: float, service=None) -> Mapping: ...

from dataclasses import asdict
import hashlib
import json
import re
import threading
import time


_OWNERS = {}
_OWNERS_LOCK = threading.Lock()
_ID = re.compile(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}')


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), default=str).encode()).hexdigest()


def _claim(supi, owner_id, operation_id):
    with _OWNERS_LOCK:
        held = _OWNERS.get(supi)
        if held is not None:
            raise EvidenceUnavailable('UE ' + supi + ' is being moved by another operation')
        _OWNERS[supi] = (owner_id, operation_id)


def _release(supi, owner_id, operation_id):
    with _OWNERS_LOCK:
        if _OWNERS.get(supi) == (owner_id, operation_id):
            del _OWNERS[supi]


def run_reattach(ports, *, supi, target_gnb_id, owner_id, operation_id, expected_serving_gnb_id,
                 timeout_seconds, rollback_seconds=None, poll_seconds=1.0,
                 clock=time.monotonic, sleep=time.sleep):
    if (not isinstance(supi, str) or not re.fullmatch(r'imsi-[0-9]{15}', supi)
            or not isinstance(target_gnb_id, str) or not target_gnb_id
            or not isinstance(owner_id, str) or not _ID.fullmatch(owner_id)
            or not isinstance(operation_id, str) or not _ID.fullmatch(operation_id)
            or expected_serving_gnb_id is not None and (not isinstance(expected_serving_gnb_id, str)
                                                        or not expected_serving_gnb_id)
            or type(timeout_seconds) not in (int, float) or not 0 < timeout_seconds <= 3600):
        raise ValueError('Exact supi, target_gnb_id, owner_id, operation_id and 0<timeout_seconds<=3600 required')
    rollback_seconds = timeout_seconds if rollback_seconds is None else rollback_seconds
    _claim(supi, owner_id, operation_id)
    try:
        return _Run(ports, supi, target_gnb_id, owner_id, operation_id, expected_serving_gnb_id,
                    float(timeout_seconds), float(rollback_seconds), poll_seconds, clock, sleep).execute()
    finally:
        _release(supi, owner_id, operation_id)


class _Run:
    def __init__(self, ports, supi, target_gnb_id, owner_id, operation_id, expected, timeout, rollback,
                 poll, clock, sleep):
        self.ports, self.supi, self.target_gnb_id = ports, supi, target_gnb_id
        self.owner_id, self.operation_id, self.expected = owner_id, operation_id, expected
        self.timeout, self.rollback_budget, self.poll, self.clock, self.sleep = timeout, rollback, poll, clock, sleep
        self.started = clock()
        self.deadline = self.started + timeout
        self.steps = []
        self.before = None
        self.last = None

    def record(self, step, ok, **detail):
        self.steps.append(StepReceipt(step, ok, round(self.clock() - self.started, 3), detail))

    def observe(self, deadline):
        self.last = self.ports.attachment(self.supi, deadline=deadline)
        return self.last

    def wait_for(self, gnb_id, *, with_session, deadline, label):
        while True:
            if self.clock() >= deadline:
                raise ReattachTimeout('Timed out waiting for ' + label)
            current = self.observe(deadline)
            if current.on(gnb_id, with_session=with_session):
                self.record(label, True, servingGnbId=current.serving_gnb_id, sessionState=current.session_state,
                            ueIp=current.ue_ip, evidenceRef=current.evidence_ref)
                return current
            if current.pod_name is not None and current.registration_state == 'deregistered':
                raise RuntimeError('native registration through ' + gnb_id + ' was rejected')
            if current.registration_state == 'registered' and current.serving_gnb_id not in (None, gnb_id):
                raise RuntimeError('UE registered through ' + str(current.serving_gnb_id) + ', expected ' + gnb_id)
            self.sleep(max(0.0, min(self.poll, deadline - self.clock())))

    def move(self, gnb, *, with_session, deadline, phase, operation_id):
        current = self.observe(deadline)
        if phase == 'target' and (current.pod_uid, current.serving_gnb_id) != (
                self.before.pod_uid, self.before.serving_gnb_id):
            raise EvidenceUnavailable('Serving UE incarnation changed before deregistration')
        if current.pod_name is not None:
            receipt = self.ports.deregister(current, operation_id=operation_id, deadline=deadline)
            self.record(phase + ':deregister', True, fromGnbId=current.serving_gnb_id, podName=current.pod_name,
                        receipt=dict(receipt))
        if self.clock() >= deadline:
            raise ReattachTimeout('Deadline passed after deregistration')
        receipt = self.ports.register(self.supi, gnb, operation_id=operation_id, deadline=deadline)
        self.record(phase + ':register', True, viaGnbId=gnb.gnb_id, endpoint=gnb.endpoint, receipt=dict(receipt))
        self.wait_for(gnb.gnb_id, with_session=False, deadline=deadline, label=phase + ':registered')
        if with_session:
            options = {'service': self.before.service} if self.before.service is not None else {}
            receipt = self.ports.activate_session(self.supi, operation_id=operation_id, deadline=deadline, **options)
            self.record(phase + ':activate-session', True, receipt=dict(receipt))
            return self.wait_for(gnb.gnb_id, with_session=True, deadline=deadline, label=phase + ':session-active')
        return self.last

    def execute(self):
        before = self.before = self.observe(self.deadline)
        self.record('observe-before', True, servingGnbId=before.serving_gnb_id,
                    registrationState=before.registration_state, sessionState=before.session_state,
                    evidenceRef=before.evidence_ref)
        if self.expected is not None and before.serving_gnb_id != self.expected:
            raise ReattachRefused('Serving gNB is %s, expected %s' % (before.serving_gnb_id, self.expected))
        target = self.ports.gnb(self.target_gnb_id)
        if target is None:
            return self.finish('failed', 'target_gnb_unknown', before)
        self.record('target-gnb', target.ready, gnbId=target.gnb_id, endpoint=target.endpoint,
                    podUid=target.pod_uid, evidenceRef=target.evidence_ref)
        if not target.ready:
            return self.finish('failed', 'target_gnb_not_ready', before)
        if before.on(target.gnb_id, with_session=True):
            return self.finish('attached', 'already_attached', before)
        if not before.attached:
            return self.finish('failed', 'ue_not_attached', before)
        origin = self.ports.gnb(before.serving_gnb_id)
        try:
            after = self.move(target, with_session=True, deadline=self.deadline, phase='target',
                              operation_id=self.operation_id)
            return self.finish('attached', None, after)
        except ReattachRefused:
            raise
        except ReattachTimeout as exc:
            reason = 'timeout: ' + str(exc)
        except Exception as exc:  # native/port failure after the first mutation
            reason = 'reattach_failed: ' + type(exc).__name__ + ': ' + str(exc)
        self.record('target-failed', False, reason=reason)
        return self.roll_back(origin, reason)

    def roll_back(self, origin, reason):
        if origin is None or not origin.ready:
            self.record('rollback', False, reason='original gNB not available')
            return self.finish('pending', reason, self.last, rollback=dict(state='not-attempted'))
        deadline = max(self.deadline, self.clock()) + self.rollback_budget
        with_session = self.before.session_state == 'active'
        try:
            current = self.observe(deadline)
            if current.pod_uid and current.pod_uid == self.before.pod_uid and current.on(
                    origin.gnb_id, with_session=with_session):
                return self.finish('failed', reason, current, rollback=dict(state='unchanged', gnbId=origin.gnb_id))
            restored = self.move(origin, with_session=with_session, deadline=deadline, phase='rollback',
                                 operation_id=self.operation_id + ':rollback')
            return self.finish('failed', reason, restored, rollback=dict(state='restored', gnbId=origin.gnb_id))
        except Exception as exc:
            self.record('rollback', False, reason=type(exc).__name__ + ': ' + str(exc))
            return self.finish('pending', reason, self.last,
                               rollback=dict(state='unconfirmed', gnbId=origin.gnb_id, reason=str(exc)))

    def finish(self, state, reason, attachment, rollback=None):
        steps = tuple(asdict(s) for s in self.steps)
        result = dict(supi=self.supi, serving_gnb_id=(attachment.serving_gnb_id if attachment else None) or '',
                      state=state, operation_id=self.operation_id, owner_id=self.owner_id,
                      previous_gnb_id=self.before.serving_gnb_id if self.before else None,
                      target_gnb_id=self.target_gnb_id, reason=reason,
                      elapsed_seconds=round(self.clock() - self.started, 3),
                      ue_ip=attachment.ue_ip if attachment else None,
                      session_state=attachment.session_state if attachment else 'unknown',
                      rollback=rollback, steps=steps)
        result['evidence_ref'] = 'sha256:' + _digest(result)
        return result

_INSTALLED = {}
_LOCK = threading.Lock()


def install_reattach_ports(ports, **options):
    """Install commissioned ports (e.g. kubeadm.KubeadmReattachPorts) for the module-level entry point."""
    with _LOCK:
        _INSTALLED.clear()
        if ports is not None:
            _INSTALLED.update(ports=ports, options=dict(options))


def make_reattach_port(ports, **options):
    """Return reattach_ue_via_gnb bound to these ports (options: rollback_seconds, poll_seconds, clock, sleep)."""
    def reattach_ue_via_gnb(*, supi, target_gnb_id, owner_id, operation_id, expected_serving_gnb_id,
                            timeout_seconds, handoff=None, guard=None, before_activate=None):
        if handoff is not None:
            from backend.onprem.runtime.ue.reattach_managed import rebuild
            return rebuild(ports, handoff=handoff, guard=guard, before_activate=before_activate,
                           supi=supi, target_gnb_id=target_gnb_id, owner_id=owner_id, operation_id=operation_id,
                           expected_serving_gnb_id=expected_serving_gnb_id, timeout_seconds=timeout_seconds)
        return run_reattach(ports, supi=supi, target_gnb_id=target_gnb_id, owner_id=owner_id,
                            operation_id=operation_id, expected_serving_gnb_id=expected_serving_gnb_id,
                            timeout_seconds=timeout_seconds, **options)
    reattach_ue_via_gnb.replaces_workload_pod = getattr(ports, 'replaces_workload_pod', False)
    return reattach_ue_via_gnb


def reattach_ue_via_gnb(*, supi, target_gnb_id, owner_id, operation_id, expected_serving_gnb_id,
                        timeout_seconds, handoff=None, guard=None, before_activate=None):
    with _LOCK:
        installed = dict(_INSTALLED)
    if not installed:
        raise ReattachNotConfigured('No commissioned UE reattach ports installed')
    return make_reattach_port(installed['ports'], **installed['options'])(
        supi=supi, target_gnb_id=target_gnb_id, owner_id=owner_id, operation_id=operation_id,
        expected_serving_gnb_id=expected_serving_gnb_id, timeout_seconds=timeout_seconds,
        handoff=handoff, guard=guard, before_activate=before_activate)


__all__ = ['GnbAccess', 'ReattachNotConfigured', 'ReattachPorts', 'ReattachRefused', 'ReattachTimeout',
           'UeAttachment', 'install_reattach_ports', 'make_reattach_port', 'reattach_ue_via_gnb']
