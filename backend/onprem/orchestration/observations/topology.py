from __future__ import annotations
from backend.onprem.core.time_codec import COMMISSION_MAX_AGE_SECONDS
from backend.onprem.runtime.sources.kubernetes import NativeTopologySource as PodTopologyCollector
from backend.onprem.domain.evidence.topology import timestamp, unknown_nodes

import asyncio


from copy import deepcopy


import logging



import threading
from contextlib import contextmanager
import math

import time
import json


logger = logging.getLogger(__name__)


def _background_city_capture_ready(context):
    """Cheap durable scheduling cue only, never readiness or write authority."""
    commission = getattr(context, 'bootstrap_commission', None)
    if commission is None:
        return True
    try:
        authority = context.round_ledger.authority.read()
        state = authority.get('state')
        if state in {'recovery_required', 'shutting_down', 'preparing_scenario',
                     'releasing_current', 'starting_traffic'}:
            # Startup/teardown owns fresh foreground cuts. Starting a long
            # historical census in their gaps can occupy the admission fence.
            return False
        # A formally active scenario may intentionally use the admitted subset
        # of residents. Scheduling must not add a new 100-UE execution gate.
        if (state in {'baseline_measuring', 'planning', 'applying', 'measuring',
                      'optimizing', 'settling', 'steady'}
                and all(type(authority.get(k)) is str and bool(authority[k])
                        for k in ('roundId', 'requestId', 'principalId'))
                and type(authority.get('cityScope')) is dict and authority['cityScope']):
            return True
        bootstrap = getattr(context, 'city_bootstrap', None)
        repository = getattr(bootstrap, 'repository', None)
        if repository is None:
            return False
        record = repository.bootstrap_record()
        summary = record.get('lastObservation')
        return (record.get('phase') in {'bound', 'full'}
            and record.get('binding') == json.loads(json.dumps(commission.binding))
            and record.get('currentBasis') is None
            and not record.get('schedule', {}).get('activeTarget')
            and type(summary) is dict and summary.get('state') == 'ready'
            and summary.get('bootstrapPhase') == 'full'
            and summary.get('protocolEvidenceComplete') is True
            and summary.get('commissionDigest') == commission.digest
            and summary.get('configDigest') == commission.city.config_digest
            and summary.get('configRevision') == commission.city.config_revision
            and type(summary.get('expectedUes')) is int and summary['expectedUes'] == commission.count
            and type(summary.get('registeredUes')) is int and summary['registeredUes'] == commission.count)
    except Exception as error:
        logger.warning('Background city scheduling cue unavailable errorType=%s', type(error).__name__)
        return False

class TopologyMonitor:
    interval_seconds = 15
    max_age_seconds = COMMISSION_MAX_AGE_SECONDS

    def __init__(self, collector, history, scope_reader, *, clock=time.time, monotonic=time.monotonic,
                 city_capture=None, foreground_busy=None, city_capture_ready=None):
        self.collector, self.history, self.scope_reader = collector, history, scope_reader
        self.clock, self.monotonic = clock, monotonic
        self._lock = threading.Lock()
        # Read scheduling only: no authority, evidence or database ownership.
        self._read_condition = threading.Condition(self._lock)
        self._background_active = self._foreground_active = False
        self._foreground_waiters = 0
        self._read_owner = threading.local()
        self.foreground_busy=foreground_busy
        self._latest = None
        self._next_poll = float('-inf')
        self.city_capture = city_capture
        self.city_capture_ready = city_capture_ready
        self.city_capture_status = 'not_configured' if city_capture is None else 'not_captured'
        self.city_snapshot_revision = None

    @classmethod
    def from_context(cls, context):
        from backend.onprem.orchestration.census.city_observation import configured_city_observation
        return cls(PodTopologyCollector.from_context(context),
            TopologyHistory(context.settings.round_state_file.with_name('topology-health.sqlite3')),
            context.round_ledger.queries.ownership_control,
            city_capture=configured_city_observation(context),foreground_busy=lambda:
                getattr(context,'city_bootstrap',None) is not None and context.city_bootstrap.lock.locked(),
            city_capture_ready=lambda: _background_city_capture_ready(context))

    @contextmanager
    def foreground_scope(self, *, deadline, cancelled=None):
        """Drain an existing background read before a foreground phase starts.

        The actual worker owns the slot until its finally block, including when
        its asyncio waiter is cancelled. No I/O runs while holding the mutex.
        """
        if type(deadline) not in (int,float) or not math.isfinite(deadline):
            raise ValueError('Finite observation operation deadline required')
        def remaining():
            value=deadline-self.monotonic()
            if value<=0 or cancelled is not None and cancelled():
                raise TimeoutError('Observation operation deadline or cancellation reached')
            return value
        if getattr(self._read_owner,'role',None) is not None:
            remaining()
            yield
            remaining()
            return
        with self._read_condition:
            self._foreground_waiters+=1
            try:
                while self._background_active or self._foreground_active:
                    self._read_condition.wait(timeout=min(remaining(),.05))
                remaining()
                self._foreground_active=True
                self._read_owner.role='foreground'
            finally:
                self._foreground_waiters-=1
                self._read_condition.notify_all()
        try:
            remaining()
            yield
            remaining()
        finally:
            self._read_owner.role=None
            with self._read_condition:
                self._foreground_active=False
                self._read_condition.notify_all()

    def poll_due(self):
        """One background read; foreground waiters take precedence atomically."""
        with self._read_condition:
            if (self._foreground_active or self._foreground_waiters
                    or self.foreground_busy is not None and self.foreground_busy()):
                if self.city_capture is not None:
                    self.city_capture_status='waiting'
                return False
            if self._background_active:
                return False
            now = self.monotonic()
            if now < self._next_poll:
                return False
            self._next_poll = now + self.interval_seconds
            self._background_active=True
            self._read_owner.role='background'
        try:
            return self._poll_once()
        finally:
            self._read_owner.role=None
            with self._read_condition:
                self._background_active=False
                self._read_condition.notify_all()

    def _poll_once(self):
        # Native/SQLite work remains outside the scheduling mutex and outside
        # the four-worker leaf-I/O pool; existing source fences are unchanged.
        before = self.scope_reader()
        checked_at = self.clock()
        status = 'available'
        try:
            if self.collector is None:
                raise ValueError('Topology collector not configured')
            # Source time is taken before the API read, never after persistence.
            nodes = self.collector.collect(observed_at=checked_at)
        except Exception as error:
            logger.warning('Topology read unavailable errorType=%s', type(error).__name__)
            status, nodes = 'unavailable', unknown_nodes('source_unavailable')
        after = self.scope_reader()
        owner = before if all(before.get(k) == after.get(k) for k in ('roundId','generation')) else {}
        sample = dict(schemaVersion='cityverse.topology-health/v1', status=status,
            roundId=owner.get('roundId'), generation=owner.get('generation'),
            observedAt=timestamp(checked_at), capturedAt=checked_at, nodeStates=nodes,
            intervalSeconds=15, maxAgeSeconds=COMMISSION_MAX_AGE_SECONDS, source='kubernetes-pod-readiness')
        self.history.append(sample, checked_at)
        self._latest = sample
        if self.city_capture is not None:
            try:
                if self.city_capture_ready is not None and self.city_capture_ready() is not True:
                    self.city_capture_status = 'waiting'
                    return True
                from backend.onprem.domain.city.observations import CitySnapshot, snapshot_issues
                from datetime import datetime, timezone
                captured = self.city_capture()
                if type(captured) is not CitySnapshot:
                    raise ValueError('Typed commissioned city capture required')
                self.history.publish_city_snapshot(captured)
                self.city_snapshot_revision = captured.snapshot_revision
                self.city_capture_status = ('partial' if snapshot_issues(captured,
                    datetime.fromtimestamp(self.clock(), timezone.utc)) else 'available')
            except Exception as error:
                self.city_capture_status = 'unavailable'
                logger.warning('City capture unavailable errorType=%s', type(error).__name__)
        return True

    def snapshot(self, *, at=None, round_id=None, generation=None):
        historical = at is not None
        sample = self.history.at(at, round_id, generation) if historical else self._latest
        if sample is None:
            return dict(schemaVersion='cityverse.topology-health/v1', status='not_captured',
                mode='historical' if historical else 'current', observedAt=None, nodeStates=unknown_nodes('no_saved_evidence'),
                intervalSeconds=15, maxAgeSeconds=COMMISSION_MAX_AGE_SECONDS, ageSeconds=None, fresh=False,
                roundId=round_id, generation=generation, source='kubernetes-pod-readiness')
        result = deepcopy(sample)
        age = (at if historical else self.clock()) - result.pop('capturedAt')
        fresh = 0 <= age < self.max_age_seconds and result['status'] == 'available'
        if not fresh:
            for node in result['nodeStates']:
                node.update(status='unknown', reason='source_unavailable' if result['status'] != 'available' else 'node_evidence_stale')
        result.update(mode='historical' if historical else 'current', fresh=fresh, ageSeconds=max(0,age))
        return result

    async def run(self, stop):
        while not stop.is_set():
            started = self.monotonic()
            try:
                await asyncio.to_thread(self.poll_due)
            except Exception as error:
                logger.warning('Topology observer unavailable errorType=%s', type(error).__name__)
            delay = max(0.1, self.interval_seconds - (self.monotonic()-started))
            try:
                await asyncio.wait_for(stop.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass

from backend.onprem.storage.city.topology import TopologyHistory
