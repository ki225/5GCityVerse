from __future__ import annotations
from backend.onprem.core.time_codec import COMMISSION_MAX_AGE_SECONDS
from backend.onprem.domain.evidence.topology import project_topology, timestamp, unknown_nodes

import asyncio


from copy import deepcopy


import logging


import time


logger = logging.getLogger(__name__)


class TopologyMonitor:
    interval_seconds = 15
    max_age_seconds = COMMISSION_MAX_AGE_SECONDS

    def __init__(self, collector, history, scope_reader, *, clock=time.time, monotonic=time.monotonic):
        self.collector, self.history, self.scope_reader = collector, history, scope_reader
        self.clock, self.monotonic = clock, monotonic
        self._latest = None
        self._next_poll = float('-inf')

    @classmethod
    def from_context(cls, context):
        from backend.onprem.storage.scenario.direct_rounds import DirectRounds
        store = DirectRounds(context.scenario_schedule)
        cache = context.kube_cache
        collector = (lambda: {'items': cache.list('Pod')}) if cache is not None else None
        return cls(collector,
            TopologyHistory(context.settings.round_state_file.with_name('topology-health.sqlite3')),
            lambda: store.current() or {})

    def poll_due(self):
        now = self.monotonic()
        if now < self._next_poll:
            return False
        self._next_poll = now + self.interval_seconds
        return self._poll_once()

    def _poll_once(self):
        current = self.scope_reader()
        checked_at = self.clock()
        status = 'available'
        try:
            if self.collector is None:
                raise ValueError('Topology collector not configured')
            # Source time is taken before the API read, never after persistence.
            nodes = project_topology(self.collector(), observed_at=checked_at)
        except Exception as error:
            logger.warning('Topology read unavailable errorType=%s', type(error).__name__)
            status, nodes = 'unavailable', unknown_nodes('source_unavailable')
        sample = dict(schemaVersion='cityverse.topology-health/v1', status=status,
            roundId=current.get('roundId'), generation=current.get('generation'),
            observedAt=timestamp(checked_at), capturedAt=checked_at, nodeStates=nodes,
            intervalSeconds=15, maxAgeSeconds=COMMISSION_MAX_AGE_SECONDS, source='kubernetes-pod-readiness')
        sample['latestMeasurements'] = [r['receiverMeasurement'] for r in
            current.get('startupReceipt', {}).get('demands', []) if r.get('receiverMeasurement')]
        self.history.append(sample, checked_at)
        self._latest = sample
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
