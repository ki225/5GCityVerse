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

    def __init__(self, collector, history, scope_reader, *, latency=None, clock=time.time, monotonic=time.monotonic):
        self.collector, self.history, self.scope_reader = collector, history, scope_reader
        self.latency = latency
        self.clock, self.monotonic = clock, monotonic
        self._latest = None
        self._next_poll = float('-inf')

    @classmethod
    def from_context(cls, context):
        from backend.onprem.runtime.ue.scenario_latency import latency_status
        from backend.onprem.storage.scenario.direct_rounds import DirectRounds
        store = DirectRounds(context.scenario_schedule)
        cache = context.kube_cache
        def pods():
            # A disconnected watch keeps its last objects; they are not current evidence.
            if 'Pod' not in cache.synced or 'Pod' in cache.errors:
                raise ValueError('Pod watch unavailable')
            return {'items': cache.list('Pod')}
        collector = pods if cache is not None else None
        return cls(collector,
            TopologyHistory(context.settings.round_state_file.with_name('topology-health.sqlite3')),
            lambda: store.current() or {},
            latency=lambda current, inventory: latency_status(context, current, inventory))

    def _read_latency(self, current, inventory):
        if self.latency is None or inventory is None:
            return None
        try:
            return self.latency(current, inventory)
        except Exception as error:
            logger.warning('Topology latency unavailable errorType=%s', type(error).__name__)
            return None

    def poll_due(self):
        now = self.monotonic()
        if now < self._next_poll:
            return False
        self._next_poll = now + self.interval_seconds
        return self._poll_once()

    def _poll_once(self):
        current = self.scope_reader()
        checked_at = self.clock()
        status, inventory = 'available', None
        try:
            if self.collector is None:
                raise ValueError('Topology collector not configured')
            # Source time is taken before the API read, never after persistence.
            collected = self.collector()
            nodes = project_topology(collected, observed_at=checked_at,
                                     demands=current.get('startupReceipt', {}).get('demands', ()))
            inventory = collected
        except Exception as error:
            logger.warning('Topology read unavailable errorType=%s', type(error).__name__)
            status, nodes = 'unavailable', unknown_nodes('source_unavailable')
        sample = dict(schemaVersion='cityverse.topology-health/v1', status=status,
            roundId=current.get('roundId'), generation=current.get('generation'),
            observedAt=timestamp(checked_at), capturedAt=checked_at, nodeStates=nodes,
            intervalSeconds=15, maxAgeSeconds=COMMISSION_MAX_AGE_SECONDS, source='kubernetes-pod-readiness')
        sample['latestMeasurements'] = [r['receiverMeasurement'] for r in
            current.get('startupReceipt', {}).get('demands', []) if r.get('receiverMeasurement')]
        sample['latency'] = self._read_latency(current, inventory)
        self.history.append(sample, checked_at)
        self._latest = sample
        return True

    def snapshot(self, *, at=None, round_id=None, generation=None):
        historical = at is not None
        sample = self.history.at(at, round_id, generation) if historical else self._latest
        live = None
        if not historical and self.latency is not None and self.collector is not None:
            try:
                current = self.scope_reader()
                if sample and any(current.get(k) != sample.get(k) for k in ('roundId', 'generation')):
                    sample = None
                live = self._read_latency(current, self.collector())
            except Exception as error:
                logger.warning('Topology latency unavailable errorType=%s', type(error).__name__)
        if sample is None:
            return dict(schemaVersion='cityverse.topology-health/v1', status='not_captured', latency=live,
                mode='historical' if historical else 'current', observedAt=None, nodeStates=unknown_nodes('no_saved_evidence'),
                intervalSeconds=15, maxAgeSeconds=COMMISSION_MAX_AGE_SECONDS, ageSeconds=None, fresh=False,
                roundId=round_id, generation=generation, source='kubernetes-pod-readiness')
        result = deepcopy(sample)
        age = (at if historical else self.clock()) - result.pop('capturedAt')
        fresh = 0 <= age < self.max_age_seconds and result['status'] == 'available'
        if not fresh:
            for node in result['nodeStates']:
                node.update(status='unknown', reason='source_unavailable' if result['status'] != 'available' else 'node_evidence_stale')
        result['latency'] = (result.get('latency') if fresh else None) if historical else live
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
