import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from backend.onprem.orchestration.observations.topology import TopologyMonitor
from backend.onprem.runtime.ue import scenario_latency
from backend.onprem.storage.city.topology import TopologyHistory


class TopologyLatencyTest(unittest.TestCase):
    def monitor(self, latency):
        directory = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(directory.cleanup)
        self.now = 1000.0
        self.round = dict(roundId='r', generation=1)
        return TopologyMonitor(lambda: {'items': []}, TopologyHistory(Path(directory.name) / 'h.sqlite3'),
                               lambda: self.round, latency=latency, clock=lambda: self.now)

    def historical(self, monitor):
        return monitor.snapshot(at=self.now, round_id='r', generation=1)['latency']

    def test_site_upf_is_bound_to_the_observed_service(self):
        from backend.onprem.domain.evidence.topology import project_topology
        name = 'upf-distributed-south-1'
        labels = {'app.kubernetes.io/name': name, 'cityverse.io/role': 'upf'}
        pod = dict(metadata=dict(name=name, uid='u', labels=labels),
                   status=dict(phase='Running', conditions=[dict(type='Ready', status='True')]))
        nodes = project_topology(dict(items=[pod]), observed_at=100,
                                 demands=[dict(serviceId='v2x', upfId=name)])
        self.assertEqual([n['slice'] for n in nodes if n['status'] == 'running'], ['v2x'])

    def test_historical_keeps_captured_latency_and_current_is_live(self):
        value = dict(enabled=True, reconciledAt='captured')
        monitor = self.monitor(lambda current, inventory: dict(value))
        monitor._poll_once()
        value['reconciledAt'] = 'live'
        self.assertEqual(self.historical(monitor)['reconciledAt'], 'captured')
        self.assertEqual(monitor.snapshot()['latency']['reconciledAt'], 'live')

    def test_uncaptured_or_failed_latency_stays_unknown(self):
        def fail(current, inventory):
            raise RuntimeError('unavailable')

        for latency in (None, fail):
            monitor = self.monitor(latency)
            monitor._poll_once()
            self.assertIsNone(self.historical(monitor))
            self.assertIsNone(monitor.snapshot()['latency'])
            self.assertIsNone(monitor.snapshot(at=self.now, round_id='other', generation=1)['latency'])

    def test_applied_requires_matching_pod_uid(self):
        context = SimpleNamespace(bootstrap_commission=SimpleNamespace(count=1, compiled={}))
        current = dict(startupReceipt=dict(demands=[dict(latencyApplied=True, latencyTargets=[
            dict(pod=name, uid='u1', role='gnb', container='c') for name in ('same', 'replaced', 'gone')])]))
        inventory = {'items': [dict(metadata=dict(name='same', uid='u1')),
                               dict(metadata=dict(name='replaced', uid='u2'))]}
        model = SimpleNamespace(as_config=lambda: {})
        with patch.object(scenario_latency, 'load_latency_model', return_value=(model, True)), \
                patch.object(scenario_latency.ScenarioLatency, 'plans', return_value=({}, [])):
            result = scenario_latency.latency_status(context, current, inventory)
        self.assertEqual({p['pod']: p['applied'] for p in result['pods']},
                         dict(same=True, replaced=False, gone=False))


if __name__ == '__main__':
    unittest.main()
