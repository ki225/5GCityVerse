import unittest
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from backend.onprem.runtime.ue import latency_rules as rules
from backend.onprem.runtime.ue.latency_model import LatencyModel
from backend.onprem.runtime.ue.scenario_latency import ScenarioLatency, original_interface


class ServicePathTest(unittest.TestCase):
    def test_each_application_gets_its_own_bidirectional_service_path(self):
        services = (('a', '192.0.2.1', 'near', (3000, 0)), ('b', '192.0.2.2', 'far', (7000, 0)))
        ue = rules.UeNode('u', 'ue', '192.0.2.3', (0, 0), 'g', services=services)
        gnb = rules.GnbNode('g', 'gnb', None, (1000, 0), '192.0.2.4', 'p')
        upf = rules.UpfNode('p', 'upf', None, 'central', (3000, 0), '192.0.2.5')
        model = LatencyModel(backhaul_loss_per_km=.01, service_loss_per_km=.02, service_jitter_ratio=.1)
        plans, records = rules.desired_state(model, rules.Topology((ue,), (gnb,), (upf,)))
        self.assertEqual([r['rttMs'] for r in records], [12, 16])
        self.assertEqual([r['serviceM'] for r in records], [0, 4000])
        self.assertEqual(len(plans['gnb'].interfaces[0].classes), 1)
        for record in records:
            self.assertEqual(sum(s['delayUs'] for s in record['segments']), record['rttMs'] * 1000)
        n3, n6, tunnel = plans['upf'].interfaces
        self.assertEqual(n3.classes[0].netem.loss_pct, 2)
        for iface, field in ((n6, 'dst'), (tunnel, 'src')):
            rule = next(c for c in iface.classes if c.peer == 'b')
            self.assertEqual(rule.netem, rules.Netem(5000, 500, 8))
            command = ' '.join(rules.class_commands(iface.dev, rule)[-1])
            self.assertIn(f'match ip {field} 192.0.2.2/32', command)

    def test_service_readback_restores_source_filter(self):
        raw = ('== upfgtp\nqdisc htb cafe: root\nqdisc netem 123: parent cafe:123 delay 5ms\n'
               '## filter\nfilter fh 800::123 flowid cafe:123\nmatch c0000202/ffffffff at 12')
        iface = original_interface('upfgtp', raw)
        self.assertTrue(iface.classes[0].source)
        plan = rules.PodPlan('upf', 'p', 'upf', (iface,))
        self.assertEqual(rules.compare(plan, rules.parse_readback(raw)), (True, None))


@asynccontextmanager
async def hold(key):
    yield


class ScenarioLatencyTest(unittest.IsolatedAsyncioTestCase):
    async def test_repair_requires_matching_readback_and_deduplicates_shared_checks(self):
        target = dict(pod='ue', uid='u', container='ue', role='ue', dev='ueTun0')
        row = dict(demandId='d', podName='ue', podUid='u', latencyTargets=[target])
        store = Mock()
        store.current.return_value = dict(startupReceipt=dict(demands=[row]))
        raw = '== ueTun0\nqdisc noqueue 0: root'
        applied = '== ueTun0\nqdisc netem cafd: root limit 10000 delay 1ms'
        cache = Mock(wait_for=AsyncMock(), client=Mock(run=AsyncMock(side_effect=[raw, raw, raw, applied])))
        compiled = dict(city=dict(transportDelay=dict(latencyModel=dict(enabled=True))))
        context = SimpleNamespace(kube_cache=cache, bootstrap_commission=SimpleNamespace(compiled=compiled),
                                  resource_locks=SimpleNamespace(hold=hold))
        latency = ScenarioLatency(context, store, 'run')
        plan = rules.PodPlan('ue', 'ue', 'ue', (rules.InterfacePlan('ueTun0', rules.Netem(1000)),))
        latency.plans = Mock(return_value=({'ue': plan}, [dict(reason=None, segments=[dict(pod='ue')])]))
        cache.get.return_value = dict(metadata=dict(uid='u'))
        checked = {}
        with self.assertRaisesRegex(RuntimeError, 'tc ue/ueTun0'):
            await latency.verify(row, checked)
        self.assertFalse(checked)
        for _ in range(2):
            self.assertTrue((await latency.verify(row, checked))['latencyApplied'])
        self.assertEqual(cache.client.run.await_count, 4)
        cache.get.return_value = None
        with self.assertRaisesRegex(RuntimeError, 'UE Pod disappeared'):
            await latency.verify(row, checked)
