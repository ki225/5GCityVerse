import unittest
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from backend.onprem.runtime.ue import latency_rules as rules
from backend.onprem.runtime.ue.scenario_latency import ScenarioLatency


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
