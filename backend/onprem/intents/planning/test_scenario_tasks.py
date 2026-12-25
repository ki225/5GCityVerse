import asyncio
from contextlib import nullcontext
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from backend.onprem.intents.planning import scenario_tasks
from backend.onprem.runtime.scenarios import city_scenario_startup as startup


def outcomes(tasks):
    return {name: task['outcome'] for name, task in tasks.items()}


class ScenarioTasksTest(unittest.TestCase):
    def test_dependency_order_is_enforced(self):
        tasks = scenario_tasks.plan()
        with self.assertRaises(RuntimeError):
            scenario_tasks.start(tasks, 'session-active')
        self.assertEqual(scenario_tasks.start(tasks, 'placement')['placement']['outcome'], 'running')
        self.assertEqual(tasks['placement']['outcome'], 'pending')

    def test_failure_blocks_dependents_and_retry_resets_them(self):
        tasks = scenario_tasks.plan(('placement',))
        tasks = scenario_tasks.mark(tasks, 'reattach', 'skipped')
        failed = scenario_tasks.stop(tasks, 'pdu-selection')
        self.assertEqual(failed['placement']['outcome'], 'completed')
        self.assertEqual(failed['reattach']['outcome'], 'skipped')
        self.assertEqual(failed['pdu-selection']['outcome'], 'failed')
        self.assertEqual(failed['traffic-active']['outcome'], 'blocked')
        retry = scenario_tasks.plan(('placement',), failed)
        self.assertEqual(retry['reattach']['outcome'], 'skipped')
        self.assertEqual(retry['pdu-selection']['outcome'], 'pending')

    def test_precondition_failure_and_cancel(self):
        self.assertEqual(set(outcomes(scenario_tasks.stop(scenario_tasks.plan(), 'configuration')).values()),
                         {'blocked'})
        canceled = scenario_tasks.stop(scenario_tasks.plan(('placement',)), 'reattach', canceled=True)
        self.assertEqual(canceled['placement']['outcome'], 'completed')
        self.assertEqual(canceled['reattach']['outcome'], 'canceled')


class StartupTasksTest(unittest.IsolatedAsyncioTestCase):
    async def run_startup(self, failure=None):
        calls, rows = [], []

        def step(name, result=None):
            async def operation(*args):
                calls.append(name)
                if failure and name == 'session':
                    raise failure
                return result or {}
            return operation

        class Resources:
            target = {'id': 'g'}

            def __init__(self, *args):
                self.placement = step('placement', dict(expectedGnbId='g', actualGnbId='g'))
                self.select_upf = step('select')
                self.session = step('session')
                self.create = step('create')
                self.ready = step('ready')
                self.probe = step('probe')

        job = SimpleNamespace(start=step('start'),
                              first_interval=step('interval', dict(receiverVerified=True)))

        def begin(body, queue, initial):
            rows.extend(initial)
            return dict(stage='starting', startupReceipt=dict(demands=rows))

        context = SimpleNamespace(
            kube_cache=None,
            city_observation_configuration=SimpleNamespace(scenario_resources=lambda: dict(
                applications=dict(profileBindings=dict(s=dict(ref='p'))))),
            resource_locks=SimpleNamespace(hold=lambda *a, **k: nullcontext()))
        coordinator = SimpleNamespace(
            context=context, schedule=SimpleNamespace(database=None),
            city_workload_policy=lambda *a: (SimpleNamespace(direction='uplink'), None, None))
        execution = startup.CityScenarioExecution(coordinator)
        execution.store = SimpleNamespace(begin=begin, update=lambda run, demand=None, **patch: patch)
        execution.monitor = lambda run, row: None
        definition = SimpleNamespace(
            scenario_run_id='r',
            participants=[SimpleNamespace(ue_id='u', public_position=dict)],
            demands=[SimpleNamespace(demand_id='d', ue_id='u', service_id='v',
                                     application_profile_ref='p', traffic_bps=1)])
        with patch.object(startup.msgspec, 'convert', return_value=definition), \
                patch.object(startup, 'DemandResources', Resources), \
                patch.object(startup, 'ScenarioJob', return_value=job), \
                patch.object(startup, 'ScenarioLatency', return_value=SimpleNamespace(enabled=False)), \
                patch.object(startup.asyncio, 'sleep', return_value=None):
            try:
                await execution.execute(dict(cityScenarioDefinition={}), 'q')
            except asyncio.CancelledError:
                calls.append('canceled')
        return calls, outcomes(rows[0]['subIntentTasks'])

    async def test_each_operation_runs_once_in_order(self):
        calls, result = await self.run_startup()
        self.assertEqual(calls, ['placement', 'select', 'session', 'create', 'create',
                                 'ready', 'probe', 'start', 'interval'])
        self.assertEqual(result.pop('reattach'), 'skipped')
        self.assertEqual(result.pop('latency-applied'), 'skipped')
        self.assertEqual(set(result.values()), {'completed'})

    async def test_failed_operation_is_traced(self):
        _, result = await self.run_startup(ValueError('x'))
        self.assertEqual(result['session-active'], 'failed')
        self.assertEqual(result['application-pod'], 'blocked')

    async def test_canceled_operation_is_traced(self):
        calls, result = await self.run_startup(asyncio.CancelledError())
        self.assertEqual(calls[-1], 'canceled')
        self.assertEqual(result['session-active'], 'canceled')
        self.assertEqual(result['traffic-active'], 'canceled')
