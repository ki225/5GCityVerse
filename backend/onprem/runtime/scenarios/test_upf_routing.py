import asyncio
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from backend.onprem.core.resource_locks import ResourceLocks
from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
from backend.onprem.runtime.scenarios import upf_routing

MODULE = 'backend.onprem.runtime.scenarios.upf_routing.'


class RerouteTest(IsolatedAsyncioTestCase):
    def setUp(self):
        self.rows = [dict(demandId='d' + ue, ueId=ue, state='traffic-active', actualGnbId='g', upfId='old',
                          podUid='pod-' + ue, jobId='job-' + ue, applicationSite='s',
                          latencyTargets=[dict(pod='old')], receiverMeasurement={'stale': True}) for ue in 'ab']
        self.body = dict(cityScenarioDefinition=dict(
            scenarioRunId='r', scenarioRevision='1', configRevision='1', startupPolicyRef='p',
            participants=[dict(ueId=ue, position=dict(x=0, y=0)) for ue in 'ab'],
            demands=[dict(demandId='d' + ue, ueId=ue, serviceId='x', applicationProfileRef='x',
                          requiredCapabilities=[], trafficBps=1,
                          qos=dict(maxLatencyMs=None, minThroughputBps=None, fiveQi=None),
                          continuityRequirement=OBSERVE_CONTINUITY) for ue in 'ab']))

        async def save(run, demand, **patch):
            next(r for r in self.rows if r['demandId'] == demand).update(patch)

        self.planned = dict(da={}, db={})
        self.latest = dict(da=dict(status='violated'), db=dict(status='violated'))
        self.body['qualityTargets'] = {}
        self.enterContext(patch(MODULE + 'assurance', return_value=dict(demands=self.latest)))
        option = dict(replicas=1, projectedPaths=self.planned)
        decision = dict(nfDeployment=dict(options=dict(new=[option])))
        store = SimpleNamespace(current=lambda run: dict(stage='running', startupReceipt=dict(demands=self.rows),
                                                         aiDecisions=[decision]))
        self.direct = SimpleNamespace(store=store, stopping=set(), save=save, monitor=Mock(),
                                      stop_monitor=AsyncMock())
        self.context = SimpleNamespace(
            round_coordinator=SimpleNamespace(direct=self.direct), kube_cache=None, resource_locks=ResourceLocks(),
            city_observation_configuration=SimpleNamespace(scenario_resources=lambda: {}))
        self.failures = []
        self.connected = []
        test = self

        class Resources:
            def __init__(self, context, run, demand, participant, row, config, services):
                self.row, self.topology, self.position = row, {}, participant.position
                self.eligible = [dict(id='g')]

            async def reconnect(self):
                test.connected.append(self.row['ueId'])

            async def select_upf(self):
                if test.failures and test.failures[0][:2] == (self.row['ueId'], self.row['upfId']):
                    raise test.failures.pop(0)[2]

            async def session(self):
                return dict(pduEstablished=True)

            async def probe(self):
                return dict(probeVerified=True)

        job = Mock(return_value=SimpleNamespace(
            stop=AsyncMock(), start=AsyncMock(return_value=dict(trafficStarted=True)),
            first_interval=AsyncMock(return_value=dict(receiverVerified=True))))
        self.latency = SimpleNamespace(enabled=True, reconcile=AsyncMock(),
                                       targets=lambda row: [dict(pod=row['upfId'])])

        def path(topology, position, active, site, targets, rate, *, current_gnb, current_upf):
            return dict(selectedUpfId=current_upf or 'new', selectedRttMs=2 if current_upf == 'old' else 1)

        for name, value in (('DemandResources', Resources), ('ScenarioJob', job),
                            ('ScenarioLatency', Mock(return_value=self.latency)), ('evaluate_path', path)):
            patcher = patch(MODULE + name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    async def reroute(self, deployment='new', **options):
        return await upf_routing.reroute(self.context, 'r', self.body, deployment, **options)

    def assert_on(self, upf):
        for row in self.rows:
            self.assertEqual((upf, 'traffic-active'), (row['upfId'], row['state']))

    async def test_moves_in_place_with_fresh_jobs_then_restores(self):
        self.assertEqual(dict(a='old', b='old'), await self.reroute())
        self.assert_on('new')
        self.assertEqual(['pod-a', 'pod-b'], [r['podUid'] for r in self.rows])
        self.assertNotIn('job-a', [r['jobId'] for r in self.rows])
        self.assertIsNone(self.rows[0]['receiverMeasurement'])
        self.latency.reconcile.assert_any_await([dict(pod='old')])
        self.assertEqual(dict(a='new'), await self.reroute(restore=dict(a='old')))
        self.assertEqual(['old', 'new'], [r['upfId'] for r in self.rows])

    async def test_skips_unplanned_or_recovered_sessions(self):
        self.planned.pop('da')
        self.latest['db']['status'] = 'met'
        self.assertEqual({}, await self.reroute())
        self.latest['db']['status'] = 'unknown'
        self.assertEqual({}, await self.reroute())
        self.assertEqual([], self.connected)
        self.assert_on('old')

    async def test_leaves_strict_continuity_ue(self):
        self.body['cityScenarioDefinition']['demands'][0]['continuityRequirement'] = None
        self.assertEqual(dict(b='old'), await self.reroute())
        self.assertEqual(['b'], self.connected)

    async def test_failure_restores_earlier_ues(self):
        self.failures = [('b', 'new', RuntimeError('boom'))]
        with self.assertRaisesRegex(RuntimeError, 'boom'):
            await self.reroute()
        self.assert_on('old')

    async def test_cancellation_restores(self):
        self.failures = [('b', 'new', asyncio.CancelledError())]
        with self.assertRaises(asyncio.CancelledError):
            await self.reroute()
        self.assert_on('old')

    async def test_rollback_failure_is_surfaced_and_others_restored(self):
        self.failures = [('b', 'new', RuntimeError('boom')), ('b', 'old', RuntimeError('stuck'))]
        with self.assertRaisesRegex(RuntimeError, 'rollback failed: b: stuck'):
            await self.reroute()
        self.assertEqual(('old', 'traffic-active'), (self.rows[0]['upfId'], self.rows[0]['state']))
        self.assertEqual('failed', self.rows[1]['state'])

    async def test_restore_does_not_move_ue_from_another_upf(self):
        with self.assertRaisesRegex(RuntimeError, 'not running on new'):
            await self.reroute(restore=dict(a='other'))
        self.assertEqual([], self.connected)
