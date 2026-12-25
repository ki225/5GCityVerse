import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx

from backend.onprem.api.app import create_app
from backend.onprem.core.settings import ApiSettings
from backend.onprem.orchestration.managed_rounds.direct_decision import ROLES
from backend.onprem.runtime.scenarios.coordinator import NativeRoundCoordinator
from backend.onprem.runtime.scenarios.decision_actions import DecisionActions


class ApiCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.settings = ApiSettings(root / 'state.json', root / 'ue.db', root / 'round.db',
                                    ('http://localhost:5173',))
        self.enterContext(patch.dict('os.environ', {}, clear=True))
        self.app = create_app(settings=self.settings)
        await self.enterAsyncContext(self.app.router.lifespan_context(self.app))
        transport = httpx.ASGITransport(app=self.app, client=('127.0.0.1', 4000))
        self.client = await self.enterAsyncContext(httpx.AsyncClient(transport=transport,
                                                                    base_url='http://localhost:8000'))


class AgentApiTest(ApiCase):
    async def test_manual_decision_end_to_end(self):
        context = self.app.state.context
        coordinator = NativeRoundCoordinator(context)
        self.enterContext(patch.object(context, 'round_coordinator', coordinator))
        self.addAsyncCleanup(coordinator.close)
        compiled = dict(bootstrap=dict(selectedGnbId='g'), city=dict(gnbs=[dict(id='g', networkIndex=0)],
                        sites=dict(central=dict(tier='central', maxNfPods=2))))
        self.enterContext(patch.object(context, 'bootstrap_commission', SimpleNamespace(compiled=compiled)))
        labels = {'cityverse.io/site': 'central', 'nf': 'nssf'}
        deployment = dict(kind='Deployment', metadata=dict(name='nssf', uid='deployment', generation=1),
                          spec=dict(replicas=1, template=dict(metadata=dict(labels=labels))))
        cache = SimpleNamespace(list=lambda kind, *args: [deployment] if kind == 'Deployment' else [],
                                synced={'Pod', 'Deployment'}, errors={}, get=lambda *args: deployment)
        self.enterContext(patch('backend.onprem.runtime.scenarios.decision_actions.scale_options',
                                return_value={'nssf': [2]}))
        self.enterContext(patch.object(context, 'kube_cache', cache))
        store = coordinator.direct.store
        demand = dict(demandId='d', ueId='u', serviceId='web')
        body = dict(requestId='request', cityScenarioDefinitionDigest='digest', cityScenarioDefinition=dict(
            scenarioRunId='r', scenarioRevision='1', configRevision='c', participants=[], demands=[demand]))
        store.begin(body, store.enqueue(body), [dict(demand, state='traffic-stopped', trafficStarted=False)])
        store.update('r', stage='running')
        assessments = {role: dict(assessment='unknown', reason='sample') for role in ROLES}
        choice = dict(choice=dict(scale_nf=dict(deployment='nssf', replicas=2)), reason='scale')
        replies = [(assessments, dict(response_id='review')), (choice, dict(response_id='decision'))]
        context.intent_discussion_model = SimpleNamespace(client=SimpleNamespace(
            model='offline', structured=AsyncMock(side_effect=replies)))
        execute = self.enterContext(patch.object(DecisionActions, 'execute', return_value=dict(readyReplicas=2)))
        response = await self.client.post('/api/ai/control', json=dict(roundId='r', mode='manual'))
        self.assertEqual(response.json()['mode'], 'manual')
        state = (await self.client.get('/api/ai/network-state?roundId=r')).json()
        self.assertEqual(state['mode'], 'manual')
        self.assertEqual(state['assurance']['status'], 'unknown')
        self.assertEqual(len(state['agentReviews']), 4)
        self.assertEqual(state['memory'], [])
        start = await self.client.post('/api/ai/retry-decision', json=dict(roundId='r'))
        self.assertTrue(start.json()['accepted'])
        task = coordinator._decision_tasks['r']
        async with asyncio.timeout(5):
            while not task.done():
                pending = (await self.client.get('/api/ai/approval')).json()['pending']
                if pending:
                    break
                await asyncio.sleep(0.01)
        execute.assert_not_awaited()
        self.assertEqual(pending[0]['reason'], 'manual_control')
        decision = dict(roundId='r', decisionId=pending[0]['decisionId'], approved=True)
        self.assertEqual((await self.client.post('/api/ai/approval', json=decision)).status_code, 200)
        await asyncio.wait_for(task, 5)
        execute.assert_awaited_once()
        result = store.current('r')['aiDecisions'][-1]
        self.assertEqual(result['delegation']['state'], 'completed')
        self.assertTrue(result['applied'])
        audit = (await self.client.get('/api/ai/audit?roundId=r')).json()['events']
        self.assertEqual(audit[0]['event'], 'execution_applied')

    async def test_approval_contract(self):
        path = '/api/ai/approval'
        self.assertEqual((await self.client.get(path)).json(), {'pending': []})
        data = dict(roundId='run', decisionId='absent', approved=True)
        self.assertEqual((await self.client.post(path, json=data)).status_code, 404)
        self.assertEqual((await self.client.post(path, json=dict(data, choice={}))).status_code, 400)

    async def test_lifecycle(self):
        path = '/api/ai/agents'
        data = dict(agentId='qos', active=False)
        self.assertEqual((await self.client.post(path, json=dict(data, scopes=[]))).status_code, 400)
        self.assertEqual((await self.client.post(path, json=dict(data, agentId='unknown'))).status_code, 404)
        self.assertEqual((await self.client.get(path + '?domain=qos')).json()['agents'][0]['id'], 'qos')
        self.assertFalse((await self.client.post(path, json=data)).json()['active'])
        self.assertEqual((await self.client.get(path + '?capability=update_qos')).json()['agents'], [])
        self.assertEqual((await self.client.get('/api/ai/audit')).json()['events'][0]['event'], 'agent_disabled')
        self.assertEqual(self.app.state.context.agent_journal.disabled(), ['qos'])
