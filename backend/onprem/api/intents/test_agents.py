import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

from backend.onprem.api.app import create_app
from backend.onprem.core.settings import ApiSettings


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
