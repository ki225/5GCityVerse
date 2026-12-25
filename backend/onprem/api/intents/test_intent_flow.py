from unittest.mock import patch

from backend.onprem.api.intents import test_agents as api_fixtures
from backend.onprem.intents.application import test_city_demand_workspace as demand_fixtures


class IntentFlowApiTest(api_fixtures.ApiCase):
    async def asyncSetUp(self):
        network = [self.enterContext(patch(target, side_effect=AssertionError(target))) for target in (
            'socket.socket.connect', 'socket.getaddrinfo', 'asyncio.BaseEventLoop.create_connection',
            'asyncio.create_subprocess_exec', 'subprocess.Popen')]
        await super().asyncSetUp()
        self.source, self.authority = demand_fixtures.city_source()
        self.ref = self.source['cityDefinitionRef']
        self.source['cityDefinition']['coordinates'] = dict(
            system='local-cartesian', unit='m', displayBounds='same-as-city-bounds',
            bounds=dict(xMin=0, xMax=100, yMin=0, yMax=100))
        context = self.app.state.context
        self.workspace = context.city_demand_workspace
        self.workspace.authority = self.authority
        self.network = network
        self.assertIsNone(context.kube_cache)
        self.assertIsNone(context.round_coordinator)

    async def post(self, path, data, status=200):
        response = await self.client.post('/api/' + path, json=data)
        self.assertEqual(response.status_code, status, response.text)
        return response.json()

    async def read(self, path, run):
        response = await self.client.get('/api/' + path, params=dict(cityId='city', runId=run))
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    async def draft(self):
        request = dict(cityId='city', cityDefinitionRef=self.ref,
                       text='ue-1 video flow 6 Mbps 高品質 僅觀測連線狀態 可協商 位置 (10, 20)')
        preview = await self.post('intents/understand', request)
        self.assertEqual(preview['status'], 'ready', preview)
        self.assertEqual(preview['constraints'], [dict(demandId='flow-1', preference='negotiable')])
        self.assertEqual(preview['targets']['flow-1'][0]['threshold'], 5_500_000)
        demand, = preview['serviceDemands']
        self.assertEqual(demand['position'], dict(x=10.0, y=20.0))
        self.assertIs(type(demand['position']['x']), float)
        self.assertIs(type(demand['position']['y']), float)
        self.assertIs(type(demand['traffic']['loadParameters']['targetSendRateBps']), int)
        draft = await self.post('scenarios/create-draft', dict(
            cityId='city', schemaVersion=demand_fixtures.SCHEMA, requestId='req', cityDefinitionRef=self.ref,
            serviceDemands=preview['serviceDemands']), 201)
        self.assertEqual(draft['revision'], '1')
        self.assertEqual(draft['serviceDemands'], preview['serviceDemands'])
        run = draft['scenarioRunId']
        return run, dict(cityId='city', runId=run, expectedRevision='1', negotiableIds=['flow-1'],
                         budgetBps=4_800_000)

    def assert_idle(self):
        self.authority.prepare_startup.assert_not_called()
        for call in self.network:
            call.assert_not_called()

    async def test_negotiate_and_accept_stored_offer(self):
        run, terms = await self.draft()
        result = await self.post('intents/evaluate', terms)
        self.assertIn('budget_exceeded', result['reasons'])
        self.assertIn('capacity_unknown', result['reasons'])
        self.assertIs(result['capacityBps'], None)
        self.assertIs(type(result['shortfallBps']), int)
        self.assertEqual(result['shortfallBps'], 1_200_000)
        option, = result['alternatives']
        demand, = option['serviceDemands']
        rate = demand['traffic']['loadParameters']['targetSendRateBps']
        self.assertIs(type(rate), int)
        self.assertEqual(rate, 4_800_000)
        self.assertIs(type(demand['position']['x']), float)
        self.assertEqual(demand['position'], dict(x=10.0, y=20.0))
        self.assertEqual(option['targets']['flow-1'][0]['threshold'], 4_400_000)
        self.assertEqual((await self.read('intents/negotiations', run))['items'], [])

        old = await self.post('intents/negotiate', terms, 201)
        offer = await self.post('intents/negotiate', terms, 201)
        history = (await self.read('intents/negotiations', run))['items']
        self.assertEqual([(row['offerId'], row['status']) for row in history],
                         [(offer['offerId'], 'pending'), (old['offerId'], 'superseded')])
        self.assertEqual(history[0], offer)
        decision = dict(cityId='city', runId=run, expectedRevision='1', offerId=offer['offerId'], choice=0)
        error = await self.post('intents/settle', dict(decision, offerId=old['offerId']), 409)
        self.assertEqual(error['error'], 'negotiation.not_pending')

        accepted = await self.post('intents/settle', decision)
        self.assertEqual(accepted['revision'], '2')
        self.assertEqual(accepted['serviceDemands'], offer['terms']['alternatives'][0]['serviceDemands'])
        self.assertEqual(accepted['nativeExecution']['status'], 'not_started')
        self.assertEqual(await self.read('scenarios/draft', run), accepted)
        for stale, code in ((decision, 'draft.version_conflict'),
                            (dict(decision, expectedRevision='2'), 'negotiation.not_pending')):
            self.assertEqual((await self.post('intents/settle', stale, 409))['error'], code)
        self.assertEqual((await self.post('intents/negotiate', terms, 409))['error'], 'draft.version_conflict')
        history = (await self.read('intents/negotiations', run))['items']
        self.assertEqual([row['status'] for row in history], ['accepted', 'superseded'])
        self.assertIs(type(history[0]['choice']), int)
        self.assertEqual((history[0]['choice'], history[0]['resultRevision']), (0, '2'))
        self.assert_idle()

    async def test_hard_constraints_and_city_conflict(self):
        run, terms = await self.draft()
        fixed = dict(terms, negotiableIds=[])
        result = await self.post('intents/evaluate', fixed)
        self.assertEqual((result['status'], result['alternatives']), ('infeasible', []))
        error = await self.post('intents/negotiate', fixed, 409)
        self.assertEqual(error['error'], 'negotiation.no_alternative')

        offer = await self.post('intents/negotiate', terms, 201)
        decision = dict(cityId='city', runId=run, expectedRevision='1', offerId=offer['offerId'], choice=0)
        before = await self.read('scenarios/draft', run)
        self.workspace.capacity_bps = 4_000_000
        self.assertEqual((await self.post('intents/settle', decision, 409))['error'], 'capacity_exceeded')
        self.workspace.capacity_bps = 5_000_000
        self.source['cityDefinitionRef'] = dict(self.ref, revision='2')
        for path, data in (('intents/settle', decision), ('intents/evaluate', terms),
                           ('intents/understand', dict(cityId='city', cityDefinitionRef=self.ref, text='ue-1'))):
            self.assertEqual((await self.post(path, data, 409))['error'], 'draft.city_version_conflict')
        self.assertEqual(await self.read('scenarios/draft', run), before)
        self.assertEqual((await self.read('intents/negotiations', run))['items'], [offer])
        self.assert_idle()
