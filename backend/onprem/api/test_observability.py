from backend.onprem.api.intents.test_agents import ApiCase
from backend.onprem.storage.scenario.direct_rounds import DirectRounds
from backend.onprem.storage.scenario.events import emit


class ObservabilityTest(ApiCase):
    def begin(self, run='trial'):
        self.context = self.app.state.context
        self.store = DirectRounds(self.context.scenario_schedule)
        demand = dict(ueId='ue-1', serviceId='embb', demandId='d')
        body = dict(requestId='req', cityScenarioDefinitionDigest='digest', cityScenarioDefinition=dict(
            scenarioRunId=run, participants=[], demands=[demand], scenarioRevision='1', configRevision='2'))
        self.store.begin(body, self.store.enqueue(body), [dict(demand, state='waiting')])
        self.store.update(run, stage='running')

    async def read(self, path='events', **filters):
        response = await self.client.get('/api/observability/' + path, params=filters)
        self.assertEqual(response.status_code, 200, response.text[:200])
        return response.json()

    async def test_event_pages_survive_reopening_and_ignore_interleaved_rounds(self):
        self.begin()
        self.store.update('trial', stage='completed')
        self.begin('other')
        first = await self.read(roundId='trial', source='scenario', limit=2)
        second = await self.read(roundId='trial', source='scenario', before=first['next'], limit=2)
        self.assertEqual([r['kind'] for r in first['items'] + second['items']],
                         ['completed', 'running', 'starting', 'queued'])
        self.assertIsNone(second['next'])
        self.assertEqual(len((await self.read(q='QUEUED'))['items']), 2)
        for param in ('before=-1', 'range=2s', 'limit=501', 'q=a&q=b'):
            self.assertEqual((await self.client.get('/api/observability/events?' + param)).status_code, 400)

    async def test_session_and_rollback_history(self):
        self.begin()
        for upf in ('central', 'edge', 'edge'):
            self.store.update('trial', demand='d', upfId=upf, pduEstablished=True)
        events = (await self.read(source='session', ueId='ue-1', resource='edge'))['items']
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]['detail']['before'], 'central')
        self.assertEqual(events[0]['detail']['after'], 'edge')
        self.store.update('trial', decisionEvent=('op', 'deciding', {}))
        self.store.update('trial', decisionEvent=('op', 'measured', dict(
            action='scale_nf', choice=dict(deployment='edge'), rollback=dict(status='success'))))
        event = (await self.read(operation='op'))['items'][0]
        self.assertEqual((event['kind'], event['resource']), ('rollback_success', 'edge'))

    async def test_audit_history(self):
        journal = self.app.state.context.agent_journal
        for run in ('trial', 'other', 'trial'):
            journal.record('approval_requested', 'planner', run=run)
        path = '/api/ai/audit?roundId=trial&limit=1'
        first = (await self.client.get(path)).json()
        second = (await self.client.get(path + '&before=' + str(first['next']))).json()
        self.assertGreater(first['events'][0]['id'], second['events'][0]['id'])
        self.assertIsNone(second['next'])

    async def test_kube_status_and_audit_are_deduplicated(self):
        self.begin()
        recorder = self.context.recorder
        pod = dict(kind='Pod', metadata=dict(name='gnb-2'), status=dict(phase='Running'))
        changed = dict(pod, status=dict(phase='Running', containerStatuses=[dict(restartCount=1)]))
        recorder.resource('Pod', 'MODIFIED', pod, changed)
        recorder.resource('Pod', 'MODIFIED', changed, changed)
        self.context.agent_journal.record('permission_allowed', 'planner', run='trial')
        recorder.flush()
        recorder.flush()
        self.assertEqual(len((await self.read(resource='gnb-2'))['items']), 1)
        self.assertEqual(len((await self.read(roundId='trial', source='ai'))['items']), 1)

    async def test_event_transaction(self):
        self.begin()
        with self.assertRaises(RuntimeError), self.store.database.connection() as db:
            emit(db, 'trial', 'nf', 'incomplete')
            raise RuntimeError()
        self.assertFalse((await self.read(source='nf'))['items'])
