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

    async def test_metrics_archive_and_no_live_fallback(self):
        self.begin()
        self.store.update('trial', demand='d', pduEstablished=True, registered=True,
                          receiverMeasurement=dict(direction='bidirectional', receivedMbps=4, packets=100, lostPackets=1,
                                                   receiverInterval=dict(jitter_ms=2), applicationProbe=dict(
                                                       rttMs=dict(mean=10, p95=12)), downlink=dict(receivedMbps=7)))
        self.store.update('trial', stage='cleaning')
        self.store.update('trial', demand='d', registered=False, pduEstablished=False)
        self.store.update('trial', stage='completed')
        self.begin('other')
        data = await self.read('metrics', roundId='trial')
        self.assertEqual((data['registered'], data['sessions'], data['historical']), (1, 1, True))
        sample, = data['series']
        self.assertEqual([sample[k] for k in ('ul', 'dl', 'rtt', 'p95', 'loss', 'jitter')], [4, 7, 10, 12, 1, 2])
        self.assertEqual((await self.read('metrics', roundId='trial', demandId='missing'))['series'], [])

    async def test_historical_frame_is_pinned_and_scoped(self):
        self.begin()
        self.store.capture = lambda value, stage: (
            dict(at=20, stage=stage, sites=[dict(id='original')], cells=[], routes=[]),
            dict(sites=[], totalCost=.75), [dict(mapNodeId='amf', status='running')])
        self.store.update('trial', stage='cleaning')
        self.store.update('trial', stage='completed')
        self.begin('other')
        listing = await self.read('experiments', limit=1)
        self.assertEqual(listing['items'][0]['roundId'], 'other')
        detail = await self.read('experiments', roundId='trial')
        self.assertEqual(detail['round']['totalCost'], .75)
        seq = detail['frames'][0]['sequence']
        frame = await self.read('experiments', roundId='trial', frame=seq)
        self.assertEqual(frame['sites'][0]['id'], 'original')
        self.assertEqual((await self.client.get('/api/observability/experiments',
                          params=dict(roundId='other', frame=seq))).status_code, 404)
        from backend.onprem.api.scenarios.direct_views import observation_view
        self.context.kube_cache = None
        snapshot = self.store.display('trial')
        self.assertEqual(observation_view(snapshot, self.context, 0, 10, None)['observability']['nodeStates'][0]['status'],
                         'running')
        del snapshot['finalNodeStates']
        self.assertEqual(observation_view(snapshot, self.context, 0, 10, None)['observability']['nodeStates'][0]['status'],
                         'unknown')

    async def test_old_round_import_and_delayed_arrival_order(self):
        self.begin()
        self.store.update('trial', demand='d', state='connected')
        self.store.update('trial', decisionEvent=('op', 'deciding', {}))
        with self.store.database.connection() as db:
            db.execute('DROP TABLE observation_events')
        self.store.schedule.initialize()
        self.store.schedule.initialize()
        old = (await self.read(roundId='trial'))['items']
        self.assertEqual([e['kind'] for e in old], ['deciding', 'connected'])
        with self.store.database.connection() as db:
            for stamp in (5, 3, 4):
                emit(db, 'late', 'system', 'status', at=stamp)
        cursor = {}
        for stamp in (5, 4, 3):
            result = await self.read(roundId='late', limit=1, **cursor)
            self.assertEqual(result['items'][0]['at'], stamp)
            cursor = dict(before=result['next'])

    async def test_failed_flush_retries_with_original_time_and_cleanup_scope(self):
        import sqlite3
        from unittest.mock import patch
        self.begin()
        self.store.update('trial', stage='failed')
        self.store.update('trial', stage='cleaning')
        recorder = self.context.recorder
        recorder.add('kubernetes', 'pod_deleted', resource='removed')
        with patch('backend.onprem.orchestration.observations.recorder.emit', side_effect=sqlite3.OperationalError):
            with self.assertRaises(sqlite3.OperationalError):
                recorder.flush()
        recorder.flush()
        recorder.flush()
        self.assertEqual(len((await self.read(roundId='trial', resource='removed'))['items']), 1)

    async def test_missing_topology_does_not_block_cleanup(self):
        from unittest.mock import Mock
        self.begin()
        self.store.capture = Mock(side_effect=ValueError('bad input'))
        self.store.update('trial', stage='cleaning')
        self.store.update('trial', stage='completed')
        data = await self.read('experiments', roundId='trial')
        self.assertEqual(data['round']['stage'], 'completed')
        self.assertFalse(data['frames'])
        event, = (await self.read(q='frame_unavailable'))['items']
        self.assertEqual(event['detail']['code'], 'ValueError')

    async def test_watch_gap_and_resync(self):
        import asyncio
        import json
        from backend.onprem.runtime.resources.kube_cache import KubeCache, ResourceExpired
        self.begin()
        completed = asyncio.Event()
        class Client:
            namespace = 'test'
            calls = 0

            async def run(self, *args):
                self.calls += 1
                item = dict(metadata=dict(name='worker', uid='u', namespace=self.namespace))
                return json.dumps(dict(metadata=dict(resourceVersion=str(self.calls)),
                                       items=[item] if self.calls == 1 else []))

            async def watch(self, url):
                if self.calls == 1:
                    raise ResourceExpired()
                completed.set()
                await asyncio.sleep(5)
                yield {}

        cache = KubeCache(Client())
        cache.observe = self.context.recorder.resource
        task = asyncio.create_task(cache._follow('Pod'))
        try:
            await asyncio.wait_for(completed.wait(), 3)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self.context.recorder.flush()
        rows = (await self.read(source='kubernetes'))['items']
        self.assertEqual([r['kind'] for r in rows], ['watch_resumed', 'pod_deleted', 'watch_gap'])

    async def test_api_failures_only_log_endpoint_and_status(self):
        response = await self.client.get('/api/observability/events?unknown=untrusted')
        self.assertEqual(response.status_code, 400)
        self.app.state.context.recorder.flush()
        event, = (await self.read(source='api'))['items']
        self.assertEqual((event['resource'], event['detail']['code']), ('events', 400))
        self.assertNotIn('untrusted', str(event))

    async def test_switch_completion_correlates_receiver_and_decision(self):
        self.begin()
        update = self.store.update
        update('trial', decisionEvent=('switch', 'deciding', {}))
        update('trial', demand='d', upfId='central', state='traffic-active',
               receiverMeasurement=dict(applicationProbe=dict(rttMs=dict(p95=20))))
        update('trial', demand='d', state='rerouting', receiverMeasurement=None)
        update('trial', demand='d', upfId='edge', sessionOperationId='new')
        update('trial', demand='d', receiverMeasurement=dict(applicationProbe=dict(rttMs=dict(p95=8))))
        update('trial', demand='d', state='traffic-active')
        switch, = (await self.read(operation='switch', q='switch_completed'))['items']
        detail = switch['detail']
        self.assertEqual((detail['before'], detail['after'], detail['beforeP95'], detail['afterP95']),
                         ('central', 'edge', 20, 8))
        self.assertGreaterEqual(detail['durationMs'], 0)

    async def test_event_transaction(self):
        self.begin()
        with self.assertRaises(RuntimeError), self.store.database.connection() as db:
            emit(db, 'trial', 'nf', 'incomplete')
            raise RuntimeError()
        self.assertFalse((await self.read(source='nf'))['items'])

    async def test_masked_log_history_and_source_filter(self):
        import time
        self.begin()
        logs = self.context.logs
        now = time.time()
        logs.put('pod/ue', 'WARN connection lost', now, origin='line')
        logs.put('pod/ue', 'WARN connection lost', now, True, 'line')
        logs.put('pod/amf', 'Authorization: ' + 'omitted', now)
        logs.put('pod/ue', 'earlier', now - 100)
        logs.flush()
        from datetime import datetime, timezone
        from unittest.mock import patch
        ended = datetime.fromtimestamp(now + 1, timezone.utc).isoformat()
        with patch('backend.onprem.storage.scenario.direct_rounds.now', return_value=ended):
            self.store.update('trial', stage='completed')
        logs.put('pod/ue', 'newer', now + 30)
        logs.flush()
        result = await self.read('logs', roundId='trial', source=['pod/ue', 'pod/amf'])
        self.assertEqual([r['text'] for r in result['items']], ['[redacted]', 'WARN connection lost'])
        self.assertTrue(result['items'][1]['previous'])
        self.assertEqual(len((await self.read('logs', source='pod/ue', level='warning', at=now))['items']), 1)
        self.assertEqual((await self.client.get('/api/observability/logs?at=nan')).status_code, 400)

    async def test_quiet_logs_age_out_without_new_writes(self):
        import time
        from unittest.mock import patch
        logs = self.app.state.context.logs
        now = time.time()
        logs.put('pod/expired', 'old', now - 6 * 86400)
        logs.put('pod/recent', 'current', now)
        logs.flush()
        with patch('backend.onprem.storage.journals.logs.time.time', return_value=now + 2 * 86400):
            rows, sources = logs.search({}, ['pod/expired', 'pod/recent'], 0, now + 1, 2**63 - 1, 10)
            self.assertEqual([r['text'] for r in rows], ['current'])
            self.assertNotIn('pod/expired', sources)
            logs.initialize()
            with logs.journal.read() as db:
                self.assertIsNone(db.execute("SELECT id FROM logs WHERE source='pod/expired'").fetchone())

    async def test_log_flush_retry_and_checkpoint(self):
        import sqlite3
        import time
        from unittest.mock import patch
        logs = self.app.state.context.logs
        now = time.time()
        logs.put('pod/ue', 'ready', now, origin='uid/ue/1/stamp/0')
        with patch.object(logs.journal, 'write', side_effect=sqlite3.OperationalError):
            logs.flush()
            self.assertTrue(logs.unavailable)
        logs.flush()
        self.assertFalse(logs.unavailable)
        self.assertEqual(logs.checkpoint('uid', 'ue', 1), now)
        self.assertIsNone(logs.checkpoint('uid', 'ue', 2))

    async def test_native_container_stream(self):
        from contextlib import asynccontextmanager
        from types import SimpleNamespace
        from unittest.mock import AsyncMock
        from datetime import datetime, timezone
        from backend.onprem.orchestration.observations.logs import stream
        self.begin()

        async def lines():
            yield (datetime.now(timezone.utc).isoformat() + ' UE ready\n').encode()

        @asynccontextmanager
        async def process(*args):
            self.assertIn('--previous', args)
            self.assertNotIn('--follow', args)
            yield SimpleNamespace(stdout=lines(), stderr=SimpleNamespace(read=AsyncMock()), wait=AsyncMock(return_value=0))

        cache = SimpleNamespace(get=lambda *a, **kw: True, client=SimpleNamespace(process=process))
        await stream(cache, self.context.logs, ('u', 'ue', 1), 'radio', False, True)
        self.context.logs.flush()
        rows = (await self.read('logs', source='radio/ue'))['items']
        self.assertEqual([(r['text'], r['previous']) for r in rows], [('UE ready', True)])
