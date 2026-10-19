"""HTTP regression of five real graph cycles; external model/network are fixtures."""
import asyncio
from copy import deepcopy
import json
from types import SimpleNamespace
from uuid import uuid4

import httpx

from backend.onprem.agents.contracts import ScenarioContract
from backend.onprem.agents.graph import LangGraphAgentLoop
from backend.onprem.agents.memory import ValidatedMemory
from backend.onprem.agents.validator import ValidatorAgent
from backend.onprem.capacity.admission import CalibrationAdmission
from backend.onprem.capacity.promotion import PROFILE_ID, PROMOTION_SCOPE, VerifiedCapacityGrant
from backend.onprem.runtime.ue import timestamp
from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
from test.api.scenario_ports import ModelLoopPort, NetworkPort


BASE = '/api/onprem/scenario-rounds'


def test_five_graph_cycles_hold_scenario_until_explicit_cancel(api, tmp_path):
    phases, planner_views, graph_restores, native_restores = [], [], [], []

    class Network(NetworkPort):
        async def sample(self, job):
            await asyncio.sleep(.001)  # Let HTTP cancellation observe an active window.
            return await super().sample(job)

    class Runtime(ModelLoopPort):
        persistent = True

        async def run(self, coordinator):
            live = coordinator.ledger.current()
            contract = ScenarioContract(live['roundId'], live['allocation']['events'],
                'receivedUplinkMbps', 'increase', 5, 5, {'profile': {'ul': 2000, 'dl': 2000}})
            event_loop = asyncio.get_running_loop()

            class Observer:
                reads = 0
                def scenario_active(self):
                    return not coordinator._cancel.is_set()
                def read(self):
                    if self.reads:
                        asyncio.run_coroutine_threadsafe(coordinator._measure('measuring_result'), event_loop).result()
                    self.reads += 1
                    snapshot = coordinator.ledger.current()
                    return {**snapshot, 'scenarioActive': True, '_actuatorSnapshot': deepcopy(snapshot),
                        'perUe': [{**r, 'eventId': r['scenario'], 'requestedSlice': r['slice'],
                            'receivedUplinkMbps': .1, 'offeredUplinkMbps': .1, 'offeredDownlinkMbps': .1}
                            for r in snapshot['perUe']]}

            def qer(snapshot):
                return {'source': 'native-upf-qer', 'observedAt': timestamp(),
                    'sessions': [dict(supi=r['supi'], slice=r['slice'], sessionId=r['sessionId'],
                        pfcpSeid=str(i), upf=r['upf'], qers=[dict(id=i, pdrIds=[i], mbrKbps={'ul': 2000, 'dl': 2000})])
                        for i, r in enumerate(snapshot['perUe'], 1)]}

            class Model:
                model = 'external-fixture-no-api-calls'
                def complete(self, **kwargs):
                    phase = kwargs['phase']
                    view = json.loads(kwargs['messages'][0]['content'])
                    phases.append(phase)
                    if phase == 'plan':
                        planner_views.append(view)
                        name, args = 'propose_policy', dict(action='hold', group_id=None, profile_id=None, reason='Demand met')
                    elif phase == 'precheck':
                        name, args = 'validate_plan', {}
                    elif phase == 'apply':
                        name, args = 'confirm_validated_hold', {'validated_plan_ref': view['validated_plan_ref']}
                    else:
                        assert phase == 'postcheck'
                        name, args = 'verify_effect', {}
                    return {'response_id': uuid4().hex, 'calls': [{'id': uuid4().hex, 'name': name, 'arguments': args}]}

            memory = ValidatedMemory(tmp_path/'memory.db')
            loop = LangGraphAgentLoop(contract, Observer(),
                SimpleNamespace(restore=lambda rid: graph_restores.append(rid)), ValidatorAgent(contract, qer),
                memory, {role: Model() for role in ('planner', 'executor', 'validator')},
                checkpoint_path=tmp_path/'checkpoint.db', artifacts_path=tmp_path/'evidence.db',
                current_reader=coordinator.ledger.current, maximum_cycles=5, retain_on_completion=True)
            outcomes = await asyncio.to_thread(loop.run, round_id=live['roundId'], generation=live['generation'])
            assert len(outcomes) == len(memory.recent(contract)) == 5
            assert all(o['verificationKind'] == 'policy_maintained' for o in outcomes)
            assert loop.policy_retained and not loop.cleanup_verified and graph_restores == []
            return outcomes, None

    async def exercise():
        runtime = Runtime(tmp_path/'model.db', False)
        runtime.adapter.cleanup = lambda rid: (native_restores.append(rid) or
            {'roundId': rid, 'cleanupVerified': True, 'actions': []})
        grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, 'a'*64, 'b'*64, 'c'*64)
        coordinator = NativeRoundCoordinator(api.context.round_ledger, Network(), verified_max_ues=100,
            capacity_grant=grant, capacity_grant_reader=lambda: grant, adaptive_runtime=runtime,
            calibration=CalibrationAdmission(), poll_seconds=.001, setup_timeout=2, cleanup_timeout=2, result_seconds=0)
        api.context.round_coordinator = coordinator
        body = dict(requestId=uuid4().hex, baselineUes=0, strategy='ai',
                    events=dict(concert=2, typhoon=0, accident=0, medical=0, iot_surge=0))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url='http://fixture') as client:
            try:
                accepted = await client.post(BASE, json=body)
                assert accepted.status_code == 202, accepted.text
                rid = accepted.json()['roundId']
                for _ in range(1000):
                    current = (await client.get(BASE+'/current?view=summary')).json()
                    if current['lifecycle']['evaluationState'] in {'completed', 'failed'}:
                        break
                    await asyncio.sleep(.005)
                assert current['lifecycle']['cyclesCompleted'] == 5, current
                assert current['lifecycle']['scenarioState'] == 'running'
                assert current['lifecycle']['resourceState'] == 'held'
                assert current['stage'] == 'measuring_result' and not coordinator._task.done()
                assert native_restores == []
                windows = len([a for a in coordinator.ledger.current()['actions'] if a['kind'] == 'traffic_window'])
                for _ in range(100):
                    if len([a for a in coordinator.ledger.current()['actions'] if a['kind'] == 'traffic_window']) > windows:
                        break
                    await asyncio.sleep(.005)
                else:
                    raise AssertionError('Traffic stopped after evaluation completed')
                assert len(planner_views) == 5 and phases == ['plan','precheck','apply','postcheck']*5
                assert all(v['resources']['cpu']['usage_cores'] is None and
                           v['resources']['memory']['usage_bytes'] is None and
                           v['resources']['status'] == 'not_configured' for v in planner_views)
                assert all(v['last_decision'] is not None for v in planner_views[1:])
                cancelled = await client.post(BASE+'/'+rid+'/cancel', json={})
                assert cancelled.status_code == 202, cancelled.text
                await asyncio.wait_for(coordinator.wait(), timeout=3)
                final = (await client.get(BASE+'/current')).json()
                assert final['stage'] == 'completed' and final['cleanupStatus'] == 'verified'
                assert final['lifecycle']['resourceState'] == 'released'
                assert final['lifecycle']['evaluationState'] == 'completed'
                assert native_restores == [rid]
            finally:
                await coordinator.close()
    asyncio.run(exercise())
