"""Real NativeAdaptiveRuntime via HTTP; only external receiver/QER/model ports are fixtures."""
import asyncio
import json
from types import SimpleNamespace
from uuid import uuid4

import httpx

from backend.onprem.agents.native_runtime import NativeAdaptiveRuntime
from backend.onprem.capacity.admission import CalibrationAdmission
from backend.onprem.capacity.promotion import PROFILE_ID, PROMOTION_SCOPE, VerifiedCapacityGrant
from backend.onprem.evidence.batch_receipts import BatchCheckpoint
from backend.onprem.runtime.ue import timestamp
from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
from test.api.scenario_ports import NetworkPort


def test_native_runtime_five_cycles_then_cancel(api, tmp_path):
    views, phases, restores = [], [], []

    class Model:
        model = 'external-fixture'
        def complete(self, **kwargs):
            phase = kwargs['phase']; phases.append(phase)
            view = json.loads(kwargs['messages'][0]['content'])
            if phase == 'plan':
                # The runtime must not count a Planner proposal as a verified cycle.
                lifecycle = api.context.scenario_schedule.lifecycle(api.context.round_ledger.current())
                assert lifecycle['cyclesCompleted'] == len(views)
                views.append(view)
                name, arguments = 'propose_policy', dict(action='hold', group_id=None, profile_id=None, reason='Fixture demand met')
            elif phase == 'precheck':
                name, arguments = 'validate_plan', {}
            elif phase == 'apply':
                name, arguments = 'confirm_validated_hold', {'validated_plan_ref': view['validated_plan_ref']}
            else:
                assert phase == 'postcheck'
                name, arguments = 'verify_effect', {}
            return {'response_id': uuid4().hex, 'calls': [dict(id=uuid4().hex, name=name, arguments=arguments)]}

    class Qer:
        def adapter(self, *_args):
            return SimpleNamespace(cleanup=lambda rid: restores.append(rid) or
                dict(roundId=rid, cleanupVerified=True, actions=[]))
        def native(self, snapshot):
            return dict(source='native-upf-qer', observedAt=timestamp(), sessions=[
                dict(supi=r['supi'], slice=r['slice'], sessionId=r['sessionId'], pfcpSeid=str(i), upf=r['upf'],
                     qers=[dict(id=i, pdrIds=[i], mbrKbps=dict(ul=2000, dl=2000))])
                for i, r in enumerate(snapshot['perUe'], 1)])
        def commissioning_scope(self, snapshot, _profiles):
            return dict(roundId=snapshot['roundId'], generation=snapshot['generation'])
        def capability(self, *_args):
            return dict(verified=True, proofId='external-qer-fixture')

    class Batch:
        enabled = True
        async def sample(self, snapshot, reserve, **_kwargs):
            owners = snapshot['perUe']; token = uuid4().hex
            jobs = [dict(key=uuid4().hex, supi=r['supi'], direction=d, generation=snapshot['generation'], ue_ip=r['ueIp'],
                session_id=r['sessionId'], ue_uid=r['podUid'], tun=r['tun'], upf_name=r['upf'],
                receiver_uid='fixture-receiver', endpoint='172.22.61.20', port=20000+i*2+(d=='dl'),
                duration=5, offered_kbps=100) for i, r in enumerate(owners) for d in ('ul','dl')]
            rates = {r['supi']: 100 for r in owners}
            reserve(token, owners, jobs, rates, sum(rates.values()))
            api.context.round_ledger.batch_checkpoint(snapshot['roundId'], snapshot['generation'], token, jobs,
                'native_preflight', dict.fromkeys(BatchCheckpoint.REQUIRED), raw={})
            reports = []
            for job in jobs:
                row = next(r for r in owners if r['supi'] == job['supi'])
                reports.append(await network.sample(dict(binding={**row, 'ip': row['ueIp'], 'generation': snapshot['generation']},
                    direction=job['direction'], receiver_uid=job['receiver_uid'], endpoint=job['endpoint'],
                    port=job['port'], duration=5, offered_mbps=.1)))
            await asyncio.sleep(.001)
            return dict(token=token, jobs=jobs, reports=reports, cleanupVerified=True)

    async def exercise():
        nonlocal network
        network = NetworkPort(); network.batch = Batch()
        runtime = NativeAdaptiveRuntime(None, Qer(), {'profile': dict(ul=2000, dl=2000)},
            tmp_path/'native.db', tmp_path/'memory.db', interval_seconds=0,
            role_models={role: Model() for role in ('planner', 'executor', 'validator')})
        grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, 'a'*64, 'b'*64, 'c'*64)
        coordinator = NativeRoundCoordinator(api.context.round_ledger, network, verified_max_ues=100,
            capacity_grant=grant, capacity_grant_reader=lambda: grant, adaptive_runtime=runtime,
            calibration=CalibrationAdmission(), poll_seconds=.001, setup_timeout=2, cleanup_timeout=2, result_seconds=0)
        api.context.round_coordinator = coordinator
        body = dict(requestId=uuid4().hex, baselineUes=0, strategy='ai',
                    events=dict(concert=2, typhoon=0, accident=0, medical=0, iot_surge=0))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url='http://fixture') as client:
            try:
                response = await client.post('/api/onprem/scenario-rounds', json=body)
                assert response.status_code == 202, response.text
                for _ in range(800):
                    current = (await client.get('/api/onprem/scenario-rounds/current?view=summary')).json()
                    if current['lifecycle']['evaluationState'] in {'completed','failed'}:
                        break
                    await asyncio.sleep(.005)
                assert current['lifecycle']['evaluationState'] == 'completed', (current.get('errors'), runtime.status(), phases, coordinator.ledger.current()['actions'][-3:])
                assert current['lifecycle']['cyclesCompleted'] == current['lifecycle']['cyclesAttempted'] == 5
                assert len(views) == 5 and phases == ['plan','precheck','apply','postcheck']*5
                assert current['stage'] == 'measuring_result' and restores == []
                assert all(v['resources']['cpu']['usage_cores'] is None for v in views)
                await client.post('/api/onprem/scenario-rounds/'+current['roundId']+'/cancel', json={})
                await asyncio.wait_for(coordinator.wait(), timeout=3)
                final = (await client.get('/api/onprem/scenario-rounds/current')).json()
                assert final['cleanupStatus'] == 'verified' and final['lifecycle']['resourceState'] == 'released'
                assert restores == [current['roundId']]
            finally:
                await coordinator.close()
    network = None
    asyncio.run(exercise())
