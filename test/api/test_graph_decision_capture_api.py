"""Round API with real graph capture/precheck/apply; external model and QER ports."""
import asyncio
from copy import deepcopy
from datetime import datetime,timezone
from types import SimpleNamespace
import time
from uuid import uuid4

import httpx
import pytest

from backend.onprem.agents.contracts import AgentLoopBlocked,ScenarioContract
from backend.onprem.agents.graph import LangGraphAgentLoop
from backend.onprem.agents.persistence import GraphArtifacts
from backend.onprem.agents.validator import ValidatorAgent
from backend.onprem.capacity.admission import CalibrationAdmission
from backend.onprem.capacity.promotion import PROFILE_ID,PROMOTION_SCOPE,VerifiedCapacityGrant
from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
from test.api.test_scenario_lifecycle_api import NetworkPort,ModelLoopPort


@pytest.mark.parametrize('fault',[None,'hold','live_scope','qer_stale','capture_stale','seal_changed'])
def test_delayed_model_uses_captured_baseline_but_fresh_live_authority(api,tmp_path,fault):
    seen=[];writes=[];native_reads=[]
    class Runtime(ModelLoopPort):
        async def run(self,coordinator):
            live=coordinator.ledger.current();clock=[time.time()]
            contract=ScenarioContract(live['roundId'],live['allocation']['events'],'receivedUplinkMbps','increase',5,5,
                {'profile':{'ul':2000,'dl':2000}},maximum_evidence_age_seconds=30)
            rows=[dict(supi=r['supi'],eventId='concert',slice='embb',requestedSlice='embb',
                receivedUplinkMbps=.05,offeredUplinkMbps=.1,offeredDownlinkMbps=.1) for r in live['perUe']]
            before=dict(roundId=live['roundId'],generation=live['generation'],sequence=live['sequence'],
                policyRevision=live['policyRevision'],observedAt=datetime.fromtimestamp(clock[0]-(60 if fault=='capture_stale' else 0),timezone.utc).isoformat(),
                perUe=rows,_actuatorSnapshot=deepcopy(live))
            def qer(_snapshot):
                native_reads.append(clock[0])
                return dict(source='native-upf-qer',observedAt=clock[0]-(60 if fault=='qer_stale' else 0),
                    sessions=[dict(supi=r['supi'],slice='embb',sessionId=str(i),pfcpSeid=str(i),upf='upf-embb',
                    qers=[dict(id=i,pdrIds=[i],mbrKbps={'ul':2000 if writes and i==1 else 50,
                                                      'dl':2000 if writes and i==1 else 50})]) for i,r in enumerate(rows,1)])
            class Model:
                model='external-model-fixture'
                def __init__(self,tools):self.tools=iter(tools)
                def complete(self,**_kwargs):
                    name,args=next(self.tools)
                    return {'response_id':'external-'+uuid4().hex,'calls':[{'id':uuid4().hex,'name':name,'arguments':args}]}
            validator_model=Model([('check_round_scope',{}),('check_observation_freshness',{}),('read_native_qer',{}),('validate_plan',{})])
            def execute(_before,selected,**_kwargs):
                writes.append(selected)
                return dict(state='installed',installed=True,eventId='concert',profileId='profile',
                    treatmentSupis=selected['treatmentSupis'],holdoutSupis=selected['holdoutSupis'])
            loop=LangGraphAgentLoop(contract,SimpleNamespace(scenario_active=lambda:True,can_start_policy=lambda:True),
                SimpleNamespace(apply=execute),ValidatorAgent(contract,qer,clock=lambda:clock[0]),None,
                dict(planner=validator_model,validator=validator_model,executor=validator_model),
                checkpoint_path=tmp_path/'capture-checkpoint.db',artifacts_path=tmp_path/'capture-evidence.db',
                current_reader=coordinator.ledger.current,clock=lambda:clock[0])
            loop.artifacts=GraphArtifacts(loop.artifacts_path,f"{live['roundId']}:{live['generation']}")
            try:
                state=loop._capture_before(before)
                if fault=='seal_changed':
                    seal=loop.artifacts.get(state['before_seal_ref']);seal['rows_digest']='a'*64
                    state['before_seal_ref']=loop.artifacts.put('observation_seal',seal)
                clock[0]+=45  # Model latency exceeds the traffic freshness limit.
                if fault=='live_scope':
                    changed=deepcopy(live);changed['generation']+=1;loop.current_reader=lambda:changed
                state.update(cycle=0,thread_id=f"{live['roundId']}:{live['generation']}",plan_ref=loop.artifacts.put('plan',
                    dict(action='hold' if fault=='hold' else 'apply',group_id=None if fault=='hold' else 'concert',
                         profile_id=None if fault=='hold' else 'profile',reason='external fixture proposal',response_id='external-planner-response')))
                state.update(await asyncio.to_thread(loop._precheck,state))
                assert fault in {None,'hold'}
                if fault=='hold':
                    loop.models['executor']=Model([('confirm_validated_hold',{'validated_plan_ref':state['validated_ref']})])
                    await asyncio.to_thread(loop._confirm_hold,state)
                else:
                    for _ in range(2):
                        loop.models['executor']=Model([('apply_validated_plan',{'validated_plan_ref':state['validated_ref']})])
                        await asyncio.to_thread(loop._apply,state)
                    assert len(writes)==1  # Durable operation reuse never sends again.
                raise AgentLoopBlocked('fixture.checked_then_stop')
            except AgentLoopBlocked as exc:
                seen.append(str(exc));raise
    async def exercise():
        network=NetworkPort();runtime=Runtime(tmp_path/'model.db',False)
        grant=VerifiedCapacityGrant(100,PROFILE_ID,PROMOTION_SCOPE,'a'*64,'b'*64,'c'*64)
        coordinator=NativeRoundCoordinator(api.context.round_ledger,network,verified_max_ues=100,capacity_grant=grant,
            capacity_grant_reader=lambda:grant,adaptive_runtime=runtime,calibration=CalibrationAdmission(),
            poll_seconds=.001,setup_timeout=1,cleanup_timeout=1,result_seconds=0)
        api.context.round_coordinator=coordinator
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app),base_url='http://fixture') as client:
            response=await client.post('/api/onprem/scenario-rounds',json=dict(requestId=str(uuid4()),baselineUes=0,
                events=dict(concert=2,typhoon=0,accident=0,medical=0,iot_surge=0),strategy='ai'))
            assert response.status_code==202
            await coordinator.wait()
            current=(await client.get('/api/onprem/scenario-rounds/current')).json()
            assert current['executionOutcome']=='failed' and current['cleanupStatus']=='verified'
            assert len(writes)==(0 if fault else 1)
            expected={None:'fixture.checked_then_stop','hold':'fixture.checked_then_stop','live_scope':'graph.native_fence_changed',
                'qer_stale':'Native QER evidence is unavailable or stale','capture_stale':'Native observation is stale or incomplete',
                'seal_changed':'graph.hold_before_seal_invalid'}
            assert seen==[expected[fault]]
            if fault in {None,'hold'}:assert len(native_reads)>=2
        await coordinator.close()
    asyncio.run(exercise())
