"""HTTP rounds resume a validated postcheck checkpoint into real graph learning."""
import asyncio,sqlite3,time
from contextlib import closing
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from langgraph.checkpoint.sqlite import SqliteSaver

from backend.onprem.agents.contracts import ScenarioContract
from backend.onprem.agents.graph import LangGraphAgentLoop
from backend.onprem.agents.memory import ValidatedMemory
from backend.onprem.agents.persistence import GraphArtifacts
from backend.onprem.capacity.admission import CalibrationAdmission
from backend.onprem.capacity.promotion import PROFILE_ID,PROMOTION_SCOPE,VerifiedCapacityGrant
from backend.onprem.runtime.ue import timestamp
from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
from test.api.test_scenario_lifecycle_api import NetworkPort,ModelLoopPort


@pytest.mark.parametrize('reason,cycle,error_code,outcomes,expected', [
    ('cycle_limit_reached',1,'',[{'iteration':0}],'Three LLM role'),
    ('cycle_limit_reached',0,'',[],'LangGraph round'),
    ('cycle_limit_reached',1,'',[],'LangGraph round'),
    ('cycle_limit_reached',1,'graph.external_failed',[{'iteration':0}],'LangGraph round'),
    ('cycle_budget_exhausted',1,'',[{'iteration':0}],'LangGraph round'),
])
def test_http_round_verifier_recognizes_completed_cycle_without_bypassing_role_proof(
        api,reason,cycle,error_code,outcomes,expected):
    from test.api.native_shard_receipts import publish_clocked_round
    from scripts.onprem.verify_ai100_e2e import verify_graph_evidence
    rid=publish_clocked_round(api.context.round_ledger)
    response=api.client.get('/api/onprem/scenario-rounds/current')
    assert response.status_code==200 and response.json()['roundId']==rid
    result=response.json()
    graph={'state':dict(thread_id=f"{rid}:{result['generation']}",phase='completed',
        contract_digest='external-fixture-contract',stop_reason=reason,cycle=cycle,error_code=error_code),
        'outcomes':outcomes,'events':[]}
    with pytest.raises(ValueError,match=expected):
        verify_graph_evidence(result,[],graph)


@pytest.mark.parametrize('maximum,cycle,prior_error',[
    pytest.param(1,0,False,id='one_cycle_complete'),
    pytest.param(2,1,False,id='last_cycle_complete'),
    pytest.param(2,0,False,id='below_limit_then_scenario_end'),
    pytest.param(1,0,True,id='prior_error_still_failed')])
def test_completed_cycle_routes_to_cleanup_without_erasing_errors(api,tmp_path,maximum,cycle,prior_error):
    captured=[];restores=[];memory=ValidatedMemory(tmp_path/'memory.db')
    class Runtime(ModelLoopPort):
        async def run(self,coordinator):
            live=coordinator.ledger.current()
            contract=ScenarioContract(live['roundId'],live['allocation']['events'],'receivedUplinkMbps','increase',5,5,{'profile':{'ul':2000,'dl':2000}})
            # Only external execution is a port: checkpointing, learning,
            # graph conditional edges, memory and coordinator are real.
            loop=LangGraphAgentLoop(contract,SimpleNamespace(scenario_active=lambda:False),
                SimpleNamespace(restore=lambda rid:restores.append(rid)),SimpleNamespace(),memory,
                {role:SimpleNamespace() for role in ('planner','executor','validator')},
                checkpoint_path=tmp_path/'checkpoint.db',artifacts_path=tmp_path/'evidence.db',maximum_cycles=maximum)
            thread=f"{live['roundId']}:{live['generation']}"
            artifacts=GraphArtifacts(loop.artifacts_path,thread)
            before={**live,'observedAt':timestamp()}
            before_ref=artifacts.put('observation',before)
            plan=artifacts.put('plan',{'action':'apply','response_id':'external-model-fixture-response','reason':'validated fixture plan'})
            action=artifacts.put('action',{'selected':{'id':'external-candidate'},'before_ref':before_ref,'receipt':{'id':'external-action'}})
            verdict=artifacts.put('verdict',{'outcome':'effect_verified','improvement_percent':25.0,'after_ref':before_ref,'restore':False})
            for earlier in range(cycle):
                memory.record(contract,earlier,before,'external-candidate','effect_verified',25.0,'external-model-fixture-response',now=time.time())
                artifacts.outcome(earlier,{'iteration':earlier,'candidateId':'external-candidate','outcome':'effect_verified',
                    'improvementPercent':25.0,'responseId':'external-model-fixture-response','actionRef':action})
            state={'thread_id':thread,'contract_digest':loop.execution_digest,'cycle':cycle,'changes':1,'last_change':0,
                'active_ref':action,'action_ref':action,'before_ref':before_ref,'after_ref':before_ref,
                'validated_ref':artifacts.put('validated',{}),'plan_ref':plan,'verification_ref':verdict,
                'route':'learn','phase':'learn','error_code':'graph.external_fixture_failed' if prior_error else ''}
            config={'configurable':{'thread_id':thread}}
            with closing(sqlite3.connect(loop.checkpoint_path,check_same_thread=False)) as connection:
                graph=loop.build(SqliteSaver(connection));graph.update_state(config,state,as_node='postcheck')
            try:
                outcomes=await asyncio.to_thread(loop.run,round_id=live['roundId'],generation=live['generation'])
                with closing(sqlite3.connect(loop.checkpoint_path,check_same_thread=False)) as connection:
                    final=loop.build(SqliteSaver(connection)).get_state(config)
                assert not final.next and final.values['phase']=='completed'
                reason='cycle_limit_reached' if cycle+1>=maximum else 'scenario_ended'
                assert final.values['stop_reason']==reason and not final.values.get('error_code')
                assert final.values['cycle']==cycle+1
                assert len(outcomes)==cycle+1 and all(o['outcome']=='effect_verified' for o in outcomes)
                assert len(memory.recent(contract))==cycle+1
                assert loop.cleanup_verified is True
                captured.append(True)
                return outcomes,None
            finally:
                assert restores==[live['roundId']]
    async def exercise():
        network=NetworkPort();runtime=Runtime(tmp_path/'model.db',False)
        grant=VerifiedCapacityGrant(100,PROFILE_ID,PROMOTION_SCOPE,'a'*64,'b'*64,'c'*64)
        coordinator=NativeRoundCoordinator(api.context.round_ledger,network,verified_max_ues=100,
            capacity_grant=grant,capacity_grant_reader=lambda:grant,adaptive_runtime=runtime,
            calibration=CalibrationAdmission(),poll_seconds=.001,setup_timeout=1,cleanup_timeout=1,result_seconds=0)
        api.context.round_coordinator=coordinator
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app),base_url='http://fixture') as client:
            response=await client.post('/api/onprem/scenario-rounds',json=dict(requestId=str(uuid4()),baselineUes=0,
                strategy='ai',events=dict(concert=2,typhoon=0,accident=0,medical=0,iot_surge=0)))
            assert response.status_code==202
            await coordinator.wait()
            current=(await client.get('/api/onprem/scenario-rounds/current')).json()
            assert current['executionOutcome']==('failed' if prior_error else 'passed')
            assert current['cleanupStatus']=='verified' and captured==([] if prior_error else [True])
        await coordinator.close()
    asyncio.run(exercise())
