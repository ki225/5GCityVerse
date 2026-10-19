"""Exercise postcheck tools through round HTTP lifecycle with external model/QER fixtures."""
import asyncio
from copy import deepcopy
from datetime import datetime, timezone
from types import SimpleNamespace
import time
from uuid import uuid4

import httpx
import pytest

from backend.onprem.agents.contracts import AgentLoopBlocked, ScenarioContract, _digest
from backend.onprem.agents.graph import LangGraphAgentLoop
from backend.onprem.agents.persistence import GraphArtifacts
from backend.onprem.agents.validator import ValidatorAgent
from backend.onprem.capacity.admission import CalibrationAdmission
from backend.onprem.capacity.promotion import PROFILE_ID, PROMOTION_SCOPE, VerifiedCapacityGrant
from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
from test.api.test_scenario_lifecycle_api import NetworkPort, ModelLoopPort


@pytest.mark.parametrize('fault,reason,calls', [
    (None,'model.stage_declined',2),
    ('scope','graph.native_fence_changed',1),
    ('qer_stale','Native QER evidence is unavailable or stale',1),
])
@pytest.mark.parametrize('fresh_hold',[False,True])
def test_postcheck_accepts_sealed_old_traffic_only_with_fresh_qer_and_same_live_scope(api,tmp_path,fault,reason,calls,fresh_hold):
    seen=[]
    class ExternalModel:
        model='external-model-fixture'
        calls=0
        def complete(self,**_kwargs):
            self.calls+=1
            name='read_native_qer' if self.calls==1 else 'decline_stage'
            args={} if self.calls==1 else {'reason':'insufficient_budget'}
            return {'response_id':f'external-response-{self.calls}',
                    'calls':[{'id':str(self.calls),'name':name,'arguments':args}]}
    model=ExternalModel()
    class RuntimePort(ModelLoopPort):
        async def run(self,coordinator):
            live=coordinator.ledger.current()
            now=time.time()
            contract=ScenarioContract(live['roundId'],live['allocation']['events'],'receivedUplinkMbps','increase',5,5,
                                      {'profile':{'ul':2000,'dl':2000}},maximum_evidence_age_seconds=30)
            rows=[dict(supi=r['supi'],eventId='concert',slice='embb',requestedSlice='embb',
                       receivedUplinkMbps=.05,offeredUplinkMbps=.1,offeredDownlinkMbps=.1) for r in live['perUe']]
            before=dict(roundId=live['roundId'],generation=live['generation'],sequence=live['sequence'],
                        policyRevision=live['policyRevision'],observedAt=datetime.fromtimestamp(now-46,timezone.utc).isoformat(),
                        perUe=rows,_actuatorSnapshot=deepcopy(live))
            if fault=='scope':before['_actuatorSnapshot']['generation']+=1
            def qer_reader(_snapshot):
                return {'source':'native-upf-qer','observedAt':now-60 if fault=='qer_stale' else time.time(),
                        'sessions':[dict(supi=r['supi'],slice='embb',sessionId=str(i),pfcpSeid=str(i),upf='upf-embb',
                            qers=[dict(id=i,pdrIds=[i],mbrKbps={'ul':2000,'dl':2000})]) for i,r in enumerate(rows,1)]}
            loop=LangGraphAgentLoop(contract,SimpleNamespace(scenario_active=lambda:True),None,
                ValidatorAgent(contract,qer_reader),None,dict(planner=model,executor=model,validator=model),
                checkpoint_path=tmp_path/'postcheck.db',artifacts_path=self.journal_path.with_name(self.journal_path.stem+'.graph-evidence.db'),
                current_reader=coordinator.ledger.current)
            loop.artifacts=GraphArtifacts(loop.artifacts_path,f"{live['roundId']}:{live['generation']}")
            before_ref=loop.artifacts.put('observation',before)
            seal=dict(schema='cityverse.validated-traffic-before/v1',before_ref=before_ref,round_id=before['roundId'],
                      generation=before['generation'],sequence=before['sequence'],rows_digest=_digest(rows),validated_at=now-45)
            action_ref=loop.artifacts.put('action',dict(before_ref=before_ref,before_seal=seal,receipt={},selected={},qer_before={}))
            state=dict(before_ref=before_ref,validated_ref=loop.artifacts.put('validation',
                {'fresh_hold':fresh_hold,'hold_seal':seal}))
            if not fresh_hold:state['action_ref']=action_ref
            try:await asyncio.to_thread(loop._postcheck,state)
            except AgentLoopBlocked as exc:
                seen.append(str(exc));raise
            raise AssertionError('Fixture model must decline after the read')
    async def exercise():
        network=NetworkPort()
        runtime=RuntimePort(tmp_path/'external-qer.db',False)
        grant=VerifiedCapacityGrant(100,PROFILE_ID,PROMOTION_SCOPE,'a'*64,'b'*64,'c'*64)
        coordinator=NativeRoundCoordinator(api.context.round_ledger,network,verified_max_ues=100,capacity_grant=grant,
            capacity_grant_reader=lambda:grant,adaptive_runtime=runtime,calibration=CalibrationAdmission(),
            poll_seconds=.001,setup_timeout=1,cleanup_timeout=1,result_seconds=0)
        api.context.round_coordinator=coordinator
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app),base_url='http://fixture') as client:
            response=await client.post('/api/onprem/scenario-rounds',json=dict(requestId=str(uuid4()),baselineUes=0,
                events=dict(concert=2,typhoon=0,accident=0,medical=0,iot_surge=0),strategy='ai'))
            assert response.status_code==202,response.text
            await coordinator.wait()
            current=(await client.get('/api/onprem/scenario-rounds/current')).json()
            assert current['executionOutcome']=='failed' and current['cleanupStatus']=='verified'
            assert seen==[reason] and model.calls==calls
            events=(await client.get(f"/api/onprem/scenario-rounds/{current['roundId']}/events")).json()['events']
            if fault is None:
                assert any(e.get('code')=='model.stage_declined.insufficient_budget' for e in events)
    asyncio.run(exercise())
