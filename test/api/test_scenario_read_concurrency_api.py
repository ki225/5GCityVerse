"""HTTP progress must remain available while complete evidence is assembled."""
import asyncio
from threading import Event

import httpx
import pytest

from backend.onprem.api import controllers
from backend.onprem.capacity.admission import CalibrationAdmission
from backend.onprem.capacity.promotion import PROFILE_ID, PROMOTION_SCOPE, VerifiedCapacityGrant
from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
from test.api.test_scenario_lifecycle_api import ModelLoopPort, NetworkPort


@pytest.mark.parametrize('blocked_phase', ['hydrate', 'serialize'])
def test_summary_api_remains_available_during_complete_evidence_read(api, monkeypatch, blocked_phase):
    started, release = Event(), Event()
    ledger = api.context.round_ledger
    original_read, original_response = ledger.current, controllers.JSONResponse

    def full_read():
        if blocked_phase == 'hydrate':
            started.set()
            assert release.wait(3), 'Summary HTTP request could not run during evidence hydration'
        return {**original_read(), 'serializationProbe': True}

    def response(value, *args, **kwargs):
        if blocked_phase == 'serialize' and value.get('serializationProbe') is True:
            started.set()
            assert release.wait(3), 'Summary HTTP request could not run during JSON serialization'
        return original_response(value, *args, **kwargs)

    monkeypatch.setattr(ledger, 'current', full_read)
    monkeypatch.setattr(controllers, 'JSONResponse', response)
    grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, 'a' * 64, 'b' * 64, 'c' * 64)
    coordinator = NativeRoundCoordinator(ledger, NetworkPort(), verified_max_ues=100,
        capacity_grant=grant, capacity_grant_reader=lambda: grant, calibration=CalibrationAdmission(),
        adaptive_runtime=ModelLoopPort(api.context.settings.state_file.parent / 'read-concurrency.sqlite3', False))
    api.context.round_coordinator = coordinator

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url='http://fixture') as client:
            full = asyncio.create_task(client.get('/api/onprem/scenario-rounds/current'))
            try:
                assert await asyncio.to_thread(started.wait, 2)
                summary = await client.get('/api/onprem/scenario-rounds/current?view=summary')
                assert summary.status_code == 200
                assert not full.done(), 'Complete read blocked the event loop before summary was served'
                assert summary.json()['roundId'] is None
            finally:
                release.set()
                completed = await full
            assert completed.status_code == 200
            assert completed.json()['serializationProbe'] is True
    asyncio.run(exercise())


@pytest.mark.parametrize('phase',['outcomes','cleanup_begin','cleanup_receipt','complete'])
def test_summary_api_remains_available_during_result_and_cleanup_writes(api,monkeypatch,phase):
    """Hold the real lifecycle write; HTTP progress must respond before release."""
    started,release,blocked=Event(),Event(),Event()
    ledger=api.context.round_ledger
    update,complete=ledger.update,ledger.complete
    intercepted=False
    def pause():
        nonlocal intercepted
        if not intercepted:
            intercepted=True;started.set()
            if not release.wait(2):blocked.set()
    def write(rid,sequence,patch):
        actions=patch.get('actions',[])
        if ((phase=='outcomes' and any(a.get('kind')=='adaptive_ai_outcomes' for a in actions))
                or (phase=='cleanup_begin' and patch.get('stage')=='cleaning')
                or (phase=='cleanup_receipt' and any(a.get('kind')=='adaptive_qer_cleanup'
                    and a.get('cleanupVerified') is True for a in actions))):pause()
        return update(rid,sequence,patch)
    def finish(*args):
        if phase=='complete':pause()
        return complete(*args)
    monkeypatch.setattr(ledger,'update',write)
    monkeypatch.setattr(ledger,'complete',finish)
    grant=VerifiedCapacityGrant(100,PROFILE_ID,PROMOTION_SCOPE,'a'*64,'b'*64,'c'*64)
    coordinator=NativeRoundCoordinator(ledger,NetworkPort(),verified_max_ues=100,
        capacity_grant=grant,capacity_grant_reader=lambda:grant,calibration=CalibrationAdmission(),
        adaptive_runtime=ModelLoopPort(api.context.settings.state_file.parent/'write-concurrency.sqlite3',False),
        poll_seconds=.005,setup_timeout=2,cleanup_timeout=5,result_seconds=0)
    api.context.round_coordinator=coordinator
    async def exercise():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app),base_url='http://fixture') as client:
            try:
                response=await client.post('/api/onprem/scenario-rounds',json=dict(requestId='write-'+phase,
                    baselineUes=0,strategy='ai',events=dict(concert=1,typhoon=0,accident=0,medical=0,iot_surge=0)))
                assert response.status_code==202
                assert await asyncio.to_thread(started.wait,3)
                progress=await client.get('/api/onprem/scenario-rounds/current?view=summary')
                assert progress.status_code==200
                assert progress.json()['roundId']==response.json()['roundId']
                assert not blocked.is_set(),'Synchronous lifecycle write blocked the summary HTTP request'
            finally:
                release.set()
                await coordinator.wait()
                await coordinator.close()
            result=(await client.get('/api/onprem/scenario-rounds/current')).json()
            assert result['executionOutcome']=='passed' and result['cleanupStatus']=='verified'
    asyncio.run(exercise())
