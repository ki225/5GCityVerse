"""Persistent scenario contracts through HTTP; network execution is an external port."""
import asyncio
from copy import deepcopy

import httpx
import pytest
from starlette.testclient import TestClient

from backend.onprem.api.app import create_app
from backend.onprem.application.context import ApplicationContext
from backend.onprem.storage.rounds import RoundLedger


BASE = '/api/onprem/scenario-rounds'


def running(api, allocation):
    first = api.client.post(BASE, json=allocation)
    assert first.status_code == 202, first.text
    current = api.context.round_ledger.current()
    api.context.round_ledger.update(current['roundId'], current['sequence'],
                                    {'stage': 'measuring_result', 'generation': 1})
    return first.json()['roundId']


def next_request(allocation, name):
    return {**deepcopy(allocation), 'requestId': name}


def release(ledger):
    current = ledger.current()
    current = ledger.update(current['roundId'], current['sequence'],
        {'stage': 'cleaning', 'executionOutcome': 'passed', 'cleanupStatus': 'pending'})
    return ledger.complete(current['roundId'], current['sequence'], dict.fromkeys(
        ['trafficStopped','policiesAbsent','rulesRestored','uesReleased','podsAbsent'], True))


def test_preparing_rejects_new_submission_but_replay_is_idempotent(api, allocation):
    first = api.client.post(BASE, json=allocation)
    assert first.status_code == 202
    assert api.client.post(BASE, json=allocation).json()['roundId'] == first.json()['roundId']
    blocked = api.client.post(BASE, json=next_request(allocation, 'not-queued'))
    assert blocked.status_code == 409 and blocked.json()['error'] == 'ENVIRONMENT_PREPARING'
    assert api.client.get(BASE+'/queue').json()['entries'] == []


def test_queue_fifo_deduplication_immutable_payload_and_cancel(api, allocation):
    rid = running(api, allocation)
    second = next_request(allocation, 'second')
    a = api.client.post(BASE, json=second)
    b = api.client.post(BASE, json=next_request(allocation, 'third'))
    assert a.status_code == b.status_code == 202
    assert (a.json()['position'], b.json()['position']) == (1, 2)
    assert api.client.post(BASE, json=second).json()['queueId'] == a.json()['queueId']
    changed = {**second, 'baselineUes': 0}
    assert api.client.post(BASE, json=changed).status_code == 409
    assert len(api.coordinator.starts) == 1
    cancelled = api.client.post(BASE+'/queue/'+a.json()['queueId']+'/cancel')
    assert cancelled.status_code == 202 and cancelled.json()['status'] == 'cancelled'
    assert api.client.post(BASE+'/queue/'+a.json()['queueId']+'/cancel').status_code == 202
    assert api.client.get(BASE+'/queue').json()['entries'][0]['position'] == 1
    assert api.context.round_ledger.current()['roundId'] == rid
    assert api.client.get(BASE+'/queue?requestId=second').json()['configuration'] == second


def test_lifecycle_does_not_claim_release_or_refresh_native_sequence(api, allocation):
    rid = running(api, allocation)
    before = api.client.get(BASE+'/current?view=summary').json()
    api.context.scenario_schedule.patch_lifecycle(rid, evaluationState='completed', cyclesAttempted=5, cyclesCompleted=5)
    after = api.client.get(BASE+'/current?view=summary').json()
    assert after['sequence'] == before['sequence'] and after['observedAt'] == before['observedAt']
    assert after['lifecycle']['evaluationState'] == 'completed'
    assert after['lifecycle']['scenarioState'] == 'running'
    assert after['lifecycle']['resourceState'] == 'held'
    assert after['lifecycle']['cyclesCompleted'] == after['lifecycle']['maximumCycles'] == 5
    assert after['cleanupStatus'] != 'verified'
    assert after['lifecycle']['revision'] > before['lifecycle']['revision']


def test_queue_survives_store_reopen_without_running_lifespan(api, allocation):
    running(api, allocation)
    queued = api.client.post(BASE, json=next_request(allocation, 'persisted')).json()
    ledger = RoundLedger(api.context.settings.round_state_file)
    context = ApplicationContext(api.context.settings, ue_controller=api.ue, city_service=api.city,
                                 round_ledger=ledger, coordinator=api.coordinator)
    context.policy_quarantine_registry = api.context.policy_quarantine_registry
    client = TestClient(create_app(context=context))
    try:
        recovered = client.get(BASE+'/queue').json()['entries']
        assert len(recovered) == 1 and recovered[0]['queueId'] == queued['queueId']
        replay = client.post(BASE, json=next_request(allocation, 'persisted'))
        assert replay.status_code == 202 and replay.json()['queueId'] == queued['queueId']
        release(ledger)
        async def resume():
            await context.scenario_scheduler.start()
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(context=context)), base_url='http://fixture') as http:
                    for _ in range(100):
                        receipt = (await http.get(BASE+'/queue?requestId=persisted')).json()
                        if receipt['status'] == 'active':
                            break
                        await asyncio.sleep(.005)
                    assert receipt['status'] == 'active' and receipt['queueId'] == queued['queueId']
                    assert ledger.current()['requestId'] == 'persisted'
            finally:
                await context.scenario_scheduler.close()
        asyncio.run(resume())
    finally:
        client.close()


def test_fifo_waits_for_evaluation_then_verified_release(api, allocation):
    async def exercise():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url='http://fixture') as client:
            first = (await client.post(BASE, json=allocation)).json()
            current = api.context.round_ledger.current()
            api.context.round_ledger.update(current['roundId'], current['sequence'], {'stage': 'measuring_result', 'generation': 1})
            queued = (await client.post(BASE, json=next_request(allocation, 'handoff'))).json()
            await api.context.scenario_scheduler.tick()
            assert len(api.coordinator.starts) == 1 and api.coordinator.cancels == []
            api.context.scenario_schedule.patch_lifecycle(first['roundId'], evaluationState='completed', cyclesAttempted=5, cyclesCompleted=5)
            await api.context.scenario_scheduler.tick()
            assert api.coordinator.cancels == [first['roundId']]
            assert len(api.coordinator.starts) == 1
            release(api.context.round_ledger)
            await api.context.scenario_scheduler.tick()
            assert len(api.coordinator.starts) == 2
            result = (await client.get(BASE+'/queue?requestId=handoff')).json()
            assert result['status'] == 'active' and result['queueId'] == queued['queueId']
            assert api.context.round_ledger.current()['requestId'] == 'handoff'
    asyncio.run(exercise())


@pytest.mark.parametrize('reserved', [False, True])
def test_restart_reconciles_claim_before_redispatch(api, allocation, reserved):
    receipt = api.context.scenario_schedule.enqueue(allocation)
    api.context.scenario_schedule.transition(receipt['queueId'], 'dispatching', expected={'queued'})
    if reserved:
        api.context.round_ledger.reserve(allocation, baseline_verified=True,
            capabilities={'start': True, 'aiPolicy': True, 'staticPolicy': False})
    from backend.onprem.storage.scenario_queue import ScenarioScheduleRepository
    reopened = ScenarioScheduleRepository(RoundLedger(api.context.settings.round_state_file))
    reopened.recover_dispatches()
    recovered = api.client.get(BASE+'/queue?requestId='+allocation['requestId']).json()
    assert recovered['status'] == ('active' if reserved else 'queued')
    assert recovered['queueId'] == receipt['queueId']
    assert api.coordinator.starts == []  # Recovery never duplicates a native start.


def test_concurrent_submission_retries_create_one_queue_entry(api, allocation):
    running(api, allocation)
    async def exercise():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url='http://fixture') as client:
            responses = await asyncio.gather(*(client.post(BASE, json=next_request(allocation, 'concurrent')) for _ in range(8)))
            assert all(r.status_code == 202 for r in responses)
            assert len({r.json()['queueId'] for r in responses}) == 1
            assert len((await client.get(BASE+'/queue')).json()['entries']) == 1
    asyncio.run(exercise())


def test_releasing_rejects_submission_and_active_queue_cancel(api, allocation):
    rid = running(api, allocation)
    active = api.client.get(BASE+'/queue?requestId='+allocation['requestId']).json()
    assert api.client.post(BASE+'/queue/'+active['queueId']+'/cancel').status_code == 409
    current = api.context.round_ledger.current()
    api.context.round_ledger.update(rid, current['sequence'], {'stage': 'cleaning'})
    rejected = api.client.post(BASE, json=next_request(allocation, 'during-release'))
    assert rejected.status_code == 409 and rejected.json()['error'] == 'ENVIRONMENT_PREPARING'
    state = api.client.get(BASE+'/current').json()['lifecycle']
    assert state['scenarioState'] == 'stopping' and state['resourceState'] == 'releasing'
    assert not state['canSubmitEvaluation']


@pytest.mark.parametrize('mode', ['available', 'missing', 'stale', 'recycled', 'partial'])
def test_planner_resource_snapshot_via_readonly_api(api, allocation, mode):
    rid = running(api, allocation)
    from backend.onprem.runtime.ue import timestamp
    from types import SimpleNamespace
    import time
    stamp = timestamp(time.time() - (180 if mode == 'stale' else 0))
    class Driver:
        namespace = 'fixture-onprem'
        def kubectl(self, *args):
            if mode == 'missing':
                raise LookupError('not_configured')
            if '--raw' in args:
                return {'items':[{'metadata':{'name':'upf-embb','uid':'old-pod' if mode == 'recycled' else 'fixture'},'timestamp':stamp,'window':'15s',
                                  'containers':[{'name':'upf','usage':{'cpu':'250m','memory':None if mode == 'partial' else '1Mi'}}]}]}
            return {'items':[{'metadata':{'name':'upf-embb','uid':'fixture','creationTimestamp':timestamp(time.time()-100),
                                         'labels':{'app':'upf-embb'}},
                              'spec':{'containers':[{'name':'upf','resources':{'requests':{'cpu':'100m','memory':'1Mi'},
                                                                          'limits':{'cpu':'1','memory':'2Mi'}}}]},
                              'status':{'phase':'Running'}}]}
    api.coordinator.adaptive_runtime = SimpleNamespace(qer_provider=SimpleNamespace(driver=Driver()))
    response = api.client.get(BASE+'/'+rid+'/resources')
    assert response.status_code == 200
    resources = response.json()['resources']
    if mode == 'available':
        assert resources['cpu']['usage_cores'] == .25
        assert resources['memory']['usage_bytes'] == 1048576
        assert resources['workloads'][0]['cpu_limit_cores'] == 1
        assert resources['workloads'][0]['memory_limit_bytes'] == 2097152
    elif mode == 'partial':
        assert resources['cpu']['usage_cores'] == .25 and resources['memory']['usage_bytes'] is None
        assert resources['status'] == 'partial' and 'memory_usage_bytes' in resources['missing_fields']
    else:
        assert resources['status'] in {'unavailable', 'not_configured', 'stale', 'partial'}
        assert resources['cpu']['usage_cores'] is None and resources['memory']['usage_bytes'] is None
