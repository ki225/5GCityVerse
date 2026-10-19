"""Real SQLite contention and UE observation loop, verified through HTTP status."""
import asyncio,sqlite3
from contextlib import closing
from types import SimpleNamespace

import httpx
import pytest

from backend.onprem.runtime.ue import EvidenceVerifier,SOURCES,timestamp


@pytest.mark.parametrize('mode',['reserved_writer','busy_then_release','non_busy_error'])
def test_ue_observation_survives_only_transient_ledger_contention(api,allocation,monkeypatch,mode):
    monkeypatch.setenv('CITYVERSE_ONPREM_EVIDENCE_MODE','native')
    controller=api.ue.real_reader
    controller.poll_seconds=.005
    controller.verifier=EvidenceVerifier(stable_seconds=0)
    api.context.ue_controller=controller
    observations=[];guard_calls=[]
    def observe(generation):
        stamp=timestamp();observations.append(stamp)
        return {'generation':generation,'observedAt':stamp,'ues':[],
            'sources':{name:{'available':True,'source':'external-fixture-'+name,'observedAt':stamp} for name in SOURCES}}
    controller.adapter=SimpleNamespace(observe=observe)
    holder=sqlite3.connect(api.context.round_ledger.path)
    if mode=='reserved_writer':
        holder.execute('BEGIN IMMEDIATE')
        controller.startup_quarantine_check=api.context.round_ledger.has_pending_maintenance
    else:
        if mode=='busy_then_release':holder.execute('BEGIN EXCLUSIVE')
        def guard():
            guard_calls.append(True)
            with closing(sqlite3.connect(api.context.round_ledger.path,timeout=.01)) as db:
                db.execute('SELECT * FROM missing_table' if mode=='non_busy_error' else 'SELECT 1 FROM rounds').fetchall()
            return api.context.round_ledger.has_pending_maintenance()
        controller.startup_quarantine_check=guard
    async def wait_until(predicate):
        async with asyncio.timeout(2):
            while not predicate():await asyncio.sleep(.005)
    async def exercise():
        stop=asyncio.Event();broadcasts=[]
        async def broadcast(value):broadcasts.append(value)
        task=asyncio.create_task(controller.run(broadcast,stop=stop))
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app),base_url='http://fixture') as client:
                if mode=='non_busy_error':
                    await wait_until(task.done)
                    with pytest.raises(sqlite3.OperationalError,match='missing_table'):await task
                    assert observations==[] and broadcasts==[]
                    assert (await client.get('/api/onprem/ue')).json()['observedAt'] is None
                    return
                if mode=='busy_then_release':
                    await wait_until(lambda:len(guard_calls)>=2)
                    assert not task.done() and observations==[] and broadcasts==[]
                    assert (await client.get('/api/onprem/ue')).json()['observedAt'] is None
                else:
                    await wait_until(lambda:bool(broadcasts))
                    assert not task.done()  # A RESERVED writer does not block this read.
                holder.rollback()
                await wait_until(lambda:bool(broadcasts))
                status=(await client.get('/api/onprem/ue')).json()
                assert status['status']=='stopped' and status['observedAt'] in observations
                assert status['registered']==status['pduEstablished']==status['trafficVerified']==0
                stop.set();await task
                accepted=await client.post('/api/onprem/scenario-rounds',json=allocation)
                assert accepted.status_code==202
                ledger=api.context.round_ledger;current=ledger.current()
                with ledger.connection() as db:
                    db.execute("UPDATE rounds SET snapshot=json_set(snapshot,'$.gen17PartialRelease',json(?)) WHERE round_id=?",
                        ('{"state":"pending"}',current['roundId']))
                assert ledger.has_pending_maintenance() is True
                rejected=await client.post('/api/onprem/ue',json=dict.fromkeys(('embb','urllc','mmtc','v2x'),0))
                assert rejected.status_code==409 and rejected.json()['error']=='MAINTENANCE_UNRESOLVED'
                assert controller.store.current() is None
        finally:
            holder.rollback();stop.set()
            if not task.done():await task
    try:asyncio.run(exercise())
    finally:holder.close()
