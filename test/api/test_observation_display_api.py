"""Display GETs retain fresh immutable references without rebuilding raw records."""
import asyncio,json
from uuid import uuid4

import httpx
import pytest

from backend.onprem.evidence import batch_receipts
from test.api.test_round_observability_api import seed_round,endpoint,persist


@pytest.mark.parametrize('fault',[None,'raw_corrupt','binding_corrupt','missing_reference','snapshot_changed'])
def test_observation_get_avoids_raw_hydration_but_checks_integrity(api,allocation,monkeypatch,fault):
    snapshot=seed_round(api,allocation)
    private='private-worker-body-not-for-display'
    with api.context.round_ledger.connection() as db:
        for action in snapshot['actions']:
            action.update(token=uuid4().hex,jobs=[])
            raw=batch_receipts.encoded({'opaque':private*1000})
            action['workerDiagnostics']={'rawRecordsRef':{'schema':'cityverse.batch-raw/v1','sha256':batch_receipts.digest(raw)}}
            db.execute('INSERT INTO batch_raw_receipts VALUES(?,?,?,?,?)',(
                snapshot['roundId'],action['id'],batch_receipts.binding(snapshot,action),batch_receipts.digest(raw),raw))
        db.execute('UPDATE rounds SET snapshot=? WHERE round_id=?',(json.dumps(snapshot),snapshot['roundId']))
    original=batch_receipts.hydrate;calls=[]
    def hydrate(*args):
        calls.append(True)
        return original(*args)
    monkeypatch.setattr(batch_receipts,'hydrate',hydrate)
    async def exercise():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app,raise_app_exceptions=False),base_url='http://fixture') as client:
            before=(await client.get(endpoint(snapshot,'measurements'))).json()
            observed=await client.get(endpoint(snapshot,'observability'))
            assert observed.status_code==200 and private not in observed.text
            assert calls==[]
            assert before['samples'][0]['receivedUplinkMbps']==1
            if fault=='snapshot_changed':
                for report in snapshot['actions'][0]['reports']:report['receivedMbps']=9
                persist(api,snapshot)
            elif fault is not None:
                with api.context.round_ledger.connection() as db:
                    if fault=='raw_corrupt':db.execute('UPDATE batch_raw_receipts SET raw_json=?',('{}',))
                    elif fault=='binding_corrupt':db.execute('UPDATE batch_raw_receipts SET binding_sha=?',('0'*64,))
                    elif fault=='missing_reference':db.execute('DELETE FROM batch_raw_receipts')
            for suffix in ('observability','measurements'):
                response=await client.get(endpoint(snapshot,suffix))
                if fault in {None,'snapshot_changed'}:
                    assert response.status_code==200
                else:
                    assert response.status_code in {400,500}  # Existing endpoint error mappings differ.
                assert private not in response.text
                if suffix=='measurements' and fault=='snapshot_changed':
                    assert response.json()['samples'][0]['receivedUplinkMbps']==9
            assert calls==[]
            if fault in {None,'snapshot_changed'}:
                full=await client.get('/api/onprem/scenario-rounds/current')
                assert full.status_code==200 and calls
                assert full.json()['actions'][0]['workerDiagnostics']['rawRecords']['opaque']==private*1000
    asyncio.run(exercise())
