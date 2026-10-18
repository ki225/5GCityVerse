"""Fixture arming against HTTP round state and an external UE status database."""
import json,sqlite3,time,os
from uuid import uuid4
import pytest

from backend.onprem.runtime.ue import timestamp
from backend.onprem.validation import normal


@pytest.mark.parametrize('change',['poll_time','generation','native_uid'])
def test_fixture_zero_recheck_distinguishes_polling_from_identity_changes(api,tmp_path,monkeypatch,change):
    monkeypatch.setattr(normal,'_OWNER_UID',os.geteuid() if hasattr(os,'geteuid') else 0)
    ledger=api.context.round_ledger
    events=dict(concert=0,typhoon=0,accident=0,medical=0,iot_surge=0)
    initial=ledger.reserve(dict(requestId=uuid4().hex,baselineUes=0,events=events,strategy='ai'),
        baseline_verified=True,capabilities={'start':True,'aiPolicy':True})
    current=ledger.update(initial['roundId'],initial['sequence'],dict(stage='cleaning',executionOutcome='passed'))
    ledger.complete(current['roundId'],current['sequence'],dict.fromkeys(
        ('trafficStopped','policiesAbsent','rulesRestored','uesReleased','podsAbsent'),True))
    before=api.client.get('/api/onprem/scenario-rounds/current').json()
    ue_db=tmp_path/'ue-fixture.sqlite3'
    status=dict(generation=8,status='stopped',requested=0,allocated=0,perUe=[],errors=[],
        observedAt=timestamp(),stableSince=timestamp(time.time()-120),
        ranHealth={'observedAt':timestamp(),'podUid':'original-native-uid'})
    with sqlite3.connect(ue_db) as db:
        db.execute('CREATE TABLE generations(id INTEGER,desired TEXT,allocation TEXT,status TEXT)')
        db.execute('INSERT INTO generations VALUES(?,?,?,?)',(8,json.dumps(dict.fromkeys(
            ('embb','urllc','mmtc','v2x'),0)),'[]',json.dumps(status)))
    original=normal._db
    changed=False
    def poll_during_registration(path):
        nonlocal changed
        if not changed:
            changed=True
            status['observedAt']=timestamp(time.time()+.01)
            status['ranHealth']['observedAt']=status['observedAt']
            if change=='generation':status['generation']=9
            if change=='native_uid':status['ranHealth']['podUid']='different-native-uid'
            with sqlite3.connect(ue_db) as db:db.execute('UPDATE generations SET status=?',(json.dumps(status),))
        return original(path)
    monkeypatch.setattr(normal,'_db',poll_during_registration)
    request=str(uuid4());events['concert']=50
    journal=tmp_path/'policy.sqlite3'
    args=(journal,request,events,'a'*64,normal.workload_contract_digest(events))
    if change=='poll_time':
        receipt=normal.arm_normal(*args,round_db=ledger.path,ue_db=ue_db)
        assert receipt['requestId']==request
    else:
        with pytest.raises(normal.FixtureBlocked,match='Verified zero changed'):
            normal.arm_normal(*args,round_db=ledger.path,ue_db=ue_db)
        assert normal.read_normal_receipt(journal,request)['state']=='blocked'
    closure=normal.withdraw_unadmitted_normal(journal,request,round_db=ledger.path,ue_db=ue_db)
    assert closure['requestId']==request
    assert normal.read_normal_receipt(journal,request)['state']=='released'
    after=api.client.get('/api/onprem/scenario-rounds/current').json()
    assert after==before and after['cleanupStatus']=='verified'
