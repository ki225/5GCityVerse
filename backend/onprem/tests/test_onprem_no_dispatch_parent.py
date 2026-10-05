"""Real typed phase/Batch/SQLite; cluster and capture transports are fakes."""
from copy import deepcopy
import pytest
from backend.onprem.policy.policy import PolicyJournal, PolicyBlocked, canonical
from backend.onprem.tests.test_onprem_baseline_arm import integrated,adapter,rig,prepared,invoke
from backend.onprem.tests.test_onprem_no_dispatch import fail_first_guard

@pytest.fixture
def failed(integrated,monkeypatch):
    p,b,*_=integrated
    error,pools=fail_first_guard(b,monkeypatch)
    def guard(_):raise error
    monkeypatch.setattr(b,'_native_guard',guard)
    with pytest.raises(PolicyBlocked) as caught:invoke(integrated)
    assert caught.value is error and not pools
    assert p.adapter.journal.get('traffic:action')['state']=='traffic_unknown'
    return integrated

def finish(value):
    p,b,*_=value
    b.recover_cleanup('action')
    return p.reconcile_failed('action',b)

def test_real_first_guard_parent_closes_failed_without_absence_claim(failed):
    p,b,_,_,snapshot,t,now,n5,calls,*_=failed
    old=p.adapter.journal.get('action');count=len(calls)
    row=finish(failed);traffic=p.adapter.journal.get('traffic:action')
    assert row['maintenanceFailure']==old['maintenanceFailure']
    assert row['maintenanceArm']==old['maintenanceArm'] and row['snapshot']==old['snapshot']
    assert row['state']=='released' and not n5 and not t.launches and len(calls)==count
    receipt=row['maintenanceClosure']
    assert 'currentTrafficAbsence' not in receipt and receipt['currentTrafficNoDispatch']['remoteAbsenceClaimed'] is False
    now[0]+=1000
    assert PolicyJournal.validate_failed_no_dispatch_pair(row,traffic)['historicalOnly']
    with p.adapter.journal.connect() as db:
        assert db.execute('SELECT count(*) FROM commissioning_traffic_raw').fetchone()[0]==0
    with pytest.raises(Exception):p.reconcile_failed('action',b)

def test_unknown_child_cannot_close_parent(failed):
    p,b,*_=failed
    with pytest.raises(Exception):p.reconcile_failed('action',b)
    assert p.adapter.journal.get('action')['state']=='guard_rejected'

@pytest.mark.parametrize('fault',['foreign_owner','unexpected_capture','legacy_missing_end','postdispatch_marker'])
def test_uncertain_ownership_never_uses_no_dispatch(failed,fault):
    p,b,*_=failed;j=p.adapter.journal
    if fault in ('foreign_owner','unexpected_capture'):
        b.recover_cleanup('action')
        row={'id':'foreign' if fault=='foreign_owner' else 'capture:action',
             'state':'capture_unknown','kind':'capture_ownership','fingerprint':'x'}
        with j.connect() as db:db.execute('INSERT INTO policy_actions VALUES (?,?)',(row['id'],canonical(row)))
    else:
        row=j.get('traffic:action')
        if fault=='legacy_missing_end':row.pop('operationLifecycle')
        else:row['operationLifecycle']['dispatchPossible']=row['operationLifecycle']['started']
        with j.connect() as db:db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(row),row['id']))
        with pytest.raises(Exception):b.recover_cleanup('action')
    with pytest.raises(Exception):p.reconcile_failed('action',b)
    assert j.get('action')['state']=='guard_rejected'

def test_parent_compare_and_swap_detects_changed_row(failed,monkeypatch):
    p,b,*_=failed;b.recover_cleanup('action');original=b.current_no_dispatch;j=p.adapter.journal
    def changed(action):
        result=original(action);row=j.get(action);row['updatedAt']+=.001
        with j.connect() as db:db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(row),action))
        return result
    monkeypatch.setattr(b,'current_no_dispatch',changed)
    with pytest.raises(Exception):p.reconcile_failed('action',b)
    assert j.get('action')['state']=='guard_rejected'

@pytest.mark.parametrize('field,value',[
    ('source','fixed-kubectl-token-absence/v1'),('actionId','foreign'),('token','foreign'),
    ('trafficFingerprint','0'*64),('lifecycleSha256','0'*64),('closureSha256','0'*64),
    ('remoteAbsenceClaimed',True),('workersJoinedClaimed',True),('measurementAccepted',True),
    ('observedAt',True),('observedAt',float('nan')),('extra','unknown')])
def test_current_proof_tamper_blocks(failed,monkeypatch,field,value):
    p,b,*_=failed;b.recover_cleanup('action');original=b.current_no_dispatch
    def bad(action):
        result=original(action);result[field]=value;return result
    monkeypatch.setattr(b,'current_no_dispatch',bad)
    with pytest.raises(Exception):p.reconcile_failed('action',b)
    assert p.adapter.journal.get('action')['state']=='guard_rejected'

@pytest.mark.parametrize('delta',[-15,1])
def test_current_original_timestamp_not_redated(failed,monkeypatch,delta):
    p,b,*_=failed;b.recover_cleanup('action');original=b.current_no_dispatch
    def bad(action):
        result=original(action);result['observedAt']+=delta;return result
    monkeypatch.setattr(b,'current_no_dispatch',bad)
    with pytest.raises(Exception):p.reconcile_failed('action',b)

@pytest.mark.parametrize('fault',['failure_generation','failure_hash','child','arm','claim','both_proofs','release_age','callback','traffic_lifecycle'])
def test_historical_pair_semantic_tamper_rejected(failed,fault):
    p=failed[0];parent=finish(failed);traffic=p.adapter.journal.get('traffic:action')
    if fault=='failure_generation':parent['maintenanceFailure']['generation']=float(parent['binding']['generation'])
    elif fault=='failure_hash':parent['maintenanceClosure']['failureSha256']='0'*64
    elif fault=='child':parent['maintenanceFailure']['childReservations']['capture']='0'*64
    elif fault=='arm':parent['maintenanceArm']['armed']=True
    elif fault=='claim':parent['maintenanceClosure']['effectVerified']=True
    elif fault=='both_proofs':parent['maintenanceClosure']['currentTrafficAbsence']={}
    elif fault=='release_age':parent['releasedAt']+=15
    elif fault=='callback':parent['callbackRegistration']={}
    else:traffic['operationLifecycle']['dispatchPossible']=traffic['operationLifecycle']['started']
    with pytest.raises(Exception):PolicyJournal.validate_failed_no_dispatch_pair(parent,traffic)

def test_no_dispatch_transaction_rolls_back_on_late_commit(failed,monkeypatch):
    p,b,_,_,_,_,now,*_=failed;b.recover_cleanup('action');j=p.adapter.journal
    old=j.get('action');save=j._capture_save
    def late(db,row):save(db,row);now[0]+=16
    monkeypatch.setattr(j,'_capture_save',late)
    with pytest.raises(Exception):p.reconcile_failed('action',b)
    assert j.get('action')==old

def test_real_postdispatch_failure_keeps_absence_route(integrated,monkeypatch):
    p,b,*_=integrated;integrated[-1][0]='native_changed'
    with pytest.raises(Exception):invoke(integrated)
    monkeypatch.setattr(b,'current_no_dispatch',lambda _:pytest.fail('not no-dispatch'))
    row=p.reconcile_failed('action',b)
    assert 'currentTrafficAbsence' in row['maintenanceClosure']
