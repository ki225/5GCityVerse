"""Failed NOPOST closure contracts; fake native transports, real typed SQLite."""
from copy import deepcopy
import json
import pytest
from backend.onprem.policy.policy import PolicyBlocked,canonical
from backend.onprem.tests.test_onprem_baseline_arm import integrated,adapter,rig,prepared,invoke

@pytest.fixture
def failed_without_children(integrated,monkeypatch):
    phase,baseline,*_=integrated
    def fail(_):raise RuntimeError('fixture before any traffic reservation')
    monkeypatch.setattr(baseline,'run',fail)
    with pytest.raises(RuntimeError):invoke(integrated)
    return integrated

def test_failed_before_reservation_closes_without_fake_measurement(failed_without_children):
    p,b,_,_,_,t,now,n5,calls,*_=failed_without_children
    original=p.adapter.journal.get('action');count=len(calls)
    result=p.reconcile_failed('action',b)
    assert result['state']=='released'
    assert result['maintenanceArm']==original['maintenanceArm']
    assert result['maintenanceFailure']==original['maintenanceFailure']
    assert result['reason']==original['reason']
    closure=result['maintenanceClosure']
    assert closure['outcome']=='failed' and closure['trafficNotReserved'] and closure['captureNotReserved']
    assert not closure['baselineVerified'] and not closure['effectVerified'] and not closure['policyRestorationClaimed']
    assert len(calls)==count and not n5 and t.launches==0
    with pytest.raises(PolicyBlocked):p.reconcile_failed('action',b)

@pytest.mark.parametrize('fault',['missing_end','foreign_end','generation_float','uri','callback','dispatch',
    'fingerprint','arm_promoted','foreign_owner','orphan_capture'])
def test_failed_parent_uncertainty_refused(failed_without_children,fault):
    p,b,_,_,_,t,now,n5,calls,*_=failed_without_children;j=p.adapter.journal
    row=j.get('action')
    if fault=='missing_end':row.pop('maintenanceFailure')
    elif fault=='foreign_end':row['maintenanceFailure']['actionId']='foreign'
    elif fault=='generation_float':row['maintenanceFailure']['generation']=18.0
    elif fault=='uri':row['uri']='http://pcf/app-sessions/owned'
    elif fault=='callback':row['callbackRegistration']={}
    elif fault=='dispatch':row['dispatchStartedAt']=now[0]
    elif fault=='fingerprint':row['snapshot']['sequence']+=1
    elif fault=='arm_promoted':row['maintenanceFailure']['outcome']='passed'
    elif fault=='foreign_owner':
        j.reserve({'id':'foreign','state':'create_inflight','fingerprint':'x'})
    elif fault=='orphan_capture':
        j.reserve({'id':'capture:action','state':'capture_unknown','kind':'capture_ownership','fingerprint':'x'})
    with j.connect() as db:db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(row),'action'))
    with pytest.raises(Exception):p.adapter.close_failed_baseline_capture('action',p,b)
    assert j.get('action')['state']=='guard_rejected' and not n5 and t.launches==0

def test_successful_pilot_cannot_use_failed_entry(integrated):
    p,b,*_=integrated;invoke(integrated)
    with pytest.raises(PolicyBlocked):p.reconcile_failed('action',b)

def test_real_baseline_failure_with_closed_traffic_never_promotes_measurement(integrated):
    p,b,_,_,_,t,now,n5,calls,fault=integrated
    fault[0]='native_changed'
    with pytest.raises(Exception):invoke(integrated)
    before=p.adapter.journal.get('traffic:action')
    assert before['state']=='released' and t.launches==0
    result=p.reconcile_failed('action',b)
    assert result['state']=='released' and result['maintenanceClosure']['baselineVerified'] is False
    assert p.adapter.journal.get('traffic:action')==before and not n5

@pytest.fixture
def failed_after_arm(integrated,monkeypatch):
    p=integrated[0]
    def fail(*_):raise PolicyBlocked('fixture ready gate failure')
    monkeypatch.setattr(p,'validate_ready',fail)
    with pytest.raises(PolicyBlocked):invoke(integrated)
    # Actual fixture worker exits after unknown arm; no blind cancel or row edit.
    integrated[5].present=False;integrated[5].channel.done=True
    p.reconcile('action',cancel=False)
    assert p.adapter.journal.get('capture:action')['state']=='released'
    assert p.adapter.journal.get('action')['maintenanceArm']['armed'] is False
    return integrated

def test_failed_ready_gate_keeps_error_and_closes_real_children(failed_after_arm):
    p,b,_,_,_,t,now,n5,calls,*_=failed_after_arm
    original=deepcopy(p.adapter.journal.get('action'));now[0]+=100
    result=p.reconcile_failed('action',b)
    assert result['state']=='released' and result['maintenanceArm']==original['maintenanceArm']
    assert result['maintenanceFailure']==original['maintenanceFailure']
    assert result['maintenanceClosure']['baselineVerified'] is False
    assert not n5 and t.launches==1

@pytest.mark.parametrize('fault',['unknown_traffic','unknown_capture','capture_proof','current_status','current_process','stale_capture','raw_tamper','deleted_capture','deleted_traffic'])
def test_existing_failed_children_need_durable_and_current_truth(failed_after_arm,fault):
    p,b,_,_,_,t,now,n5,calls,*_=failed_after_arm;j=p.adapter.journal
    if fault in ('unknown_traffic','unknown_capture','capture_proof'):
        ident='traffic:action' if fault=='unknown_traffic' else 'capture:action';row=j.get(ident)
        if fault=='capture_proof':row['closureProof']['socketsClosed']=False
        else:row['state']='traffic_unknown' if fault=='unknown_traffic' else 'capture_unknown'
        with j.connect() as db:db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(row),ident))
    elif fault.startswith('deleted_'):
        with j.connect() as db:db.execute('DELETE FROM policy_actions WHERE id=?',(fault.removeprefix('deleted_')+':action',))
    elif fault=='raw_tamper':
        with j.connect() as db:db.execute("UPDATE commissioning_traffic_raw SET raw_json='{}'")
    elif fault=='current_process':t.present=True
    elif fault=='stale_capture':
        status=t.status
        def old(envelope):
            value=status(envelope);value['observedAt']=now[0]-15;return value
        t.status=old
    else:
        status=t.status
        def wrong(envelope):
            value=status(envelope);value['token']='foreign';return value
        t.status=wrong
    with pytest.raises(Exception):p.adapter.close_failed_baseline_capture('action',p,b)
    assert j.get('action')['state']=='guard_rejected' and not n5 and t.launches==1

def test_capture_no_ready_frame_can_be_physically_closed_without_success(integrated):
    p,b,_,_,_,t,now,n5,calls,*_=integrated
    send=t.channel.send
    def lost_ready(value,**kwargs):
        send(value,**kwargs)
        if value['type']=='arm':
            t.channel.frames=[];t.present=False;t.channel.done=True
    t.channel.send=lost_ready
    with pytest.raises(Exception):invoke(integrated)
    row=p.adapter.journal.get('capture:action')
    assert row['state']=='released' and row['checkpoints']==[]
    result=p.reconcile_failed('action',b)
    assert result['state']=='released' and result['maintenanceArm']['armed'] is False
    assert result['maintenanceClosure']['baselineVerified'] is False and not n5

def test_no_operation_finished_marker_when_real_join_unavailable(integrated,monkeypatch):
    p,b,_,_,_,t,now,n5,calls,fault=integrated
    fault[0]='native_changed'
    monkeypatch.setattr(b,'operation_finished',lambda _:False)
    with pytest.raises(Exception):invoke(integrated)
    assert 'maintenanceFailure' not in p.adapter.journal.get('action')
    with pytest.raises(Exception):p.reconcile_failed('action',b)
    assert not n5

def test_two_current_reads_must_still_be_fresh_at_final_commit(failed_after_arm):
    p,b,_,_,_,t,now,n5,calls,*_=failed_after_arm
    original=b.snapshot.driver.runner
    t.advance=lambda:now.__setitem__(0,now[0]+6)
    advanced=False
    def run(argv,**kwargs):
        nonlocal advanced
        result=original(argv,**kwargs)
        if argv[0]=='exec' and not advanced:
            now[0]+=10;advanced=True
        return result
    b.snapshot.driver.runner=run
    with pytest.raises(Exception):p.adapter.close_failed_baseline_capture('action',p,b)
    assert p.adapter.journal.get('action')['state']=='guard_rejected' and not n5
