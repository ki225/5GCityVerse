"""Typed same-owner recovery with real Batch/SQLite and explicit fake transport."""
from copy import deepcopy
from types import SimpleNamespace
import json
import pytest
from backend.onprem.tests.test_onprem_commissioning_traffic_adapter import adapter,rig
from backend.onprem.scenarios.commissioning_traffic_adapter import FixedCommissioningBaseline
from backend.onprem.scenarios.commissioning_traffic_journal import CommissioningTrafficJournal
from backend.onprem.policy.policy import PolicyBlocked,canonical


@pytest.fixture
def unknown(adapter):
    a,calls,fault,now,j,*_=adapter;fault[0]='cancel_error'
    with pytest.raises(Exception):a.run('action')
    assert a.operation_finished('action') and j.get('traffic:action')['state']=='traffic_unknown'
    j.transition('action',{'create_inflight'},'guard_rejected',maintenanceBaselineArm=True)
    fault[0]=None;original=a.snapshot.driver.runner
    def run(argv,**kwargs):
        if argv[0]=='exec' and argv[11]=='status':
            calls.append((deepcopy(argv),kwargs['timeout']))
            return SimpleNamespace(returncode=0,stdout='ABSENTv2 '+argv[12]+' '+'a'*64+'\n')
        return original(argv,**kwargs)
    a.snapshot.driver.runner=run
    return adapter


def test_unknown_same_owner_recovers_physical_only_preserving_raw_failure(unknown):
    a,calls,fault,now,j,*_=unknown;original=j.get('traffic:action');before=len(calls);now[0]+=100
    result=a.recover_cleanup('action')
    assert result['state']=='released' and result['cleanupVerified']
    assert result.get('failure')==original.get('failure') and result['rawReceipt']==original['rawReceipt']
    assert result['checkpoints']==original['checkpoints'] and result['jobs']==original['jobs']
    assert not result['baselineVerified'] and not result['effectVerified']
    assert all(argv[11] in ('cancel','status') for argv,_ in calls[before:] if argv[0]=='exec')
    with j.connect() as db:
        row=CommissioningTrafficJournal._read(db,'action')
        CommissioningTrafficJournal.validate_released(row,j.get('action'))
    before=len(calls);proof=a.recover_cleanup('action')
    assert proof['commandsReadOnly'] and all(argv[11]=='status' for argv,_ in calls[before:] if argv[0]=='exec')
    with pytest.raises(PolicyBlocked):a.run('action')
    assert a.operation_finished('action')  # refused replay cannot erase join provenance


def test_pure_validator_preserves_original_success_closure(adapter):
    a,calls,fault,now,j,*_=adapter;a.run('action')
    with j.connect() as db:
        row=CommissioningTrafficJournal._read(db,'action')
        assert 'recoveryClosure' not in row
        CommissioningTrafficJournal.validate_released(row,j.get('action'))
    changed=deepcopy(row);changed['closure']['sweeps'][0][0]['stdout']='ACK'
    with pytest.raises(PolicyBlocked):CommissioningTrafficJournal.validate_released(changed,j.get('action'))


@pytest.mark.parametrize('fault',['uid','image','ack','missing_audit','still_live','foreign','foreign_rejected',
    'parent','parallel','no_join','new_instance','stale','raw_tamper'])
def test_recovery_refuses_unproven_ownership_or_absence(unknown,fault):
    a,calls,f,now,j,other,*_=unknown;original=a.snapshot.driver.runner
    if fault in ('foreign','foreign_rejected'):
        other.reserve({'id':'foreign','fingerprint':'x','state':'outcome_unknown' if fault=='foreign' else 'guard_rejected'})
    if fault=='parent':j.transition('action',{'guard_rejected'},'outcome_unknown')
    if fault=='parallel':a.lock.acquire()
    if fault=='no_join':a._joined_recovery=None
    if fault=='new_instance':a=FixedCommissioningBaseline(a.snapshot,a.journal,enabled=True)
    if fault=='raw_tamper':
        with j.connect() as db:db.execute("UPDATE commissioning_traffic_raw SET raw_json='{}'")
    def run(argv,**kwargs):
        result=original(argv,**kwargs)
        if argv[:2]==['get','pod'] and fault in ('uid','image'):
            p=json.loads(result.stdout)
            if fault=='uid':p['metadata']['uid']='replacement'
            else:p['status']['containerStatuses'][0]['imageID']='other@sha256:'+'0'*64
            result.stdout=json.dumps(p)
        if argv[0]=='exec':
            if fault=='ack' and argv[11]=='cancel':result.stdout='ACK'
            if fault in ('missing_audit','still_live') and argv[11]=='status':result.returncode=4;result.stdout=''
            if fault=='stale' and argv[11]=='status':now[0]+=16
        return result
    a.snapshot.driver.runner=run;before=len(calls)
    try:
        with pytest.raises(Exception):a.recover_cleanup('action')
    finally:
        if fault=='parallel':a.lock.release()
    assert j.get('traffic:action')['state']=='traffic_unknown'
    assert all(argv[11] in ('cancel','status') for argv,_ in calls[before:] if argv[0]=='exec')
    if fault in ('foreign','foreign_rejected','parent','parallel','no_join','new_instance','raw_tamper'):assert len(calls)==before


def test_no_measurement_receipt_recovery_never_fabricates_raw(adapter,monkeypatch):
    a,calls,fault,now,j,*_=adapter
    def unavailable(*args):raise OSError('fixture receipt unavailable')
    monkeypatch.setattr(a,'_receipt',unavailable)
    with pytest.raises(Exception):a.run('action')
    before=j.get('traffic:action');assert before['state']=='traffic_unknown' and before['rawReceipt'] is None
    j.transition('action',{'create_inflight'},'guard_rejected',maintenanceBaselineArm=True)
    original=a.snapshot.driver.runner
    def run(argv,**kwargs):
        if argv[0]=='exec' and argv[11]=='status':return SimpleNamespace(returncode=0,stdout='ABSENTv2 '+argv[12]+' '+'a'*64+'\n')
        return original(argv,**kwargs)
    a.snapshot.driver.runner=run
    row=a.recover_cleanup('action')
    assert row['rawReceipt'] is None and row.get('failure')==before.get('failure') and not row['baselineVerified']
    with j.connect() as db:
        assert db.execute('SELECT count(*) FROM commissioning_traffic_raw').fetchone()[0]==0
        CommissioningTrafficJournal.validate_released(CommissioningTrafficJournal._read(db,'action'),j.get('action'))


@pytest.mark.parametrize('fault',['joined','command','ack','absence','token','timestamp','flow','rawhash','cancel_alias','status_alias'])
def test_recovery_durable_validator_rejects_tampering(unknown,fault):
    a,*rest=unknown;row=a.recover_cleanup('action');j=unknown[4];parent=j.get('action')
    proof=row['recoveryClosure']
    if fault=='joined':proof['joined']['token']='0'*32
    if fault=='command':proof['cancels'][0]['commandSha256']='0'*64
    if fault=='ack':proof['cancels'][0]['stdout']='ACK'
    if fault=='absence':proof['absence']['proofs']=[]
    if fault=='token':proof['absence']['token']='0'*32
    if fault=='timestamp':proof['absence']['proofs'][0]['observedAt']-=16
    if fault=='flow':proof['absence']['proofs'][0]['flowSocketTupleSpaceAbsent']=False
    if fault=='rawhash':row['fingerprint']='0'*64
    if fault=='cancel_alias':proof['cancels'][0]['after']['restartCount']=False
    if fault=='status_alias':proof['absence']['proofs'][0]['after']['restartCount']=0.0
    with pytest.raises(Exception):CommissioningTrafficJournal.validate_released(row,parent)
