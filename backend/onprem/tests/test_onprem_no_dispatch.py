"""Actual Batch + fixed adapter + SQLite; native/Kubernetes are explicit fakes.

No fixture retrofits historical148 or treats no-dispatch as ABSENTv2/effect.
"""
from copy import deepcopy
import hashlib
import json
from pathlib import Path

import pytest

from backend.onprem.tests.test_onprem_commissioning_traffic_adapter import adapter, rig
from backend.onprem.scenarios.commissioning_traffic_adapter import FixedCommissioningBaseline, _BudgetSnapshot
from backend.onprem.scenarios.commissioning_traffic_journal import CommissioningTrafficJournal, digest
from backend.onprem.policy.policy import PolicyBlocked, canonical
import backend.onprem.scenarios.batch_traffic as batch_module


def fail_first_guard(a, monkeypatch, *, false=False):
    error=PolicyBlocked('fixture native preflight failure')
    original=_BudgetSnapshot.observe
    count=[0]
    def observe(self,supi):
        count[0]+=1
        if count[0]==2:raise error
        return original(self,supi)
    monkeypatch.setattr(_BudgetSnapshot,'observe',observe)
    if false:monkeypatch.setattr(a,'_native_guard',lambda jobs:False)
    pools=[]
    def forbidden_pool(*args,**kwargs):
        pools.append((args,kwargs));raise AssertionError('executor must not exist')
    monkeypatch.setattr(batch_module,'ThreadPoolExecutor',forbidden_pool)
    return error,pools


def parent_rejected(j):
    j.transition('action',{'create_inflight'},'guard_rejected',maintenanceBaselineArm=True,
                 commissioningOnly=True,reason='Maintenance baseline/arm only; N5 never dispatched')


def test_actual_guard_throw_zero_executor_zero_dispatch_and_typed_release(adapter,monkeypatch):
    a,calls,_,now,j,*_=adapter;error,pools=fail_first_guard(a,monkeypatch)
    with pytest.raises(PolicyBlocked) as raised:a.run('action')
    assert raised.value is error and not pools and not any(argv[0]=='exec' for argv,_ in calls)
    row=j.get('traffic:action');assert row['state']=='traffic_unknown'
    assert row['rawReceipt'] is None and row['checkpoints']==[]
    assert set(row['operationLifecycle'])=={'source','actionId','token','trafficFingerprint',
        'jobsSha256','ownerRunNonce','started','endedNoDispatch'}
    assert a.operation_finished('action') and a._joined_recovery is None
    original=deepcopy(row);parent_rejected(j);now[0]+=100
    before=len(calls);released=a.recover_cleanup('action')
    assert released['state']=='released' and released['cleanupVerified'] is True
    assert released['failure']==original['failure'] and released['operationLifecycle']==original['operationLifecycle']
    assert not released['baselineVerified'] and not released['effectVerified']
    assert released['noDispatchClosure']['workersJoinedClaimed'] is False
    assert 'closure' not in released and 'recoveryClosure' not in released and len(calls)==before
    with j.connect() as db:
        assert db.execute('SELECT count(*) FROM commissioning_traffic_raw').fetchone()[0]==0
        CommissioningTrafficJournal.validate_released(CommissioningTrafficJournal._read(db,'action'),j.get('action'))
    proof=a.current_no_dispatch('action')
    assert proof['source']=='same-owner-current-no-dispatch/v1' and proof['observedAt']==now[0]
    assert proof['remoteAbsenceClaimed'] is False and not pools and len(calls)==before
    assert a.recover_cleanup('action')==released
    with pytest.raises(PolicyBlocked):a.run('action')
    assert a.operation_finished('action')  # refused replay cannot erase the original fence


def test_false_guard_typed_failure_without_fake_empty_raw(adapter,monkeypatch):
    a,calls,_,_,j,*_=adapter;_,pools=fail_first_guard(a,monkeypatch,false=True)
    with pytest.raises(batch_module.BatchBlocked) as raised:a.run('action')
    assert raised.value.code=='batch.native_binding_changed'
    row=j.get('traffic:action')
    assert row['failure']['code']==raised.value.code and row['rawReceipt'] is None
    assert a.operation_finished('action') and not pools


def test_same_owner_return_not_just_successful_end_callback(adapter,monkeypatch):
    a,*_=adapter;fail_first_guard(a,monkeypatch);original=a._operation_event;inside=[]
    def hook(*args):
        result=original(*args)
        inside.append((args[0],a.operation_finished('action'),a._no_dispatch_return))
        return result
    monkeypatch.setattr(a,'_operation_event',hook)
    with pytest.raises(PolicyBlocked):a.run('action')
    assert all(not finished and proof is None for _,finished,proof in inside)
    assert a.operation_finished('action')


def test_actual_native_bindings_expired_before_executor(adapter,monkeypatch):
    a,calls,_,_,j,*_=adapter;original=_BudgetSnapshot.observe;count=[0];pools=[]
    def observe(self,supi):
        count[0]+=1;value=original(self,supi)
        if count[0]==2:value['observedAt']='1970-01-01T00:01:20+00:00'
        return value
    monkeypatch.setattr(_BudgetSnapshot,'observe',observe)
    monkeypatch.setattr(batch_module,'ThreadPoolExecutor',lambda *a,**k:pools.append(True))
    with pytest.raises(PolicyBlocked):a.run('action')
    assert count[0]==2 and a.operation_finished('action') and not pools
    assert j.get('traffic:action')['rawReceipt'] is None and not any(v[0]=='exec' for v,_ in calls)


def test_actual_initial_fence_false_has_no_executor(adapter,monkeypatch):
    a,*_=adapter;owner=a._owner;calls=[0]
    def fence(*args):
        calls[0]+=1
        return False if calls[0]==2 else owner(*args)
    monkeypatch.setattr(a,'_owner',fence)
    with pytest.raises(batch_module.BatchBlocked):a.run('action')
    assert a.operation_finished('action') and a.events==[]


def test_batch_observed_sample_one_shot_and_untrusted_exception_code(monkeypatch):
    from backend.onprem.tests.test_onprem_batch_traffic import binding
    error=RuntimeError('private');error.code=['untrusted']
    seen=[]
    def guard(jobs):raise error
    def observer(event,*values):seen.append((event,values[-1]));return True
    batch=batch_module.BatchTraffic(execute=lambda *a:pytest.fail('execute'),fence=lambda:True,
        native_guard=guard,operation_observer=observer)
    with pytest.raises(RuntimeError) as result:batch.sample([binding(0)],token='a'*32,reserve=lambda *a:True)
    assert result.value is error and seen==[('started',None),('ended_no_dispatch','batch.worker_failed')]
    with pytest.raises(PolicyBlocked):batch.sample([binding(0)],token='a'*32,reserve=lambda *a:True)
    assert len(seen)==2


def test_failed_end_observer_return_preserves_original_exception():
    from backend.onprem.tests.test_onprem_batch_traffic import binding
    error=RuntimeError('private')
    def guard(jobs):raise error
    batch=batch_module.BatchTraffic(execute=lambda *a:pytest.fail('execute'),fence=lambda:True,
        native_guard=guard,operation_observer=lambda event,*rest:event=='started')
    with pytest.raises(RuntimeError) as result:batch.sample([binding(0)],token='a'*32,reserve=lambda *a:True)
    assert result.value is error and error.diagnostic_persistence_failed is True


@pytest.mark.parametrize('where',['start','end','end_and_unknown'])
def test_persistence_failure_original_exception_identity_and_no_terminal(adapter,monkeypatch,where):
    a,calls,_,_,j,*_=adapter;error,pools=fail_first_guard(a,monkeypatch)
    save=j._capture_save
    storage_error=OSError('fixture private disk error')
    def failing(db,row):
        life=row.get('operationLifecycle',{})
        if ((where=='start' and life and 'endedNoDispatch' not in life)
            or (where.startswith('end') and 'endedNoDispatch' in life)
            or (where=='end_and_unknown' and row.get('state')=='traffic_unknown')):
            raise storage_error
        return save(db,row)
    monkeypatch.setattr(j,'_capture_save',failing)
    callback_errors=[];original_event=a._operation_event
    def event(*args):
        try:return original_event(*args)
        except BaseException as exc:callback_errors.append(exc);raise
    monkeypatch.setattr(a,'_operation_event',event)
    with pytest.raises(Exception) as raised:a.run('action')
    # Existing PolicyJournal translates internal storage errors. Preserve the
    # exact exception crossing the observer boundary, not its hidden cause.
    assert raised.value is (callback_errors[0] if where=='start' else error)
    assert not a.operation_finished('action') and not pools and not any(v[0]=='exec' for v,_ in calls)
    row=j.get('traffic:action');assert row['rawReceipt'] is None and 'endedNoDispatch' not in row.get('operationLifecycle',{})
    parent_rejected(j)
    with pytest.raises(PolicyBlocked):a.recover_cleanup('action')


def test_dispatch_possible_persistence_failure_does_not_infer_no_dispatch(adapter,monkeypatch):
    a,calls,_,_,j,*_=adapter;original=a.journal._operation_from_transport;fault=OSError('fixture failed marker')
    def hook(*args,**kwargs):
        if kwargs['event']=='dispatch_possible':raise fault
        return original(*args,**kwargs)
    monkeypatch.setattr(a.journal,'_operation_from_transport',hook)
    pools=[]
    monkeypatch.setattr(batch_module,'ThreadPoolExecutor',lambda *a,**k:pools.append(True))
    with pytest.raises(OSError) as raised:a.run('action')
    assert raised.value is fault and not pools and not any(v[0]=='exec' for v,_ in calls)
    assert not a.operation_finished('action')
    assert set(j.get('traffic:action')['operationLifecycle'])=={'source','actionId','token','trafficFingerprint',
        'jobsSha256','ownerRunNonce','started'}


def test_executor_constructor_failure_after_dispatch_possible_is_unknown(adapter,monkeypatch):
    a,calls,_,_,j,*_=adapter;fault=RuntimeError('fixture executor constructor')
    def pool(*args,**kwargs):raise fault
    monkeypatch.setattr(batch_module,'ThreadPoolExecutor',pool)
    with pytest.raises(RuntimeError) as raised:a.run('action')
    assert raised.value is fault and not a.operation_finished('action')
    row=j.get('traffic:action');assert 'dispatchPossible' in row['operationLifecycle']
    assert 'endedNoDispatch' not in row['operationLifecycle']
    parent_rejected(j)
    with pytest.raises(PolicyBlocked):a.recover_cleanup('action')


@pytest.fixture
def ended(adapter,monkeypatch):
    a,*_=adapter;fail_first_guard(a,monkeypatch)
    with pytest.raises(PolicyBlocked):a.run('action')
    parent_rejected(adapter[4])
    return adapter


@pytest.mark.parametrize('fault',['new_instance','no_return','nonce','foreign','unknown_capture',
    'callback','uri','parent_not_maintenance','raw_orphan','missing_marker','dispatch_marker','changed_jobs'])
def test_no_dispatch_recovery_rejects_unproven_state(ended,fault):
    a,calls,_,_,j,other,*_=ended;before=len(calls)
    if fault=='new_instance':a=FixedCommissioningBaseline(a.snapshot,a.journal,enabled=True)
    if fault=='no_return':a._no_dispatch_return=None
    if fault=='nonce':a._operation_nonce='0'*32
    if fault in ('foreign','unknown_capture'):
        other.reserve({'id':'other','fingerprint':'x','state':'capture_unknown' if fault=='unknown_capture' else 'outcome_unknown'})
    if fault in ('callback','uri','parent_not_maintenance'):
        changes={'callbackUri':'http://invalid.example'} if fault=='callback' else {'uri':'http://invalid.example'} if fault=='uri' else {'maintenanceBaselineArm':False}
        j.transition('action',{'guard_rejected'},'guard_rejected',**changes)
    if fault in ('missing_marker','dispatch_marker','changed_jobs'):
        row=j.get('traffic:action')
        if fault=='missing_marker':row.pop('operationLifecycle')
        elif fault=='dispatch_marker':row['operationLifecycle']['dispatchPossible']={'wall':100.,'monotonic':1.}
        else:row['jobs'][0]['session_id']=99
        with j.connect() as db:db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(row),row['id']))
    if fault=='raw_orphan':
        row=j.get('traffic:action')
        with j.connect() as db:db.execute('INSERT INTO commissioning_traffic_raw VALUES (?,?,?,?)',(row['id'],row['fingerprint'],'a'*64,'{}'))
    with pytest.raises(Exception):a.recover_cleanup('action')
    assert j.get('traffic:action')['state']=='traffic_unknown' and len(calls)==before


@pytest.mark.parametrize('fault',['bool_time','future_return','reverse_mono','nonce','raw','checkpoint','true_claim','extra_join','dual_closure','failure'])
def test_historical_no_dispatch_validator_tamper_rejected(ended,fault):
    a,*_=ended;row=a.recover_cleanup('action');parent=ended[4].get('action');c=row['noDispatchClosure']
    if fault=='bool_time':row['operationLifecycle']['started']['wall']=True
    elif fault=='future_return':c['returnedAt']=row['releasedAt']+1
    elif fault=='reverse_mono':c['returnedMonotonic']=-1
    elif fault=='nonce':c['ownerRunNonce']='0'*32
    elif fault=='raw':row['rawReceipt']={'sha256':'0'*64}
    elif fault=='checkpoint':row['checkpoints']=[{'phase':'final_freshness'}]
    elif fault=='true_claim':c['remoteAbsenceClaimed']=True
    elif fault=='extra_join':c['workersJoinedAt']=100.
    elif fault=='dual_closure':row['recoveryClosure']={}
    else:row['failure']['code']='forged-private-error'
    with pytest.raises(Exception):CommissioningTrafficJournal.validate_released(row,parent)


def test_legacy_unknown_without_started_cannot_use_new_terminal(rig):
    s,j,_,jobs,_,_,reserve=rig;reserve();s.claim('action');s.unknown('action',reason='worker_unknown')
    parent_rejected(j)
    with pytest.raises(PolicyBlocked):s._release_no_dispatch_from_transport('action',{})
    assert j.get('traffic:action')['rawReceipt'] is None


def test_current_no_dispatch_not_remote_absence_and_new_instance_rejected(ended):
    a,calls,_,now,j,*_=ended;a.recover_cleanup('action');before=len(calls)
    new=FixedCommissioningBaseline(a.snapshot,a.journal,enabled=True)
    with pytest.raises(PolicyBlocked):new.current_no_dispatch('action')
    assert len(calls)==before
    now[0]+=100
    proof=a.current_no_dispatch('action')
    assert proof['observedAt']==now[0] and proof['remoteAbsenceClaimed'] is False
    assert j.get('traffic:action')['operationLifecycle']['started']['wall']==100.
    with pytest.raises(PolicyBlocked):a.current_absence('action')
    assert len(calls)==before  # no fake remote token audit or status request


@pytest.mark.parametrize('fault',['rollback','late_commit','clock_reverse'])
def test_no_dispatch_release_transaction_failure_keeps_unknown(ended,monkeypatch,fault):
    a,calls,_,now,j,*_=ended;original=j._capture_save;before=j.get('traffic:action')
    def save(db,row):
        result=original(db,row)
        if row.get('noDispatchClosure'):
            if fault=='rollback':raise OSError('fixture storage fail after write')
            now[0]+=16 if fault=='late_commit' else -1
        return result
    monkeypatch.setattr(j,'_capture_save',save)
    with pytest.raises(PolicyBlocked):a.recover_cleanup('action')
    assert j.get('traffic:action')==before


@pytest.mark.parametrize('fault',['wall_bool','mono_bool','wall_reverse','mono_reverse','dual','unknown_event','foreign_nonce','jobs'])
def test_lifecycle_schema_faults_rejected_even_rehashed(ended,fault):
    a,*_=ended;row=a.recover_cleanup('action');parent=ended[4].get('action');life=row['operationLifecycle']
    if fault=='wall_bool':life['started']['wall']=True
    elif fault=='mono_bool':life['started']['monotonic']=False
    elif fault=='wall_reverse':life['endedNoDispatch']['wall']=life['started']['wall']-1
    elif fault=='mono_reverse':life['endedNoDispatch']['monotonic']=life['started']['monotonic']-1
    elif fault=='dual':life['dispatchPossible']=deepcopy(life['started'])
    elif fault=='unknown_event':life['workersJoined']={}
    elif fault=='foreign_nonce':life['ownerRunNonce']='0'*32
    else:life['jobsSha256']='0'*64
    row['noDispatchClosure']['lifecycleSha256']=digest(life)
    with pytest.raises(PolicyBlocked):CommissioningTrafficJournal.validate_released(row,parent)


def test_worker_script_bytes_unchanged_against_prechange_backup():
    import ast
    backup=Path(__file__).resolve().parents[3]/'.cache/kubeadm-lab/onprem_batch_traffic.before-no-dispatch163.py'
    tree=ast.parse(backup.read_text(encoding='utf-8'))
    old=next(ast.literal_eval(n.value) for n in tree.body if isinstance(n,ast.Assign)
             and any(isinstance(t,ast.Name) and t.id=='WORKER_SCRIPT' for t in n.targets))
    assert hashlib.sha256(old.encode()).digest()==hashlib.sha256(batch_module.WORKER_SCRIPT.encode()).digest()
