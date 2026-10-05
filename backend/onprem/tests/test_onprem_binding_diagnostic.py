"""Age-only diagnostics: no live Kubernetes, time repair, or accepted caller proof."""
from copy import deepcopy
from datetime import datetime,timezone
import json,sys
from pathlib import Path
import pytest
from backend.onprem.scenarios import commissioning_traffic_adapter as module
from backend.onprem.policy.policy import PolicyBlocked
from backend.onprem.tests.test_onprem_commissioning_traffic_adapter import adapter,rig
from backend.onprem.tests.local_runner import require_current_runner

def stamp(value):return datetime.fromtimestamp(value,timezone.utc).isoformat()
def subject(now=100.):
    obj=object.__new__(module.FixedCommissioningBaseline)
    calls=[]
    def clock():calls.append('clock');return now
    obj.clock=clock
    return obj,calls

@pytest.mark.parametrize('native,receiver,reason',[
    (101.,100.,'native_future'),(85.,100.,'native_expired'),(84.,100.,'native_expired'),
    (100.,101.,'receiver_future'),(100.,85.,'receiver_expired'),
    (100.,True,'receiver_type'),(100.,'SECRET_PAYLOAD','receiver_type'),
    (100.,float('inf'),'receiver_nonfinite'),(100.,float('nan'),'receiver_nonfinite'),
])
def test_exact_original_predicate_age_without_leak_or_second_clock(native,receiver,reason):
    obj,calls=subject();payload={'observedAt':stamp(native),'receiver':{'observedAt':receiver}}
    with pytest.raises(PolicyBlocked):obj._binding_freshness(payload,'first_native_guard')
    value=obj.binding_diagnostic()
    assert value['reason']==reason and value['phase']=='first_native_guard'
    assert calls==['clock']
    assert 'SECRET_PAYLOAD' not in json.dumps(value,allow_nan=False)
    assert payload['observedAt']==stamp(native)

@pytest.mark.parametrize('age',[0.,14.999999])
def test_valid_original_ages_are_accepted_without_redating(age):
    obj,calls=subject();payload={'observedAt':stamp(100.-age),'receiver':{'observedAt':100.-age}}
    original=deepcopy(payload);obj._binding_freshness(payload,'initial_bindings')
    assert payload==original and calls==['clock']
    assert obj.binding_diagnostic()['reason']=='valid'

@pytest.mark.parametrize('payload,error,reason',[
    ({'receiver':{'observedAt':100.}},KeyError,'native_stamp_invalid'),
    ({'observedAt':'SECRET_MALFORMED','receiver':{'observedAt':100.}},ValueError,'native_stamp_invalid'),
    ({'observedAt':stamp(100.)},KeyError,'receiver_stamp_missing'),
    ({'observedAt':stamp(100.),'receiver':{}},KeyError,'receiver_stamp_missing'),
])
def test_missing_and_malformed_keep_original_exception_type(payload,error,reason):
    obj,calls=subject()
    with pytest.raises(error):obj._binding_freshness(payload,'first_native_guard')
    assert obj.binding_diagnostic()['reason']==reason
    assert 'SECRET' not in json.dumps(obj.binding_diagnostic())

def test_need_original_exception_identity_preserved(monkeypatch):
    obj,calls=subject();original=PolicyBlocked('private detail')
    def fail(ok):
        if not ok:raise original
    monkeypatch.setattr(module,'need',fail)
    with pytest.raises(PolicyBlocked) as caught:
        obj._binding_freshness({'observedAt':stamp(85.),'receiver':{'observedAt':100.}},'first_native_guard')
    assert caught.value is original
    assert 'private detail' not in json.dumps(obj.binding_diagnostic())

@pytest.mark.parametrize('now',[float('nan'),float('inf')])
def test_nonfinite_clock_never_exports_nonfinite_age(now):
    obj,_=subject(now)
    with pytest.raises(PolicyBlocked):obj._binding_freshness({'observedAt':stamp(100.),'receiver':{'observedAt':100.}},'initial_bindings')
    assert obj.binding_diagnostic()['nativeAgeSeconds'] is None
    json.dumps(obj.binding_diagnostic(),allow_nan=False)

@pytest.mark.parametrize('corrupt',[{'extra':'SECRET'}, {'phase':['SECRET']}, {'reason':'SECRET'}, {'nativeAgeSeconds':float('nan')}, {'receiverType':True}])
def test_projection_rejects_unbounded_or_invalid_diagnostic(corrupt):
    obj,_=subject();obj._binding_freshness({'observedAt':stamp(100.),'receiver':{'observedAt':100.}},'initial_bindings')
    obj._binding_age_diagnostic.update(corrupt)
    assert obj.binding_diagnostic() is None

def test_real_run_failed_latest_not_initial_no_worker_or_reobserve(adapter,monkeypatch,tmp_path):
    a,calls,fault,now,journal,other,pods,records,observations=adapter
    observe=module._BudgetSnapshot.observe
    def expired(self,target):
        value=observe(self,target)
        if observations[0]==2:value['observedAt']=stamp(now[0]-15.)
        return value
    monkeypatch.setattr(module._BudgetSnapshot,'observe',expired)
    with pytest.raises(PolicyBlocked) as caught:a.run('action')
    assert observations[0]==2 and not any(argv[0]=='exec' for argv,_ in calls)
    value=a.binding_diagnostic()
    assert value['phase']=='first_native_guard' and value['reason']=='native_expired'
    assert value['nativeAgeSeconds']==15.
    assert a.native['observedAt']!=stamp(now[0]-15.)
    # Actual retained runner projection; no new native read or exception wrapping.
    sys.path.insert(0,str(require_current_runner().parent))
    import two_ue_baseline_arm117 as runner
    inv=tmp_path/'inventory.json';inv.write_text('{}')
    def invoke(_experiment,_snapshot):raise caught.value
    experiment=runner.RetainedExperiment(invoke,journal,inv,action_id='action')
    experiment.baseline=a
    with pytest.raises(PolicyBlocked) as repeated:experiment({'roundId':'round','generation':18})
    assert repeated.value is caught.value
    assert experiment.diagnostics()['baselineBindingFreshness']==value
    assert observations[0]==2

def test_real_success_reports_final_check_and_does_not_add_observer_reads(adapter):
    a,*rest=adapter;observations=rest[-1]
    assert a.run('action')['baselineVerified']
    assert observations[0]==3
    assert a.binding_diagnostic()['phase']=='final_freshness'
    assert a.binding_diagnostic()['reason']=='valid'

def test_unavailable_new_native_never_exports_prior_valid_age(adapter,monkeypatch):
    a,*_=adapter;original=module._BudgetSnapshot.observe;count=[0]
    def unavailable(self,target):
        count[0]+=1
        if count[0]==2:return {'available':False,'failureStage':'receiver'}
        return original(self,target)
    monkeypatch.setattr(module._BudgetSnapshot,'observe',unavailable)
    with pytest.raises(PolicyBlocked):a.run('action')
    assert a.binding_diagnostic() is None and count[0]==2
