"""Actual adapter + BatchTraffic + SQLite; explicitly fake Kubernetes transport."""
from copy import deepcopy
from types import SimpleNamespace
from datetime import datetime,timezone
import base64,json,threading,time
import pytest
from backend.onprem.scenarios.commissioning_traffic_adapter import FixedCommissioningBaseline,_BudgetSnapshot
from backend.onprem.evidence.commissioning_snapshot import CommissioningSnapshot
from backend.onprem.scenarios.commissioning_traffic_journal import CommissioningTrafficJournal
from backend.onprem.policy.policy import PolicyBlocked,canonical
from backend.onprem.scenarios.batch_traffic import BatchTraffic,worker_command,COMMISSIONING_PROFILE
from backend.onprem.runtime.kubeadm import TRAFFIC_IMAGE
from backend.onprem.tests.test_onprem_commissioning_traffic_journal import rig
from backend.onprem.tests.test_onprem_batch_commissioning import fixture


@pytest.fixture
def adapter(rig,monkeypatch):
    store,journal,other,jobs,pins,now,reserve=rig
    native=deepcopy(journal.get('action')['baseline']['native'])
    native.update(available=True,qosReadback='QoS Enable: 1',observedAt=100.,
        round={'roundId':'round','generation':18,'sequence':1,'policyRevision':0,'stage':'measuring_baseline'},
        podIncarnations={'amf':{'uid':'stable'}})
    def status(index):return {'name':'traffic','ready':True,'imageID':TRAFFIC_IMAGE,
        'containerID':'containerd://'+str(index)*64,'restartCount':0,'state':{'running':{'startedAt':'1970-01-01T00:01:30Z'}}}
    pods={}
    for index,pin in enumerate(pins,1):
        name=pin['pod'];receiver=name.startswith('n6-')
        labels={'cityverse.io/runtime':'kubeadm','cityverse.io/role':'upf','app.kubernetes.io/name':'n6-embb'} if receiver else {
            'cityverse.io/managed-by':'onprem-ue-controller','cityverse.io/generation':'18','cityverse.io/slice':'embb'}
        supis=sorted({j.supi for j in jobs if j.ue_pod==name})
        pods[name]={'metadata':{'name':name,'uid':pin['podUid'],'namespace':'free5gc-onprem','labels':labels,
            'annotations':{'cityverse.io/supis':json.dumps(supis)}},'spec':{'containers':[{'name':'traffic','image':TRAFFIC_IMAGE}]},
            'status':{'phase':'Running','containerStatuses':[status(index)]}}
        if receiver:native['receiver']={'podName':name,'podUid':pin['podUid'],'ip':'172.22.61.20',
            'observedAt':100.,'trafficContainer':deepcopy(status(index))}
    for index,role in enumerate(('target','control')):native[role]['session'].update(uplinkTeid=index+1,downlinkTeid=index+11)
    parent=journal.get('action');parent['baseline']['native']=deepcopy(native)
    with journal.connect() as db:db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(parent),'action'))
    _,records=fixture()
    for row in records.values():
        for k in ('startedAt','finishedAt','receiverStartedAt','receiverFinishedAt'):row[k]+=5
        for side in ('client','server'):row[side]['start']['timestamp']={'timesecs':105,'timemillisecs':105000}
    calls=[];fault=[None];observations=[0]
    def observe(self,target):
        observations[0]+=1
        result=deepcopy(native);result['observedAt']=datetime.fromtimestamp(now[0],timezone.utc).isoformat();result['receiver']['observedAt']=now[0]
        if fault[0]=='native_changed' and observations[0]>=3:result['control']['session']['uplinkTeid']=99
        self.outer_remaining()
        return result
    monkeypatch.setattr(_BudgetSnapshot,'observe',observe)
    def runner(argv,**kwargs):
        calls.append((deepcopy(argv),kwargs['timeout']))
        assert kwargs['timeout']>0
        if argv[:2]==['get','pods']:out=json.dumps({'items':list(pods.values())})
        elif argv[:2]==['get','pod']:
            p=deepcopy(pods[argv[2]])
            if fault[0]=='uid_changed' and any(a[0]=='exec' for a,_ in calls):p['metadata']['uid']='foreign'
            out=json.dumps(p)
        else:
            assert argv[0]=='exec' and argv[5:8]==['traffic','--','bash']
            command=argv[7:];role=command[4];code=0
            if fault[0]=='worker_error' and role=='client':raise RuntimeError('original worker failure')
            if role=='cancel':
                if fault[0]=='cancel_error':code=7
                if fault[0]=='cancel_ack':return SimpleNamespace(returncode=0,stdout='ACK')
                return SimpleNamespace(returncode=code,stdout='')
            if role in ('ready','client_ready'):out='READY'
            elif role=='release':now[0]=116.;out='RELEASED'
            else:
                keys=[line.split('\t')[0] for line in base64.b64decode(command[-1]).decode().splitlines()]
                side='server' if role=='server' else 'client';out=''
                for key in keys:
                    r=records[key];start=r['receiverStartedAt' if side=='server' else 'startedAt'];end=r['receiverFinishedAt' if side=='server' else 'finishedAt']
                    out+=f'BATCHv1\t{key}\t{start}\t{end}\t0\t'+base64.b64encode(json.dumps(r[side]).encode()).decode()+'\n'
            return SimpleNamespace(returncode=0,stdout=out)
        return SimpleNamespace(returncode=0,stdout=out)
    snapshot=object.__new__(CommissioningSnapshot)
    snapshot.__dict__.update(driver=SimpleNamespace(runner=runner,namespace='free5gc-onprem'),prefix=[],clock=lambda:now[0],
        monotonic=time.monotonic,pins=None,ambr=None,deadline=0,lock=threading.Lock())
    a=FixedCommissioningBaseline(snapshot,store,enabled=True)
    return a,calls,fault,now,journal,other,pods,records,observations


def test_actual_fixed_path_real_batch_receipt_and_two_sweeps(adapter):
    a,calls,fault,now,journal,*_=adapter
    result=a.run('action')
    assert result['baselineVerified'] and not result['effectVerified'] and not result['completeCapabilityPassed']
    row=journal.get('traffic:action')
    assert row['state']=='released' and row['cleanupVerified']
    assert row['baselineVerified'] is False  # journal records closure, not measured verdict
    assert len(row['closure']['sweeps'])==2
    assert all(len(s)==len(row['executionPins']) for s in row['closure']['sweeps'])
    commands=[c[7:] for c,_ in calls if c[0]=='exec']
    assert sum(c[4]=='cancel' for c in commands)==2*len(row['executionPins'])
    assert all(c[4] in ('server','client','ready','client_ready','release','cancel') for c in commands)
    with journal.connect() as db:assert db.execute('SELECT count(*) FROM commissioning_traffic_raw').fetchone()[0]==1
    before=len(calls)
    with pytest.raises(PolicyBlocked):a.run('action')
    assert len(calls)==before  # no rearm, no discovery or transport


@pytest.mark.parametrize('fault_name',['cancel_error','cancel_ack','uid_changed','native_changed','worker_error'])
def test_faults_do_not_claim_baseline_or_fake_closure(adapter,fault_name):
    a,calls,fault,now,journal,*_=adapter;fault[0]=fault_name
    with pytest.raises(Exception):a.run('action')
    row=journal.get('traffic:action')
    if fault_name in ('cancel_error','cancel_ack','uid_changed'):assert row['state']=='traffic_unknown'
    else:assert row['state']=='released'  # actual exact cleanup can succeed despite failed measurement
    assert row.get('baselineVerified') is not True
    assert any(c[0]=='exec' and c[11]=='cancel' for c,_ in calls) or fault_name=='uid_changed'


def test_default_off_and_foreign_journal_no_worker(adapter):
    a,calls,fault,now,journal,other,*_=adapter
    a.enabled=False
    with pytest.raises(PolicyBlocked):a.run('action')
    assert not calls
    a.enabled=True
    other.reserve({'id':'foreign','fingerprint':'x','state':'outcome_unknown'})
    with pytest.raises(PolicyBlocked):a.run('action')
    assert not any(c[0]=='exec' for c,_ in calls)


def test_original_worker_error_survives_throwing_cleanup_hook(adapter,monkeypatch):
    a,calls,fault,now,journal,*_=adapter;fault[0]='worker_error'
    original=a._cleanup_event
    def hook(event,at):
        original(event,at)
        if event=='sweep1_end':raise RuntimeError('observer failure')
    monkeypatch.setattr(a,'_cleanup_event',hook)
    with pytest.raises(RuntimeError,match='original worker failure'):a.run('action')
    # Both sweeps still execute; actual joins remain mandatory.
    assert len([c for c,_ in calls if c[0]=='exec' and c[11]=='cancel'])==2*len(a.pins)


def test_receipt_failure_quarantines_despite_actual_cancel(adapter,monkeypatch):
    a,calls,fault,now,journal,*_=adapter
    def failed(*args,**kwargs):raise OSError('durability failure')
    monkeypatch.setattr(a.journal,'receipt',failed)
    with pytest.raises(OSError,match='durability failure'):a.run('action')
    assert journal.get('traffic:action')['state']=='traffic_unknown'
    assert len([c for c,_ in calls if c[0]=='exec' and c[11]=='cancel'])==2*len(a.pins)


def test_remaining_is_passed_to_actual_runner_and_expiry_only_cancels(adapter):
    a,calls,*_=adapter;a.deadline=a.monotonic()+.05
    a._run(['get','pods','-n','free5gc-onprem','-o','json'])
    assert calls[-1][1]<=.050001
    a.deadline=a.monotonic()-1
    before=len(calls)
    with pytest.raises(PolicyBlocked):a._run(['get','pods'])
    assert len(calls)==before


def test_cleanup_owner_permits_exact_cancel_after_expiry_not_new_work(rig):
    s,j,o,jobs,pins,now,reserve=rig;reserve();s.claim('action');now[0]=200.
    assert s._cleanup_owner('action')['state']=='traffic_claimed'
    with pytest.raises(PolicyBlocked):s.check('action')


@pytest.mark.parametrize('fault',['image','container','label','supis','receiver_label','duplicate_uid'])
def test_actual_discovery_wrong_identity_never_launches(adapter,fault):
    a,calls,_,now,journal,other,pods,*_=adapter
    ue=next(p for n,p in pods.items() if n.startswith('cv-ue-'))
    receiver=next(p for n,p in pods.items() if n.startswith('n6-'))
    if fault=='image':ue['spec']['containers'][0]['image']='mutable:latest'
    if fault=='container':ue['status']['containerStatuses'][0]['containerID']='unknown'
    if fault=='label':ue['metadata']['labels']['cityverse.io/generation']='19'
    if fault=='supis':ue['metadata']['annotations']['cityverse.io/supis']='[]'
    if fault=='receiver_label':receiver['metadata']['labels']['cityverse.io/role']='foreign'
    if fault=='duplicate_uid':pods['copy']=deepcopy(ue)
    with pytest.raises(PolicyBlocked):a.run('action')
    assert not any(c[0]=='exec' for c,_ in calls)


def test_mutated_worker_classifier_rejected_before_transport(adapter,monkeypatch):
    a,calls,*_=adapter;original=a._execute
    def corrupt(pod,uid,argv,timeout):
        if argv[4]=='client':argv=argv[:-1]+[base64.b64encode(b'foreign').decode()]
        return original(pod,uid,argv,timeout)
    monkeypatch.setattr(a,'_execute',corrupt)
    with pytest.raises(PolicyBlocked):a.run('action')
    assert not any(c[0]=='exec' and c[11]=='client' for c,_ in calls)


def test_work_expiry_runs_only_exact_cleanup_and_preserves_failure(adapter,monkeypatch):
    a,calls,fault,now,journal,*_=adapter;original=a._execute
    def expire(pod,uid,argv,timeout):
        if argv[4]=='client':a.deadline=a.monotonic()-1
        return original(pod,uid,argv,timeout)
    monkeypatch.setattr(a,'_execute',expire)
    with pytest.raises(PolicyBlocked):a.run('action')
    assert not any(c[0]=='exec' and c[11]=='client' for c,_ in calls)
    assert len([c for c,_ in calls if c[0]=='exec' and c[11]=='cancel'])==2*len(a.pins)
    # Pre-cleanup durable receipt may have missed the deadline. No fabricated receipt.
    assert journal.get('traffic:action')['state']=='traffic_unknown'


def test_late_original_native_after_cleanup_not_redated(adapter,monkeypatch):
    a,calls,fault,now,journal,*_=adapter;original=a._cleanup_event
    def late(event,at):
        original(event,at)
        if event=='sweep2_end':now[0]+=15.1
    monkeypatch.setattr(a,'_cleanup_event',late)
    with pytest.raises(PolicyBlocked):a.run('action')
    assert journal.get('traffic:action').get('baselineVerified') is not True


def test_actual_budget_snapshot_caps_native_io_not_timeout_thread(adapter):
    a,*_=adapter
    observer=object.__new__(_BudgetSnapshot)
    observer.monotonic=lambda:10.;observer.deadline=22.;observer.outer_remaining=lambda:.125
    assert observer._remaining()==.125


def test_cleanup_hook_failure_after_success_blocks_result_but_drains_both_sweeps(adapter,monkeypatch):
    a,calls,fault,now,journal,*_=adapter;original=a._cleanup_event
    def broken(event,at):
        original(event,at)
        if event=='workers_joined':raise RuntimeError('hook-failed')
    monkeypatch.setattr(a,'_cleanup_event',broken)
    with pytest.raises(PolicyBlocked):a.run('action')
    assert len([c for c,_ in calls if c[0]=='exec' and c[11]=='cancel'])==2*len(a.pins)
    assert journal.get('traffic:action')['failure']['code']=='batch.cleanup_unverified'


def test_short_call_budget_includes_pre_get_and_never_launches_late(adapter,monkeypatch):
    a,calls,fault,now,journal,*_=adapter;original=a._pod
    def delayed(name,cleanup=False):
        value=original(name,cleanup)
        if getattr(a.local,'deadline',None) is not None and not cleanup:
            a.local.deadline=a.monotonic()-1  # model GET consuming the entire local budget
        return value
    monkeypatch.setattr(a,'_pod',delayed)
    with pytest.raises(PolicyBlocked):a.run('action')
    assert not any(c[0]=='exec' and c[11]!='cancel' for c,_ in calls)
    assert len([c for c,_ in calls if c[0]=='exec' and c[11]=='cancel'])==2*len(a.pins)
