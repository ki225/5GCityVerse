"""Real typed baseline/SQLite/capture lifecycle, explicit fake native transports."""
from copy import deepcopy
from datetime import datetime,timezone
import hashlib,json
import pytest
from backend.onprem.policy.policy import PolicyBlocked,canonical
from backend.onprem.evidence.commissioning_capture import CommissioningCapturePhase
from backend.onprem.scenarios.commissioning_traffic_adapter import _BudgetSnapshot
from backend.onprem.policy.policy_resources import CaptureResources
from backend.onprem.evidence.capture_contract import canonical as wire
from backend.onprem.tests.test_onprem_commissioning_traffic_adapter import adapter,rig
from backend.onprem.tests.test_onprem_policy_v2_builder import prepared
from backend.onprem.tests.test_onprem_policy_resources import Transport


@pytest.fixture
def integrated(adapter,prepared,monkeypatch):
    baseline,calls,fault,now,journal,other,pods,raw,_=adapter
    n5,binding,profile,snapshot,template,n5calls=prepared
    n5.journal=journal;n5.clock=lambda:now[0];n5.commissioning_enabled=True
    original=_BudgetSnapshot.observe
    def observe(self,target):
        old=original(self,target);n=deepcopy(template);stamp=datetime.fromtimestamp(now[0],timezone.utc).isoformat()
        n.update(round=deepcopy(old['round']),receiver=old['receiver'],netns=4026532325,observedAt=stamp)
        n['upf']['epoch']=old['upf']['epoch'];n['upf']['observedAt']=stamp
        n['upf']['qosObservation'].update(epoch=old['upf']['epoch'],observedAt=stamp)
        for role in ('target','control'):
            n[role]['binding']=old[role]['binding'];n[role]['session']=old[role]['session']
            n[role]['amf'].update(supi=n[role]['binding']['supi'],bindingScope={
                k:n['round'][k] for k in ('roundId','generation','policyRevision','stage')})
            for k in ('observedAt','bindingObservedAt','nativeBindingObservedAt'):n[role]['amf'][k]=stamp
        for pod in n['podIncarnations'].values():
            if pod['labels'].get('app.kubernetes.io/name')=='upf-embb':pod['uid']='30000000-0000-0000-0000-000000000001'
        return n
    monkeypatch.setattr(_BudgetSnapshot,'observe',observe)
    baseline.snapshot.outer_remaining=lambda:38
    baseline.snapshot.observe=lambda target:observe(baseline.snapshot,target)
    runner=baseline.snapshot.driver.runner
    def fixed_transport(argv,**kwargs):
        if argv[0]=='exec' and argv[11]=='status':
            calls.append((deepcopy(argv),kwargs['timeout']))
            return __import__('types').SimpleNamespace(returncode=0,
                stdout='ABSENTv2 '+argv[12]+' '+'a'*64+'\n')
        return runner(argv,**kwargs)
    baseline.snapshot.driver.runner=fixed_transport
    native=baseline.snapshot.observe('unused');b=native['target']['binding']
    binding={k:b[k] for k in ('supi','dnn','sst','sd','smContextRef','podUid','tun')}
    binding.update(ip=b['ueIp'],generation=18)
    snapshot.update(generation=18,observedAt=100.)
    with journal.connect() as db:db.execute('DELETE FROM policy_actions WHERE id=?',('action',))
    resources=CaptureResources(journal=journal,inventory=baseline.journal.inventory,transport=None,
        keys={'capture-v2':b'k'*32},enabled=True,clock=lambda:now[0])
    phase=CommissioningCapturePhase(baseline.snapshot,n5,resources,key=b'k'*32,key_id='capture-v2',enabled=True,clock=lambda:now[0])
    intent=phase._intent({'id':'action','roundId':'round'},native)
    transport=Transport(intent,lambda:now[0]);resources.transport=transport
    send=transport.channel.send
    def channel_send(value,**kwargs):
        send(value,**kwargs)
        if value['type']=='arm':
            token=hashlib.sha256(wire(value['envelope'])).hexdigest();i=value['envelope']['intent']
            transport.channel.frames=[{'schema':'cityverse.capture-worker/v1','actionId':'action','token':token,
                'type':'ready','sequence':1,'policyEffectClaimed':False,'process':transport.process_value,
                'startedAt':now[0],'deadline':i['expiresAt']}]
        elif value['type']=='cancel':transport.present=False;transport.channel.done=True
    transport.channel.send=channel_send
    transport.advance=lambda:now.__setitem__(0,now[0]+.001)
    return phase,baseline,binding,profile,snapshot,transport,now,n5calls,calls,fault


def invoke(r):
    p,b,binding,profile,snapshot,*_=r
    return p.baseline_then_arm('action','round',binding,profile,snapshot,b)


def test_real_baseline_then_arm_and_exact_close_no_n5(integrated):
    p,b,_,_,snapshot,t,now,n5,calls,fault=integrated
    result=invoke(integrated)
    assert result=={'baselineVerified':True,'captureArmed':True,'captureClosed':True,
        'n5Dispatched':False,'effectVerified':False,'completeCapabilityPassed':False}
    parent=p.adapter.journal.get('action');traffic=p.adapter.journal.get('traffic:action')
    assert parent['snapshot']['observedAt']==snapshot['observedAt']==100.
    assert parent['armPreparation']['validationSnapshot']['observedAt']!=100.
    assert all(canonical(parent[k])==canonical(v) for k,v in traffic['parentFence'].items())
    assert parent['state']=='released' and traffic['state']=='released'
    assert parent['maintenanceClosure']['originalState']=='guard_rejected'
    assert parent['maintenanceClosure']['n5Dispatched'] is False
    assert parent['maintenanceClosure']['policyRestorationClaimed'] is False
    assert p.adapter.journal.get('capture:action')['state']=='released'
    assert len([a for a,_ in calls if a[0]=='exec' and a[11]=='cancel'])==2*len(b.pins)
    assert not n5 and t.launches==1
    count=len(calls)
    with pytest.raises(PolicyBlocked):invoke(integrated)
    assert len(calls)==count and t.launches==1 and not n5


@pytest.mark.parametrize('fault',['cancel_ack','worker_error','native_changed'])
def test_failed_baseline_never_arms(integrated,fault):
    p,b,_,_,_,t,now,n5,calls,f=integrated;f[0]=fault
    with pytest.raises(Exception):invoke(integrated)
    assert not t.launches and not n5


def test_unknown_arm_or_unproven_cancel_stays_quarantined(integrated):
    p,b,_,_,_,t,now,n5,*_=integrated
    t.channel.send=lambda value,**kwargs:None  # no ready frame or physical exit
    with pytest.raises(PolicyBlocked):invoke(integrated)
    assert p.adapter.journal.get('capture:action')['state']=='capture_unknown'
    assert t.launches==1 and not n5
    with pytest.raises(PolicyBlocked):invoke(integrated)
    assert t.launches==1


@pytest.mark.parametrize('fault',['wrong_key','disabled','foreign','untyped','stale_after_baseline','receiver_changed'])
def test_guard_faults_no_n5_no_arm(integrated,fault,monkeypatch):
    p,b,_,_,_,t,now,n5,*_=integrated
    if fault=='wrong_key':p.key_id='old-key'
    if fault=='disabled':p.enabled=False
    if fault=='foreign':
        from backend.onprem.policy.policy import PolicyJournal
        paths=json.loads(b.journal.inventory.read_text())['journals']
        PolicyJournal(paths[1]).reserve({'id':'foreign','fingerprint':'x','state':'outcome_unknown'})
    if fault=='untyped':
        with pytest.raises(PolicyBlocked):p.baseline_then_arm('action','round',integrated[2],integrated[3],integrated[4],object())
        assert not t.launches and not n5;return
    if fault in ('stale_after_baseline','receiver_changed'):
        original=b.run
        def run(action):
            result=original(action)
            if fault=='stale_after_baseline':now[0]+=16
            else:
                read=p.snapshot.observe
                def changed(target):
                    n=read(target);n['receiver']['podUid']='foreign';return n
                monkeypatch.setattr(p.snapshot,'observe',changed)
            return result
        monkeypatch.setattr(b,'run',run)
    with pytest.raises(Exception):invoke(integrated)
    assert not t.launches and not n5


def test_actual_arm_expiry_is_not_renewed_and_slow_arm_is_not_success(integrated):
    p,b,_,_,_,t,now,n5,*_=integrated
    send=t.channel.send
    def slow(value,**kwargs):
        send(value,**kwargs)
        if value['type']=='arm':now[0]+=16
    t.channel.send=slow
    with pytest.raises(PolicyBlocked):invoke(integrated)
    arms=[v for v in t.channel.sent if v['type']=='arm']
    assert len(arms)==1 and arms[0]['envelope']['intent']['expiresAt']-arms[0]['envelope']['intent']['issuedAt']==45
    assert p.adapter.journal.get('capture:action')['state']=='capture_unknown'
    assert not n5


def test_ready_then_cancel_ack_without_absence_is_unknown(integrated):
    p,b,_,_,_,t,now,n5,*_=integrated
    send=t.channel.send
    def ack_only(value,**kwargs):
        if value['type']=='cancel':t.channel.sent.append(deepcopy(value))
        else:send(value,**kwargs)
    t.channel.send=ack_only
    with pytest.raises(PolicyBlocked):invoke(integrated)
    assert p.adapter.journal.get('capture:action')['state']=='capture_unknown'
    assert p.adapter.journal.get('action')['maintenanceArm']['captureClosed'] is False
    assert not n5


def test_prearm_durable_write_failure_never_launches(integrated,monkeypatch):
    p,b,_,_,_,t,now,n5,*_=integrated
    transition=p.adapter.journal.transition
    def failed(*args,**kwargs):
        if 'armPreparation' in kwargs:raise OSError('durable preparation failed')
        return transition(*args,**kwargs)
    monkeypatch.setattr(p.adapter.journal,'transition',failed)
    with pytest.raises(OSError):invoke(integrated)
    assert not t.launches and not n5


@pytest.fixture
def closed_children(integrated,monkeypatch):
    p=integrated[0];close=p.adapter.close_baseline_capture
    def stop(*args):raise RuntimeError('stop before parent closure')
    monkeypatch.setattr(p.adapter,'close_baseline_capture',stop)
    with pytest.raises(RuntimeError,match='stop before parent closure'):invoke(integrated)
    monkeypatch.setattr(p.adapter,'close_baseline_capture',close)
    assert p.adapter.journal.get('action')['state']=='guard_rejected'
    return integrated


@pytest.mark.parametrize('fault',['uri','callback','acceptedAt','dispatch','parent_hash','foreign',
    'traffic_unknown','capture_unknown','raw_tamper','raw_missing','closure_ack','capture_process',
    'capture_epoch','capture_status','capture_checkpoint','missing_capture','inventory','stale'])
def test_no_post_closure_refuses_uncertainty_or_tamper(closed_children,fault):
    p,b,_,_,_,t,now,n5,*_=closed_children;j=p.adapter.journal
    if fault=='stale':t.advance=lambda:now.__setitem__(0,now[0]+16)
    elif fault=='inventory':b.journal.inventory.write_text('{}')
    elif fault=='foreign':
        from backend.onprem.policy.policy import PolicyJournal
        path=json.loads(b.journal.inventory.read_text())['journals'][1]
        PolicyJournal(path).reserve({'id':'foreign','fingerprint':'x','state':'outcome_unknown'})
    else:
        with j.connect() as db:
            if fault=='raw_tamper':db.execute("UPDATE commissioning_traffic_raw SET raw_json='{}'")
            elif fault=='raw_missing':db.execute('DELETE FROM commissioning_traffic_raw')
            elif fault=='missing_capture':db.execute("DELETE FROM policy_actions WHERE id='capture:action'")
            else:
                ident='traffic:action' if fault in ('traffic_unknown','closure_ack') else 'capture:action' if fault.startswith('capture_') else 'action'
                row=j.get(ident)
                if fault=='uri':row['uri']='http://pcf/app-sessions/owned'
                if fault=='callback':row['callbackRegistration']={'source':'owned-af-callback-registrar'}
                if fault=='acceptedAt':row['acceptedAt']=100
                if fault=='dispatch':row['dispatchStartedAt']=100
                if fault=='parent_hash':row['snapshot']['sequence']+=1
                if fault in ('traffic_unknown','capture_unknown'):row['state']=fault
                if fault=='closure_ack':row['closure']['sweeps'][0][0]['stdout']='ACK'
                if fault=='capture_process':row['closureProof']['processAbsent']=False
                if fault=='capture_epoch':row['closureProof']['epoch']='foreign'
                if fault=='capture_status':row['processStatuses']=[]
                if fault=='capture_checkpoint':row['checkpoints'][0]['frame']['type']='pfcp_accepted'
                db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(row),ident))
    with pytest.raises(Exception):p.adapter.close_baseline_capture('action',p,b)
    assert j.get('action')['state']=='guard_rejected' and not n5


def test_restart_can_close_durable_known_children_but_never_reexecute(closed_children):
    from copy import copy
    from backend.onprem.policy.policy import PolicyJournal
    p,b,_,_,_,t,now,n5,calls,*_=closed_children
    new_adapter=copy(p.adapter);new_adapter.journal=PolicyJournal(p.adapter.journal.path)
    # Remove the instance-bound method installed by the stop-before-close fixture.
    new_adapter.__dict__.pop('close_baseline_capture',None)
    restarted=copy(p);restarted.adapter=new_adapter
    before=len(calls)
    result=new_adapter.close_baseline_capture('action',restarted,b)
    assert result['state']=='released' and result['maintenanceClosure']['originalState']=='guard_rejected'
    with pytest.raises(PolicyBlocked):new_adapter.close_baseline_capture('action',restarted,b)
    with pytest.raises(PolicyBlocked):invoke(closed_children)
    assert all(argv[11]=='status' for argv,_ in calls[before:] if argv[0]=='exec') and t.launches==1 and not n5


def test_delayed_physical_close_uses_historical_baseline_and_current_absence(integrated):
    """Old measurements stay old; current typed status proves release only."""
    p,b,_,_,_,t,now,n5,*_=integrated
    send=t.channel.send
    def delayed(value,**kwargs):
        if value['type']=='arm':now[0]+=.5
        if value['type']=='cancel':now[0]+=16
        send(value,**kwargs)
    t.channel.send=delayed
    result=invoke(integrated)
    assert result['captureClosed'] and result['n5Dispatched'] is False
    capture=p.adapter.journal.get('capture:action')
    assert capture['state']=='released' and capture['closureProof']['processAbsent'] is True
    assert now[0]-capture['closureProof']['observedAt']<1
    assert p.adapter.journal.get('traffic:action')['state']=='released'
    parent=p.adapter.journal.get('action')
    assert parent['state']=='released'
    proof=parent['maintenanceClosure']
    assert now[0]-proof['historicalBaselineAcceptedAt']>15
    assert proof['historicalBaselineAcceptedAt']==parent['armPreparation']['baselineAcceptance']['validatedAt']
    assert proof['historicalBaselineAcceptedAt']<proof['historicalCaptureReadyAt']
    assert now[0]-proof['currentTrafficAbsence']['observedAt']<15
    assert parent['snapshot']['observedAt']==100.
    assert not n5


@pytest.mark.parametrize('fault',['missing_acceptance','acceptance_hash','receipt_hash','acceptance_old',
    'acceptance_late','windows','current_capture_uid','current_capture_container','current_capture_boot',
    'current_capture_status','current_traffic_missing_manifest','current_traffic_legacy','current_traffic_uid','combined_age'])
def test_historical_and_current_proofs_fail_closed_independently(closed_children,fault):
    p,b,_,_,_,t,now,n5,calls,*_=closed_children;j=p.adapter.journal
    now[0]+=60  # restart/delayed closure must NOT re-date old measurements
    if fault.startswith('acceptance') or fault in ('missing_acceptance','receipt_hash','windows'):
        row=j.get('action');prep=row['armPreparation']
        if fault=='missing_acceptance':del prep['baselineAcceptance']
        if fault=='acceptance_hash':prep['acceptanceSha256']='0'*64
        if fault=='receipt_hash':prep['baselineAcceptance']['receiptSha256']='0'*64
        if fault=='windows':prep['baselineReceipt']['windows'][0]['finishedAt']+=1
        if fault in ('acceptance_old','acceptance_late'):
            prep['baselineAcceptance']['validatedAt']+=(-30 if fault=='acceptance_old' else 30)
            prep['acceptanceSha256']=hashlib.sha256(canonical(prep['baselineAcceptance']).encode()).hexdigest()
        with j.connect() as db:db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(row),'action'))
    elif fault=='current_capture_uid':t.uid='replacement'
    elif fault=='current_capture_container':t.container='replacement'
    elif fault=='current_capture_boot':t.process_value['bootId']='replacement'
    elif fault=='current_capture_status':
        original=t.status
        def status(envelope):
            value=original(envelope);value['token']='foreign';return value
        t.status=status
    else:
        original=b.snapshot.driver.runner;advanced=False
        if fault=='combined_age':t.advance=lambda:now.__setitem__(0,now[0]+6)
        def run(argv,**kwargs):
            nonlocal advanced
            result=original(argv,**kwargs)
            if argv[0]=='exec':
                if fault=='current_traffic_missing_manifest':result.returncode=4;result.stdout=''
                if fault=='current_traffic_legacy':result.stdout=result.stdout.replace('ABSENTv2','ABSENTv1')
                if fault=='combined_age' and not advanced:now[0]+=10;advanced=True
            if fault=='current_traffic_uid' and argv[:2]==['get','pod']:
                value=json.loads(result.stdout);value['metadata']['uid']='replacement';result.stdout=json.dumps(value)
            return result
        b.snapshot.driver.runner=run
    before=len(calls)
    with pytest.raises(Exception):p.adapter.close_baseline_capture('action',p,b)
    assert j.get('action')['state']=='guard_rejected' and not n5
    assert all(argv[11]=='status' for argv,_ in calls[before:] if argv[0]=='exec')


def test_restart_delayed_close_retains_validation_time_and_only_reads_current_status(closed_children):
    from copy import copy
    p,b,_,_,_,t,now,n5,calls,*_=closed_children
    original=p.adapter.journal.get('action');now[0]+=100
    restarted=copy(p);restarted.adapter=copy(p.adapter)
    restarted.adapter.__dict__.pop('close_baseline_capture',None)
    before=len(calls)
    closed=restarted.adapter.close_baseline_capture('action',restarted,b)
    assert closed['state']=='released'
    assert closed['armPreparation']==original['armPreparation'] and closed['snapshot']==original['snapshot']
    assert all(argv[11]=='status' for argv,_ in calls[before:] if argv[0]=='exec')
    assert t.launches==1 and not n5


@pytest.mark.parametrize('fault',['stale','tamper','missing','failure'])
def test_durable_baseline_revalidation_not_caller_json(adapter,fault):
    b,calls,_,now,journal,*_=adapter
    b.run('action');assert b.verified_receipt('action')['baselineVerified']
    if fault=='stale':now[0]+=16
    else:
        with journal.connect() as db:
            if fault=='tamper':db.execute("UPDATE commissioning_traffic_raw SET raw_json='{}'")
            if fault=='missing':db.execute('DELETE FROM commissioning_traffic_raw')
            if fault=='failure':
                row=journal.get('traffic:action');row['failure']={'code':'failed'}
                db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(row),'traffic:action'))
    with pytest.raises(PolicyBlocked):b.verified_receipt('action')
