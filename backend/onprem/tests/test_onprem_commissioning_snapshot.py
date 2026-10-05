"""Readonly native contract fixtures; synthetic two-UE case is not live proof."""
from copy import deepcopy
import json,sqlite3,time
from pathlib import Path
from types import SimpleNamespace
import pytest
from backend.onprem.evidence.commissioning_snapshot import CommissioningSnapshot
from backend.onprem.evidence.commissioning_preflight import configured_commissioning_preflight
from backend.onprem.tests.test_onprem_amf_binding_provider import Rig
from backend.onprem.tests.test_onprem_amf_ambr import ts
from backend.onprem.scenarios.rounds import RoundLedger
from backend.onprem.runtime.ue import UEController,GenerationStore,EvidenceVerifier
from backend.onprem.runtime.kubeadm import TRAFFIC_IMAGE

BUSYBOX_ACTUAL='3: n6    inet 172.22.61.20/24 brd 172.22.61.255 scope global n6\\       valid_lft forever preferred_lft forever\n'

def test_actual_busybox_receiver_output():
    from backend.onprem.evidence.commissioning_snapshot import receiver_address
    assert receiver_address(BUSYBOX_ACTUAL)=='172.22.61.20'

@pytest.mark.parametrize('value',['','Usage: ip',BUSYBOX_ACTUAL*2,
    BUSYBOX_ACTUAL.replace('3: n6','3: eth0'),BUSYBOX_ACTUAL.replace('/24','/99'),
    BUSYBOX_ACTUAL.replace('172.22.61.20','127.0.0.1'),BUSYBOX_ACTUAL.replace('scope global','scope host'),
    BUSYBOX_ACTUAL.replace('172.22.61.255','172.22.61.254'),BUSYBOX_ACTUAL+'unexpected\n'])
def test_busybox_receiver_malformed_or_foreign_refused(value):
    from backend.onprem.evidence.commissioning_snapshot import receiver_address
    with pytest.raises(Exception):receiver_address(value)

@pytest.mark.parametrize('fault',['command_error','stale'])
def test_receiver_read_failure_and_original_timestamp_expiry(tmp_path,fault):
    f=Fixture(tmp_path);original=f.driver.runner;now=[100.]
    f.factory.clock=lambda:now[0]
    def run(args,**kwargs):
        value=original(args,**kwargs)
        if 'address' in args:
            if fault=='command_error':return SimpleNamespace(returncode=1,stdout='Usage: ip')
            now[0]=116.
        return value
    f.driver.runner=run;out=f.factory.observe(f.rig.supi)
    assert not out['available']
    assert out['failureStage']==('receiver'if fault=='command_error'else'freshness')

class Fixture:
    def __init__(self,tmp_path):
        self.rig=Rig();r=self.rig
        epoch='00000000-0000-0000-0000-000000000001:net:[123]:6:00000000-0000-0000-0000-000000000002'
        first=deepcopy(r.owned);first.update(pfcpSeid='5',upfEpoch=epoch)
        second={**first,'supi':'imsi-208930100000007','sessionId':'8','smContextRef':'urn:uuid:control','ueIp':'10.101.0.22','tun':'uesimtun3','pfcpSeid':'6'}
        r.round.update(perUe=[first,second],allocation={'total':2},sequence=1)
        r.round['connectivityEvidence']['identities']=deepcopy(r.round['perUe'])
        self.pods=[];self.calls=[];self.change=lambda phase,value:value
        for app in ('free5gc-amf','gnb-embb','gnb-urllc','gnb-mmtc','gnb-v2x','upf-embb','n6-embb'):
            name='amf-one' if app=='free5gc-amf' else app+'-one';containers=['amf'] if app=='free5gc-amf' else ['upf-embb','upf-evidence'] if app=='upf-embb' else [app,'traffic'] if app=='n6-embb' else [app]
            labels={'app.kubernetes.io/name':app,'nf':'amf'} if app=='free5gc-amf' else {'app.kubernetes.io/name':app,'cityverse.io/runtime':'kubeadm','cityverse.io/role':'upf' if app=='upf-embb' else 'ran'}
            self.pods.append({'metadata':{'name':name,'namespace':'free5gc-onprem','uid':name+'-uid','labels':labels},'status':{'phase':'Running','containerStatuses':[{'name':c,'ready':True,'containerID':'containerd://'+c,'imageID':'image@sha256:'+'a'*64,'restartCount':0,'state':{'running':{'startedAt':ts(1)}}} for c in containers]}})
            if app=='n6-embb':
                self.pods[-1]['metadata']['labels']['cityverse.io/role']='upf'
                self.pods[-1]['spec']={'containers':[{'name':'traffic','image':TRAFFIC_IMAGE}]}
                self.pods[-1]['status']['containerStatuses'][-1]['imageID']=TRAFFIC_IMAGE
        self.upf={'schemaVersion':'cityverse.upf/v1','source':'gtp5g-netlink','upf':'upf-embb','available':True,'errors':[],'residuals':[],'moduleVersion':'0.10.1','epoch':epoch,'netns':'net:[123]','observedAt':ts(100),
            'sessions':[{'ip':x['ueIp'],'pfcpSeid':x['pfcpSeid'],'upf':'upf-embb','uplinkTeid':100+int(x['pfcpSeid']),'downlinkTeid':1000+int(x['pfcpSeid']),'evidence':'kernel-installed-pdr-far','observedAt':ts(100)} for x in (first,second)],'pdrs':[],'qers':[],
            'qosObservation':{'available':True,'enabled':True,'errors':[],'source':'/proc/gtp5g/qos','scope':'kernel-module','readback':'QoS Enable: 1','epoch':epoch,'observedAt':ts(100)}}
        for row in (first,second):
            seid=int(row['pfcpSeid'])
            self.upf['pdrs'] += [{'seid':seid,'id':i,'ip':row['ueIp'],'qerIds':[1],'ulTeid':100+seid if i==1 else None} for i in (1,2)]
            self.upf['qers'].append({'seid':seid,'id':1})
        callback=deepcopy(self.pods[0]);callback['metadata'].update(name='cityverse-af-callback-one',uid='callback-uid',labels={})
        callback['status']['containerStatuses'][0]['name']='callback';self.pods.insert(-1,callback)
        self.driver=SimpleNamespace(context='kubeadm-test',namespace='free5gc-onprem',runner=self.run)
        self.controller=object.__new__(UEController)
        self.controller.driver=self.driver;self.controller.store=GenerationStore(tmp_path/'native.sqlite3')
        self.controller._needs_recovery=False;self.controller._bootstrap_result={};self.controller.verifier=EvidenceVerifier()
        self.ledger=RoundLedger(tmp_path/'round.sqlite3')
        self.save(r.round,self.native())
        config=tmp_path/'config';config.write_text('fixture')
        self.factory=CommissioningSnapshot(self.controller,self.ledger,kubectl=tmp_path/'kubectl.exe',kubeconfig=config,clock=lambda:100.,monotonic=lambda:100.)
    def save(self,round_value,native):
        with self.ledger.connection() as db:
            db.execute('DELETE FROM rounds')
            db.execute('INSERT INTO rounds(round_id,request_id,fingerprint,snapshot) VALUES(?,?,?,?)',('fixture','fixture','fixture',json.dumps(round_value)))
        with self.controller.store.connect() as db:
            db.execute('DELETE FROM generations')
            db.execute('INSERT INTO generations(id,desired,allocation,created,status) VALUES(?,?,?,?,?)',(132,'{}','[]',100,json.dumps(native)))
    def native(self):
        return {'runtime':'kubeadm','generation':132,'errors':[],'observedAt':ts(100),'perUe':[{**x,'ip':x['ueIp'],'interface':x['tun'],'generation':132,'registered':True,'pduEstablished':True,'trafficVerified':True,'observedAt':ts(100)} for x in self.rig.round['perUe']]}
    def run(self,args,**kwargs):
        self.calls.append(args);args=args[5:]
        if args[:2]==['get','pods']:value=self.change('pods',{'items':deepcopy(self.pods)})
        elif args[:2]==['get','pod']:value=self.change('pod',deepcopy(next(p for p in self.pods if p['metadata']['name']==args[2])))
        elif '--raw' in args:
            if '/v1/upf-state' in args[-1]:value=self.change('upf',deepcopy(self.upf))
            else:
                value=[]
                for i,x in enumerate(self.rig.round['perUe']):
                    value.append({'Supi':x['supi'],'AccessType':'3GPP_ACCESS','CmState':'CONNECTED','PduSessions':[{'Dnn':x['dnn'],'PduSessionId':x['sessionId'],'Sd':x['sd'],'SmContextRef':x['smContextRef'],'Sst':str(x['sst'])}],
                        'ueAmbrObservation':{**self.rig.raw,'supi':x['supi'],'amfUeNgapId':str(42+i),'ranUeNgapId':str(7+i)}})
        else:
            assert args[0]=='exec'
            if '/v1/upf-state' in args[-1]:
                assert args[1]=='cityverse-af-callback-one' and args[5]=='callback'
                return SimpleNamespace(returncode=0,stdout=json.dumps(self.change('upf',deepcopy(self.upf))))
            if 'address' in args:
                assert args[-7:]==['ip','-o','-4','address','show','dev','n6']
                rows=self.change('receiver_ip',[{'ifname':'n6','addr_info':[{'family':'inet','scope':'global','local':'172.22.61.20'}]}])
                value=''.join('3: '+row['ifname']+'    inet '+a['local']+'/24 brd 172.22.61.255 scope '+a['scope']+' n6\\       valid_lft forever preferred_lft forever\n' for row in rows for a in row['addr_info'])
                return SimpleNamespace(returncode=0,stdout=value)
            if args[-1]=='--dump':return SimpleNamespace(returncode=0,stdout='UERANSIM-gnb-embb')
            assert args[-1]=='ue-list';value=[{'ue-id':7+i,'ran-ngap-id':7+i,'amf-ngap-id':42+i} for i in range(2)]
        return SimpleNamespace(returncode=0,stdout=json.dumps(value))

def test_actual_provider_factory_path_reads_three_observations_per_ue(tmp_path):
    f=Fixture(tmp_path);out=f.factory.observe(f.rig.supi)
    assert out['available'] and out['qosReadback']=='QoS Enable: 1'
    assert out['target']['binding']['sessionId']=='7' and out['control']['binding']['sessionId']=='8'
    assert out['capabilities']=={'staticPolicy':False,'aiPolicy':False} and not out['commissioningReady']
    assert not out['captureEvidence']['available'] and not out['effectEvidence']['available']
    assert sum('/registered-ue-context' in str(x) for x in f.calls)==6

def test_free_ran_snapshot_is_readable_but_never_critical_operation_eligible(tmp_path):
    f=Fixture(tmp_path);f.driver.backend='free-ran-ue';original=f.factory._discover
    class LowerTrust:
        def read_observation(self,supi):
            return {'available':True,'source':'amf+smf-pdu-native+free-ran-ue-imsi-sctp/v1','reason':None,
                    'observedAt':ts(100),'nativeBindingObservedAt':ts(100),'bindingObservedAt':ts(100),
                    'supi':supi,'accessType':'3GPP_ACCESS','ueAmbrMbps':{'ul':5,'dl':6},
                    'bindingTrust':'observation-only-no-per-ue-ngap-binding','strongBinding':False,
                    'independentNgapProvenance':False,'enforcementVerified':False}
    def discover():
        value=original();f.factory.ambr=LowerTrust();return value
    f.factory._discover=discover
    out=f.factory.observe(f.rig.supi)
    assert out['available'] is True and out['source']=='layered-native-ue-observation/v1'
    assert out['evidenceTrust']=='observation-only-no-per-ue-ngap-binding'
    assert out['criticalOperationEligible'] is False and len(out['evidenceProvenance'])==4
    assert all(item['observedAt'] is not None for item in out['evidenceProvenance'])

def test_service_route_works_when_old_pod_proxy_returns_404(tmp_path):
    f=Fixture(tmp_path);original=f.driver.runner
    def run(args,**kwargs):
        if '--raw' in args and '/v1/upf-state' in args[-1]:
            return SimpleNamespace(returncode=1,stdout='NotFound')
        return original(args,**kwargs)
    f.driver.runner=run
    assert f.factory.observe(f.rig.supi)['available']
    assert not any('--raw' in a and '/v1/upf-state' in a[-1] for a in f.calls)

@pytest.mark.parametrize('fault',['http404','timeout','uid','container','image','duplicate','missing','stale'])
def test_callback_service_faults_are_unavailable_without_secret_text(tmp_path,fault):
    f=Fixture(tmp_path);original=f.driver.runner;reads=[0]
    def change(phase,value):
        if phase=='pods':
            reads[0]+=1
            pod=next(p for p in value['items'] if p['metadata']['name'].startswith('cityverse-af-callback-'))
            if fault=='duplicate':value['items'].append(deepcopy(pod))
            if fault=='missing':value['items'].remove(pod)
            if reads[0]>1:
                if fault=='uid':pod['metadata']['uid']='replacement'
                if fault=='container':pod['status']['containerStatuses'][0]['containerID']='replacement'
                if fault=='image':pod['status']['containerStatuses'][0]['imageID']='image@sha256:'+'b'*64
        if phase=='upf' and fault=='stale':value['observedAt']=ts(80)
        return value
    f.change=change
    def run(args,**kwargs):
        if args[5]=='exec' and '/v1/upf-state' in args[-1]:
            assert kwargs['timeout']<=5
            if fault=='timeout':raise TimeoutError('secret_DO_NOT_PRINT')
            if fault=='http404':return SimpleNamespace(returncode=1,stdout='secret_DO_NOT_PRINT')
        return original(args,**kwargs)
    f.driver.runner=run;out=f.factory.observe(f.rig.supi)
    assert not out['available'] and 'secret_DO_NOT_PRINT' not in json.dumps(out)
    assert out['failureStage'] in {'pods','upf','final_identity','freshness'}

@pytest.mark.parametrize('fault',['duplicate','wrong_label','wrong_role','uid_change','stale_qos','missing_qos','wrong_epoch','qos_disabled','missing_rules','missing_qer'])
def test_native_faults_fail_closed(tmp_path,fault):
    f=Fixture(tmp_path);pod_reads=[0]
    def change(phase,value):
        if phase=='pods':
            if fault=='duplicate':value['items'].append(deepcopy(value['items'][0]))
            if fault=='wrong_label':value['items'][0]['metadata']['labels']['nf']='smf'
            if fault=='wrong_role':value['items'][1]['metadata']['labels']['cityverse.io/role']='core'
        if phase=='pod' and fault=='uid_change':value['metadata']['uid']='replacement'
        if phase=='upf':
            if fault=='stale_qos':value['qosObservation']['observedAt']=ts(80)
            if fault=='missing_qos':del value['qosObservation']
            if fault=='wrong_epoch':value['qosObservation']['epoch']='foreign'
            if fault=='qos_disabled':value['qosObservation']['enabled']=False
            if fault=='missing_rules':value['pdrs']=[]
            if fault=='missing_qer':value['qers']=[]
        return value
    f.change=change;assert not f.factory.observe(f.rig.supi)['available']

def test_instance_never_adopts_replacement_uid(tmp_path):
    f=Fixture(tmp_path);assert f.factory.observe(f.rig.supi)['available']
    f.pods[0]['metadata']['uid']='new-uid'
    assert not f.factory.observe(f.rig.supi)['available']

def test_actual_gen132_terminal_fixture_refuses_without_native_calls(tmp_path):
    captured=json.loads((Path(__file__).parent/'fixtures/gen132_commissioning_refusal.json').read_text())
    f=Fixture(tmp_path);f.save(captured['round'],captured['native'])
    assert not f.factory.observe(captured['round']['perUe'][0]['supi'])['available']
    assert not f.calls

def test_actual_gen132_serialized_binding_field_contracts():
    # Historical schema evidence only: never redate or promote these observations.
    captured=json.loads((Path(__file__).parent/'fixtures/gen132_commissioning_refusal.json').read_text())
    rows=captured['round']['perUe'];native=captured['native']['perUe']
    assert len(rows)==len(native)==25
    for owned in rows:
        matches=[x for x in native if x['supi']==owned['supi']]
        assert len(matches)==1
        current=matches[0]
        assert all(type(current[k]) is bool for k in ('registered','pduEstablished','trafficVerified'))
        for a,b in (('podUid','podUid'),('sessionId','sessionId'),('smContextRef','smContextRef'),('ueIp','ip'),('tun','interface'),('dnn','dnn'),('sst','sst'),('sd','sd'),('slice','slice'),('upf','upf'),('pfcpSeid','pfcpSeid'),('upfEpoch','upfEpoch')):
            assert type(owned[a]) is type(current[b]) and owned[a]==current[b]
        assert type(owned['sst']) is int and isinstance(owned['sessionId'],str)
        assert isinstance(owned['sd'],str) and len(owned['sd'])==6
    assert [x['supi'] for x in native if not x['trafficVerified']]==['imsi-208930100000006']

def test_trusted_startup_scaffold_uses_real_factory_default_readonly(tmp_path):
    f=Fixture(tmp_path)
    observe=configured_commissioning_preflight(f.controller,f.ledger,kubectl=tmp_path/'kubectl.exe',kubeconfig=tmp_path/'config')
    assert isinstance(observe.__self__,CommissioningSnapshot) and not f.calls
    observe.__self__.clock=lambda:100.;observe.__self__.monotonic=lambda:100.
    result=observe(f.rig.supi)
    assert result['available'] and not result['completeCapabilityPassed'] and not result['mutationsPerformed']

@pytest.mark.parametrize('final_delay,available',[(0,True),(2,False)])
def test_original_target_native_age_rechecked_after_control_and_upf(tmp_path,final_delay,available):
    f=Fixture(tmp_path);native=f.native();native['perUe'][0]['observedAt']=ts(86)
    f.save(f.rig.round,native);now=[100.]
    f.factory.clock=lambda:now[0]
    def change(phase,value):
        if phase=='upf':now[0]+=final_delay
        return value
    f.change=change
    out=f.factory.observe(f.rig.supi)
    assert out['available'] is available
    if available:assert out['target']['amf']['nativeBindingObservedAt']==ts(86)

@pytest.mark.parametrize('reader',['_native','_ledger'])
def test_sqlite_exclusive_lock_respects_small_read_budget(tmp_path,reader):
    f=Fixture(tmp_path);path=f.controller.store.path if reader=='_native' else f.ledger.path
    lock=sqlite3.connect(path);lock.execute('BEGIN EXCLUSIVE')
    f.factory.monotonic=time.monotonic;f.factory.deadline=time.monotonic()+1
    started=time.monotonic()
    try:
        with pytest.raises(sqlite3.OperationalError,match='locked'):
            getattr(f.factory,reader)(.05)
    finally:lock.rollback();lock.close()
    assert time.monotonic()-started<.5

def test_readonly_native_keeps_recovery_refusal(tmp_path):
    f=Fixture(tmp_path);f.controller._needs_recovery=True
    assert not f.factory.observe(f.rig.supi)['available']

def test_malformed_cached_native_refuses(tmp_path):
    f=Fixture(tmp_path)
    with f.controller.store.connect() as db:db.execute("UPDATE generations SET status='not-json'")
    assert not f.factory.observe(f.rig.supi)['available']

def test_readonly_ledger_malformed_snapshot_refuses(tmp_path):
    f=Fixture(tmp_path)
    # A malformed public snapshot must not be replaced with guessed ownership.
    with f.ledger.connection() as db:db.execute("UPDATE rounds SET snapshot='not-json'")
    assert not f.factory.observe(f.rig.supi)['available']

@pytest.mark.parametrize('fault',['receiver_ip','receiver_uid','receiver_image','ul_teid','missing_dl_teid','duplicate_dl_teid','netns','stale_session'])
def test_native_receiver_session_fields_are_not_inferred(tmp_path,fault):
    f=Fixture(tmp_path);reads=[0]
    def change(phase,value):
        if phase=='pods':
            reads[0]+=1
            if fault=='receiver_uid' and reads[0]>1:value['items'][-1]['metadata']['uid']='replacement'
            if fault=='receiver_image':value['items'][-1]['status']['containerStatuses'][-1]['imageID']='other@sha256:'+'f'*64
        if phase=='receiver_ip' and fault=='receiver_ip':value[0]['addr_info'][0]['local']='172.22.61.99'
        if phase=='upf':
            if fault=='ul_teid':value['sessions'][0]['uplinkTeid']+=1
            if fault=='missing_dl_teid':del value['sessions'][0]['downlinkTeid']
            if fault=='duplicate_dl_teid':value['sessions'][1]['downlinkTeid']=value['sessions'][0]['downlinkTeid']
            if fault=='netns':value['netns']='net:[999]'
            if fault=='stale_session':value['sessions'][0]['observedAt']=ts(84)
        return value
    f.change=change;assert not f.factory.observe(f.rig.supi)['available']

def maturity_fixture(tmp_path,future=.8):
    f=Fixture(tmp_path);wall=[100.];mono=[100.];slept=[]
    f.factory.clock=lambda:wall[0];f.factory.monotonic=lambda:mono[0]
    f.upf['observedAt']=ts(100+future);f.upf['qosObservation']['observedAt']=ts(100+future)
    def sleep(delay):slept.append(delay);wall[0]+=delay;mono[0]+=delay
    f.factory.sleeper=sleep
    return f,wall,mono,slept

def test_future_matures_preserving_original_stamps_and_consumer_accepts(tmp_path):
    from backend.onprem.policy.policy import OfficialN5Adapter,PolicyJournal,BIDIRECTIONAL_PROFILE
    f,wall,mono,slept=maturity_fixture(tmp_path)
    for i,row in enumerate(f.rig.round['perUe'],1):
        row.update(podUid='00000000-0000-0000-0000-'+str(i).zfill(12),smContextRef='urn:uuid:10000000-0000-0000-0000-'+str(i).zfill(12))
    f.rig.round['connectivityEvidence']['identities']=deepcopy(f.rig.round['perUe']);f.save(f.rig.round,f.native())
    original=deepcopy(f.upf);out=f.factory.observe(f.rig.supi)
    assert out['available']and slept==[pytest.approx(.8)]and out['upf']==original
    assert out['observedAt']==ts(100)and out['target']['amf']['nativeBindingObservedAt']==ts(100)
    row=out['target']['binding'];binding={k:row[k]for k in ('supi','dnn','sst','sd','smContextRef','podUid','tun')}
    binding.update(ip=row['ueIp'],generation=132)
    a=OfficialN5Adapter(PolicyJournal(tmp_path/'policy.sqlite'),'http://pcf/npcf-policyauthorization/v1','http://af/notifications',clock=lambda:wall[0])
    decision={'sequence':1,'policyRevision':0,'generation':132,'observedAt':100,'totalUes':2}
    assert a.build_bidirectional_request(binding,BIDIRECTIONAL_PROFILE,decision,out,round_id='round-one')

@pytest.mark.parametrize('fault',['future_over_one','old_after_wait','deadline','oversleep','backward','forward','pod_change','ledger_change','nan','naive','short_sleep'])
def test_maturity_failures_never_promote(tmp_path,fault):
    f,wall,mono,slept=maturity_fixture(tmp_path,1.1 if fault=='future_over_one'else .8)
    if fault=='old_after_wait':f.upf['sessions'][0]['observedAt']=ts(85.5)
    if fault=='nan':f.upf['observedAt']=float('nan')
    if fault=='naive':f.upf['observedAt']='1970-01-01T00:01:40.8'
    original_sleep=f.factory.sleeper
    def sleep(delay):
        original_sleep(delay)
        if fault=='oversleep':wall[0]+=12;mono[0]+=12
        if fault=='backward':wall[0]-=1
        if fault=='forward':wall[0]+=.2
        if fault=='short_sleep':wall[0]-=.1;mono[0]-=.1
        if fault=='pod_change':f.pods[0]['metadata']['uid']='replacement'
        if fault=='ledger_change':
            r=deepcopy(f.rig.round);r['sequence']+=1;f.save(r,f.native())
    f.factory.sleeper=sleep
    if fault=='deadline':
        def change(phase,value):
            if phase=='receiver_ip':mono[0]=111.5
            return value
        f.change=change
    out=f.factory.observe(f.rig.supi)
    assert not out['available']
    if fault in ('future_over_one','nan','naive','deadline'):assert slept==[]

@pytest.mark.parametrize('jitter,available',[(.008,True),(.051,False)])
def test_maturity_clock_sampling_tolerance_not_freshness_skew(tmp_path,jitter,available):
    f,wall,mono,slept=maturity_fixture(tmp_path);original=f.factory.sleeper
    def sleep(delay):original(delay);wall[0]+=jitter
    f.factory.sleeper=sleep
    assert f.factory.observe(f.rig.supi)['available']is available
