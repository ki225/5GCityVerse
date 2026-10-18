from copy import deepcopy
import json
import subprocess
import threading
import pytest
from backend.onprem.evidence.collector import RAN_EXEC_SLOTS
from backend.onprem.evidence.daily_native_observation import CityDailyNativeObserver,SLICES
from test.subsystems.onprem.test_onprem_amf_ambr import ts

HEADER='ASSOC SOCK STY SST ST HBKT ASSOC-ID TX_QUEUE RX_QUEUE UID INODE LPORT RPORT LADDRS <-> RADDRS HBINT INS OUTS MAXRT T1X T2X RTXC wmema wmemq sndbuf rcvbuf\n'
def assoc(local,remote,lport,rport,n): return f'1 2 0 0 3 0 {n} 0 0 0 0 {lport} {rport} {local} <-> {remote} '+('0 '*11)+'\n'

class Rig:
    def __init__(self,count=1,fault=None):
        self.fault=fault;self.pod_reads={};self.native_reads=0;self.rows=[];self.wall=100.;self.mono=100.;self.gnb_timeouts=set()
        self.gnb_barrier=threading.Barrier(1) if fault=='require_parallel_gnb' else None
        self.gnb_active=0;self.gnb_peak=0;self.gnb_lock=threading.Lock()
        for i in range(count):
            sl=SLICES[i%4];self.rows.append({'supi':f'imsi-20893{i:010d}','slice':sl,'registered':True,'pduEstablished':True,
                'trafficVerified':True,'podUid':f'ue-{i}','observedAt':ts(100),'sessionId':str(i+1),'smContextRef':f'urn:uuid:{i}',
                'ip':f'10.{i//250+1}.{i%250}.2','dnn':'internet','sst':i%4+1,'sd':f'{i%4+1:06d}','upf':'upf-'+sl,
                'pfcpSeid':str(i+10),'upfEpoch':'boot:net:[1]:1:instance'})
        maps={s:{s:f'{s}-{s}-one' for s in SLICES}[s] for s in SLICES}
        self.observer=CityDailyNativeObserver(self.kubectl,self.native,'lab','amf-one',
            {s:'gnb-'+s+'-one' for s in SLICES},{s:'upf-'+s+'-evidence' for s in SLICES},
            {s:'upf-'+s+'-one' for s in SLICES},{s:'n6-'+s+'-one' for s in SLICES},
            clock=lambda:self.wall,monotonic=lambda:self.mono)
    def native(self,timeout):
        self.native_reads+=1
        stamp=ts(self.wall) if self.fault=='bounded_interval_aging' and self.native_reads>1 else ts(100)
        value={'runtime':'kubeadm','generation':248 if self.fault=='generation_change' and self.native_reads>1 else 247,
               'errors':[],'observedAt':stamp,'perUe':deepcopy(self.rows)}
        if self.fault=='bounded_interval_aging' and self.native_reads>1:
            for row in value['perUe']:row['observedAt']=stamp
        if self.fault=='stale' and value['perUe']:value['perUe'][0]['observedAt']=ts(80)
        if self.fault=='native_missing' and value['perUe']:value['perUe'][0]['trafficVerified']=False
        if self.fault=='upf_epoch' and value['perUe']:value['perUe'][0]['upfEpoch']='restarted-epoch'
        if self.fault=='upf_epoch_change' and self.native_reads>1 and value['perUe']:value['perUe'][0]['upfEpoch']='restarted-epoch'
        return value
    def pod(self,name,container):
        self.pod_reads[name]=self.pod_reads.get(name,0)+1;restart=int(self.fault=='restart' and self.pod_reads[name]>1)
        if self.fault=='bounded_interval_aging' and self.pod_reads[name]>1:self.wall=self.mono=116.
        return {'metadata':{'name':name,'namespace':'lab','uid':name+'-uid'},'status':{'phase':'Running','containerStatuses':[
            {'name':container,'ready':True,'containerID':'containerd://'+name,'imageID':'image@sha256:'+'a'*64,'restartCount':restart,'state':{'running':{'startedAt':ts(1)}}}]}}
    def kubectl(self,args,timeout):
        if args[0]=='get' and args[1]=='pod':
            name=args[2];container='amf' if name=='amf-one' else name.rsplit('-one',1)[0]
            return json.dumps(self.pod(name,container))
        if '--raw' in args:
            path=args[-1]
            if 'registered-ue-context' in path:
                values=[]
                for row in self.rows:
                    values.append({'Supi':row['supi'],'AccessType':'3GPP_ACCESS','CmState':'CONNECTED','PduSessions':[{'Dnn':row['dnn'],'PduSessionId':row['sessionId'],'Sd':row['sd'],'SmContextRef':row['smContextRef'],'Sst':str(row['sst'])}],
                        'ueAmbrObservation':{'available':True,'source':'amf-active-ue-context','supi':row['supi'],'observedAt':ts(100)}})
                if self.fault=='amf_mismatch' and values:values[0]['PduSessions'][0]['Dnn']='wrong'
                if self.fault=='amf_null' and not values:return 'null'
                return json.dumps(values)
            if ':9083/proxy/v1/evidence' in path:
                if '/pods/amf-one:' in path:
                    return json.dumps({'schemaVersion':'cityverse.ran-evidence/v1','role':'amf',
                        'observedAt':ts(100),'sctp':HEADER+''.join(assoc('172.22.2.10',f'172.22.2.{i+31}',38412,40000+i,i) for i in range(4))})
                name=path.split('/pods/',1)[1].split(':',1)[0]
                if self.fault=='gnb_timeout_once' and name not in self.gnb_timeouts:
                    self.gnb_timeouts.add(name);raise subprocess.TimeoutExpired('kubectl',timeout)
                if self.gnb_barrier is not None:
                    with self.gnb_lock:
                        self.gnb_active+=1;self.gnb_peak=max(self.gnb_peak,self.gnb_active)
                    try:self.gnb_barrier.wait(timeout=1)
                    finally:
                        with self.gnb_lock:self.gnb_active-=1
                sl=name.split('-')[1];i=SLICES.index(sl);imsis=[r['supi'][5:] for r in self.rows if r['slice']==sl]
                if self.fault=='imsi_prefixed':imsis=['imsi-'+x for x in imsis]
                if self.fault=='imsi_duplicate' and imsis:imsis=[imsis[0],'imsi-'+imsis[0]]
                if self.fault=='imsi_malformed' and imsis:imsis[0]='IMSI-'+imsis[0]
                if self.fault=='imsi_mismatch' and imsis:imsis[0]='208930000000999'
                return json.dumps({'schemaVersion':'cityverse.ran-evidence/v1','role':'gnb','observedAt':ts(100),
                    'config':{'gnbName':'cv-fru-'+sl,'ranN2Ip':f'172.22.2.{i+31}','amfN2Ip':'172.22.2.10','amfN2Port':38412},
                    'info':{'gnbInfo':{'gnbName':'cv-fru-'+sl,'plmnId':'20893','ranUeList':[{'imsi':x} for x in imsis]}},
                    'sctp':HEADER+assoc(f'172.22.2.{i+31}','172.22.2.10',40000+i,38412,i)})
            sl=next(s for s in SLICES if 'upf-'+s+'-evidence' in path);rows=[r for r in self.rows if r['slice']==sl]
            value={'schemaVersion':'cityverse.upf/v1','source':'gtp5g-netlink','available':True,'upf':'upf-'+sl,'errors':[],'residuals':[],
                'epoch':'boot:net:[1]:1:instance','moduleVersion':'0.10.1','netns':'net:[1]','observedAt':ts(100),
                'sessions':[{'upf':'upf-'+sl,'ip':r['ip'],'pfcpSeid':r['pfcpSeid'],'observedAt':ts(100),
                             'evidence':'kernel-installed-pdr-far'} for r in rows],
                'qosObservation':{'available':True,'source':'/proc/gtp5g/qos','scope':'kernel-module','readback':'QoS Enable: 1',
                                  'enabled':True,'observedAt':ts(100),'epoch':'boot:net:[1]:1:instance','errors':[]}}
            if self.fault=='upf_missing' and value['sessions']:value['sessions']=[]
            if self.fault=='upf_identity':value['upf']='upf-wrong'
            if self.fault=='upf_residual':value['residuals']=[{'reason':'orphan_qer'}]
            return json.dumps(value)
        name=args[1]
        if args[-2:]==['cat','/etc/cityverse/gnb.json']:
            sl=name.split('-')[1];n=SLICES.index(sl)+31
            return json.dumps({'gnb':{'gnbName':'cv-fru-'+sl,'ranN2Ip':f'172.22.2.{n}','amfN2Ip':'172.22.2.10','amfN2Port':38412}})
        if name=='amf-one':
            return HEADER+''.join(assoc('172.22.2.10',f'172.22.2.{i+31}',38412,40000+i,i) for i in range(4))
        if name.startswith('gnb-'):
            if self.fault=='gnb_timeout_once' and name not in self.gnb_timeouts:
                self.gnb_timeouts.add(name);raise subprocess.TimeoutExpired('kubectl',timeout)
            if self.gnb_barrier is not None:
                with self.gnb_lock:
                    self.gnb_active+=1;self.gnb_peak=max(self.gnb_peak,self.gnb_active)
                try:self.gnb_barrier.wait(timeout=1)
                finally:
                    with self.gnb_lock:self.gnb_active-=1
            sl=name.split('-')[1];i=SLICES.index(sl);imsis=[r['supi'][5:] for r in self.rows if r['slice']==sl]
            if self.fault=='imsi_prefixed':imsis=['imsi-'+x for x in imsis]
            if self.fault=='imsi_duplicate' and imsis:imsis=[imsis[0],'imsi-'+imsis[0]]
            if self.fault=='imsi_malformed' and imsis:imsis[0]='IMSI-'+imsis[0]
            if self.fault=='imsi_mismatch' and imsis:imsis[0]='208930000000999'
            info={'gnbInfo':{'gnbName':'cv-fru-'+sl,'plmnId':'20893','ranUeList':[{'imsi':x} for x in imsis]}}
            return json.dumps({'info':info,'sctp':HEADER+assoc(f'172.22.2.{i+31}','172.22.2.10',40000+i,38412,i)})
        sl=name.split('-')[1];return '2: n6    inet 10.200.%d.2/24 scope global n6\n'%(SLICES.index(sl)+1)

@pytest.mark.parametrize('count',[0,1,500])
def test_daily_contract_supports_zero_one_and_five_hundred_ues(count):
    out=Rig(count).observer.read()
    assert out['available'] and out['ueCount']==count and set(out['slices'])==set(SLICES)
    assert sum(x['ueCount'] for x in out['slices'].values())==count
    assert out['criticalOperationEligible'] is False and out['strongBinding'] is False
    assert out['independentNgapProvenance'] is False
    assert all('amfUeNgapId' not in x and 'ranUeNgapId' not in x for x in out['ues'])

def test_zero_ue_accepts_amf_nil_slice_as_empty_context_list():
    out=Rig(0,'amf_null').observer.read()
    assert out['available'] is True and out['ueCount']==0 and set(out['slices'])==set(SLICES)

@pytest.mark.parametrize('guest_lead,available',[(5.5,True),(10.5,False)])
def test_guest_clock_skew_is_bounded_separately_from_host_native_time(guest_lead,available):
    rig=Rig(1)
    original=rig.kubectl
    def skewed_kubectl(args,timeout):
        return original(args,timeout).replace(ts(100),ts(100+guest_lead))
    rig.observer.kubectl=skewed_kubectl
    out=rig.observer.read()
    assert out['available'] is available
    if not available:
        assert out['diagnostic']['phase']=='amf_context'

def test_daily_gnb_reads_reserve_one_shared_exec_slot_for_controller():
    rig=Rig(0,'require_parallel_gnb')
    assert RAN_EXEC_SLOTS.acquire(timeout=.1)
    try:out=rig.observer.read()
    finally:RAN_EXEC_SLOTS.release()
    assert out['available'] is True and out['ueCount']==0
    assert rig.gnb_peak==1

def test_each_read_only_gnb_probe_retries_one_timeout_within_deadline():
    rig=Rig(0,'gnb_timeout_once');out=rig.observer.read()
    assert out['available'] is True and rig.gnb_timeouts=={'gnb-'+s+'-one' for s in SLICES}

def test_ueransim_backend_is_explicitly_unavailable_without_reading_evidence():
    rig=Rig(1);rig.observer.ran_backend='ueransim'
    out=rig.observer.read()
    assert out['available'] is False and out['reason']=='ran_backend_mismatch' and rig.pod_reads=={}

def test_sources_times_incarnations_and_reciprocal_sctp_are_explicit():
    out=Rig(4).observer.read();assert out['available'] and out['observedAt']==ts(100)
    assert set(out['podIncarnations'])=={'amf',*[f'gnb-{s}' for s in SLICES],*[f'upf-{s}' for s in SLICES],*[f'n6-{s}' for s in SLICES]}
    for value in out['slices'].values():
        assert value['gnb']['sctpReciprocal'] and value['upf']['source']=='gtp5g-netlink'
        assert value['n6']['source']=='owned-n6-ip-address'

def test_prefixed_fru_imsi_is_canonicalized():
    assert Rig(4,'imsi_prefixed').observer.read()['available'] is True

@pytest.mark.parametrize('fault',['stale','native_missing','amf_mismatch','imsi_mismatch','imsi_duplicate','imsi_malformed','upf_missing','upf_identity','upf_residual','upf_epoch','upf_epoch_change','restart'])
def test_missing_stale_mismatch_and_restart_fail_closed(fault):
    out=Rig(4,fault).observer.read()
    assert out['available'] is False and out['reason']=='native_evidence_unavailable'
    assert out['diagnostic']['phase'] in {'native_controller_initial','amf_context','slice_embb',
        'slice_urllc','slice_mmtc','slice_v2x','pod_identity_final','native_controller_final','coherence_final'}
    assert out['diagnostic']['errorType'] in {'ValueError','_CoherenceChanged'}
    assert type(out['diagnostic']['elapsedMs']) is int and out['diagnostic']['elapsedMs']>=0
    assert 'ues' not in out and out['criticalOperationEligible'] is False

def test_mid_snapshot_epoch_change_reports_only_safe_field_name():
    out=Rig(4,'upf_epoch_change').observer.read()
    assert out['available'] is False
    assert out['diagnostic']['phase']=='coherence_final'
    assert out['diagnostic']['mismatchFields']==['upfEpoch']
    assert 'imsi-' not in json.dumps(out['diagnostic']) and 'restarted-epoch' not in json.dumps(out['diagnostic'])

def test_mid_read_controller_generation_change_rejects_daily_snapshot():
    out=Rig(1,'generation_change').observer.read()
    assert out['available'] is False
    assert out['reason']=='native_evidence_unavailable'
    assert out['diagnostic']['phase']=='coherence_final'
    assert out['diagnostic']['mismatchFields']==['generation']
    assert 'ues' not in out

def test_sources_fresh_at_acquisition_remain_valid_during_bounded_coherent_interval():
    out=Rig(0,'bounded_interval_aging').observer.read()
    assert out['available'] is True and out['ueCount']==0
