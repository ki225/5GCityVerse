from copy import deepcopy
import json
import pytest
from backend.onprem.policy.amf_binding_provider import SameAuthorityAmfProvider
from backend.onprem.tests.test_onprem_amf_ambr import ts

class Rig:
    def __init__(self):
        self.supi='imsi-208930100000006';self.mono=100.;self.calls=[];self.observations=0;self.mutate=lambda phase,value:value
        self.owned={'supi':self.supi,'sessionId':'7','podUid':'ue-pod','smContextRef':'urn:uuid:actual','ueIp':'10.101.0.21','tun':'uesimtun2','dnn':'internet','sst':1,'sd':'000001','slice':'embb','upf':'upf-embb'}
        self.round={'roundId':'round-one','generation':132,'policyRevision':0,'stage':'measuring_baseline','allocation':{'total':1},'perUe':[self.owned],
          'actions':[{'kind':'ue_allocation','generation':132,'accepted':True}],
          'connectivityEvidence':{'source':'native-ue-controller','roundId':'round-one','generation':132,'identities':[deepcopy(self.owned)]}}
        self.raw={'available':True,'source':'amf-active-ue-context','observedAt':ts(100),'nfInstanceId':'12345678-1234-1234-1234-123456789abc',
          'supi':self.supi,'accessType':'3GPP_ACCESS','amfUeNgapId':'42','ranUeNgapId':'7','uplink':'5 Mbps','downlink':'6 Mbps'}
        self.provider=SameAuthorityAmfProvider(self.kubectl,self.ledger,self.native,'lab','amf-one',{k:'gnb-'+k+'-one' for k in ('embb','urllc','mmtc','v2x')},clock=lambda:100.,monotonic=lambda:self.mono)
    def ledger(self,timeout):return self.mutate('ledger',deepcopy(self.round))
    def native(self,timeout):
        row={**self.owned,'ip':self.owned['ueIp'],'interface':self.owned['tun'],'generation':132,'registered':True,'pduEstablished':True,'trafficVerified':True,'observedAt':ts(100)}
        return self.mutate('native',{'runtime':'kubeadm','generation':132,'errors':[],'observedAt':ts(100),'perUe':[deepcopy(row)]})
    def kubectl(self,args,timeout):
        assert 0<timeout<=5;self.calls.append(args)
        if args[0]=='exec':
            if args[-1]=='--dump':return 'UERANSIM-gnb-embb'
            assert args[-2:]==['--exec','ue-list']
            return json.dumps(self.mutate('ran',[{'ue-id':7,'ran-ngap-id':7,'amf-ngap-id':42}]))
        if '--raw' in args:
            self.observations+=1
            o=self.owned
            value=[{'Supi':self.supi,'AccessType':'3GPP_ACCESS','CmState':'CONNECTED','PduSessions':[{'Dnn':o['dnn'],'PduSessionId':o['sessionId'],'Sd':o['sd'],'SmContextRef':o['smContextRef'],'Sst':str(o['sst'])}],'ueAmbrObservation':deepcopy(self.raw)}]
            return json.dumps(self.mutate('amf'+str(self.observations),value))
        name=args[2];container='amf' if name=='amf-one' else 'gnb-embb'
        p={'metadata':{'name':name,'namespace':'lab','uid':name+'-uid','labels':{'app.kubernetes.io/name':'free5gc-amf','nf':'amf'}},
           'status':{'phase':'Running','containerStatuses':[{'name':container,'ready':True,'containerID':'containerd://'+name,'imageID':'image@sha256:'+'a'*64,'restartCount':0,'state':{'running':{'startedAt':ts(1)}}}]}}
        return json.dumps(self.mutate('pod-'+name,p))

def test_three_distinct_amf_reads_and_no_policy_or_enforcement_claim():
    r=Rig();out=r.provider.read(r.supi)
    assert out['available'] and out['ueAmbrMbps']=={'ul':5,'dl':6}
    assert r.observations==3 and not out['enforcementVerified'] and not out['independentNgapProvenance']
    assert all(a[0] in ('get','exec') for a in r.calls)
    assert all(a[-1] in ('--dump','ue-list') for a in r.calls if a[0]=='exec')


def test_free_ran_ue_binding_fails_closed_before_legacy_nr_cli():
    r=Rig()
    provider=SameAuthorityAmfProvider(r.kubectl,r.ledger,r.native,'lab','amf-one',
        {k:'gnb-'+k+'-one' for k in ('embb','urllc','mmtc','v2x')},
        ran_backend='free-ran-ue')
    result=provider.read(r.supi)
    assert result=={'available':False,'source':'amf-active-ue-context',
                    'reason':'free_ran_ngap_binding_unavailable','enforcementVerified':False}
    assert r.calls==[]

SCTP_HEADER='ASSOC SOCK STY SST ST HBKT ASSOC-ID TX_QUEUE RX_QUEUE UID INODE LPORT RPORT LADDRS <-> RADDRS HBINT INS OUTS MAXRT T1X T2X RTXC wmema wmemq sndbuf rcvbuf\n'
def sctp(local,remote,lport,rport,assoc_id):
    return f'1 2 0 0 3 0 {assoc_id} 0 0 0 0 {lport} {rport} {local} <-> {remote} '+('0 '*11)+'\n'

class FreeRanRig(Rig):
    def __init__(self,fault=None):
        super().__init__();self.fault=fault;self.pod_reads=0
        self.provider=SameAuthorityAmfProvider(self.kubectl,self.ledger,self.native,'lab','amf-one',
            {k:'gnb-'+k+'-one' for k in ('embb','urllc','mmtc','v2x')},clock=lambda:100.,monotonic=lambda:self.mono,
            ran_backend='free-ran-ue')
    def native(self,timeout):
        value=super().native(timeout)
        if self.fault=='stale':value['perUe'][0]['observedAt']=ts(80)
        return value
    def kubectl(self,args,timeout):
        assert 0<timeout<=5;self.calls.append(args)
        if '--raw' in args:
            o=self.owned;value=[{'Supi':self.supi,'AccessType':'3GPP_ACCESS','CmState':'CONNECTED',
                'PduSessions':[{'Dnn':o['dnn'],'PduSessionId':o['sessionId'],'Sd':o['sd'],'SmContextRef':o['smContextRef'],'Sst':str(o['sst'])}],
                'ueAmbrObservation':deepcopy(self.raw)}]
            return json.dumps(value)
        if args[0]=='exec':
            if args[-2:]==['cat','/etc/cityverse/gnb.json']:
                return json.dumps({'gnb':{'gnbName':'cv-fru-embb','ranN2Ip':'172.22.2.31','amfN2Ip':'172.22.2.10','amfN2Port':38412}})
            if args[1]=='amf-one':return SCTP_HEADER+sctp('172.22.2.10','172.22.2.31',38412,40000,10)
            imsis=['imsi-'+self.supi.removeprefix('imsi-')] if self.fault=='prefixed' else [self.supi.removeprefix('imsi-')]
            if self.fault=='missing':imsis=[]
            if self.fault=='mismatch':imsis=['208930100000099']
            if self.fault=='duplicate':imsis*=2
            if self.fault=='mixed_duplicate':imsis=[self.supi.removeprefix('imsi-'),self.supi]
            if self.fault=='malformed':imsis=['IMSI-'+self.supi.removeprefix('imsi-')]
            info={'gnbInfo':{'gnbName':'cv-fru-embb','plmnId':'20893','snssai':{'sst':'1','sd':'000001'},
                             'ranUeList':[{'imsi':x} for x in imsis]}}
            return json.dumps({'info':info,'sctp':SCTP_HEADER+sctp('172.22.2.31','172.22.2.10',40000,38412,20)})
        name=args[2];container='amf' if name=='amf-one' else 'gnb-embb';self.pod_reads+=1
        restart=1 if self.fault=='restart' and self.pod_reads>2 else 0
        return json.dumps({'metadata':{'name':name,'namespace':'lab','uid':name+'-uid'},'status':{'phase':'Running','containerStatuses':[
            {'name':container,'ready':True,'containerID':'containerd://'+name,'imageID':'image@sha256:'+'a'*64,
             'restartCount':restart,'state':{'running':{'startedAt':ts(1)}}}]}})

def test_free_ran_trend_observation_is_explicitly_lower_trust_and_has_no_ngap_ids():
    out=FreeRanRig().provider.read_observation('imsi-208930100000006')
    assert out['available'] is True and out['strongBinding'] is False
    assert out['bindingTrust']=='observation-only-no-per-ue-ngap-binding'
    assert out['source']=='amf+smf-pdu-native+free-ran-ue-imsi-sctp/v1' and out['observedAt']==ts(100)
    assert 'amfUeNgapId' not in out and 'ranUeNgapId' not in out

def test_free_ran_trend_observation_accepts_real_prefixed_imsi():
    assert FreeRanRig('prefixed').provider.read_observation('imsi-208930100000006')['available'] is True

@pytest.mark.parametrize('fault',['missing','stale','mismatch','restart','duplicate','mixed_duplicate','malformed'])
def test_free_ran_trend_observation_fails_closed_on_incomplete_or_changed_evidence(fault):
    out=FreeRanRig(fault).provider.read_observation('imsi-208930100000006')
    assert out['available'] is False and out['strongBinding'] is False
    assert out['reason']=='lower_trust_observation_unavailable'

@pytest.mark.parametrize('fault',['supi','session','ip','dnn','sst','sd','duplicate','stale','missing','generation','not_pdu'])
def test_native_binding_faults(fault):
    r=Rig()
    def mutate(phase,value):
        if phase=='native':
            x=value['perUe'][0]
            if fault in ('supi','ip','dnn','sd'):x[fault]='wrong'
            if fault=='session':x['sessionId']='1'
            if fault=='sst':x['sst']=True
            if fault=='duplicate':value['perUe'].append(deepcopy(x))
            if fault=='stale':x['observedAt']=ts(80)
            if fault=='missing':del x['sessionId']
            if fault=='generation':value['generation']=True
            if fault=='not_pdu':x['pduEstablished']=False
        return value
    r.mutate=mutate;assert not r.provider.read(r.supi)['available']

@pytest.mark.parametrize('fault',['supi','session','access','stale','duplicate','duplicate_id','missing_id','stale_nf'])
def test_first_binding_and_distinct_later_response_faults(fault):
    r=Rig()
    def mutate(phase,value):
        if phase=='amf1':
            if fault=='supi':value[0]['Supi']='imsi-208930100000001'
            if fault=='session':value[0]['PduSessions'][0]['PduSessionId']='1'
            if fault=='access':value[0]['AccessType']='NON_3GPP_ACCESS'
            if fault=='stale':value[0]['ueAmbrObservation']['observedAt']=ts(80)
            if fault=='duplicate':value.append(deepcopy(value[0]))
            if fault=='duplicate_id':
                other=deepcopy(value[0]);other['Supi']='imsi-208930100000001';value.append(other)
            if fault=='missing_id':del value[0]['ueAmbrObservation']['ranUeNgapId']
        if phase=='amf2' and fault=='stale_nf':value[0]['ueAmbrObservation']['nfInstanceId']='12345678-1234-1234-1234-123456789abd'
        return value
    r.mutate=mutate;assert not r.provider.read(r.supi)['available']

@pytest.mark.parametrize('fault',['wrong_tuple','duplicate_tuple','bool_id','empty','restart','deadline'])
def test_ran_and_incarnation_faults(fault):
    r=Rig();pods=[0]
    def mutate(phase,value):
        if phase=='ran':
            if fault=='wrong_tuple':value[0]['amf-ngap-id']=99
            if fault=='duplicate_tuple':value.append(deepcopy(value[0]))
            if fault=='bool_id':value[0]['ran-ngap-id']=True
            if fault=='empty':value=[]
            if fault=='deadline':r.mono=111
        if phase=='pod-amf-one':
            pods[0]+=1
            if fault=='restart' and pods[0]>1:value['status']['containerStatuses'][0]['restartCount']=1
        return value
    r.mutate=mutate;assert not r.provider.read(r.supi)['available']

def test_reused_id_with_changed_owned_session_ref_rejected():
    r=Rig();assert r.provider.read(r.supi)['available']
    r.owned['smContextRef']='urn:uuid:replaced';r.round['connectivityEvidence']['identities']=[deepcopy(r.owned)]
    assert not r.provider.read(r.supi)['available']

def test_first_response_rates_not_used_to_supply_reader_values():
    r=Rig()
    def mutate(phase,value):
        if phase=='amf1':
            value[0]['ueAmbrObservation'].pop('uplink');value[0]['ueAmbrObservation'].pop('downlink')
        return value
    r.mutate=mutate;assert r.provider.read(r.supi)['ueAmbrMbps']=={'ul':5,'dl':6}
