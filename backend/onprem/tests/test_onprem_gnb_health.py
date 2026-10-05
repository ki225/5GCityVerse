"""Native current-peer health, fixtures do not claim a live reconnection."""
from copy import deepcopy
import asyncio,base64,json,time
from pathlib import Path
from types import SimpleNamespace
import pytest
import yaml
from backend.onprem.evidence.collector import NativeCollector,current_ngap_peer,sctp_associations
from backend.onprem.runtime.ue import EvidenceUnavailable,SLICES,timestamp,ran_connected,EvidenceVerifier,blank_status
from backend.onprem.tests.test_onprem_collector import fixture_collector

HEADER='ASSOC SOCK STY SST ST HBKT ASSOC-ID TX_QUEUE RX_QUEUE UID INODE LPORT RPORT LADDRS <-> RADDRS HBINT INS OUTS MAXRT T1X T2X RTXC wmema wmemq sndbuf rcvbuf\n'
def association(local,remote,lp,rp,aid):
    return f'0 0 2 1 3 0 {aid} 0 0 0 123 {lp} {rp} {local} <-> *{remote} 30000 2 2 10 0 0 0 0 0 10000 10000\n'

class HealthRig:
    def __init__(self,collector):
        self.collector=collector;self.calls=[];self.fault=None
        self.pods=[]
        for app in ('free5gc-amf',*('gnb-'+s for s in SLICES)):
            container='amf' if app=='free5gc-amf' else app
            self.pods.append({'metadata':{'name':app+'-one','namespace':collector.driver.namespace,'uid':app+'-uid',
                'labels':{'app.kubernetes.io/name':app}},'status':{'phase':'Running','containerStatuses':[{
                    'name':container,'ready':True,'restartCount':0,'containerID':'containerd://'+app,'imageID':'image@sha256:'+'a'*64,
                    'state':{'running':{'startedAt':'2026-01-01T00:00:00+00:00'}}}]}})
        collector.runner=self.run
    def run(self,args,**kwargs):
        assert 0<kwargs['timeout']<=5;self.calls.append(args)
        if 'exec' not in args:
            pods=deepcopy(self.pods)
            if self.fault=='restart':pods[1]['status']['containerStatuses'][0]['containerID']='replacement'
            if self.fault=='amf_restart':pods[0]['status']['containerStatuses'][0]['state']['running']['startedAt']=timestamp()
            return SimpleNamespace(returncode=0,stdout=json.dumps({'items':pods}))
        pod=args[args.index('exec')+1]
        if pod.startswith('free5gc-amf'):
            text=HEADER+''.join(association('172.22.2.10',f'172.22.2.{21+i}',38412,44000+i,81+i) for i in range(4))
            if self.fault=='listener_only':text=HEADER
            return SimpleNamespace(returncode=0,stdout=text)
        name=next(s for s in SLICES if pod.startswith('gnb-'+s));i=list(SLICES).index(name)
        if args[-2]=='-c' and args[-3]=='sh':
            config={'ngapIp':f'172.22.2.{21+i}','amfConfigs':[{'address':'172.22.2.10','port':38412}]}
            status={'is-ngap-up':True}
            amfs=[] if self.fault=='empty_list' else [{'id':1}]
            info={'id':1,'address':'172.22.2.99:38412' if self.fault=='foreign_peer' else '172.22.2.10:38412',
                  'state':'WAITING_NG_SETUP' if self.fault=='not_setup' else 'CONNECTED','association':{'id':1,'rx-num':2,'tx-num':2}}
            sctp=HEADER if self.fault=='no_socket' else HEADER+association(f'172.22.2.{21+i}','172.22.2.10',44000+i,38412,31+i)
            enc=lambda value:base64.b64encode((value if isinstance(value,str) else yaml.safe_dump(value)).encode()).decode()
            return SimpleNamespace(returncode=0,stdout='\t'.join(['UERANSIM-'+name,enc(config),enc(status),enc(amfs),enc(info),enc(sctp)])+'\n')
        if args[-1]=='/etc/cityverse/gnb.yaml':value={'ngapIp':f'172.22.2.{21+i}','amfConfigs':[{'address':'172.22.2.10','port':38412}]}
        elif args[-1]=='--dump':return SimpleNamespace(returncode=0,stdout='UERANSIM-'+name)
        elif args[-1]=='status':value={'is-ngap-up':True}
        elif args[-1]=='amf-list':value=[] if self.fault=='empty_list' else [{'id':1}]
        elif args[-1]=='amf-info 1':value={'id':1,'address':'172.22.2.99:38412' if self.fault=='foreign_peer' else '172.22.2.10:38412',
            'state':'WAITING_NG_SETUP' if self.fault=='not_setup' else 'CONNECTED','association':{'id':1,'rx-num':2,'tx-num':2}}
        else:
            assert args[-1]=='/proc/net/sctp/assocs'
            return SimpleNamespace(returncode=0,stdout=HEADER if self.fault=='no_socket' else HEADER+association(f'172.22.2.{21+i}','172.22.2.10',44000+i,38412,31+i))
        return SimpleNamespace(returncode=0,stdout=json.dumps(value))

def test_positive_current_peer_bound_to_both_incarnations(tmp_path):
    c,*_=fixture_collector(tmp_path);r=HealthRig(c);out=c._gnb(r.pods)
    assert all(x['ngapAssociated'] and x['source']=='native-ngap-sctp/v2' for x in out.values())
    assert out['embb']['peer']['gnbAssociationId']==31
    assert out['embb']['amfIncarnation']['containerId']=='containerd://free5gc-amf'
    health={'ranHealth':{'source':'native-ngap-sctp/v2','connected':True,'slices':out}}
    assert ran_connected(health)
    assert not ran_connected(health,time.time()+16)

def test_free_ran_current_peer_source_is_trusted_without_relaxing_identity(tmp_path):
    c,*_=fixture_collector(tmp_path);r=HealthRig(c);out=c._gnb(r.pods)
    for row in out.values():row['source']='free-ran-ue-api+native-ngap-sctp/v1'
    health={'ranHealth':{'source':'native-ngap-sctp/v2','connected':True,'slices':out}}
    assert ran_connected(health)
    for field in ('gnbIncarnation','amfIncarnation'):
        broken=deepcopy(health);broken['ranHealth']['slices']['embb'].pop(field)
        assert not ran_connected(broken)
    broken=deepcopy(health);broken['ranHealth']['slices']['embb']['source']='free-ran-ue-api-only/v1'
    assert not ran_connected(broken)

def test_ueransim_current_peer_source_remains_trusted(tmp_path):
    c,*_=fixture_collector(tmp_path);r=HealthRig(c);out=c._gnb(r.pods)
    assert {row['source'] for row in out.values()}=={'native-ngap-sctp/v2'}
    assert ran_connected({'ranHealth':{'source':'native-ngap-sctp/v2','connected':True,'slices':out}})

@pytest.mark.parametrize('fault',['empty_list','no_socket','foreign_peer','listener_only','not_setup','restart','amf_restart'])
def test_contradictory_or_changed_peer_never_connected(tmp_path,fault):
    c,*_=fixture_collector(tmp_path);r=HealthRig(c);r.fault=fault
    out=c._gnb(r.pods)
    assert not all(x['ngapAssociated'] for x in out.values())

def test_actual_post89_empty_kernel_not_positive_even_stale_cli_flag():
    captured=json.loads((Path(__file__).parent/'fixtures/amf_gnb_disconnected89.json').read_text())
    for name in SLICES:
        with pytest.raises((EvidenceUnavailable,ValueError)):
            current_ngap_peer({'ngapIp':'172.22.2.21','amfConfigs':[{'address':'172.22.2.10','port':38412}]},
                {'is-ngap-up':True},[],{},captured['gnb-'+name]['sctp'],captured['amf']['sctp'])

def test_actual_first_reconnect91_distinct_application_and_kernel_ids():
    captured=json.loads((Path(__file__).parent/'fixtures/gnb_first_reconnect91.json').read_text())
    # Diagnostic artifact concatenated assocs+eps; production reads assocs only.
    assocs=lambda text:text.split(' ENDPT')[0]
    info=yaml.safe_load(captured['amfInfo'])
    proof=current_ngap_peer({'ngapIp':'172.22.2.21','amfConfigs':[{'address':'172.22.2.10','port':38412}]},
        {'is-ngap-up':True},[{'id':info['id']}],info,assocs(captured['gnbSctp']),assocs(captured['amfSctp']))
    assert proof['amfContextId']==2 and proof['gnbAssociationId']==9
    assert proof['gnbPort']==47023 and proof['port']==38412

def test_multiple_primary_address_markers_are_malformed_not_normalized():
    raw=HEADER+association('172.22.2.21','172.22.2.10',44000,38412,9)
    with pytest.raises(ValueError):sctp_associations(raw.replace('*172.22.2.10','**172.22.2.10'))

def test_zero_cleanup_is_independent_of_disconnected_ran(tmp_path):
    c,generation,*_=fixture_collector(tmp_path,count=0)
    observed=c.observe(generation['generation'])
    result=EvidenceVerifier(stable_seconds=0).evaluate(generation,observed)
    assert result['status']=='stopped' and not ran_connected(result)

@pytest.mark.parametrize('connected',[True,False])
def test_server_ui_ai_connected_share_original_positive_health(tmp_path,monkeypatch,connected):
    from backend.onprem.api import server as onprem_server
    c,*_=fixture_collector(tmp_path);r=HealthRig(c)
    if not connected:r.fault='empty_list'
    proof=c._gnb(r.pods);status=blank_status();status.update(status='stopped',observedAt=timestamp(),
        ranHealth={'source':'native-ngap-sctp/v2','connected':connected,'slices':proof})
    reads=[]
    def current():reads.append(1);return deepcopy(status)
    monkeypatch.setenv('CITYVERSE_ONPREM_RUNTIME','kubeadm')
    monkeypatch.setattr(onprem_server,'ue_controller',SimpleNamespace(status=current,driver=object(),store=SimpleNamespace(path=tmp_path/'state.db')))
    out=asyncio.run(onprem_server.service.snapshot())
    assert out['free5gc']['connected'] is connected and len(reads)==1
    assert out['free5gc']['ranHealth']==status['ranHealth']
    assert out['free5gc']['ue']['status']=='stopped'  # Cleanup truth is unchanged.
    assert out['free5gc']['status']==('stopped' if connected else 'verification_unavailable')
    health=onprem_server.service.runtime_status(observed=status)
    assert health['status']==('ready' if connected else 'degraded') and len(reads)==1
