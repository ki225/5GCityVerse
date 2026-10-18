"""Immutable UE read commands, unchanged probe evidence and incarnation fences."""
from copy import deepcopy
import json
import subprocess
from threading import Event
import time
from types import SimpleNamespace

import pytest

from backend.onprem.evidence import free_ran_read_transport as subject
from backend.onprem.evidence.free_ran_probe import FreeRanTunProber
from backend.onprem.runtime.ue import EvidenceUnavailable
from backend.onprem.policy.errors import PolicyBlocked
from test.subsystems.onprem.test_onprem_detached_read_transport import valid_local_configuration

SUPI='imsi-208930100000001'
IMAGE='docker.io/cityverse/free-ran-ue@sha256:'+'1'*64
CID='containerd://'+'2'*64


def rig():
    pod={'metadata':{'name':'cv-ue-g7-0','uid':'owned-uid','namespace':'free5gc-onprem',
         'labels':{'cityverse.io/managed-by':'onprem-ue-controller','cityverse.io/generation':'7'},
         'annotations':{'cityverse.io/supis':json.dumps([SUPI])}},
         'spec':{'containers':[{'name':'ue','image':IMAGE}]},
         'status':{'phase':'Running','containerStatuses':[{'name':'ue','ready':True,
                   'containerID':CID,'restartCount':0,'imageID':IMAGE}]}}
    driver=SimpleNamespace(namespace='free5gc-onprem',context='test',image=IMAGE,
        backend='free-ran-ue',read_pod=lambda _:deepcopy(pod))
    bindings={SUPI:('ueTun0',{},'172.22.61.20')}
    return pod,driver,bindings


@pytest.mark.parametrize('kind',['logs','addresses','ping'])
def test_exact_fixed_cri_calls_and_original_wire(kind):
    pod,driver,bindings=rig(); calls=[]
    wire=b'UE complete\n' if kind=='logs' else b'[]\n' if kind=='addresses' else f'{SUPI}\tueTun0\t0\n'.encode()
    def runner(argv,**kwargs):
        calls.append((argv,kwargs))
        return subprocess.CompletedProcess(argv,0,wire+(b'' if kind=='logs' else b'\n\n'),b'')
    transport=subject.LocalCriUeReadTransport(driver,runner)
    result=transport.execute(kind,pod,timeout=12,bindings=bindings if kind=='ping' else None)
    assert result==wire.decode() and len(calls)==1
    argv,kwargs=calls[0]
    assert argv[:3]==['/usr/bin/crictl','--runtime-endpoint','unix:///run/containerd/containerd.sock']
    if kind=='logs': assert argv[3:]==['logs','2'*64]
    else:
        assert argv[3:6]==['exec','--sync','--timeout'] and 1<=int(argv[6])<=12 and argv[7]=='2'*64
        assert argv[8:]==(['ip','-j','addr','show'] if kind=='addresses' else subject.ping_command(bindings,64))
    assert kwargs['shell'] is False and kwargs['text'] is False and 0<kwargs['timeout']<=12


@pytest.mark.parametrize('fault',['uid','cid','restart','image','not_ready','deleting'])
@pytest.mark.parametrize('when',['before','after'])
def test_identity_change_rejects_without_fallback(fault,when):
    pod,driver,_=rig(); calls=[]; reads=[]
    def read(_):
        value=deepcopy(pod); reads.append(1)
        if len(reads)==(1 if when=='before' else 2):
            if fault=='uid': value['metadata']['uid']='foreign'
            if fault=='cid': value['status']['containerStatuses'][0]['containerID']='containerd://'+'3'*64
            if fault=='restart': value['status']['containerStatuses'][0]['restartCount']=1
            if fault=='image': value['spec']['containers'][0]['image']='foreign'
            if fault=='not_ready': value['status']['containerStatuses'][0]['ready']=False
            if fault=='deleting': value['metadata']['deletionTimestamp']='now'
        return value
    driver.read_pod=read
    def runner(argv,**kwargs):
        calls.append(1); return subprocess.CompletedProcess(argv,0,b'[]\n\n\n',b'')
    with pytest.raises(EvidenceUnavailable):
        subject.LocalCriUeReadTransport(driver,runner).execute('addresses',pod,timeout=12)
    assert len(calls)==int(when=='after')


@pytest.mark.parametrize('fault',['action','timeout','nonzero','framing','oversized','encoding','timeout_error','foreign_tun'])
def test_dispatch_and_protocol_fail_closed(fault):
    pod,driver,bindings=rig(); calls=[]
    def runner(argv,**kwargs):
        calls.append(1)
        if fault=='timeout_error': raise subprocess.TimeoutExpired(argv,12,output=b'private')
        wire={'framing':b'[]','oversized':b'x'*(4*1024*1024+3),'encoding':b'\xff\n\n'}.get(fault,b'[]\n\n\n')
        return subprocess.CompletedProcess(argv,int(fault=='nonzero'),wire,b'')
    if fault=='foreign_tun': bindings[SUPI]=('ueTun1',{},'172.22.61.20')
    with pytest.raises(EvidenceUnavailable) as caught:
        subject.LocalCriUeReadTransport(driver,runner).execute(
            'start' if fault=='action' else 'ping' if fault=='foreign_tun' else 'addresses',
            pod,timeout=13 if fault=='timeout' else 12,bindings=bindings if fault=='foreign_tun' else None)
    assert 'private' not in str(caught.value)
    assert len(calls)==int(fault not in {'action','timeout','foreign_tun'})


@pytest.mark.parametrize('success',[True,False])
def test_actual_prober_keeps_log_tun_native_ip_and_ping_checks(success):
    pod,driver,bindings=rig(); calls=[]
    driver.kubectl=lambda *a:pytest.fail('No kubectl metadata fallback')
    def runner(argv,**kwargs):
        calls.append(argv)
        if argv[3]=='logs': wire=b'UE 208930100000001 PDU session establishment complete\n'
        elif argv[8]=='ip': wire=json.dumps([{'ifname':'ueTun0','addr_info':[{'local':'10.101.0.2'}]}]).encode()+b'\n\n'
        else: wire=f'{SUPI}\tueTun0\t{0 if success else 1}\n'.encode()+b'\n\n'
        return subprocess.CompletedProcess(argv,0,wire,b'')
    prober=FreeRanTunProber(driver,read_transport=subject.LocalCriUeReadTransport(driver,runner))
    prober._run=lambda *a,**kw:pytest.fail('No kubectl command fallback')
    before=time.time()
    rows=prober.probe_pod(pod,[{'supi':SUPI,'smf':{'established':True,'sessionId':'4','ip':'10.101.0.2'},
        'endpoint':'172.22.61.20'}],cancel=Event(),deadline=time.monotonic()+12)
    assert len(calls)==3 and rows[0]['traffic']['success'] is success
    assert rows[0]['ue']['tun']=='ueTun0' and rows[0]['traffic']['sourceIp']=='10.101.0.2'
    assert rows[0]['traffic']['received']==int(success)
    assert rows[0]['ue']['observedAt']==rows[0]['traffic']['observedAt']


def test_configuration_is_explicit_and_reuses_root_local_profile_fences(monkeypatch):
    _,driver,_=rig(); driver.runner=lambda *a,**kw:pytest.fail('Configuration is not dispatch')
    assert subject.configured_ue_read_transport({},driver) is None
    valid_local_configuration(monkeypatch)
    env={subject.ENVIRONMENT_KEY:'local-cri','CITYVERSE_ONPREM_PROFILE':'wsl-kubeadm',
         'CITYVERSE_ONPREM_DETACHED_BATCH_ENABLED':'true'}
    assert isinstance(subject.configured_ue_read_transport(env,driver),subject.LocalCriUeReadTransport)
    with pytest.raises(PolicyBlocked): subject.configured_ue_read_transport({**env,'CITYVERSE_ONPREM_DETACHED_BATCH_ENABLED':'false'},driver)


@pytest.mark.parametrize('oversized',[False,True])
def test_cri_logs_include_container_stderr_under_one_combined_bound(oversized):
    pod,driver,_=rig()
    line=b'UE 208930100000001 PDU session establishment complete\n'
    def runner(argv,**kwargs):
        return subprocess.CompletedProcess(argv,0,b'x'*(4*1024*1024) if oversized else b'',line)
    transport=subject.LocalCriUeReadTransport(driver,runner)
    if oversized:
        with pytest.raises(EvidenceUnavailable): transport.execute('logs',pod,timeout=5)
    else:
        assert transport.execute('logs',pod,timeout=5)==line.decode()
