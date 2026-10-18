"""Result collection/cancellation retain exact bounds, seals and owner fences."""
import asyncio
from copy import deepcopy
import hashlib
import subprocess

import pytest

from backend.onprem.policy.errors import PolicyBlocked
from backend.onprem.traffic.transports import cri_postflight as subject
from backend.onprem.traffic.worker import command
from backend.onprem.traffic.batch import DETACHED_COLLECT_WIRE_MAX, DETACHED_RECORD_WIRE_MAX
from backend.onprem.runtime.errors import RoundRuntimeBlocked
from test.subsystems.onprem.test_onprem_detached_read_transport import selected_reservation, valid_local_configuration
from test.subsystems.onprem.test_onprem_detached_release_transport import client_reservation
from test.subsystems.onprem.test_onprem_round_batch import rig


def bound(action, value):
    count = sum(j['receiverUid' if value['selectedRole']=='server' else 'ueUid']==value['selectedPodUid']
                for j in value['jobs'])
    return min(DETACHED_COLLECT_WIRE_MAX,count*DETACHED_RECORD_WIRE_MAX+512) if action=='collect' else 1024


def receipt(action, value, *, wrong_seal=False):
    digest=hashlib.sha256(__import__('json').dumps(value,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    if action=='cancel': return f'ABSENTv2 {value["token"]} {digest} '+ 'a'*64+'\n'
    batch='BATCHv1\ttest-record\n'
    seal='a'*64 if wrong_seal else hashlib.sha256(batch.encode()).hexdigest()
    return f'SEALEDv1 {value["token"]} {digest} {seal} 1\n'+batch


@pytest.mark.parametrize('action',['collect','cancel'])
@pytest.mark.parametrize('role',['server','client'])
@pytest.mark.parametrize('fault',[None,'action','cid','argv','timeout','maximum','nonzero',
                                'framing','oversized','encoding','timeout_error'])
def test_fixed_dispatch_bounds_and_no_fallback(action,role,fault):
    _,value,selected=selected_reservation(True) if role=='server' else client_reservation()
    wire=receipt(action,value).encode(); calls=[]
    def runner(argv,**kwargs):
        calls.append((argv,kwargs))
        if fault=='timeout_error': raise subprocess.TimeoutExpired(argv,10,output=b'private')
        raw=wire+b'\n\n'
        if fault=='framing': raw=wire
        if fault=='oversized': raw=b'x'*(bound(action,value)+3)
        if fault=='encoding': raw=b'\xff\n\n\n'
        return subprocess.CompletedProcess(argv,int(fault=='nonzero'),raw,b'')
    kwargs=dict(action=action,container_id=selected['containerID'],argv=command(action,value),
                reservation=value,timeout=10 if action=='collect' else 5,maximum=bound(action,value))
    if fault=='action': kwargs['action']='start'
    if fault=='cid': kwargs['container_id']='containerd://'+'f'*64
    if fault=='argv': kwargs['argv']=['sh','-c','untrusted']
    if fault=='timeout': kwargs['timeout']+=1
    if fault=='maximum': kwargs['maximum']+=1
    call=lambda:subject.LocalCriPostflightTransport(runner).execute(**kwargs)
    if fault:
        with pytest.raises((PolicyBlocked,subprocess.TimeoutExpired)) as caught: call()
        assert 'private' not in str(caught.value)
        assert len(calls)==int(fault in {'nonzero','framing','oversized','encoding','timeout_error'})
    else:
        assert call()==wire.decode() and len(calls)==1
        assert calls[0][0][8:]==kwargs['argv']
        assert calls[0][1]==dict(capture_output=True,text=False,timeout=kwargs['timeout'],check=False,shell=False)


@pytest.mark.parametrize('action',['collect','cancel'])
@pytest.mark.parametrize('fault',[None,'restart','owner','wrong_receipt','timeout'])
def test_provider_retains_postflight_and_receipt_fences(rig,monkeypatch,action,fault):
    jobs,value,selected=client_reservation()
    base=deepcopy(value)
    for k in ['selectedRole','selectedPodUid','selectedBootId','selectedNetns']: base.pop(k)
    record=dict(executionMode='detached-shard-v1',detachedReservation=base,
                shardIndex=2,shardCount=5,token=base['token'])
    snap=dict(roundId=base['roundId'],generation=base['generation'])
    calls=[]; owned=[True]
    monkeypatch.setattr(rig.provider,'_owned',lambda _:owned[0])
    def pod(*args):
        calls.append('pod')
        return {'status':{'containerStatuses':[dict(name='traffic',ready=True,
            containerID=selected['containerID'],
            restartCount=int(fault=='restart' and calls.count('pod')==2))]}}
    monkeypatch.setattr(rig.provider,'_pod',pod)
    def runner(argv,**kwargs):
        calls.append('cri')
        if fault=='timeout': raise subprocess.TimeoutExpired(argv,kwargs['timeout'])
        if fault=='owner': owned[0]=False
        wire=receipt(action,value,wrong_seal=fault=='wrong_receipt')
        if fault=='wrong_receipt' and action=='cancel': wire=wire.replace(base['token'],'f'*32)
        return subprocess.CompletedProcess(argv,0,wire.encode()+b'\n\n',b'')
    rig.provider.detached_postflight_transport=subject.LocalCriPostflightTransport(runner)
    rig.traffic._run=lambda *a,**kw:pytest.fail('No kubectl fallback')
    call=lambda:rig.provider._detached_control(action,record,jobs,snap,role='client',
                                              name=selected['pod'],uid=selected['podUid'])
    if fault:
        with pytest.raises(RoundRuntimeBlocked): call()
    else:
        result=call()
        assert result['token']==base['token']
        if action=='collect': assert result['count']==1 and result['batchOutput'].startswith('BATCHv1\t')
    assert calls==(['pod','cri'] if fault=='timeout' else ['pod','cri','pod'])


