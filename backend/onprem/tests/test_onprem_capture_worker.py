"""Worker protocol fixtures, not native policy/packet-effect evidence."""
from copy import deepcopy
import hashlib
import json
import os
import time
import pytest
from backend.onprem.evidence.capture_worker import run_worker, decode_line, ClaimStore, private_file
from backend.onprem.evidence.capture_contract import canonical,sign_intent
from backend.onprem.policy.policy_observer import CaptureBlocked
from backend.onprem.tests.test_onprem_capture_contract_v2 import fixture

KEY=b'x'*32
PROCESS={'pid':42,'startTicks':123,'bootId':'boot'}

class Store:
    def __init__(self):self.calls=[]
    def claim(self,intent,token,process,key,*,now):self.calls.append(('claim',token));self.process=deepcopy(process);return 'a'*64
    def terminal(self,name,state):self.calls.append(('terminal',state))

class Channel:
    def __init__(self,arm,control):self.inputs=[arm,control];self.frames=[]
    def read(self,*args,**kwargs):
        if not self.inputs:raise CaptureBlocked('capture.parent_eof')
        return self.inputs.pop(0)
    def write(self,frame,deadline):self.frames.append(deepcopy(frame))

class Observer:
    def __init__(self,store,clock,fault=None):self.store=store;self.clock=clock;self.fault=fault
    def register(self,registration):self.registration=registration
    def capture(self,action,token,**kwargs):
        assert self.store.calls[0][0]=='claim'
        kwargs['on_ready']({'startedAt':100,'deadline':150})
        if self.fault=='identity':raise CaptureBlocked('changed identity')
        kwargs['on_pfcp']({'sequence':9,'cause':1})
        self.clock[0]=116
        assert kwargs['seal_requested']()
        if self.fault=='drop':raise CaptureBlocked('packet drops')
        return {'startedAt':100,'finishedAt':116,'packets':[],'bins':[],
                'kernelDrops':{'n3':0,'n4':0,'n6':0},'queueDrained':True}

def setup(fault=None):
    intent,_=fixture();intent.update(issuedAt=100,nativeObservedAt=100,expiresAt=150)
    envelope=sign_intent(intent,key=KEY,key_id='capture-v2',now=100)
    token=hashlib.sha256(canonical(envelope)).hexdigest()
    windows=[{'role':r,'direction':d,'startedAt':105,'finishedAt':115} for r in ('target','control') for d in ('ul','dl')]
    clock=[100];store=Store();channel=Channel({'type':'arm','envelope':envelope},{'type':'seal','token':token,'windows':windows})
    observer=Observer(store,clock,fault)
    return channel,store,observer,clock

def run(channel,store,observer,clock):
    return run_worker(channel,store,{'capture-v2':KEY},observer,clock=lambda:clock[0],monotonic=lambda:0,process=lambda:PROCESS)

def test_canonical_authenticated_claim_before_ready_checkpoint_and_seal():
    channel,store,observer,clock=setup()
    assert run(channel,store,observer,clock)==0
    assert [f['type'] for f in channel.frames]==['ready','pfcp_accepted','sealed']
    assert [f['sequence'] for f in channel.frames]==[1,2,3]
    assert all(f['policyEffectClaimed'] is False for f in channel.frames)
    assert channel.frames[0]['process']==PROCESS
    assert store.process == PROCESS
    assert channel.frames[-1]['socketsClosed'] is True
    assert store.calls[-1]==('terminal','sealed')

@pytest.mark.parametrize('fault',['drop','identity','eof','cancel','foreign_token','short','overlap','future'])
def test_failure_never_sealed_and_claim_is_permanent(fault):
    channel,store,observer,clock=setup(fault)
    control=channel.inputs[1]
    if fault=='eof':channel.inputs.pop()
    if fault=='cancel':channel.inputs[1]={'type':'cancel','token':control['token']}
    if fault=='foreign_token':control['token']='foreign'
    if fault=='short':control['windows'][0]['finishedAt']=110
    if fault=='overlap':control['windows'][0].update(startedAt=100,finishedAt=110)
    if fault=='future':control['windows'][0]['finishedAt']=120
    assert run(channel,store,observer,clock)==2
    assert store.calls[-1]==('terminal','unknown')
    assert not any(f['type']=='sealed' for f in channel.frames)

def test_invalid_hmac_and_expiry_do_not_claim_or_open_observer():
    for fault in ('hmac','expired'):
        channel,store,observer,clock=setup()
        if fault=='hmac':channel.inputs[0]['envelope']['signature']='f'*64
        else:clock[0]=151
        with pytest.raises(ValueError):run(channel,store,observer,clock)
        assert store.calls==[] and channel.frames==[]

@pytest.mark.parametrize('raw',[b'{"a":1,"a":1}\n',b'{ "a":1}\n',b'{"a":NaN}\n',b'{}',b'{}\nextra',b'x'*17000+b'\n'])
def test_noncanonical_duplicate_nonfinite_or_oversized_input_rejected(raw):
    with pytest.raises((CaptureBlocked,ValueError)):decode_line(raw,16384)

def test_canonical_line_preserved():
    assert decode_line(canonical({'type':'cancel','token':'a'*64})+b'\n',1024)['type']=='cancel'

@pytest.mark.skipif(os.name!='posix',reason='requires Linux dirfd/O_NOFOLLOW/flock')
def test_actual_posix_claim_fsync_tombstone_replay_symlink(tmp_path):
    os.chmod(tmp_path,0o700)
    intent={'roundId':'r','actionId':'a','expiresAt':time.time()+30}
    store=ClaimStore(tmp_path)
    name=store.claim(intent,'a'*64,PROCESS,KEY);store.terminal(name,'unknown');store.close()
    reopened=ClaimStore(tmp_path)
    assert reopened.status(intent,'a'*64,KEY)['process'] == PROCESS
    assert reopened.status(intent,'a'*64,KEY)['state'] == 'unknown'
    with pytest.raises(CaptureBlocked):reopened.claim(intent,'b'*64,PROCESS,KEY)
    reopened.close()
    alias=tmp_path/'alias';alias.symlink_to(tmp_path,target_is_directory=True)
    with pytest.raises((OSError,CaptureBlocked)):ClaimStore(alias)
    target=tmp_path/'key';target.write_bytes(KEY)
    link=tmp_path/'key-link';link.symlink_to(target)
    with pytest.raises((OSError,CaptureBlocked)):private_file(link,64)
