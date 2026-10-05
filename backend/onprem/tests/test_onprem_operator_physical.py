"""Synthetic raw fixtures only; no OS handoff, container or resource proof."""
from dataclasses import replace
import copy
import pytest
from backend.onprem.policy import operator_physical as p


def scope():
    return p.Scope('1'*64, '2'*64, '3'*64)


def pin(name='n6-embb-76b7d9f4bd-6wqkt'):
    uid, cid, owner = p.PINS[name]
    return {'namespace':'free5gc-onprem','pod':name,'podUid':uid,
            'container':'traffic','containerId':'containerd://'+cid,
            'restartCount':0,'image':p.IMAGE,'uid':owner,
            'nodeUid':'11111111-1111-1111-1111-111111111111',
            'bootId':'22222222-2222-2222-2222-222222222222',
            'netns':'net:[123]','pidns':'pid:[456]'}


def observation():
    expected=pin(); raw=p.barrier_bytes(scope(),expected)
    stat={'device':42,'inode':1234,'mode':0o100400,'uid':1337,'nlink':2,'size':len(raw)}
    return {'beforePin':expected,'afterPin':copy.deepcopy(expected),'startedAt':100.,'observedAt':100.,
            'bytes':raw,'lstat':stat,'stageLstat':copy.deepcopy(stat)}


def test_plan_only_no_live():
    assert p.EXECUTION_APPROVED is False
    assert p.plan_only()['physicalAbsenceVerified'] is False
    assert p.plan_only()['liveEntryAvailable'] is False


@pytest.mark.parametrize('field,value', [('action','foreign'),('generation',174.),
    ('generation',True),('token','0'*32),('round_id','foreign'),
    ('worker_sha256','a'*64),('parent_fingerprint','a'*64)])
def test_scope_rejects_foreign_and_numeric_alias(field,value):
    with pytest.raises(p.PhysicalClosureBlocked): replace(scope(),**{field:value}).validate()


@pytest.mark.parametrize('value', [b'{"a":1,"a":2}',b'{"a":NaN}',b'\xff',b'x'*16385])
def test_strict_json(value):
    with pytest.raises(p.PhysicalClosureBlocked):p.strict_json(value)


def test_valid_fixture_is_readback_not_absence():
    o=observation();result=p.validate_barrier_readback(scope(),pin(),o,now=101.)
    assert result['observedAt']==100.
    assert 'physicalAbsenceVerified' not in result


@pytest.mark.parametrize('stamp', [True,float('nan'),float('inf'),85.999,101.001])
def test_freshness_no_future_or_widening(stamp):
    o=observation();o['observedAt']=stamp
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_barrier_readback(scope(),pin(),o,now=101.)


@pytest.mark.parametrize('key,value',[('uid',0),('nlink',1),('mode',0o120400),('inode',1234.),('size',False)])
def test_raw_lstat_tampering(key,value):
    o=observation();o['lstat'][key]=value
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_barrier_readback(scope(),pin(),o,now=101.)


def test_pin_drift_and_no_boolean_receipt():
    o=observation();o['afterPin']['restartCount']=1
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_barrier_readback(scope(),pin(),o,now=101.)
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_barrier_readback(scope(),pin(),{'absent':True},now=101.)


def table(local=12345,remote=23456,state='01',inode=99,ipv6=False):
    ip='0'*(32 if ipv6 else 8)
    return ('sl local_address rem_address st tx_queue rx_queue tr tm->when retrnsmt uid timeout inode\n'
            f'0: {ip}:{local:04X} {ip}:{remote:04X} {state} 00000000:00000000 00:00000000 00000000 1337 0 {inode}\n')


@pytest.mark.parametrize('family',['tcp','tcp6','udp','udp6'])
@pytest.mark.parametrize('side',['local','remote'])
def test_all_current_tuple_ports_reject(family,side):
    with pytest.raises(p.PhysicalClosureBlocked):
        p.socket_table_absent(table(**{side:5201},ipv6=family.endswith('6')),family)


def test_timewait_only_exact_kernel_exception():
    p.socket_table_absent(table(local=5201,state='06',inode=0),'tcp')
    for family,state,inode in [('tcp','06',3),('tcp','01',0),('udp','07',0)]:
        with pytest.raises(p.PhysicalClosureBlocked):p.socket_table_absent(table(local=5201,state=state,inode=inode),family)


def test_malformed_tables_fail_closed():
    for value in ('','bad header\n',table()+'bad\n',table().replace('00000000:00000000','bad')):
        with pytest.raises(p.PhysicalClosureBlocked):p.socket_table_absent(value,'tcp')


def handoff():
    owner={'pid':123,'startedAt':50.,'commandSha256':'4'*64}
    proof={'source':'trusted-exact-owner-handoff/v1','scopeSha256':p.digest(scope().__dict__),
           'originalOwner':owner,'exit':{**{k:owner[k] for k in ('pid','startedAt')},'returnCode':1,'reapedAt':60.},
           'absence':{'observedAt':100.,'remainingProcesses':[]},
           'fence':p.HeldFence(scope(),lambda:True),'fenceAcquiredAt':70.,'observedAt':100.}
    return owner,proof


def test_handoff_fixture_not_live_authorization():
    owner,proof=handoff();p.validate_handoff(scope(),owner,proof,now=101.)
    assert not p.EXECUTION_APPROVED


@pytest.mark.parametrize('field,value',[('absence',{'observedAt':100.,'remainingProcesses':[{'pid':234}]}),('fence',True),
    ('observedAt',80.),('source','caller'),('scopeSha256','0'*64)])
def test_handoff_unavailable_or_foreign(field,value):
    owner,proof=handoff();proof[field]=value
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_handoff(scope(),owner,proof,now=101.)


def test_no_handoff_and_lost_fence():
    owner,proof=handoff()
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_handoff(scope(),owner,{},now=101.)
    proof['fence']=p.HeldFence(scope(),lambda:False)
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_handoff(scope(),owner,proof,now=101.)


def stat(pid,comm='bash',state='S',start=99):
    fields=[state]+['0']*19;fields[2]='1';fields[19]=str(start)
    return f'{pid} ({comm}) '+ ' '.join(fields)


def sweep(start=100.,end=100.1):
    o=observation();o['startedAt']=start;o['observedAt']=start
    return {'barrier':o,'collectorPid':22,'collectorStart':99,'startedAt':start,
            'finishedAt':end,'processes':[{'pid':22,'tokenClass':'TOKEN','stat':stat(22)}],
            'tables':{family:table(ipv6=family.endswith('6')) for family in ('tcp','tcp6','udp','udp6')}}


def test_two_sweeps_physical_only_fixture():
    owner,h=handoff();a=sweep();b=sweep(100.2,100.3)
    result=p.validate_current_absence(scope(),pin(),[a,b],owner,h,now=101.)
    assert result['historicalDispatch']=='unknown'
    assert result['measurementAccepted'] is False and result['workersJoinedClaimed'] is False
    assert result['observedAt']==100.


@pytest.mark.parametrize('comm,state,kind',[('bash','Z','OTHER'),('iperf3','S','OTHER'),
    ('timeout','S','OTHER'),('bash','S','TOKEN'),('setsid','S','OTHER'),('bash','X','OTHER')])
def test_live_worker_zombie_or_token_rejected(comm,state,kind):
    s=sweep();s['processes'].append({'pid':23,'tokenClass':kind,'stat':stat(23,comm,state)})
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_sweep(scope(),pin(),s,now=101.)


@pytest.mark.parametrize('fault',['duplicate','missing_collector','pid_reuse','missing_family','future','late','overlap'])
def test_unknown_sweep_rejected(fault):
    owner,h=handoff();a=sweep();b=sweep(100.2,100.3)
    if fault=='duplicate':a['processes']*=2
    elif fault=='missing_collector':a['processes']=[]
    elif fault=='pid_reuse':a['collectorStart']=100
    elif fault=='missing_family':a['tables'].pop('udp6')
    elif fault=='future':a['finishedAt']=102.
    elif fault=='late':a['barrier']['startedAt']=80.
    elif fault=='overlap':b['startedAt']=100.
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_current_absence(scope(),pin(),[a,b],owner,h,now=101.)


def test_render_only_fixed_command():
    cmd=p.barrier_command(scope(),pin())
    assert cmd[:2]==['bash','-c'] and cmd[2]==p.BARRIER_SCRIPT
    assert 'ln -T -- "$source" "$target"' in cmd[2]
    assert 'rm ' not in cmd[2] and 'kill ' not in cmd[2]
    assert cmd[-5]=='1337'
    assert p.absence_command(scope(),pin())[2]==p.BARRIER_SCRIPT+p.ABSENCE_SCRIPT
    with pytest.raises(p.PhysicalClosureBlocked):p.barrier_command(scope(),pin(),operation='cancel')


def output(o):
    import base64
    def fs(s):return f"{s['device']} {s['inode']} {s['mode']:x} {s['uid']} {s['nlink']} {s['size']}"
    return '\n'.join(['BARRIERv1',base64.b64encode(o['bytes']).decode(),fs(o['stageLstat']),fs(o['lstat']),
                     str(o['startedAt']),str(o['observedAt'])])+'\n'


def test_parse_actual_wire_shape_fixture():
    o=observation();parsed=p.parse_barrier_output(output(o),pin(),pin())
    assert parsed==o
    p.validate_barrier_readback(scope(),pin(),parsed,now=101.)
    with pytest.raises(p.PhysicalClosureBlocked):p.parse_barrier_output(output(o)+'garbage\n',pin(),pin())


def test_sweep_wire_shape_and_partial_output():
    import base64
    b64=lambda v:base64.b64encode(v.encode()).decode()
    raw=output(observation())+'SWEEPv1 22 99 100.0\nPROC 22 TOKEN '+b64(stat(22))+'\n'
    raw+=''.join('NET '+f+' '+b64(table(ipv6=f.endswith('6')))+'\n' for f in ('tcp','tcp6','udp','udp6'))
    raw+='ENDSWEEP 1 100.1\n'
    p.validate_sweep(scope(),pin(),p.parse_sweep_output(raw,pin(),pin()),now=101.)
    with pytest.raises(p.PhysicalClosureBlocked):p.parse_sweep_output(raw.rsplit('ENDSWEEP',1)[0],pin(),pin())


def test_partial_execution_pin_set_not_whole_scope():
    owner,h=handoff();name=pin()['pod']
    with pytest.raises(p.PhysicalClosureBlocked):
        p.validate_all_absence(scope(),{name:pin()},{name:[sweep(),sweep(100.2,100.3)]},owner,h,now=101.)


def test_old_reaped_time_new_absence_is_valid_without_redating():
    owner,h=handoff();old=copy.deepcopy(h['exit'])
    p.validate_handoff(scope(),owner,h,now=101.)
    assert h['exit']==old and old['reapedAt']==60.


@pytest.mark.parametrize('change',[ 'reap_before_start','fence_before_reap','absence_before_fence',
    'fence_observation_before_absence','absence_old','absence_future','reaped_bool','reaped_nan'])
def test_handoff_causality_and_current_freshness(change):
    owner,h=handoff()
    if change=='reap_before_start':h['exit']['reapedAt']=49.
    elif change=='fence_before_reap':h['fenceAcquiredAt']=59.
    elif change=='absence_before_fence':h['absence']['observedAt']=69.
    elif change=='fence_observation_before_absence':h['observedAt']=99.
    elif change=='absence_old':h['absence']['observedAt']=80.
    elif change=='absence_future':h['absence']['observedAt']=102.;h['observedAt']=102.
    elif change=='reaped_bool':h['exit']['reapedAt']=True
    elif change=='reaped_nan':h['exit']['reapedAt']=float('nan')
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_handoff(scope(),owner,h,now=101.)


def paired(stamps=(100.,100.1,100.2,100.3)):
    pins={name:pin(name) for name in p.PINS};observations={}
    for name,expected in pins.items():
        two=[sweep(stamps[0],stamps[1]),sweep(stamps[2],stamps[3])]
        for s in two:
            o=s['barrier'];o['beforePin']=expected;o['afterPin']=copy.deepcopy(expected)
            o['bytes']=p.barrier_bytes(scope(),expected)
            for k in ('lstat','stageLstat'):o[k].update(uid=expected['uid'],size=len(o['bytes']))
        observations[name]=two
    return pins,observations


class Clock:
    def __init__(self):self.wall=100.;self.mono=1000.;self.sleeps=[]
    def sleep(self,seconds):self.sleeps.append(seconds);self.wall+=seconds;self.mono+=seconds


def synthetic_ack(expected,owner):
    import hashlib
    o=observation();o.update(beforePin=expected,afterPin=copy.deepcopy(expected),startedAt=72.8,observedAt=73.)
    o['bytes']=p.barrier_bytes(scope(),expected)
    for k in ('lstat','stageLstat'):o[k].update(uid=expected['uid'],size=len(o['bytes']))
    raw=p.install_intent_bytes(scope(),expected,owner,71.);stdout=output(o)
    return {'source':'trusted-fixed-barrier-install/v1','intentBytes':raw,
        'intentSha256':hashlib.sha256(raw).hexdigest(),
        'commandSha256':p.digest(p.barrier_command(scope(),expected,operation='install')),
        'returnCode':0,'stdout':stdout,'stdoutSha256':hashlib.sha256(stdout.encode()).hexdigest(),
        'beforePin':expected,'afterPin':copy.deepcopy(expected),'hostStartedAt':72.,'hostReceivedAt':74.}


def mature(pins,rows,owner,h,clock,*,deadline=1012.,final=lambda *_:True,sleep=None,acks=True):
    return p.mature_then_validate_all(scope(),pins,rows,owner,h,deadline=deadline,
        final_identity_check=final,clock=lambda:clock.wall,monotonic=lambda:clock.mono,sleep=sleep or clock.sleep,
        install_acks={name:synthetic_ack(expected,owner) for name,expected in pins.items()} if acks else None)


def test_remote_future_matures_original_stamps_once():
    owner,h=handoff();pins,rows=paired((100.1,100.2,100.7,100.8));c=Clock()
    before=copy.deepcopy(rows);seen=[]
    result=mature(pins,rows,owner,h,c,final=lambda *args:seen.append(args) or True)
    assert len(c.sleeps)==1 and c.sleeps[0]==pytest.approx(.8)
    assert rows==before and len(seen)==1 and result['historicalDispatch']=='unknown'


def test_no_future_no_sleep_but_final_pins_checked():
    owner,h=handoff();pins,rows=paired((99.,99.1,99.2,99.3));c=Clock();calls=[]
    mature(pins,rows,owner,h,c,final=lambda *_:calls.append(1) or True)
    assert c.sleeps==[] and calls==[1]


@pytest.mark.parametrize('case',['future_gt1','nan','old_ages_during_wait','deadline',
    'oversleep','backwards','wall_jump','pod_changed','final_overrun'])
def test_maturity_rejects_unknown_without_deadline_extension(case):
    owner,h=handoff();pins,rows=paired((100.1,100.2,100.7,100.8));c=Clock()
    deadline=1012.;final=lambda *_:True;sleeper=c.sleep
    if case=='future_gt1':next(iter(rows.values()))[1]['finishedAt']=101.01
    elif case=='nan':next(iter(rows.values()))[1]['finishedAt']=float('nan')
    elif case=='old_ages_during_wait':next(iter(rows.values()))[0]['barrier']['startedAt']=85.2
    elif case=='deadline':deadline=1000.5
    elif case=='oversleep':
        def sleeper(_):c.sleep(13.)
    elif case=='backwards':
        def sleeper(s):c.sleep(s);c.wall-=.1
    elif case=='wall_jump':
        def sleeper(s):c.sleep(s);c.wall+=.051
    elif case=='pod_changed':final=lambda *_:False
    elif case=='final_overrun':
        def final(*_):c.sleep(13.);return True
    with pytest.raises(p.PhysicalClosureBlocked):mature(pins,rows,owner,h,c,deadline=deadline,final=final,sleep=sleeper)
    assert len(c.sleeps)<=2  # fixture final callback may consume time, no retry loop.


def test_identity_callback_cannot_redate_or_retarget_original_observations():
    owner,h=handoff();pins,rows=paired((100.1,100.2,100.7,100.8));c=Clock()
    def final(*_):
        next(iter(rows.values()))[0]['barrier']['startedAt']=c.wall
        return True
    with pytest.raises(p.PhysicalClosureBlocked):mature(pins,rows,owner,h,c,final=final)


def test_missing_install_ack_lost_response_cannot_be_replaced_by_read():
    owner,h=handoff();pins,rows=paired((99.,99.1,99.2,99.3));c=Clock()
    with pytest.raises(p.PhysicalClosureBlocked):mature(pins,rows,owner,h,c,acks=False)


@pytest.mark.parametrize('fault',['read_command','bool_exit','float_exit','nonzero_exit',
    'stdout_hash','intent_hash','foreign_intent','pre_handoff','after_current',
    'remote_after_current','pin_drift'])
def test_historical_install_ack_refuses_wrong_origin_or_causality(fault):
    import hashlib
    owner,h=handoff();expected=pin();ack=synthetic_ack(expected,owner);current=observation()
    if fault=='read_command':ack['commandSha256']=p.digest(p.barrier_command(scope(),expected,operation='read'))
    elif fault=='bool_exit':ack['returnCode']=False
    elif fault=='float_exit':ack['returnCode']=0.
    elif fault=='nonzero_exit':ack['returnCode']=1
    elif fault=='stdout_hash':ack['stdoutSha256']='0'*64
    elif fault=='intent_hash':ack['intentSha256']='0'*64
    elif fault=='foreign_intent':
        raw=ack['intentBytes'].replace(b'operator-barrier-install-intent/v1',b'caller/v1')
        ack['intentBytes']=raw;ack['intentSha256']=hashlib.sha256(raw).hexdigest()
    elif fault=='pre_handoff':ack['hostStartedAt']=59.
    elif fault=='after_current':ack['hostReceivedAt']=101.
    elif fault=='remote_after_current':
        o=observation();o.update(startedAt=100.,observedAt=100.1)
        ack['stdout']=output(o);ack['stdoutSha256']=hashlib.sha256(ack['stdout'].encode()).hexdigest()
    elif fault=='pin_drift':ack['afterPin']['restartCount']=1
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_install_ack(scope(),expected,ack,owner,h,current,now=101.)


def test_historical_ack_older15_current_read_fresh_original_times_unchanged():
    owner,h=handoff();ack=synthetic_ack(pin(),owner);before=copy.deepcopy(ack)
    result=p.validate_install_ack(scope(),pin(),ack,owner,h,observation(),now=101.)
    assert result['remoteFinishedAt']==73. and result['hostReceivedAt']==74.
    assert ack==before


def test_identical_bytes_replaced_inode_is_not_original_publication():
    owner,h=handoff();ack=synthetic_ack(pin(),owner);current=observation()
    current['lstat']['inode']+=1;current['stageLstat']['inode']+=1
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_install_ack(scope(),pin(),ack,owner,h,current,now=101.)
