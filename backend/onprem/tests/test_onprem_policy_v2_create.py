"""Real durable journals/lifecycle, explicit offline transports; never live N5."""
from copy import deepcopy
import pytest
from backend.onprem.policy.policy import PolicyBlocked
from backend.onprem.tests.test_onprem_commissioning_capture import phase,prepared

@pytest.fixture
def wired(phase):
    p,parent,current,t,other,calls=phase
    with p.adapter.journal.connect() as db:db.execute('DELETE FROM policy_actions')
    a=p.adapter;a.commissioning_enabled=True
    def registrar(action,fingerprint,uri):
        assert a.journal.get('capture:'+action)['state']=='capture_ready'
        return '/notifications/'+action+'/'+'a'*64
    a.callback_registrar=registrar
    def post(method,url,body,token):
        assert method=='POST'
        stored=a.journal.get('action')
        assert stored['state']=='create_inflight'
        assert stored['request']==body
        assert stored['callbackRegistration']['uri']==body['ascReqData']['notifUri']
        calls.append((method,url,deepcopy(body)))
        return 201,{'Location':a.resource_base+'/app-sessions/owned'},b''
    a.transport=post
    def create():return a.create_bidirectional('action','round-one',parent['binding'],parent['profile'],parent['snapshot'],p)
    return p,parent,current,t,other,calls,create

def test_real_reservation_arm_registrar_final_guard_then_post(wired):
    p,parent,current,t,other,calls,create=wired
    result=create()
    assert result['state']=='accepted' and result['commissioningOnly'] is True
    assert result['baseline']['effectVerified'] is False
    assert result['baseline']['completeCapabilityPassed'] is False
    assert len(calls)==1 and t.launches==1
    assert create()['state']=='accepted'
    assert len(calls)==1 and t.launches==1

@pytest.mark.parametrize('fault',['disabled','foreign','arm_unknown','callback_missing','callback_foreign','epoch','receiver','teid','stale','process','foreign_late'])
def test_any_guard_failure_never_posts(wired,fault):
    p,parent,current,t,other,calls,create=wired;a=p.adapter
    def foreign():other.reserve({'id':'foreign','fingerprint':'x','state':'outcome_unknown','roundId':'x','binding':{'supi':'other'}})
    if fault=='disabled':a.commissioning_enabled=False
    elif fault=='foreign':foreign()
    elif fault=='arm_unknown':t.channel.frames=[]
    elif fault=='callback_missing':a.callback_registrar=None
    elif fault=='callback_foreign':a.callback_registrar=lambda *args:'http://evil/notifications/action/'+'a'*64
    else:
        original=a.callback_registrar
        def registrar(*args):
            result=original(*args)
            if fault=='epoch':current[0]['upf']['epoch']='foreign'
            if fault=='receiver':current[0]['receiver']['podUid']='30000000-0000-0000-0000-000000000009'
            if fault=='teid':current[0]['target']['session']['downlinkTeid']+=1
            if fault=='stale':current[0]['target']['amf']['nativeBindingObservedAt']='1970-01-01T00:01:24+00:00'
            if fault=='process':t.present=False
            if fault=='foreign_late':foreign()
            return result
        a.callback_registrar=registrar
    with pytest.raises(PolicyBlocked):create()
    assert not calls and t.launches<=1
    if fault=='arm_unknown':assert a.journal.get('capture:action')['state']=='capture_unknown'

def test_uncertain_post_quarantines_and_never_rearms(wired):
    p,parent,current,t,other,calls,create=wired
    def lost(*args):calls.append('lost');raise TimeoutError()
    p.adapter.transport=lost
    assert create()['state']=='outcome_unknown'
    assert create()['state']=='outcome_unknown'
    assert calls==['lost'] and t.launches==1
    assert p.adapter.journal.get('capture:action')['state']=='capture_ready'

def test_replay_does_not_reobserve_volatile_native_or_rearm(wired):
    p,parent,current,t,other,calls,create=wired
    assert create()['state']=='accepted'
    current[0]['observedAt']='1970-01-01T00:01:41+00:00'
    def forbidden(_):raise AssertionError('Replay must not collect new native state')
    p.snapshot.observe=forbidden
    assert create()['state']=='accepted'
    assert len(calls)==1 and t.launches==1
    wrong=deepcopy(parent['binding']);wrong['supi']='imsi-208930000000008'
    with pytest.raises(PolicyBlocked,match='collision'):
        p.adapter.create_bidirectional('action','round-one',wrong,parent['profile'],parent['snapshot'],p)

def test_callback_exception_prevents_post(wired):
    p,parent,current,t,other,calls,create=wired
    def failed(*args):raise TimeoutError('explicit offline registrar failure')
    p.adapter.callback_registrar=failed
    with pytest.raises(PolicyBlocked):create()
    assert p.adapter.journal.get('action')['state']=='guard_rejected'
    assert not calls

def test_final_delay_cannot_redate_native_binding(wired):
    p,parent,current,t,other,calls,create=wired
    original=p.validate_ready
    def ready(*args):
        out=original(*args)
        p.adapter.clock=lambda:116.
        return out
    p.validate_ready=ready
    with pytest.raises(PolicyBlocked):create()
    assert not calls

def test_unknown_arm_exact_cleanup_keeps_parent_rejected(wired):
    p,parent,current,t,other,calls,create=wired
    t.channel.frames=[]
    with pytest.raises(PolicyBlocked):create()
    assert p.adapter.journal.get('action')['state']=='guard_rejected'
    t.present=False;t.channel.done=True
    now=[101.];p.clock=p.resources.clock=t.clock=lambda:now[0]
    t.advance=lambda:now.__setitem__(0,now[0]+.001)
    out=p.reconcile('action')
    assert out['state']=='released' and out['closureProof']['evidenceValidity'] is False
    assert p.adapter.journal.get('action')['state']=='guard_rejected' and not calls

def test_final_all_journal_delay_rejects_original_amf_age(wired):
    p,parent,current,t,other,calls,create=wired
    current[0]['target']['amf']['nativeBindingObservedAt']='1970-01-01T00:01:26+00:00'
    original=p.validate_ready;check=p.ownership.check;validated=[False]
    def ready(*args):
        result=original(*args)
        validated[0]=True
        return result
    def delayed_check(*args,**kwargs):
        result=check(*args,**kwargs)
        # Final registered-journal read consumes 2s after physical validation.
        if validated[0]:p.adapter.clock=lambda:102.
        return result
    p.validate_ready=ready
    p.ownership.check=delayed_check
    with pytest.raises(PolicyBlocked):create()
    assert not calls
