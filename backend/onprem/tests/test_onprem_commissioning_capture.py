"""Offline lifecycle integration; transport fixture never executes Kubernetes."""
from copy import deepcopy
import hashlib,json
from types import SimpleNamespace
import pytest
from backend.onprem.policy.policy import PolicyBlocked,PolicyJournal,canonical
from backend.onprem.policy.policy_resources import CaptureResources
from backend.onprem.evidence.commissioning_capture import CommissioningCapturePhase
from backend.onprem.evidence.commissioning_ownership import CommissioningCaptureOwnership
from backend.onprem.evidence.capture_contract import sign_intent,canonical as capture_canonical
from backend.onprem.tests.test_onprem_policy_v2_builder import prepared
from backend.onprem.tests.test_onprem_policy_resources import Transport

@pytest.fixture
def phase(prepared,tmp_path):
    adapter,binding,profile,snapshot,native,calls=prepared
    native['podIncarnations']['upf-embb-one']['uid']='30000000-0000-0000-0000-000000000001'
    native['receiver']['podUid']='30000000-0000-0000-0000-000000000002'
    body=adapter.build_bidirectional_request(binding,profile,snapshot,native,round_id='round-one')
    frozen={'roundId':'round-one','binding':binding,'profile':profile,'baseline':{'native':native},'snapshot':snapshot,'request':body}
    parent={'id':'action',**frozen,'fingerprint':hashlib.sha256(canonical(frozen).encode()).hexdigest(),
        'state':'create_inflight','createdAt':100.,'uri':None}
    adapter.journal.reserve(parent)
    other=PolicyJournal(tmp_path/'other.sqlite3');inventory=tmp_path/'inventory.json'
    inventory.write_text(json.dumps({'version':1,'journals':[str(adapter.journal.path),str(other.path)]}))
    # Transport receives the same exact derived intent, never a default PSID/TEID.
    resources=CaptureResources(journal=adapter.journal,inventory=inventory,transport=None,keys={'local':b'k'*32},enabled=True,clock=lambda:100.)
    current=[native]
    p=CommissioningCapturePhase(SimpleNamespace(observe=lambda _:deepcopy(current[0])),adapter,resources,key=b'k'*32,key_id='local',enabled=True,clock=lambda:100.)
    intent=p._intent(parent,native);transport=Transport(intent,lambda:100.);resources.transport=transport
    envelope=sign_intent(intent,key=b'k'*32,key_id='local',now=100.)
    token=hashlib.sha256(capture_canonical(envelope)).hexdigest()
    transport.channel.frames=[{'schema':'cityverse.capture-worker/v1','actionId':'action','token':token,
        'type':'ready','sequence':1,'policyEffectClaimed':False,'process':deepcopy(transport.process_value),'startedAt':100.,'deadline':145.}]
    return p,parent,current,transport,other,calls

def test_actual_lifecycle_reserves_claims_arms_and_retains_no_post_permission(phase):
    p,parent,current,t,other,calls=phase
    original=t.launch
    def launch():
        assert p.adapter.journal.get('capture:action')['state']=='capture_claimed'
        return original()
    t.launch=launch
    assert p.ownership.check(parent)['capture'] is None
    out=p.prepare('action')
    assert out['state']=='capture_ready' and not out['postAuthorized'] and not out['completeCapabilityPassed']
    assert p.adapter.journal.get('capture:action')['state']=='capture_ready'
    assert t.launches==1 and not calls
    assert p.validate_ready('action','capture:action')['state']=='capture_ready'
    assert t.launches==1

def test_default_disabled_does_not_arm(phase):
    p,parent,current,t,other,calls=phase;p.enabled=False
    with pytest.raises(PolicyBlocked):p.prepare('action')
    assert not t.launches and not calls

def test_unknown_arm_quarantines_and_never_posts_or_rearms(phase):
    p,parent,current,t,other,calls=phase;t.channel.frames=[]
    with pytest.raises(PolicyBlocked):p.prepare('action')
    assert p.adapter.journal.get('capture:action')['state']=='capture_unknown'
    with pytest.raises(PolicyBlocked):p.prepare('action')
    assert t.launches==1 and not calls

@pytest.mark.parametrize('fault',['foreign_policy','foreign_capture','inventory_changed','parent_changed'])
def test_registered_all_journal_guard_refuses_before_arm(phase,fault):
    p,parent,current,t,other,calls=phase
    if fault=='foreign_policy':other.reserve({'id':'foreign','fingerprint':'x','state':'outcome_unknown','roundId':'x','binding':{'supi':'other'}})
    if fault=='foreign_capture':
        with other.connect() as db:db.execute('INSERT INTO policy_actions VALUES(?,?)',('capture:foreign',json.dumps({'id':'capture:foreign','kind':'capture_ownership','state':'capture_ready'})))
    if fault=='inventory_changed':p.resources.inventory.write_text(json.dumps({'version':1,'journals':[str(p.adapter.journal.path)]}))
    if fault=='parent_changed':p.adapter.journal.transition('action',{'create_inflight'},'guard_rejected')
    with pytest.raises(PolicyBlocked):p.prepare('action')
    assert not t.launches and not calls

@pytest.mark.parametrize('fault',['epoch','receiver_uid','teid','stale','capture_unknown','foreign_after_arm','callback'])
def test_ready_recheck_refuses_changed_physical_or_journal_scope(phase,fault):
    p,parent,current,t,other,calls=phase;p.prepare('action')
    if fault=='epoch':current[0]['upf']['epoch']='foreign'
    if fault=='receiver_uid':current[0]['receiver']['podUid']='30000000-0000-0000-0000-000000000003'
    if fault=='teid':current[0]['target']['session']['downlinkTeid']+=1
    if fault=='stale':current[0]['target']['amf']['nativeBindingObservedAt']='1970-01-01T00:01:24+00:00'
    if fault=='capture_unknown':p.adapter.journal.mark_capture_unknown(p.resources.inventory,'capture:action',now=100.)
    if fault=='foreign_after_arm':other.reserve({'id':'foreign','fingerprint':'x','state':'outcome_unknown','roundId':'x','binding':{'supi':'other'}})
    if fault=='callback':
        wrong=deepcopy(parent['request']);wrong['ascReqData']['notifUri']='http://evil/notifications/action/'+'f'*64
        p.adapter.journal.transition('action',{'create_inflight'},'create_inflight',request=wrong)
    with pytest.raises(PolicyBlocked):p.validate_ready('action','capture:action')
    assert t.launches==1 and not calls

def test_cancel_ack_does_not_clear_owned_capture(phase):
    p,parent,current,t,other,calls=phase;p.prepare('action')
    with pytest.raises(PolicyBlocked):p.reconcile('action',cancel=True)
    assert p.adapter.journal.get('capture:action')['state']=='capture_unknown'
    assert not calls

def test_registered_owned_callback_preserved_not_compared_to_base_default(phase):
    p,parent,current,t,other,calls=phase
    request=deepcopy(parent['request']);request['ascReqData']['notifUri']='http://af/notifications/action/'+'a'*64
    p.adapter.journal.transition('action',{'create_inflight'},'create_inflight',request=request,
        callbackRegistration={'source':'owned-af-callback-registrar','actionId':'action',
            'fingerprint':parent['fingerprint'],'uri':request['ascReqData']['notifUri'],'registeredAt':100.})
    assert p.prepare('action')['state']=='capture_ready'
    assert p.adapter.journal.get('action')['request']==request and not calls

def test_exact_absence_releases_capture_but_never_upgrades_failed_evidence(phase):
    p,parent,current,t,other,calls=phase;p.prepare('action')
    p.resources.cancel('capture:action');t.present=False;t.channel.done=True
    now=[101.];p.clock=p.resources.clock=t.clock=lambda:now[0]
    t.advance=lambda:now.__setitem__(0,now[0]+.001)
    out=p.reconcile('action')
    assert out['state']=='released' and out['closureProof']['evidenceValidity'] is False
    assert p.adapter.journal.get('action')['state']=='create_inflight' and not calls
