"""Real temp SQLite durability tests; closure fixtures are not live proof."""
from copy import deepcopy
from dataclasses import asdict
import json
import pytest
from backend.onprem.policy.policy import PolicyJournal,PolicyBlocked,BIDIRECTIONAL_PROFILE,canonical
from backend.onprem.scenarios.batch_traffic import build_jobs,worker_command,COMMISSIONING_PROFILE
from backend.onprem.scenarios.commissioning_traffic_journal import CommissioningTrafficJournal,digest
from backend.onprem.tests.test_onprem_batch_traffic import binding,evidence

@pytest.fixture
def rig(tmp_path):
    journal=PolicyJournal(tmp_path/'owned.db');other=PolicyJournal(tmp_path/'other.db')
    inventory=tmp_path/'inventory.json';inventory.write_text(json.dumps({'version':1,'journals':[str(journal.path),str(other.path)]}))
    bindings=[binding(0),binding(1)];jobs=build_jobs(bindings,aggregate_kbps=8000,profile=COMMISSIONING_PROFILE)
    native={'upf':{'epoch':jobs[0].upf_epoch}}
    for role,b in zip(('target','control'),bindings):
        native[role]={'binding':{**b,'ueIp':b['ip']},'session':{'pfcpSeid':b['pfcpSeid']}}
    parent={'id':'action','roundId':'round','fingerprint':'f'*64,'state':'create_inflight','createdAt':100.,
        'binding':bindings[0],'snapshot':{'generation':18,'sequence':1,'policyRevision':0},
        'profile':BIDIRECTIONAL_PROFILE,'baseline':{'native':native},'uri':None}
    journal.reserve(parent)
    pins=[{'pod':name,'podUid':uid,'container':'traffic','containerID':'containerd://'+'a'*64,
        'imageID':'docker.io/cityverse/traffic@sha256:'+'b'*64,'restartCount':0,'startedAt':90.}
        for name,uid in sorted({(j.ue_pod,j.ue_uid) for j in jobs}|{(j.receiver_pod,j.receiver_uid) for j in jobs})]
    now=[100.];store=CommissioningTrafficJournal(journal,inventory,enabled=True,clock=lambda:now[0])
    def reserve():return store.reserve('action',token='a'*32,jobs=jobs,execution_pins=pins,deadline=138.)
    return store,journal,other,jobs,pins,now,reserve

def raw(jobs):return {j.key:evidence(j) for j in jobs}

def closure(record,pins):
    def sweep(t):return [{'before':deepcopy(p),'after':deepcopy(p),'commandSha256':digest(worker_command('cancel',record['token'])),
        'exitCode':0,'stdout':'','startedAt':t,'finishedAt':t+.1} for p in pins]
    return {'source':'fixed-kubectl-batch-closure/v1','token':record['token'],'bindingSha256':record['fingerprint'],
        'workersJoinedAt':102.,'sweeps':[sweep(101.),sweep(103.)]}

def test_real_reserve_claim_immutable_receipt_release_contract(rig):
    s,j,o,jobs,pins,now,reserve=rig
    record,fresh=reserve();assert fresh and record['state']=='traffic_reserved'
    assert s.claim('action')['state']=='traffic_claimed'
    ref=s.receipt('action',token='a'*32,jobs=jobs,raw=raw(jobs),phase='native_postflight')
    s.receipt('action',token='a'*32,jobs=jobs,raw=raw(jobs),phase='final_freshness')
    with j.connect() as db:
        assert db.execute('SELECT count(*) FROM commissioning_traffic_raw').fetchone()[0]==1
        assert 'client' not in db.execute('SELECT record FROM policy_actions WHERE id=?',('traffic:action',)).fetchone()[0]
    now[0]=104.
    released=s._release_from_transport('action',closure(record,pins))
    assert released['cleanupVerified'] and released['state']=='released'
    assert released['baselineVerified'] is False and released['effectVerified'] is False
    assert j.get('action')['state']=='create_inflight'
    assert ref['bindingSha256']==record['fingerprint']

def test_default_disabled_no_table_or_reservation(rig):
    s,j,o,jobs,pins,now,reserve=rig;s.enabled=False
    with pytest.raises(PolicyBlocked):reserve()
    with j.connect() as db:assert db.execute("SELECT name FROM sqlite_master WHERE name='commissioning_traffic_raw'").fetchone() is None

@pytest.mark.parametrize('fault',['foreign','foreign_capture','inventory','parent_state','parent_supi','parent_session','parent_seid','parent_epoch'])
def test_reserve_foreign_owner_or_binding_refused(rig,fault):
    s,j,o,jobs,pins,now,reserve=rig
    if fault.startswith('foreign'):
        row={'id':'foreign','fingerprint':'a','state':'outcome_unknown','roundId':'other','binding':{'supi':'other'}}
        if fault=='foreign_capture':row.update(kind='capture_ownership',state='capture_unknown')
        o.reserve(row)
    elif fault=='inventory':s.inventory.write_text('{}')
    else:
        parent=j.get('action')
        if fault=='parent_state':parent['state']='accepted'
        if fault=='parent_supi':parent['binding']['supi']='imsi-999999999999999'
        if fault=='parent_session':parent['baseline']['native']['control']['binding']['sessionId']='2'
        if fault=='parent_seid':parent['baseline']['native']['control']['session']['pfcpSeid']='9'
        if fault=='parent_epoch':parent['baseline']['native']['upf']['epoch']='foreign'
        with j.connect() as db:db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(parent),'action'))
    with pytest.raises(PolicyBlocked):reserve()
    with j.connect() as db:assert db.execute("SELECT record FROM policy_actions WHERE id='traffic:action'").fetchone() is None

def test_no_rearm_after_claim_unknown_or_restart(rig):
    s,j,o,jobs,pins,now,reserve=rig;reserve();s.claim('action')
    with pytest.raises(PolicyBlocked):s.claim('action')
    s.unknown('action',reason='worker_unknown')
    reloaded=CommissioningTrafficJournal(j,s.inventory,enabled=True,clock=lambda:100.)
    with pytest.raises(PolicyBlocked):reloaded.claim('action')
    assert reserve()[1] is False

@pytest.mark.parametrize('fault',['change_raw','wrong_token','wrong_jobs','delete_raw','corrupt_hash','wrong_binding','expired','foreign_late'])
def test_receipt_and_active_guards_fail_closed(rig,fault):
    s,j,o,jobs,pins,now,reserve=rig;reserve();s.claim('action');records=raw(jobs)
    s.receipt('action',token='a'*32,jobs=jobs,raw=records,phase='native_postflight')
    with pytest.raises((PolicyBlocked,KeyError)):
        if fault in ('change_raw','wrong_token','wrong_jobs'):
            if fault=='change_raw':records[jobs[0].key]['clientExit']=True
            s.receipt('action',token='b'*32 if fault=='wrong_token' else 'a'*32,
                jobs=jobs[::-1] if fault=='wrong_jobs' else jobs,raw=records,phase='cleanup')
        else:
            with j.connect() as db:
                if fault=='delete_raw':db.execute('DELETE FROM commissioning_traffic_raw')
                if fault=='corrupt_hash':db.execute("UPDATE commissioning_traffic_raw SET raw_sha='bad'")
                if fault=='wrong_binding':db.execute("UPDATE commissioning_traffic_raw SET binding_sha='bad'")
            if fault=='expired':now[0]=138.
            if fault=='foreign_late':o.reserve({'id':'foreign','fingerprint':'x','state':'outcome_unknown','roundId':'other','binding':{'supi':'other'}})
            s.check('action')

@pytest.mark.parametrize('fault',['ack_only','missing_sweep','wrong_uid','wrong_container','wrong_command','nonzero','stale','unjoined','no_raw'])
def test_ack_never_closure_and_exact_two_sweep_contract(rig,fault):
    s,j,o,jobs,pins,now,reserve=rig;record,_=reserve();s.claim('action')
    if fault!='no_raw':s.receipt('action',token='a'*32,jobs=jobs,raw=raw(jobs),phase='native_postflight')
    proof=closure(record,pins);now[0]=104.
    if fault=='ack_only':proof={'cleanupVerified':True}
    if fault=='missing_sweep':proof['sweeps'].pop()
    if fault=='wrong_uid':proof['sweeps'][1][0]['after']['podUid']='foreign'
    if fault=='wrong_container':proof['sweeps'][1][0]['after']['containerID']='containerd://'+'c'*64
    if fault=='wrong_command':proof['sweeps'][1][0]['commandSha256']='a'*64
    if fault=='nonzero':proof['sweeps'][1][0]['exitCode']=1
    if fault=='stale':now[0]=119.
    if fault=='unjoined':proof['workersJoinedAt']=100.
    with pytest.raises(PolicyBlocked):s._release_from_transport('action',proof)
    assert j.get('traffic:action')['cleanupVerified'] is False

def test_foreign_owner_does_not_block_exact_owned_cleanup(rig):
    s,j,o,jobs,pins,now,reserve=rig;record,_=reserve();s.claim('action')
    s.receipt('action',token='a'*32,jobs=jobs,raw=raw(jobs),phase='native_postflight')
    s.unknown('action',reason='worker_unknown');j.transition('action',{'create_inflight'},'guard_rejected')
    o.reserve({'id':'foreign','fingerprint':'x','state':'outcome_unknown','roundId':'other','binding':{'supi':'other'}})
    now[0]=104.;assert s._release_from_transport('action',closure(record,pins))['state']=='released'
    assert o.get('foreign')['state']=='outcome_unknown'

def test_receipt_insert_rolls_back_if_owner_metadata_save_fails(rig,monkeypatch):
    s,j,o,jobs,pins,now,reserve=rig;reserve();s.claim('action')
    def failed(*args):raise PolicyBlocked('injected metadata persistence failure')
    monkeypatch.setattr(j,'_capture_save',failed)
    with pytest.raises(PolicyBlocked):s.receipt('action',token='a'*32,jobs=jobs,raw=raw(jobs),phase='native_postflight')
    with j.connect() as db:assert db.execute('SELECT count(*) FROM commissioning_traffic_raw').fetchone()[0]==0
    assert j.get('traffic:action')['rawReceipt'] is None

@pytest.mark.parametrize('field',['roundId','snapshot','profile','binding'])
def test_parent_revocation_never_permits_another_dispatch(rig,field):
    s,j,o,jobs,pins,now,reserve=rig;reserve();s.claim('action');parent=j.get('action')
    parent[field]='foreign'
    with j.connect() as db:db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(parent),'action'))
    with pytest.raises(PolicyBlocked):s.check('action')

def test_released_traffic_allows_original_capture_parent_guard(rig):
    from backend.onprem.evidence.commissioning_ownership import CommissioningCaptureOwnership
    s,j,o,jobs,pins,now,reserve=rig;record,_=reserve();s.claim('action')
    guard=CommissioningCaptureOwnership(j,s.inventory)
    with pytest.raises(PolicyBlocked):guard.check(j.get('action'))
    s.receipt('action',token='a'*32,jobs=jobs,raw=raw(jobs),phase='native_postflight')
    now[0]=104.;s._release_from_transport('action',closure(record,pins))
    assert guard.check(j.get('action'))['capture'] is None
