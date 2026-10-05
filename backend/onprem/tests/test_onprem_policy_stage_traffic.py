"""Real SQLite custody fixtures, never real installed/effect evidence."""
from copy import deepcopy
import hashlib
import pytest
from backend.onprem.policy.policy import canonical, PolicyBlocked
from backend.onprem.scenarios.commissioning_traffic_journal import FENCE
from backend.onprem.policy.policy_stage_traffic import PolicyStageTrafficJournal
from backend.onprem.policy.policy_stage_traffic import IMMUTABLE
from backend.onprem.scenarios.commissioning_traffic_journal import digest
from backend.onprem.tests.test_onprem_commissioning_traffic_journal import rig, raw, closure


@pytest.fixture
def stage(rig):
    base,journal,other,jobs,pins,now,reserve=rig
    row,_=reserve();base.claim('action')
    base.receipt('action',token='a'*32,jobs=jobs,raw=raw(jobs),phase='native_postflight')
    now[0]=104.;base._release_from_transport('action',closure(row,pins))
    parent=journal.get('action')
    parent.update(state='accepted',uri='http://pcf/npcf-policyauthorization/v1/app-sessions/owned',
                  httpStatus=201,callbackBound=True,commissioningOnly=True,acceptedAt=104.,
                  callbackRegistration={'source':'owned-af-callback-registrar','actionId':'action',
                      'fingerprint':parent['fingerprint'],
                      'uri':'http://pcf/notifications/action/'+parent['fingerprint'],
                      'registeredAt':103.})
    process={'pid':42,'startTicks':123,'bootId':'boot-one'}
    intent={'actionId':'action','roundId':parent['roundId'],'issuedAt':100.,
            'expiresAt':140.,'upfPodUid':'upf-uid'}
    token='c'*64;image='capture@sha256:'+'d'*64
    capture={'id':'capture:action','kind':'capture_ownership','policyActionId':'action',
             'roundId':parent['roundId'],'binding':deepcopy(parent['binding']),
             'intent':intent,'envelopeDigest':token,'workerImage':image,
             'fingerprint':digest({'intent':intent,'envelopeDigest':token,'workerImage':image}),
             'parentFence':{k:deepcopy(parent.get(k)) for k in FENCE},
             'state':'capture_pfcp_accepted','createdAt':100.,'claimedAt':100.,
             'executionFence':{'podUid':'upf-uid','containerID':'container-one',
                               'image':image,'observedAt':100.},'process':process,
             'checkpoints':[{'receivedAt':101.,'frame':{'schema':'cityverse.capture-worker/v1',
                            'type':'ready','sequence':1,'actionId':'action','token':token,
                            'policyEffectClaimed':False,'process':deepcopy(process)}},
                            {'receivedAt':102.,'frame':{'schema':'cityverse.capture-worker/v1',
                            'type':'pfcp_accepted','sequence':2,'actionId':'action','token':token,
                            'policyEffectClaimed':False}}]}
    with journal.connect() as db:
        db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(parent),'action'))
        db.execute('INSERT INTO policy_actions VALUES (?,?)',('capture:action',canonical(capture)))
    store=PolicyStageTrafficJournal(journal,base.inventory,enabled=True,clock=lambda:now[0])
    def reserve_stage(phase='effect',**overrides):
        with journal.connect() as db:text=db.execute("SELECT record FROM policy_actions WHERE id='action'").fetchone()[0]
        kwargs={'token':'b'*32,'deadline':138.,'admission_ref':{
            'parentSha256':hashlib.sha256(text.encode()).hexdigest(),'observedAt':104.}}
        kwargs.update(overrides)
        return store.reserve_intent('action',phase,**kwargs)
    return store,journal,other,now,reserve_stage


def test_intent_raw_unknown_never_proof_or_release(stage):
    s,j,o,now,reserve=stage
    row=reserve();ident=row['id']
    assert ident=='policy-traffic:action:effect'
    assert not row['dispatchAllowed'] and not row['cleanupVerified']
    ref=s.append_unverified_raw(ident,token='b'*32,raw={'partial':'synthetic'},observed_at=104.)
    assert s.read(ident)['rawReceipt']==ref
    unknown=s.mark_unknown(ident,'producer_missing')
    assert unknown['state']=='stage_unknown'
    assert not unknown['effectVerified'] and not unknown['restorationVerified']
    assert j.get('action')['state']=='accepted'
    assert not hasattr(s,'claim') and not hasattr(s,'release')


def test_default_off_no_schema(stage):
    s,j,o,n,reserve=stage;s.enabled=False
    with pytest.raises(PolicyBlocked):reserve()
    with j.connect() as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='policy_stage_traffic_raw'").fetchone()


@pytest.mark.parametrize('fault',['parent','callback','status_bool','session','capture_ready','capture_unknown','capture_foreign','capture_expired','foreign_released','inventory','baseline_hash'])
def test_admission_refuses_unknown_dependencies(stage,fault):
    s,j,o,now,reserve=stage
    with j.connect() as db:
        parent=j.get('action');capture=j.get('capture:action')
        if fault=='parent':parent['state']='released'
        if fault=='callback':parent['callbackBound']=False
        if fault=='status_bool':parent['httpStatus']=True
        if fault=='session':parent['baseline']['native']['target']['binding']['sessionId']='2'
        if fault=='capture_ready':capture['state']='capture_ready'
        if fault=='capture_unknown':capture['state']='capture_unknown'
        if fault=='capture_foreign':capture['policyActionId']='other'
        if fault=='capture_expired':capture['intent']['expiresAt']=104.
        db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(parent),'action'))
        db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(capture),'capture:action'))
        if fault=='baseline_hash':db.execute("UPDATE commissioning_traffic_raw SET raw_sha='bad'")
    if fault=='foreign_released':o.reserve({'id':'foreign','state':'released','fingerprint':'x'})
    if fault=='inventory':s.inventory.write_text('{}')
    with pytest.raises(PolicyBlocked):reserve()


@pytest.mark.parametrize('stamp',[-1.,89.,105.,float('inf'),float('nan'),True])
def test_bad_original_admission_time(stage,stamp):
    s,j,o,now,reserve=stage
    with pytest.raises(PolicyBlocked):reserve(admission_ref={'parentSha256':'a'*64,'observedAt':stamp})


def test_replay_and_token_reuse_refused(stage):
    s,j,o,now,reserve=stage;row=reserve()
    with pytest.raises(PolicyBlocked):reserve()
    s.mark_unknown(row['id'],'transport_unknown')
    with pytest.raises(PolicyBlocked):reserve()


@pytest.mark.parametrize('fault',['changed','deleted','orphan','wrong_binding','missing_table'])
def test_raw_integrity_fail_closed(stage,fault):
    s,j,o,now,reserve=stage;ident=reserve()['id']
    s.append_unverified_raw(ident,token='b'*32,raw={},observed_at=104.)
    with j.connect() as db:
        if fault=='changed':db.execute("UPDATE policy_stage_traffic_raw SET raw_json='{}'")
        if fault=='deleted':db.execute('DELETE FROM policy_stage_traffic_raw')
        if fault=='orphan':db.execute("UPDATE policy_stage_traffic_raw SET stage_id='foreign'")
        if fault=='wrong_binding':db.execute("UPDATE policy_stage_traffic_raw SET binding_sha='bad'")
        if fault=='missing_table':db.execute('DROP TABLE policy_stage_traffic_raw')
    with pytest.raises(PolicyBlocked):s.read(ident)


def test_raw_once_not_replace_or_renew(stage):
    s,j,o,now,reserve=stage;ident=reserve()['id']
    s.append_unverified_raw(ident,token='b'*32,raw={},observed_at=104.)
    with pytest.raises(PolicyBlocked):s.append_unverified_raw(ident,token='b'*32,raw={},observed_at=104.)
    with pytest.raises(PolicyBlocked):s.mark_unknown(ident,'secret message')


@pytest.mark.parametrize('fault',['token','before_creation','future','stale','nan','deadline'])
def test_raw_original_times_and_owner_preserved(stage,fault):
    s,j,o,now,reserve=stage;ident=reserve()['id'];stamp=104.;token='b'*32
    if fault=='token':token='c'*32
    if fault=='before_creation':stamp=103.
    if fault=='future':stamp=105.
    if fault=='stale':now[0]=119.
    if fault=='nan':stamp=float('nan')
    if fault=='deadline':now[0]=138.;stamp=138.
    with pytest.raises(PolicyBlocked):s.append_unverified_raw(ident,token=token,raw={},observed_at=stamp)
    assert s.read(ident)['rawReceipt'] is None


def test_restoration_distinct_no_effect_capture_reuse(stage):
    s,j,o,now,reserve=stage
    parent=j.get('action');parent.update(state='delete_unknown',httpStatus=500)
    with j.connect() as db:
        db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(parent),'action'))
    with pytest.raises(PolicyBlocked):reserve('restoration')
    with j.connect() as db:db.execute("DELETE FROM policy_actions WHERE id='capture:action'")
    row=reserve('restoration')
    assert row['id']=='policy-traffic:action:restoration' and row['captureBytes'] is None
    assert row['restorationVerified'] is False and row['dispatchAllowed'] is False


@pytest.mark.parametrize('fault',['missing_registration','registration_owner','registration_fingerprint',
    'registration_source','registration_after_accept','registration_uri','not_commissioning',
    'accepted_before_registered'])
def test_real_accepted_parent_registration_contract(stage,fault):
    s,j,o,now,reserve=stage
    parent=j.get('action')
    if fault=='missing_registration':del parent['callbackRegistration']
    elif fault=='registration_owner':parent['callbackRegistration']['actionId']='foreign'
    elif fault=='registration_fingerprint':parent['callbackRegistration']['fingerprint']='a'*64
    elif fault=='registration_source':parent['callbackRegistration']['source']='caller-json'
    elif fault=='registration_after_accept':parent['callbackRegistration']['registeredAt']=105.
    elif fault=='registration_uri':parent['callbackRegistration']['uri']='http://foreign/notifications/action'
    elif fault=='not_commissioning':parent['commissioningOnly']=False
    else:parent['acceptedAt']=102.
    with j.connect() as db:db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(parent),'action'))
    with pytest.raises(PolicyBlocked):reserve()


@pytest.mark.parametrize('fault',['missing_process','extra_process','bool_pid','zero_start_ticks',
    'empty_boot_id','ready_process_changed','fence_pod_changed','fence_after_claim',
    'wrong_ready_source','wrong_pfcp_sequence','checkpoint_after_reservation'])
def test_capture_process_and_checkpoint_custody(stage,fault):
    s,j,o,now,reserve=stage
    capture=j.get('capture:action')
    if fault=='missing_process':del capture['process']
    elif fault=='extra_process':capture['process']['trusted']=True
    elif fault=='bool_pid':capture['process']['pid']=True
    elif fault=='zero_start_ticks':capture['process']['startTicks']=0
    elif fault=='empty_boot_id':capture['process']['bootId']=''
    elif fault=='ready_process_changed':capture['checkpoints'][0]['frame']['process']['pid']=99
    elif fault=='fence_pod_changed':capture['executionFence']['podUid']='foreign'
    elif fault=='fence_after_claim':capture['executionFence']['observedAt']=101.
    elif fault=='wrong_ready_source':capture['checkpoints'][0]['frame']['schema']='caller-frame'
    elif fault=='wrong_pfcp_sequence':capture['checkpoints'][1]['frame']['sequence']=1
    else:capture['checkpoints'][1]['receivedAt']=105.
    with j.connect() as db:db.execute('UPDATE policy_actions SET record=? WHERE id=?',
                                      (canonical(capture),'capture:action'))
    with pytest.raises(PolicyBlocked):reserve()


@pytest.mark.parametrize('fault',['renamed_id','unknown_state','unknown_field','bool_created',
    'invalid_phase','bad_token','deadline','admission_future','parent_owner','snapshot_bool',
    'baseline_session','capture_owner','unknown_missing_failure','failure_extra','raw_schema'])
def test_semantic_mutation_rejected_even_with_rehash(stage,fault):
    s,j,o,now,reserve=stage;row=reserve();old=row['id']
    if fault=='renamed_id':row['id']='arbitrary-not-a-stage'
    elif fault=='unknown_state':row['state']='released'
    elif fault=='unknown_field':row['unreviewedAuthority']=True
    elif fault=='bool_created':row['createdAt']=True
    elif fault=='invalid_phase':row['phase']='baseline'
    elif fault=='bad_token':row['token']='bad'
    elif fault=='deadline':row['deadline']=row['createdAt']+39
    elif fault=='admission_future':row['admissionRef']['observedAt']=105.
    elif fault in ('parent_owner','snapshot_bool'):
        import json
        p=json.loads(row['parentBytes'])
        if fault=='parent_owner':p['id']='foreign'
        else:p['snapshot']['generation']=True
        row['parentBytes']=canonical(p)
        row['admissionRef']['parentSha256']=hashlib.sha256(row['parentBytes'].encode()).hexdigest()
    elif fault in ('baseline_session','capture_owner'):
        import json
        key='baselineBytes' if fault=='baseline_session' else 'captureBytes'
        value=json.loads(row[key])
        if fault=='baseline_session':value['jobs'][0]['session_id']='9'
        else:value['policyActionId']='foreign'
        row[key]=canonical(value)
    elif fault=='unknown_missing_failure':row['state']='stage_unknown'
    elif fault=='failure_extra':row.update(state='stage_unknown',failure={'reason':'producer_missing','observedAt':104.,'trusted':True})
    else:row['rawReceipt']={'bindingSha256':row['fingerprint'],'sha256':'a'*64,'trusted':True}
    row['fingerprint']=digest({k:row[k] for k in IMMUTABLE})
    with j.connect() as db:db.execute('UPDATE policy_actions SET id=?,record=? WHERE id=?',(row['id'],canonical(row),old))
    with pytest.raises(PolicyBlocked):s.read(row['id'])
    with pytest.raises(PolicyBlocked):s.append_unverified_raw(row['id'],token=row['token'],raw={},observed_at=104.)
    with pytest.raises(PolicyBlocked):s.mark_unknown(row['id'],'producer_missing')


def test_delayed_historical_read_does_not_renew_times(stage):
    s,j,o,now,reserve=stage;row=reserve();now[0]=1000.
    assert s.read(row['id'])==row
    with pytest.raises(PolicyBlocked):s.append_unverified_raw(row['id'],token=row['token'],raw={},observed_at=1000.)


def test_original_baseline_raw_still_checked_after_stage_reservation(stage):
    s,j,o,now,reserve=stage;row=reserve()
    with j.connect() as db:db.execute("UPDATE commissioning_traffic_raw SET raw_json='{}'")
    with pytest.raises(PolicyBlocked):s.read(row['id'])


@pytest.mark.parametrize('fault',['missing_table','extra_column','foreign_raw'])
def test_stage_raw_schema_and_foreign_rows_fail_closed_before_append(stage,fault):
    s,j,o,now,reserve=stage;row=reserve()
    with j.connect() as db:
        if fault=='missing_table':db.execute('DROP TABLE policy_stage_traffic_raw')
        elif fault=='extra_column':db.execute('ALTER TABLE policy_stage_traffic_raw ADD COLUMN trusted INTEGER')
        else:db.execute('INSERT INTO policy_stage_traffic_raw VALUES (?,?,?,?)',
                       ('foreign','a'*64,'b'*64,'{}'))
    with pytest.raises(PolicyBlocked):s.read(row['id'])
    with pytest.raises(PolicyBlocked):s.append_unverified_raw(row['id'],token=row['token'],raw={},observed_at=104.)


@pytest.mark.parametrize('fault',['raw_before_creation','raw_at_deadline','raw_bool_time',
    'unknown_bool_time','unknown_before_creation','noncanonical_record'])
def test_original_stored_time_and_record_bytes_fail_closed(stage,fault):
    s,j,o,now,reserve=stage;row=reserve();ident=row['id']
    if fault.startswith('raw_'):
        s.append_unverified_raw(ident,token=row['token'],raw={},observed_at=104.)
        row=s.read(ident)
        with j.connect() as db:
            raw=__import__('json').loads(db.execute('SELECT raw_json FROM policy_stage_traffic_raw').fetchone()[0])
            raw['observedAt']={'raw_before_creation':103.,'raw_at_deadline':row['deadline'],
                               'raw_bool_time':True}[fault]
            payload=canonical(raw)
            db.execute('UPDATE policy_stage_traffic_raw SET raw_json=?,raw_sha=?',
                       (payload,hashlib.sha256(payload.encode()).hexdigest()))
            row['rawReceipt']['sha256']=hashlib.sha256(payload.encode()).hexdigest()
            db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(row),ident))
    else:
        if fault=='unknown_bool_time':row.update(state='stage_unknown',failure={'reason':'producer_missing','observedAt':True})
        elif fault=='unknown_before_creation':row.update(state='stage_unknown',failure={'reason':'producer_missing','observedAt':row['createdAt']-1})
        with j.connect() as db:
            record=__import__('json').dumps(row,sort_keys=True,indent=2) if fault=='noncanonical_record' else canonical(row)
            db.execute('UPDATE policy_actions SET record=? WHERE id=?',(record,ident))
    with pytest.raises(PolicyBlocked):s.read(ident)


@pytest.mark.parametrize('key',['parentBytes','baselineBytes','captureBytes'])
def test_nested_unknown_authority_even_rehashed_is_rejected(stage,key):
    import json
    s,j,o,now,reserve=stage;row=reserve()
    value=json.loads(row[key]);value['extraAuthority']=True;row[key]=canonical(value)
    if key=='parentBytes':row['admissionRef']['parentSha256']=hashlib.sha256(row[key].encode()).hexdigest()
    row['fingerprint']=digest({k:row[k] for k in IMMUTABLE})
    with j.connect() as db:db.execute('UPDATE policy_actions SET record=? WHERE id=?',(canonical(row),row['id']))
    with pytest.raises(PolicyBlocked):s.read(row['id'])
