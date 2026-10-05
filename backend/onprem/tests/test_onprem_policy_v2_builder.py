"""Offline v2 official request preparation; no capture or N5 live acceptance."""
from copy import deepcopy
import pytest
from backend.onprem.policy.policy import OfficialN5Adapter,PolicyJournal,PolicyBlocked,BIDIRECTIONAL_PROFILE
from backend.onprem.tests.test_onprem_commissioning_snapshot import Fixture
from backend.onprem.tests.test_onprem_amf_ambr import ts

@pytest.fixture
def prepared(tmp_path):
    f=Fixture(tmp_path)
    for i,row in enumerate(f.rig.round['perUe'],1):
        row['podUid']='00000000-0000-0000-0000-'+str(i).zfill(12)
        row['smContextRef']='urn:uuid:10000000-0000-0000-0000-'+str(i).zfill(12)
    f.rig.round['connectivityEvidence']['identities']=deepcopy(f.rig.round['perUe'])
    f.save(f.rig.round,f.native())
    native=f.factory.observe(f.rig.supi);assert native['available']
    target=native['target']['binding']
    binding={k:target[k] for k in ('supi','dnn','sst','sd','smContextRef','podUid','tun')}
    binding.update(ip=target['ueIp'],generation=132)
    snapshot={'sequence':1,'policyRevision':0,'generation':132,'observedAt':100,'totalUes':2}
    journal=PolicyJournal(tmp_path/'policy.sqlite3');calls=[]
    adapter=OfficialN5Adapter(journal,'http://pcf/npcf-policyauthorization/v1','http://af/notifications',clock=lambda:100.,
        capability_enabled=True,transport=lambda *args:calls.append(args))
    return adapter,binding,deepcopy(BIDIRECTIONAL_PROFILE),snapshot,native,calls

def test_v2_exact_official_body_from_real_snapshot_factory(prepared):
    adapter,binding,profile,snapshot,native,calls=prepared
    body=adapter.build_bidirectional_request(binding,profile,snapshot,native,round_id='round-one')
    component=body['ascReqData']['medComponents']['1']
    assert component['marBwUl']==component['marBwDl']=='1 Mbps'
    assert component['medSubComps']['1']['fDescs']==[
        'permit in 17 from 10.101.0.21 to 172.22.61.20 5201',
        'permit out 17 from 172.22.61.20 5203 to 10.101.0.21']
    assert '10.101.0.22' not in str(body) and '5202' not in str(body) and '5204' not in str(body)
    assert adapter.validate_bidirectional_request(body,binding,profile,snapshot,native,round_id='round-one')==body
    assert calls==[] and adapter.journal.unresolved()==[]

def test_observation_only_free_ran_evidence_never_authorizes_policy_write(prepared):
    adapter,binding,profile,snapshot,native,calls=prepared
    native['evidenceTrust']='observation-only-no-per-ue-ngap-binding'
    native['criticalOperationEligible']=False
    for role in ('target','control'):
        native[role]['amf']['bindingTrust']='observation-only-no-per-ue-ngap-binding'
        native[role]['amf']['strongBinding']=False
        native[role]['amf'].pop('amfUeNgapId',None);native[role]['amf'].pop('ranUeNgapId',None)
    with pytest.raises(PolicyBlocked):
        adapter.build_bidirectional_request(binding,profile,snapshot,native,round_id='round-one')
    assert calls==[] and adapter.journal.unresolved()==[]

@pytest.mark.parametrize('field,value',[
    ('uplinkMbps',2),('downlinkMbps',True),('mediaType','VIDEO'),('receiverIp','172.22.62.20'),
    ('receiverPorts',{'ul':5203,'dl':5201}),('receiverPorts',{'ul':5201,'dl':5201}),('profileId','audio-1mbps-embb-v1')])
def test_profile_not_generic_or_direction_swappable(prepared,field,value):
    a,b,p,s,n,c=prepared;p[field]=value
    with pytest.raises(PolicyBlocked):a.build_bidirectional_request(b,p,s,n,round_id='round-one')
    assert not c

@pytest.mark.parametrize('fault',['target','control','stale_native','missing_native_stamp','missing_ambr','ambr_low','qos_off','epoch','wrong_total'])
def test_missing_or_changed_actual_evidence_refuses(prepared,fault):
    a,b,p,s,n,c=prepared
    if fault=='target':n['target']['binding']['supi']=n['control']['binding']['supi']
    if fault=='control':n['control']['binding']=deepcopy(n['target']['binding'])
    if fault=='stale_native':n['target']['amf']['nativeBindingObservedAt']=ts(84)
    if fault=='missing_native_stamp':del n['target']['amf']['nativeBindingObservedAt']
    if fault=='missing_ambr':del n['target']['amf']['ueAmbrMbps']
    if fault=='ambr_low':n['control']['amf']['ueAmbrMbps']['dl']=4
    if fault=='qos_off':n['upf']['qosObservation']['enabled']=False
    if fault=='epoch':n['upf']['qosObservation']['epoch']='different'
    if fault=='wrong_total':s['totalUes']=25
    with pytest.raises(PolicyBlocked):a.build_bidirectional_request(b,p,s,n,round_id='round-one')
    assert not c and a.journal.unresolved()==[]

def test_mutated_classifier_body_refuses(prepared):
    a,b,p,s,n,c=prepared;body=a.build_bidirectional_request(b,p,s,n,round_id='round-one')
    body['ascReqData']['medComponents']['1']['medSubComps']['1']['fDescs'][1]='permit out 17 from 172.22.61.20 5201 to '+b['ip']
    with pytest.raises(PolicyBlocked):a.validate_bidirectional_request(body,b,p,s,n,round_id='round-one')

@pytest.mark.parametrize('fault',['round','scope_round','scope_generation','scope_revision','swap','supi','access','amf_pod','amf_container'])
def test_round_role_and_amf_incarnation_cannot_be_composed_from_foreign_evidence(prepared,fault):
    a,b,p,s,n,c=prepared;amf=n['target']['amf']
    if fault=='round':n['round']['roundId']='foreign-round'
    if fault=='scope_round':amf['bindingScope']['roundId']='foreign-round'
    if fault=='scope_generation':amf['bindingScope']['generation']+=1
    if fault=='scope_revision':amf['bindingScope']['policyRevision']+=1
    if fault=='swap':n['target']['amf'],n['control']['amf']=n['control']['amf'],n['target']['amf']
    if fault=='supi':amf['supi']=n['control']['binding']['supi']
    if fault=='access':amf['accessType']='NON_3GPP_ACCESS'
    if fault=='amf_pod':amf['podUid']=n['target']['binding']['podUid']
    if fault=='amf_container':amf['containerId']='replacement'
    with pytest.raises(PolicyBlocked):a.build_bidirectional_request(b,p,s,n,round_id='round-one')
    assert not c and a.journal.unresolved()==[]

def test_v2_cannot_reach_existing_create_without_real_capture_integration(prepared):
    a,b,p,s,n,c=prepared
    with pytest.raises(PolicyBlocked):a.create('action','round',b,p,{'native':n},s,lambda _:True)
    assert not c and a.journal.unresolved()==[]
