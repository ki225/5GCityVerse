from dataclasses import replace
from datetime import datetime, timezone
import pytest
from backend.onprem.policy.amf_ambr import AmfIncarnation, ExpectedUe, BoundAmfRead, parse_ue_ambr

def ts(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat()

def fixture():
    instance=AmfIncarnation('pod-a','containerd://abc','image@sha256:abc',0,ts(1),'nf-a')
    expected=ExpectedUe('imsi-208930000000001','3GPP_ACCESS','42','7',ts(100),instance)
    transport=BoundAmfRead(instance,instance,ts(100),ts(102))
    raw={'available':True,'source':'amf-active-ue-context','observedAt':ts(101),
         'nfInstanceId':'nf-a','supi':expected.supi,'accessType':'3GPP_ACCESS',
         'amfUeNgapId':'42','ranUeNgapId':'7','uplink':'5 Mbps','downlink':'6000 Kbps'}
    return raw,expected,transport

def check(raw=None, expected=None, transport=None, now=103):
    base,e,t=fixture()
    return parse_ue_ambr(base if raw is None else raw,expected=e if expected is None else expected,
                         transport=t if transport is None else transport,now=now)

def unavailable(result):
    assert result['available'] is False
    assert 'ueAmbrMbps' not in result
    assert result['enforcementVerified'] is False

def test_exact_current_context_is_observation_not_enforcement():
    result=check()
    assert result['available'] is True and result['ueAmbrMbps']=={'ul':5,'dl':6}
    assert result['enforcementVerified'] is False

@pytest.mark.parametrize('field,value', [('supi','imsi-208930000000002'),('nfInstanceId','nf-b'),
    ('accessType','NON_3GPP_ACCESS'),('amfUeNgapId','43'),('ranUeNgapId','8'),('source','database'),
    ('source','smf-session-ambr'),('available',1),('observedAt',ts(80)),('observedAt',ts(105)),
    ('observedAt','2026-09-30T00:00:00')])
def test_wrong_identity_source_time_unavailable(field,value):
    raw,_,_=fixture()
    raw[field]=value
    unavailable(check(raw))

@pytest.mark.parametrize('field',list(fixture()[0]))
def test_missing_field_unavailable(field):
    raw,_,_=fixture()
    del raw[field]
    unavailable(check(raw))

@pytest.mark.parametrize('value',['-1 Mbps','0 Mbps','NaN Mbps','Infinity Mbps','5 mbps','5Mbps',5,None,'1e6 bps'])
def test_invalid_units_or_nonpositive_rates(value):
    raw,_,_=fixture()
    raw['uplink']=value
    unavailable(check(raw))

@pytest.mark.parametrize('field,value',[('pod_uid','other'),('container_id','other'),('image_id','other'),
    ('restart_count',1),('started_at',ts(2)),('nf_instance_id','other')])
def test_restart_or_replacement_during_read(field,value):
    _,_,transport=fixture()
    unavailable(check(transport=replace(transport,after=replace(transport.after,**{field:value}))))

def test_payload_provenance_cannot_replace_trusted_transport():
    raw,expected,transport=fixture()
    raw['transport']=transport
    unavailable(parse_ue_ambr(raw,expected=expected,now=103))

@pytest.mark.parametrize('now',[116,float('nan'),float('inf'),True])
def test_stale_transport_or_bad_clock(now):
    unavailable(check(now=now))

@pytest.mark.parametrize('field,value',[('ran_ue_ngap_id','4294967295'),('ran_ue_ngap_id','-1'),
    ('amf_ue_ngap_id',str(2**40)),('amf_ue_ngap_id','042'),('observed_at',ts(1))])
def test_bad_or_stale_expected_binding(field,value):
    _,expected,_=fixture()
    unavailable(check(expected=replace(expected,**{field:value})))

@pytest.mark.parametrize('value,mbps',[('5000000 bps',5),('5000 Kbps',5),('5 Mbps',5),('0.005 Gbps',5),('0.000005 Tbps',5)])
def test_supported_decimal_units(value,mbps):
    raw,_,_=fixture()
    raw['uplink']=value
    assert check(raw)['ueAmbrMbps']['ul']==mbps


@pytest.mark.parametrize('binding_time,allowed',[(90,False),(98.999,False),(99,True)])
def test_binding_cannot_predate_current_container_epoch_even_within_skew(binding_time,allowed):
    raw,expected,transport=fixture()
    instance=replace(expected.incarnation,started_at=ts(99))
    expected=replace(expected,incarnation=instance,observed_at=ts(binding_time))
    transport=replace(transport,before=instance,after=instance)
    result=check(raw,expected,transport)
    if allowed: assert result['available'] is True
    else: unavailable(result)


@pytest.mark.parametrize('side',['before','after'])
@pytest.mark.parametrize('invalid',[True,1.0])
def test_each_transport_incarnation_checks_restart_type_before_equality(side,invalid):
    raw,expected,transport=fixture()
    instance=replace(expected.incarnation,restart_count=1)
    expected=replace(expected,incarnation=instance)
    transport=replace(transport,before=instance,after=instance)
    transport=replace(transport,**{side:replace(instance,restart_count=invalid)})
    unavailable(check(raw,expected,transport))
