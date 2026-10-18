"""Use a validated atomic projection without N repeated native NF requests."""
from copy import deepcopy
from datetime import datetime,timezone
from uuid import UUID

import pytest

from backend.onprem.integrations.oam import NativeOamAdapter
from backend.onprem.runtime.ue import BASE_IMSI,EvidenceUnavailable
from test.subsystems.onprem.test_onprem_oam_refs import NOW, REF, authoritative_inventory, inventory, smf_context


def fixture(count=100, *, authoritative=True, residual=False, closing_change=None):
    rows = [smf_context(f'imsi-{BASE_IMSI+i}',ref='urn:uuid:'+str(UUID(int=i+1))) for i in range(count)]
    snapshot = authoritative_inventory(*rows) if authoritative else inventory(*rows)
    calls = []
    def fetch(url):
        calls.append(url)
        if url.endswith('/nsmf-oam/v1/'): return {'status':'Service Available'}
        if url.endswith('/sm-contexts'):
            out = deepcopy(snapshot)
            if closing_change and calls.count(url)>1: closing_change(out)
            return out
        if 'registered-ue-context' in url:
            return [] if residual else [dict(Supi=r['Supi'],AccessType='3GPP_ACCESS',
                PduSessions=[dict(SmContextRef=r['SmContextRef'],PduSessionId=r['PDUSessionID'])]) for r in rows]
        if '/ue-pdu-session-info/' in url:
            return rows[0]
        raise AssertionError(url)
    adapter = NativeOamAdapter('http://amf','http://smf',fetch=fetch,
        authoritative_inventory=authoritative,prototype_inventory=not authoritative,wall_time=lambda:NOW)
    return adapter,calls,rows


@pytest.mark.parametrize('residual',[False,True])
def test_full_100_native_sessions_use_four_calls_and_original_snapshot_clock(residual):
    adapter,calls,rows = fixture(residual=residual)
    result = adapter.collect()
    assert len(result['ues']) == 100
    assert len(calls) == 4
    assert not any('/ue-pdu-session-info/' in url for url in calls)
    assert calls.count('http://smf/nsmf-oam/v1/sm-contexts') == 2
    for row in result['ues']:
        assert row['amf']['registered'] is not residual
        assert row['smf']['established'] is True
        assert row['smf']['observedAt'] == result['sources']['smf']['observedAt']
    assert {r['smf']['smContextRef'] for r in result['ues']} == {r['SmContextRef'] for r in rows}


@pytest.mark.parametrize('field,value',[('PDUAddress','10.101.0.99'),('UpCnxState','DEACTIVATED'),
    ('Dnn','changed'),('Sst','2'),('Sd','000002')])
def test_closing_projection_changes_still_reject_entire_observation(field,value):
    def change(out): out['Contexts'][0][field] = value
    adapter,calls,_ = fixture(count=1,closing_change=change)
    with pytest.raises(EvidenceUnavailable,match='inventory changed'): adapter.collect()
    assert not any('/ue-pdu-session-info/' in url for url in calls)


def test_prototype_inventory_keeps_individual_lookup():
    adapter,calls,_ = fixture(count=1,authoritative=False)
    assert adapter.collect()['ues'][0]['smf']['established'] is True
    assert sum('/ue-pdu-session-info/' in u for u in calls) == 1


@pytest.mark.parametrize('response',[None,'present'])
def test_missing_durable_reference_requires_native_404_and_never_hides_residual(response):
    supi=f'imsi-{BASE_IMSI}'
    calls=[]
    def fetch(url):
        calls.append(url)
        if url.endswith('/nsmf-oam/v1/'): return {'status':'Service Available'}
        if url.endswith('/sm-contexts'): return authoritative_inventory()
        if 'registered-ue-context' in url: return []
        if '/ue-pdu-session-info/' in url: return smf_context(supi) if response else None
        raise AssertionError(url)
    adapter=NativeOamAdapter('http://amf','http://smf',fetch=fetch,
        authoritative_inventory=True,wall_time=lambda:NOW)
    adapter._references[REF]=(supi,'1')
    result=adapter.collect()
    assert sum('/ue-pdu-session-info/' in u for u in calls)==1
    assert len(result['ues'])==int(response is not None)
    assert bool(adapter._known()) is (response is not None)
