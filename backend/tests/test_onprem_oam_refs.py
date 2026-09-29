"""Pinned AMF emits opaque urn:uuid identifiers, not full URL references."""
from urllib.parse import quote
import pytest
from threading import Event
import time

from backend.onprem_oam import NativeOamAdapter, sm_context_reference
from backend.onprem_ue import BASE_IMSI, EvidenceUnavailable

REF = "urn:uuid:12345678-1234-1234-1234-123456789012"


def test_cancelled_oam_does_not_start_network_reads():
    cancel = Event()
    cancel.set()
    calls = []
    adapter = NativeOamAdapter('http://amf', 'http://smf', fetch=lambda url: calls.append(url))
    with pytest.raises(EvidenceUnavailable, match='cancelled'):
        adapter.collect(cancel=cancel)
    assert calls == []


def test_empty_oam_inventory_cannot_bypass_expired_deadline():
    def fetch(url):
        if url.endswith('/nsmf-oam/v1/'):
            return {'status': 'Service Available'}
        time.sleep(0.025)
        return []
    adapter = NativeOamAdapter('http://amf', 'http://smf', fetch=fetch)
    with pytest.raises(EvidenceUnavailable, match='timed out'):
        adapter.collect(deadline=time.monotonic() + 0.01)


@pytest.mark.parametrize("value", [REF, "https://untrusted.invalid/sm-contexts/" + REF,
                                  "http://untrusted.invalid/sm-contexts/" + quote(REF, safe="")])
def test_native_urn_survives_reference_normalization(value):
    assert sm_context_reference(value) == REF


@pytest.mark.parametrize("value", [None, "", "../target", "urn:uuid:x?query", "http://bad/", ".."]) 
def test_malformed_reference_fails_closed(value):
    with pytest.raises(EvidenceUnavailable):
        sm_context_reference(value)


def test_native_urn_positive_and_persisted_residual_request_keep_full_identifier(tmp_path):
    supi = f"imsi-{BASE_IMSI}"
    active = True
    calls = []
    def fetch(url):
        calls.append(url)
        if url.endswith('/nsmf-oam/v1/'):
            return {'status': 'Service Available'}
        if 'registered-ue-context' in url:
            return [{'Supi': supi, 'AccessType': '3GPP_ACCESS', 'PduSessions': [{'PduSessionId': '1', 'SmContextRef': REF}]}] if active else []
        assert url == 'http://smf/nsmf-oam/v1/ue-pdu-session-info/' + quote(REF, safe='')
        return {'Supi': supi, 'PDUSessionID': '1', 'Sst': '1', 'Sd': '000001', 'Dnn': 'internet',
                'PDUAddress': '10.101.0.1', 'UpCnxState': 'ACTIVATED'}
    path = tmp_path / 'refs.sqlite3'
    adapter = NativeOamAdapter('http://amf', 'http://smf', fetch=fetch, reference_db=path)
    observed = adapter.collect()
    assert observed['ues'][0]['smf']['established'] is True
    assert observed['ues'][0]['smf']['smContextRef'] == REF
    assert observed['sources']['smf']['inventoryComplete'] is False
    active = False
    restarted = NativeOamAdapter('http://amf', 'http://smf', fetch=fetch, reference_db=path)
    residual = restarted.collect()['ues'][0]
    assert residual['amf']['registered'] is False
    assert residual['smf']['smContextRef'] == REF
