"""Pinned AMF emits opaque urn:uuid identifiers, not full URL references."""
from urllib.parse import quote
from datetime import datetime, timezone
import pytest
from threading import Event
import time

from backend.onprem.integrations.oam import NativeOamAdapter, sm_context_reference
from backend.onprem.runtime.ue import BASE_IMSI, EvidenceUnavailable

REF = "urn:uuid:12345678-1234-1234-1234-123456789012"
BOOT = "7b8e4f28-5717-4c1b-9cff-1c2eca4b8fee"
NOW = datetime(2026, 10, 1, 10, 0, tzinfo=timezone.utc)


def inventory(*contexts):
    return {"SchemaVersion": "cityverse.smf-oam/v1", "InventoryComplete": False,
            "Consistency": "non-atomic-sync-map-range", "Count": len(contexts), "Contexts": list(contexts)}


def smf_context(supi, session="1", ref=REF):
    return {"SmContextRef": ref, "Supi": supi, "PDUSessionID": session,
            "Dnn": "internet", "Sst": "1", "Sd": "000001", "AnType": "3GPP_ACCESS",
            "PDUAddress": "10.101.0.1", "UpCnxState": "ACTIVATED"}


def authoritative_inventory(*contexts, boot=BOOT, observed_at="2026-10-01T10:00:00.123456789Z", count=None):
    return {"SchemaVersion": "cityverse.smf-oam/v2", "InventoryComplete": True,
            "Consistency": "atomic-membership-and-projection", "BootEpoch": boot,
            "ObservedAt": observed_at, "Count": len(contexts) if count is None else count,
            "Contexts": list(contexts)}


def authoritative_fetch(supi, inventories):
    snapshots = iter(inventories)
    def fetch(url):
        if url.endswith('/nsmf-oam/v1/'):
            return {'status': 'Service Available'}
        if url.endswith('/nsmf-oam/v1/sm-contexts'):
            return next(snapshots)
        if 'registered-ue-context' in url:
            return []
        if '/ue-pdu-session-info/' in url:
            return smf_context(supi)
        raise AssertionError(url)
    return fetch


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
        if url.endswith('/nsmf-oam/v1/sm-contexts'):
            return inventory()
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
        if url.endswith('/nsmf-oam/v1/sm-contexts'):
            return inventory(smf_context(supi)) if active else inventory()
        if 'registered-ue-context' in url:
            return [{'Supi': supi, 'AccessType': '3GPP_ACCESS', 'PduSessions': [{'PduSessionId': '1', 'SmContextRef': REF}]}] if active else []
        if '/ue-pdu-session-info/' in url:
            return smf_context(supi) if active else None
    path = tmp_path / 'refs.sqlite3'
    adapter = NativeOamAdapter('http://amf', 'http://smf', fetch=fetch, reference_db=path)
    observed = adapter.collect()
    assert observed['ues'][0]['smf']['established'] is True
    assert observed['ues'][0]['smf']['smContextRef'] == REF
    assert observed['sources']['smf']['inventoryComplete'] is False
    active = False
    restarted = NativeOamAdapter('http://amf', 'http://smf', fetch=fetch, reference_db=path)
    assert restarted.collect()['ues'] == []
    assert restarted._known() == {}


def test_global_inventory_reports_context_missing_from_empty_amf_as_residual():
    supi = f"imsi-{BASE_IMSI + 999}"
    def fetch(url):
        if url.endswith('/nsmf-oam/v1/'):
            return {'status': 'Service Available'}
        if url.endswith('/nsmf-oam/v1/sm-contexts'):
            return inventory(smf_context(supi))
        if 'registered-ue-context' in url:
            return []
        if '/ue-pdu-session-info/' in url:
            return smf_context(supi)
        raise AssertionError(url)
    result = NativeOamAdapter('http://amf', 'http://smf', fetch=fetch, prototype_inventory=True).collect()
    assert result['sources']['smf']['inventoryComplete'] is False
    assert result['sources']['smf']['contextCount'] == 1
    assert result['ues'][0]['amf']['registered'] is False
    assert result['ues'][0]['smf']['smContextRef'] == REF


@pytest.mark.parametrize('bad', [
    None,
    {"SchemaVersion": "wrong", "Count": 0, "Contexts": []},
    {"SchemaVersion": "cityverse.smf-oam/v1", "Count": 1, "Contexts": []},
])
def test_incompatible_global_inventory_fails_closed(bad):
    def fetch(url):
        if url.endswith('/nsmf-oam/v1/'):
            return {'status': 'Service Available'}
        if url.endswith('/nsmf-oam/v1/sm-contexts'):
            return bad
        return []
    with pytest.raises(EvidenceUnavailable, match='inventory'):
        NativeOamAdapter('http://amf', 'http://smf', fetch=fetch, prototype_inventory=True).collect()


def test_authoritative_inventory_is_explicit_and_reports_complete_source():
    supi = f"imsi-{BASE_IMSI}"
    snapshot = authoritative_inventory(smf_context(supi))
    result = NativeOamAdapter(
        'http://amf', 'http://smf', fetch=authoritative_fetch(supi, [snapshot, snapshot]),
        authoritative_inventory=True, wall_time=lambda: NOW,
    ).collect()
    source = result['sources']['smf']
    assert source == {
        'available': True, 'observedAt': source['observedAt'],
        'source': 'free5gc-v4.2.2:nsmf-oam/v1', 'inventoryComplete': True,
        'schemaVersion': 'cityverse.smf-oam/v2',
        'consistency': 'atomic-membership-and-projection',
        'bootEpoch': BOOT, 'nativeObservedAt': snapshot['ObservedAt'], 'contextCount': 1,
    }
    assert source['observedAt'] != source['nativeObservedAt']
    assert result['ues'][0]['amf']['registered'] is False
    assert result['ues'][0]['smf']['smContextRef'] == REF


def test_default_official_smf_path_does_not_request_inventory():
    calls = []
    def fetch(url):
        calls.append(url)
        return {'status': 'Service Available'} if url.endswith('/nsmf-oam/v1/') else []
    result = NativeOamAdapter('http://amf', 'http://smf', fetch=fetch).collect()
    assert result['sources']['smf']['inventoryComplete'] is False
    assert not any(url.endswith('/sm-contexts') for url in calls)


@pytest.mark.parametrize('mutation', [
    {'SchemaVersion': 'cityverse.smf-oam/v1'},
    {'InventoryComplete': False},
    {'Consistency': 'non-atomic-sync-map-range'},
    {'BootEpoch': 'not-a-uuid'},
    {'Count': 2},
])
def test_authoritative_inventory_rejects_invalid_contract(mutation):
    supi = f"imsi-{BASE_IMSI}"
    snapshot = authoritative_inventory(smf_context(supi))
    snapshot.update(mutation)
    with pytest.raises(EvidenceUnavailable, match='[Aa]uthoritative|count'):
        NativeOamAdapter(
            'http://amf', 'http://smf', fetch=authoritative_fetch(supi, [snapshot]),
            authoritative_inventory=True, wall_time=lambda: NOW,
        ).collect()


@pytest.mark.parametrize('observed_at', [
    '2026-10-01T09:59:29Z',
    '2026-10-01T10:00:11Z',
    '2026-10-01 10:00:00Z',
])
def test_authoritative_inventory_rejects_stale_future_or_malformed_time(observed_at):
    supi = f"imsi-{BASE_IMSI}"
    snapshot = authoritative_inventory(smf_context(supi), observed_at=observed_at)
    with pytest.raises(EvidenceUnavailable, match='time|stale|future'):
        NativeOamAdapter(
            'http://amf', 'http://smf', fetch=authoritative_fetch(supi, [snapshot]),
            authoritative_inventory=True, wall_time=lambda: NOW,
        ).collect()


def test_authoritative_inventory_accepts_bounded_producer_clock_ahead():
    # The kubeadm SMF clock can be about 5.5 seconds ahead of the host. Keep
    # the bounded skew while still rejecting future dates beyond ten seconds.
    snapshot = authoritative_inventory(observed_at='2026-10-01T10:00:06Z')
    result = NativeOamAdapter(
        'http://amf', 'http://smf', fetch=authoritative_fetch('', [snapshot, snapshot]),
        authoritative_inventory=True, wall_time=lambda: NOW,
    ).collect()
    assert result['sources']['smf']['inventoryComplete'] is True
    assert result['sources']['smf']['contextCount'] == 0


def test_authoritative_inventory_rejects_epoch_change_during_operation():
    supi = f"imsi-{BASE_IMSI}"
    first = authoritative_inventory(smf_context(supi))
    second = authoritative_inventory(smf_context(supi), boot='85393279-b6b6-42ad-b621-919c5598307d')
    with pytest.raises(EvidenceUnavailable, match='epoch changed'):
        NativeOamAdapter(
            'http://amf', 'http://smf', fetch=authoritative_fetch(supi, [first, second]),
            authoritative_inventory=True, wall_time=lambda: NOW,
        ).collect()


def test_authoritative_inventory_rejects_same_epoch_membership_change():
    supi = f"imsi-{BASE_IMSI}"
    opening = authoritative_inventory()
    closing = authoritative_inventory(smf_context(supi))
    with pytest.raises(EvidenceUnavailable, match='inventory changed'):
        NativeOamAdapter(
            'http://amf', 'http://smf', fetch=authoritative_fetch(supi, [opening, closing]),
            authoritative_inventory=True, wall_time=lambda: NOW,
        ).collect()


def test_inventory_token_header_is_scoped_to_exact_inventory_url():
    adapter = NativeOamAdapter(
        'http://amf', 'http://smf', token='legacy-oam-token',
        inventory_token='inventory-only-token', authoritative_inventory=True,
    )
    assert adapter._authorization_headers('http://smf/nsmf-oam/v1/sm-contexts') == {
        'Authorization': 'Bearer inventory-only-token'
    }
    for url in [
        'http://amf/namf-oam/v1/registered-ue-context',
        'http://smf/nsmf-oam/v1/',
        'http://smf/nsmf-oam/v1/ue-pdu-session-info/ref',
        'http://smf/nsmf-oam/v1/sm-contexts/',
        'http://smf/nsmf-oam/v1/sm-contexts?query=1',
    ]:
        assert adapter._authorization_headers(url) == {'Authorization': 'Bearer legacy-oam-token'}


def test_inventory_token_is_not_reused_when_legacy_token_is_absent():
    adapter = NativeOamAdapter('http://amf', 'http://smf', inventory_token='inventory-only-token')
    assert adapter._authorization_headers('http://smf/nsmf-oam/v1/sm-contexts') == {
        'Authorization': 'Bearer inventory-only-token'
    }
    assert adapter._authorization_headers('http://amf/namf-oam/v1/registered-ue-context') == {}
    assert adapter._authorization_headers('http://smf/nsmf-oam/v1/') == {}


def test_authoritative_inventory_rejects_duplicate_and_unknown_residuals():
    supi = f"imsi-{BASE_IMSI}"
    duplicate = authoritative_inventory(smf_context(supi), smf_context(
        supi, session='2', ref='urn:uuid:aaaaaaaa-1234-4234-9234-123456789012'))
    with pytest.raises(EvidenceUnavailable, match='multiple sessions'):
        NativeOamAdapter('http://amf', 'http://smf', fetch=authoritative_fetch(supi, [duplicate]),
                         authoritative_inventory=True, wall_time=lambda: NOW).collect()
    unknown = authoritative_inventory(smf_context('imsi-999999999999999'))
    with pytest.raises(EvidenceUnavailable, match='unknown residual'):
        NativeOamAdapter('http://amf', 'http://smf', fetch=authoritative_fetch(supi, [unknown]),
                         authoritative_inventory=True, wall_time=lambda: NOW).collect()


def test_authoritative_mode_preserves_durable_ref_until_exact_native_404(tmp_path):
    supi = f"imsi-{BASE_IMSI}"
    active = authoritative_inventory(smf_context(supi))
    empty = authoritative_inventory()
    path = tmp_path / 'refs.sqlite3'
    first = NativeOamAdapter('http://amf', 'http://smf', fetch=authoritative_fetch(supi, [active, active]),
                             reference_db=path, authoritative_inventory=True, wall_time=lambda: NOW)
    assert len(first.collect()['ues']) == 1

    calls = []
    snapshots = iter([empty, empty])
    def absent(url):
        calls.append(url)
        if url.endswith('/nsmf-oam/v1/'):
            return {'status': 'Service Available'}
        if url.endswith('/sm-contexts'):
            return next(snapshots)
        if 'registered-ue-context' in url:
            return []
        if '/ue-pdu-session-info/' in url:
            return None
        raise AssertionError(url)
    restarted = NativeOamAdapter('http://amf', 'http://smf', fetch=absent, reference_db=path,
                                 authoritative_inventory=True, wall_time=lambda: NOW)
    assert restarted.collect()['ues'] == []
    assert restarted._known() == {}
    assert any('/ue-pdu-session-info/' in url for url in calls)


def test_authoritative_inventory_cannot_rebind_durable_reference():
    supi = f"imsi-{BASE_IMSI}"
    first_snapshot = authoritative_inventory(smf_context(supi))
    adapter = NativeOamAdapter(
        'http://amf', 'http://smf', fetch=authoritative_fetch(supi, [first_snapshot, first_snapshot]),
        authoritative_inventory=True, wall_time=lambda: NOW,
    )
    adapter.collect()
    rebound = authoritative_inventory(smf_context(supi, session='2'))
    adapter.fetch = authoritative_fetch(supi, [rebound])
    with pytest.raises(EvidenceUnavailable, match='durable identity'):
        adapter.collect()


def test_inventory_modes_are_mutually_exclusive():
    with pytest.raises(ValueError, match='mutually exclusive'):
        NativeOamAdapter('http://amf', 'http://smf', prototype_inventory=True, authoritative_inventory=True)
