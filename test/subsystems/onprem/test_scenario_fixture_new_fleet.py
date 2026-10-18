"""Match the gen96 producer shape: a new round owns generation, not a lease."""
from copy import deepcopy
from uuid import uuid4

import pytest

from backend.onprem.validation import normal as fixture
from test.subsystems.onprem.test_scenario_fixture_normal import _source, _snapshot


def new_snapshot(request_id, events):
    snapshot = _snapshot(request_id, events)
    snapshot['fleetLease'] = None
    snapshot['actions'] = [dict(kind='ue_allocation', requested=True, accepted=True,
        generation=snapshot['generation'], reused=False,
        counts=dict(embb=100, urllc=0, mmtc=0, v2x=0))]
    return snapshot


def test_native_new_allocation_claim_binds_actual_null_lease_and_all_100_identities(tmp_path, monkeypatch):
    import os
    if os.name == 'posix': monkeypatch.setattr(fixture, '_OWNER_UID', os.getuid())
    journal, rounds, ue, events = _source(tmp_path)
    request_id = str(uuid4())
    fixture.arm_normal(journal, request_id, events, 'a'*64, fixture.workload_contract_digest(events),
                       round_db=rounds, ue_db=ue)
    snapshot = new_snapshot(request_id, events)
    original = deepcopy(snapshot)
    claim = fixture.claim_normal(journal, snapshot, expected_config_sha256='a'*64)
    assert claim['fleetLeaseDigest'] == fixture._digest(None)
    assert claim['cohortSha256'] == fixture.cohort_digest(snapshot['perUe'])
    assert fixture.normal_claim_for_snapshot(journal, snapshot) == claim
    assert snapshot == original
    snapshot['perUe'][0]['podUid'] = str(uuid4())
    with pytest.raises(fixture.FixtureBlocked): fixture.normal_claim_for_snapshot(journal, snapshot)


@pytest.mark.parametrize('fault', ['missing_lease_key', 'no_allocation', 'duplicate', 'reused',
                                  'wrong_generation', 'wrong_counts', 'bool_count', 'unaccepted'])
def test_null_lease_is_not_a_generic_unowned_fixture_permission(fault):
    events = dict(concert=100, typhoon=0, accident=0, medical=0, iot_surge=0)
    snapshot = new_snapshot(str(uuid4()), events)
    allocation = snapshot['actions'][0]
    if fault == 'missing_lease_key': snapshot.pop('fleetLease')
    if fault == 'no_allocation': snapshot['actions'] = []
    if fault == 'duplicate': snapshot['actions'].append(deepcopy(allocation))
    if fault == 'reused': allocation['reused'] = True
    if fault == 'wrong_generation': allocation['generation'] += 1
    if fault == 'wrong_counts': allocation['counts']['embb'] = 99
    if fault == 'bool_count': allocation['counts']['mmtc'] = False
    if fault == 'unaccepted': allocation['accepted'] = False
    assert fixture.fleet_ownership_valid(snapshot) is False


def test_controlled_claim_archives_the_actual_new_allocation_without_making_a_lease(tmp_path, monkeypatch):
    import os
    from backend.onprem.validation import constrained as controlled
    if os.name == 'posix': monkeypatch.setattr(fixture, '_OWNER_UID', os.getuid())
    journal, rounds, ue, events = _source(tmp_path)
    request_id = str(uuid4())
    registry = tmp_path / 'quarantine.json'
    controlled.arm_constrained(journal, request_id, events, 'a'*64,
        controlled.probe_workload_contract_digest(events), round_db=rounds, ue_db=ue,
        quarantine_registry=registry)
    snapshot = new_snapshot(request_id, events)
    claim = controlled.claim_constrained(journal, snapshot, expected_config_sha256='a'*64,
                                         expected_quarantine_registry=registry)
    record = controlled.read_constrained_receipt(journal, request_id)
    assert claim['fleetLeaseDigest'] == fixture._digest(None)
    assert record['ownerSnapshot']['fleetLease'] is None
    assert record['claim'] == claim and record['writePossible'] is False
