"""Authority retirement and track selection are separate from AI success."""
import os
from uuid import uuid4

import pytest

from backend.onprem.validation import normal as normal
from backend.onprem.validation import constrained as controlled
from test.subsystems.onprem.test_scenario_fixture_normal import _source, _snapshot


@pytest.mark.parametrize('outcome', ['passed', 'failed', 'cancelled'])
def test_no_write_authority_retires_after_verified_owned_terminal_cleanup(tmp_path, monkeypatch, outcome):
    if os.name == 'posix': monkeypatch.setattr(normal, '_OWNER_UID', os.getuid())
    journal, rounds, ue, events = _source(tmp_path)
    request_id = str(uuid4())
    normal.arm_normal(journal, request_id, events, 'a'*64, normal.workload_contract_digest(events),
                      round_db=rounds, ue_db=ue)
    snapshot = _snapshot(request_id, events)
    claim = normal.claim_normal(journal, snapshot, expected_config_sha256='a'*64)
    snapshot.update(stage='completed', cleanupStatus='verified', executionOutcome=outcome,
                    actions=[dict(kind='scenario_validation_track', accepted=True, fixtureClaim=claim),
                             dict(kind='adaptive_qer_cleanup', cleanupVerified=True, policyActionIds=[])])
    assert normal.complete_normal(journal, snapshot) == claim
    assert normal.read_normal_receipt(journal, request_id)['state'] == 'released'
    assert snapshot['executionOutcome'] == outcome


@pytest.mark.parametrize('fault', ['not_terminal', 'cleanup_blocked', 'model_write', 'cohort_changed'])
def test_failed_round_cannot_release_incomplete_or_foreign_authority(tmp_path, monkeypatch, fault):
    if os.name == 'posix': monkeypatch.setattr(normal, '_OWNER_UID', os.getuid())
    journal, rounds, ue, events = _source(tmp_path)
    request_id = str(uuid4())
    normal.arm_normal(journal, request_id, events, 'a'*64, normal.workload_contract_digest(events),
                      round_db=rounds, ue_db=ue)
    snapshot = _snapshot(request_id, events)
    claim = normal.claim_normal(journal, snapshot, expected_config_sha256='a'*64)
    snapshot.update(stage='completed', cleanupStatus='verified', executionOutcome='failed',
                    actions=[dict(kind='scenario_validation_track', accepted=True, fixtureClaim=claim),
                             dict(kind='adaptive_qer_cleanup', cleanupVerified=True, policyActionIds=[])])
    if fault == 'not_terminal': snapshot['stage'] = 'cleaning'
    if fault == 'cleanup_blocked': snapshot['cleanupStatus'] = 'blocked'
    if fault == 'model_write': snapshot['actions'][1]['policyActionIds'] = ['unresolved-action']
    if fault == 'cohort_changed': snapshot['perUe'][0]['podUid'] = str(uuid4())
    with pytest.raises(normal.FixtureBlocked): normal.complete_normal(journal, snapshot)
    assert normal.read_normal_receipt(journal, request_id)['state'] == 'cohort_sealed'


def test_controlled_track_is_not_misread_as_missing_normal_authority(tmp_path, monkeypatch):
    if os.name == 'posix': monkeypatch.setattr(normal, '_OWNER_UID', os.getuid())
    journal, rounds, ue, events = _source(tmp_path)
    request_id = str(uuid4())
    registry = tmp_path / 'quarantine.json'
    controlled.arm_constrained(journal, request_id, events, 'a'*64,
        controlled.probe_workload_contract_digest(events), round_db=rounds, ue_db=ue,
        quarantine_registry=registry)
    snapshot = _snapshot(request_id, events)
    claim = controlled.claim_constrained(journal, snapshot, expected_config_sha256='a'*64,
                                         expected_quarantine_registry=registry)
    snapshot['actions'] = [dict(kind='scenario_validation_track', accepted=True, fixtureClaim=claim)]
    assert normal.normal_claim_for_snapshot(journal, snapshot) is None
    assert controlled.constrained_claim_for_snapshot(journal, snapshot,
        expected_quarantine_registry=registry) == claim
    # An independently unfinished normal arm still owns its no-write fence.
    normal.arm_normal(journal, str(uuid4()), events, 'a'*64, normal.workload_contract_digest(events),
                      round_db=rounds, ue_db=ue)
    with pytest.raises(normal.FixtureBlocked, match='Another fixture arm'):
        normal.normal_claim_for_snapshot(journal, snapshot)
