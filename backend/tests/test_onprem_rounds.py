import concurrent.futures

import pytest

from backend.onprem_rounds import (EVENT_SLICES, RoundConflict, RoundLedger,
                                  bind_scenarios, slice_counts, validate_round)
from backend.onprem_ue import allocate


def intent(request_id="one", baseline=1, **events):
    return {"requestId": request_id, "baselineUes": baseline,
            "events": {event: events.get(event, 0) for event in EVENT_SLICES}, "strategy": "none"}


CAPABILITIES = {"start": True, "staticPolicy": False, "aiPolicy": False}


def reserve(ledger, body):
    return ledger.reserve(body, baseline_verified=True, capabilities=CAPABILITIES)


@pytest.mark.parametrize("invalid", [-1, 1.5, True, "1", float("nan"), float("inf"), 51])
def test_round_rejects_invalid_integer_counts(invalid):
    with pytest.raises(ValueError):
        validate_round(intent(baseline=invalid))


def test_shared_budget_and_disjoint_same_slice_groups():
    body = intent(baseline=10, concert=10, typhoon=10, medical=10, accident=5, iot_surge=5)
    validate_round(body)
    rows = bind_scenarios(body, allocate(slice_counts(body)))
    assert len(rows) == len({row["supi"] for row in rows}) == 50
    assert len([row for row in rows if row["scenario"] == "medical"]) == 10
    assert len([row for row in rows if row["scenario"] == "typhoon"]) == 10
    body["baselineUes"] += 1
    with pytest.raises(ValueError):
        validate_round(body)


def test_round_survives_restart_and_blocks_overlap(tmp_path):
    path = tmp_path / "rounds.sqlite3"
    ledger = RoundLedger(path)
    first = reserve(ledger, intent())
    restored = RoundLedger(path)
    assert restored.current() == first
    assert reserve(restored, intent()) == first
    with pytest.raises(RoundConflict):
        reserve(restored, intent("two"))
    with pytest.raises(RoundConflict):
        reserve(restored, intent(baseline=2))


def test_atomic_admission_under_competing_requests(tmp_path):
    ledger = RoundLedger(tmp_path / "rounds.sqlite3")
    def run(number):
        try:
            return reserve(ledger, intent(str(number)))["roundId"]
        except RoundConflict:
            return None
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(run, range(8)))
    assert len([result for result in results if result]) == 1


def test_cleaning_preserves_failed_outcome_and_reservation(tmp_path):
    ledger = RoundLedger(tmp_path / "rounds.sqlite3")
    first = reserve(ledger, intent())
    current = ledger.update(first["roundId"], 1, {"stage": "cleaning", "executionOutcome": "failed"})
    with pytest.raises(ValueError):
        ledger.update(first["roundId"], current["sequence"], {"executionOutcome": "passed"})
    with pytest.raises(RoundConflict):
        ledger.complete(first["roundId"], current["sequence"], {"podsAbsent": True})
    with pytest.raises(RoundConflict):
        reserve(ledger, intent("two"))
    proof = dict.fromkeys(("trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent"), True)
    done = ledger.complete(first["roundId"], current["sequence"], proof)
    assert done["stage"] == "completed" and done["executionOutcome"] == "failed"
    next_round = reserve(ledger, intent("two"))
    assert next_round["roundId"] != done["roundId"]
    assert next_round["sequence"] > done["sequence"]


def test_stale_update_and_false_completion_are_rejected(tmp_path):
    ledger = RoundLedger(tmp_path / "rounds.sqlite3")
    first = reserve(ledger, intent())
    ledger.update(first["roundId"], 1, {"stage": "allocating"})
    with pytest.raises(RoundConflict):
        ledger.update(first["roundId"], 1, {"stage": "registering"})
    with pytest.raises(ValueError):
        ledger.update(first["roundId"], 2, {"stage": "completed"})


@pytest.mark.parametrize("outcome", ["passed", "failed"])
def test_verified_completion_removes_only_resolved_resource_wait(tmp_path, outcome):
    path = tmp_path / "rounds.sqlite3"
    ledger = RoundLedger(path)
    first = reserve(ledger, intent())
    retained = ["Execution observation failed", "Cleanup probe: release.observation_failed",
                "Cleanup blocked: earlier deadline exceeded",
                "Cleanup probe: release.known_resources_remain; proofAgeSeconds=2"]
    current = ledger.update(first["roundId"], first["sequence"], {
        "stage": "cleaning", "executionOutcome": outcome,
        "errors": ["Cleanup probe: release.known_resources_remain", *retained]})
    proof = dict.fromkeys(("trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent"), True)
    proof.update(scope="known-round-and-managed-runtime", globalSmfInventoryComplete=False)
    done = ledger.complete(first["roundId"], current["sequence"], proof)
    assert done["errors"] == retained
    assert done["executionOutcome"] == outcome
    assert done["stage"] == "completed" and done["cleanupStatus"] == "verified"
    assert done["releaseProof"] == proof
    assert RoundLedger(path).current() == done


def test_incomplete_release_proof_does_not_clear_resource_wait(tmp_path):
    ledger = RoundLedger(tmp_path / "rounds.sqlite3")
    first = reserve(ledger, intent())
    current = ledger.update(first["roundId"], first["sequence"], {
        "stage": "cleaning", "executionOutcome": "passed",
        "errors": ["Cleanup probe: release.known_resources_remain"]})
    proof = dict.fromkeys(("trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent"), True)
    proof["podsAbsent"] = False
    with pytest.raises(RoundConflict):
        ledger.complete(first["roundId"], current["sequence"], proof)
    assert ledger.current() == current


def test_unverified_capabilities_and_baseline_block_admission(tmp_path):
    ledger = RoundLedger(tmp_path / "rounds.sqlite3")
    with pytest.raises(RoundConflict):
        ledger.reserve(intent(), baseline_verified=False, capabilities=CAPABILITIES)
    for strategy in ("static", "ai"):
        body = intent()
        body["strategy"] = strategy
        with pytest.raises(RoundConflict):
            reserve(ledger, body)
    assert ledger.current()["roundId"] is None
    assert ledger.current()["observedAt"] is None
    assert ledger.current()["counts"]["registered"] is None
