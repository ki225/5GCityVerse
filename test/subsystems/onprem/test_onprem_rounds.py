import concurrent.futures
from uuid import uuid4

import pytest

from backend.onprem.scenarios.contracts import EVENT_SLICES, RoundConflict, bind_scenarios, slice_counts, validate_round
from backend.onprem.storage.rounds import RoundLedger
from backend.onprem.runtime.ue import allocate


def intent(request_id="one", baseline=1, **events):
    return {"requestId": request_id, "baselineUes": baseline,
            "events": {event: events.get(event, 0) for event in EVENT_SLICES}, "strategy": "none"}


CAPABILITIES = {"start": True, "staticPolicy": False, "aiPolicy": False}


def reserve(ledger, body):
    return ledger.reserve(body, baseline_verified=True, capabilities=CAPABILITIES)


@pytest.mark.parametrize("invalid", [-1, 1.5, True, "1", float("nan"), float("inf"), 501])
def test_round_rejects_invalid_integer_counts(invalid):
    with pytest.raises(ValueError):
        validate_round(intent(baseline=invalid))


def test_shared_budget_and_disjoint_same_slice_groups():
    body = intent(baseline=100, concert=100, typhoon=100, medical=100, accident=50, iot_surge=50)
    validate_round(body)
    rows = bind_scenarios(body, allocate(slice_counts(body)))
    assert len(rows) == len({row["supi"] for row in rows}) == 500
    assert len([row for row in rows if row["scenario"] == "medical"]) == 100
    assert len([row for row in rows if row["scenario"] == "typhoon"]) == 100
    body["baselineUes"] += 1
    with pytest.raises(ValueError):
        validate_round(body)


@pytest.mark.parametrize('count', [100, 500])
def test_shard_publication_requires_every_durable_action_and_exact_flow_union(tmp_path, count):
    ledger = RoundLedger(tmp_path / 'rounds.sqlite3')
    current = reserve(ledger, intent(baseline=count))
    owners = [{'supi': f'imsi-{208930100000001+i}'} for i in range(count)]
    windows, jobs = [], []
    for index, start in enumerate(range(0, count, 50)):
        shard_jobs = [{'key': f'u{i:02d}-{direction}', 'supi': owners[start+i]['supi'],
                       'direction': direction} for i in range(50) for direction in ('ul', 'dl')]
        jobs.extend(shard_jobs)
        windows.append({'id': str(uuid4()), 'kind': 'traffic_window', 'mode': 'batch',
                        'stage': 'measuring_baseline', 'token': f'{index+1:032x}',
                        'jobs': shard_jobs, 'shardIndex': index, 'shardCount': count // 50,
                        'cleanupVerified': False})
    current = ledger.update(current['roundId'], current['sequence'],
                            {'generation': 1, 'stage': 'measuring_baseline',
                             'perUe': owners, 'actions': windows})
    diagnostics = {'observerNow': 111, **{name + suffix: None for name in
        ('startedAt', 'finishedAt', 'receiverStartedAt', 'receiverFinishedAt')
        for suffix in ('Min', 'Max')}}
    for window in windows:
        ledger.batch_checkpoint(current['roundId'], 1, window['token'], window['jobs'],
                                'native_preflight', diagnostics, raw={})
    ids = [w['id'] for w in windows]
    aggregate = {'effectiveStartedAt': 100, 'effectiveFinishedAt': 110,
                 'flowCount': 2*count, 'source': 'native-iperf3-receiver'}
    receipts = [{'actionId': w['id'], 'token': w['token'], 'shardIndex': i,
                 'cleanupVerified': True} for i, w in enumerate(windows)]
    reports = [{'direction': j['direction'], 'binding': {'supi': j['supi']},
                'effectiveStartedAt': 100, 'effectiveFinishedAt': 110,
                'source': 'native-iperf3-receiver'} for j in jobs]
    arguments = dict(stage='measuring_baseline', jobs=jobs, reports=reports,
                     shard_receipts=receipts,
                     aggregate=aggregate, measurements=[], observed_at='2026-10-03T00:00:00Z',
                     finished_at='2026-10-03T00:00:01Z')
    with pytest.raises(RoundConflict):
        ledger.finish_batch_shards(current['roundId'], 1, ids[:-1], **arguments)
    with pytest.raises(RoundConflict):
        ledger.finish_batch_shards(current['roundId'], 1, ids,
                                   **{**arguments, 'aggregate': {**aggregate, 'effectiveFinishedAt': 107}})
    cursor = ledger.finish_batch_shards(current['roundId'], 1, ids, **arguments)
    assert cursor['controlOnly'] is True
    result = ledger.current()
    assert result['actions'][-1]['kind'] == 'traffic_aggregate'
    assert result['actions'][-1]['shardActionIds'] == ids
    assert all(a['accepted'] is True for a in result['actions'][:-1])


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
