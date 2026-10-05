from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.onprem.policy.group_ai_oracle import EVENT_TYPES, FrozenGroupOracle, GroupOracleUnavailable, validate_oracle_decision


COUNTS = {"concert": 100, "typhoon": 100, "accident": 100, "medical": 100, "iot_surge": 100}
NOW = datetime(2026, 10, 3, 0, 1, 0, tzinfo=timezone.utc).timestamp()


def artifact():
    objectives = {event: {"metric": "receivedDownlinkMbps", "direction": "increase",
                          "actionThreshold": 5.0, "noOpThreshold": 5.0} for event in EVENT_TYPES}
    def mix(name, salt):
        return {"mixId": name, "eventCounts": COUNTS,
                "partition": {"algorithm": "sha256-mod-v1", "salt": salt,
                              "treatmentNumerator": 1, "denominator": 2},
                "objectives": objectives,
                "candidates": [{"id": f"{name}:{event}:boost", "event": event, "profileId": "mbr-boost-v1"}
                               for event in EVENT_TYPES],
                "effectThresholds": {"minimumImprovementPercent": 10.0,
                                     "holdoutTolerancePercent": 5.0,
                                     "sameSliceTolerancePercent": 5.0}}
    return {"schemaVersion": "cityverse.group-ai-commissioning/v1", "artifactId": "commissioning-a",
            "createdAt": "2026-10-03T00:00:00Z", "maxEvidenceAgeSeconds": 60,
            "rounds": [mix("mix-a", "salt-a"), mix("mix-b", "salt-b")]}


def write_oracle(tmp_path):
    raw = json.dumps(artifact(), sort_keys=True, separators=(",", ":")).encode()
    path = tmp_path / "oracle.json"
    path.write_bytes(raw)
    return FrozenGroupOracle.from_file(path.resolve(), hashlib.sha256(raw).hexdigest())


def snapshot(oracle):
    groups, index = [], 1
    for event in EVENT_TYPES:
        supis = [f"imsi-{value:015d}" for value in range(index, index + COUNTS[event])]
        index += COUNTS[event]
        groups.append({"eventId": event, "supis": supis})
    return {"roundId": "round-a", "generation": 7, "sequence": 12, "policyRevision": 3,
            "frozenOracle": {"sha256": oracle.sha256, "mixId": "mix-a"}, "eventGroups": groups}


def baseline(snap, *, rate=6.0, observed_at="2026-10-03T00:00:50Z"):
    rows = []
    for group in snap["eventGroups"]:
        for supi in group["supis"]:
            rows.append({"roundId": snap["roundId"], "generation": snap["generation"],
                         "sequence": snap["sequence"], "policyRevision": snap["policyRevision"],
                         "eventId": group["eventId"], "supi": supi, "source": "receiver",
                         "observedAt": observed_at, "upf": "upf-" + group["eventId"],
                         "upfEpoch": "epoch-1", "receivedUplinkMbps": rate,
                         "receivedDownlinkMbps": rate, "rttMs": 10.0, "lossPercent": 0.0})
    return rows


def test_loads_only_raw_hash_pinned_two_mix_500_ue_artifact(tmp_path):
    oracle = write_oracle(tmp_path)
    snap = snapshot(oracle)
    assert sum(len(group["supis"]) for group in snap["eventGroups"]) == 500
    first = oracle.partition("mix-a", "concert", snap["eventGroups"][0]["supis"])
    assert first == oracle.partition("mix-a", "concert", snap["eventGroups"][0]["supis"])
    assert first["treatmentSupis"] and first["holdoutSupis"]
    with pytest.raises(GroupOracleUnavailable, match="hash mismatch"):
        FrozenGroupOracle.from_file((tmp_path / "oracle.json").resolve(), "0" * 64)


def test_complete_500_ue_baseline_can_select_group_candidate_without_fixed_50_limit(tmp_path):
    oracle = write_oracle(tmp_path)
    snap = snapshot(oracle)
    rows = baseline(snap)
    for row in rows:
        if row["eventId"] == "medical":
            row["receivedDownlinkMbps"] = 2.0
    result = oracle.evaluate(snap, rows, now=NOW)
    assert result["acceptableCandidateIds"] == ["mix-a:medical:boost"]
    assert result["noOpAcceptable"] is False
    assert result["deficientEvents"] == ["medical"]


def test_no_op_is_accepted_only_when_every_frozen_objective_is_satisfied(tmp_path):
    oracle = write_oracle(tmp_path)
    snap = snapshot(oracle)
    result = oracle.evaluate(snap, baseline(snap), now=NOW)
    assert result["acceptableCandidateIds"] == []
    assert result["noOpAcceptable"] is True
    validate_oracle_decision({"snapshot": {}, "candidateId": None, "rationale": "No action."}, result)


def test_oracle_rejects_incorrect_candidate_and_incorrect_no_op(tmp_path):
    oracle = write_oracle(tmp_path)
    snap = snapshot(oracle)
    rows = baseline(snap)
    for row in rows:
        if row["eventId"] == "medical":
            row["receivedDownlinkMbps"] = 2.0
    result = oracle.evaluate(snap, rows, now=NOW)
    with pytest.raises(GroupOracleUnavailable, match="not accepted"):
        validate_oracle_decision({"snapshot": {}, "candidateId": "mix-a:concert:boost", "rationale": "Wrong."}, result)
    with pytest.raises(GroupOracleUnavailable, match="no-op"):
        validate_oracle_decision({"snapshot": {}, "candidateId": None, "rationale": "Wrong."}, result)


@pytest.mark.parametrize("fault", ["missing", "stale", "revision", "mixed_epoch", "wrong_artifact"])
def test_incomplete_stale_superseded_or_mixed_epoch_evidence_fails_closed(tmp_path, fault):
    oracle = write_oracle(tmp_path)
    snap = snapshot(oracle)
    rows = baseline(snap)
    if fault == "missing":
        rows.pop()
    elif fault == "stale":
        rows[0]["observedAt"] = "2026-10-02T23:58:00Z"
    elif fault == "revision":
        rows[0]["policyRevision"] += 1
    elif fault == "mixed_epoch":
        rows[0]["upfEpoch"] = "epoch-2"
    else:
        snap["frozenOracle"]["sha256"] = "f" * 64
    with pytest.raises(GroupOracleUnavailable):
        oracle.evaluate(snap, rows, now=NOW)


def test_artifact_rejects_ambiguous_thresholds_and_non_500_mix():
    value = artifact()
    value["rounds"][0]["objectives"]["concert"]["noOpThreshold"] = 6.0
    with pytest.raises(GroupOracleUnavailable, match="ambiguous"):
        FrozenGroupOracle.validate_artifact(value)
    value = artifact()
    value["rounds"][0]["eventCounts"]["concert"] = 99
    with pytest.raises(GroupOracleUnavailable, match="500"):
        FrozenGroupOracle.validate_artifact(value)