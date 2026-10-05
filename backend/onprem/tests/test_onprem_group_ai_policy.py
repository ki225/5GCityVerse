from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.onprem.policy.ai_policy import InvalidPolicyDecision, OpenAIGroupPolicyPlanner, group_snapshot_identity


def iso(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat().replace("+00:00", "Z")


def snapshot():
    groups, index = [], 1
    for event in ("concert", "typhoon", "accident", "medical", "iot_surge"):
        supis = [f"imsi-{value:015d}" for value in range(index, index + 100)]
        groups.append({"eventId": event, "supis": supis})
        index += 100
    return {"roundId": "round-a", "generation": 4, "sequence": 9, "policyRevision": 2,
            "allocation": {"total": 500}, "baselineComplete": True,
            "capabilities": {"aiPolicy": True}, "frozenOracle": {"sha256": "a" * 64, "mixId": "mix-a"},
            "baselineDigest": "b" * 64, "evidenceEpochDigest": "c" * 64,
            "observedAt": iso(90), "maxEvidenceAgeSeconds": 60, "collectionDurationSeconds": 20,
            "eventGroups": groups,
            "groupBaseline": [{"eventId": row["eventId"], "ueCount": 100,
                               "receivedUplinkMbps": 4.0, "receivedDownlinkMbps": 4.0,
                               "rttMs": 10.0, "lossPercent": 0.0} for row in groups]}


def candidates(value):
    result = []
    for group in value["eventGroups"]:
        result.append({"id": group["eventId"] + ":boost", "operation": "apply_group_qer",
                       "eventId": group["eventId"], "profileId": "mbr-boost-v1", "verified": True,
                       "treatmentSupis": group["supis"][:50], "holdoutSupis": group["supis"][50:]})
    return result


def client_for(decision, capture, *, model="gpt-5.5"):
    def send(request):
        capture.append(json.loads(request.data))
        return json.dumps({"id": "resp-group-1", "status": "completed", "output": [
            {"type": "function_call", "name": "propose_group_policy", "arguments": json.dumps(decision)}
        ]}).encode()
    return SimpleNamespace(model=model, max_output_tokens=2048, API_URL="https://example.invalid",
                           _api_key="secret", _send_with_retry=send)


def decision(value, candidate_id):
    return {"snapshot": group_snapshot_identity(value, 100), "candidateId": candidate_id,
            "rationale": "Commissioned aggregate evidence supports this bounded choice."}


def test_group_planner_sends_only_bounded_aggregates_and_accepts_known_candidate():
    value, capture = snapshot(), []
    result = OpenAIGroupPolicyPlanner(client_for(decision(value, "medical:boost"), capture), clock=lambda: 100).plan(
        value, candidates(value))
    assert result["decision"]["candidateId"] == "medical:boost"
    payload = json.loads(capture[0]["input"])
    assert len(payload["baseline"]) == 5
    assert all("treatmentSupis" not in row for row in payload["candidates"])
    assert "imsi-" not in capture[0]["input"]
    snapshot_schema = capture[0]["tools"][0]["parameters"]["properties"]["snapshot"]
    assert snapshot_schema["additionalProperties"] is False
    assert set(snapshot_schema["required"]) == set(result["decision"]["snapshot"])
    assert snapshot_schema["properties"]["generation"] == {"type": "integer", "enum": [4]}
    frozen = snapshot_schema["properties"]["frozenOracle"]
    assert frozen["type"] == "object" and frozen["additionalProperties"] is False
    assert set(frozen["required"]) == {"sha256", "mixId"}
    assert frozen["properties"]["sha256"] == {"type": "string", "enum": ["a" * 64]}
    assert all("type" in field for field in snapshot_schema["properties"].values())
    schema = capture[0]["tools"][0]["parameters"]
    assert schema["type"] == "object" and schema["additionalProperties"] is False
    assert set(schema["required"]) == set(schema["properties"])
    assert schema["properties"]["candidateId"] == {
        "anyOf": [{"type": "string", "enum": sorted(row["id"] for row in candidates(value))},
                  {"type": "null"}]}


def test_empty_group_candidates_fail_before_model_request():
    value, capture = snapshot(), []
    with pytest.raises(InvalidPolicyDecision, match="No verified group candidates"):
        OpenAIGroupPolicyPlanner(client_for(decision(value, None), capture), clock=lambda: 100).plan(value, [])
    assert capture == []


def test_group_planner_accepts_explicit_no_op():
    value = snapshot()
    result = OpenAIGroupPolicyPlanner(client_for(decision(value, None), []), clock=lambda: 100).plan(
        value, candidates(value))
    assert result["decision"]["candidateId"] is None


def test_unknown_candidate_and_wrong_model_fail_closed():
    value = snapshot()
    with pytest.raises(InvalidPolicyDecision, match="malformed"):
        OpenAIGroupPolicyPlanner(client_for(decision(value, "invented"), []), clock=lambda: 100).plan(
            value, candidates(value))
    with pytest.raises(InvalidPolicyDecision, match="gpt-5.5"):
        OpenAIGroupPolicyPlanner(client_for(decision(value, None), [], model="gpt-6-luna"), clock=lambda: 100).plan(
            value, candidates(value))


def test_group_evidence_expiring_during_model_call_is_rejected():
    value = snapshot()
    times = iter((100, 151))
    with pytest.raises(InvalidPolicyDecision, match="stale"):
        OpenAIGroupPolicyPlanner(client_for(decision(value, None), []), clock=lambda: next(times)).plan(
            value, candidates(value))


@pytest.mark.parametrize("fault", ["count", "revision", "oracle", "candidate_membership"])
def test_missing_or_superseded_group_identity_fails_closed(fault):
    value = snapshot()
    allowed = candidates(value)
    if fault == "count":
        value["allocation"]["total"] = 499
    elif fault == "revision":
        value["policyRevision"] = -1
    elif fault == "oracle":
        value["frozenOracle"].pop("sha256")
    else:
        allowed[0]["treatmentSupis"].pop()
    with pytest.raises(InvalidPolicyDecision):
        OpenAIGroupPolicyPlanner(client_for({}, []), clock=lambda: 100).plan(value, allowed)