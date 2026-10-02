import json
from copy import deepcopy
from types import SimpleNamespace

import pytest

from backend.adapters.openai.openai_client import OpenAIError
from backend.onprem_ai_policy import InvalidPolicyDecision, OpenAIPolicyPlanner, validate_decision
from backend.onprem_ue import timestamp


def facts():
    binding = dict(supi="imsi-1", sessionId="urn:uuid:one", podUid="pod1", ueIp="10.101.0.1", tun="uesimtun0", upf="embb")
    snapshot = dict(roundId="round1", generation=1, sequence=4, policyRevision=0, observedAt=timestamp(100),
                    capabilities={"aiPolicy": True}, allocation={"total": 1}, perUe=[binding],
                    measurements=[dict(binding, roundId="round1", generation=1, policyRevision=0,
                                       observedAt=timestamp(100), source="receiver", receivedUplinkMbps=1.0)])
    candidates = [dict(id="cap1", operation="create_application_policy", supi="imsi-1", profileId="low", verified=True)]
    decision = {"snapshot": {key: snapshot[key] for key in ("roundId", "generation", "sequence", "policyRevision")},
                "candidateIds": ["cap1"], "rationale": "Measured demand justifies the verified cap."}
    return snapshot, candidates, decision


def client_for(decision, capture):
    def send(request):
        capture.append(json.loads(request.data))
        return json.dumps({"id": "response1", "status": "completed", "output": [
            {"type": "function_call", "name": "propose_verified_policy", "arguments": json.dumps(decision)}]}).encode()
    return SimpleNamespace(model="configured-model", max_output_tokens=2048, API_URL="https://api.openai.com/v1/responses",
                           _api_key="unit-test-secret", _send_with_retry=send)


def test_real_request_structure_and_allowlist_without_claiming_applied():
    snapshot, candidates, decision = facts()
    capture = []
    result = OpenAIPolicyPlanner(client_for(decision, capture), clock=lambda: 101).plan(snapshot, candidates)
    assert result["status"] == "proposed" and result["applied"] is False
    assert capture[0]["tools"][0]["strict"] is True
    assert capture[0]["parallel_tool_calls"] is False
    assert "unit-test-secret" not in json.dumps(capture)


@pytest.mark.parametrize("kind", ["superseded", "unknown", "duplicate", "command"])
def test_rejects_unsafe_model_actions(kind):
    snapshot, candidates, decision = facts()
    if kind == "superseded":
        decision["snapshot"]["policyRevision"] += 1
    elif kind == "unknown":
        decision["candidateIds"] = ["arbitrary-action"]
    elif kind == "duplicate":
        decision["candidateIds"] *= 2
    else:
        decision["command"] = "reset all NFs"
    with pytest.raises(InvalidPolicyDecision):
        validate_decision(decision, snapshot, candidates, now=101)


@pytest.mark.parametrize("kind", ["stale", "future", "wrong_uid", "wrong_revision", "unverified", "no_measurement", "nonfinite", "missing_rate"])
def test_rejects_missing_or_mismatched_evidence_before_model_call(kind):
    snapshot, candidates, decision = facts()
    if kind == "stale":
        snapshot["observedAt"] = timestamp(80)
    elif kind == "future":
        snapshot["observedAt"] = timestamp(103)
    elif kind == "wrong_uid":
        snapshot["measurements"][0]["podUid"] = "another-pod"
    elif kind == "wrong_revision":
        snapshot["measurements"][0]["policyRevision"] = 1
    elif kind == "unverified":
        candidates[0]["verified"] = False
    elif kind == "nonfinite":
        snapshot["measurements"][0]["receivedUplinkMbps"] = float("nan")
    elif kind == "missing_rate":
        snapshot["measurements"][0]["receivedUplinkMbps"] = None
    else:
        snapshot["measurements"] = []
    capture = []
    with pytest.raises(InvalidPolicyDecision):
        OpenAIPolicyPlanner(client_for(decision, capture), clock=lambda: 101).plan(snapshot, candidates)
    assert capture == []


def test_model_latency_does_not_extend_freshness():
    snapshot, candidates, decision = facts()
    times = iter([101, 101, 116])
    with pytest.raises(InvalidPolicyDecision):
        OpenAIPolicyPlanner(client_for(decision, []), clock=lambda: next(times)).plan(snapshot, candidates)


def test_noop_is_valid_but_missing_model_answer_is_not_fallback():
    snapshot, candidates, decision = facts()
    decision["candidateIds"] = []
    result = OpenAIPolicyPlanner(client_for(decision, []), clock=lambda: 101).plan(snapshot, candidates)
    assert result["decision"]["candidateIds"] == []
    client = client_for(decision, [])
    client._send_with_retry = lambda request: b'{"status":"incomplete","output":[]}'
    with pytest.raises(OpenAIError):
        OpenAIPolicyPlanner(client, clock=lambda: 101).plan(snapshot, candidates)


def test_receiver_can_expire_before_the_snapshot_during_generation():
    snapshot, candidates, decision = facts()
    snapshot["measurements"][0]["observedAt"] = timestamp(90)
    times = iter([101, 101, 106, 106])
    with pytest.raises(InvalidPolicyDecision, match="Receiver evidence expired"):
        OpenAIPolicyPlanner(client_for(decision, []), clock=lambda: next(times)).plan(snapshot, candidates)


@pytest.mark.parametrize('stage,reason', [('measuring_baseline', 'measurements_not_ready'),
                                        ('completed', 'evidence_invalid_or_incomplete')])
def test_model_performance_is_recomputed_with_historical_provenance(stage, reason):
    snapshot, candidates, decision = facts()
    snapshot.update(stage=stage, strategy='none', performance={
        'status': 'passed', 'promotionEligible': True, 'qosEffectClaimed': True,
        'provenance': {'currentNetworkStateClaimed': True}})
    capture = []
    result = OpenAIPolicyPlanner(client_for(decision, capture), clock=lambda: 101).plan(snapshot, candidates)
    model_input = json.loads(capture[0]['input'])
    verdict = model_input['performance']
    assert verdict['status'] == 'unavailable' and verdict['reason'] == reason
    assert verdict['promotionEligible'] is False and verdict['qosEffectClaimed'] is False
    assert verdict['provenance'] == {
        'roundId': snapshot['roundId'], 'generation': snapshot['generation'],
        'sequence': snapshot['sequence'], 'observedAt': snapshot['observedAt'],
        'source': 'raw-native-iperf3-reports', 'historical': True,
        'currentNetworkStateClaimed': False}
    assert model_input['snapshot'] == decision['snapshot']
    assert result['applied'] is False and result['decision']['candidateIds'] == ['cap1']
    # Input mutation would turn a trusted adapter into an authority escalation.
    assert snapshot['performance']['promotionEligible'] is True


def test_decision_binds_immutable_lease_cohort_even_when_revisions_match():
    snapshot, candidates, _ = facts()
    row = snapshot["perUe"][0]
    row.update(slice="embb", generation=1, smContextRef="ctx-1", pfcpSeid="11", dnn="internet",
               sst=1, sd="000001", upfEpoch="epoch-1")
    identity = {"supi": row["supi"], "slice": row["slice"], "generation": 1, "podUid": row["podUid"],
                "ip": row["ueIp"], "sessionId": row["sessionId"], "interface": row["tun"], "upf": row["upf"],
                **{key: row[key] for key in ("smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch")}}
    snapshot["fleetLease"] = {"generation": 1, "fleetDigest": "a" * 64,
                              "counts": {"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0},
                              "supis": [row["supi"]], "identities": [identity]}
    from backend.onprem_ai_policy import snapshot_identity
    decision = {"snapshot": snapshot_identity(snapshot, 101), "candidateIds": ["cap1"], "rationale": "bounded"}
    validate_decision(decision, snapshot, candidates, now=101)
    swapped = deepcopy(snapshot)
    swapped["fleetLease"]["fleetDigest"] = "b" * 64
    with pytest.raises(InvalidPolicyDecision):
        validate_decision(decision, swapped, candidates, now=101)
