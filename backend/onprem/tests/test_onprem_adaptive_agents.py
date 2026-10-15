"""Contract tests for the bounded 100-UE policy-agent loop."""
import json

import pytest

from backend.onprem.agents import (
    AdaptiveAgentLoop, AgentLoopBlocked, ExecutorAgent, PlannerAgent,
    ScenarioContract, ValidatedMemory, ValidatorAgent,
)


EVENTS = ("concert", "typhoon", "accident", "medical", "iot_surge")
SLICES = {"concert": "embb", "typhoon": "urllc", "accident": "v2x",
          "medical": "urllc", "iot_surge": "mmtc"}


def contract(total_per_event=20):
    return ScenarioContract("scenario-100", {event: total_per_event for event in EVENTS},
                            "receivedUplinkMbps", "increase", 10, 5,
                            {"qer-a": {"ul": 2000, "dl": 2000}})


def snapshot(*, sequence=1, treated_mbps=10, active=True, qer_changed=False):
    rows = []
    for event_index, event in enumerate(EVENTS):
        for index in range(20):
            supi = f"imsi-208930100{event_index:02d}{index:03d}"
            value = treated_mbps if event == "concert" and index < 10 else 10
            rows.append({"supi": supi, "eventId": event, "slice": SLICES[event],
                         "requestedSlice": SLICES[event], "receivedUplinkMbps": value,
                         "offeredUplinkMbps": 20, "offeredDownlinkMbps": 20})
    return {"roundId": "round-100", "generation": 12, "sequence": sequence,
            "observedAt": 1000.0, "scenarioActive": active, "qerChanged": qer_changed,
            "network": {"upfCpuPercent": 40}, "perUe": rows}


def candidate():
    names = [row["supi"] for row in snapshot()["perUe"] if row["eventId"] == "concert"]
    return {"id": "profile-a", "eventId": "concert", "profileId": "qer-a",
            "treatmentSupis": names[:10], "holdoutSupis": names[10:]}


def qer_reader(state):
    selected = set(candidate()["treatmentSupis"])
    sessions = []
    for row in state["perUe"]:
        changed = state["qerChanged"] and row["supi"] in selected
        sessions.append({"supi": row["supi"], "slice": row["slice"],
                         "sessionId": "session-" + row["supi"], "pfcpSeid": "seid-" + row["supi"],
                         "upf": "upf-" + row["slice"],
                         "qers": [{"id": 1, "pdrIds": [1],
                                   "mbrKbps": {"ul": 2000 if changed else 1000,
                                               "dl": 2000 if changed else 1000}}]})
    return {"source": "native-upf-qer", "observedAt": 1000.0, "sessions": sessions}


class Client:
    model = "gpt-5.5"
    API_URL = "https://example.invalid/v1/responses"
    _api_key = "test-key"
    max_output_tokens = 512

    def __init__(self, answer):
        self.answer = answer
        self.prompt = None

    def _send_with_retry(self, request):
        payload = json.loads(request.data)
        self.prompt = payload["input"]
        return json.dumps({"id": "response-1", "status": "completed",
                           "output": [{"type": "function_call", "name": "propose_adaptive_policy",
                                       "arguments": self.answer}]}).encode()


class SequencedClient(Client):
    def __init__(self, answers):
        self.answers = iter(answers)
        self.prompts = []

    def _send_with_retry(self, request):
        payload = json.loads(request.data)
        self.prompts.append(json.loads(payload["input"]))
        return json.dumps({"id": "response-" + str(len(self.prompts)), "status": "completed",
                           "output": [{"type": "function_call", "name": "propose_adaptive_policy",
                                       "arguments": next(self.answers)}]}).encode()


class Adapter:
    def __init__(self):
        self.calls = []

    def execute(self, _snapshot, *, event_id, treatment_supis, holdout_supis, profile_id,
                model_response_id=None, candidate_id=None):
        self.calls.append("apply")
        return {"state": "installed", "installed": True, "eventId": event_id,
                "profileId": profile_id, "treatmentSupis": sorted(treatment_supis),
                "holdoutSupis": sorted(holdout_supis)}

    def cleanup(self, round_id):
        self.calls.append(("restore", round_id))
        return {"cleanupVerified": True}


class UncertainAdapter(Adapter):
    def execute(self, *args, **kwargs):
        self.calls.append("apply-uncertain")
        raise AgentLoopBlocked("External write outcome unknown")


class Observer:
    def __init__(self, values):
        self.values = iter(values)

    def read(self):
        return next(self.values)


def test_100_ue_loop_validates_effect_restores_policy_and_keeps_supi_out_of_memory(tmp_path):
    c = contract()
    memory_path = tmp_path / "lessons.sqlite"
    memory = ValidatedMemory(memory_path)
    client = Client(json.dumps({"candidateId": "profile-a", "rationale": "Uplink is low"}))
    adapter = Adapter()
    initial = snapshot()
    initial["network"]["rawSubscriberIdentity"] = "imsi-208930100000000"
    loop = AdaptiveAgentLoop(c, Observer([initial, snapshot(sequence=2, treated_mbps=12, qer_changed=True),
                                          snapshot(sequence=3, active=False)]),
                             lambda _s: [candidate()], PlannerAgent(client), ExecutorAgent(adapter),
                             ValidatorAgent(c, qer_reader, clock=lambda: 1000), memory,
                             clock=lambda: 1000, sleep=lambda _: None, interval_seconds=0)
    assert loop.run() == [{"iteration": 0, "candidateId": "profile-a",
                           "outcome": "effect_verified", "improvementPercent": 20.0,
                           "responseId": "response-1"}]
    assert adapter.calls == ["apply", ("restore", "round-100")]
    assert memory.recent(c)[0]["outcome"] == "effect_verified"
    assert "imsi-" not in memory_path.read_bytes().decode("latin-1")
    assert "imsi-" not in client.prompt
    assert "rawSubscriberIdentity" not in client.prompt


def test_validator_rejects_incomplete_ue_cohort_and_uncommissioned_choice():
    c = contract()
    validator = ValidatorAgent(c, qer_reader, clock=lambda: 1000)
    missing = snapshot()
    missing["perUe"].pop()
    with pytest.raises(AgentLoopBlocked, match="incomplete"):
        validator.observe(missing)
    with pytest.raises(AgentLoopBlocked, match="Candidate"):
        validator.proposal({"candidateId": "other"}, [candidate()],
                           validator.observe(snapshot()))


def test_no_effect_restores_before_memory_records_outcome(tmp_path):
    c = contract()
    memory = ValidatedMemory(tmp_path / "lessons.sqlite")
    adapter = Adapter()
    loop = AdaptiveAgentLoop(c, Observer([snapshot(), snapshot(sequence=2, treated_mbps=10, qer_changed=True),
                                          snapshot(sequence=3, active=False)]),
                             lambda _s: [candidate()],
                             PlannerAgent(Client('{"candidateId":"profile-a","rationale":"try"}')),
                             ExecutorAgent(adapter), ValidatorAgent(c, qer_reader, clock=lambda: 1000), memory,
                             clock=lambda: 1000, sleep=lambda _: None, interval_seconds=0)
    assert loop.run()[0]["outcome"] == "no_effect"
    assert adapter.calls == ["apply", ("restore", "round-100")]
    assert memory.recent(c)[0]["outcome"] == "no_effect"


def test_non_100_contract_is_data_driven():
    assert contract(10).total_ues == 50
    assert contract(20).total_ues == 100
    with pytest.raises(ValueError, match="contract"):
        contract(101)
    immutable = contract()
    with pytest.raises(TypeError):
        immutable.event_counts["concert"] = 21
    with pytest.raises(TypeError):
        immutable.profiles["qer-a"]["ul"] = 3000


def test_validator_accepts_native_iso_timestamps():
    from datetime import datetime, timezone

    c = contract()
    observed = snapshot()
    observed["observedAt"] = datetime.fromtimestamp(1000, timezone.utc).isoformat()
    validator = ValidatorAgent(c, qer_reader, clock=lambda: 1000)
    assert len(validator.observe(observed)) == 100
    assert len(validator.qer_inventory(observed)) == 100


def test_uncertain_external_write_forces_restoration_and_does_not_create_lesson(tmp_path):
    c = contract()
    memory = ValidatedMemory(tmp_path / "lessons.sqlite")
    adapter = UncertainAdapter()
    loop = AdaptiveAgentLoop(c, Observer([snapshot()]), lambda _s: [candidate()],
                             PlannerAgent(Client('{"candidateId":"profile-a","rationale":"try"}')),
                             ExecutorAgent(adapter), ValidatorAgent(c, qer_reader, clock=lambda: 1000), memory,
                             clock=lambda: 1000, sleep=lambda _: None, interval_seconds=0)
    with pytest.raises(AgentLoopBlocked, match="outcome unknown"):
        loop.run()
    assert adapter.calls == ["apply-uncertain", ("restore", "round-100")]
    assert memory.recent(c) == []


def test_effect_rejects_identity_or_generation_drift():
    c = contract()
    validator = ValidatorAgent(c, qer_reader, clock=lambda: 1000)
    after = snapshot(sequence=2, treated_mbps=12)
    after["perUe"][0]["requestedSlice"] = "urllc"
    with pytest.raises(AgentLoopBlocked, match="cohort"):
        validator.effect(snapshot(), after, candidate())


def test_next_cycle_receives_validated_memory_and_previous_decision(tmp_path):
    c = contract()
    memory = ValidatedMemory(tmp_path / "lessons.sqlite")
    client = SequencedClient(['{"candidateId":null,"rationale":"observe again"}',
                              '{"candidateId":"profile-a","rationale":"now act"}'])
    adapter = Adapter()
    loop = AdaptiveAgentLoop(c, Observer([snapshot(), snapshot(sequence=2),
                                          snapshot(sequence=3, treated_mbps=12, qer_changed=True),
                                          snapshot(sequence=4, active=False)]),
                             lambda _s: [candidate()], PlannerAgent(client), ExecutorAgent(adapter),
                             ValidatorAgent(c, qer_reader, clock=lambda: 1000), memory,
                             clock=lambda: 1000, sleep=lambda _: None, interval_seconds=0)
    assert [row["outcome"] for row in loop.run()] == ["no_op", "effect_verified"]
    assert client.prompts[1]["memory"][0]["outcome"] == "no_op"
    assert client.prompts[1]["lastDecision"]["candidateId"] is None


def test_validator_rejects_executor_claim_without_independent_qer_change():
    c = contract()
    validator = ValidatorAgent(c, qer_reader, clock=lambda: 1000)
    before = validator.qer_inventory(snapshot())
    unchanged = validator.qer_inventory(snapshot(sequence=2))
    receipt = Adapter().execute(snapshot(), event_id="concert",
                                treatment_supis=candidate()["treatmentSupis"],
                                holdout_supis=candidate()["holdoutSupis"], profile_id="qer-a")
    with pytest.raises(AgentLoopBlocked, match="readback"):
        validator.installation(receipt, candidate(), before, unchanged)


def test_repeated_candidate_keeps_active_policy_and_restores_once_at_scenario_end(tmp_path):
    c = contract()
    memory = ValidatedMemory(tmp_path / "lessons.sqlite")
    client = SequencedClient(['{"candidateId":"profile-a","rationale":"act"}',
                              '{"candidateId":"profile-a","rationale":"keep"}'])
    adapter = Adapter()
    loop = AdaptiveAgentLoop(c, Observer([snapshot(),
                                          snapshot(sequence=2, treated_mbps=12, qer_changed=True),
                                          snapshot(sequence=3, treated_mbps=12, qer_changed=True),
                                          snapshot(sequence=4, active=False)]),
                             lambda _s: [candidate()], PlannerAgent(client), ExecutorAgent(adapter),
                             ValidatorAgent(c, qer_reader, clock=lambda: 1000), memory,
                             clock=lambda: 1000, sleep=lambda _: None, interval_seconds=0)
    assert [item["outcome"] for item in loop.run()] == ["effect_verified", "no_op"]
    assert client.prompts[1]["activeCandidateId"] == "profile-a"
    assert adapter.calls == ["apply", ("restore", "round-100")]


def test_validator_does_not_credit_network_wide_improvement_to_policy():
    c = contract()
    validator = ValidatorAgent(c, qer_reader, clock=lambda: 1000)
    after = snapshot(sequence=2, treated_mbps=12)
    holdout = set(candidate()["holdoutSupis"])
    for row in after["perUe"]:
        if row["supi"] in holdout:
            row["receivedUplinkMbps"] = 12
    assert validator.effect(snapshot(), after, candidate()) == ("no_effect", 0.0)


def test_validator_rejects_changed_offered_traffic_as_policy_effect():
    c = contract()
    validator = ValidatorAgent(c, qer_reader, clock=lambda: 1000)
    after = snapshot(sequence=2, treated_mbps=12)
    after["perUe"][0]["offeredUplinkMbps"] = 25
    with pytest.raises(AgentLoopBlocked, match="cohort"):
        validator.effect(snapshot(), after, candidate())
