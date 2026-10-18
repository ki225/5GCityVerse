"""Daily observation and LLM failure contracts at the HTTP boundary."""
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from backend.onprem.integrations.openai.openai_client import OpenAIClient, OpenAIError


def observation():
    return {"schemaVersion": "cityverse.daily-native-observation/v1", "available": True,
            "observedAt": datetime.now(timezone.utc).isoformat(), "generation": 8,
            "source": "test-observer", "evidenceTrust": "lower-trust-native",
            "criticalOperationEligible": False, "strongBinding": False,
            "ues": [{"supi": "imsi-test-private"}],
            "slices": {name: {"registered": 1 if name == "embb" else 0, "pduEstablished": 0,
                              "n6Verified": False, "available": True}
                       for name in ("embb", "urllc", "mmtc", "v2x")}}


@pytest.mark.parametrize("case,status,code", [
    ("success", 200, None), ("model_failure", 502, "AI_GENERATION_FAILED"),
    ("unsupported_claim", 502, "AI_GENERATION_FAILED"),
    ("changed_generation", 503, "DAILY_NATIVE_OBSERVATION_UNAVAILABLE"),
    ("stale", 503, "DAILY_NATIVE_OBSERVATION_UNAVAILABLE"),
])
def test_trend_requires_fresh_stable_evidence_and_grounded_model(api, monkeypatch, case, status, code):
    calls = []

    def read():
        value = observation()
        if case == "stale": value["observedAt"] = "2000-01-01T00:00:00Z"
        if case == "changed_generation" and calls: value["generation"] = 9
        return value

    def generate(prompt, _instruction):
        calls.append(prompt)
        if case == "model_failure": raise OpenAIError("HTTP 401 test credential rejected")
        if case == "unsupported_claim": return "Traffic is active."
        return "One UE is registered. No UE traffic was observed."

    api.city.daily_observer = SimpleNamespace(read=read)
    model = SimpleNamespace(model="test-model", max_output_tokens=4096, reasoning_effort="low", generate_text=generate)
    monkeypatch.setattr(OpenAIClient, "from_env", classmethod(lambda cls: model))
    response = api.client.post("/api/onprem/daily-trend")
    assert response.status_code == status
    if code:
        assert response.json()["error"] == code
    else:
        assert response.json()["ai"]["status"] == "success"
        assert response.json()["generation"] == 8
        assert response.json()["criticalOperationEligible"] is False
    if calls:
        assert "imsi-test-private" not in calls[0]
    result = api.client.get("/api/onprem/daily-observation").json()
    assert result["ues"] == []
    assert "imsi-test-private" not in str(result)
