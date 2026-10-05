from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import pytest

from starlette.applications import Starlette
from starlette.testclient import TestClient

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.onprem.api import server as onprem_server


def observation(*, now: float, available: bool = True, ue_count: int = 0) -> dict:
    return {
        "schemaVersion": "cityverse.daily-native-observation/v1",
        "available": available,
        "reason": None if available else "native evidence unavailable",
        "observedAt": datetime.fromtimestamp(now, timezone.utc).isoformat().replace("+00:00", "Z"),
        "generation": 1 if ue_count else 0,
        "source": ["amf-context", "smf-pdu", "upf-n6", "gnb-imsi-sctp"],
        "evidenceTrust": "lower-trust-native",
        "criticalOperationEligible": False,
        "strongBinding": False,
        "independentNgapProvenance": False,
        "mutationsPerformed": False,
        "podIncarnations": {"amf": "uid-amf"},
        "ues": [{"supi": f"imsi-{index:015d}"} for index in range(ue_count)],
        "slices": {name: {"registered": ue_count if name == "embb" else 0,
                          "pduEstablished": ue_count if name == "embb" else 0,
                          "trafficVerified": 0, "n6Verified": 0, "available": True}
                   for name in ("embb", "urllc", "mmtc", "v2x")},
    }


class Observer:
    def __init__(self, value):
        self.value = value
        self.calls = 0

    def read(self):
        self.calls += 1
        return self.value


class CapturingOpenAI:
    model = ALLOWED_MODEL = "gpt-5.5"
    max_output_tokens = 4096
    prompts: list[str] = []

    @classmethod
    def from_env(cls):
        return cls()

    def generate_text(self, prompt, _instructions):
        self.prompts.append(prompt)
        return "Stable aggregate trend; continue monitoring."


def test_zero_ue_daily_snapshot_is_available_and_cached(tmp_path):
    native = Observer(observation(now=100, ue_count=0))
    service = onprem_server.OnPremService(
        onprem_server.LocalState(tmp_path / "state.json"), daily_observer=native,
        daily_observation_ttl=5, clock=lambda: 100, monotonic=lambda: 10,
    )
    first, second = asyncio.run(service.daily_native_observation()), asyncio.run(service.daily_native_observation())
    assert native.calls == 1
    assert first == second
    assert first["available"] is True
    assert first["ues"] == []
    assert first["snapshotId"].startswith("daily-native-")


def test_daily_trend_uses_same_completed_snapshot_and_bounded_summary(tmp_path, monkeypatch):
    native = Observer(observation(now=100, ue_count=500))
    service = onprem_server.OnPremService(
        onprem_server.LocalState(tmp_path / "state.json"), daily_observer=native,
        clock=lambda: 100, monotonic=lambda: 10,
    )
    CapturingOpenAI.prompts = []
    monkeypatch.setattr(onprem_server, "OpenAIClient", CapturingOpenAI)
    result = asyncio.run(service.daily_trend())
    prompt = CapturingOpenAI.prompts[0]
    facts = json.loads(prompt.split("Facts:\n", 1)[1])
    assert native.calls == 2
    assert result["snapshotId"] == facts["snapshotId"]
    assert result["observedAt"] == facts["observedAt"]
    assert result["source"] == facts["source"] == native.value["source"]
    assert result["ai"]["generatedAt"] == "1970-01-01T00:01:40Z"
    assert facts["ueCount"] == 500
    assert "imsi-000000" not in prompt
    assert result["criticalOperationEligible"] is False
    assert result["strongBinding"] is False


def test_daily_trend_rejects_zero_ue_traffic_claim_and_accepts_measured_counts(tmp_path, monkeypatch):
    prompts = []

    class ContrastingOpenAI:
        model = ALLOWED_MODEL = "gpt-5.5"
        max_output_tokens = 4096

        @classmethod
        def from_env(cls):
            return cls()

        def generate_text(self, prompt, _instructions):
            facts = json.loads(prompt.split("Facts:\n", 1)[1])
            prompts.append(facts)
            if facts["ueCount"] == 0:
                return "N6 traffic observed on all slices."
            return "One UE and one UPF session observed. No UE traffic observed."

    monkeypatch.setattr(onprem_server, "OpenAIClient", ContrastingOpenAI)
    zero = onprem_server.OnPremService(
        onprem_server.LocalState(tmp_path / "zero.json"),
        daily_observer=Observer(observation(now=100, ue_count=0)),
        clock=lambda: 100, monotonic=lambda: 10,
    )
    with pytest.raises(onprem_server.OpenAIError, match="unsupported active-traffic claim"):
        asyncio.run(zero.daily_trend())
    assert zero.ai_runtime_status()["status"] == "available"

    one = onprem_server.OnPremService(
        onprem_server.LocalState(tmp_path / "one.json"),
        daily_observer=Observer(observation(now=100, ue_count=1)),
        clock=lambda: 100, monotonic=lambda: 10,
    )
    result = asyncio.run(one.daily_trend())
    assert result["trend"] == "One UE and one UPF session observed. No UE traffic observed."
    assert [facts["ueCount"] for facts in prompts] == [0, 1]
    assert [facts["slices"]["embb"]["upfSessionCount"] for facts in prompts] == [0, 1]


def test_rejected_trend_private_audit_is_opt_in_and_redacts_identity(tmp_path, monkeypatch):
    monkeypatch.setattr(onprem_server, "PROJECT_ROOT", tmp_path)
    summary = {"snapshotId": "daily-native-test", "ueCount": 1,
               "slices": {"embb": {"ueCount": 1, "upfSessionCount": 1, "n6Observed": True,
                                   "reason": "do not retain this field"}}}
    generated = "Traffic observed for imsi-208930000000001 at 10.0.0.1."
    onprem_server.OnPremService._audit_rejected_daily_trend(summary, generated)
    audit_dir = tmp_path / ".cache" / "private-ai-trend-audit"
    assert not audit_dir.exists()

    monkeypatch.setenv("CITYVERSE_PRIVATE_TREND_AUDIT", "1")
    onprem_server.OnPremService._audit_rejected_daily_trend(summary, generated)
    records = list(audit_dir.glob("rejected-*.json"))
    assert len(records) == 1
    saved = json.loads(records[0].read_text(encoding="utf-8"))
    assert saved["ueCount"] == 1
    assert saved["slices"]["embb"] == {"ueCount": 1, "upfSessionCount": 1, "n6Observed": True}
    assert "reason" not in saved["slices"]["embb"]
    assert "208930000000001" not in saved["generated"]
    assert "10.0.0.1" not in saved["generated"]


def test_daily_trend_grounding_accepts_denied_activity_but_rejects_separate_claim():
    validate = onprem_server.OnPremService.validate_daily_trend_grounding
    summary = {"ueCount": 1, "slices": {"embb": {"upfSessionCount": 1}}}
    # This was a real rejected model answer. A session is not a packet counter;
    # the answer explicitly disclaims measured activity.
    validate(summary, "Although eMBB shows one UE/session count, no measured UE packet or receiver counters "
                      "were supplied, so active UE traffic is not proven.")
    validate(summary, "No UE traffic was observed for URLLC, mMTC, or V2X.")
    with pytest.raises(onprem_server.OpenAIError, match="unsupported active-traffic claim"):
        validate(summary, "Active UE traffic is not proven, and eMBB traffic is flowing.")
    with pytest.raises(onprem_server.OpenAIError, match="unsupported active-traffic claim"):
        validate(summary, "No URLLC traffic was observed, eMBB traffic active.")


def test_unavailable_or_stale_observation_never_calls_ai(tmp_path, monkeypatch):
    class ForbiddenOpenAI:
        @classmethod
        def from_env(cls):
            raise AssertionError("model must not be called")

    monkeypatch.setattr(onprem_server, "OpenAIClient", ForbiddenOpenAI)
    for value in (observation(now=100, available=False), observation(now=80)):
        service = onprem_server.OnPremService(
            onprem_server.LocalState(tmp_path / "state.json"), daily_observer=Observer(value),
            clock=lambda: 100, monotonic=lambda: 10,
        )
        try:
            asyncio.run(service.daily_trend())
        except onprem_server.LocalKubernetesError:
            pass
        else:
            raise AssertionError("unavailable/stale observation must fail closed")


def test_daily_trend_expiring_during_model_generation_is_not_published(tmp_path, monkeypatch):
    native = Observer(observation(now=100, ue_count=4))
    times = iter((100, 116))
    service = onprem_server.OnPremService(
        onprem_server.LocalState(tmp_path / "state.json"), daily_observer=native,
        clock=lambda: next(times), monotonic=lambda: 10,
    )
    CapturingOpenAI.prompts = []
    monkeypatch.setattr(onprem_server, "OpenAIClient", CapturingOpenAI)
    try:
        asyncio.run(service.daily_trend())
    except onprem_server.LocalKubernetesError as exc:
        assert "stale" in str(exc)
    else:
        raise AssertionError("expired AI trend must not be published")
    assert len(CapturingOpenAI.prompts) == 1


def test_daily_trend_refreshes_after_slow_model_only_when_generation_and_facts_match(tmp_path, monkeypatch):
    class SequenceObserver:
        def __init__(self, values):
            self.values = iter(values)
            self.calls = 0

        def read(self):
            self.calls += 1
            return next(self.values)

    monkeypatch.setattr(onprem_server, "OpenAIClient", CapturingOpenAI)
    clock_values = iter((100, 116, 116))
    native = SequenceObserver([observation(now=100, ue_count=1), observation(now=116, ue_count=1)])
    service = onprem_server.OnPremService(
        onprem_server.LocalState(tmp_path / "same.json"), daily_observer=native,
        clock=lambda: next(clock_values), monotonic=lambda: 10,
    )
    CapturingOpenAI.prompts = []
    result = asyncio.run(service.daily_trend())
    input_facts = json.loads(CapturingOpenAI.prompts[0].split("Facts:\n", 1)[1])
    assert native.calls == 2
    assert result["ai"]["inputSnapshotId"] == input_facts["snapshotId"]
    assert result["snapshotId"] != input_facts["snapshotId"]
    assert result["generation"] == result["summary"]["generation"] == input_facts["generation"] == 1
    assert result["observedAt"] == observation(now=116, ue_count=1)["observedAt"]

    for changed in (dict(observation(now=116, ue_count=1), generation=2),
                    observation(now=116, ue_count=0)):
        native = SequenceObserver([observation(now=100, ue_count=1), changed])
        service = onprem_server.OnPremService(
            onprem_server.LocalState(tmp_path / f"changed-{native.calls}.json"),
            daily_observer=native, clock=lambda: 100 if native.calls == 1 else 116,
            monotonic=lambda: 10,
        )
        with pytest.raises(onprem_server.LocalKubernetesError, match="changed during AI generation"):
            asyncio.run(service.daily_trend())
        assert native.calls == 2


def test_get_projection_does_not_turn_completed_interval_into_http_500_when_ai_gate_is_stale(tmp_path, monkeypatch):
    native = Observer(observation(now=100, ue_count=0))
    wired = onprem_server.OnPremService(
        onprem_server.LocalState(tmp_path / "state.json"), daily_observer=native,
        clock=lambda: 116, monotonic=lambda: 10,
    )
    monkeypatch.setattr(onprem_server, "service", wired)
    route_app = Starlette(routes=onprem_server.routes)
    with TestClient(route_app, raise_server_exceptions=False) as client:
        response = client.get("/api/onprem/daily-observation")
        trend = client.post("/api/onprem/daily-trend")
    assert response.status_code == 200
    assert response.json()["available"] is True
    assert response.json()["observedAt"]==datetime.fromtimestamp(100,timezone.utc).isoformat().replace("+00:00","Z")
    assert trend.status_code == 503 and trend.json()["error"]=="DAILY_NATIVE_OBSERVATION_UNAVAILABLE"
    with pytest.raises(onprem_server.LocalKubernetesError, match="stale or future-dated"):
        wired.daily_ai_summary(asyncio.run(wired.daily_native_observation()))


def test_production_routes_expose_observation_and_trend(tmp_path, monkeypatch):
    native = Observer(observation(now=100, ue_count=0))
    wired = onprem_server.OnPremService(
        onprem_server.LocalState(tmp_path / "state.json"), daily_observer=native,
        clock=lambda: 100, monotonic=lambda: 10,
    )
    CapturingOpenAI.prompts = []
    monkeypatch.setattr(onprem_server, "service", wired)
    monkeypatch.setattr(onprem_server, "OpenAIClient", CapturingOpenAI)
    route_app = Starlette(routes=onprem_server.routes)
    with TestClient(route_app) as client:
        observed = client.get("/api/onprem/daily-observation")
        trend = client.post("/api/onprem/daily-trend")
    assert observed.status_code == 200
    assert observed.json()["ues"] == []
    assert observed.json()["detailsRedacted"] is True
    assert observed.json()["source"] == native.value["source"]
    assert observed.json()["observedAt"] == native.value["observedAt"]
    assert trend.status_code == 200
    assert wired.ai_runtime_status()["status"] == "available"
    assert wired.ai_runtime_status()["verified"] is True
    assert trend.json()["snapshotId"] == CapturingOpenAI.prompts[0].split('"snapshotId": "', 1)[1].split('"', 1)[0]
    assert "n6Observed field indicates that the N6 observation path is present" in CapturingOpenAI.prompts[0]
    assert "Only claim UE traffic when measured UE packet or receiver counters are supplied" in CapturingOpenAI.prompts[0]


def test_daily_trend_route_fails_closed_on_openai_401(tmp_path, monkeypatch):
    native = Observer(observation(now=100, ue_count=0))
    wired = onprem_server.OnPremService(
        onprem_server.LocalState(tmp_path / "state.json"), daily_observer=native,
        clock=lambda: 100, monotonic=lambda: 10,
    )

    class RejectedOpenAI:
        model = ALLOWED_MODEL = "gpt-5.5"
        max_output_tokens = 4096

        @classmethod
        def from_env(cls):
            return cls()

        def generate_text(self, _prompt, _instructions):
            raise onprem_server.OpenAIError("OpenAI API returned HTTP 401")

    monkeypatch.setattr(onprem_server, "service", wired)
    monkeypatch.setattr(onprem_server, "OpenAIClient", RejectedOpenAI)
    with TestClient(Starlette(routes=onprem_server.routes)) as client:
        response = client.post("/api/onprem/daily-trend")
    assert response.status_code == 502
    assert response.json() == {"error": "AI_GENERATION_FAILED", "detail": "OpenAI API returned HTTP 401"}
    assert "trend" not in response.json()
    assert wired.ai_runtime_status()["status"] == "authentication_failed"
    assert wired.ai_runtime_status()["verified"] is False


def test_present_openai_key_is_unverified_until_a_successful_response(tmp_path, monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "configured-but-not-probed")
    service = onprem_server.OnPremService(onprem_server.LocalState(tmp_path / "state.json"))
    assert service.ai_runtime_status() == {
        "provider": "openai", "model": "gpt-5.5", "configured": True,
        "verified": False, "status": "unverified",
        "reason": "Credential is present but has not been validated by a successful API response",
    }


def test_production_wiring_discovers_namespaced_runtime_and_role_labels(monkeypatch):
    slices = ("embb", "urllc", "mmtc", "v2x")
    pods = [{"metadata": {"name": "amf-a", "labels": {"app.kubernetes.io/name": "free5gc-amf", "nf": "amf"}}}]
    for name in slices:
        pods += [
            {"metadata": {"name": f"gnb-{name}-a", "labels": {"app.kubernetes.io/name": f"gnb-{name}", "cityverse.io/role": "ran", "cityverse.io/runtime": "kubeadm"}}},
            {"metadata": {"name": f"upf-{name}-a", "labels": {"app.kubernetes.io/name": f"upf-{name}", "cityverse.io/role": "upf"}}},
            {"metadata": {"name": f"n6-{name}-a", "labels": {"app.kubernetes.io/name": f"n6-{name}", "cityverse.io/role": "upf"}}},
        ]

    class Driver:
        backend = "free-ran-ue"
        namespace = "free5gc-onprem"
        context = "cityverse-onprem"

        @staticmethod
        def runner(_command, **_kwargs):
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": pods}))

    monkeypatch.setattr(onprem_server, "ue_controller", SimpleNamespace(driver=Driver(), status=lambda: {}))
    observer = onprem_server.configured_daily_native_observer()
    assert observer.amf_pod == "amf-a"
    assert observer.gnb_pods == {name: f"gnb-{name}-a" for name in slices}
    assert observer.upf_pods == {name: f"upf-{name}-a" for name in slices}
    assert observer.n6_pods == {name: f"n6-{name}-a" for name in slices}