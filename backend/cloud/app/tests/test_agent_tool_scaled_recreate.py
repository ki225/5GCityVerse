"""Retired cloud action group and event-owned traffic regression tests."""

from __future__ import annotations

import json
from app import CityVerseBackendApp
from config import AppSettings
from scenario_environment import ScenarioEnvironmentService
from tests.test_scenario_environment import FakeK8sClient


def _build_app(monkeypatch) -> CityVerseBackendApp:
    monkeypatch.delenv("DYNAMODB_TABLE", raising=False)
    monkeypatch.delenv("APIGW_WS_ENDPOINT", raising=False)
    monkeypatch.delenv("EKS_CLUSTER_NAME", raising=False)
    monkeypatch.delenv("PROMETHEUS_URL", raising=False)
    monkeypatch.delenv("FREE5GC_WEBUI_URL", raising=False)
    return CityVerseBackendApp(AppSettings())


def _bedrock_event(api_path: str, params: dict[str, str]) -> dict[str, Any]:
    return {
        "actionGroup": "5GCityVerseNetworkTools",
        "apiPath": f"/{api_path}",
        "httpMethod": "POST",
        "messageVersion": "1.0",
        "parameters": [{"name": key, "value": value} for key, value in params.items()],
    }


def _iperf_command(k8s: FakeK8sClient) -> str:
    creations = [
        c for c in k8s.created
        if "/deployments" in c["path"] and c["body"].get("metadata", {}).get("name") == "iperf3-concert"
    ]
    assert len(creations) == 1
    manifest = creations[0]["body"]
    return manifest["spec"]["template"]["spec"]["containers"][0]["command"][2]


def test_recreate_iperf3_job_uses_80M_for_unscaled_base_cfg() -> None:
    """The raw base concert cfg produces the bounded default -b 80M. This is exactly
    the wrong manifest the live bug emitted; the fix must NOT feed this cfg here."""
    from config import EVENT_CONFIG

    service = ScenarioEnvironmentService("c", "free5gc", "ueransim-city-ue")
    k8s = FakeK8sClient()

    service.recreate_iperf3_job(k8s, "concert", EVENT_CONFIG["concert"], execution_id="exec-real")

    assert " -b 80M " in _iperf_command(k8s)


def test_agent_tool_cannot_start_ueransim_profile(monkeypatch) -> None:
    backend = _build_app(monkeypatch)
    monkeypatch.setattr(
        backend.environment, "trigger",
        lambda event_type, cfg, execution_id=None: (_ for _ in ()).throw(AssertionError("agent tool must not trigger runtime")),
    )

    response = backend.handle_agent_tool(
        _bedrock_event("start_ueransim_profile", {"event_type": "concert", "execution_id": "concert-exec-123"})
    )

    assert response["response"]["httpStatusCode"] == 410
    body = json.loads(response["response"]["responseBody"]["application/json"]["body"])
    assert body["status"] == "retired"
