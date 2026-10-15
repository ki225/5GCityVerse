from __future__ import annotations

import json
from typing import Any

from app import CityVerseBackendApp
from config import AppSettings


def _build_app(monkeypatch) -> CityVerseBackendApp:
    for name in ("DYNAMODB_TABLE", "APIGW_WS_ENDPOINT", "EKS_CLUSTER_NAME",
                 "PROMETHEUS_URL", "FREE5GC_WEBUI_URL"):
        monkeypatch.delenv(name, raising=False)
    return CityVerseBackendApp(AppSettings())


class _RecordingEvents:
    def __init__(self) -> None:
        self.updates: list[dict[str, Any]] = []
        self.released: list[str] = []

    def update_status(self, execution_id: str, updates: dict[str, Any]) -> None:
        self.updates.append({"executionId": execution_id, **updates})

    def release_session_lease(self, session_id: str) -> bool:
        self.released.append(session_id)
        return True


def test_queued_cloud_ai_is_blocked_and_releases_lease(monkeypatch) -> None:
    backend = _build_app(monkeypatch)
    backend.events = _RecordingEvents()
    broadcasts: list[dict[str, Any]] = []
    monkeypatch.setattr(backend, "broadcast", broadcasts.append)
    monkeypatch.setattr(backend.environment, "trigger",
                        lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("traffic started")))

    response = backend.handle_trigger({
        "headers": {"x-session-id": "session-1"},
        "body": json.dumps({"event_type": "concert", "slice_strategy": "ai",
                            "_async": True, "execution_id": "exec-1"}),
    })

    assert response["statusCode"] == 503
    assert backend.events.updates[-1]["status"] == "SIMULATION_BLOCKED"
    assert backend.events.released == ["session-1"]
    assert [message["type"] for message in broadcasts] == ["event_blocked"]


def test_new_cloud_ai_request_is_blocked_before_queueing(monkeypatch) -> None:
    backend = _build_app(monkeypatch)
    response = backend.handle_trigger({
        "body": json.dumps({"event_type": "concert", "slice_strategy": "ai"}),
    })
    assert response["statusCode"] == 503
    assert json.loads(response["body"])["detail"]["status"] == "SIMULATION_BLOCKED"


def test_late_async_non_ai_batch_does_not_create_runtime_after_reset(monkeypatch) -> None:
    backend = _build_app(monkeypatch)
    backend.events = _RecordingEvents()
    broadcasts: list[dict[str, Any]] = []
    trigger_calls: list[str] = []
    monkeypatch.setattr(backend, "broadcast", broadcasts.append)
    monkeypatch.setattr(backend, "event_cancelled_by_reset", lambda _execution_id: True)
    monkeypatch.setattr(backend, "cleanup_batch_runtime", lambda _request: None)
    monkeypatch.setattr(backend, "invalidate_metrics_cache", lambda: None)
    monkeypatch.setattr(
        backend.environment, "trigger",
        lambda event_type, *_args, **_kwargs: trigger_calls.append(event_type),
    )

    response = backend.handle_trigger({
        "headers": {"x-session-id": "batch-reset-session"},
        "body": json.dumps({
            "scenarios": [{"event_type": "concert", "event_scale": 50},
                          {"event_type": "iot_surge", "event_scale": 50}],
            "city_residents": 100000, "slice_strategy": "none",
            "_async": True, "execution_id": "batch-reset-exec",
        }),
    })

    assert response["statusCode"] == 409
    assert trigger_calls == []
    assert backend.events.updates[-1]["status"] == "SIMULATION_CANCELLED"
    assert any(message.get("type") == "event_reset" for message in broadcasts)
