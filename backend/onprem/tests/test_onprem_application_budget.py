"""Application ceiling is separate from the retained 1000-subscriber pool."""
import asyncio
import json
from unittest.mock import AsyncMock

import pytest
from starlette.requests import Request

from backend.onprem.api import server as onprem_server
from backend.onprem.scenarios.rounds import RoundLedger


def request_for(body):
    async def receive():
        return {"type": "http.request", "body": json.dumps(body).encode()}
    return Request({"type": "http", "method": "POST", "path": "/api/onprem/ue",
                    "headers": []}, receive)


@pytest.mark.parametrize("counts", [
    {"embb": 501, "urllc": 0, "mmtc": 0, "v2x": 0},
    {"embb": 126, "urllc": 125, "mmtc": 125, "v2x": 125},
    {"embb": -1, "urllc": 0, "mmtc": 0, "v2x": 0},
    {"embb": 1.5, "urllc": 0, "mmtc": 0, "v2x": 0},
    {"embb": True, "urllc": 0, "mmtc": 0, "v2x": 0},
    {"embb": float("inf"), "urllc": 0, "mmtc": 0, "v2x": 0},
])
def test_invalid_budget_never_reaches_controller(counts, monkeypatch):
    submit = AsyncMock()
    monkeypatch.setattr(onprem_server.ue_controller, "request", submit)
    result = asyncio.run(onprem_server.ue_desired(request_for(counts)))
    assert result.status_code == 400
    submit.assert_not_awaited()


@pytest.mark.parametrize("total", [0, 1, 50, 500])
def test_valid_application_boundary(total, monkeypatch):
    counts = {"embb": total, "urllc": 0, "mmtc": 0, "v2x": 0}
    submit = AsyncMock(return_value={"requested": total})
    monkeypatch.setattr(onprem_server.ue_controller, "request", submit)
    monkeypatch.setattr(onprem_server.service, "broadcast", AsyncMock())
    result = asyncio.run(onprem_server.ue_desired(request_for(counts)))
    assert result.status_code == 202
    submit.assert_awaited_once_with(counts)


def test_compatibility_route_cannot_replace_active_round(tmp_path, monkeypatch):
    ledger = RoundLedger(tmp_path / "rounds.sqlite3")
    ledger.reserve({"requestId": "active", "baselineUes": 1, "events": {
        "concert": 0, "typhoon": 0, "accident": 0, "medical": 0, "iot_surge": 0}, "strategy": "none"},
        baseline_verified=True, capabilities={"start": True})
    monkeypatch.setattr(onprem_server, "round_ledger", ledger)
    submit = AsyncMock()
    monkeypatch.setattr(onprem_server.ue_controller, "request", submit)
    result = asyncio.run(onprem_server.ue_desired(request_for(dict.fromkeys(("embb", "urllc", "mmtc", "v2x"), 0))))
    assert result.status_code == 409
    submit.assert_not_awaited()


def test_global_policy_quarantine_blocks_nonzero_but_allows_cleanup(tmp_path, monkeypatch):
    registry = tmp_path / "invalid-quarantine.json"
    registry.write_text("unreadable state is not permission to create UEs")
    monkeypatch.setattr(onprem_server, "policy_quarantine_registry", registry)
    monkeypatch.setattr(onprem_server, "round_ledger", RoundLedger(tmp_path / "rounds.sqlite3"))
    submit = AsyncMock(return_value={"requested": 0})
    monkeypatch.setattr(onprem_server.ue_controller, "request", submit)
    monkeypatch.setattr(onprem_server.service, "broadcast", AsyncMock())
    counts = {"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0}
    response = asyncio.run(onprem_server.ue_desired(request_for(counts)))
    assert response.status_code == 409
    submit.assert_not_awaited()
    counts["embb"] = 0
    assert asyncio.run(onprem_server.ue_desired(request_for(counts))).status_code == 202
