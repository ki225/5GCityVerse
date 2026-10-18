"""Regression assertions target HTTP/WebSocket contracts, not private helpers."""
import asyncio
import json

import httpx
import pytest
from starlette.testclient import TestClient

from backend.onprem.api.app import create_app
from backend.onprem.scenarios.contracts import RoundConflict, RoundUnavailable


@pytest.mark.parametrize("path", ["/health", "/api/runtime/status", "/network/slices", "/metrics/current", "/free5gc/status"])
def test_read_routes_report_real_availability(api, path):
    response = api.client.get(path)
    assert response.status_code == 200
    value = response.json()
    if path == "/health":
        assert value["ok"] is False
    elif path == "/network/slices":
        assert {x["type"] for x in value} == {"eMBB", "URLLC", "mMTC", "V2X"}
    elif path == "/free5gc/status":
        assert value["connected"] is False


def test_ue_alias_and_bootstrap_read(api):
    assert api.client.get("/api/onprem/ue").json() == api.client.get("/api/onprem/ue/status").json()
    assert api.client.get("/api/onprem/bootstrap").json()["state"] == "failed"


def test_bootstrap_start_respects_admission(api):
    api.context.application_maintenance = True
    response = api.client.post("/api/onprem/bootstrap/start")
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "BOOTSTRAP_ADMISSION_BLOCKED"
    assert api.ue.requests == []


@pytest.mark.parametrize("counts", [
    {"embb": 0, "urllc": 0, "mmtc": 0, "v2x": 0},
    {"embb": 25, "urllc": 25, "mmtc": 25, "v2x": 25},
    {"embb": 0, "urllc": 4, "mmtc": 7, "v2x": 2},
])
def test_ue_accepts_zero_mixed_and_upper_boundary(api, counts):
    response = api.client.post("/api/onprem/ue", json=counts)
    assert response.status_code == 202
    assert response.json()["requested"] == sum(counts.values())
    assert api.ue.requests == [counts]


@pytest.mark.parametrize("bad", [None, [], {}, {"embb": True}, {"embb": -1}, {"embb": "2"},
                                     {"embb": 101, "urllc": 0, "mmtc": 0, "v2x": 0}])
def test_invalid_ue_payload_never_reaches_mutation(api, bad):
    response = api.client.post("/api/onprem/ue", content=json.dumps(bad), headers={"Content-Type": "application/json"})
    assert response.status_code == 400
    assert response.json()["error"] == "INVALID_UE_COUNTS"
    assert api.ue.requests == []


@pytest.mark.parametrize("path,code", [("/api/onprem/ue", "INVALID_UE_COUNTS"),
                                       ("/api/onprem/scenario-rounds", "INVALID_SCENARIO_ALLOCATION"),
                                       ("/events/trigger", "INVALID_REQUEST")])
def test_bad_json_is_a_client_error(api, path, code):
    result = api.client.post(path, content=b"{broken")
    assert result.status_code == 400
    assert result.json()["error"] == code


@pytest.mark.parametrize("scenario", ["baseline", "concert", "typhoon", "accident", "medical", "iot_surge", "mixed"])
def test_arbitrary_slice_combinations_up_to_100(api, allocation, scenario):
    if scenario != "mixed":
        allocation["baselineUes"] = 100 if scenario == "baseline" else 0
        allocation["events"] = {key: 100 if key == scenario else 0 for key in allocation["events"]}
    response = api.client.post("/api/onprem/scenario-rounds", json=allocation)
    assert response.status_code == 202
    assert response.json()["allocation"]["total"] == allocation["baselineUes"] + sum(allocation["events"].values())
    assert api.coordinator.starts == [allocation]


@pytest.mark.parametrize("change,code", [
    ({"baselineUes": 101}, "UE_LIMIT_EXCEEDED"), ({"baselineUes": True}, "INVALID_SCENARIO_ALLOCATION"),
    ({"strategy": "none"}, "STRATEGY_DISABLED"), ({"strategy": "static"}, "STRATEGY_DISABLED"),
    ({"events": {}}, "INVALID_SCENARIO_ALLOCATION"),
])
def test_rejected_scenario_contracts(api, allocation, change, code):
    allocation.update(change)
    response = api.client.post("/api/onprem/scenario-rounds", json=allocation)
    assert response.status_code == 400
    assert response.json()["error"] == code
    assert api.coordinator.starts == []


def test_empty_traffic_request(api, allocation):
    allocation["baselineUes"] = 0
    allocation["events"] = dict.fromkeys(allocation["events"], 0)
    response = api.client.post("/api/onprem/scenario-rounds", json=allocation)
    assert response.status_code == 400
    assert response.json()["error"] == "EMPTY_TRAFFIC_REQUEST"


def test_idempotency_conflict_and_active_round_ownership(api, allocation):
    first = api.client.post("/api/onprem/scenario-rounds", json=allocation)
    assert first.status_code == 202
    assert api.client.post("/api/onprem/scenario-rounds", json=allocation).json()["roundId"] == first.json()["roundId"]
    assert len(api.coordinator.starts) == 1
    changed = {**allocation, "baselineUes": 2}
    assert api.client.post("/api/onprem/scenario-rounds", json=changed).json()["error"] == "REQUEST_ID_CONFLICT"
    counts = {"embb": 0, "urllc": 0, "mmtc": 0, "v2x": 0}
    assert api.client.post("/api/onprem/ue", json=counts).json()["error"] == "ROUND_OWNS_UE_RESOURCES"
    assert api.ue.requests == []


@pytest.mark.parametrize("view", ["full", "summary"])
def test_round_read_and_unavailable_capabilities(api, view):
    response = api.client.get("/api/onprem/scenario-rounds/current", params={"view": view})
    assert response.status_code == 200
    assert response.json()["roundId"] is None
    api.context.round_coordinator = None
    response = api.client.get("/api/onprem/scenario-rounds/current", params={"view": view})
    assert response.json()["capabilities"]["start"] is False
    assert api.client.get("/api/onprem/scenario-rounds/current?view=other").status_code == 400


def test_cancellation_handles_chunked_body_and_unknown_round(api, allocation):
    rid = api.client.post("/api/onprem/scenario-rounds", json=allocation).json()["roundId"]
    response = api.client.post(f"/api/onprem/scenario-rounds/{rid}/cancel", content=iter([b"un", b"used"]))
    assert response.status_code == 202
    assert response.json()["stage"] == "cleaning"
    assert api.coordinator.cancels == [rid]
    assert api.client.post("/api/onprem/scenario-rounds/unknown/cancel").status_code == 409


@pytest.mark.parametrize("state,status,code", [
    ("maintenance", 409, "MAINTENANCE_UNRESOLVED"), ("stopping", 503, "RUNTIME_STOPPING"),
    ("missing", 503, "RUNTIME_UNAVAILABLE"), ("policy", 409, "POLICY_OUTCOME_UNKNOWN"),
])
def test_round_admission_errors_have_no_side_effects(api, allocation, state, status, code):
    if state == "maintenance": api.context.application_maintenance = True
    if state == "stopping": api.context.application_shutting_down = True
    if state == "missing": api.context.round_coordinator = None
    if state == "policy": api.context.policy_quarantine_registry.write_text("{}", encoding="utf-8")
    response = api.client.post("/api/onprem/scenario-rounds", json=allocation)
    assert response.status_code == status
    assert response.json()["error"] == code
    assert api.coordinator.starts == []


@pytest.mark.parametrize("failure,status,code", [
    (RoundConflict("busy"), 409, "ROUND_CONFLICT"), (RoundUnavailable("not ready"), 503, "RUNTIME_UNAVAILABLE"),
])
def test_native_execution_errors_are_translated(api, allocation, failure, status, code):
    api.coordinator.failure = failure
    response = api.client.post("/api/onprem/scenario-rounds", json=allocation)
    assert response.status_code == status
    assert response.json()["error"] == code


def test_policy_quarantine_allows_only_zero_cleanup(api):
    api.context.policy_quarantine_registry.write_text("{}", encoding="utf-8")
    counts = {"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0}
    assert api.client.post("/api/onprem/ue", json=counts).status_code == 409
    counts["embb"] = 0
    assert api.client.post("/api/onprem/ue", json=counts).status_code == 202


def test_session_visibility_and_traffic_render_ack(api):
    record = {"executionId": "owned", "sessionId": "browser-a", "runtimePrime": {}}
    api.city.state.executions["owned"] = record
    url = "/events/status/owned"
    headers = {"X-CityVerse-Session-Id": "browser-a"}
    assert api.client.get(url).status_code == 404
    assert "sessionId" not in api.client.get(url, headers=headers).json()
    assert api.client.post(url+"/traffic-rendered", headers=headers).status_code == 409
    record.update(runtimePrime={"observedBeforePlanning": True},
                  free5gc={"networkSnapshot": {"edges": [{"active": True, "plane": "user", "throughputMbps": 0.1}]}})
    assert api.client.post(url+"/traffic-rendered", headers=headers).json()["measuredEdgeCount"] == 1
    api.city.resets["reset-a"] = {"resetId": "reset-a", "sessionId": "browser-a", "status": "complete"}
    assert api.client.get("/events/reset/reset-a").status_code == 404
    assert "sessionId" not in api.client.get("/events/reset/reset-a", headers=headers).json()


@pytest.mark.parametrize("path", ["/events/trigger", "/api/scenario/trigger", "/events/reset"])
def test_native_environment_blocks_legacy_mutations(api, monkeypatch, path):
    monkeypatch.setenv("CITYVERSE_ONPREM_RUNTIME", "kubeadm")
    assert api.client.post(path, json={}).status_code == 409
    assert api.city.tasks == set()


def test_daily_observation_is_redacted_and_no_model_runs_without_evidence(api):
    response = api.client.get("/api/onprem/daily-observation")
    assert response.status_code == 200
    assert response.json()["available"] is False
    assert response.json()["ues"] == []
    assert response.json()["detailsRedacted"] is True
    response = api.client.post("/api/onprem/daily-trend")
    assert response.status_code == 503
    assert response.json()["error"] == "DAILY_NATIVE_OBSERVATION_UNAVAILABLE"


def test_websocket_initial_events_and_cors(api):
    with api.client.websocket_connect("/ws?sessionId=browser-a") as socket:
        assert socket.receive_json()["type"] == "runtime_status"
        assert socket.receive_json()["type"] == "ue_status"
        socket.send_text("keepalive")
    assert api.city.websockets == {}
    response = api.client.options("/api/onprem/scenario-rounds", headers={
        "Origin": "http://localhost:5173", "Access-Control-Request-Method": "POST",
        "Access-Control-Request-Headers": "Content-Type,X-CityVerse-Session-Id"})
    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "http://localhost:5173"
    assert api.client.delete("/api/onprem/ue").status_code == 405
    assert api.client.get("/unknown").status_code == 404


def test_apps_do_not_share_state(api):
    from dataclasses import replace
    from backend.onprem.application.context import ApplicationContext
    settings = replace(api.context.settings, round_state_file=api.context.settings.round_state_file.with_name("other.sqlite3"))
    other = ApplicationContext(settings, ue_controller=api.ue, city_service=api.city)
    other.policy_quarantine_registry = settings.state_file.parent / "other-quarantine.json"
    app = create_app(context=other)
    api.context.application_maintenance = True
    assert api.client.get("/api/onprem/scenario-rounds/current").json()["capabilities"]["start"] is False
    assert app.state.context.application_maintenance is False


def test_asgi_lifespan_serves_and_releases_process_owner(api):
    with TestClient(api.app) as client:
        assert api.ue.acquired is True
        assert client.get("/health").status_code == 200
        assert client.get("/api/onprem/scenario-rounds/current").json()["capabilities"]["start"] is False
    assert api.ue.acquired is False


@pytest.mark.parametrize("path", ["/health", "/api/runtime/status", "/metrics/current", "/free5gc/status", "/network/slices"])
def test_native_read_routes_use_injected_ue_observation(api, monkeypatch, path):
    monkeypatch.setenv("CITYVERSE_ONPREM_RUNTIME", "kubeadm")
    result = api.client.get(path)
    assert result.status_code == 200
    if path == "/health":
        assert result.json()["ok"] is False
        assert result.json()["runtimeSelector"] == "kubeadm"
    if path == "/metrics/current":
        assert result.json()["throughputMbps"] is None


@pytest.mark.parametrize("view", ["full", "summary"])
def test_round_read_advertises_admission_stopped(api, view):
    api.context.application_maintenance = True
    result = api.client.get("/api/onprem/scenario-rounds/current", params={"view": view})
    assert result.status_code == 200
    assert result.json()["capabilities"]["start"] is False
    assert result.json()["capabilities"]["aiPolicy"] is False


def test_native_zero_cleanup_and_cancellation_remain_blocked_during_maintenance(api):
    api.context.application_maintenance = True
    assert api.client.post("/api/onprem/ue", json=dict.fromkeys(("embb", "urllc", "mmtc", "v2x"), 0)).status_code == 409
    assert api.client.post("/api/onprem/scenario-rounds/owned/cancel").status_code == 409
    assert api.ue.requests == []
    assert api.coordinator.cancels == []


def test_ue_write_and_round_start_are_serialized_at_http_boundary(api, allocation):
    async def exercise():
        entered, release = asyncio.Event(), asyncio.Event()
        original = api.ue.request

        async def held_mutation(counts):
            entered.set()
            await release.wait()
            return await original(counts)

        api.ue.request = held_mutation
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url="http://test") as client:
            ue_request = asyncio.create_task(client.post("/api/onprem/ue", json={"embb": 2, "urllc": 0, "mmtc": 0, "v2x": 0}))
            await asyncio.wait_for(entered.wait(), timeout=2)
            round_request = asyncio.create_task(client.post("/api/onprem/scenario-rounds", json=allocation))
            try:
                await asyncio.sleep(0.03)
                assert not round_request.done()
                assert api.coordinator.starts == []
            finally:
                release.set()
            responses = await asyncio.wait_for(asyncio.gather(ue_request, round_request), timeout=2)
            assert [r.status_code for r in responses] == [202, 202]
    asyncio.run(exercise())
