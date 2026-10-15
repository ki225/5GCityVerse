from starlette.testclient import TestClient
import asyncio
import json
from types import SimpleNamespace
from starlette.requests import Request

from backend.onprem.api import server as onprem_server
from backend.onprem.scenarios.rounds import RoundLedger


def test_unverified_round_routes_are_explicitly_unavailable(tmp_path, monkeypatch):
    monkeypatch.setattr(onprem_server, "round_ledger", RoundLedger(tmp_path / "rounds.sqlite3"))
    monkeypatch.setattr(onprem_server, "round_coordinator", None)
    # Do not enter lifespan: these route-contract tests never launch controllers.
    client = TestClient(onprem_server.app)
    response = client.get("/api/onprem/scenario-rounds/current")
    assert response.status_code == 200
    assert response.json()["capabilities"]["start"] is False
    assert response.json()["counts"]["registered"] is None
    body = {"requestId": "test", "baselineUes": 1, "events": {
        "concert": 0, "typhoon": 0, "accident": 0, "medical": 0, "iot_surge": 0}, "strategy": "ai"}
    assert client.post("/api/onprem/scenario-rounds", json=body).status_code == 503
    body["baselineUes"] = 501
    assert client.post("/api/onprem/scenario-rounds", json=body).status_code == 400
    assert onprem_server.round_ledger.current()["roundId"] is None


def test_round_admission_waits_for_compatibility_controller_lock(tmp_path, monkeypatch):
    async def run():
        ledger = RoundLedger(tmp_path / "rounds.sqlite3")
        monkeypatch.setattr(onprem_server, "round_ledger", ledger)
        monkeypatch.setattr(onprem_server, "application_admission_lock", asyncio.Lock())
        controller_entered, release_controller, round_entered = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def submit(counts):
            controller_entered.set()
            await release_controller.wait()
            return {"requested": sum(counts.values())}

        async def start(body):
            round_entered.set()
            return {"stage": "preflight", "allocation": {"total": 1}, "perUe": [], "counts": {}}

        async def broadcast(*args):
            pass

        def request(body):
            async def receive():
                return {"type": "http.request", "body": json.dumps(body).encode()}
            return Request({"type": "http", "method": "POST", "path": "/", "headers": []}, receive)

        monkeypatch.setattr(onprem_server.ue_controller, "request", submit)
        monkeypatch.setattr(onprem_server.service, "broadcast", broadcast)
        monkeypatch.setattr(onprem_server, "round_coordinator", SimpleNamespace(start=start))
        compatibility = asyncio.create_task(onprem_server.ue_desired(request({"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0})))
        await controller_entered.wait()
        round_task = asyncio.create_task(onprem_server.scenario_round_start(request({
            "requestId": "round", "baselineUes": 1, "events": {"concert": 0, "typhoon": 0,
                "accident": 0, "medical": 0, "iot_surge": 0}, "strategy": "ai"})))
        await asyncio.sleep(0)
        assert not round_entered.is_set()
        release_controller.set()
        await asyncio.gather(compatibility, round_task)
        assert round_entered.is_set()
    asyncio.run(run())


def test_kubeadm_never_dispatches_legacy_reset(monkeypatch):
    monkeypatch.setenv("CITYVERSE_ONPREM_RUNTIME", "kubeadm")
    client = TestClient(onprem_server.app)
    response = client.post("/events/reset", json={})
    assert response.status_code == 409
    assert response.json()["error"] == "USE_SCENARIO_ROUND_CANCELLATION"
