"""Offline opt-in/configuration and process-fence drain tests; no native calls."""
import asyncio
import json
from pathlib import Path
import sqlite3
from threading import Event
from types import SimpleNamespace

import pytest
from starlette.requests import Request

from backend.onprem.api import server as server
from backend.onprem.evidence.collector import NativeCollector
from backend.onprem.runtime.kubeadm import TRAFFIC_IMAGE
from backend.onprem.scenarios.round_runtime import RoundRuntimeBlocked
from backend.onprem.scenarios.rounds import RoundLedger
from backend.onprem.runtime.ue import GenerationStore, UEController
from backend.onprem.tests.native_round_fixtures import rendered_n6_pods


def native_configuration(tmp_path, monkeypatch):
    monkeypatch.setenv("CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED", "true")
    monkeypatch.setenv("CITYVERSE_ONPREM_RUNTIME", "kubeadm")
    monkeypatch.setenv("CITYVERSE_ONPREM_EVIDENCE_MODE", "native")
    kubeconfig = tmp_path / "kubeconfig"
    kubeconfig.write_text("offline fixture")
    monkeypatch.setenv("KUBECONFIG", str(kubeconfig))
    journal, inventory = tmp_path / "journal.db", tmp_path / "inventory.json"
    with sqlite3.connect(journal) as db:
        db.execute("CREATE TABLE policy_actions(id TEXT,record TEXT)")
    inventory.write_text(json.dumps({"version": 1, "journals": [str(journal)]}))
    monkeypatch.setenv("CITYVERSE_ONPREM_POLICY_JOURNAL_INVENTORY", str(inventory))
    monkeypatch.setattr(server, "policy_quarantine_registry", tmp_path / "legacy.json")
    pods = rendered_n6_pods()
    driver = SimpleNamespace(traffic_enabled=True, image="ue@sha256:" + "a" * 64,
                             init_image="init@sha256:" + "b" * 64,
                             context="cityverse-kubeadm-lab", namespace="free5gc-onprem",
                             kubectl=lambda *args: {"items": pods})
    adapter = object.__new__(NativeCollector)
    adapter.driver = driver
    adapter.native = SimpleNamespace(reference_db=tmp_path / "oam.db")
    controller = SimpleNamespace(driver=driver, adapter=adapter)
    monkeypatch.setattr(server, "ue_controller", controller)
    monkeypatch.setattr(server, "round_ledger", RoundLedger(tmp_path / "rounds.db"))
    return controller, pods, journal, inventory


def test_default_feature_off_does_not_probe_native_resources(monkeypatch):
    monkeypatch.delenv("CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED", raising=False)
    monkeypatch.setattr(server, "ue_controller", object())
    assert asyncio.run(server.configured_round_coordinator()) is None


def test_explicit_native_configuration_is_none_only_max_one(tmp_path, monkeypatch):
    monkeypatch.delenv("CITYVERSE_ONPREM_BATCH_TRAFFIC_ENABLED", raising=False)
    native_configuration(tmp_path, monkeypatch)
    worker = asyncio.run(server.configured_round_coordinator())
    assert worker.verified_max_ues == 1
    assert worker.capabilities["start"] is True
    assert worker.capabilities["staticPolicy"] is worker.capabilities["aiPolicy"] is False
    assert worker.resources.traffic.prefix[2] == str(tmp_path / "kubeconfig")
    assert worker.resources.batch.enabled is False


def test_batch_optin_does_not_raise_verified_admission(tmp_path, monkeypatch):
    native_configuration(tmp_path, monkeypatch)
    monkeypatch.setenv("CITYVERSE_ONPREM_BATCH_TRAFFIC_ENABLED", "true")
    worker = asyncio.run(server.configured_round_coordinator())
    assert worker.resources.batch.enabled is True
    assert worker.verified_max_ues == 1
    assert worker.capabilities["staticPolicy"] is worker.capabilities["aiPolicy"] is False


@pytest.mark.parametrize("fault", ["inventory_missing", "unknown_action", "traffic_off", "native_off",
                                    "unbound_collector", "unpinned", "receiver_unpinned", "receiver_missing",
                                    "kubeconfig_missing", "nondurable_oam"])
def test_incomplete_configuration_never_enables_rounds(tmp_path, monkeypatch, fault):
    controller, pods, journal, inventory = native_configuration(tmp_path, monkeypatch)
    if fault == "inventory_missing":
        inventory.unlink()
    elif fault == "unknown_action":
        with sqlite3.connect(journal) as db:
            db.execute("INSERT INTO policy_actions VALUES (?,?)", ("unknown", json.dumps({"state": "outcome_unknown"})))
    elif fault == "traffic_off":
        controller.driver.traffic_enabled = False
    elif fault == "native_off":
        monkeypatch.setenv("CITYVERSE_ONPREM_EVIDENCE_MODE", "http")
    elif fault == "unbound_collector":
        controller.adapter.driver = object()
    elif fault == "unpinned":
        controller.driver.image = "ue:latest"
    elif fault == "receiver_unpinned":
        next(c for c in pods[0]["spec"]["containers"] if c["name"] == "traffic")["image"] = "iperf:latest"
    elif fault == "receiver_missing":
        pods.pop()
    elif fault == "kubeconfig_missing":
        monkeypatch.delenv("KUBECONFIG")
    elif fault == "nondurable_oam":
        controller.adapter.native.reference_db = None
    with pytest.raises(RoundRuntimeBlocked):
        asyncio.run(server.configured_round_coordinator())


@pytest.mark.parametrize("query", [b"", b"view=summary"])
def test_inventory_is_rechecked_after_startup_for_capability_and_compatibility(tmp_path, monkeypatch, query):
    _, _, journal, _ = native_configuration(tmp_path, monkeypatch)
    worker = asyncio.run(server.configured_round_coordinator())
    monkeypatch.setattr(server, "round_coordinator", worker)
    with sqlite3.connect(journal) as db:
        db.execute("INSERT INTO policy_actions VALUES (?,?)", ("new", json.dumps({"state": "intent"})))
    request = Request({"type": "http", "method": "GET", "path": "/api/onprem/scenario-rounds/current",
                       "headers": [], "query_string": query})
    response = asyncio.run(server.scenario_round_current(request))
    result = json.loads(response.body)
    assert result["capabilities"]["start"] is False
    assert (result.get("viewSchema") == "cityverse.round-summary/v1") is bool(query)
    assert server.runtime_policy_clear() is False


def lifecycle_dependencies(monkeypatch, worker, events):
    async def load():
        events.append("load")
    class Controller:
        driver = None
        def acquire(self):
            events.append("acquire")
        def release(self):
            events.append("release")
        async def run(self, broadcast, stop):
            events.append("controller_running")
            await stop.wait()
            events.append("controller_drained")
    async def configured():
        return worker
    monkeypatch.setattr(server.service.state, "load", load)
    monkeypatch.setattr(server.service, "tasks", set())
    monkeypatch.setattr(server, "ue_controller", Controller())
    monkeypatch.setattr(server, "configured_round_coordinator", configured)


def test_startup_recovery_and_shutdown_keep_controller_alive_until_round_drains(monkeypatch):
    async def run():
        events = []
        class Worker:
            async def recover(self):
                events.append("recover")
            async def close(self):
                await asyncio.sleep(0)
                assert "release" not in events and "controller_drained" not in events
                assert server.application_shutting_down
                events.append("round_drained")
        lifecycle_dependencies(monkeypatch, Worker(), events)
        async with server.lifespan(server.app):
            assert "recover" in events
            events.append("serving")
        assert events.index("acquire") < events.index("recover") < events.index("serving")
        assert events.index("round_drained") < events.index("controller_drained") < events.index("release")
        assert server.round_coordinator is None
    asyncio.run(run())


def test_failed_initialization_still_drains_and_releases_fence(monkeypatch):
    async def run():
        events = []
        lifecycle_dependencies(monkeypatch, None, events)
        async def failed():
            raise RuntimeError("offline initialization failure")
        monkeypatch.setattr(server, "configured_round_coordinator", failed)
        with pytest.raises(RuntimeError, match="initialization failure"):
            async with server.lifespan(server.app):
                pytest.fail("Startup must not serve after unexpected initialization failure")
        assert events.index("controller_drained") < events.index("release")
    asyncio.run(run())


@pytest.mark.parametrize("cancel", [False, True])
def test_controller_stop_or_cancellation_drains_inflight_native_thread(tmp_path, monkeypatch, cancel):
    async def run():
        controller = UEController(GenerationStore(tmp_path / "ue.db"), poll_seconds=60)
        entered, finish = Event(), Event()
        controller.acquire()
        other = UEController(controller.store)
        async def reconcile():
            def native():
                entered.set()
                assert finish.wait(5)
            await asyncio.to_thread(native)
            return {}
        async def broadcast(_message):
            pass
        monkeypatch.setattr(controller, "reconcile", reconcile)
        stop = asyncio.Event()
        task = asyncio.create_task(controller.run(broadcast, stop=stop))
        try:
            assert await asyncio.to_thread(entered.wait, 5)
            if cancel:
                task.cancel()
            else:
                stop.set()
            await asyncio.sleep(0)
            assert not task.done()
            with pytest.raises(RuntimeError, match="already owns"):
                other.acquire()
            finish.set()
            if cancel:
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                await task
        finally:
            finish.set()
            await asyncio.gather(task, return_exceptions=True)
            controller.release()
        other.acquire()
        other.release()
    asyncio.run(run())
