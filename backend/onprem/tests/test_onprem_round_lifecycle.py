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
    monkeypatch.setenv("CITYVERSE_ONPREM_COMMISSIONING_ENABLED", "true")
    monkeypatch.setenv("CITYVERSE_ONPREM_CANDIDATE_MAX_UES", "100")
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
    from backend.onprem.runtime.ue import GenerationStore
    controller = SimpleNamespace(driver=driver, adapter=adapter,
                                 store=GenerationStore(tmp_path / "ue-state.db"))
    monkeypatch.setattr(server, "ue_controller", controller)
    monkeypatch.setattr(server, "round_ledger", RoundLedger(tmp_path / "rounds.db"))
    return controller, pods, journal, inventory


def test_default_feature_off_does_not_probe_native_resources(monkeypatch):
    monkeypatch.delenv("CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED", raising=False)
    monkeypatch.setattr(server, "ue_controller", object())
    assert asyncio.run(server.configured_round_coordinator()) is None


def test_quarantine_registry_startup_path_preserves_legacy_default():
    assert server.policy_quarantine_registry_from_environment({}) == (
        server.PROJECT_ROOT / ".tmp" / "onprem-policy-quarantine.json")


@pytest.mark.parametrize("configured", ["relative/quarantine.json", ""])
def test_quarantine_registry_startup_path_rejects_nonabsolute(configured):
    with pytest.raises(RoundRuntimeBlocked, match="absolute path in a private directory"):
        server.policy_quarantine_registry_from_environment({
            "CITYVERSE_ONPREM_POLICY_QUARANTINE_REGISTRY": configured})


def test_quarantine_registry_startup_path_rejects_missing_parent_typo(tmp_path):
    with pytest.raises(RoundRuntimeBlocked, match="absolute path in a private directory"):
        server.policy_quarantine_registry_from_environment({
            "CITYVERSE_ONPREM_POLICY_QUARANTINE_REGISTRY": str(
                tmp_path / "misspelled-runtime-dir" / "quarantine.json")})


def test_fresh_runtime_accepts_absent_registry_in_existing_private_directory(tmp_path, monkeypatch):
    private = tmp_path / "runtime"
    private.mkdir(mode=0o700)
    registry = private / "policy-quarantine.json"
    resolved = server.policy_quarantine_registry_from_environment({
        "CITYVERSE_ONPREM_POLICY_QUARANTINE_REGISTRY": str(registry)})
    monkeypatch.setattr(server, "policy_quarantine_registry", resolved)
    monkeypatch.delenv("CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED", raising=False)
    assert resolved == registry and not registry.exists()
    assert server.runtime_policy_clear() is True


def test_existing_invalid_registry_content_fails_closed(tmp_path, monkeypatch):
    registry = tmp_path / "policy-quarantine.json"
    registry.write_text("not-json")
    resolved = server.policy_quarantine_registry_from_environment({
        "CITYVERSE_ONPREM_POLICY_QUARANTINE_REGISTRY": str(registry)})
    monkeypatch.setattr(server, "policy_quarantine_registry", resolved)
    assert server.runtime_policy_clear() is False


def test_quarantine_registry_symlink_is_rejected(tmp_path, monkeypatch):
    target = tmp_path / "actual.json"
    target.write_text(json.dumps({"version": 1, "actions": []}))
    link = tmp_path / "linked.json"
    try:
        link.symlink_to(target)
    except OSError:
        link.write_text("test-host-symlink-placeholder")
        original = Path.is_symlink
        monkeypatch.setattr(Path, "is_symlink", lambda path: path == link or original(path))
    with pytest.raises(RoundRuntimeBlocked, match="absolute path in a private directory"):
        server.policy_quarantine_registry_from_environment({
            "CITYVERSE_ONPREM_POLICY_QUARANTINE_REGISTRY": str(link)})


def test_explicit_readable_quarantine_and_inventory_are_checked(tmp_path, monkeypatch):
    _, _, journal, _ = native_configuration(tmp_path, monkeypatch)
    with sqlite3.connect(journal) as db:
        db.execute("INSERT INTO policy_actions VALUES (?,?)",
                   ("released-action", json.dumps({"state": "released"})))
    registry = tmp_path / "wsl-policy-quarantine.json"
    registry.write_text(json.dumps({"version": 1, "actions": [
        {"actionId": "released-action", "journal": str(journal)}]}))
    resolved = server.policy_quarantine_registry_from_environment({
        "CITYVERSE_ONPREM_POLICY_QUARANTINE_REGISTRY": str(registry)})
    monkeypatch.setattr(server, "policy_quarantine_registry", resolved)
    assert resolved == registry
    assert server.runtime_policy_clear() is True


def test_explicit_native_commissioning_starts_with_zero_verified(tmp_path, monkeypatch):
    native_configuration(tmp_path, monkeypatch)
    monkeypatch.setenv("CITYVERSE_ONPREM_BATCH_TRAFFIC_ENABLED", "true")
    worker = asyncio.run(server.configured_round_coordinator())
    assert worker.verified_max_ues == 0
    assert worker.capabilities["verifiedMaxUes"] == 0
    assert worker.capabilities["candidateMaxUes"] == 100
    assert worker.capabilities["start"] is True
    assert worker.capabilities["staticPolicy"] is worker.capabilities["aiPolicy"] is False
    assert worker.resources.traffic.prefix[2] == str(tmp_path / "kubeconfig")
    assert worker.resources.batch.enabled is True


def test_commissioning_without_fixed_batch_provider_fails_before_worker(tmp_path, monkeypatch):
    native_configuration(tmp_path, monkeypatch)
    monkeypatch.delenv("CITYVERSE_ONPREM_BATCH_TRAFFIC_ENABLED", raising=False)
    with pytest.raises(RoundRuntimeBlocked, match="fixed-profile native batch provider"):
        asyncio.run(server.configured_round_coordinator())


def test_batch_optin_does_not_raise_verified_admission(tmp_path, monkeypatch):
    native_configuration(tmp_path, monkeypatch)
    monkeypatch.setenv("CITYVERSE_ONPREM_BATCH_TRAFFIC_ENABLED", "true")
    worker = asyncio.run(server.configured_round_coordinator())
    assert worker.resources.batch.enabled is True
    assert worker.resources.batch.detached is False
    assert worker.verified_max_ues == 0
    assert worker.capabilities["staticPolicy"] is worker.capabilities["aiPolicy"] is False


def test_native_startup_without_grant_or_commissioning_fails_before_worker(tmp_path,
                                                                            monkeypatch):
    native_configuration(tmp_path, monkeypatch)
    monkeypatch.delenv("CITYVERSE_ONPREM_COMMISSIONING_ENABLED")
    monkeypatch.delenv("CITYVERSE_ONPREM_CANDIDATE_MAX_UES")
    with pytest.raises(RoundRuntimeBlocked, match="verified capacity grant, explicit AI trial, or unverified commissioning"):
        asyncio.run(server.configured_round_coordinator())


def lifespan_native_configuration(tmp_path, monkeypatch):
    controller, _, _, _ = native_configuration(tmp_path, monkeypatch)
    events = []

    async def load():
        events.append("load")

    async def run(_broadcast, stop):
        events.append("controller_started")
        await stop.wait()
        events.append("controller_stopped")

    controller.acquire = lambda: events.append("acquire")
    controller.release = lambda: events.append("release")
    controller.run = run
    monkeypatch.setattr(server.service.state, "load", load)
    monkeypatch.setattr(server.service, "tasks", set())
    monkeypatch.setattr(server, "configured_daily_native_observer", lambda: None)
    monkeypatch.setattr(server, "load_maintenance_startup", lambda: False)
    return events


def test_lifespan_rejects_missing_capacity_before_serving(tmp_path, monkeypatch):
    events = lifespan_native_configuration(tmp_path, monkeypatch)
    monkeypatch.delenv("CITYVERSE_ONPREM_COMMISSIONING_ENABLED")
    monkeypatch.delenv("CITYVERSE_ONPREM_CANDIDATE_MAX_UES")

    async def run():
        with pytest.raises(server.CapacityStartupBlocked, match="verified capacity grant, explicit AI trial, or unverified commissioning"):
            async with server.lifespan(server.app):
                pytest.fail("Backend must not serve without a capacity grant or commissioning")
        assert server.round_coordinator is None
        assert events[-1] == "release"

    asyncio.run(run())


def test_lifespan_commissioning_serves_with_zero_verified(tmp_path, monkeypatch):
    events = lifespan_native_configuration(tmp_path, monkeypatch)
    monkeypatch.setenv("CITYVERSE_ONPREM_BATCH_TRAFFIC_ENABLED", "true")

    async def run():
        async with server.lifespan(server.app):
            assert server.round_coordinator is not None
            assert server.round_coordinator.verified_max_ues == 0
            assert server.round_coordinator.capabilities["verifiedMaxUes"] == 0
            assert server.round_coordinator.capabilities["candidateMaxUes"] == 100
            events.append("serving")
        assert events.index("acquire") < events.index("serving") < events.index("release")

    asyncio.run(run())


def test_detached_batch_requires_explicit_wsl_batch_scenario_optin(tmp_path, monkeypatch):
    native_configuration(tmp_path, monkeypatch)
    monkeypatch.setenv("CITYVERSE_ONPREM_BATCH_TRAFFIC_ENABLED", "true")
    monkeypatch.setenv("CITYVERSE_ONPREM_DETACHED_BATCH_ENABLED", "true")
    monkeypatch.setenv("CITYVERSE_ONPREM_PROFILE", "wsl-kubeadm")
    worker = asyncio.run(server.configured_round_coordinator())
    assert worker.resources.batch.enabled is worker.resources.batch.detached is True

    monkeypatch.setenv("CITYVERSE_ONPREM_PROFILE", "legacy-windows")
    with pytest.raises(RoundRuntimeBlocked, match="requires WSL"):
        asyncio.run(server.configured_round_coordinator())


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
    monkeypatch.setenv("CITYVERSE_ONPREM_BATCH_TRAFFIC_ENABLED", "true")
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
