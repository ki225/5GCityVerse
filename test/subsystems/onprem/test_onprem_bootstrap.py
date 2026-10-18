"""First-run city bootstrap never infers success from a button click."""
from __future__ import annotations

import asyncio
import hashlib
import json
import time
from types import SimpleNamespace

import pytest
from starlette.testclient import TestClient

from backend.onprem.runtime.bootstrap import BASELINE, CityBootstrap, CORE_DEPLOYMENTS, GNB_DEPLOYMENTS
from backend.onprem.runtime.ue import UEController


def workload(name, *, ready=True):
    return {"metadata": {"name": name, "generation": 2}, "spec": {"replicas": 1},
            "status": {"observedGeneration": 2, "readyReplicas": int(ready)}}


class Driver:
    namespace = "free5gc-onprem"
    context = "cityverse-kubeadm-lab"

    def __init__(self, state="ready"):
        self.state = state
        self.calls = []

    def kubectl(self, *args):
        self.calls.append(args)
        if args[0:2] == ("get", "namespace"):
            return {"metadata": {"labels": {"cityverse.io/platform": "kubeadm"}}}
        if args[0:2] == ("get", "deployments"):
            names = (*CORE_DEPLOYMENTS, *GNB_DEPLOYMENTS)
            if self.state == "absent":
                names = ()
            if self.state == "partial":
                names = names[:1]
            return {"items": [workload(name, ready=self.state != "degraded") for name in names]}
        if args[0:2] == ("get", "statefulsets"):
            return {"items": [] if self.state == "absent" else [workload("mongodb")]}
        raise AssertionError(args)


class Controller:
    def __init__(self, driver, *, current=None, status=None):
        self.driver = driver
        self.adapter = None
        self.current = current
        self.observed = status or {"status": "not_configured", "registered": 0, "pduEstablished": 0,
                                   "trafficVerified": 0, "errors": []}
        self.store = SimpleNamespace(current=lambda: self.current)
        self.requests = []

    def status(self):
        return self.observed

    def mutation_blocker(self, counts):
        return None

    async def request(self, counts):
        self.requests.append(counts)
        self.current = {"desired": counts}


ENV = {"CITYVERSE_ONPREM_RUNTIME": "kubeadm"}


def bootstrap(driver, **kwargs):
    controller = Controller(driver, **kwargs)
    return CityBootstrap(controller, environ=ENV), controller


def test_get_absent_is_read_only_and_points_to_core():
    city, controller = bootstrap(Driver("absent"))
    result = asyncio.run(city.status())
    assert result["state"] == "absent" and result["stage"] == "core"
    assert controller.requests == []


def test_previous_stopped_zero_generation_offers_start_button():
    zero = dict.fromkeys(("embb", "urllc", "mmtc", "v2x"), 0)
    city, _ = bootstrap(Driver(), current={"desired": zero}, status={
        "status": "stopped", "registered": 0, "pduEstablished": 0,
        "trafficVerified": 0, "errors": []})
    result = asyncio.run(city.status())
    assert result["state"] == "absent" and result["stage"] == "ue"


def test_previous_zero_generation_settling_is_retryable_not_operator_conflict():
    zero = dict.fromkeys(("embb", "urllc", "mmtc", "v2x"), 0)
    city, _ = bootstrap(Driver(), current={"generation": 9, "desired": zero}, status={
        "generation": 9, "status": "verifying_traffic", "requested": 0,
        "registered": 0, "pduEstablished": 0, "trafficVerified": 0, "errors": []})
    result = asyncio.run(city.status())
    assert result["state"] == "failed" and result["stage"] == "ue"
    assert result["error"]["code"] == "UE_ZERO_SETTLING" and result["retryable"] is True


def _zero_race_controller(latest):
    zero = dict.fromkeys(BASELINE, 0)
    stopped = {"generation": 9, "status": "stopped", "requested": 0, "allocated": 0,
               "registered": 0, "pduEstablished": 0, "trafficVerified": 0,
               "perUe": [], "errors": []}
    unavailable = {**stopped, "status": "verification_unavailable", "errors": ["Native observation unavailable"]}
    city, controller = bootstrap(Driver(), current={"generation": 9, "desired": zero,
                                                   "allocation": [], "result": stopped}, status=stopped)
    reads = []
    def observe():
        value = [stopped, unavailable, {**unavailable, **latest}][min(len(reads), 2)]
        reads.append(value)
        return value
    controller.status = observe
    # Exercise the real second-read blocker, not a preselected fake reason.
    controller.mutation_blocker = lambda counts: UEController.mutation_blocker(controller, counts)
    return city, controller, reads, stopped


@pytest.mark.parametrize("phase", ["verification_unavailable", "stopped", "requested", "verifying_traffic"])
def test_zero_observation_race_is_retryable_until_an_independent_gate_succeeds(phase):
    city, controller, reads, stopped = _zero_race_controller({"status": phase, "errors": []})
    result = asyncio.run(city.status())
    assert result["state"] == "failed" and result["stage"] == "ue"
    assert result["error"]["code"] == "UE_ZERO_SETTLING" and result["retryable"] is True
    assert "release is not yet confirmed" in result["message"]
    assert len(reads) == 3 and reads[1]["status"] == "verification_unavailable"
    assert controller.requests == []
    controller.status = lambda: stopped
    recovered = asyncio.run(city.status())
    assert recovered["state"] == "absent" and recovered["stage"] == "ue"
    assert controller.requests == []


@pytest.mark.parametrize("change", [
    {"generation": 10}, {"generation": None}, {"status": "failed"}, {"status": "degraded"},
    {"requested": 1}, {"allocated": 1}, {"registered": 1}, {"pduEstablished": 1}, {"trafficVerified": 1},
    {"allocated": None}, {"allocated": False}, {"perUe": [{"generation": 9}]},
    {"status": "stopped", "errors": ["Known residual resource"]},
])
def test_zero_observation_race_keeps_real_or_unknown_conflicts(change):
    city, controller, _, _ = _zero_race_controller(change)
    result = asyncio.run(city.status())
    assert result["error"]["code"] == "UE_GENERATION_CONFLICT" and result["retryable"] is False
    assert controller.requests == []


@pytest.mark.parametrize("change", [
    {"generation": 10}, {"allocation": [{"supi": "synthetic"}]},
    {"desired": {**BASELINE, "embb": 2}},
])
def test_zero_observation_race_rechecks_current_owner_before_waiting(change):
    city, controller, _, _ = _zero_race_controller({})
    original = controller.current
    calls = []
    def current():
        calls.append(1)
        return {**original, **change} if len(calls) >= 3 else original
    controller.store.current = current
    result = asyncio.run(city.status())
    assert result["error"]["code"] == "UE_GENERATION_CONFLICT" and result["retryable"] is False
    assert controller.requests == []


def test_zero_observation_race_does_not_reclassify_another_blocker():
    city, controller, _, _ = _zero_race_controller({})
    controller.mutation_blocker = lambda counts: "Durable quarantine blocks controller mutation"
    result = asyncio.run(city.status())
    assert result["error"]["code"] == "UE_GENERATION_CONFLICT" and result["retryable"] is False
    assert controller.requests == []


def test_nonzero_unavailable_generation_keeps_original_conflict():
    city, controller, _, _ = _zero_race_controller({})
    controller.current["desired"] = {**BASELINE, "embb": 2}
    result = asyncio.run(city.status())
    assert result["error"]["code"] == "UE_GENERATION_CONFLICT" and result["retryable"] is False
    assert controller.requests == []


def test_existing_verified_nonbaseline_city_is_ready_and_not_resized(monkeypatch):
    counts = {"embb": 2, "urllc": 0, "mmtc": 0, "v2x": 0}
    city, controller = bootstrap(Driver(), current={"desired": counts}, status={
        "status": "established", "registered": 2, "pduEstablished": 2,
        "trafficVerified": 2, "errors": []})
    monkeypatch.setattr("backend.onprem.runtime.bootstrap.ran_connected", lambda status: True)
    async def run():
        result, code = await city.start()
        assert code == 200 and result["state"] == "ready"
        assert controller.requests == []
    asyncio.run(run())


def test_partial_stack_fails_closed_without_apply():
    city, _ = bootstrap(Driver("partial"))
    result = asyncio.run(city.status())
    assert result["error"]["code"] == "CORE_PARTIAL_OR_DEGRADED"
    assert result["stage"] == "core"


def test_existing_ready_city_skips_mutation(monkeypatch):
    counts = {"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0}
    city, controller = bootstrap(Driver(), current={"desired": counts}, status={
        "status": "established", "registered": 1, "pduEstablished": 1,
        "trafficVerified": 1, "errors": []})
    monkeypatch.setattr("backend.onprem.runtime.bootstrap.ran_connected", lambda status: True)
    async def run():
        result, code = await city.start()
        assert code == 200 and result["state"] == "ready"
        assert controller.requests == []
    asyncio.run(run())


def test_concurrent_start_returns_same_attempt_id(monkeypatch):
    city, controller = bootstrap(Driver())
    gate = asyncio.Event()
    async def parked():
        await gate.wait()
    monkeypatch.setattr(city, "_run", parked)
    async def run():
        first, second = await asyncio.gather(city.start(), city.start())
        assert first[1] == second[1] == 202
        assert first[0]["attemptId"] == second[0]["attemptId"]
        assert controller.requests == []
        gate.set()
        await city.task
    asyncio.run(run())


def test_timed_out_running_attempt_never_claims_retry_started(monkeypatch):
    city, _ = bootstrap(Driver())
    gate = asyncio.Event()
    async def parked():
        await gate.wait()
    monkeypatch.setattr(city, "_run", parked)
    async def run():
        await city.start()
        city.started_at = time.monotonic() - 901
        timed_out, code = await city.start()
        assert code == 409 and timed_out["state"] == "failed"
        assert timed_out["error"]["code"] == "BOOTSTRAP_TIMEOUT"
        assert timed_out["retryable"] is False
        gate.set()
        await city.task
    asyncio.run(run())


def test_missing_operator_manifest_has_precise_core_failure():
    city, controller = bootstrap(Driver("absent"))
    async def run():
        result, code = await city.start()
        assert code == 202 and result["stage"] == "core"
        await city.task
        failed = await city.status()
        assert failed["state"] == "failed"
        assert failed["error"]["code"] == "CORE_PROVISIONING_NOT_CONFIGURED"
        assert controller.requests == []
    asyncio.run(run())


def test_healthy_infrastructure_starts_one_real_baseline_generation(monkeypatch):
    city, controller = bootstrap(Driver())
    monkeypatch.setattr("backend.onprem.runtime.bootstrap.ran_connected", lambda status: True)
    original_request = controller.request
    async def request(counts):
        await original_request(counts)
        controller.observed.update(status="established", registered=1, pduEstablished=1,
                                   trafficVerified=1)
    monkeypatch.setattr(controller, "request", request)
    city.submit_baseline = request
    async def run():
        accepted, code = await city.start()
        assert code == 202 and accepted["stage"] == "ue"
        await city.task
        done = await city.status()
        assert done["state"] == "ready"
        assert controller.requests == [{"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0}]
    asyncio.run(run())


def test_transient_gnb_association_loss_is_rechecked_without_second_request(monkeypatch):
    city, controller = bootstrap(Driver())
    controller.observed['ran_ok'] = True
    monkeypatch.setattr("backend.onprem.runtime.bootstrap.ran_connected", lambda status: status.get('ran_ok', False))
    original_request = controller.request
    async def request(counts):
        await original_request(counts)
        controller.observed.update(status="established", registered=1, pduEstablished=1,
                                   trafficVerified=1, ran_ok=False)
    sleeps = 0
    async def sleep(_seconds):
        nonlocal sleeps
        sleeps += 1
        controller.observed['ran_ok'] = True
    city.submit_baseline = request
    monkeypatch.setattr("backend.onprem.runtime.bootstrap.asyncio.sleep", sleep)
    async def run():
        accepted, code = await city.start()
        assert code == 202
        await city.task
        assert (await city.status())["state"] == "ready"
        assert controller.requests == [BASELINE]
        assert sleeps == 1
    asyncio.run(run())


def test_persistent_gnb_association_loss_hits_bounded_gnb_timeout(monkeypatch):
    city, controller = bootstrap(Driver())
    controller.observed['ran_ok'] = True
    monkeypatch.setattr("backend.onprem.runtime.bootstrap.ran_connected", lambda status: status.get('ran_ok', False))
    original_request = controller.request
    async def request(counts):
        await original_request(counts)
        controller.observed.update(status="established", registered=1, pduEstablished=1,
                                   trafficVerified=1, ran_ok=False)
    elapsed = [0.0]
    async def sleep(_seconds): elapsed[0] += 301
    city.submit_baseline = request
    monkeypatch.setattr("backend.onprem.runtime.bootstrap.asyncio.sleep", sleep)
    monkeypatch.setattr("backend.onprem.runtime.bootstrap.time.monotonic", lambda: elapsed[0])
    async def run():
        _, code = await city.start()
        assert code == 202
        await city.task
        failed = await city.status()
        assert failed["state"] == "failed" and failed["error"]["code"] == "GNB_ASSOCIATION_TIMEOUT"
        assert controller.requests == [BASELINE]
    asyncio.run(run())


def test_pinned_manifest_rejects_wrong_sha256(tmp_path):
    target = tmp_path / "runtime.yaml"
    target.write_text("kind: Deployment\n", encoding="utf-8")
    kubeconfig = tmp_path / "kubeconfig"
    kubeconfig.write_text("stub", encoding="utf-8")
    city, _ = bootstrap(Driver("absent"))
    city.environ = {**ENV, "CITYVERSE_CITY_BOOTSTRAP_MANIFEST": str(target),
                    "CITYVERSE_CITY_BOOTSTRAP_SHA256": "0" * 64, "KUBECONFIG": str(kubeconfig)}
    with pytest.raises(ValueError, match="SHA256"):
        city._pinned_manifest()


def test_operator_pinned_manifest_uses_stdin_only_for_empty_stack(tmp_path, monkeypatch):
    names = (*CORE_DEPLOYMENTS, *GNB_DEPLOYMENTS)
    documents = [{"kind": "Deployment", "metadata": {"name": name, "namespace": "free5gc-onprem"}}
                 for name in names]
    documents.append({"kind": "StatefulSet", "metadata": {"name": "mongodb", "namespace": "free5gc-onprem"}})
    raw = "\n---\n".join(json.dumps(item) for item in documents).encode()
    target = tmp_path / "runtime.yaml"
    target.write_bytes(raw)
    kubeconfig = tmp_path / "kubeconfig"
    kubeconfig.write_text("stub", encoding="utf-8")
    driver = Driver("absent")
    city, _ = bootstrap(driver)
    city.environ = {**ENV, "CITYVERSE_CITY_BOOTSTRAP_MANIFEST": str(target),
                    "CITYVERSE_CITY_BOOTSTRAP_SHA256": hashlib.sha256(raw).hexdigest(),
                    "KUBECONFIG": str(kubeconfig)}
    calls = []
    def run(command, **kwargs):
        calls.append((command, kwargs))
        return SimpleNamespace(returncode=0)
    monkeypatch.setattr("backend.onprem.runtime.bootstrap.subprocess.run", run)
    city._apply_absent_stack()
    assert calls[0][0][-3:] == ["apply", "-f", "-"]
    assert calls[0][1]["input"] == raw
    driver.state = "partial"
    with pytest.raises(Exception, match="operator reconciliation"):
        city._apply_absent_stack()
    assert len(calls) == 1


