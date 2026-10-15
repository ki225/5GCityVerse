import asyncio
import hashlib
import json
from types import SimpleNamespace

import pytest

from backend.onprem.agents import startup
from backend.onprem.agents.native_runtime import NativeAdaptiveRuntime
from backend.onprem.api import server
from backend.onprem.scenarios.capacity_promotion import PROMOTION_SCOPE, VerifiedCapacityGrant
from backend.onprem.scenarios.calibration import CalibrationAdmission
from backend.onprem.scenarios.round_runtime import NativeRoundCoordinator
from backend.onprem.scenarios.rounds import EVENT_SLICES, RoundConflict, RoundLedger
from backend.onprem.scenarios.workload_plan import PROFILE_ID
from backend.onprem.tests.test_onprem_round_lifecycle import native_configuration


class Driver:
    context = "cityverse"
    namespace = "free5gc-onprem"
    image = "registry/ue@sha256:" + "1" * 64
    init_image = "registry/init@sha256:" + "2" * 64

    def kubectl(self, *args):
        if args[:2] == ("get", "pods"):
            return {"items": [{"metadata": {"namespace": self.namespace},
                               "status": {"phase": "Running", "containerStatuses": [
                                   {"name": "upf", "ready": True,
                                    "imageID": "registry/upf@sha256:" + "4" * 64}]}}]}
        assert args[:2] == ("get", "deployment")
        return {"metadata": {"namespace": self.namespace},
                "spec": {"template": {"spec": {"containers": [
                    {"name": "upf", "image": "registry/upf@sha256:" + "4" * 64}]}}}}


def configuration(tmp_path):
    manifest = tmp_path / "manifest.json"
    manifest.write_bytes(b"receipt-manifest")
    cap = {"manifest": str(manifest),
           "manifestSha256": hashlib.sha256(manifest.read_bytes()).hexdigest(),
           "receiptsRoot": str(tmp_path)}
    qer = {"smfUrl": "http://smf:8000", "patchedImage": "registry/smf@sha256:" + "5" * 64,
           "smfService": "smf", "secretName": "smf-qer-actuator-token",
           "profiles": {"event-2mbps": {"ul": 2000, "dl": 2000}}}
    config = {"schemaVersion": "cityverse.adaptive-ai100-startup/v1",
              "capacity": cap, "qer": qer,
              "journalPath": str(tmp_path / "qer.db"), "memoryPath": str(tmp_path / "memory.db")}
    raw = json.dumps(config).encode()
    path = tmp_path / "ai100.json"
    path.write_bytes(raw)
    env = {"CITYVERSE_ONPREM_AI100_CONFIG_FILE": str(path),
           "CITYVERSE_ONPREM_AI100_CONFIG_SHA256": hashlib.sha256(raw).hexdigest(),
           "OPENAI_API_KEY": "test-key", "OPENAI_MODEL": "gpt-5.5"}
    return env, path


def test_unconfigured_server_keeps_ai_disabled():
    assert startup.load_adaptive_startup({}, Driver(), "registry/traffic@sha256:" + "3" * 64) == (None, None, None)


def test_unverified_ai_trial_pins_runtime_without_capacity_receipts(tmp_path):
    env, path = configuration(tmp_path)
    config = json.loads(path.read_bytes())
    config.pop("capacity")
    config["schemaVersion"] = "cityverse.adaptive-ai100-trial/v1"
    live = startup._runtime(Driver(), "registry/traffic@sha256:" + "3" * 64)
    config["runtimeSha256"] = hashlib.sha256(json.dumps(
        live, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    raw = json.dumps(config).encode()
    path.write_bytes(raw)
    env["CITYVERSE_ONPREM_AI100_CONFIG_SHA256"] = hashlib.sha256(raw).hexdigest()
    trial, reread, runtime = startup.load_adaptive_startup(
        env, Driver(), "registry/traffic@sha256:" + "3" * 64)
    assert trial == reread() == startup.UnverifiedAiTrial(config["runtimeSha256"])
    assert not hasattr(trial, "verified_max_ues")
    assert runtime.planner.client.model == "gpt-5.5"
    config["runtimeSha256"] = "0" * 64
    raw = json.dumps(config).encode()
    path.write_bytes(raw)
    env["CITYVERSE_ONPREM_AI100_CONFIG_SHA256"] = hashlib.sha256(raw).hexdigest()
    with pytest.raises(startup.AdaptiveStartupBlocked, match="runtime changed"):
        startup.load_adaptive_startup(env, Driver(), "registry/traffic@sha256:" + "3" * 64)


def test_trial_admission_rechecks_live_runtime_before_reservation(tmp_path):
    trial = startup.UnverifiedAiTrial("a" * 64)

    class Runtime:
        adapter = None

        def bind(self, _reader):
            self.adapter = object()

    ledger = RoundLedger(tmp_path / "trial-rounds.db")
    coordinator = NativeRoundCoordinator(
        ledger, object(), verified_max_ues=0, calibration=CalibrationAdmission(),
        capacity_grant=trial, capacity_grant_reader=lambda: None,
        adaptive_runtime=Runtime())
    assert coordinator.capabilities["verifiedMaxUes"] == 0
    assert coordinator.capabilities["capacityStatus"] == "unverified_ai_trial"
    assert coordinator.capabilities["admissionMaxUes"] == 100
    body = {"requestId": "trial-100", "baselineUes": 0,
            "events": dict.fromkeys(EVENT_SLICES, 20), "strategy": "ai"}
    with pytest.raises(RoundConflict, match="evidence changed"):
        asyncio.run(coordinator.start(body))
    assert ledger.current()["roundId"] is None


def test_receipt_capacity_is_rechecked_against_live_images(tmp_path, monkeypatch):
    env, _ = configuration(tmp_path)
    grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, "a" * 64, "b" * 64, "approval")
    inspected = []

    def verify(**kwargs):
        inspected.append(kwargs)
        return grant

    monkeypatch.setattr(startup, "verify_capacity_promotion", verify)
    ledger = SimpleNamespace(completed_snapshot=lambda _: {})
    origin_reads = []
    monkeypatch.setattr(startup, "_verify_ledger_receipts",
                        lambda _manifest, _reader, source: origin_reads.append(source))
    current, reread, runtime = startup.load_adaptive_startup(
        env, Driver(), "registry/traffic@sha256:" + "3" * 64, ledger)
    assert current == reread() == grant
    assert runtime.planner.client.model == "gpt-5.5"
    assert runtime.profiles == {"event-2mbps": {"ul": 2000, "dl": 2000}}
    assert len(inspected) == 2
    assert origin_reads == [ledger, ledger]
    actual = startup._runtime(Driver(), "registry/traffic@sha256:" + "3" * 64)
    digest = hashlib.sha256(json.dumps(actual, sort_keys=True,
                                      separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    assert inspected[0]["expected_runtime_fingerprint"] == digest


def test_configuration_pin_mismatch_blocks_before_provider_creation(tmp_path):
    env, path = configuration(tmp_path)
    path.write_bytes(b"{}")
    with pytest.raises(startup.AdaptiveStartupBlocked, match="pin mismatch"):
        startup.load_adaptive_startup(env, Driver(), "registry/traffic@sha256:" + "3" * 64)


def test_manifest_change_blocks_before_capacity_grant(tmp_path):
    env, _ = configuration(tmp_path)
    (tmp_path / "manifest.json").write_bytes(b"changed")
    with pytest.raises(startup.AdaptiveStartupBlocked, match="manifest pin mismatch"):
        startup.load_adaptive_startup(env, Driver(), "registry/traffic@sha256:" + "3" * 64)


def test_capacity_runtime_rejects_old_upf_pod_image():
    class OldPod(Driver):
        def kubectl(self, *args):
            result = super().kubectl(*args)
            if args[:2] == ("get", "pods"):
                result["items"][0]["status"]["containerStatuses"][0]["imageID"] = (
                    "registry/upf@sha256:" + "9" * 64)
            return result

    with pytest.raises(startup.AdaptiveStartupBlocked, match="pinned image"):
        startup._runtime(OldPod(), "registry/traffic@sha256:" + "3" * 64)


def test_capacity_runtime_accepts_slice_named_upf_containers():
    class SliceNamedPods(Driver):
        def kubectl(self, *args):
            result = super().kubectl(*args)
            slice_name = args[2].removeprefix("upf-") if args[:2] == ("get", "deployment") else (
                args[3].removeprefix("app.kubernetes.io/name=upf-")
                if args[:2] == ("get", "pods") else "")
            container = (result["spec"]["template"]["spec"]["containers"][0]
                         if args[:2] == ("get", "deployment") else
                         result["items"][0]["status"]["containerStatuses"][0])
            container["name"] = "upf-" + slice_name
            return result

    live = startup._runtime(SliceNamedPods(), "registry/traffic@sha256:" + "3" * 64)
    assert live["images"]["upf"] == "registry/upf@sha256:" + "4" * 64


def test_100_ue_ai_admission_rechecks_approval_before_reservation(tmp_path):
    grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, "a" * 64, "b" * 64, "approval")

    class Runtime:
        adapter = None

        def bind(self, _reader):
            self.adapter = object()

    ledger = RoundLedger(tmp_path / "rounds.db")
    coordinator = NativeRoundCoordinator(
        ledger, object(), verified_max_ues=100, capacity_grant=grant,
        capacity_grant_reader=lambda: None, adaptive_runtime=Runtime())
    body = {"requestId": "ai100", "baselineUes": 0,
            "events": dict.fromkeys(EVENT_SLICES, 20), "strategy": "ai"}
    with pytest.raises(RoundConflict, match="evidence changed"):
        asyncio.run(coordinator.start(body))
    assert ledger.current()["roundId"] is None


def test_server_injects_verified_ai100_dependencies(tmp_path, monkeypatch):
    native_configuration(tmp_path, monkeypatch)
    monkeypatch.setenv("CITYVERSE_ONPREM_COMMISSIONING_ENABLED", "false")
    monkeypatch.delenv("CITYVERSE_ONPREM_CANDIDATE_MAX_UES")
    monkeypatch.setenv("CITYVERSE_ONPREM_BATCH_TRAFFIC_ENABLED", "true")
    grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, "a" * 64, "b" * 64, "approval")

    class Runtime:
        adapter = None

        def bind(self, _reader):
            self.adapter = object()

    runtime = Runtime()
    monkeypatch.setattr(startup, "load_adaptive_startup",
                        lambda *_: (grant, lambda: grant, runtime))
    coordinator = asyncio.run(server.configured_round_coordinator())
    assert coordinator.verified_max_ues == 100
    assert coordinator.capabilities["aiPolicy"] is True
    assert coordinator.adaptive_runtime is runtime


@pytest.mark.parametrize("missing", ["reader", "noncallable_reader", "runtime"])
def test_server_rejects_incomplete_capacity_grant_before_coordinator(tmp_path, monkeypatch, missing):
    native_configuration(tmp_path, monkeypatch)
    monkeypatch.setenv("CITYVERSE_ONPREM_COMMISSIONING_ENABLED", "false")
    monkeypatch.delenv("CITYVERSE_ONPREM_CANDIDATE_MAX_UES")
    monkeypatch.setenv("CITYVERSE_ONPREM_BATCH_TRAFFIC_ENABLED", "true")
    grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, "a" * 64, "b" * 64, "approval")
    reader = None if missing == "reader" else object() if missing == "noncallable_reader" else lambda: grant
    runtime = None if missing == "runtime" else SimpleNamespace(adapter=object())
    monkeypatch.setattr(startup, "load_adaptive_startup", lambda *_: (grant, reader, runtime))
    monkeypatch.setattr(server, "NativeRoundCoordinator",
                        lambda *_args, **_kwargs: pytest.fail("Coordinator must not be constructed"))

    with pytest.raises(server.CapacityStartupBlocked, match="complete adaptive runtime"):
        asyncio.run(server.configured_round_coordinator())


def test_round_scoped_qer_request_is_journaled_before_acceptance(tmp_path):
    scope = {"roundId": "round-100", "generation": 7, "profileIds": ["event-2mbps"]}
    provider = SimpleNamespace(
        native=lambda _: {}, adapter=lambda *_: object(),
        commissioning_scope=lambda *_: scope,
        capability=lambda *_: {"verified": True, "proofId": "operator-approval"})
    runtime = NativeAdaptiveRuntime(
        planner=SimpleNamespace(plan=lambda _: {}), qer_provider=provider,
        profiles={"event-2mbps": {"ul": 2000, "dl": 2000}},
        journal_path=tmp_path / "qer.db", memory_path=tmp_path / "memory.db")
    snapshot = {"roundId": "round-100", "generation": 7, "actions": []}

    def add(item):
        snapshot["actions"].append(item)

    def finish(identifier, **changes):
        next(row for row in snapshot["actions"] if row["id"] == identifier).update(changes)

    coordinator = SimpleNamespace(ledger=SimpleNamespace(current=lambda: snapshot),
                                  _action=add, _finish_action=finish, _check_cancel=lambda: None)
    asyncio.run(runtime._await_commissioning(coordinator))
    assert snapshot["actions"][0]["scope"] == scope
    assert snapshot["actions"][0]["proofId"] == "operator-approval"
    assert snapshot["actions"][0]["accepted"] is True
