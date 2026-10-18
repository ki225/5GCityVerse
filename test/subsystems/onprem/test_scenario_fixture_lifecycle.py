"""Small offline call-order checks for the controlled QER lifecycle."""
import asyncio
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
from backend.onprem.validation.constrained import SCHEMA


class _Ledger:
    def __init__(self, snapshot, calls):
        self.snapshot = snapshot
        self.calls = calls

    def current(self):
        return self.snapshot

    def publish_batch_results(self, publication):
        self.calls.append("publication")


def _coordinator(snapshot, calls, runtime):
    coordinator = object.__new__(NativeRoundCoordinator)
    coordinator.ledger = _Ledger(snapshot, calls)
    coordinator.adaptive_runtime = runtime
    coordinator._cancel = asyncio.Event()
    coordinator.result_seconds = 0
    coordinator._action = lambda item: snapshot["actions"].append(item)

    def update(**patch):
        snapshot.update(patch)
        return snapshot

    def finish(action_id, **patch):
        item = next(item for item in snapshot["actions"] if item["id"] == action_id)
        item.update({key: value for key, value in patch.items() if key != "snapshot_patch"})
        snapshot.update(patch.get("snapshot_patch", {}))

    coordinator._update = update
    coordinator._finish_action = finish
    coordinator._record_execution_failure = lambda exc: (_ for _ in ()).throw(exc)
    return coordinator


def test_constrained_install_precedes_baseline_and_model_run(tmp_path):
    calls = []
    claim = {"schema": SCHEMA, "requestId": str(uuid4())}
    snapshot = {"roundId": str(uuid4()), "requestId": claim["requestId"],
                "strategy": "ai", "allocation": {"total": 100, "baselineUes": 0,
                    "events": {"concert": 100, "typhoon": 0, "accident": 0,
                               "medical": 0, "iot_surge": 0}}, "actions": [],
                "stage": "requested", "cleanupStatus": "pending"}

    class Runtime:
        journal_path = tmp_path / "unused-qer.db"
        fixture_config_sha256 = "a" * 64

        def claim_constrained(self, current):
            assert current is snapshot
            calls.append("claim")
            return claim

        def install_constrained(self, coordinator, published):
            assert published == claim
            assert snapshot["actions"][-1]["fixtureClaim"] == claim
            calls.append("install")

        async def run(self, coordinator):
            calls.append("model")
            return [], {"sealed": True}

    coordinator = _coordinator(snapshot, calls, Runtime())

    class Resources:
        async def request(self, counts):
            calls.append("allocation")
            return {"generation": 7}

    coordinator.resources = Resources()

    async def established():
        calls.append("established")

    async def measure(stage):
        calls.append(stage)
        return {"sealed": True}

    async def cleanup():
        calls.append("cleanup")

    coordinator._established = established
    coordinator._measure = measure
    coordinator._cleanup = cleanup
    asyncio.run(coordinator._execute(snapshot["roundId"]))
    assert calls.index("established") < calls.index("claim") < calls.index("install")
    assert calls.index("install") < calls.index("measuring_baseline") < calls.index("model")
    assert calls[-1] == "cleanup"


def test_model_cleanup_precedes_outer_fixture_restore_and_resource_release(tmp_path):
    calls = []
    claim = {"schema": SCHEMA, "requestId": str(uuid4())}
    snapshot = {"roundId": str(uuid4()), "requestId": claim["requestId"],
                "actions": [{"kind": "scenario_validation_track", "accepted": True,
                             "fixtureClaim": claim}], "errors": [],
                "stage": "measuring_result", "cleanupStatus": "pending"}

    class Runtime:
        def restore_constrained(self, coordinator, published):
            assert published == claim
            calls.append("restore")

    coordinator = _coordinator(snapshot, calls, Runtime())

    async def group_cleanup(current):
        calls.append("model-cleanup")

    class Resources:
        async def prepare_cleanup(self, current):
            calls.append("resource-cleanup")
            return False

    coordinator.resources = Resources()
    coordinator._cleanup_group_policy = group_cleanup
    coordinator._monotonic = lambda: 1
    coordinator.cleanup_timeout = 0
    coordinator.poll_seconds = 0
    asyncio.run(coordinator._cleanup())
    assert calls == ["model-cleanup", "restore", "resource-cleanup"]
    assert snapshot["cleanupStatus"] == "blocked"
