"""The adaptive bridge must use only owned native receiver and offered-load evidence."""
import asyncio
from copy import deepcopy
import time
from types import SimpleNamespace

import pytest

from backend.onprem.agents.contracts import AgentLoopBlocked
from backend.onprem.agents.native_observation import commissioned_candidates, native_observation
from backend.onprem.agents.native_runtime import _NativeObserver
from backend.onprem.scenarios.contracts import EVENT_SLICES


def native_snapshot():
    owners, measurements, offered = [], [], {}
    for event, slice_name in EVENT_SLICES.items():
        for index in range(2):
            supi = f"imsi-{len(owners) + 1:015d}"
            owners.append({"supi": supi, "scenario": event, "slice": slice_name,
                           "sessionId": "session-" + supi, "upfEpoch": "epoch-1"})
            measurements.append({"supi": supi, "source": "receiver", "roundId": "round-1",
                                 "generation": 7, "sessionId": "session-" + supi,
                                 "upfEpoch": "epoch-1", "receivedUplinkMbps": 0.08,
                                 "receivedDownlinkMbps": 0.07, "rttMs": 4, "lossPercent": 0})
            offered[supi] = 100
    return {"roundId": "round-1", "generation": 7, "sequence": 9,
            "stage": "measuring_baseline", "observedAt": "2026-10-13T00:00:00Z",
            "perUe": owners, "measurements": measurements,
            "actions": [{"id": "window-1", "kind": "traffic_window", "stage": "measuring_baseline",
                         "accepted": True, "cleanupVerified": True, "offeredBySupi": offered}]}


def test_native_observation_joins_exact_receiver_and_owned_offered_load():
    original = native_snapshot()
    observed = native_observation(original)
    assert len(observed["perUe"]) == 10
    assert observed["network"] == {"throughputMbps": pytest.approx(1.5), "activePduSessions": 10}
    assert observed["perUe"][0]["offeredUplinkMbps"] == .1
    assert observed["perUe"][0]["eventId"] == original["perUe"][0]["scenario"]
    assert observed["_actuatorSnapshot"]["perUe"] == original["perUe"]
    assert observed["observedAt"] == original["observedAt"]
    candidates = commissioned_candidates(observed, ("profile-a",))
    assert len(candidates) == 5
    assert all(len(row["treatmentSupis"]) == len(row["holdoutSupis"]) == 1
               for row in candidates)


@pytest.mark.parametrize("damage", [
    lambda value: value["measurements"].pop(),
    lambda value: value["measurements"][0].update(sessionId="other"),
    lambda value: value["actions"][0].update(accepted=False),
    lambda value: value["actions"][0]["offeredBySupi"].pop(next(iter(value["actions"][0]["offeredBySupi"]))),
])
def test_native_observation_rejects_incomplete_or_foreign_evidence(damage):
    snapshot = deepcopy(native_snapshot())
    damage(snapshot)
    with pytest.raises(AgentLoopBlocked):
        native_observation(snapshot)


def test_commissioned_candidates_rejects_unbounded_profile_set():
    observed = native_observation(native_snapshot())
    with pytest.raises(AgentLoopBlocked):
        commissioned_candidates(observed, tuple(f"p{i}" for i in range(4)))


def test_commissioned_candidates_accepts_single_active_event():
    snapshot = native_snapshot()
    event = next(iter(EVENT_SLICES))
    snapshot["perUe"] = [row for row in snapshot["perUe"] if row["scenario"] == event]
    keep = {row["supi"] for row in snapshot["perUe"]}
    snapshot["measurements"] = [row for row in snapshot["measurements"] if row["supi"] in keep]
    snapshot["actions"][0]["offeredBySupi"] = {
        supi: rate for supi, rate in snapshot["actions"][0]["offeredBySupi"].items() if supi in keep}
    candidates = commissioned_candidates(native_observation(snapshot), ("profile-a",))
    assert len(candidates) == 1
    assert candidates[0]["eventId"] == event


def test_worker_observer_schedules_fresh_measurement_on_coordinator_loop():
    state = native_snapshot()
    calls = []

    async def measure(stage):
        calls.append(stage)
        state["stage"] = stage
        state["sequence"] += 1
        state["actions"][-1]["stage"] = stage
        return {"roundId": state["roundId"], "sequence": state["sequence"]}

    coordinator = SimpleNamespace(
        ledger=SimpleNamespace(current=lambda: deepcopy(state)),
        _measure=measure, _check_cancel=lambda: None)

    async def exercise():
        observer = _NativeObserver(coordinator, asyncio.get_running_loop(),
                                   deadline=time.monotonic() + 10, max_result_windows=1)
        first = await asyncio.to_thread(observer.read)
        second = await asyncio.to_thread(observer.read)
        ended = await asyncio.to_thread(observer.read)
        return observer, first, second, ended

    observer, first, second, ended = asyncio.run(exercise())
    assert first["stage"] == "measuring_baseline"
    assert second["stage"] == "measuring_result"
    assert second["sequence"] > first["sequence"]
    assert calls == ["measuring_result"]
    assert observer.publication["sequence"] == second["sequence"]
    assert ended == {"scenarioActive": False}
