"""Offline SQLite/startup fixtures, never native maintenance evidence."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import json
from uuid import uuid4

import pytest

from backend.onprem.scenarios.rounds import RoundLedger, RoundConflict, maintenance_digest, maintenance_pending, EVENT_SLICES
from backend.onprem.runtime.kubeadm import TRAFFIC_IMAGE
from backend.onprem.scenarios.round_runtime import NativeRoundCoordinator
from backend.onprem.api import server as server


@pytest.fixture
def fixture(tmp_path):
    ledger = RoundLedger(tmp_path / "rounds.db")
    body = {"requestId": "test", "baselineUes": 1, "events": dict.fromkeys(EVENT_SLICES, 0), "strategy": "none"}
    snap = ledger.reserve(body, baseline_verified=True, capabilities={"start": True})
    aid, token, pod_uid = str(uuid4()), "a" * 32, str(uuid4())
    jobs = [{"receiver_pod": "n6-embb-aaaa-bbbb", "receiver_uid": pod_uid}]
    bindings = [{"supi": "imsi-208930100000001"}]
    snap = ledger.update(snap["roundId"], snap["sequence"], {"generation": 96, "stage": "cleaning",
        "executionOutcome": "failed", "cleanupStatus": "blocked", "errors": ["Original traffic failure"],
        "actions": [{"id": aid, "kind": "traffic_window", "mode": "batch", "token": token,
                     "jobs": jobs, "bindings": bindings, "cleanupVerified": False}]})
    drain = {"schema": "cityverse.native-helper-drain/v1", "roundId": snap["roundId"], "generation": 96,
             "graceful": True, "controllerDrained": True, "roundTaskDrained": True,
             "transportsDrained": True, "processExited": True, "observedAt": 100}
    old = {"context": "ctx", "namespace": "ns", "node": "node", "nodeBootId": str(uuid4()),
           "pod": jobs[0]["receiver_pod"], "podUid": pod_uid, "containerName": "traffic", "image": TRAFFIC_IMAGE,
           "oldContainerId": "containerd://" + "b" * 64, "oldPidNamespace": "pid:[123]",
           "oldPid": 42, "oldStartTicks": 99, "oldPid1": {"pid": 1, "comm": "sleep", "startTicks": 99},
           "bindingsDigest": maintenance_digest(bindings), "otherIdentitiesDigest": "c" * 64, "archiveDigest": "d" * 64}
    plan = {"schema": "cityverse.retired-epoch-plan/v1", "id": str(uuid4()), "roundId": snap["roundId"],
            "generation": 96, "actionId": aid, "token": token, "jobsDigest": maintenance_digest(jobs),
            "issuedAt": 100, "expiresAt": 200, "oldIdentity": old, "drainDigest": maintenance_digest(drain)}
    return ledger, body, plan, drain


def reserve(f):
    ledger, _, plan, drain = f
    return ledger.reserve_maintenance(plan, plan_sha256=maintenance_digest(plan), drain=drain, now=101)


def approval(f):
    _, _, p, _ = f
    return {**p["oldIdentity"], "roundId": p["roundId"], "generation": p["generation"],
            "actionId": p["actionId"], "token": p["token"], "reservationId": p["id"],
            "planDigest": maintenance_digest(p), "approvalId": str(uuid4()), "issuedAt": 102, "expiresAt": 202,
            "newContainerId": "containerd://" + "e" * 64}


def original_receipt(auth):
    value = {k: auth[k] for k in ("approvalId", "reservationId", "roundId", "generation", "actionId", "token",
                                  "oldContainerId", "newContainerId")}
    return {**value, "schema": "cityverse.retired-container-closure/v1", "approvalDigest": maintenance_digest(auth),
            "proofDigest": "f" * 64, "evidenceValidity": False}


def test_unresolved_blocks_generic_writes_complete_duplicate_start_and_restart(fixture):
    snap = reserve(fixture)
    ledger, body, plan, _ = fixture
    ledger = RoundLedger(ledger.path)
    assert maintenance_pending(ledger.current())
    with pytest.raises(RoundConflict):
        ledger.update(plan["roundId"], snap["sequence"], {"actions": []})
    with pytest.raises(RoundConflict):
        ledger.reserve(body, baseline_verified=True, capabilities={"start": True})
    with pytest.raises(RoundConflict):
        ledger.complete(plan["roundId"], snap["sequence"], dict.fromkeys(
            ["trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent"], True))
    assert ledger.current()["errors"] == ["Original traffic failure"]


@pytest.mark.parametrize("change", ["expired", "future", "drain", "jobs", "bindings", "new", "foreign"])
def test_reservation_rejects_bad_immutable_plan(fixture, change):
    ledger, _, plan, drain = fixture
    if change == "expired": plan["expiresAt"] = 101
    if change == "future": plan["issuedAt"] = 102
    if change == "drain": drain["transportsDrained"] = False; plan["drainDigest"] = maintenance_digest(drain)
    if change == "jobs": plan["jobsDigest"] = "e" * 64
    if change == "bindings": plan["oldIdentity"]["bindingsDigest"] = "e" * 64
    if change == "new": plan["oldIdentity"]["newContainerId"] = "f" * 64
    if change == "foreign": plan["actionId"] = str(uuid4())
    with pytest.raises(RoundConflict): reserve(fixture)
    assert not maintenance_pending(ledger.current())


def test_concurrent_claim_exactly_once_and_lost_ack_stays_blocked(fixture):
    reserve(fixture)
    ledger, _, plan, _ = fixture
    auth = approval(fixture)
    def claim():
        try:
            RoundLedger(ledger.path).claim_maintenance(auth, authorization_sha256=maintenance_digest(auth),
                                                      original_receipt=original_receipt(auth), now=103)
            return True
        except RoundConflict: return False
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(lambda _: claim(), range(2))) == [False, True]
    ledger.mark_maintenance_unknown(plan["roundId"], 96, plan["actionId"], plan["token"], now=104)
    assert maintenance_pending(RoundLedger(ledger.path).current())
    assert not claim()


def test_old_plan_cannot_be_replaced_and_ack_does_not_complete_round(fixture):
    reserve(fixture)
    ledger, _, plan, _ = fixture
    original = deepcopy(plan)
    plan["id"] = str(uuid4())
    with pytest.raises(RoundConflict): reserve(fixture)
    plan.update(original)
    auth = approval(fixture)
    ledger.claim_maintenance(auth, authorization_sha256=maintenance_digest(auth), original_receipt=original_receipt(auth), now=103)
    receipt = {"reservationId": plan["id"], "planDigest": maintenance_digest(plan),
               "approvalDigest": maintenance_digest(auth), "actionId": plan["actionId"], "token": plan["token"],
               "evidenceValidity": False, "closedReadbackVerified": True, "observedAt": 104,
               "originalReceipt": original_receipt(auth)}
    with pytest.raises(RoundConflict):
        ledger.acknowledge_maintenance(plan["roundId"], 96, plan["actionId"], plan["token"], receipt=receipt, now=120)
    snap = ledger.acknowledge_maintenance(plan["roundId"], 96, plan["actionId"], plan["token"], receipt=receipt, now=105)
    assert not maintenance_pending(snap)
    assert snap["stage"] == "cleaning" and snap["executionOutcome"] == "failed"
    with pytest.raises(RoundConflict): ledger.update(plan["roundId"], snap["sequence"], {"actions": []})


def test_runtime_cancel_start_recover_have_no_side_effects(fixture):
    reserve(fixture)
    ledger, body, plan, _ = fixture
    coordinator = NativeRoundCoordinator(ledger, object())
    async def run():
        for call in (lambda: coordinator.start(body), lambda: coordinator.cancel(plan["roundId"]), coordinator.recover):
            with pytest.raises(RoundConflict): await call()
        assert coordinator._task is None
        assert (await coordinator.snapshot())["capabilities"]["start"] is False
    asyncio.run(run())


def test_startup_existing_quarantine_skips_controller_recovery_and_shutdown_cleanup(fixture, monkeypatch):
    reserve(fixture)
    events = []
    class Controller:
        driver = None
        def acquire(self): events.append("acquire")
        def release(self): events.append("release")
        async def run(self, *a, **k): pytest.fail("maintenance must not run controller")
    async def load(): pass
    async def configured(): pytest.fail("maintenance must not construct recovery resources")
    monkeypatch.setattr(server, "round_ledger", fixture[0])
    monkeypatch.setattr(server, "ue_controller", Controller())
    monkeypatch.setattr(server.service.state, "load", load)
    monkeypatch.setattr(server.service, "tasks", set())
    monkeypatch.setattr(server, "configured_round_coordinator", configured)
    async def run():
        async with server.lifespan(server.app):
            assert events == ["acquire"]
            assert server.application_maintenance
    asyncio.run(run())
    assert events == ["acquire", "release"]
    assert fixture[0].current()["errors"] == ["Original traffic failure"]


def test_startup_requires_explicit_canonical_drain_receipt(fixture, monkeypatch, tmp_path):
    ledger, _, plan, drain = fixture
    monkeypatch.setattr(server, "round_ledger", ledger)
    monkeypatch.setenv("CITYVERSE_ONPREM_MAINTENANCE_ENABLED", "true")
    with pytest.raises(server.RoundRuntimeBlocked): server.load_maintenance_startup()
    for kind, value in (("PLAN", plan), ("DRAIN", drain)):
        path = tmp_path / (kind + ".json")
        path.write_text(json.dumps(value, sort_keys=True, separators=(",", ":")))
        monkeypatch.setenv("CITYVERSE_ONPREM_MAINTENANCE_" + kind + "_FILE", str(path))
        monkeypatch.setenv("CITYVERSE_ONPREM_MAINTENANCE_" + kind + "_SHA256", maintenance_digest(value))
    monkeypatch.setattr(server.time, "time", lambda: 101)
    assert server.load_maintenance_startup() is True
    assert maintenance_pending(ledger.current())


@pytest.mark.parametrize("field,value", [("oldPid", True), ("oldStartTicks", 1.5),
    ("oldContainerId", "containerd://latest"), ("oldPidNamespace", "pid:[0]"),
    ("podUid", "not-a-uid"), ("nodeBootId", "unknown"),
    ("oldPid1", {"pid": True, "comm": "sleep", "startTicks": 1}),
    ("oldPid1", {"pid": 1, "comm": {"x": 1}, "startTicks": 1})])
def test_invalid_original_identity_never_reserves(fixture, field, value):
    fixture[2]["oldIdentity"][field] = value
    with pytest.raises(RoundConflict): reserve(fixture)


@pytest.mark.parametrize("generation", [True, 96.0, "96", 0])
def test_generation_requires_exact_integer(fixture, generation):
    fixture[2]["generation"] = generation
    fixture[3]["generation"] = generation
    fixture[2]["drainDigest"] = maintenance_digest(fixture[3])
    with pytest.raises(RoundConflict): reserve(fixture)


def test_unknown_reconcile_preserves_original_receipt_after_authorization_expiry(fixture):
    reserve(fixture)
    ledger, _, plan, _ = fixture
    auth = approval(fixture)
    original = original_receipt(auth)
    ledger.claim_maintenance(auth, authorization_sha256=maintenance_digest(auth), original_receipt=original, now=103)
    ledger.mark_maintenance_unknown(plan["roundId"], 96, plan["actionId"], plan["token"], now=104)
    readback = {"reservationId": plan["id"], "planDigest": maintenance_digest(plan),
                "approvalDigest": maintenance_digest(auth), "actionId": plan["actionId"], "token": plan["token"],
                "evidenceValidity": False, "closedReadbackVerified": True, "observedAt": 300,
                "originalReceipt": {**original, "proofDigest": "0" * 64}}
    with pytest.raises(RoundConflict):
        ledger.acknowledge_maintenance(plan["roundId"], 96, plan["actionId"], plan["token"], receipt=readback, now=301)
    readback["originalReceipt"] = original
    snap = ledger.acknowledge_maintenance(plan["roundId"], 96, plan["actionId"], plan["token"], receipt=readback, now=301)
    assert snap["actions"][0]["maintenance"]["originalReceipt"] == original
    assert snap["executionOutcome"] == "failed" and snap["cleanupStatus"] == "blocked"


def test_invalid_startup_releases_fence_without_starting_controller(fixture, monkeypatch):
    events = []
    class Controller:
        driver = None
        def acquire(self): events.append("acquire")
        def release(self): events.append("release")
        async def run(self, *a, **kw): pytest.fail("must not start")
    async def load(): pass
    monkeypatch.setattr(server, "ue_controller", Controller())
    monkeypatch.setattr(server, "round_ledger", fixture[0])
    monkeypatch.setattr(server.service.state, "load", load)
    monkeypatch.setattr(server.service, "tasks", set())
    monkeypatch.setenv("CITYVERSE_ONPREM_MAINTENANCE_ENABLED", "true")
    async def run():
        with pytest.raises(server.RoundRuntimeBlocked):
            async with server.lifespan(server.app): pytest.fail("invalid startup cannot serve")
    asyncio.run(run())
    assert events == ["acquire", "release"]


def test_all_ue_writes_blocked_even_zero(fixture, monkeypatch):
    from starlette.requests import Request
    reserve(fixture)
    monkeypatch.setattr(server, "round_ledger", fixture[0])
    monkeypatch.setattr(server, "application_admission_lock", asyncio.Lock())
    async def receive():
        return {"type": "http.request", "body": json.dumps(dict.fromkeys(("embb", "urllc", "mmtc", "v2x"), 0)).encode()}
    request = Request({"type": "http", "method": "POST", "path": "/api/onprem/ue", "headers": []}, receive)
    response = asyncio.run(server.ue_desired(request))
    assert response.status_code == 409 and b"MAINTENANCE_UNRESOLVED" in response.body
