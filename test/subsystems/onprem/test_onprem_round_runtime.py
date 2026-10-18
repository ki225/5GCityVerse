"""Offline lifecycle/identity tests; not native capability or E2E evidence."""
import asyncio
from copy import deepcopy
import time
from types import SimpleNamespace

import pytest

from backend.onprem.scenarios.contracts import EVENT_SLICES, RoundConflict
from backend.onprem.storage.rounds import RoundLedger
from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
from backend.onprem.runtime.round_resources import NativeRoundResources, action, native_window_reason, validate_window
from backend.onprem.runtime.errors import RoundRuntimeBlocked
from backend.onprem.runtime.ue import SLICES, allocate, timestamp
from test.subsystems.onprem.native_round_fixtures import rendered_n6_pods
from backend.onprem.runtime.round_resources import safe_reason
from backend.onprem.capacity.admission import CalibrationAdmission
from backend.onprem.scenarios import coordinator as round_runtime_module
from backend.onprem.policy.errors import PolicyBlocked
from backend.onprem.traffic.capability import ReceiverWindowBlocked, receiver_window_diagnostic


def ran_zero(now=None):
    at = timestamp(time.time() if now is None else now)
    return {"source": "native-gnb-nr-cli-ue-count", "scope": "four-kubeadm-gnb-pods",
            "observedAt": at,
            "readouts": {name: {"pod": "gnb-" + name + "-replica", "uid": "uid-gnb-" + name,
                                "container": "gnb-" + name,
                                "containerID": "containerd://" + str(i + 1) * 64,
                                "restartCount": 0, "node": "UERANSIM-gnb-" + name,
                                "ueCount": 0, "observedAt": at}
                         for i, name in enumerate(SLICES)}}


def test_safe_batch_validation_reason_exposes_only_allowlisted_code():
    assert safe_reason(PolicyBlocked("Invalid batch native UPF epoch")) == "PolicyBlocked [batch.native_upf_epoch_invalid]"
    assert safe_reason(PolicyBlocked("Receiver worker failed before readiness")) == "PolicyBlocked [batch.receiver_readiness_failed]"


def test_shard_receipt_uses_35_second_post_cleanup_freshness_budget_only():
    job = {"binding": {"supi": "imsi-001"}, "direction": "ul", "receiver_uid": "uid-1",
           "endpoint": "10.0.0.1", "port": 5201, "duration": 17, "offered_mbps": 0.1}
    report = {"source": "native-iperf3-receiver", "binding": job["binding"],
              "direction": "ul", "receiverPodUid": "uid-1", "endpoint": "10.0.0.1",
              "port": 5201, "durationSeconds": 17, "offeredTargetMbps": 0.1,
              "startedAt": 100.0, "finishedAt": 117.0, "receivedMbps": 0.09,
              "offeredObservedMbps": 0.1, "receivedBytes": 1000,
              "packets": 10, "lostPackets": 0}
    with pytest.raises(RoundRuntimeBlocked, match="Receiver window is stale"):
        validate_window(job, report, now=148.0)
    validate_window(job, report, now=148.0, maximum_age=35)
    with pytest.raises(RoundRuntimeBlocked, match="Receiver window is stale"):
        validate_window(job, report, now=152.1, maximum_age=35)


@pytest.mark.parametrize('code', [
    'batch.receiver_socket_identity_mismatch', 'batch.client_socket_identity_mismatch',
    'batch.iperf_cookie_mismatch', 'batch.worker_failed', 'batch.worker_result_invalid',
    'batch.worker_timestamp_invalid', 'batch.receiver_timestamp_invalid',
    'batch.native_binding_changed', 'batch.cleanup_unverified', 'batch.window_unverified',
    'batch.offered_load_mismatch', 'batch.receiver_readiness_failed', 'batch.failure_persistence_failed',
])
def test_only_explicit_source_codes_are_reported_without_exception_text(code):
    exc = PolicyBlocked('remote stderr or credential must not escape')
    exc.code = code
    assert safe_reason(exc) == 'PolicyBlocked [' + code + ']'


@pytest.mark.parametrize("message", ["secret-key-value", "https://callback/notifications/token", "stderr: credential=value",
    "Invalid batch native UPF epoch token=secret", "Invalid batch native UPF epoch\nsecret"])
def test_safe_batch_reason_never_echoes_remote_or_suffix_data(message):
    assert safe_reason(PolicyBlocked(message)) == "PolicyBlocked"
    assert safe_reason(RuntimeError(message)) == "RuntimeError"


def request(n=1, key="request-1", strategy="none"):
    return {"requestId": key, "baselineUes": n, "events": dict.fromkeys(EVENT_SLICES, 0), "strategy": strategy}


class Resources:
    concurrency = 2

    def __init__(self):
        self.generation = {"generation": 10, "desired": dict.fromkeys(SLICES, 0)}
        self.requests, self.samples = [], []
        self.clean, self.release, self.fail_sample = True, True, False
        self.block_sample = None
        self.status_override = None

    async def baseline(self):
        return self.clean

    async def prepare_cleanup(self, snapshot):
        return True

    async def request(self, counts):
        self.requests.append(counts)
        self.generation = {"generation": self.generation["generation"] + 1, "desired": counts}
        return {"generation": self.generation["generation"]}

    def current_generation(self):
        return self.generation

    def status(self):
        if self.status_override:
            return self.status_override
        gen = self.generation["generation"]
        rows = [{**row, "generation": gen, "registered": True, "pduEstablished": True,
                 "trafficVerified": True, "ip": "10.101.0." + str(i + 1), "sessionId": "1",
                 "podUid": "ue-uid", "interface": "uesimtun" + str(i), "upf": "upf-" + row["slice"]}
                for i, row in enumerate(allocate(self.generation["desired"]))]
        return {"generation": gen, "status": "established", "observedAt": timestamp(),
                "stableSince": timestamp(time.time() - 61), "perUe": rows,
                **dict.fromkeys(("allocated", "registered", "pduEstablished", "trafficVerified"), len(rows))}

    async def traffic_jobs(self, snapshot):
        return [{"binding": {**row, "ip": row["ueIp"], "generation": snapshot["generation"]},
                 "direction": direction, "receiver_uid": "n6-uid", "endpoint": "10.201.0.1",
                 "port": 20000 + i * 2 + int(direction == "dl"), "duration": 5, "offered_mbps": 1}
                for i, row in enumerate(snapshot["perUe"]) for direction in ("ul", "dl")]

    async def sample(self, job):
        self.samples.append(job)
        if self.block_sample:
            await self.block_sample.wait()
        if self.fail_sample:
            raise RuntimeError("receiver failed")
        return window(job)

    async def release_proof(self, snapshot):
        return {**dict.fromkeys(("trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent"), self.release),
                "observedAt": timestamp(), "globalSmfInventoryComplete": False, "scope": "known-round"}


class PersistentFleetResources(Resources):
    def reusable_generation(self, counts):
        if not any(self.generation["desired"].values()):
            return None
        if self.generation["desired"] != counts:
            raise RoundRuntimeBlocked("Existing UE fleet allocation is incompatible with the requested slices")
        return self.generation

    async def round_release_proof(self, snapshot):
        return {"trafficStopped": True, "policiesAbsent": True, "rulesRestored": True,
                "ueLeaseReleased": True, "fleetPreserved": True,
                "uesReleased": False, "podsAbsent": False,
                "generation": snapshot["generation"], "observedAt": timestamp(),
                "scope": "round-resources-only"}


class DeadlineClock:
    """Advance timeout polls deterministically, independent of SQLite fsync/load."""
    def __init__(self):
        self.value = 0.0

    def __call__(self):
        self.value += 0.01
        return self.value


def coordinator(tmp_path, resources=None, **kwargs):
    kwargs.setdefault("monotonic", DeadlineClock())
    return NativeRoundCoordinator(RoundLedger(tmp_path / "rounds.db"), resources or Resources(),
                                  poll_seconds=0.001, cleanup_timeout=0.3,
                                  result_seconds=0, **kwargs)


@pytest.mark.parametrize("outcome", ["passed", "failed"])
@pytest.mark.parametrize("raise_error", [False, True])
def test_group_qer_cleanup_blocks_release_then_recovers_after_restart(tmp_path, outcome, raise_error):
    class GroupAdapter:
        def __init__(self):
            self.calls = 0
            self.restored = False
            self.raise_error = raise_error

        def cleanup(self, round_id):
            self.calls += 1
            if self.raise_error:
                raise TimeoutError("remote response may contain credentials")
            return {"roundId": round_id, "cleanupVerified": self.restored,
                    "actions": [{"id": "group-owned", "state": "restored" if self.restored else "quarantined"}]}

    async def run():
        adapter = GroupAdapter()
        resources = Resources()
        first = coordinator(tmp_path, resources, group_adapter=adapter)
        reserved = first.ledger.reserve(request(0, strategy="ai"), baseline_verified=True,
            capabilities={"start": True, "aiPolicy": True})
        planned = action("group_policy_plan", candidateId="candidate", policyActionId="group-owned")
        first.ledger.update(reserved["roundId"], reserved["sequence"],
                            {"actions": [planned], "executionOutcome": outcome})
        await first._cleanup()
        blocked = first.ledger.current()
        assert blocked["cleanupStatus"] == "blocked" and blocked["stage"] == "cleaning"
        cleanup = next(a for a in blocked["actions"] if a["kind"] == "group_policy_cleanup")
        assert cleanup["reconciliationRequired"] is True and cleanup["cleanupVerified"] is False
        assert resources.requests == [] and adapter.calls == 1
        adapter.restored = True
        adapter.raise_error = False
        restarted = coordinator(tmp_path, resources, group_adapter=adapter)
        await restarted.recover()
        await restarted.wait()
        finished = restarted.ledger.current()
        cleanup = next(a for a in finished["actions"] if a["kind"] == "group_policy_cleanup")
        assert adapter.calls == 2 and cleanup["reconciliationRequired"] is False
        assert cleanup["cleanupVerified"] is True and finished["cleanupStatus"] == "verified"

    asyncio.run(run())


def test_group_qer_plan_without_adapter_quarantines_cleanup(tmp_path):
    async def run():
        worker = coordinator(tmp_path)
        reserved = worker.ledger.reserve(request(0, strategy="ai"), baseline_verified=True,
            capabilities={"start": True, "aiPolicy": True})
        planned = action("group_policy_plan", candidateId="candidate")
        worker.ledger.update(reserved["roundId"], reserved["sequence"],
                             {"actions": [planned], "executionOutcome": "failed"})
        await worker._cleanup()
        blocked = worker.ledger.current()
        cleanup = next(a for a in blocked["actions"] if a["kind"] == "group_policy_cleanup")
        assert blocked["cleanupStatus"] == "blocked"
        assert cleanup["reconciliationRequired"] is True and cleanup["cleanupState"] == "quarantined"

    asyncio.run(run())


@pytest.mark.parametrize("receipt_id", ["group-owned", None])
def test_group_installation_uses_adapter_receipt_id_and_rejects_missing_id(tmp_path, monkeypatch, receipt_id):
    class Oracle:
        def evaluate(self, *_args, **_kwargs):
            return {"effectThresholds": {"minimumImprovementPercent": 5}}

        def mix(self, _mix_id):
            return {"mixId": "mix",
                    "candidates": [{"id": "candidate", "event": "concert", "profileId": "profile"}],
                    "objectives": {"concert": {"metric": "receivedUplinkMbps"}}}

        def partition(self, *_args):
            return {"treatmentSupis": ["imsi-1"], "holdoutSupis": ["imsi-2"]}

    class Planner:
        def plan(self, snapshot, _candidates):
            return {"decision": {"snapshot": {"identity": snapshot["roundId"]},
                    "candidateId": "candidate", "rationale": "Observed deficit"},
                    "model": "gpt-5.5", "responseId": "response-1", "status": "proposed"}

    class Adapter:
        def execute(self, snapshot, **_kwargs):
            return {"id": receipt_id, "roundId": snapshot["roundId"],
                    "state": "installed", "installed": True}

    async def run():
        worker = coordinator(tmp_path)
        reserved = worker.ledger.reserve(request(0, strategy="ai"), baseline_verified=True,
            capabilities={"start": True, "aiPolicy": True})
        worker.group_oracle, worker.group_ai_planner, worker.group_adapter = Oracle(), Planner(), Adapter()
        worker._group_ai_snapshot = lambda snapshot: ({
            "roundId": snapshot["roundId"], "generation": snapshot["generation"],
            "sequence": snapshot["sequence"], "policyRevision": snapshot["policyRevision"],
            "frozenOracle": {"mixId": "mix"},
            "eventGroups": [{"eventId": "concert", "supis": ["imsi-1", "imsi-2"]}]}, [])
        monkeypatch.setattr(round_runtime_module, "validate_oracle_decision", lambda *_: None)
        if receipt_id is None:
            with pytest.raises(PolicyBlocked, match="installation is incomplete"):
                await worker._apply_group_policy(reserved)
        else:
            await worker._apply_group_policy(reserved)
            planned = next(a for a in worker.ledger.current()["actions"] if a["kind"] == "group_policy_plan")
            assert planned["policyActionId"] == receipt_id

    asyncio.run(run())


@pytest.mark.parametrize("planned_id,restored_id", [("group-owned", "unrelated"), (None, "group-owned")])
def test_group_cleanup_rejects_unrelated_or_unlinked_restored_action(tmp_path, planned_id, restored_id):
    class Adapter:
        def cleanup(self, round_id):
            return {"roundId": round_id, "cleanupVerified": True,
                    "actions": [{"id": restored_id, "state": "restored"}]}

    async def run():
        resources = Resources()
        worker = coordinator(tmp_path, resources, group_adapter=Adapter())
        reserved = worker.ledger.reserve(request(0, strategy="ai"), baseline_verified=True,
            capabilities={"start": True, "aiPolicy": True})
        planned = action("group_policy_plan", candidateId="candidate", policyActionId=planned_id)
        worker.ledger.update(reserved["roundId"], reserved["sequence"],
                             {"actions": [planned], "executionOutcome": "failed"})
        await worker._cleanup()
        current = worker.ledger.current()
        cleanup = next(a for a in current["actions"] if a["kind"] == "group_policy_cleanup")
        assert current["stage"] == "cleaning" and current["cleanupStatus"] == "blocked"
        assert cleanup["reconciliationRequired"] is True and cleanup["cleanupVerified"] is False
        assert resources.requests == []

    asyncio.run(run())


@pytest.mark.parametrize("exception_type, expected", [
    (TimeoutError, "TimeoutError"), (ValueError, "ValueError"),
    (PolicyBlocked, "PolicyBlocked"), (RoundRuntimeBlocked, "RoundRuntimeBlocked"),
    (type("credential-in-class-name", (TimeoutError,), {}), "UnknownError"),
])
def test_baseline_failure_logs_only_fixed_phase_and_safe_type(tmp_path, caplog, exception_type, expected):
    async def run():
        resources = Resources()
        async def unavailable():
            raise exception_type("secret-key callback-token remote-body")
        resources.baseline = unavailable
        worker = coordinator(tmp_path, resources)
        before = worker.ledger.current()
        with caplog.at_level("WARNING", logger="backend.onprem.scenarios.coordinator"):
            with pytest.raises(RoundConflict) as caught:
                await worker.start(request())
        assert str(caught.value) == "Fresh known-scope resource baseline is unavailable"
        assert caught.value.__suppress_context__ is True
        assert worker.ledger.current() == before
        assert resources.requests == [] and worker._task is None
        records = [record for record in caplog.records if record.name == "backend.onprem.scenarios.coordinator"]
        assert len(records) == 1
        assert records[0].getMessage() == (
            "Native admission blocked phase=resource_baseline subphase=native_scope "
            "reasonCode=blocked errorType=" + expected)
        assert records[0].exc_info is None and records[0].stack_info is None
        assert "secret" not in caplog.text and "callback-token" not in caplog.text
        assert "remote-body" not in caplog.text and "credential-in-class-name" not in caplog.text
    asyncio.run(run())


def test_pre_reserve_retries_only_stale_resident_identity_without_reserving(tmp_path, monkeypatch):
    async def run():
        resources = Resources()
        resources.generation['desired'] = {'embb': 1, 'urllc': 0, 'mmtc': 0, 'v2x': 0}
        calls = []
        def lease(counts):
            calls.append(counts)
            if len(calls) == 1:
                raise RoundRuntimeBlocked('Existing UE fleet lacks fresh identity, registration or PDU proof')
            return {'generation': 10, 'counts': counts}
        resources.lease_generation = lease
        worker = coordinator(tmp_path, resources)
        async def no_sleep(_seconds):
            return None
        monkeypatch.setattr(asyncio, 'sleep', no_sleep)
        before = worker.ledger.current()
        lease_result, clean, _, _, _ = await worker._pre_reserve_baseline(request(), 1, before)
        assert clean is True and lease_result['generation'] == 10 and len(calls) == 2
        assert worker.ledger.current() == before and resources.requests == []
    asyncio.run(run())


def test_pre_reserve_stale_retry_fails_closed_on_generation_drift(tmp_path):
    async def run():
        resources = Resources()
        resources.generation['desired'] = {'embb': 1, 'urllc': 0, 'mmtc': 0, 'v2x': 0}
        def drift(_counts):
            resources.generation = {**resources.generation, 'generation': 11}
            raise RoundRuntimeBlocked('Existing UE fleet lacks fresh identity, registration or PDU proof')
        resources.lease_generation = drift
        worker = coordinator(tmp_path, resources)
        before = worker.ledger.current()
        with pytest.raises(RoundRuntimeBlocked, match='fence changed'):
            await worker._pre_reserve_baseline(request(), 1, before)
        assert worker.ledger.current() == before and resources.requests == []
    asyncio.run(run())


def test_pre_reserve_does_not_retry_n6_or_other_scope_failure(tmp_path):
    async def run():
        resources = Resources()
        resources.generation['desired'] = {'embb': 1, 'urllc': 0, 'mmtc': 0, 'v2x': 0}
        calls = []
        def unsafe(_counts):
            calls.append(True)
            raise RoundRuntimeBlocked('Every slice requires exactly one native N6 receiver')
        resources.lease_generation = unsafe
        worker = coordinator(tmp_path, resources)
        before = worker.ledger.current()
        with pytest.raises(RoundRuntimeBlocked, match='N6 receiver'):
            await worker._pre_reserve_baseline(request(), 1, before)
        assert len(calls) == 1 and worker.ledger.current() == before
    asyncio.run(run())


def test_pre_reserve_freshness_timeout_reports_fixed_reason_without_reservation(tmp_path, caplog):
    async def run():
        resources = Resources()
        resources.generation['desired'] = {'embb': 1, 'urllc': 0, 'mmtc': 0, 'v2x': 0}
        def stale(_counts):
            raise RoundRuntimeBlocked('Existing UE fleet lacks fresh identity, registration or PDU proof')
        resources.lease_generation = stale
        worker = coordinator(tmp_path, resources, monotonic=iter((0, 61)).__next__)
        before = worker.ledger.current()
        with caplog.at_level('WARNING', logger='backend.onprem.scenarios.coordinator'):
            with pytest.raises(RoundConflict, match='Fresh known-scope'):
                await worker.start(request())
        assert worker.ledger.current() == before and resources.requests == []
        assert 'subphase=resident_freshness_retry reasonCode=resident_freshness_timeout' in caplog.text
        assert 'Existing UE fleet' not in caplog.text
    asyncio.run(run())


def test_pre_reserve_success_path_rejects_generation_drift_during_baseline(tmp_path):
    async def run():
        resources = Resources()
        resources.generation['desired'] = {'embb': 1, 'urllc': 0, 'mmtc': 0, 'v2x': 0}
        resources.lease_generation = lambda counts: {'generation': 10, 'counts': counts}
        async def raced_baseline():
            resources.generation = {**resources.generation, 'generation': 11}
            return True
        resources.baseline = raced_baseline
        worker = coordinator(tmp_path, resources)
        before = worker.ledger.current()
        with pytest.raises(RoundConflict, match='Fresh known-scope'):
            await worker.start(request())
        assert worker.ledger.current() == before and resources.requests == []
    asyncio.run(run())


def test_pre_reserve_rechecks_fence_immediately_before_reserve(tmp_path):
    async def run():
        resources = Resources()
        resources.generation['desired'] = {'embb': 1, 'urllc': 0, 'mmtc': 0, 'v2x': 0}
        resources.lease_generation = lambda counts: {'generation': 10, 'counts': counts}
        worker = coordinator(tmp_path, resources)
        before = worker.ledger.current()
        original = worker._pre_reserve_baseline
        async def raced(*args):
            result = await original(*args)
            resources.generation = {**resources.generation, 'generation': 11}
            return result
        worker._pre_reserve_baseline = raced
        with pytest.raises(RoundConflict, match='Fresh known-scope'):
            await worker.start(request())
        assert worker.ledger.current() == before and resources.requests == []
    asyncio.run(run())


def test_pre_reserve_rejects_slow_success_past_deadline(tmp_path, caplog):
    async def run():
        resources = Resources()
        worker = coordinator(tmp_path, resources, monotonic=iter((0, 61)).__next__)
        before = worker.ledger.current()
        with caplog.at_level('WARNING', logger='backend.onprem.scenarios.coordinator'):
            with pytest.raises(RoundConflict, match='Fresh known-scope'):
                await worker.start(request())
        assert worker.ledger.current() == before and resources.requests == []
        assert 'reasonCode=resident_freshness_timeout' in caplog.text
    asyncio.run(run())


def window(job, finished=None):
    finished = time.time() if finished is None else finished
    return {"binding": deepcopy(job["binding"]), "direction": job["direction"],
            "receiverPodUid": job["receiver_uid"], "endpoint": job["endpoint"], "port": job["port"],
            "durationSeconds": job["duration"], "offeredTargetMbps": job["offered_mbps"],
            "source": "native-iperf3-receiver", "receivedMbps": 0.9, "offeredObservedMbps": 1.0,
            "receivedBytes": 500000, "packets": 400, "lostPackets": 0,
            "startedAt": finished - job["duration"], "finishedAt": finished}


def test_none_actual_resource_interface_and_release(tmp_path):
    async def run():
        worker = coordinator(tmp_path)
        initial = await worker.start(request())
        assert initial["generation"] is None and initial["stage"] == "preflight"
        await worker.wait()
        end = await worker.snapshot()
        assert (end["stage"], end["executionOutcome"], end["cleanupStatus"]) == ("completed", "passed", "verified")
        assert end["generation"] == 11 and len(worker.resources.requests) == 2
        assert len(worker.resources.samples) == 4  # Baseline and result, UL/DL.
        assert end["perUe"][0]["scenario"] == "baseline"
        assert end["measurements"][0]["rttMs"] is None
        assert end["releaseProof"]["globalSmfInventoryComplete"] is False
        assert end["measurements"][0]["receivedUplinkMbps"] == 0.9
        connectivity = end["connectivityEvidence"]
        assert connectivity["generation"] == end["generation"]
        assert connectivity["identities"] == end["perUe"]
        assert connectivity["source"] == "native-ue-controller"
        assert connectivity["stableSince"] and connectivity["observedAt"]
        assert any(a["kind"] == "no_additional_policy" and not a["requested"] for a in end["actions"])
        assert end["sequence"] > initial["sequence"]
    asyncio.run(run())


def test_two_compatible_rounds_reuse_generation_and_pod_identity(tmp_path):
    async def run():
        resources = PersistentFleetResources()
        worker = coordinator(tmp_path, resources)
        await worker.start(request(key="persistent-1"))
        await worker.wait()
        first = await worker.snapshot()
        assert first["stage"] == "completed", first["errors"]
        await worker.start(request(key="persistent-2"))
        await worker.wait()
        second = await worker.snapshot()
        assert first["generation"] == second["generation"] == 11
        assert first["perUe"] == second["perUe"]
        assert len(resources.requests) == 1
        assert all(action["kind"] != "ue_stop" for action in first["actions"] + second["actions"])
        assert second["releaseProof"]["fleetPreserved"] is True
        assert next(a for a in second["actions"] if a["kind"] == "ue_allocation")["reused"] is True
    asyncio.run(run())


def test_round_ledger_accepts_persistent_fleet_release_proof(tmp_path):
    ledger = RoundLedger(tmp_path / "persistent-proof.db")
    reserved = ledger.reserve(request(), baseline_verified=True,
                              capabilities={"start": True, "staticPolicy": False, "aiPolicy": False})
    cleaning = ledger.update(reserved["roundId"], reserved["sequence"],
                             {"stage": "cleaning", "executionOutcome": "passed"})
    proof = {"trafficStopped": True, "policiesAbsent": True, "rulesRestored": True,
             "ueLeaseReleased": True, "fleetPreserved": True,
             "uesReleased": False, "podsAbsent": False, "observedAt": timestamp()}
    assert ledger.complete(cleaning["roundId"], cleaning["sequence"], proof)["stage"] == "completed"


def _subset_resource(desired):
    generation = 186
    allocation = allocate(desired)
    rows = [{**row, "generation": generation, "registered": True, "pduEstablished": True,
             "trafficVerified": False, "ip": f"10.101.0.{index + 1}", "sessionId": "1",
             "podUid": f"pod-{index}", "interface": f"uesimtun{index}", "upf": "upf-" + row["slice"],
             "pfcpSeid": str(index + 1), "dnn": "internet", "sst": index + 1, "sd": "000001"}
            for index, row in enumerate(allocation)]
    current = {"generation": generation, "desired": desired, "allocation": allocation,
               "created": time.time() - 180,
               "lastEstablishedAt": time.time() - 120}
    resource = NativeRoundResources.__new__(NativeRoundResources)
    resource.subset_leasing_enabled = True
    resource.controller = SimpleNamespace(store=SimpleNamespace(current=lambda: current))
    resource.status = lambda: {"generation": generation, "status": "verifying_traffic",
                               "observedAt": timestamp(), "stableSince": timestamp(time.time() - 120),
                               "errors": [], "perUe": deepcopy(rows),
                               "allocated": len(rows), "registered": len(rows), "pduEstablished": len(rows),
                               "trafficVerified": 0}
    return resource, rows


def test_subset_lease_a25_to_b1_keeps_generation_and_immutable_identity():
    resource, rows = _subset_resource({"embb": 25, "urllc": 0, "mmtc": 0, "v2x": 0})
    all_lease = resource.lease_generation({"embb": 25, "urllc": 0, "mmtc": 0, "v2x": 0})
    one_lease = resource.lease_generation({"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0})
    assert all_lease["generation"] == one_lease["generation"] == 186
    assert one_lease["supis"] == [min(row["supi"] for row in rows)]
    assert one_lease["identities"] == all_lease["identities"][:1]
    assert resource.leased_status(one_lease, resource.status())[0]["pfcpSeid"] == "1"


def test_subset_lease_b1_to_a25_is_same_generation_without_ue_request():
    resource, _ = _subset_resource({"embb": 25, "urllc": 0, "mmtc": 0, "v2x": 0})
    one = resource.lease_generation({"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0})
    all_rows = resource.lease_generation({"embb": 25, "urllc": 0, "mmtc": 0, "v2x": 0})
    assert one["generation"] == all_rows["generation"] and len(all_rows["supis"]) == 25


def test_resident_lease_uses_observed_stability_not_renewing_watchdog():
    resource, _ = _subset_resource({"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0})
    current = resource.controller.store.current()
    current["lastEstablishedAt"] = time.time()  # Updated by every healthy checkpoint.
    assert resource.lease_generation(current["desired"])["generation"] == current["generation"]
    assert resource.reusable_generation(current["desired"])["generation"] == current["generation"]


def test_resident_lease_rejects_short_observation_despite_old_watchdog():
    resource, _ = _subset_resource({"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0})
    original = resource.status
    resource.status = lambda: {**original(), "stableSince": timestamp(time.time() - 30)}
    with pytest.raises(RoundRuntimeBlocked, match="fresh identity"):
        resource.lease_generation(resource.controller.store.current()["desired"])
    with pytest.raises(RoundRuntimeBlocked, match="fresh identity"):
        resource.reusable_generation(resource.controller.store.current()["desired"])


def test_subset_lease_insufficient_slice_and_identity_drift_fail_closed():
    resource, _ = _subset_resource({"embb": 25, "urllc": 0, "mmtc": 0, "v2x": 0})
    with pytest.raises(RoundRuntimeBlocked, match="insufficient capacity"):
        resource.lease_generation({"embb": 0, "urllc": 1, "mmtc": 0, "v2x": 0})
    lease = resource.lease_generation({"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0})
    drifted = resource.status()
    drifted["perUe"][0]["sessionId"] = "2"
    with pytest.raises(RoundRuntimeBlocked, match="digest changed"):
        resource.leased_status(lease, drifted)


@pytest.mark.parametrize("strategy", ["static", "ai"])
def test_legacy_policy_dependencies_cannot_borrow_resident_subset(tmp_path, strategy):
    async def run():
        resources, _ = _subset_resource({"embb": 25, "urllc": 0, "mmtc": 0, "v2x": 0})
        calls = []
        original = resources.lease_generation
        resources.lease_generation = lambda counts: calls.append(counts) or original(counts)
        worker = NativeRoundCoordinator(
            RoundLedger(tmp_path / (strategy + "-subset.db")), resources,
            calibration=CalibrationAdmission(enabled=True, candidate_max_ues=25),
            policy_bridge=object(), ai_planner=object())
        worker.capabilities[strategy + "Policy"] = True
        reason = ("Official policy strategy capability is not enabled" if strategy == "ai"
                  else "Fresh known-scope resource baseline is unavailable")
        with pytest.raises(RoundConflict, match=reason):
            await worker.start(request(2, key=strategy + "-subset", strategy=strategy))
        assert calls == []
        assert worker.ledger.current()["roundId"] is None
        assert len(resources.status()["perUe"]) == 25
    asyncio.run(run())


def test_duplicate_reserve_keeps_first_immutable_fleet_lease(tmp_path):
    ledger = RoundLedger(tmp_path / "lease.db")
    body = request(key="lease-retry")
    lease = {"generation": 186, "fleetDigest": "a" * 64,
             "counts": {"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0},
             "supis": ["imsi-208930100000001"], "identities": [{"supi": "imsi-208930100000001"}]}
    first = ledger.reserve(body, baseline_verified=True,
                           capabilities={"start": True, "staticPolicy": False, "aiPolicy": False}, fleet_lease=lease)
    retry = ledger.reserve(body, baseline_verified=False,
                           capabilities={"start": False, "staticPolicy": False, "aiPolicy": False},
                           fleet_lease={**lease, "supis": ["imsi-other"]})
    assert retry["roundId"] == first["roundId"] and retry["fleetLease"] == lease


class IntegratedSubsetFleetResources(Resources):
    """Offline 25-UE resident fleet; controller writes are forbidden."""
    subset_leasing_enabled = True

    def __init__(self):
        super().__init__()
        desired = {"embb": 25, "urllc": 0, "mmtc": 0, "v2x": 0}
        self.selector, self.resident_rows = _subset_resource(desired)
        self.generation = self.selector.controller.store.current()
        self.requests = []

    async def request(self, counts):
        self.requests.append(counts)
        raise AssertionError("compatible subset round must not mutate the resident UE fleet")

    def lease_generation(self, counts):
        assert self.subset_leasing_enabled is True
        return self.selector.lease_generation(counts)

    def leased_status(self, lease, status):
        return self.selector.leased_status(lease, status)

    def status(self):
        return self.selector.status()

    async def round_release_proof(self, snapshot):
        assert len(self.status()["perUe"]) == 25
        self.leased_status(snapshot["fleetLease"], self.status())
        return {"trafficStopped": True, "policiesAbsent": True, "rulesRestored": True,
                "ueLeaseReleased": True, "fleetPreserved": True, "uesReleased": False,
                "podsAbsent": False, "generation": snapshot["generation"],
                "observedAt": timestamp(), "scope": "round-resources-only"}


@pytest.mark.parametrize("first_count,second_count", [(1, 25), (25, 1)])
def test_integrated_subset_rounds_reuse_resident_25_without_ue_write(tmp_path, first_count, second_count):
    async def run():
        resources = IntegratedSubsetFleetResources()
        worker = coordinator(tmp_path, resources,
                             calibration=CalibrationAdmission(enabled=True, candidate_max_ues=25))
        await worker.start(request(first_count, key=f"subset-{first_count}-a"))
        await worker.wait()
        first = await worker.snapshot()
        first_samples = list(resources.samples)
        resources.samples.clear()
        await worker.start(request(second_count, key=f"subset-{second_count}-b"))
        await worker.wait()
        second = await worker.snapshot()
        assert first["stage"] == second["stage"] == "completed"
        assert first["executionOutcome"] == second["executionOutcome"] == "passed", (first["errors"], second["errors"])
        assert first["generation"] == second["generation"] == 186
        assert len(first["fleetLease"]["supis"]) == first_count
        assert len(second["fleetLease"]["supis"]) == second_count
        assert {job["binding"]["supi"] for job in first_samples} == set(first["fleetLease"]["supis"])
        assert {job["binding"]["supi"] for job in resources.samples} == set(second["fleetLease"]["supis"])
        assert all(len([job for job in samples if job["binding"]["supi"] == supi]) == 4
                   for samples, lease in ((first_samples, first["fleetLease"]),
                                           (resources.samples, second["fleetLease"]))
                   for supi in lease["supis"])
        assert resources.requests == []
        assert len(resources.status()["perUe"]) == 25
        assert first["releaseProof"]["fleetPreserved"] is second["releaseProof"]["fleetPreserved"] is True
    asyncio.run(run())


def test_production_baseline_accepts_healthy_resident_25_and_real_batch_control(tmp_path):
    async def run():
        selector, _ = _subset_resource({"embb": 25, "urllc": 0, "mmtc": 0, "v2x": 0})
        requests = []

        class Controller:
            store = selector.controller.store
            driver = SimpleNamespace(namespace="free5gc-onprem")

            async def request(self, counts):
                requests.append(counts)
                raise AssertionError("healthy resident subset must not trigger UE request or recycle")

            def status(self):
                return selector.status()

        resources = NativeRoundResources(Controller(), object(), policy_quiet=lambda: True)
        resources.subset_leasing_enabled = True  # Test-only; production remains fenced off.
        resources._pods = lambda: []
        resources._traffic_absent = lambda pods: True
        samples = []

        async def jobs(snapshot):
            return [{"binding": {**row, "ip": row["ueIp"], "generation": snapshot["generation"]},
                     "direction": direction, "receiver_uid": "n6", "endpoint": "10.201.0.1",
                     "port": 20000 + index * 2 + int(direction == "dl"), "duration": 5, "offered_mbps": 1}
                    for index, row in enumerate(snapshot["perUe"]) for direction in ("ul", "dl")]

        async def sample(job):
            samples.append(job)
            return window(job)

        resources.traffic_jobs = jobs
        resources.sample = sample
        ledger = RoundLedger(tmp_path / "production-baseline.db")
        worker = NativeRoundCoordinator(ledger, resources, poll_seconds=0.001, cleanup_timeout=0.3,
                                        result_seconds=0, monotonic=DeadlineClock(),
                                        calibration=CalibrationAdmission(enabled=True, candidate_max_ues=25))
        assert resources.control_reader.__self__ is ledger
        assert await resources.baseline() is True
        await worker.start(request(1, key="production-baseline-subset"))
        await worker.wait()
        end = await worker.snapshot()
        control = ledger.batch_control()
        assert end["stage"] == "completed" and end["executionOutcome"] == "passed"
        assert end["generation"] == 186 and len(end["fleetLease"]["supis"]) == 1
        assert {job["binding"]["supi"] for job in samples} == set(end["fleetLease"]["supis"])
        assert requests == [] and len(resources.status()["perUe"]) == 25
        assert control["roundId"] == end["roundId"] and control["stage"] == "completed"
        assert end["releaseProof"]["fleetPreserved"] is True
    asyncio.run(run())


def test_production_baseline_rejects_residual_old_generation(tmp_path):
    async def run():
        selector, _ = _subset_resource({"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0})
        observed = selector.status()
        observed["errors"] = ["Residual UE evidence from another generation"]
        observed["perUe"][0]["generation"] = 185
        controller = SimpleNamespace(store=selector.controller.store,
                                     driver=SimpleNamespace(namespace="free5gc-onprem"),
                                     status=lambda: deepcopy(observed))
        resources = NativeRoundResources(controller, object(), policy_quiet=lambda: True)
        resources._pods = lambda: []
        resources._traffic_absent = lambda pods: True
        ledger = RoundLedger(tmp_path / "residual-baseline.db")
        resources.control_reader = ledger.batch_control
        with pytest.raises(RoundRuntimeBlocked, match="lacks fresh identity"):
            await resources.baseline()
    asyncio.run(run())


def test_production_cleanup_uses_immutable_lease_before_established_rows_publish(tmp_path):
    async def run():
        resources, _ = _subset_resource({"embb": 25, "urllc": 0, "mmtc": 0, "v2x": 0})
        resources.prepare_cleanup = lambda snapshot: asyncio.sleep(0, result=True)
        lease = resources.lease_generation({"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0})
        snapshot = {"allocation": {"total": 1}, "generation": 186,
                    "fleetLease": lease, "perUe": []}
        proof = await resources.round_release_proof(snapshot)
        assert proof["fleetPreserved"] is True and proof["generation"] == 186
        assert len(resources.status()["perUe"]) == 25
        ledger = RoundLedger(tmp_path / "pre-established-cleanup.db")
        first = ledger.reserve(request(1, key="interrupted"), baseline_verified=True,
                               capabilities={"start": True, "staticPolicy": False, "aiPolicy": False}, fleet_lease=lease)
        first = ledger.update(first["roundId"], first["sequence"],
                              {"stage": "cleaning", "executionOutcome": "cancelled"})
        ledger.complete(first["roundId"], first["sequence"], proof)
        admitted = ledger.reserve(request(1, key="after-cleanup"), baseline_verified=True,
                                  capabilities={"start": True, "staticPolicy": False, "aiPolicy": False}, fleet_lease=lease)
        assert admitted["roundId"] != first["roundId"]
    asyncio.run(run())


@pytest.mark.parametrize("drift", [None, "generation", "allocation", "missing", "duplicate", "reused", "traffic", "stale", "errors"])
def test_registration_failure_releases_only_round_resources(drift):
    async def run():
        counts = {"embb": 25, "urllc": 0, "mmtc": 0, "v2x": 0}
        resources, _ = _subset_resource(counts)
        resources.prepare_cleanup = lambda snapshot: asyncio.sleep(0, result=True)
        observed = resources.status()
        # One failed authentication has no established Pod/PDU identity.
        observed["perUe"][-1].update(registered=False, pduEstablished=False,
                                     podUid=None, sessionId=None)
        resources.status = lambda: observed
        snapshot = {"allocation": {"total": 25, "baselineUes": 0, "events": {"concert": 25}},
                    "generation": 186, "fleetLease": None, "perUe": [], "actions": [
                        {"kind": "ue_allocation", "accepted": True, "generation": 186,
                         "reused": False, "counts": counts},
                        {"kind": "execution_failure"}, {"kind": "adaptive_qer_cleanup"}]}
        if drift == "generation": observed["generation"] += 1
        if drift == "allocation": observed["perUe"][0]["slice"] = "urllc"
        if drift == "missing": observed["perUe"].pop()
        if drift == "duplicate": observed["perUe"].append(deepcopy(observed["perUe"][0]))
        if drift == "reused": snapshot["actions"][0]["reused"] = True
        if drift == "traffic": snapshot["actions"].append({"kind": "traffic_window"})
        if drift == "stale": observed["observedAt"] = timestamp(time.time() - 120)
        if drift == "errors": observed["errors"] = ["Native evidence unavailable"]
        if drift:
            with pytest.raises(RoundRuntimeBlocked, match="release.fleet_identity_changed"):
                await resources.round_release_proof(snapshot)
        else:
            proof = await resources.round_release_proof(snapshot)
            assert proof["scope"] == "pre-established-round-resources-only"
            assert proof["fleetPreserved"] is True
            assert proof["uesReleased"] is proof["podsAbsent"] is False
            assert len(resources.status()["perUe"]) == 25
    asyncio.run(run())


def test_production_zero_workload_cleanup_preserves_resident_fleet_and_allows_next_round(tmp_path):
    async def run():
        resources, _ = _subset_resource({"embb": 25, "urllc": 0, "mmtc": 0, "v2x": 0})
        resources.prepare_cleanup = lambda snapshot: asyncio.sleep(0, result=True)
        snapshot = {"allocation": {"total": 0}, "generation": None,
                    "fleetLease": None, "perUe": []}
        proof = await resources.round_release_proof(snapshot)
        assert proof["scope"] == "zero-workload-round-resources-only"
        assert proof["residentFleetSize"] == 25 and proof["fleetPreserved"] is True
        ledger = RoundLedger(tmp_path / "zero-cleanup.db")
        first = ledger.reserve(request(0, key="zero"), baseline_verified=True,
                               capabilities={"start": True, "staticPolicy": False, "aiPolicy": False})
        first = ledger.update(first["roundId"], first["sequence"],
                              {"stage": "cleaning", "executionOutcome": "passed"})
        ledger.complete(first["roundId"], first["sequence"], proof)
        admitted = ledger.reserve(request(0, key="after-zero"), baseline_verified=True,
                                  capabilities={"start": True, "staticPolicy": False, "aiPolicy": False})
        assert admitted["roundId"] != first["roundId"] and len(resources.status()["perUe"]) == 25
    asyncio.run(run())


def test_incompatible_resident_slice_fails_before_round_reservation(tmp_path):
    async def run():
        resources = PersistentFleetResources()
        resources.generation = {"generation": 186, "desired": {"embb": 0, "urllc": 1, "mmtc": 0, "v2x": 0}}
        worker = coordinator(tmp_path, resources)
        with pytest.raises(RoundConflict, match="Fresh known-scope resource baseline is unavailable"):
            await worker.start(request(key="must-not-replace-gen186"))
        assert worker.ledger.current()["roundId"] is None
        assert resources.requests == []
    asyncio.run(run())


def test_failed_round_cleans_round_resources_but_preserves_fleet(tmp_path):
    async def run():
        resources = PersistentFleetResources()
        resources.fail_sample = True
        worker = coordinator(tmp_path, resources)
        await worker.start(request(key="persistent-failure"))
        await worker.wait()
        end = await worker.snapshot()
        assert end["executionOutcome"] == "failed" and end["cleanupStatus"] == "verified", end["errors"]
        assert resources.generation["desired"]["embb"] == 1
        assert len(resources.requests) == 1
        assert end["releaseProof"]["fleetPreserved"] is True
        assert all(action["kind"] != "ue_stop" for action in end["actions"])
    asyncio.run(run())


def test_zero_creates_no_ue_traffic_or_model_action(tmp_path):
    async def run():
        worker = coordinator(tmp_path)
        stages = []
        original_update = worker.ledger.update
        def record(*args):
            result = original_update(*args)
            stages.append(result["stage"])
            return result
        worker.ledger.update = record
        await worker.start(request(0))
        await worker.wait()
        end = await worker.snapshot()
        assert end["stage"] == "completed" and end["generation"] is None
        assert end["perUe"] == end["measurements"] == []
        assert worker.resources.samples == worker.resources.requests == []
        assert all(n is None for n in end["counts"].values())
        assert "results_ready" not in stages
    asyncio.run(run())


@pytest.mark.parametrize("strategy", ["static", "ai"])
def test_unverified_policy_never_launches(tmp_path, strategy):
    async def run():
        worker = coordinator(tmp_path)
        with pytest.raises(RoundConflict):
            await worker.start(request(strategy=strategy))
        assert worker.resources.requests == []
    asyncio.run(run())


def test_concurrency_gate_and_invalid_budget(tmp_path):
    async def run():
        worker = coordinator(tmp_path)
        with pytest.raises(RoundConflict, match="verified native profile"):
            await worker.start(request(2))
        for n in [51, -1, 1.5, True, float("nan")]:
            with pytest.raises(ValueError):
                await worker.start(request(n))
        assert worker.resources.requests == []
    asyncio.run(run())


def test_failed_measurement_is_not_erased_by_successful_cleanup(tmp_path):
    async def run():
        resources = Resources()
        resources.fail_sample = True
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        await worker.wait()
        end = await worker.snapshot()
        assert end["stage"] == "completed" and end["executionOutcome"] == "failed"
        assert end["cleanupStatus"] == "verified" and end["errors"]
    asyncio.run(run())


def test_failure_receipt_is_atomic_precleanup_and_survives_recovery(tmp_path):
    async def run():
        resources = Resources()
        async def blocked(*args, **kwargs):
            raise PolicyBlocked("Invalid batch native UPF epoch")
        resources.batch = SimpleNamespace(enabled=True, sample=blocked)
        resources.release = False
        worker = coordinator(tmp_path, resources)
        updates = []
        original = worker.ledger.update
        def record(*args):
            value = original(*args)
            updates.append(deepcopy(value))
            return value
        worker.ledger.update = record
        await worker.start(request())
        await worker.wait()
        failure = next(s for s in updates if any(a['kind'] == 'execution_failure' for a in s['actions']))
        assert failure['executionOutcome'] == 'failed'
        assert failure['stage'] == 'measuring_baseline'
        receipt = next(a for a in failure['actions'] if a['kind'] == 'execution_failure')
        assert receipt['stage'] == 'measuring_baseline'
        assert receipt['errorType'] == 'PolicyBlocked'
        assert receipt['code'] == 'batch.native_upf_epoch_invalid'
        assert receipt['observedAt'].endswith('+00:00')
        assert not any(receipt[k] for k in ('requested', 'accepted', 'installed', 'effectVerified'))
        worker._record_execution_failure(RuntimeError('must-not-replace-original'))
        resources.release = True
        await worker.recover()
        await worker.wait()
        final = await worker.snapshot()
        assert final['cleanupStatus'] == 'verified'
        assert [a for a in final['actions'] if a['kind'] == 'execution_failure'] == [receipt]
    asyncio.run(run())


def test_unknown_failure_receipt_does_not_publish_remote_text_or_code(tmp_path):
    async def run():
        resources = Resources()
        async def blocked(*args, **kwargs):
            exc = PolicyBlocked('https://callback/private-capability stderr credential=private')
            exc.code = 'batch.private-capability'
            raise exc
        resources.batch = SimpleNamespace(enabled=True, sample=blocked)
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        await worker.wait()
        final = await worker.snapshot()
        receipt = next(a for a in final['actions'] if a['kind'] == 'execution_failure')
        assert receipt['code'] == 'policy.blocked'
        assert receipt['errorType'] == 'PolicyBlocked'
        assert 'private' not in str(final)
    asyncio.run(run())


def test_native_batch_snapshot_diagnostic_is_persisted_on_execution_failure(tmp_path):
    async def run():
        resources = Resources()
        diagnostic = {"failedConjuncts": ["freshness"], "observedAt": "2026-09-29T22:26:49.206985+08:00",
                      "ageSeconds": 15.060522, "status": "established", "expectedGeneration": 102,
                      "observedGeneration": 102, "freshnessMaxSeconds": 15}
        async def blocked(*args, **kwargs):
            exc = RoundRuntimeBlocked("Fresh native batch snapshot required")
            exc.code = "batch.native_snapshot_unavailable"
            exc.nativeSnapshotDiagnostic = diagnostic
            raise exc
        resources.batch = SimpleNamespace(enabled=True, sample=blocked)
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        await worker.wait()
        final = await worker.snapshot()
        receipt = next(a for a in final["actions"] if a["kind"] == "execution_failure")
        assert receipt["errorType"] == "RoundRuntimeBlocked"
        assert receipt["code"] == "batch.native_snapshot_unavailable"
        assert receipt["nativeSnapshotDiagnostic"] == diagnostic
        assert final["errors"][-1] == "Execution blocked: Fresh native batch snapshot required"
    asyncio.run(run())


def test_cleanup_unit_budget_does_not_depend_on_journal_disk_latency(tmp_path):
    async def run():
        resources = Resources()
        resources.fail_sample = True
        worker = coordinator(tmp_path, resources)
        original_action = worker._action
        def delayed_journal(item):
            if item["kind"] == "ue_stop":
                time.sleep(0.35)  # Model a FULL SQLite fsync slower than the test budget.
            return original_action(item)
        worker._action = delayed_journal
        await worker.start(request())
        await worker.wait()
        end = await worker.snapshot()
        assert end["stage"] == "completed", end["errors"]
        assert end["executionOutcome"] == "failed" and end["cleanupStatus"] == "verified"
    asyncio.run(run())


def test_elapsed_cleanup_deadline_still_blocks_release(tmp_path):
    async def run():
        clock = DeadlineClock()
        worker = coordinator(tmp_path, monotonic=clock)
        original_action = worker._action
        def exceed_deadline(item):
            if item["kind"] == "ue_stop":
                clock.value += worker.cleanup_timeout + 1
            return original_action(item)
        worker._action = exceed_deadline
        await worker.start(request())
        await worker.wait()
        end = await worker.snapshot()
        assert end["stage"] == "cleaning" and end["cleanupStatus"] == "blocked"
        assert "release deadline exceeded" in end["errors"][-1]
        assert "releaseProof" not in end
    asyncio.run(run())


def test_release_failure_retains_reservation_and_retry_recovers(tmp_path):
    async def run():
        resources = Resources()
        resources.release = False
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        await worker.wait()
        end = await worker.snapshot()
        assert end["stage"] == "cleaning" and end["cleanupStatus"] == "blocked"
        probes = [e for e in end['errors'] if e.startswith('Cleanup probe: ')]
        assert probes == ['Cleanup probe: release.incomplete_proof']
        with pytest.raises(RoundConflict):
            await worker.start(request(key="next"))
        resources.release = True
        await worker.recover()
        await worker.wait()
        assert (await worker.snapshot())["stage"] == "completed"
        assert len(resources.requests) == 2  # No duplicate stop intent.
    asyncio.run(run())


@pytest.mark.parametrize('code', ['release.pcf_policies_remain','release.pcf_observation_unavailable'])
def test_pcf_blocker_keeps_round_cleaning_and_reservation(tmp_path, code):
    from backend.onprem.runtime.errors import ReleaseProofBlocked
    async def run():
        resources = Resources()
        async def blocked(snapshot):
            raise ReleaseProofBlocked(code)
        resources.release_proof = blocked
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        await worker.wait()
        end = await worker.snapshot()
        assert end['stage']=='cleaning' and end['cleanupStatus']=='blocked'
        assert 'releaseProof' not in end and 'Cleanup probe: '+code in end['errors']
        with pytest.raises(RoundConflict):
            await worker.start(request(key='no-new-round'))
    asyncio.run(run())


def test_duplicate_does_not_rerun_and_conflicting_body_rejected(tmp_path):
    async def run():
        worker = coordinator(tmp_path)
        original = await worker.start(request())
        duplicate = await worker.start(request())
        assert duplicate["roundId"] == original["roundId"]
        with pytest.raises(RoundConflict):
            await worker.start(request(0))
        await worker.wait()
        again = await worker.start(request())
        assert again["roundId"] == original["roundId"]
        assert len(worker.resources.requests) == 2
    asyncio.run(run())


def test_cancel_drains_bounded_workers_before_cleanup(tmp_path):
    async def run():
        resources = Resources()
        resources.block_sample = asyncio.Event()
        worker = coordinator(tmp_path, resources)
        initial = await worker.start(request())
        while not resources.samples:
            await asyncio.sleep(0)
        await worker.cancel(initial["roundId"])
        assert len(resources.requests) == 1
        resources.block_sample.set()
        await worker.wait()
        end = await worker.snapshot()
        assert end["executionOutcome"] == "cancelled" and end["stage"] == "completed"
        assert len(resources.requests) == 2
    asyncio.run(run())


def test_cancel_releases_traffic_but_preserves_persistent_fleet(tmp_path):
    async def run():
        resources = PersistentFleetResources()
        resources.block_sample = asyncio.Event()
        worker = coordinator(tmp_path, resources)
        initial = await worker.start(request(key="persistent-cancel"))
        while not resources.samples:
            await asyncio.sleep(0)
        await worker.cancel(initial["roundId"])
        resources.block_sample.set()
        await worker.wait()
        end = await worker.snapshot()
        assert end["executionOutcome"] == "cancelled" and end["stage"] == "completed"
        assert len(resources.requests) == 1 and resources.generation["desired"]["embb"] == 1
        assert end["releaseProof"]["fleetPreserved"] is True
        assert all(action["kind"] != "ue_stop" for action in end["actions"])
    asyncio.run(run())


def test_restart_unknown_allocation_does_not_infer_or_release(tmp_path):
    async def run():
        worker = coordinator(tmp_path)
        snapshot = worker.ledger.reserve(request(), baseline_verified=True, capabilities=worker.capabilities)
        worker.ledger.update(snapshot["roundId"], snapshot["sequence"], {"actions": [action("ue_allocation")]})
        await worker.recover()
        await worker.wait()
        end = await worker.snapshot()
        assert end["stage"] == "cleaning" and end["cleanupStatus"] == "blocked"
        assert end["executionOutcome"] == "failed" and worker.resources.requests == []
    asyncio.run(run())


def test_restart_recovers_allocation_proven_unwritten_after_older_zero_generation(tmp_path):
    async def run():
        resources = Resources()
        resources.generation["created"] = time.time() - 120
        proof_calls = []
        async def release_proof(snapshot):
            from backend.onprem.policy.absence import scope_for_round
            assert scope_for_round(snapshot)["kind"] == "not_created"
            proof_calls.append(snapshot)
            return {**dict.fromkeys(("trafficStopped", "policiesAbsent", "rulesRestored",
                                     "uesReleased", "podsAbsent"), True),
                    "observedAt": timestamp(), "scope": "known-round"}
        resources.release_proof = release_proof
        worker = coordinator(tmp_path, resources)
        snapshot = worker.ledger.reserve(request(), baseline_verified=True, capabilities=worker.capabilities)
        intent = action("ue_allocation", counts={"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0})
        worker.ledger.update(snapshot["roundId"], snapshot["sequence"], {"actions": [intent]})
        await worker.recover()
        await worker.wait()
        end = await worker.snapshot()
        allocation = next(item for item in end["actions"] if item["kind"] == "ue_allocation")
        assert end["stage"] == "completed" and end["executionOutcome"] == "failed"
        assert end["cleanupStatus"] == "verified" and len(proof_calls) == 1
        assert allocation["accepted"] is False
        assert allocation["reconciliation"] == "native_write_not_observed"
        assert resources.requests == []
    asyncio.run(run())


def test_restart_does_not_recover_unknown_allocation_when_latest_generation_is_newer(tmp_path):
    async def run():
        resources = Resources()
        resources.generation["created"] = time.time() + 120
        async def release_proof(snapshot):
            pytest.fail("newer generation must block before absence proof")
        resources.release_proof = release_proof
        worker = coordinator(tmp_path, resources)
        snapshot = worker.ledger.reserve(request(), baseline_verified=True, capabilities=worker.capabilities)
        worker.ledger.update(snapshot["roundId"], snapshot["sequence"], {
            "actions": [action("ue_allocation", counts={"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0})]})
        await worker.recover()
        await worker.wait()
        end = await worker.snapshot()
        assert end["stage"] == "cleaning" and end["cleanupStatus"] == "blocked"
        assert "Allocation write outcome unknown" in end["errors"][-1]
        assert resources.requests == []
    asyncio.run(run())


def test_restart_does_not_recover_unknown_allocation_when_generation_changes_during_proof(tmp_path):
    async def run():
        resources = Resources()
        resources.generation["created"] = time.time() - 120
        async def release_proof(snapshot):
            resources.generation = {"generation": 11, "desired": dict.fromkeys(SLICES, 0),
                                    "created": time.time()}
            return {**dict.fromkeys(("trafficStopped", "policiesAbsent", "rulesRestored",
                                     "uesReleased", "podsAbsent"), True), "observedAt": timestamp()}
        resources.release_proof = release_proof
        worker = coordinator(tmp_path, resources)
        snapshot = worker.ledger.reserve(request(), baseline_verified=True, capabilities=worker.capabilities)
        worker.ledger.update(snapshot["roundId"], snapshot["sequence"], {
            "actions": [action("ue_allocation", counts={"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0})]})
        await worker.recover()
        await worker.wait()
        end = await worker.snapshot()
        assert end["stage"] == "cleaning" and end["cleanupStatus"] == "blocked"
        assert "fresh full release proof" in end["errors"][-1]
        assert resources.requests == []
    asyncio.run(run())


def test_zero_generation_baseline_requires_fresh_stable_stopped_status():
    async def run():
        now = time.time()
        current = {"generation": 4, "desired": dict.fromkeys(SLICES, 0), "created": now - 180}
        status = {"generation": 4, "status": "verifying_traffic", "observedAt": timestamp(now),
                  "stableSince": timestamp(now - 120), "errors": [], "perUe": [],
                  **dict.fromkeys(("allocated", "registered", "pduEstablished", "trafficVerified"), 0)}
        controller = SimpleNamespace(store=SimpleNamespace(current=lambda: deepcopy(current)),
                                     status=lambda: deepcopy(status))
        resources = NativeRoundResources.__new__(NativeRoundResources)
        resources.controller = controller
        resources.control_reader = None
        release_calls = []
        async def release_proof(snapshot=None):
            release_calls.append(snapshot)
            return {**dict.fromkeys(("trafficStopped", "policiesAbsent", "rulesRestored",
                                     "uesReleased", "podsAbsent"), True), "observedAt": timestamp()}
        resources.release_proof = release_proof
        with pytest.raises(RoundRuntimeBlocked, match="stable stopped"):
            await resources.baseline()
        assert release_calls == []
        status["status"] = "stopped"
        assert await resources.baseline() is True
        assert release_calls == [None]
    asyncio.run(run())


def test_generation_supersession_never_stops_another_owner(tmp_path):
    async def run():
        resources = Resources()
        resources.block_sample = asyncio.Event()
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        while not resources.samples:
            await asyncio.sleep(0)
        resources.generation["generation"] = 999
        resources.block_sample.set()
        await worker.wait()
        end = await worker.snapshot()
        assert end["cleanupStatus"] == "blocked" and len(resources.requests) == 1
    asyncio.run(run())


def pcf_absent_fixture(at=None):
    return {'source':'native-pcf-known-round', 'available':True, 'knownRoundAbsent':True,
            'globalSmInventoryComplete':False, 'observedAt':timestamp(time.time() if at is None else at)}


@pytest.mark.parametrize('fault', ['missing','unavailable','residual','stale','future','global_claim'])
def test_native_release_never_substitutes_af_journal_for_pcf(fault):
    import backend.onprem.scenarios.coordinator as runtime
    evidence = {'generation':7, 'observedAt':timestamp(), 'ues':[],
                'sources':{k:{'available':True,'observedAt':timestamp()} for k in ('ue','amf','smf','upf')}}
    controller = SimpleNamespace(driver=SimpleNamespace(namespace='free5gc-onprem',
                  kubectl=lambda *a:{'items':rendered_n6_pods()}, observe_gnb_contexts=ran_zero),
                  store=SimpleNamespace(current=lambda:{'generation':7,'desired':dict.fromkeys(SLICES,0)}),
                  adapter=SimpleNamespace(observe_release=lambda _:evidence))
    value=pcf_absent_fixture()
    if fault=='unavailable':value['available']=False
    elif fault=='residual':value['knownRoundAbsent']=False
    elif fault=='stale':value['observedAt']=timestamp(time.time()-16)
    elif fault=='future':value['observedAt']=timestamp(time.time()+2)
    elif fault=='global_claim':value['globalSmInventoryComplete']=True
    resources=NativeRoundResources(controller,SimpleNamespace(_run=lambda a:'absent',pod=lambda *a:None),
                   policy_quiet=lambda:True,pcf_absence=None if fault=='missing' else lambda _:value)
    with pytest.raises(runtime.ReleaseProofBlocked) as caught:
        resources._release_proof(None)
    assert caught.value.code == ('release.pcf_policies_remain' if fault=='residual' else 'release.pcf_observation_unavailable')


@pytest.mark.parametrize('fault', ['missing','foreign_round','foreign_generation','bool_generation','missing_generation','wrong_kind'])
def test_native_release_rejects_foreign_pcf_scope(fault):
    from backend.onprem.runtime.errors import ReleaseProofBlocked
    evidence={'generation':9,'observedAt':timestamp(),'ues':[]}
    controller=SimpleNamespace(driver=SimpleNamespace(namespace='free5gc-onprem',
        kubectl=lambda *a:{'items':rendered_n6_pods()}, observe_gnb_contexts=ran_zero),
        store=SimpleNamespace(current=lambda:{'generation':9,'desired':dict.fromkeys(SLICES,0)}),
        adapter=SimpleNamespace(observe_release=lambda _:evidence))
    pcf=pcf_absent_fixture()
    scope={'roundId':'round-a','generation':1,'kind':'known_native_bindings'}
    if fault=='foreign_round':scope['roundId']='round-b'
    elif fault=='foreign_generation':scope['generation']=2
    elif fault=='bool_generation':scope['generation']=True
    elif fault=='missing_generation':scope.pop('generation')
    elif fault=='wrong_kind':scope['kind']='not_created'
    if fault!='missing':pcf['scope']=scope
    resources=NativeRoundResources(controller,SimpleNamespace(_run=lambda a:'absent',pod=lambda *a:None),
        policy_quiet=lambda:True,pcf_absence=lambda _:pcf)
    with pytest.raises(ReleaseProofBlocked) as caught:
        resources._release_proof({'roundId':'round-a','generation':1})
    assert caught.value.code=='release.pcf_scope_mismatch'


def test_native_release_uses_fresh_all_sources_and_no_known_rows(tmp_path):
    evidence = {"generation": 7, "observedAt": timestamp(), "ues": [],
                "sources": {k: {"available": True, "observedAt": timestamp(), "inventoryComplete": False}
                            for k in ("ue", "amf", "smf", "upf")}}
    pods = rendered_n6_pods()
    controller = SimpleNamespace(
        driver=SimpleNamespace(kubectl=lambda *args: {"items": pods}, namespace="free5gc-onprem",
                               observe_gnb_contexts=ran_zero),
        store=SimpleNamespace(current=lambda: {"generation": 7, "desired": dict.fromkeys(SLICES, 0)}),
        adapter=SimpleNamespace(observe_release=lambda generation: deepcopy(evidence)))
    resources = NativeRoundResources(controller, SimpleNamespace(_run=lambda args: "absent", pod=lambda *args: None), policy_quiet=lambda: True)
    resources.pcf_absence = lambda _: pcf_absent_fixture()
    proof = asyncio.run(resources.release_proof())
    assert proof["uesReleased"] and proof["podsAbsent"] and not proof["globalSmfInventoryComplete"]
    evidence["ues"] = [{"supi": "residual-upf-0"}]
    with pytest.raises(RoundRuntimeBlocked):
        asyncio.run(resources.release_proof())
    evidence["ues"] = []
    evidence["sources"]["smf"]["observedAt"] = timestamp(time.time() - 16)
    with pytest.raises(RoundRuntimeBlocked):
        asyncio.run(resources.release_proof())


def test_native_release_policy_unknown_is_not_success(tmp_path):
    evidence = {"generation": 0, "observedAt": timestamp(), "ues": [],
                "sources": {k: {"available": True, "observedAt": timestamp()}
                            for k in ("ue", "amf", "smf", "upf")}}
    controller = SimpleNamespace(driver=SimpleNamespace(kubectl=lambda *a: {"items": rendered_n6_pods()}, namespace="free5gc-onprem",
                                                        observe_gnb_contexts=ran_zero),
                                 store=SimpleNamespace(current=lambda: None),
                                 adapter=SimpleNamespace(observe_release=lambda g: evidence))
    resources = NativeRoundResources(controller, SimpleNamespace(_run=lambda args: "absent", pod=lambda *args: None), policy_quiet=lambda: False)
    resources.pcf_absence = lambda _: pcf_absent_fixture()
    assert not asyncio.run(resources.baseline())


def test_actual_renderer_receivers_all_participate_in_process_absence_proof():
    pods = rendered_n6_pods()
    assert all("cityverse.io/component" not in p["metadata"]["labels"] for p in pods)
    checked, fenced = [], []
    def scan(args):
        checked.append(args[1])
        return "absent"
    traffic = SimpleNamespace(_run=scan, pod=lambda name, uid: fenced.append((name, uid)))
    controller = SimpleNamespace(driver=SimpleNamespace(namespace="free5gc-onprem"))
    resources = NativeRoundResources(controller, traffic, policy_quiet=lambda: True)
    assert resources._traffic_absent(pods) is True
    assert set(checked) == {p["metadata"]["name"] for p in pods} and len(checked) == 4
    assert len(fenced) == 8  # Before and after each exact-UID process scan.
    traffic._run = lambda args: "iperf3-still-running" if args[1] == pods[-1]["metadata"]["name"] else "absent"
    assert resources._traffic_absent(pods) is False


def test_release_parallel_process_checks_keep_oldest_timestamp_and_both_uid_fences(monkeypatch):
    from threading import Barrier, Lock
    import backend.onprem.scenarios.coordinator as runtime
    clock, calls, lock, barrier = [100.0], [], Lock(), Barrier(4)
    monkeypatch.setattr(runtime.time, 'time', lambda: clock[0])
    evidence = {'generation': 7, 'observedAt': timestamp(100), 'ues': [],
        'sources': {k: {'available': True, 'observedAt': timestamp(99)} for k in ('ue', 'amf', 'smf', 'upf')}}
    pods = rendered_n6_pods()
    def scan(args):
        # Four independently slow reads cost 4s in parallel, 16s if serial.
        # A serial implementation cannot pass this bounded rendezvous.
        entered = clock[0]
        barrier.wait(timeout=2)
        with lock: clock[0] = max(clock[0], entered + 4)
        return 'absent'
    def fence(name, uid):
        with lock: calls.append((name, uid))
    controller = SimpleNamespace(driver=SimpleNamespace(kubectl=lambda *a: {'items': pods}, namespace='free5gc-onprem',
        observe_gnb_contexts=lambda: ran_zero(99)),
        store=SimpleNamespace(current=lambda: {'generation': 7, 'desired': dict.fromkeys(SLICES, 0)}),
        adapter=SimpleNamespace(observe_release=lambda g: deepcopy(evidence)))
    resources = NativeRoundResources(controller, SimpleNamespace(_run=scan, pod=fence), policy_quiet=lambda: True)
    resources.pcf_absence = lambda _: pcf_absent_fixture(99)
    proof = resources._release_proof(None)
    assert proof['observedAt'] == timestamp(99) and proof['proofAgeSeconds'] == 5
    assert proof['trafficStopped'] is True and len(calls) == 8
    assert all(calls.count((p['metadata']['name'], p['metadata']['uid'])) == 2 for p in pods)


def test_release_rechecks_freshness_after_process_scan_without_redating(monkeypatch):
    import backend.onprem.scenarios.coordinator as runtime
    clock = [100.0]
    monkeypatch.setattr(runtime.time, 'time', lambda: clock[0])
    evidence = {'generation': 7, 'observedAt': timestamp(100), 'ues': [],
        'sources': {k: {'available': True, 'observedAt': timestamp(100)} for k in ('ue', 'amf', 'smf', 'upf')}}
    controller = SimpleNamespace(driver=SimpleNamespace(kubectl=lambda *a: {'items': rendered_n6_pods()}, namespace='free5gc-onprem',
        observe_gnb_contexts=lambda: ran_zero(100)),
        store=SimpleNamespace(current=lambda: {'generation': 7, 'desired': dict.fromkeys(SLICES, 0)}),
        adapter=SimpleNamespace(observe_release=lambda g: deepcopy(evidence)))
    resources = NativeRoundResources(controller, SimpleNamespace(), policy_quiet=lambda: True)
    resources.pcf_absence = lambda _: pcf_absent_fixture(100)
    def slow_scan(pods):
        clock[0] = 116
        return True
    resources._traffic_absent = slow_scan
    with pytest.raises(runtime.ReleaseProofBlocked) as error:
        resources._release_proof(None)
    # Parallel readers can encounter the expired clock at source validation or
    # at the final aggregate check. Neither path may redate old evidence.
    assert error.value.code in {'release.proof_expired', 'release.pcf_observation_unavailable',
                                'release.snapshot_invalid'}
    if error.value.code == 'release.proof_expired':
        assert error.value.proof_age == 16


def test_parallel_process_check_never_hides_failed_uid_guard():
    pods = rendered_n6_pods()
    def fence(name, uid):
        if name == pods[0]['metadata']['name']:
            raise RuntimeError('fixture private remote text')
    resources = NativeRoundResources(SimpleNamespace(driver=SimpleNamespace(namespace='free5gc-onprem')),
        SimpleNamespace(_run=lambda args: 'absent', pod=fence), policy_quiet=lambda: True)
    with pytest.raises(RuntimeError): resources._traffic_absent(pods)


@pytest.mark.parametrize("fault", ["missing", "wrong_role", "wrong_runtime", "wrong_namespace",
                                    "missing_uid", "duplicate", "terminating", "unpinned"])
def test_unknown_or_missing_receiver_never_proves_traffic_absent(fault):
    pods = rendered_n6_pods()
    if fault == "missing": pods.pop()
    elif fault == "wrong_role": pods[0]["metadata"]["labels"]["cityverse.io/role"] = "other"
    elif fault == "wrong_runtime": pods[0]["metadata"]["labels"]["cityverse.io/runtime"] = "other"
    elif fault == "wrong_namespace": pods[0]["metadata"]["namespace"] = "other"
    elif fault == "missing_uid": pods[0]["metadata"].pop("uid")
    elif fault == "duplicate": pods.append(deepcopy(pods[0]))
    elif fault == "terminating": pods[0]["metadata"]["deletionTimestamp"] = timestamp()
    elif fault == "unpinned": next(c for c in pods[0]["spec"]["containers"] if c["name"] == "traffic")["image"] = "iperf:latest"
    resources = NativeRoundResources(SimpleNamespace(driver=SimpleNamespace(namespace="free5gc-onprem")),
        SimpleNamespace(_run=lambda args: pytest.fail("Invalid receiver must fail before exec")), policy_quiet=lambda: True)
    with pytest.raises(RoundRuntimeBlocked):
        resources._traffic_absent(pods)


def test_native_traffic_jobs_use_actual_renderer_slice_identity():
    pods = rendered_n6_pods()
    ue = {"metadata": {"name": "cv-ue-g1-0", "uid": "owned-ue"}}
    controller = SimpleNamespace(driver=SimpleNamespace(namespace="free5gc-onprem", kubectl=lambda *a: {"items": [*pods, ue]}))
    resources = NativeRoundResources(controller, object(), policy_quiet=lambda: True)
    snapshot = {"generation": 1, "perUe": [{"supi": "imsi-1", "slice": "urllc", "scenario": "medical",
                 "podUid": "owned-ue", "ueIp": "10.102.0.1", "tun": "uesimtun0", "sessionId": "1", "upf": "upf-urllc"}]}
    jobs = asyncio.run(resources.traffic_jobs(snapshot))
    assert len(jobs) == 2 and {job["direction"] for job in jobs} == {"ul", "dl"}
    assert all(job["receiver_pod"] == "n6-urllc-replica" and job["receiver_uid"] == "uid-n6-urllc" for job in jobs)


def test_legacy_traffic_job_replay_is_blocked_across_rounds_with_same_pdu():
    binding = {"supi": "imsi-1", "slice": "urllc", "scenario": "medical", "podUid": "owned-ue",
               "ueIp": "10.102.0.1", "tun": "uesimtun0", "sessionId": "1", "upf": "upf-urllc"}
    round_one = {"roundId": "round-1", "generation": 7, "stage": "measuring_baseline",
                 "fleetLease": {"fleetDigest": "d" * 64}, "perUe": [binding]}
    round_two = {**deepcopy(round_one), "roundId": "round-2"}
    calls = []
    traffic = SimpleNamespace(sample=lambda **kwargs: calls.append(kwargs))
    controller = SimpleNamespace(driver=SimpleNamespace(namespace="free5gc-onprem"))
    resources = NativeRoundResources(controller, traffic, policy_quiet=lambda: True)
    resources.status = lambda: {"generation": 7, "observedAt": timestamp(), "perUe": [{
        "supi": "imsi-1", "ip": "10.102.0.1", "sessionId": "1", "podUid": "owned-ue",
        "interface": "uesimtun0", "upf": "upf-urllc", "trafficVerified": True}]}
    resources.round_reader = lambda: round_two
    stale = {"binding": {**binding, "ip": binding["ueIp"], "generation": 7},
             "roundFence": resources._round_fence(round_one)}
    with pytest.raises(RoundRuntimeBlocked, match="no longer owns"):
        asyncio.run(resources.sample(stale))
    assert calls == []


def test_legacy_traffic_guard_rechecks_round_lease_during_execution():
    binding = {"supi": "imsi-1", "slice": "urllc", "scenario": "medical", "podUid": "owned-ue",
               "ueIp": "10.102.0.1", "tun": "uesimtun0", "sessionId": "1", "upf": "upf-urllc"}
    current = {"roundId": "round-1", "generation": 7, "stage": "measuring_result",
               "fleetLease": {"fleetDigest": "d" * 64}, "perUe": [binding]}
    resources = NativeRoundResources(SimpleNamespace(driver=SimpleNamespace(namespace="free5gc-onprem")),
                                     object(), policy_quiet=lambda: True)
    resources.round_reader = lambda: current
    resources.status = lambda: {"generation": 7, "observedAt": timestamp(), "perUe": [{
        "supi": "imsi-1", "ip": "10.102.0.1", "sessionId": "1", "podUid": "owned-ue",
        "interface": "uesimtun0", "upf": "upf-urllc", "trafficVerified": True}]}
    fence = resources._round_fence(current)
    native_binding = {**binding, "ip": binding["ueIp"], "generation": 7}
    assert resources._guard(native_binding, fence) is True
    current["roundId"] = "round-2"
    assert resources._guard(native_binding, fence) is False


def test_restart_with_owned_generation_cleans_without_reexecution(tmp_path):
    async def run():
        resources = Resources()
        worker = coordinator(tmp_path, resources)
        snapshot = worker.ledger.reserve(request(), baseline_verified=True, capabilities=worker.capabilities)
        worker.ledger.update(snapshot["roundId"], snapshot["sequence"], {
            "stage": "measuring_baseline", "generation": 10,
            "actions": [{**action("ue_allocation"), "accepted": True, "generation": 10}]})
        await worker.recover()
        await worker.wait()
        end = await worker.snapshot()
        assert end["stage"] == "completed" and end["executionOutcome"] == "failed"
        assert resources.samples == [] and resources.requests == [dict.fromkeys(SLICES, 0)]
    asyncio.run(run())


def test_worker_or_policy_uncertainty_blocks_before_deregistration(tmp_path):
    async def run():
        resources = Resources()
        async def unknown(snapshot):
            return False
        resources.prepare_cleanup = unknown
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        await worker.wait()
        end = await worker.snapshot()
        assert end["stage"] == "cleaning" and end["cleanupStatus"] == "blocked"
        assert len(resources.requests) == 1
        assert "worker or policy" in end["errors"][-1]
    asyncio.run(run())


def test_later_dl_does_not_redate_earlier_ul(tmp_path):
    async def run():
        resources = Resources()
        old = time.time() - 5
        async def sample(job):
            return window(job, old if job["direction"] == "ul" else time.time())
        resources.sample = sample
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        await worker.wait()
        row = (await worker.snapshot())["measurements"][0]
        assert row["observedAt"] == timestamp(old)
    asyncio.run(run())


def test_failed_dl_window_persists_fixed_direction_port_phase_reason(tmp_path):
    async def run():
        resources = Resources()
        async def sample(job):
            if job['direction'] == 'dl':
                raise PolicyBlocked('Scoped traffic command failed; no retry')
            return window(job)
        resources.sample = sample
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        await worker.wait()
        end = await worker.snapshot()
        assert end['executionOutcome'] == 'failed' and end['cleanupStatus'] == 'verified'
        journal = next(a for a in end['actions'] if a['kind'] == 'traffic_window')
        assert journal['failureDiagnostics'] == [{
            'direction': 'dl', 'port': 20001, 'phase': 'native_sample',
            'reasonCode': 'traffic.command_failed'}]
        assert journal['effectVerified'] is False and 'command failed' not in str(end['errors'])
    asyncio.run(run())


def test_failed_dl_window_persists_only_bounded_numeric_receiver_diagnostic(tmp_path):
    async def run():
        resources = Resources()
        async def sample(job):
            if job['direction'] == 'dl':
                summary = {'seconds': 5, 'packets': 100, 'lost_packets': 100,
                           'bytes': 0, 'bits_per_second': 0}
                raise ReceiverWindowBlocked(receiver_window_diagnostic(summary))
            return window(job)
        resources.sample = sample
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        await worker.wait()
        end = await worker.snapshot()
        journal = next(a for a in end['actions'] if a['kind'] == 'traffic_window')
        assert journal['failureDiagnostics'] == [{
            'direction': 'dl', 'port': 20001, 'phase': 'native_sample',
            'reasonCode': 'traffic.receiver_empty_or_inconsistent',
            'receiverWindow': {'secondsNonpositive': False, 'packetsNonpositive': False,
                               'lossExceedsPackets': False, 'noDeliveredPackets': True,
                               'bytesNonpositive': True, 'rateNonpositive': True,
                               'seconds': 5, 'packets': 100, 'lostPackets': 100,
                               'receivedBytes': 0, 'bitsPerSecond': 0}}]
        assert end['executionOutcome'] == 'failed' and end['cleanupStatus'] == 'verified'
    asyncio.run(run())


def test_native_window_diagnostic_never_persists_remote_exception_text():
    assert native_window_reason(PolicyBlocked('token=secret remote body')) == 'traffic.policy_blocked'
    assert native_window_reason(RuntimeError('token=secret remote body')) == 'traffic.unexpected_failure'
    assert native_window_reason(PolicyBlocked('Empty or inconsistent receiver window')) == 'traffic.receiver_empty_or_inconsistent'
    assert native_window_reason(PolicyBlocked('Missing actual receiver summary')) == 'traffic.receiver_summary_missing'
    assert native_window_reason(PolicyBlocked('Invalid receiver measurements')) == 'traffic.receiver_measurements_invalid'
    assert native_window_reason(PolicyBlocked('Missing actual sender summary')) == 'traffic.sender_summary_missing'
    assert native_window_reason(PolicyBlocked('Invalid actual offered-load measurements')) == 'traffic.sender_measurements_invalid'


@pytest.mark.parametrize("fault", ["stale", "future", "nan", "negative", "missing",
                                    "binding", "direction", "receiver", "port", "short", "loss",
                                    "all_lost", "zero_bytes", "zero_rate"])
def test_bad_receiver_window_cannot_establish_success(tmp_path, fault):
    async def run():
        resources = Resources()
        async def sample(job):
            report = window(job)
            if fault in {"stale", "future"}:
                report = window(job, time.time() + (-16 if fault == "stale" else 2))
            elif fault == "nan":
                report["receivedMbps"] = float("nan")
            elif fault == "negative":
                report["offeredObservedMbps"] = -1
            elif fault == "missing":
                del report["packets"]
            elif fault == "binding":
                report["binding"]["podUid"] = "other-owner"
            elif fault == "direction":
                report["direction"] = "other"
            elif fault == "receiver":
                report["receiverPodUid"] = "other-receiver"
            elif fault == "port":
                report["port"] += 1
            elif fault == "short":
                report["startedAt"] = report["finishedAt"]
            elif fault == "loss":
                report["lostPackets"] = report["packets"] + 1
            elif fault == "all_lost":
                report["lostPackets"] = report["packets"]
            elif fault == "zero_bytes":
                report["receivedBytes"] = 0
            elif fault == "zero_rate":
                report["receivedMbps"] = 0
            return report
        resources.sample = sample
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        await worker.wait()
        end = await worker.snapshot()
        assert end["executionOutcome"] == "failed" and end["cleanupStatus"] == "verified"
        assert not any(a["effectVerified"] for a in end["actions"] if a["kind"] == "traffic_window")
    asyncio.run(run())


def test_delayed_dl_rechecks_earlier_ul_before_window_success(tmp_path, monkeypatch):
    async def run():
        real_time = time.time
        clock = [real_time()]
        monkeypatch.setattr("backend.onprem.scenarios.coordinator.time.time", lambda: clock[0])
        resources = Resources()
        resources.concurrency = 1
        async def sample(job):
            if job["direction"] == "dl":
                clock[0] += 16
            return window(job)
        resources.sample = sample
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        await worker.wait()
        end = await worker.snapshot()
        assert end["executionOutcome"] == "failed"
        assert not any(a["effectVerified"] for a in end["actions"] if a["kind"] == "traffic_window")
        journal = next(a for a in end['actions'] if a['kind'] == 'traffic_window')
        assert journal['failureDiagnostics'] == [{
            'direction': 'ul', 'port': 20000, 'phase': 'joint_freshness',
            'reasonCode': 'traffic.receipt_window_invalid'}]
    asyncio.run(run())


def test_duplicate_direction_is_rejected_before_workers_start(tmp_path):
    async def run():
        resources = Resources()
        original = resources.traffic_jobs
        async def jobs(snapshot):
            result = await original(snapshot)
            result[1] = deepcopy(result[0])
            return result
        resources.traffic_jobs = jobs
        worker = coordinator(tmp_path, resources)
        await worker.start(request())
        await worker.wait()
        assert (await worker.snapshot())["executionOutcome"] == "failed"
        assert resources.samples == []
    asyncio.run(run())
