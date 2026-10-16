"""Contract/fault tests use fixtures, not claims of live network verification."""
import asyncio
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import sys
import time

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from backend.onprem.runtime.ue import (GenerationStore, EvidenceVerifier, UEController,
                               ENDPOINTS, allocate, shards, timestamp, validate_counts)
from backend.onprem.runtime.kubeadm import KubeadmDriver


class _WatchdogDown:
    def observe(self, _):
        from backend.onprem.runtime.ue import EvidenceUnavailable
        raise EvidenceUnavailable('fixture')


def _gen11_failed_store(tmp_path):
    store = GenerationStore(tmp_path / "state.db")
    for index in range(1, 12):
        desired = {"embb": 50 if index == 11 else index % 2,
                   "urllc": 0, "mmtc": 0, "v2x": 0}
        store.request(desired)
    current = store.current()
    failed = current["result"]
    failed.update(status="failed", requested=50, allocated=50, registered=0,
                  pduEstablished=0, trafficVerified=0)
    store.save(failed)
    return store


def _gen11_audit(store, now):
    canonical = lambda value: json.dumps(value, sort_keys=True, separators=(",", ":"),
                                         allow_nan=False).encode()
    envelope = lambda evidence: {"evidence": evidence,
        "sha256": hashlib.sha256(canonical(evidence)).hexdigest()}
    stamp = timestamp(now)
    core = {"schema": "cityverse.zero-resident-native-readback/v1",
            "roundId": "0f572103-06eb-4617-8ba4-ebf18e629d08", "generation": 11,
            **{name: {"count": 0, "complete": True, "source": source, "observedAt": stamp}
               for name, source in {"native": "direct-amf-oam-registered-ue-context",
                   "smf": "direct-smf-oam-pinned-context-scope",
                   "pcf": "direct-pcf-oam-pinned-am-sm-scope",
                   "uePods": "pinned-kubernetes-namespace-pod-inventory"}.items()},
            "mutationAuthorized": False}
    native = {"schema": "cityverse.zero-resident-ran-upf-readback/v1",
              "roundId": core["roundId"], "generation": 11,
              "actionId": "0b7dd79f-d9a8-40e5-810a-29dc56f24ec2",
              "token": "fixture-token",
              "oldPodUid": "f3059c21-004d-4240-af0b-51e69a2396fc",
              "newPodUid": "06020838-ca6f-46ef-885c-b77524279e19",
              **{kind: {name: {"count": 0, "complete": True,
                                "source": f"direct-{kind}-{'ue-context' if kind == 'gnb' else 'pfcp-session'}-{name}",
                                "observedAt": stamp} for name in ("embb", "urllc", "mmtc", "v2x")}
                 for kind in ("gnb", "upf")},
              "startedAt": now, "finishedAt": now, "observedAt": now,
              "mutationAuthorized": False}
    physical = {"schema": "cityverse.wsl-zero-resident-post-retirement/v1",
                "roundId": core["roundId"], "generation": 11,
                "beforeSha256": "b" * 64, "actionId": native["actionId"], "token": native["token"],
                "oldPodUid": native["oldPodUid"], "newPodUid": native["newPodUid"],
                "oldSandboxId": "sandbox", "oldContainerId": "container",
                "oldPidNamespace": "pid", "oldNetNamespace": "net",
                "newOwnerUid": "owner", "newNode": "node", "newImage": "image",
                "newRestartCount": 0, "newWorkers": [], "newFlowSockets": [],
                **{key: True for key in ("oldPodAbsent", "oldSandboxAbsent", "oldContainerAbsent",
                    "oldPidNamespaceAbsent", "oldNetNamespaceAbsent", "oldCgroupAbsent",
                    "oldSocketInodesAbsent", "namespaceScanComplete", "cgroupScanComplete",
                    "socketScanComplete", "newReady", "newTokenAbsent")},
                "observedAt": {key: now for key in ("pod", "runtime", "pidNamespace",
                    "netNamespace", "cgroup", "sockets", "replacement")},
                "mutationAuthorized": False}
    fence = {**{key: True for key in ("backendLifetimeLockHeld", "sqliteExclusiveLockHeld",
                "launcherAbsent", "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent")},
             "checkedDatabasePaths": [str(store.path.resolve())], "nodeBootId": "boot",
             "startedAt": now, "finishedAt": now, "observedAt": now}
    current = store.current()
    with store.connect() as db:
        raw = db.execute("SELECT status FROM generations WHERE id=11").fetchone()[0]
    audit = {"schema": "cityverse.gen11-zero-terminal-release/v1", "roundId": core["roundId"],
             "roundSequence": 304,
             "roundReleaseSha256": "1e39ece4870b2ba7aba168f21319dd68b9820f59268bfe687d889b75b173a9ab",
             "generation": 11, "historicalStatusSha256": hashlib.sha256(raw.encode()).hexdigest(),
             "historicalRequested": 50, "historicalExecutionOutcome": "failed",
             "coreZeroEnvelope": envelope(core), "nativeZeroEnvelope": envelope(native),
             "physicalPostEnvelope": envelope(physical), "writerFence": fence,
             "observedAt": now, "mutationAuthorized": False}
    return envelope(audit), raw


def test_gen11_terminal_zero_release_preserves_failure_and_appends_zero(tmp_path):
    now = time.time(); store = _gen11_failed_store(tmp_path); audit, original = _gen11_audit(store, now)
    result = store.complete_gen11_terminal_zero_release(audit, now=now)
    assert result["historicalGeneration"] == 11 and result["nextGeneration"] == 12
    assert store.current()["desired"] == dict.fromkeys(("embb", "urllc", "mmtc", "v2x"), 0)
    with store.connect() as db:
        assert db.execute("SELECT status FROM generations WHERE id=11").fetchone()[0] == original
        assert db.execute("SELECT generation_id,next_generation_id FROM ue_terminal_zero_releases").fetchone() == (11, 12)


@pytest.mark.parametrize("change", ["generation", "round", "stale", "status"])
def test_gen11_terminal_zero_release_fails_closed(tmp_path, change):
    now = time.time(); store = _gen11_failed_store(tmp_path); audit, _ = _gen11_audit(store, now)
    evidence = audit["evidence"]
    if change == "generation": evidence["generation"] = 12
    elif change == "round": evidence["roundSequence"] = 303
    elif change == "stale": evidence["observedAt"] = now - 16
    else: evidence["historicalStatusSha256"] = "0" * 64
    audit["sha256"] = hashlib.sha256(json.dumps(evidence, sort_keys=True,
        separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    with pytest.raises(Exception):
        store.complete_gen11_terminal_zero_release(audit, now=now)
    assert store.current()["generation"] == 11


def test_other_failed_generation_remains_blocked(tmp_path):
    store = GenerationStore(tmp_path / "state.db")
    current, _ = store.request({"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0})
    failed = current["result"]; failed["status"] = "failed"; store.save(failed)
    controller = UEController(store)
    assert controller.mutation_blocker(dict.fromkeys(("embb", "urllc", "mmtc", "v2x"), 0))


def test_gen11_terminal_successor_survives_restart_and_accepts_idempotent_zero(tmp_path):
    now = time.time(); store = _gen11_failed_store(tmp_path); audit, _ = _gen11_audit(store, now)
    store.complete_gen11_terminal_zero_release(audit, now=now)
    restarted = UEController(GenerationStore(store.path))
    zero = dict.fromkeys(("embb", "urllc", "mmtc", "v2x"), 0)
    assert restarted.mutation_blocker(zero) is None
    result = asyncio.run(restarted.request(zero))
    assert result["generation"] == 12 and result["requested"] == 0
    assert GenerationStore(store.path).current()["generation"] == 12


class _WatchdogDriver:
    def __init__(self): self.cleaned = []
    def cleanup(self, generation, _): self.cleaned.append(generation)


def _watchdog_fixture(tmp_path, monkeypatch):
    clock = [1000.]
    monkeypatch.setattr(time, 'time', lambda: clock[0])
    store = GenerationStore(tmp_path / 'state.db')
    generation, _ = store.request(counts())
    clock[0] = 2001.
    good = EvidenceVerifier(stable_seconds=0).evaluate(generation, evidence(generation, clock[0]))
    assert good['status'] == 'established'
    return clock, store, generation, good


@pytest.mark.parametrize('field,value', [
    ('registered', True), ('pduEstablished', 1.0), ('failed', False),
    ('trafficVerified', 0), ('status', 'verification_unavailable'),
    ('observedAt', '1970-01-01T00:33:22+00:00'),
    ('observedAt', '1970-01-01T00:33:01+00:00'),
    ('observedAt', '1970-01-01T00:33:21'),
])
def test_invalid_observation_does_not_checkpoint(tmp_path, monkeypatch, field, value):
    _, store, _, good = _watchdog_fixture(tmp_path, monkeypatch)
    changed = deepcopy(good)
    changed[field] = value
    store.save(changed)
    assert store.current()['lastEstablishedAt'] is None


def test_old_generation_cannot_renew_and_zero_has_no_checkpoint(tmp_path, monkeypatch):
    _, store, _, good = _watchdog_fixture(tmp_path, monkeypatch)
    zero, _ = store.request(counts(0))
    store.save(good)
    assert store.current()['generation'] == zero['generation']
    assert store.current()['lastEstablishedAt'] is None


def test_out_of_order_good_cannot_move_anchor_back_or_save_time_forward(tmp_path, monkeypatch):
    clock, store, generation, good = _watchdog_fixture(tmp_path, monkeypatch)
    store.save(good)
    clock[0] = 2005.
    earlier = EvidenceVerifier(stable_seconds=0).evaluate(generation, evidence(generation, 2000.))
    store.save(earlier)
    assert store.current()['lastEstablishedAt'] == 2001.


def test_legacy_established_database_preserves_outage_window_on_upgrade(tmp_path, monkeypatch):
    _, store, generation, good = _watchdog_fixture(tmp_path, monkeypatch)
    # Old application schema/status, without a watchdog table or checkpoint.
    with store.connect() as db:
        db.execute('UPDATE generations SET status=? WHERE id=?',
                   (json.dumps(good), generation['generation']))
        db.execute('DROP TABLE ue_reconciliation_watchdogs')
    store = GenerationStore(store.path)
    driver = _WatchdogDriver()
    controller = UEController(store, adapter=_WatchdogDown(), driver=driver)
    controller.timeout = 900
    asyncio.run(controller.reconcile())
    asyncio.run(controller.reconcile())
    assert not driver.cleaned


@pytest.mark.parametrize('anchor', [float('inf'), 999999.])
def test_invalid_future_durable_checkpoint_cannot_disable_bounded_outage(tmp_path, monkeypatch, anchor):
    from backend.onprem.runtime.ue import EvidenceUnavailable
    clock, store, _, good = _watchdog_fixture(tmp_path, monkeypatch)
    store.save(good)
    store.save(dict(good, status='verification_unavailable', observedAt=None))
    with store.connect() as db:
        db.execute('UPDATE ue_reconciliation_watchdogs SET last_established=?', (anchor,))
    clock[0] = 5000.
    driver = _WatchdogDriver()
    controller = UEController(store, adapter=_WatchdogDown(), driver=driver)
    controller.timeout = 900
    # Explicit refusal is safe; silent indefinite deferral is not.
    try:
        asyncio.run(controller.reconcile())
    except (EvidenceUnavailable, ValueError):
        return
    assert driver.cleaned


def counts(n=1):
    return dict(embb=n, urllc=0, mmtc=0, v2x=0)


def evidence(generation, now):
    rows = []
    for index, item in enumerate(generation["allocation"]):
        name = item["slice"]
        sst, sd, subnet = {"embb": (1, "000001", 101), "urllc": (2, "000002", 102), "mmtc": (3, "000004", 103), "v2x": (4, "000005", 104)}[name]
        ip = f"10.{subnet}.{index // 250}.{index % 250 + 1}"
        common = {"observedAt": timestamp(now), "sessionId": "1"}
        rows.append({"supi": item["supi"], "generation": generation["generation"],
                     "amf": {**common, "registered": True},
                     "smf": {**common, "established": True, "sessionCount": 1, "sst": sst, "sd": sd,
                             "dnn": "internet", "ip": ip, "upf": f"upf-{name}"},
                     "upf": {**common, "upf": f"upf-{name}", "ip": ip, "pfcpSeid": str(index + 1), "uplinkTeid": index + 1, "downlinkTeid": index + 2},
                     "ue": {**common, "running": True, "podUid": f"pod{index}", "tun": "uesimtun0", "ip": ip},
                     "traffic": {**common, "success": True, "podUid": f"pod{index}", "sourceIp": ip,
                                 "interface": "uesimtun0", "endpoint": ENDPOINTS[name], "transmitted": 1, "received": 1}})
    return {"schemaVersion": "cityverse.evidence/v1", "generation": generation["generation"], "observedAt": timestamp(now),
            "sources": {name: {"available": True, "source": f"test-fixture:{name}", "observedAt": timestamp(now)} for name in ("ue", "amf", "smf", "upf", "traffic")},
            "ues": rows, "endpoints": dict(ENDPOINTS),
            "subscriberPool": {"verifiedCount": 1000, "credentialsMatched": True},
            "gnb": {name: {"ngapAssociated": True, "observedAt": timestamp(now)} for name in counts()}}


def test_zero_release_reports_inventory_limitation_before_unneeded_traffic(tmp_path):
    generation,_=GenerationStore(tmp_path/'state.db').request(counts(0))
    now=time.time();data=evidence(generation,now)
    data['sources']['smf']['inventoryComplete']=False
    data['sources']['traffic']['available']=False
    result=EvidenceVerifier().evaluate(generation,data,now)
    assert result['status']=='verification_unavailable'
    assert 'complete context inventory' in result['errors'][0]


def test_zero_release_uses_complete_inventory_without_traffic_probe(tmp_path):
    generation, _ = GenerationStore(tmp_path / 'state.db').request(counts(0))
    now = generation['created'] + 1
    data = evidence(generation, now)
    data['sources']['smf']['inventoryComplete'] = True
    data['sources']['traffic']['available'] = False
    result = EvidenceVerifier(stable_seconds=0).evaluate(generation, data, now)
    assert result['status'] == 'stopped'
    assert result['trafficVerified'] == 0


def test_cross_vm_skew_is_allowed_only_for_ue_upf_and_traffic_evidence(tmp_path):
    generation, _ = GenerationStore(tmp_path / 'state.db').request(counts())
    now = generation['created'] + 1
    data = evidence(generation, now)
    data['sources']['upf']['observedAt'] = timestamp(now + 4)
    data['sources']['ue']['observedAt'] = timestamp(now + 4)
    data['sources']['traffic']['observedAt'] = timestamp(now + 4)
    data['ues'][0]['upf']['observedAt'] = timestamp(now + 4)
    data['ues'][0]['ue']['observedAt'] = timestamp(now + 4)
    data['ues'][0]['traffic']['observedAt'] = timestamp(now + 4)
    result = EvidenceVerifier(stable_seconds=0).evaluate(generation, data, now)
    assert result['pduEstablished'] == 1
    assert result['trafficVerified'] == 1
    data['sources']['upf']['observedAt'] = timestamp(now + 8)
    refused = EvidenceVerifier(stable_seconds=0).evaluate(generation, data, now)
    assert refused['status'] == 'verification_unavailable'


def test_zero_after_pods_release_does_not_require_subscriber_launch_preflight(tmp_path):
    generation,_=GenerationStore(tmp_path/'state.db').request(counts(0))
    data=evidence(generation,time.time());data['subscriberPool']={}
    driver=KubeadmDriver('onprem-test')
    driver.kubectl=lambda *args,**kwargs: {'metadata':{'labels':{'cityverse.io/platform':'kubeadm'}}} if 'namespace' in args else {'items':[]}
    driver.reconcile(generation,data)


def test_zero_intent_resumes_ran_observation_after_old_pods_retire():
    driver = KubeadmDriver('onprem-test')
    pods = []
    driver.kubectl = lambda *args, **kwargs: {'items': pods}
    generation = {'generation': 189, 'desired': counts(0)}
    assert driver.retirement_required(generation) is False
    pods.append({'metadata': {'labels': {'cityverse.io/generation': '186'}}})
    assert driver.retirement_required(generation) is True


@pytest.mark.parametrize("n", [0, 1, 249, 250, 251, 999, 1000])
def test_exact_allocation_and_shards(n):
    allocation = allocate(validate_counts(counts(n)))
    result = shards(allocation)
    assert len({item["supi"] for item in allocation}) == n
    assert sum(len(item["supis"]) for item in result) == n
    assert all(len(item["supis"]) <= 50 for item in result)
    assert all(len({next(ue["credentialGroup"] for ue in allocation if ue["supi"] == supi) for supi in item["supis"]}) == 1 for item in result)


@pytest.mark.parametrize("bad", [-1, 1001, 1.2, True, "1", None])
def test_reject_invalid(bad):
    with pytest.raises(ValueError):
        validate_counts(counts(bad))


def test_cross_slice_and_total_boundary():
    mixed = dict(embb=400, urllc=200, mmtc=300, v2x=100)
    result = shards(allocate(validate_counts(mixed)), 250)
    assert [len(shard["supis"]) for shard in result] == [250, 150, 100, 100, 150, 150, 100]
    with pytest.raises(ValueError):
        validate_counts(dict(mixed, v2x=101))
    with pytest.raises(ValueError):
        validate_counts({"embb": 1})


def test_persistence_idempotency_concurrency(tmp_path):
    path = tmp_path / "state.db"
    store = GenerationStore(path)
    with ThreadPoolExecutor(4) as pool:
        records = list(pool.map(lambda _: store.request(counts(251))[0], range(8)))
    assert {record["generation"] for record in records} == {1}
    assert GenerationStore(path).current()["allocation"] == records[0]["allocation"]
    newer, _ = store.request(counts(0))
    store.save({"generation": 1, "status": "established"})
    assert store.current()["generation"] == newer["generation"] == 2


def test_stability_requires_continuous_fresh_observations(tmp_path):
    generation, _ = GenerationStore(tmp_path / "state.db").request(counts())
    start = generation["created"] + 1
    verifier = EvidenceVerifier()
    for elapsed in range(0, 61, 10):
        result = verifier.evaluate(generation, evidence(generation, start + elapsed), start + elapsed)
    assert result["status"] == "established"
    result = verifier.evaluate(generation, evidence(generation, start + 80), start + 80)
    assert result["status"] == "verifying_traffic"  # observation gap resets timer


def test_kernel_or_collector_epoch_change_resets_stable_window(tmp_path):
    generation, _ = GenerationStore(tmp_path / "state.db").request(counts())
    start = generation["created"] + 1
    verifier = EvidenceVerifier()
    for elapsed in range(0, 61, 10):
        data = evidence(generation, start + elapsed)
        data["sources"]["upf"]["epoch"] = "namespace-before"
        result = verifier.evaluate(generation, data, start + elapsed)
    assert result["status"] == "established"
    data = evidence(generation, start + 62)
    data["sources"]["upf"]["epoch"] = "namespace-after"
    result = verifier.evaluate(generation, data, start + 62)
    assert result["status"] == "verifying_traffic"


def test_stability_uses_observation_time_not_collector_completion(tmp_path):
    generation, _ = GenerationStore(tmp_path / "state.db").request(counts())
    start = int(generation["created"]) + 1
    verifier = EvidenceVerifier()
    # Native collection starts before evaluation; variable collection latency
    # must not promote an observation covering only 59 seconds to established.
    for elapsed in range(0, 61, 10):
        result = verifier.evaluate(generation, evidence(generation, start + elapsed), start + elapsed + 1)
    assert result["status"] == "verifying_traffic"
    assert result["stableSince"] == timestamp(start + 1)
    result = verifier.evaluate(generation, evidence(generation, start + 61), start + 65)
    assert result["status"] == "established"
    assert result["observedAt"] == timestamp(start + 61)


def test_future_clock_tolerance_does_not_earn_stability_time(tmp_path):
    generation, _ = GenerationStore(tmp_path / "state.db").request(counts())
    start = generation["created"] + 1
    verifier = EvidenceVerifier()
    for elapsed in range(0, 60, 10):
        verifier.evaluate(generation, evidence(generation, start + elapsed), start + elapsed)
    result = verifier.evaluate(generation, evidence(generation, start + 60), start + 59.5)
    assert result["status"] == "verifying_traffic"


@pytest.mark.parametrize("fraction", [0.0000002, 0.0000007])
def test_stability_boundary_keeps_raw_and_serialized_clocks_separate(tmp_path, fraction):
    generation, _ = GenerationStore(tmp_path / "state.db").request(counts())
    start = int(generation["created"]) + 1 + fraction
    verifier = EvidenceVerifier()
    for elapsed in range(0, 61, 10):
        result = verifier.evaluate(generation, evidence(generation, start + elapsed), start + elapsed)
    assert result["status"] == "established"


@pytest.mark.parametrize("change", ["missing_source", "stale", "wrong_generation", "future", "wrong_ip", "wrong_upf", "wrong_tun", "duplicate", "missing_pdu", "extra_session", "backend_probe", "residual", "same_tun", "same_pfcp", "same_teid", "wrong_endpoint", "row_generation", "bool_fields"])
def test_false_completion_is_rejected(tmp_path, change):
    generation, _ = GenerationStore(tmp_path / "state.db").request(counts(2))
    now = generation["created"] + 1
    data = evidence(generation, now)
    row = data["ues"][0]
    if change == "missing_source": data["sources"]["upf"]["available"] = False
    if change == "stale": data["observedAt"] = timestamp(now - 100)
    if change == "future": data["observedAt"] = timestamp(now + 100)
    if change == "wrong_generation": data["generation"] += 1
    if change == "wrong_ip": row["smf"]["ip"] = "10.102.0.2"
    if change == "wrong_upf": row["upf"]["upf"] = "upf-v2x"
    if change == "wrong_tun": row["traffic"]["interface"] = "eth0"
    if change == "duplicate": data["ues"].append(deepcopy(row))
    if change == "missing_pdu": row["smf"]["established"] = False
    if change == "extra_session": row["smf"]["sessionCount"] = 2
    if change == "backend_probe": row["traffic"]["podUid"] = "backend"
    if change == "residual": data["ues"].append({"supi": "imsi-999", "generation": 0})
    if change == "same_tun":
        data["ues"][1]["ue"]["podUid"] = row["ue"]["podUid"]
        data["ues"][1]["traffic"]["podUid"] = row["ue"]["podUid"]
    if change == "same_pfcp": data["ues"][1]["upf"]["pfcpSeid"] = row["upf"]["pfcpSeid"]
    if change == "same_teid": data["ues"][1]["upf"]["uplinkTeid"] = row["upf"]["uplinkTeid"]
    if change == "wrong_endpoint":
        data["endpoints"]["embb"] = "wrong-n6"
        for item in data["ues"]: item["traffic"]["endpoint"] = "wrong-n6"
    if change == "row_generation": row["generation"] = 0
    if change == "bool_fields":
        row["smf"]["sst"] = row["smf"]["sessionCount"] = True
        row["upf"]["pfcpSeid"] = row["upf"]["uplinkTeid"] = row["upf"]["downlinkTeid"] = True
        row["traffic"]["received"] = row["traffic"]["transmitted"] = True
    result = EvidenceVerifier(stable_seconds=0).evaluate(generation, data, now)
    assert result["status"] != "established"


def test_997_is_not_1000(tmp_path):
    generation, _ = GenerationStore(tmp_path / "state.db").request(counts(1000))
    now = generation["created"] + 1
    data = evidence(generation, now)
    data["ues"] = data["ues"][:997]
    result = EvidenceVerifier(stable_seconds=0).evaluate(generation, data, now)
    assert result["requested"] == 1000
    assert result["trafficVerified"] == 997
    assert result["status"] != "established"


def test_restart_does_not_reuse_completion(tmp_path):
    store = GenerationStore(tmp_path / "state.db")
    generation, _ = store.request(counts())
    store.save({"generation": generation["generation"], "status": "established"})
    controller = UEController(store)
    assert controller.status()["status"] == "verification_unavailable"
    assert controller.status()["registered"] == 0
    result = asyncio.run(controller.reconcile())
    assert result["status"] == "verification_unavailable"


@pytest.mark.parametrize("context", ["", "arn:aws:eks:test", "kind-local", "docker-desktop"])
def test_driver_never_falls_back_to_context(context):
    with pytest.raises(ValueError):
        KubeadmDriver(context)


def test_manifest_secrets_are_mounted_not_embedded():
    manifest = KubeadmDriver("onprem-test").pod_manifest(1, 0, shards(allocate(counts()))[0])
    assert manifest["spec"]["volumes"][0]["secret"]["secretName"] == "cityverse-ue-credentials"
    assert manifest["spec"]["containers"][0]["command"][-1] == "1"
    assert "credentials" not in [mount["name"] for mount in manifest["spec"]["containers"][0]["volumeMounts"]]


def test_api_invalid_request_preserves_generation(tmp_path, monkeypatch):
    from backend.onprem.api import server as onprem_server
    from starlette.testclient import TestClient
    controller = UEController(GenerationStore(tmp_path / "state.db"))
    monkeypatch.setattr(onprem_server, "ue_controller", controller)
    with TestClient(onprem_server.app) as client:
        first = client.post("/api/onprem/ue", json=counts(50))
        assert first.status_code == 202
        assert client.post("/api/onprem/ue", json=counts(True)).status_code == 400
        assert client.post("/api/onprem/ue", json=counts(501)).status_code == 400
        repeated = client.post("/api/onprem/ue", json=counts(50)).json()
        assert repeated["generation"] == first.json()["generation"]
        status = client.get("/api/onprem/ue/status").json()
        assert status["requested"] == 50
        assert status["registered"] == status["trafficVerified"] == 0


def test_generation_mutation_gate_blocks_residual_gen186_even_for_zero(tmp_path, monkeypatch):
    store = GenerationStore(tmp_path / "state.db")
    generation, _ = store.request(counts())
    controller = UEController(store)
    monkeypatch.setattr(controller, "status", lambda: {
        "generation": generation["generation"], "status": "verification_unavailable",
        "errors": ["Residual UE evidence from another generation"],
        "perUe": [{"supi": generation["allocation"][0]["supi"], "generation": 186}],
    })
    assert controller.mutation_blocker(counts(0)) == (
        "Current UE generation requires operator reconciliation before resize or retirement")


def test_generation_mutation_gate_allows_explicit_zero_for_healthy_fleet(tmp_path, monkeypatch):
    store = GenerationStore(tmp_path / "state.db")
    generation, _ = store.request(counts())
    controller = UEController(store)
    monkeypatch.setattr(controller, "status", lambda: {
        "generation": generation["generation"], "status": "established", "errors": [],
        "perUe": [{"supi": generation["allocation"][0]["supi"],
                   "generation": generation["generation"]}],
    })
    assert controller.mutation_blocker(counts(0)) is None


@pytest.mark.parametrize("drift", [None, "resize", "generation", "allocation", "missing", "duplicate", "stale", "errors"])
@pytest.mark.parametrize("phase", ["registering", "establishing_pdu", "verifying_traffic"])
def test_partial_registration_accepts_only_fresh_owned_zero_intent(tmp_path, monkeypatch, drift, phase):
    store = GenerationStore(tmp_path / "partial.db")
    generation, _ = store.request(counts(2))
    controller = UEController(store)
    observed = {"generation": generation["generation"], "status": phase, "errors": [],
                "observedAt": timestamp(), "perUe": [
                    {**row, "generation": generation["generation"], "registered": phase == "establishing_pdu" or index == 0,
                     "pduEstablished": index == 0,
                     "sessionId": "1" if index == 0 else None}
                    for index, row in enumerate(generation["allocation"])]}
    monkeypatch.setattr(controller, "status", lambda: observed)
    target = counts(0)
    if drift == "resize": target = counts(3)
    if drift == "generation": observed["perUe"][0]["generation"] += 1
    if drift == "allocation": observed["perUe"][0]["slice"] = "urllc"
    if drift == "missing": observed["perUe"].pop()
    if drift == "duplicate": observed["perUe"].append(deepcopy(observed["perUe"][0]))
    if drift == "stale": observed["observedAt"] = timestamp(time.time() - 10)
    if drift == "errors": observed["errors"] = ["Native evidence unavailable"]
    if drift:
        assert controller.mutation_blocker(target)
    else:
        result = asyncio.run(controller.request(target))
        assert result["generation"] == generation["generation"] + 1
        assert result["requested"] == 0
        assert result["status"] != "stopped"  # Retirement still needs native proof.


def test_process_fence_rejects_second_controller(tmp_path):
    store = GenerationStore(tmp_path / "state.db")
    one, two = UEController(store), UEController(store)
    one.acquire()
    try:
        with pytest.raises(RuntimeError, match="already owns"):
            two.acquire()
    finally:
        one.release()
    two.acquire()
    two.release()


def test_second_process_cannot_reset_live_state_before_lock(tmp_path):
    store = GenerationStore(tmp_path / "state.db")
    current, _ = store.request(counts())
    owner = UEController(store)
    owner.acquire()
    result = dict(current["result"], status="established", observedAt=timestamp())
    store.save(result)
    other = UEController(store)
    try:
        with pytest.raises(RuntimeError):
            other.acquire()
        assert store.current()["result"]["status"] == "established"
    finally:
        owner.release()


def test_native_oam_joins_identity_and_never_fabricates_tunnel():
    from backend.onprem.integrations.oam import NativeOamAdapter
    from backend.onprem.runtime.ue import BASE_IMSI
    supi = f"imsi-{BASE_IMSI}"
    urls = []
    def fetch(url):
        urls.append(url)
        if url.endswith('/nsmf-oam/v1/'):
            return {"status": "Service Available"}
        if url.endswith('/nsmf-oam/v1/sm-contexts'):
            context = {"SmContextRef": "context-123", "Supi": supi, "PDUSessionID": "1",
                       "Sst": "1", "Sd": "000001", "Dnn": "internet", "AnType": "3GPP_ACCESS",
                       "PDUAddress": "10.101.0.1", "UpCnxState": "ACTIVATED"}
            return {"SchemaVersion": "cityverse.smf-oam/v1", "InventoryComplete": False,
                    "Consistency": "non-atomic-sync-map-range", "Count": 1, "Contexts": [context]}
        if "registered-ue-context" in url:
            return [{"Supi": supi, "AccessType": "3GPP_ACCESS", "PduSessions": [{"PduSessionId": "1", "SmContextRef": "http://untrusted-origin/sm-contexts/context-123"}]}]
        return {"Supi": supi, "PDUSessionID": "1", "Sst": "1", "Sd": "000001", "Dnn": "internet", "PDUAddress": "10.101.0.1", "UpCnxState": "ACTIVATED", "Tunnel": None}
    result = NativeOamAdapter("http://amf", "http://smf", fetch=fetch).collect()
    assert urls[2] == "http://smf/nsmf-oam/v1/ue-pdu-session-info/context-123"
    assert result["ues"][0]["amf"]["registered"] is True
    assert "upf" not in result["ues"][0]["smf"]
    assert "upf" not in result["ues"][0]


def test_provisioning_idempotent_preserves_sqn_and_refuses_unsafe_drift():
    from backend.onprem.api.subscribers import provision
    groups = [{"key": "1" * 32, "opc": "2" * 32} for _ in range(4)]
    class FakeWebConsole:
        def __init__(self): self.rows = {}
        def request(self, method, path, body=None):
            if path == "/api/subscriber": return 200, list(self.rows.values())
            if method == "GET": return (200, deepcopy(self.rows[path])) if path in self.rows else (404, {})
            self.rows[path.removesuffix("/1")] = deepcopy(body)
            return 200, {}
    client = FakeWebConsole()
    first = provision(client, groups)
    row = next(iter(client.rows.values()))
    row["AuthenticationSubscription"]["sequenceNumber"] = "000000010000"
    second = provision(client, groups)
    assert first["changed"] == first["verifiedCount"] == 1000
    assert second["changed"] == 0
    assert first["contentChecksum"] == second["contentChecksum"]
    row["SessionManagementSubscriptionData"] = []
    with pytest.raises(RuntimeError, match="refusing unsafe"):
        provision(client, groups)
    assert next(iter(client.rows.values()))["AuthenticationSubscription"]["sequenceNumber"] == "000000010000"


def test_probe_executes_in_ue_pod_and_binds_tun():
    from backend.onprem.evidence.probe import TunProber
    from backend.onprem.runtime.ue import BASE_IMSI
    from types import SimpleNamespace
    supi = f"imsi-{BASE_IMSI}"
    calls = []
    def runner(args, **kwargs):
        calls.append(args)
        if "--dump" in args: output = supi
        elif "addr" in args: output = json.dumps([{"ifname": "uesimtun0", "addr_info": [{"local": "10.101.0.1"}]}])
        else: output = "1 packets transmitted, 1 received, 0% packet loss"
        return SimpleNamespace(returncode=0, stdout=output)
    driver = KubeadmDriver("onprem-test")
    pod = driver.pod_manifest(1, 0, shards(allocate(counts()))[0])
    pod["metadata"]["uid"] = "pod-uid"
    result = TunProber(driver, runner).probe(pod, supi, {"established": True, "sessionId": "1", "ip": "10.101.0.1"}, ENDPOINTS["embb"])
    assert result["traffic"]["success"] is True
    assert calls[-1][-7:] == ["-I", "uesimtun0", "-c", "1", "-W", "2", ENDPOINTS["embb"]]
    assert all("--context" in command and "onprem-test" in command for command in calls)


def test_ngap_gate_prevents_ue_apply(tmp_path):
    from types import SimpleNamespace
    from backend.onprem.runtime.ue import EvidenceUnavailable
    generation, _ = GenerationStore(tmp_path / "state.db").request(counts())
    observed = evidence(generation, time.time())
    observed["ues"] = []
    observed["gnb"]["embb"]["ngapAssociated"] = False
    commands = []
    def runner(args, **kwargs):
        commands.append(args)
        payload = {"metadata": {"labels": {"cityverse.io/platform": "kubeadm"}}} if "namespace" in args else {"items": []}
        return SimpleNamespace(returncode=0, stdout=json.dumps(payload))
    driver = KubeadmDriver("onprem-test", runner=runner)
    with pytest.raises(EvidenceUnavailable, match="NGAP"):
        driver.reconcile(generation, observed)
    assert all("apply" not in command for command in commands)


def test_upf_vm_clock_skew_is_bounded_before_ue_apply(tmp_path):
    from types import SimpleNamespace
    from backend.onprem.runtime.ue import EvidenceUnavailable
    generation, _ = GenerationStore(tmp_path / "state.db").request(counts())
    observed = evidence(generation, time.time())
    observed["ues"] = []
    observed["gnb"]["embb"]["ngapAssociated"] = False
    commands = []
    def runner(args, **kwargs):
        commands.append(args)
        payload = {"metadata": {"labels": {"cityverse.io/platform": "kubeadm"}}} if "namespace" in args else {"items": []}
        return SimpleNamespace(returncode=0, stdout=json.dumps(payload))
    driver = KubeadmDriver("onprem-test", runner=runner)
    observed["sources"]["upf"]["observedAt"] = timestamp(time.time() + 4)
    observed["sources"]["ue"]["observedAt"] = timestamp(time.time() + 4)
    with pytest.raises(EvidenceUnavailable, match="NGAP"):
        driver.reconcile(generation, observed)
    observed["sources"]["upf"]["observedAt"] = timestamp(time.time() + 30)
    with pytest.raises(EvidenceUnavailable, match="upf source"):
        driver.reconcile(generation, observed)
    assert all("apply" not in command for command in commands)


def test_timeout_requests_graceful_shutdown_when_collector_is_down(tmp_path):
    from backend.onprem.runtime.ue import EvidenceUnavailable
    store = GenerationStore(tmp_path / "state.db")
    generation, _ = store.request(counts())
    with store.connect() as db:
        db.execute("UPDATE generations SET created=?", (time.time() - 100,))
    class Unavailable:
        def observe(self, _generation): raise EvidenceUnavailable("Unavailable")
    class Driver:
        def __init__(self): self.cleaned = []
        def cleanup(self, generation, evidence):
            assert evidence is None
            self.cleaned.append(generation)
    driver = Driver()
    controller = UEController(store, adapter=Unavailable(), driver=driver)
    controller.timeout = 1
    result = asyncio.run(controller.reconcile())
    assert driver.cleaned == [generation["generation"]]
    assert result["status"] == "degraded"
    assert 'removed' not in ' '.join(result['errors'])


@pytest.mark.parametrize('restart', [False, True])
def test_established_generation_gets_observation_outage_window(tmp_path, monkeypatch, restart):
    from backend.onprem.runtime.ue import EvidenceUnavailable
    clock = [1000.]
    monkeypatch.setattr(time, 'time', lambda: clock[0])
    store = GenerationStore(tmp_path / 'state.db')
    generation, _ = store.request(counts())
    clock[0] = 2001.
    good = EvidenceVerifier(stable_seconds=0).evaluate(generation, evidence(generation, clock[0]))
    assert good['status'] == 'established'
    store.save(good)

    class Adapter:
        def observe(self, _):
            raise EvidenceUnavailable('fixture observation lost')

    class Driver:
        def __init__(self): self.cleaned = []
        def cleanup(self, generation, _): self.cleaned.append(generation)

    driver = Driver()
    if restart:
        store = GenerationStore(store.path)
    controller = UEController(store, adapter=Adapter(), driver=driver)
    controller.timeout = 900
    if restart:
        controller.acquire()
    try:
        first = asyncio.run(controller.reconcile())
        second = asyncio.run(controller.reconcile())
        assert first['status'] == second['status'] == 'verification_unavailable'
        assert first['observedAt'] is None and second['observedAt'] is None
        assert driver.cleaned == []  # Missing evidence is not an immediate UE stop.
        clock[0] = 2902.
        third = asyncio.run(controller.reconcile())
        assert driver.cleaned == [generation['generation']]
        assert third['status'] == 'degraded'  # Still bounded, never inferred zero.
    finally:
        controller.release()


def test_watchdog_uses_original_observation_not_save_time(tmp_path, monkeypatch):
    from backend.onprem.runtime.ue import EvidenceUnavailable
    clock = [1000.]
    monkeypatch.setattr(time, 'time', lambda: clock[0])
    store = GenerationStore(tmp_path / 'state.db')
    generation, _ = store.request(counts())
    clock[0] = 2005.
    good = EvidenceVerifier(stable_seconds=0).evaluate(generation, evidence(generation, 2000.))
    assert good['status'] == 'established'
    store.save(good)
    store.save(dict(good, status='verification_unavailable', observedAt=None))
    class Adapter:
        def observe(self, _): raise EvidenceUnavailable('fixture')
    class Driver:
        def __init__(self): self.cleaned = []
        def cleanup(self, generation, _): self.cleaned.append(generation)
    driver = Driver()
    controller = UEController(store, adapter=Adapter(), driver=driver)
    controller.timeout = 900
    clock[0] = 2901.
    asyncio.run(controller.reconcile())
    assert driver.cleaned == [generation['generation']]


@pytest.mark.parametrize('expired', [False, True])
def test_termination_uses_release_observer_not_traffic(tmp_path, expired):
    store=GenerationStore(tmp_path/'state.db')
    generation,_=store.request(counts())
    if expired:
        with store.connect() as db: db.execute('UPDATE generations SET created=?',(time.time()-100,))
    calls=[]
    class Adapter:
        def observe(self,_): raise AssertionError('Positive traffic observer must not gate retirement')
        def observe_release(self,value): calls.append(('release',value)); return {'ues':[]}
    class Driver:
        def retirement_required(self,_): return True
        def reconcile(self,_,evidence): calls.append(('retire',evidence))
        def cleanup(self,_,evidence): calls.append(('cleanup',evidence)); return False
    controller=UEController(store,adapter=Adapter(),driver=Driver())
    controller.timeout=1
    result=asyncio.run(controller.reconcile())
    assert ('release',generation['generation']) in calls
    assert any(item[0]==('cleanup' if expired else 'retire') for item in calls)
    assert result['status'] != 'established'


def test_kubeadm_selector_never_reads_legacy_runtime(tmp_path, monkeypatch):
    from backend.onprem.api import server as onprem_server
    from starlette.testclient import TestClient
    class ForbiddenLegacy:
        def snapshot(self, **kwargs): raise AssertionError("Legacy runtime was called")
    controller = UEController(GenerationStore(tmp_path / "state.db"))
    monkeypatch.setattr(onprem_server, "ue_controller", controller)
    monkeypatch.setenv("CITYVERSE_ONPREM_RUNTIME", "kubeadm")
    monkeypatch.setattr(onprem_server.service, "kubernetes", ForbiddenLegacy())
    with TestClient(onprem_server.app) as client:
        assert client.get("/health").json()["runtimeSelector"] == "kubeadm"
        assert client.get("/free5gc/status").json()["status"] == "not_configured"
        assert client.post("/events/trigger", json={"event_type": "medical"}).status_code == 409


def test_native_read_only_health_distinguishes_configured_from_mutations(tmp_path, monkeypatch):
    from backend.onprem.api import server as onprem_server
    from types import SimpleNamespace
    controller = UEController(GenerationStore(tmp_path / 'state.db'), adapter=SimpleNamespace(driver=object()))
    monkeypatch.setattr(onprem_server, 'ue_controller', controller)
    monkeypatch.setenv('CITYVERSE_ONPREM_RUNTIME', 'kubeadm')
    health = onprem_server.service.runtime_status()
    assert health['kubernetes']['configured'] is True
    assert health['kubernetes']['mutationsEnabled'] is False
    assert health['status'] == 'degraded'


def test_default_ue_images_are_digest_pinned(monkeypatch):
    from backend.onprem.runtime.kubeadm import INIT_IMAGE, configured_driver
    driver = KubeadmDriver('cityverse-kubeadm-lab')
    assert driver.init_image == INIT_IMAGE
    assert all('@sha256:' in image and len(image.split('@sha256:')[1]) == 64 for image in (driver.image, driver.init_image))
    monkeypatch.setenv('CITYVERSE_ONPREM_UE_MUTATIONS_ENABLED', 'true')
    monkeypatch.setenv('CITYVERSE_ONPREM_KUBE_CONTEXT', 'cityverse-kubeadm-lab')
    monkeypatch.delenv('CITYVERSE_ONPREM_UE_INIT_IMAGE', raising=False)
    assert configured_driver().init_image == INIT_IMAGE


def test_ue_ramp_defaults_and_manifest_use_actual_tempo_option():
    driver = KubeadmDriver('onprem-test')
    assert driver.batch_interval == 30 and driver.tempo_ms == 500
    manifest = driver.pod_manifest(1, 0, shards(allocate(counts()))[0])
    command = manifest['spec']['containers'][0]['command']
    assert command[command.index('-t') + 1] == '500'
    assert command[command.index('-n') + 1] == '1'


@pytest.mark.parametrize('tempo', [0, -1, True, 1.5, 60001])
def test_invalid_ue_ramp_tempo_is_rejected(tempo):
    with pytest.raises(ValueError, match='tempo_ms'):
        KubeadmDriver('onprem-test', tempo_ms=tempo)
