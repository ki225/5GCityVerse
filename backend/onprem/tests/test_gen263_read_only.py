import json
import hashlib
import base64
import sqlite3
from types import SimpleNamespace
from datetime import datetime, timezone

import pytest

from backend.onprem.runtime.exceptional_recovery import SUPIS, V2X_IMAGE, Gen263ExceptionalRecovery
from backend.onprem.runtime.gen263_read_only import (
    Gen263ReadOnlyObserver, KubectlReadOnlyTransport, ReadOnlyGenerationStore,
    AMF_OAM_PATH, UPF_PATHS, POD_PREFIXES, PINNED_UIDS, pod_incarnations, preflight,
    ReadOnlyPolicyOwner,
)
from backend.onprem.runtime.ue import EvidenceUnavailable, SLICES, timestamp
from backend.onprem.runtime import gen263_read_only as read_only


class FakeTransport:
    def __init__(self, uid="cluster-1", ue_pods=None):
        self.uid, self.ue_pods = uid, ue_pods or []
        self.commands = []

    def get(self, *args):
        self.commands.append(args)
        if args[1] == "namespace":
            return {"metadata": {"uid": self.uid}}
        return {"items": fake_native_pods() + self.ue_pods}

    def get_raw(self, path):
        now = 1_800_000_000
        if path == AMF_OAM_PATH:
            return [{"Supi": supi, "AccessType": "3GPP_ACCESS", "PduSessions": None,
                     "ueAmbrObservation": {"source": "amf-active-ue-context",
                       "observedAt": timestamp(now - 60),
                       "nfInstanceId": "23e12894-5c6a-4fb4-8bd0-010000000001",
                       "supi": supi, "amfUeNgapId": str(amf), "ranUeNgapId": str(ran)}}
                    for supi, amf, ran in (("imsi-208930100000389", 680, 3870),
                                           ("imsi-208930100000437", 732, 3887))]
        name = next(name for name, value in UPF_PATHS.items() if value == path)
        return {"schemaVersion": "cityverse.upf/v1", "source": "gtp5g-netlink",
                "available": True, "upf": "upf-" + name, "errors": [],
                "observedAt": timestamp(now), "epoch": "epoch-" + name,
                "sessions": [], "pdrs": [], "qers": [], "residuals": []}

    def read_callback_lineage(self):
        return ({"metadata": {"name": "cityverse-af-callback", "namespace": "free5gc-onprem",
                              "uid": "pvc-uid"}, "status": {"phase": "Bound"},
                 "spec": {"volumeName": "cityverse-af-callback"}},
                {"metadata": {"name": "cityverse-af-callback", "uid": "pv-uid"},
                 "status": {"phase": "Bound"}, "spec": {
                   "claimRef": {"uid": "pvc-uid", "name": "cityverse-af-callback",
                                "namespace": "free5gc-onprem"},
                   "local": {"path": "/var/lib/cityverse-af-callback"},
                   "persistentVolumeReclaimPolicy": "Retain"}})

    def read_callback_journal(self, _pod):
        return {"schemaVersion": "cityverse.callback-journal-read/v1",
                "actions": 0, "receipts": 0, "sha256": "a" * 64}

    def read_smf_token(self):
        return "T" * 64

    def read_smf_inventory(self, _pod, token):
        assert token == "T" * 64
        return {"SchemaVersion": "cityverse.smf-oam/v2",
                "InventoryComplete": True,
                "Consistency": "atomic-membership-and-projection",
                "BootEpoch": "ce519c2d-fac4-49f6-92ee-7480a402ecae",
                "ObservedAt": datetime.fromtimestamp(1_800_000_000, timezone.utc).isoformat().replace("+00:00", "Z"),
                "Count": 0, "Contexts": []}


class NewPcfTransport(FakeTransport):
    def __init__(self, now, fault=None):
        super().__init__()
        self.now, self.fault = now, fault
        self.pod_reads = 0
        self.new_uid = "fdf6eb7c-839c-4df1-8d51-0e07e0e995f8"

    def get(self, *args):
        result = super().get(*args)
        if args[1] != "pods":
            return result
        self.pod_reads += 1
        for pod in result["items"]:
            name = pod["metadata"]["name"]
            if name.startswith(POD_PREFIXES["pcf"]):
                pod["metadata"]["uid"] = self.new_uid
                pod["spec"]["containers"][0]["image"] = (
                    "docker.io/cityverse/pcf@" + read_only.PCF_BOOT_IMAGE_DIGEST)
                pod["status"]["containerStatuses"][0]["imageID"] = (
                    "docker.io/cityverse/pcf@" + read_only.PCF_BOOT_IMAGE_DIGEST)
                pod["status"]["containerStatuses"][0]["state"]["running"]["startedAt"] = (
                    timestamp(self.now - 2))
                if self.fault == "wrong_image":
                    pod["spec"]["containers"][0]["image"] = "docker.io/example@sha256:" + "a" * 64
                if self.fault == "pod_drift" and self.pod_reads >= 4:
                    pod["metadata"]["uid"] = "later-pcf-uid"
            if self.fault == "other_uid" and name.startswith(POD_PREFIXES["amf"]):
                pod["metadata"]["uid"] = "unexpected-amf-uid"
        return result

    def read_pcf_boot_receipt(self, _pod):
        value = {"schemaVersion": 1, "source": "pcf-process-pre-listener",
                 "bootEpoch": "a" * 32, "observedAt": timestamp(self.now - 1),
                 "podUid": self.new_uid, "pid": 1,
                 "binarySha256": read_only.PCF_BOOT_BINARY_DIGEST,
                 "nfInstanceId": read_only.PCF_NF_INSTANCE_ID,
                 "preListenerPoolsEmpty": True, "ueCount": 0,
                 "appSessionCount": 0, "bdtPolicyCount": 0,
                 "priorEpochState": "unknown"}
        if self.fault == "missing":
            return None
        if self.fault == "stale":
            value["observedAt"] = timestamp(self.now - 100)
        if self.fault == "replay":
            value["podUid"] = PINNED_UIDS["pcf"]
        if self.fault == "wrong_binary":
            value["binarySha256"] = "sha256:" + "b" * 64
        if self.fault == "nonzero":
            value["appSessionCount"] = 1
        return value


class FakeRound:
    def observe(self):
        return {"available": True, "activeRound": False, "activeBatch": False,
                "groupPolicyActions": 0}


class FakePolicy:
    def observe(self, *, round_source=None, upf_sources=None):
        return {"available": True, "source": "registered-durable-policy-journals/v1",
                "observedAt": 1_800_000_000,
                "journalCount": 1,
                "registeredActionsSafe": True, "groupQerInventoryComplete": False,
                "serviceGroupQerOwnerState": "unknown", "externalPolicyState": "unknown",
                "roundGroupActions": 0, "nativeQers": 0,
                "recordsSha256": "a" * 64}


def fake_native_pods():
    return [{"metadata": {"name": prefix + "pod", "namespace": "free5gc-onprem",
                           "uid": PINNED_UIDS.get(name, "uid-" + name)},
             "spec": {"volumes": [{"name": "state", "persistentVolumeClaim": {
                        "claimName": "cityverse-af-callback"}}] if name == "callback" else [],
                      "containers": [{"name": name, "volumeMounts": [
                          {"name": "state", "mountPath": "/state"}]
                          if name == "callback" else []}]},
             "status": {"phase": "Running", "containerStatuses": [{
                 "name": name, "ready": True, "imageID": "docker.io/example@" +
                    (V2X_IMAGE if name == "gnb-v2x" else "sha256:" + "a" * 64),
                 "state": {"running": {"startedAt": "2026-10-04T00:00:00Z"}}}]}}
            for name, prefix in POD_PREFIXES.items()]


class FakeGnb:
    def __init__(self, now, *, v2x=None, stale=False):
        self.now = now
        self.v2x = sorted(SUPIS) if v2x is None else v2x
        self.stale = stale
        self.calls = 0

    def observe_gnb_contexts(self, *, parallel=False):
        assert parallel is True
        self.calls += 1
        return {"readouts": {name: {"supis": self.v2x if name == "v2x" else [],
                 "ueCount": len(self.v2x) if name == "v2x" else 0,
                 "observedAt": timestamp(self.now - (30 if self.stale else 0))}
                 for name in SLICES}}


def test_old_pcf_unknown_observation_allows_only_staged_first_step():
    now = 1_800_000_000
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1", transport=FakeTransport(),
                                      gnb_driver=FakeGnb(now), round_owner=FakeRound(),
                                      policy_owner=FakePolicy(),
                                      clock=lambda: now)
    observation = observer.observe()
    service = object.__new__(Gen263ExceptionalRecovery)
    service.cluster_uid, service.clock = "cluster-1", lambda: now
    with pytest.raises(EvidenceUnavailable, match="Current callback write fence"):
        service._initial(observation)
    assert observation["pcf"]["preResetState"] == "unknown"
    assert observation["policy"]["externalPolicyState"] == "unknown"
    assert observation["policy"]["scope"] == "this-service-durable-journals"
    assert observation["policy"]["serviceGroupQerOwnerState"] == "unknown"
    assert observer.last_receipt["sources"]["gnbs"]["supis"]["v2x"] == sorted(SUPIS)
    assert observer.last_receipt["sources"]["pcfPolicy"]["newEpochBootAttestationAvailable"] is False
    assert observer.last_receipt["sources"]["pcfPolicy"]["newEpochCurrentStateAvailable"] is False
    assert observer.last_receipt["sources"]["amf"]["available"] is True
    assert observer.last_receipt["sources"]["smf"]["complete"] is True
    assert observer.last_receipt["sources"]["callback"]["pvcUid"] == "pvc-uid"
    assert "T" * 64 not in json.dumps(observer.last_receipt)
    assert all(observer.last_receipt["sources"]["upf-" + name]["qers"] == 0 for name in SLICES)
    assert observer.last_receipt["available"] is True
    pcf_policy = observer.last_receipt["sources"]["pcfPolicy"]
    assert pcf_policy["observedAt"] == now
    assert pcf_policy["recordsSha256"] == "a" * 64
    assert pcf_policy["source"] == "registered-durable-policy-journals/v1"
    assert observer.last_receipt["sources"]["smf"]["nativeObservedAt"]


def test_amf_oam_null_is_unavailable_not_empty_inventory():
    class NullAmfTransport(FakeTransport):
        def get_raw(self, path):
            return None if path == AMF_OAM_PATH else super().get_raw(path)

    now = 1_800_000_000
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1",
        transport=NullAmfTransport(), gnb_driver=FakeGnb(now),
        round_owner=FakeRound(), policy_owner=FakePolicy(), clock=lambda: now)
    with pytest.raises(EvidenceUnavailable, match="AMF exact UE context count changed"):
        observer.observe()


def new_pcf_observation(fault=None):
    now = 1_800_000_000
    transport = NewPcfTransport(now, fault)
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1", transport=transport,
        gnb_driver=FakeGnb(now), round_owner=FakeRound(),
        policy_owner=FakePolicy(), clock=lambda: now)
    expected = {name: pod["metadata"]["uid"] for name, pod in
                zip(POD_PREFIXES, fake_native_pods())}
    return observer, transport, expected


def test_new_pcf_boot_receipt_is_separate_from_current_state():
    observer, transport, expected = new_pcf_observation()
    value = observer.observe(expected_pod_uids=expected, changing="pcf")
    boot = value["pcf"]["bootAttestation"]
    assert boot["podUid"] == transport.new_uid
    assert boot["bootEpoch"] == value["pcf"]["bootEpoch"]
    assert boot["priorEpochState"] == "unknown"
    assert boot["bootObservedAt"] < boot["observedAt"]
    assert value["pcf"]["currentState"]["available"] is False
    assert value["callback"]["readWriteFence"] == "unavailable"
    service = object.__new__(Gen263ExceptionalRecovery)
    service.clock = lambda: 1_800_000_000
    with pytest.raises(EvidenceUnavailable, match="New PCF pre-listener boot attestation unavailable"):
        service._new_pcf_empty(value)
    value["pcf"]["currentState"] = {"source": "native-pcf-current-complete/v1",
        "observedAt": 1_800_000_000, "complete": True, "atomicSnapshot": True,
        "podUid": transport.new_uid, "bootEpoch": boot["bootEpoch"],
        "associations": 0, "callbacks": 0}
    with pytest.raises(EvidenceUnavailable, match="Current callback write fence"):
        service._callback_fenced(value)


@pytest.mark.parametrize("fault,reason", [
    ("missing", "schema"), ("stale", "identity or zero"),
    ("replay", "identity or zero"), ("wrong_binary", "identity or zero"),
    ("nonzero", "identity or zero"), ("wrong_image", "image digest"),
    ("other_uid", "Pinned native Pod UID"), ("pod_drift", "Pod drifted"),
])
def test_new_pcf_boot_receipt_and_staged_uid_faults_fail_closed(fault, reason):
    observer, _, expected = new_pcf_observation(fault)
    with pytest.raises(EvidenceUnavailable, match=reason):
        observer.observe(expected_pod_uids=expected, changing="pcf")


def test_pcf_transport_only_reads_exact_pod_loopback_and_requires_full_uid_fence():
    commands = []
    def runner(command, **_kwargs):
        commands.append(command)
        return SimpleNamespace(returncode=0, stdout='{"schemaVersion":1}', stderr="")
    transport = KubectlReadOnlyTransport(runner)
    assert transport.read_pcf_boot_receipt("cityverse-free5gc-pcf-pcf-pod") == {"schemaVersion": 1}
    assert commands[0][-2:] == ["-ec",
        "wget -q -O - http://127.0.0.1:8080/npcf-oam/v1/boot-receipt"]
    with pytest.raises(EvidenceUnavailable, match="PCF Pod name"):
        transport.read_pcf_boot_receipt("other-pod")
    assert len(commands) == 1
    with pytest.raises(EvidenceUnavailable, match="Complete staged"):
        pod_incarnations(fake_native_pods(), changing="pcf")
    with pytest.raises(EvidenceUnavailable, match="Complete staged"):
        pod_incarnations(fake_native_pods(), expected_uids={"amf": PINNED_UIDS["amf"]}, changing="pcf")


@pytest.mark.parametrize("offset,passes", [(5.401, True), (-5.0, True),
                                            (-20.0, False), (11.0, False)])
def test_smf_direct_inventory_keeps_native_age_and_skew_gate(offset, passes):
    now = 1_800_000_000
    native_stamp = datetime.fromtimestamp(now + offset, timezone.utc).isoformat().replace("+00:00", "Z")
    class NativeClockTransport(FakeTransport):
        def read_smf_inventory(self, pod, token):
            value = super().read_smf_inventory(pod, token)
            value["ObservedAt"] = native_stamp
            return value
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1",
        transport=NativeClockTransport(), gnb_driver=FakeGnb(now),
        round_owner=FakeRound(), policy_owner=FakePolicy(), clock=lambda: now)
    if passes:
        observer.observe()
        source = observer.last_receipt["sources"]["smf"]
        assert source["nativeObservedAt"] == native_stamp
        assert source["requestStartedAt"] == source["requestCompletedAt"] == now
        assert source["requestElapsedSeconds"] < 15
    else:
        with pytest.raises(EvidenceUnavailable,
                           match="Authoritative SMF context inventory is stale or future-dated"):
            observer.observe()


def test_smf_missing_native_timestamp_and_slow_collection_fail_closed(monkeypatch):
    now = 1_800_000_000
    class MissingStamp(FakeTransport):
        def read_smf_inventory(self, pod, token):
            value = super().read_smf_inventory(pod, token)
            del value["ObservedAt"]
            return value
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1",
        transport=MissingStamp(), gnb_driver=FakeGnb(now),
        round_owner=FakeRound(), policy_owner=FakePolicy(), clock=lambda: now)
    with pytest.raises(EvidenceUnavailable,
                       match="SMF context inventory observation time is invalid"):
        observer.observe()
    ticks = iter((100.0, 116.0))
    monkeypatch.setattr(read_only.time, "monotonic", lambda: next(ticks))
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1",
        transport=FakeTransport(), gnb_driver=FakeGnb(now),
        round_owner=FakeRound(), policy_owner=FakePolicy(), clock=lambda: now)
    with pytest.raises(EvidenceUnavailable, match="gen263_smf_collection_bracket_invalid"):
        observer.observe()


def test_policy_journal_missing_read_timestamp_has_fixed_reason():
    now = 1_800_000_000
    class MissingPolicyTime(FakePolicy):
        def observe(self, **kwargs):
            value = super().observe(**kwargs)
            value.pop("observedAt")
            return value
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1",
        transport=FakeTransport(), gnb_driver=FakeGnb(now),
        round_owner=FakeRound(), policy_owner=MissingPolicyTime(), clock=lambda: now)
    with pytest.raises(EvidenceUnavailable,
                       match="gen263_pcf_policy_journal_lineage_unavailable"):
        observer.observe()


@pytest.mark.parametrize("failure,reason", [
    ({"uid": "other"}, "cluster UID"),
    ({"ue_pods": [{"metadata": {"labels": {"cityverse.io/managed-by":
      "onprem-ue-controller"}}}]}, "UE Pods remain"),
    ({"v2x": ["imsi-208930100000389"]}, "SUPI ownership"),
    ({"stale": True}, "stale or incomplete"),
])
def test_identity_and_source_faults_stop_before_policy(failure, reason):
    now = 1_800_000_000
    transport = FakeTransport(**{k: failure[k] for k in ("uid", "ue_pods") if k in failure})
    gnb = FakeGnb(now, **{k: failure[k] for k in ("v2x", "stale") if k in failure})
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1", transport=transport,
                                      gnb_driver=gnb, round_owner=FakeRound(),
                                      policy_owner=FakePolicy(), clock=lambda: now)
    with pytest.raises(EvidenceUnavailable, match=reason):
        observer.observe()
    assert observer.last_receipt["available"] is False


def test_gnb_failure_receipt_keeps_only_fixed_diagnostic_fields():
    class FailingGnb:
        last_gnb_diagnostics = [{"name": "v2x", "phase": "infoExec",
                                 "errorType": "TimeoutExpired", "reasonCode": "operation_timeout"}]
        def observe_gnb_contexts(self, *, parallel=False):
            assert parallel is True
            raise EvidenceUnavailable("Free-RAN gNB context observation unavailable")
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1", transport=FakeTransport(),
                                      gnb_driver=FailingGnb(), clock=lambda: 1_800_000_000)
    with pytest.raises(EvidenceUnavailable, match="context observation unavailable"):
        observer.observe()
    assert observer.last_receipt["available"] is False
    assert observer.last_receipt["sources"]["gnbs"] == {
        "available": False, "diagnostics": FailingGnb.last_gnb_diagnostics,
        "observedAt": 1_800_000_000}


def test_kubectl_transport_denies_mutation_even_with_fake_runner():
    calls = []
    def runner(command, **kwargs):
        calls.append(command)
        return SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "x"}}))
    transport = KubectlReadOnlyTransport(runner)
    with pytest.raises(EvidenceUnavailable, match="denied"):
        transport.get("rollout", "restart", "deployment/amf")
    assert calls == []
    assert transport.get("get", "namespace", "kube-system", "-o", "json")["metadata"]["uid"] == "x"
    assert calls[0][:5] == ["kubectl", "--context", "cityverse-kubeadm-lab",
                           "--namespace", "free5gc-onprem"]


def test_read_only_store_does_not_create_schema_or_modify_ledger(tmp_path):
    path = tmp_path / "ledger.sqlite"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE generations (id INTEGER PRIMARY KEY, desired TEXT, allocation TEXT, created REAL, status TEXT)")
        db.execute("CREATE TABLE ue_reconciliation_watchdogs (generation_id INTEGER PRIMARY KEY, last_established REAL)")
        db.execute("CREATE TABLE ue_exceptional_recoveries (generation_id INTEGER PRIMARY KEY, phase TEXT)")
        db.execute("INSERT INTO generations VALUES (263, '{}', '[]', 1, '{\"generation\":263}')")
    before = path.read_bytes()
    store = ReadOnlyGenerationStore(path)
    assert store.exceptional_revision()["generation"] == 263
    assert store.active_exceptional() is None
    assert store.current()["generation"] == 263
    assert path.read_bytes() == before


def test_native_pod_uid_drift_fails_closed():
    pods = fake_native_pods()
    target = next(p for p in pods if p["metadata"]["name"].startswith("gnb-v2x-"))
    target["metadata"]["uid"] = "replaced"
    with pytest.raises(EvidenceUnavailable, match="Pinned native Pod UID"):
        pod_incarnations(pods)


def test_preflight_missing_live_journal_schema_stays_blocked(tmp_path):
    path = tmp_path / "ue.sqlite3"
    status = {"generation": 263, "status": "establishing_pdu",
              "requested": 500, "registered": 500,
              "pduEstablished": 498, "trafficVerified": 498}
    desired = dict.fromkeys(SLICES, 125)
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE generations (id INTEGER PRIMARY KEY, desired TEXT, allocation TEXT, created REAL, status TEXT)")
        db.execute("CREATE TABLE ue_reconciliation_watchdogs (generation_id INTEGER PRIMARY KEY, last_established REAL)")
        db.execute("INSERT INTO generations VALUES (263, ?, '[]', 1, ?)",
                   (json.dumps(desired), json.dumps(status)))
    archive = tmp_path / "failure.json"
    archive.write_text(json.dumps({**status, "desired": desired}), encoding="utf-8")
    before = path.read_bytes()
    class MissingPcf:
        last_receipt = {"sources": {"pcfPolicy": {"available": False}}}
        def observe(self):
            raise EvidenceUnavailable("PCF global association/callback inventory unavailable")
    receipt = preflight(ledger=path, cluster_uid="cluster-1",
                        original_failure=archive.resolve(),
                        original_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),
                        observer=MissingPcf())
    assert receipt["planAvailable"] is False
    assert receipt["rolloutAuthorized"] is False
    assert receipt["journalSchemaAvailable"] is False
    assert "PCF global" in receipt["blocker"]
    assert path.read_bytes() == before


def test_preflight_records_only_pcf_first_step_candidate_without_schema(tmp_path):
    path = tmp_path / "ue.sqlite3"
    desired = dict.fromkeys(SLICES, 125)
    status = {"generation": 263, "status": "establishing_pdu", "requested": 500,
              "registered": 500, "pduEstablished": 498, "trafficVerified": 498}
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE generations (id INTEGER PRIMARY KEY, desired TEXT, allocation TEXT, created REAL, status TEXT)")
        db.execute("CREATE TABLE ue_reconciliation_watchdogs (generation_id INTEGER PRIMARY KEY, last_established REAL)")
        db.execute("INSERT INTO generations VALUES (263, ?, '[]', 1, ?)",
                   (json.dumps(desired), json.dumps(status)))
    archive = tmp_path / "failure.json"
    archive.write_text(json.dumps({**status, "desired": desired}), encoding="utf-8")
    before = path.read_bytes()
    now = 1_800_000_000
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1", transport=FakeTransport(),
        gnb_driver=FakeGnb(now), round_owner=FakeRound(), policy_owner=FakePolicy(),
        clock=lambda: now)
    receipt = preflight(ledger=path, cluster_uid="cluster-1",
        original_failure=archive.resolve(),
        original_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),
        observer=observer, clock=lambda: now)
    assert receipt["planAvailable"] is False and receipt["rolloutAuthorized"] is False
    assert "candidatePlan" not in receipt
    assert "Current callback write fence" in receipt["blocker"]
    assert path.read_bytes() == before


def test_active_exceptional_journal_blocks_before_native_read(tmp_path):
    path = tmp_path / "ue.sqlite3"
    backup = tmp_path / "migration-backup.sqlite3"
    receipt_path = backup.with_suffix(".receipt.json")
    backup.write_bytes(b"isolated migration backup")
    receipt_path.write_bytes(b"isolated migration receipt")
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE generations (id INTEGER PRIMARY KEY, status TEXT)")
        db.execute("INSERT INTO generations VALUES (263,'{}')")
        db.execute("CREATE TABLE ue_exceptional_recoveries (generation_id INTEGER PRIMARY KEY, phase TEXT)")
        db.execute("INSERT INTO ue_exceptional_recoveries VALUES (263, 'blocked')")
        db.execute("CREATE TABLE ue_gen263_migration "
                   "(generation_id INTEGER PRIMARY KEY, state TEXT NOT NULL, "
                   "receipt_sha TEXT, backup_path TEXT, backup_sha TEXT, status_sha TEXT)")
        db.execute("INSERT INTO ue_gen263_migration VALUES (263,'complete',?,?,?,?)",
                   (hashlib.sha256(receipt_path.read_bytes()).hexdigest(), str(backup),
                    hashlib.sha256(backup.read_bytes()).hexdigest(),
                    hashlib.sha256(b"{}").hexdigest()))
    class NeverObserve:
        last_receipt = None
        def observe(self):
            pytest.fail("Existing blocked journal must stop before native read")
    receipt = preflight(ledger=path, cluster_uid="cluster-1",
                        original_failure=path, original_sha256="0" * 64,
                        observer=NeverObserve())
    assert receipt["planAvailable"] is False
    assert "requires independent review" in receipt["blocker"]


def test_smf_secret_stays_out_of_command_and_receipt():
    token = "S" * 64
    calls = []
    def runner(command, **kwargs):
        calls.append((command, kwargs.get("input")))
        if "secret" in command:
            body = {"metadata": {"name": "cityverse-smf-inventory",
                                 "namespace": "free5gc-onprem"},
                    "data": {"token": base64.b64encode(token.encode()).decode()}}
            return SimpleNamespace(returncode=0, stdout=json.dumps(body))
        return SimpleNamespace(returncode=0, stdout=json.dumps({"Count": 0}))
    transport = KubectlReadOnlyTransport(runner)
    loaded = transport.read_smf_token()
    assert loaded == token
    assert transport.read_smf_inventory("cityverse-af-callback-pod", loaded)["Count"] == 0
    assert all(token not in " ".join(command) for command, _ in calls)
    assert calls[-1][1] == token and calls[0][1] is None
    assert "get" in calls[0][0] and "secret" in calls[0][0]


@pytest.mark.parametrize("fault,reason", [
    ("stale_smf", "stale"),
    ("incomplete_smf", "schema is unavailable"),
    ("nonzero_smf", "count"),
    ("callback_pv", "PVC/PV lineage"),
    ("callback_journal", "full-table read"),
])
def test_source_faults_fail_before_pcf(fault, reason):
    now = 1_800_000_000
    class FaultTransport(FakeTransport):
        def read_smf_inventory(self, pod, token):
            value = super().read_smf_inventory(pod, token)
            if fault == "stale_smf":
                value["ObservedAt"] = datetime.fromtimestamp(now - 60, timezone.utc).isoformat().replace("+00:00", "Z")
            if fault == "nonzero_smf":
                value["Count"] = 1
            if fault == "incomplete_smf":
                value["InventoryComplete"] = False
            return value
        def read_callback_lineage(self):
            pvc, pv = super().read_callback_lineage()
            if fault == "callback_pv": pv["spec"]["claimRef"]["uid"] = "other"
            return pvc, pv
        def read_callback_journal(self, pod):
            value = super().read_callback_journal(pod)
            if fault == "callback_journal": value["sha256"] = "invalid"
            return value
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1", transport=FaultTransport(),
        gnb_driver=FakeGnb(now), round_owner=FakeRound(), policy_owner=FakePolicy(),
        clock=lambda: now)
    with pytest.raises(EvidenceUnavailable, match=reason):
        observer.observe()
    assert observer.last_receipt["available"] is False


def test_registered_policy_journal_full_read_requires_safe_states(tmp_path):
    journal = tmp_path / "policy.sqlite3"
    with sqlite3.connect(journal) as db:
        db.execute("CREATE TABLE policy_actions (id TEXT PRIMARY KEY, record TEXT NOT NULL)")
        db.execute("INSERT INTO policy_actions VALUES ('a', '{\"state\":\"released\"}')")
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps({"version": 1, "journals": [str(journal.resolve())],
                                     "serviceConfigurationSha256": "f" * 64}))
    quarantine = tmp_path / "quarantine.json"
    quarantine.write_text(json.dumps({"version": 1, "actions": [{
        "journal": str(journal.resolve()), "actionId": "a"}]}))
    owner = ReadOnlyPolicyOwner(inventory, quarantine, clock=lambda: 123)
    proof = owner.observe()
    assert proof["actionCount"] == 1 and proof["registeredActionsSafe"] is True
    assert proof["groupQerInventoryComplete"] is False
    assert proof["externalPolicyState"] == "unknown"
    assert proof["serviceGroupQerOwnerState"] == "unknown"
    scoped = owner.observe(round_source={"groupPolicyActions": 0},
        upf_sources={name: {"available": True, "qers": 0} for name in SLICES})
    assert scoped["serviceGroupQerOwnerState"] == "unknown"
    assert "serviceConfigurationSha256" not in scoped
    assert scoped["liveRuntimeProvenance"] == "unavailable"
    assert scoped["roundGroupActions"] == 0 and scoped["nativeQers"] == 0
    assert scoped["groupQerInventoryComplete"] is False
    with pytest.raises(EvidenceUnavailable, match="Durable group QER"):
        owner.observe(round_source={"groupPolicyActions": 1},
            upf_sources={name: {"available": True, "qers": 0} for name in SLICES})
    with pytest.raises(EvidenceUnavailable, match="Durable group QER"):
        owner.observe(round_source={"groupPolicyActions": 0},
            upf_sources={name: {"available": True, "qers": 1 if name == "v2x" else 0}
                         for name in SLICES})
    with sqlite3.connect(journal) as db:
        db.execute("UPDATE policy_actions SET record='{\"state\":\"outcome_unknown\"}'")
    with pytest.raises(EvidenceUnavailable, match="unresolved"):
        owner.observe()
