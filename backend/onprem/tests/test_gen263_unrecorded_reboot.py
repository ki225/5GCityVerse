"""Offline fixtures for an already occurred reboot without a prior intent."""
import asyncio
import hashlib
import json
import sqlite3
import subprocess
import time

import pytest

from backend.onprem.runtime import gen263_unrecorded_observer as observer
from backend.onprem.runtime.gen263_host_state_loss import HostStateLossCandidate
from backend.onprem.runtime.gen263_unrecorded_reboot import (
    UnrecordedHostRebootQuarantine, marker_path,
)
from backend.onprem.runtime.gen263_unrecorded_observer import (
    BRIDGES, DIRECT, RELAY, SCHEMA, SOURCES, load_receipt, receipt_path,
    source_sha256,
)
from backend.onprem.runtime.ue import EvidenceUnavailable, GenerationStore, SLICES, UEController
from backend.onprem.tests.test_gen263_host_state_loss_guard import _fixture


def _observation():
    now = time.time()
    return {"schemaVersion": SCHEMA, "source": "bounded-read-only-wsl-kvm-host/v1",
            "collectorSourceSha256": source_sha256(), "evidenceState": "unknown",
            "hostStateLossProof": False, "recoveryAuthorized": False,
            "collectionPhase": "after-reboot", "startedAt": now - 2,
            "completedAt": now, "errors": [], "observations": {
                "qemu": {"source": SOURCES["qemu"], "observedAt": now - 1,
                         "processIds": [], "complete": True},
                "bridge": {"source": SOURCES["bridge"], "observedAt": now - 1,
                           "linkNames": sorted(BRIDGES), "bridgeNames": sorted(BRIDGES),
                           "vmTapInterfaces": [], "complete": True},
                "apiDirect": {"source": SOURCES["apiDirect"], "observedAt": now - 1,
                              "target": DIRECT, "reachable": False,
                              "reasonCode": "ConnectionRefused"},
                "apiRelay": {"source": SOURCES["apiRelay"], "observedAt": now - 1,
                             "target": RELAY, "reachable": False,
                             "reasonCode": "ConnectionRefused"}}}


def _receipt(ledger, observation=None):
    raw = json.dumps(observation or _observation(), sort_keys=True,
                     separators=(",", ":"), ensure_ascii=True).encode()
    sha = hashlib.sha256(raw).hexdigest()
    path = receipt_path(ledger, sha)
    path.parent.mkdir(exist_ok=True)
    path.write_bytes(raw)
    return path, sha


def _activate(tmp_path):
    store, _, raw = _fixture(tmp_path)
    quarantine = UnrecordedHostRebootQuarantine(
        store.path, status_sha=hashlib.sha256(raw.encode()).hexdigest())
    path, receipt_sha = _receipt(store.path)
    marker_sha = quarantine.reserve(owner="operator-after-reboot",
                                    observation_path=path,
                                    observation_sha256=receipt_sha)
    return store, quarantine, raw, marker_sha


def test_quarantine_preserves_500_498_and_blocks_all_normal_paths(tmp_path):
    store, _, raw, sha = _activate(tmp_path)
    marker = marker_path(store.path)
    assert marker.is_file() and hashlib.sha256(marker.read_bytes()).hexdigest() == sha
    marker_value = json.loads(marker.read_bytes())
    receipt = marker_value["postRebootObservation"]
    assert receipt["evidenceState"] == "unknown"
    assert marker_value["postRebootObservationPath"] == str(receipt_path(
        store.path, marker_value["postRebootObservationSha256"]))
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT state,status_sha,marker_sha FROM "
                          "ue_unrecorded_host_reboots").fetchone() == (
                              "quarantined", hashlib.sha256(raw.encode()).hexdigest(), sha)
        assert db.execute("SELECT status FROM generations WHERE id=263").fetchone() == (raw,)
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        GenerationStore(store.path)
    controller = UEController(store, adapter=object())
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        controller.acquire()
    assert controller._process_lock is None
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        store.request(dict.fromkeys(SLICES, 0))
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        store.save({"generation": 263, "status": "established"})
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        asyncio.run(controller.reconcile())
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT COUNT(*) FROM generations").fetchone() == (1,)
        assert db.execute("SELECT status FROM generations WHERE id=263").fetchone() == (raw,)


@pytest.mark.parametrize("survivor", ["marker_only", "table_only"])
def test_partial_quarantine_survives_db_or_marker_loss(tmp_path, survivor):
    store, _, raw, _ = _activate(tmp_path)
    if survivor == "marker_only":
        with sqlite3.connect(store.path) as db:
            db.execute("DROP TABLE ue_unrecorded_host_reboots")
    else:
        marker_path(store.path).unlink()
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        store.request(dict.fromkeys(SLICES, 0))
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        store.reserve_exceptional(generation=263,
                                  status_sha256=hashlib.sha256(raw.encode()).hexdigest(),
                                  plan_sha256="p" * 64, record={})
    with pytest.raises(EvidenceUnavailable, match="unrecorded reboot quarantine"):
        HostStateLossCandidate(store.path, status_sha=hashlib.sha256(raw.encode()).hexdigest()).reserve(
            owner="invalid-retroactive", prior_snapshot={"freshness": "stale_or_unknown"})
    with sqlite3.connect(store.path) as db:
        db.execute("INSERT INTO ue_exceptional_recoveries "
                   "(generation_id,plan_sha,baseline_sha,phase,record) "
                   "VALUES (263,?,?,?,?)",
                   ("p" * 64, hashlib.sha256(raw.encode()).hexdigest(),
                    "zero_verified", "{}"))
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        store.exceptional_step(generation=263, plan_sha256="p" * 64,
                               expected_phase="zero_verified", phase="blocked", receipt={})
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        store.exceptional_complete(generation=263, plan_sha256="p" * 64, proof={})


def test_marker_persists_when_sqlite_schema_commit_fails(tmp_path):
    store, _, raw = _fixture(tmp_path)
    with sqlite3.connect(store.path) as db:
        db.execute("CREATE VIEW ue_unrecorded_host_reboots AS SELECT 263 AS generation_id")
    quarantine = UnrecordedHostRebootQuarantine(
        store.path, status_sha=hashlib.sha256(raw.encode()).hexdigest())
    path, receipt_sha = _receipt(store.path)
    with pytest.raises(sqlite3.OperationalError):
        quarantine.reserve(owner="operator-after-reboot",
                           observation_path=path, observation_sha256=receipt_sha)
    assert marker_path(store.path).is_file()
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        GenerationStore(store.path)


def test_quarantine_forbids_empty_schema_bootstrap(tmp_path):
    store, _, _, _ = _activate(tmp_path)
    with sqlite3.connect(store.path) as db:
        for table in ("generations", "ue_reconciliation_watchdogs",
                      "ue_exceptional_recoveries", "ue_gen263_migration",
                      "ue_unrecorded_host_reboots"):
            db.execute("DROP TABLE " + table)
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        GenerationStore(store.path)
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT name FROM sqlite_master WHERE type='table' "
                          "AND name NOT LIKE 'sqlite_%'").fetchall() == []


@pytest.mark.parametrize("fault", ["stale", "source", "missing-time", "proof-claim"])
def test_receipt_negative_observation_faults_fail_closed(tmp_path, fault):
    store, _, raw = _fixture(tmp_path)
    observation = _observation()
    if fault == "stale":
        observation["completedAt"] -= 600
    elif fault == "source":
        observation["collectorSourceSha256"] = "0" * 64
    elif fault == "missing-time":
        del observation["observations"]["bridge"]["observedAt"]
    elif fault == "proof-claim":
        observation["hostStateLossProof"] = True
    path, sha = _receipt(store.path, observation)
    quarantine = UnrecordedHostRebootQuarantine(
        store.path, status_sha=hashlib.sha256(raw.encode()).hexdigest())
    with pytest.raises(EvidenceUnavailable):
        quarantine.reserve(owner="operator-after-reboot",
                           observation_path=path, observation_sha256=sha)
    assert not marker_path(store.path).exists()


def test_receipt_path_hash_and_bytes_are_pinned(tmp_path):
    store, _, _ = _fixture(tmp_path)
    path, sha = _receipt(store.path)
    assert load_receipt(store.path, path, sha)["evidenceState"] == "unknown"
    with pytest.raises(EvidenceUnavailable, match="path"):
        load_receipt(store.path, tmp_path / "arbitrary.json", sha)
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(EvidenceUnavailable, match="hash"):
        load_receipt(store.path, path, sha)


@pytest.mark.parametrize("process_name", ["qemu-kvm", "qemu-system-x8",
                                           "qemu-system-x86_64", "kvm", "qemu"])
def test_qemu_process_aliases_record_unknown_quarantine(tmp_path, monkeypatch, process_name):
    def fake_wsl(_distro, *command):
        if command[:2] == ("ps", "-eo"):
            return f"222 {process_name}\n333 systemd\n"
        if command[:3] == ("ip", "-j", "link"):
            return json.dumps([{"ifname": name} for name in BRIDGES])
        return "ConnectionRefused\n"

    monkeypatch.setattr(observer, "_wsl", fake_wsl)
    monkeypatch.setattr(observer, "_tcp", lambda *_: "ConnectionRefused")
    assert observer._qemu_process_ids(f"222 {process_name}\n333 systemd\n") == [222]
    ledger = tmp_path / "ue-state.sqlite3"
    path, sha = observer.collect(ledger, distro="fake")
    receipt = load_receipt(ledger, path, sha)
    assert receipt["observations"]["qemu"]["processIds"] == [222]
    assert receipt["evidenceState"] == "unknown"


def test_incomplete_process_listing_blocks_observation():
    with pytest.raises(EvidenceUnavailable, match="Process observation incomplete"):
        observer._qemu_process_ids("222 qemu-kvm\nnot-a-pid systemd")


@pytest.mark.parametrize("connect_reason,link_names,relay_reason", [
    ("ConnectEagain", [], "ConnectionRefused"),
    ("ConnectEagain", ["tap0"], "ConnectionRefused"),
    ("ConnectEagain", ["vnet0"], "ConnectionRefused"),
    ("ConnectEagain", ["cv5g1n0"], "ConnectionRefused"),
    ("Reachable", ["cv5g-mgmt", "tap0"], "Reachable"),
    ("Inconclusive", [], "Inconclusive"),
])
def test_live_or_inconclusive_observation_can_only_install_block(
        tmp_path, monkeypatch, connect_reason, link_names, relay_reason):
    store, _, raw = _fixture(tmp_path)
    def fake_wsl(_distro, *command):
        if command[:2] == ("ps", "-eo"):
            return "222 qemu-kvm\n333 systemd\n"
        if command[:3] == ("ip", "-j", "link"):
            return json.dumps([{"ifname": name} for name in link_names])
        if command[:3] == ("ip", "-j", "route"):
            raise AssertionError("NoLabRoute certification must not run")
        return connect_reason + "\n"

    monkeypatch.setattr(observer, "_wsl", fake_wsl)
    monkeypatch.setattr(observer, "_tcp", lambda *_: relay_reason)
    path, sha = observer.collect(store.path, distro="fake")
    receipt = load_receipt(store.path, path, sha)
    assert receipt["observations"]["apiDirect"]["reasonCode"] == connect_reason
    assert receipt["observations"]["bridge"]["linkNames"] == sorted(link_names)
    assert receipt["observations"]["qemu"]["processIds"] == [222]
    assert receipt["evidenceState"] == "unknown"
    quarantine = UnrecordedHostRebootQuarantine(
        store.path, status_sha=hashlib.sha256(raw.encode()).hexdigest())
    quarantine.reserve(owner="operator-after-reboot", observation_path=path,
                       observation_sha256=sha)
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        store.request(dict.fromkeys(SLICES, 0))


def test_missing_host_observation_remains_explicit_unknown_and_blocks(tmp_path, monkeypatch):
    store, _, raw = _fixture(tmp_path)
    def fake_wsl(_distro, *command):
        if command[:2] == ("ps", "-eo"):
            raise subprocess.TimeoutExpired("ps", 8)
        if command[:3] == ("ip", "-j", "link"):
            raise EvidenceUnavailable("WSL observation unavailable")
        return "ConnectEagain\n"

    monkeypatch.setattr(observer, "_wsl", fake_wsl)
    monkeypatch.setattr(observer, "_tcp", lambda *_: "Inconclusive")
    path, sha = observer.collect(store.path, distro="fake")
    receipt = load_receipt(store.path, path, sha)
    assert receipt["observations"]["qemu"]["complete"] is False
    assert receipt["observations"]["qemu"]["processIds"] is None
    assert receipt["observations"]["bridge"]["linkNames"] is None
    assert receipt["errors"] == [{"source": "qemu", "errorType": "Timeout"},
                                  {"source": "bridge", "errorType": "Unavailable"}]
    quarantine = UnrecordedHostRebootQuarantine(
        store.path, status_sha=hashlib.sha256(raw.encode()).hexdigest())
    quarantine.reserve(owner="operator-after-reboot", observation_path=path,
                       observation_sha256=sha)
    with pytest.raises(EvidenceUnavailable, match="Unrecorded host reboot quarantine"):
        store.request(dict.fromkeys(SLICES, 0))
