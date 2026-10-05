"""Offline fault injection for the fixed-path gen263 migration gate."""
import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace

import pytest

from backend.onprem.runtime import gen263_controlled_migration as gate
from backend.onprem.runtime.gen263_read_only import ReadOnlyGenerationStore
from backend.onprem.runtime.ue import EvidenceUnavailable, UEController
from backend.onprem.runtime.ue import GenerationStore


NOW = 1_800_000_000.0


def rig(tmp_path, monkeypatch):
    paths = [gate.LEDGER_REL, gate.KUBECONFIG_REL, gate.ROUND_REL,
             gate.POLICY_INVENTORY_REL, gate.POLICY_QUARANTINE_REL,
             gate.FAILURE_REL]
    for parts in paths:
        path = tmp_path.joinpath(*parts)
        path.parent.mkdir(parents=True, exist_ok=True)
        if parts == gate.LEDGER_REL:
            with sqlite3.connect(path) as db:
                db.execute("CREATE TABLE generations (id INTEGER PRIMARY KEY, status TEXT)")
                db.execute("INSERT INTO generations VALUES (263, ?)",
                    (json.dumps({"generation": 263, "status": "establishing_pdu",
                        "requested": 500, "registered": 500,
                        "pduEstablished": 498, "trafficVerified": 498}),))
        else:
            path.write_text("pinned")
    backup_dir = tmp_path.joinpath(*gate.BACKUP_DIR_REL)
    backup_dir.mkdir(parents=True)
    ledger = tmp_path.joinpath(*gate.LEDGER_REL)
    failure = tmp_path.joinpath(*gate.FAILURE_REL)
    monkeypatch.setattr(gate, "ORIGINAL_FAILURE_SHA256",
                        hashlib.sha256(failure.read_bytes()).hexdigest())
    status_raw = sqlite3.connect(ledger).execute("SELECT status FROM generations").fetchone()[0]
    status_sha = hashlib.sha256(status_raw.encode()).hexdigest()
    db_sha = hashlib.sha256(ledger.read_bytes()).hexdigest()
    calls = []
    def fake_preflight(**_kwargs):
        calls.append(len(calls))
        return {"blocker": gate.SCHEMA_BLOCKER, "planAvailable": False,
                "rolloutAuthorized": False, "journalSchemaAvailable": False,
                "observedAt": NOW, "candidatePlan": {"firstStep": "pcf_rollout",
                    "futureGated": ["amf_rollout", "v2x_gnb_rollout"],
                    "rolloutAuthorized": False},
                "observation": {"available": True, "observedAt": NOW,
                    "sources": {"cluster": {"available": True, "observedAt": NOW,
                                            "uid": gate.CLUSTER_UID},
                                "smf": {"available": True, "observedAt": NOW,
                                        "nativeObservedAt": "2027-01-15T08:00:00Z",
                                        "requestStartedAt": NOW,
                                        "requestCompletedAt": NOW,
                                        "requestElapsedSeconds": 0,
                                        "sessions": 0},
                                "pcfPolicy": {"available": True,
                                              "observedAt": NOW,
                                              "recordsSha256": "a" * 64}}}}
    monkeypatch.setattr(gate, "preflight", fake_preflight)
    kwargs = dict(workspace=tmp_path, expected_db_sha256=db_sha,
                  expected_status_sha256=status_sha, observer=object(), clock=lambda: NOW)
    return ledger, backup_dir, calls, kwargs


def test_single_os_fence_covers_fresh_reads_backup_and_cas(tmp_path, monkeypatch):
    ledger, backup_dir, calls, kwargs = rig(tmp_path, monkeypatch)
    result = gate._run_controlled_migration(**kwargs)
    assert calls == [0, 1]
    assert result["preDbSha256"] == kwargs["expected_db_sha256"]
    assert result["postDbSha256"] == hashlib.sha256(ledger.read_bytes()).hexdigest()
    assert result["journalSchemaInstalled"] is True
    assert len(list(backup_dir.glob("*.sqlite3"))) == 1
    assert len(list(backup_dir.glob("*.receipt.json"))) == 1
    inspection = gate.inspect_migration_for_reconciliation(workspace=tmp_path)
    assert inspection["state"] == "complete"
    assert inspection["receiptSha256Matches"] is True
    assert inspection["reconciliationRequired"] is False
    with sqlite3.connect(ledger) as db:
        assert db.execute("SELECT 1 FROM sqlite_master WHERE name='ue_exceptional_recoveries'").fetchone() == (1,)


@pytest.mark.parametrize("fault,reason", [
    ("smf_missing", "gen263_smf_native_timestamp_missing"),
    ("bracket_missing", "gen263_smf_collection_bracket_missing"),
    ("slow_collection", "gen263_smf_collection_bracket_invalid"),
    ("pcf_missing", "gen263_preflight_timestamp_missing"),
    ("pcf_stale", "gen263_preflight_source_stale_or_future"),
])
def test_preflight_timestamp_contract_fails_closed(tmp_path, monkeypatch, fault, reason):
    ledger, backup_dir, calls, kwargs = rig(tmp_path, monkeypatch)
    original = gate.preflight
    def flawed(**options):
        value = original(**options)
        sources = value["observation"]["sources"]
        if fault == "smf_missing":
            sources["smf"].pop("nativeObservedAt")
        elif fault == "bracket_missing":
            sources["smf"].pop("requestStartedAt")
        elif fault == "slow_collection":
            sources["smf"]["requestElapsedSeconds"] = 16
        elif fault == "pcf_missing":
            sources["pcfPolicy"].pop("observedAt")
        else:
            sources["pcfPolicy"]["observedAt"] = NOW - 16
        return value
    monkeypatch.setattr(gate, "preflight", flawed)
    before = ledger.read_bytes()
    with pytest.raises(EvidenceUnavailable, match=reason):
        gate._run_controlled_migration(**kwargs)
    assert ledger.read_bytes() == before
    assert list(backup_dir.iterdir()) == []


@pytest.mark.parametrize("native_stamp", ["2027-01-15T08:00:05Z",
                                            "2027-01-15T07:59:55Z"])
def test_host_receipt_does_not_apply_one_second_bound_to_native_clock(
        tmp_path, monkeypatch, native_stamp):
    receipt = rig(tmp_path, monkeypatch)[3]
    value = gate.preflight()
    value["observation"]["sources"]["smf"]["nativeObservedAt"] = native_stamp
    gate._fresh_receipt(value, NOW)


def test_two_fresh_smf_brackets_can_differ_without_source_drift(tmp_path, monkeypatch):
    ledger, _backup_dir, calls, kwargs = rig(tmp_path, monkeypatch)
    original = gate.preflight
    def changing_bracket(**options):
        value = original(**options)
        smf = value["observation"]["sources"]["smf"]
        if len(calls) == 1:
            smf.update(observedAt=NOW - 1, requestStartedAt=NOW - 3,
                       requestCompletedAt=NOW - 1, requestElapsedSeconds=2,
                       nativeObservedAt="2027-01-15T07:59:59Z")
        else:
            smf.update(observedAt=NOW, requestStartedAt=NOW - 1,
                       requestCompletedAt=NOW, requestElapsedSeconds=1,
                       nativeObservedAt="2027-01-15T08:00:00Z")
        return value
    monkeypatch.setattr(gate, "preflight", changing_bracket)
    result = gate._run_controlled_migration(**kwargs)
    assert calls == [0, 1]
    assert result["migrationState"] == "complete"
    assert gate.inspect_migration_for_reconciliation(workspace=tmp_path)[
        "reconciliationRequired"] is False


@pytest.mark.parametrize("fault", ["aged", "changed_source", "wrong_db_sha", "backup_collision"])
def test_prewrite_faults_do_not_create_backup_or_schema(tmp_path, monkeypatch, fault):
    ledger, backup_dir, calls, kwargs = rig(tmp_path, monkeypatch)
    original = gate.preflight
    if fault == "aged":
        def bad(**options):
            value = original(**options)
            value["observation"]["sources"]["smf"]["observedAt"] = NOW - 20
            return value
        monkeypatch.setattr(gate, "preflight", bad)
    if fault == "changed_source":
        def drift(**options):
            value = original(**options)
            if len(calls) == 2:
                value["observation"]["sources"]["smf"]["sessions"] = 1
            return value
        monkeypatch.setattr(gate, "preflight", drift)
    if fault == "wrong_db_sha":
        kwargs["expected_db_sha256"] = "0" * 64
    if fault == "backup_collision":
        # Exact UTC name derives from NOW, never from caller-supplied path.
        name = gate.datetime.fromtimestamp(NOW, gate.timezone.utc).strftime(
            "gen263-before-%Y%m%dT%H%M%SZ.sqlite3")
        (backup_dir / name).write_text("already exists")
    before = ledger.read_bytes()
    with pytest.raises(EvidenceUnavailable):
        gate._run_controlled_migration(**kwargs)
    assert ledger.read_bytes() == before
    if fault != "backup_collision":
        assert list(backup_dir.iterdir()) == []


def test_backend_controller_lock_refuses_before_any_read(tmp_path, monkeypatch):
    ledger, backup_dir, calls, kwargs = rig(tmp_path, monkeypatch)
    controller = UEController(SimpleNamespace(path=ledger, current=lambda: None,
        assert_no_active_exceptional=lambda: None), adapter=object())
    controller.acquire()
    try:
        with pytest.raises(EvidenceUnavailable, match="controller still owns"):
            gate._run_controlled_migration(**kwargs)
        assert calls == [] and list(backup_dir.iterdir()) == []
    finally:
        controller.release()


def test_wrong_database_and_symlink_parent_are_rejected(tmp_path, monkeypatch):
    ledger, backup_dir, calls, kwargs = rig(tmp_path, monkeypatch)
    other = tmp_path / "other.sqlite3"
    other.write_bytes(ledger.read_bytes())
    kwargs["expected_db_sha256"] = hashlib.sha256(b"wrong DB").hexdigest()
    with pytest.raises(EvidenceUnavailable, match="ledger file SHA256 changed"):
        gate._run_controlled_migration(**kwargs)
    assert calls == []
    kwargs["expected_db_sha256"] = hashlib.sha256(ledger.read_bytes()).hexdigest()
    backup_dir.rmdir()
    external = tmp_path / "outside"
    external.mkdir()
    try:
        backup_dir.symlink_to(external, target_is_directory=True)
    except OSError:
        # Windows may prohibit user symlinks; inject the filesystem predicate.
        backup_dir.mkdir()
        real_is_symlink = gate.Path.is_symlink
        monkeypatch.setattr(gate.Path, "is_symlink",
            lambda path: path == backup_dir or real_is_symlink(path))
    with pytest.raises(EvidenceUnavailable, match="symlink or alias"):
        gate._run_controlled_migration(**kwargs)
    assert calls == [] and list(external.iterdir()) == []


def test_cli_has_no_database_or_backup_path_arguments():
    with pytest.raises(SystemExit):
        gate.main(["--ledger", "other.sqlite3", "--backup", "other.sqlite3"])


@pytest.mark.parametrize("fault", ["open", "write", "fsync", "crash"])
def test_postcommit_receipt_failure_leaves_durable_pending_fence(tmp_path, monkeypatch, fault):
    ledger, backup_dir, calls, kwargs = rig(tmp_path, monkeypatch)
    if fault == "open":
        original = gate.Path.open
        def fail_open(path, mode="r", *args, **options):
            if path.name.endswith(".receipt.json") and mode == "x":
                raise OSError("simulated receipt open failure")
            return original(path, mode, *args, **options)
        monkeypatch.setattr(gate.Path, "open", fail_open)
    elif fault == "write":
        monkeypatch.setattr(gate.json, "dump", lambda *_args, **_kwargs:
                            (_ for _ in ()).throw(OSError("simulated receipt write failure")))
    elif fault == "fsync":
        original = gate.os.fsync
        calls_to_fsync = []
        def fail_second(fd):
            calls_to_fsync.append(fd)
            if len(calls_to_fsync) == 2:
                raise OSError("simulated receipt fsync failure")
            return original(fd)
        monkeypatch.setattr(gate.os, "fsync", fail_second)
    else:
        monkeypatch.setattr(gate, "_complete_migration_locked", lambda *_args, **_kwargs:
                            (_ for _ in ()).throw(SystemExit("simulated process crash")))
    with pytest.raises((OSError, SystemExit)):
        gate._run_controlled_migration(**kwargs)
    with sqlite3.connect(ledger) as db:
        assert db.execute("SELECT state,status_sha FROM ue_gen263_migration").fetchone() == (
            "pending", kwargs["expected_status_sha256"])
        assert db.execute("SELECT 1 FROM sqlite_master WHERE name='ue_exceptional_recoveries'").fetchone() == (1,)
        result = json.loads(db.execute("SELECT status FROM generations WHERE id=263").fetchone()[0])
    assert (result["requested"], result["registered"], result["pduEstablished"],
            result["trafficVerified"]) == (500, 500, 498, 498)
    assert len(list(backup_dir.glob("*.sqlite3"))) == 1
    with pytest.raises(EvidenceUnavailable, match="migration pending or unknown"):
        GenerationStore(ledger)
    store = object.__new__(GenerationStore)
    store.path = ledger
    with pytest.raises(EvidenceUnavailable, match="migration pending or unknown"):
        store.assert_no_active_exceptional()
    with pytest.raises(EvidenceUnavailable, match="migration pending or unknown"):
        store.request({"embb": 125, "urllc": 125, "mmtc": 125, "v2x": 125})
    with pytest.raises(EvidenceUnavailable, match="migration pending or unknown"):
        store.save(result)
    inspection = gate.inspect_migration_for_reconciliation(workspace=tmp_path)
    assert inspection["state"] == "pending" and inspection["reconciliationRequired"] is True
    assert inspection["statusSha256Matches"] and inspection["backupSha256Matches"]


@pytest.mark.parametrize("drift", ["backup", "status"])
def test_postcommit_backup_or_status_drift_cannot_complete(tmp_path, monkeypatch, drift):
    ledger, backup_dir, _calls, kwargs = rig(tmp_path, monkeypatch)
    real_complete = gate._complete_migration_locked
    def drift_then_complete(path, backup, receipt, **options):
        if drift == "backup":
            backup.write_bytes(backup.read_bytes() + b"drift")
        else:
            with sqlite3.connect(path) as db:
                db.execute("UPDATE generations SET status=? WHERE id=263", ('{"changed":true}',))
        return real_complete(path, backup, receipt, **options)
    monkeypatch.setattr(gate, "_complete_migration_locked", drift_then_complete)
    with pytest.raises(EvidenceUnavailable):
        gate._run_controlled_migration(**kwargs)
    with sqlite3.connect(ledger) as db:
        assert db.execute("SELECT state FROM ue_gen263_migration").fetchone() == ("pending",)
    with pytest.raises(EvidenceUnavailable, match="migration pending or unknown"):
        GenerationStore(ledger)


def test_backend_startup_during_postcommit_receipt_window_is_fenced(tmp_path, monkeypatch):
    ledger, _backup_dir, _calls, kwargs = rig(tmp_path, monkeypatch)
    at_receipt_fsync, continue_migration = Event(), Event()
    original = gate.os.fsync
    fsync_calls = []
    def hold_second_fsync(fd):
        fsync_calls.append(fd)
        if len(fsync_calls) == 2:
            at_receipt_fsync.set()
            if not continue_migration.wait(10):
                raise TimeoutError("test receipt window expired")
        return original(fd)
    monkeypatch.setattr(gate.os, "fsync", hold_second_fsync)
    with ThreadPoolExecutor(max_workers=1) as pool:
        task = pool.submit(gate._run_controlled_migration, **kwargs)
        try:
            assert at_receipt_fsync.wait(10)
            with pytest.raises(EvidenceUnavailable, match="migration pending or unknown"):
                GenerationStore(ledger)
        finally:
            continue_migration.set()
        result = task.result(timeout=10)
    assert result["migrationState"] == "complete"


def test_completed_marker_without_receipt_file_is_unknown(tmp_path, monkeypatch):
    ledger, _backup_dir, _calls, kwargs = rig(tmp_path, monkeypatch)
    result = gate._run_controlled_migration(**kwargs)
    gate.Path(result["receipt"]).unlink()
    with pytest.raises(EvidenceUnavailable, match="backup or receipt"):
        GenerationStore(ledger)
    assert ReadOnlyGenerationStore(ledger).migration_state() is None
    assert gate.inspect_migration_for_reconciliation(workspace=tmp_path)["reconciliationRequired"] is True


@pytest.mark.parametrize("drift", ["backup", "status"])
def test_completed_migration_inspection_requires_all_provenance_hashes(tmp_path, monkeypatch, drift):
    ledger, _backup_dir, _calls, kwargs = rig(tmp_path, monkeypatch)
    result = gate._run_controlled_migration(**kwargs)
    if drift == "backup":
        backup = gate.Path(result["backup"])
        backup.write_bytes(backup.read_bytes() + b"post-completion drift")
    else:
        with sqlite3.connect(ledger) as db:
            db.execute("UPDATE generations SET status=? WHERE id=263", ('{"changed":true}',))
    inspection = gate.inspect_migration_for_reconciliation(workspace=tmp_path)
    assert inspection["state"] == "complete"
    assert inspection["reconciliationRequired"] is True
    assert inspection["backupSha256Matches"] is (drift != "backup")
    assert inspection["statusSha256Matches"] is (drift != "status")
    assert ReadOnlyGenerationStore(ledger).migration_state() is None
    with pytest.raises(EvidenceUnavailable):
        GenerationStore(ledger)
