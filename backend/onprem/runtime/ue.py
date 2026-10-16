"""Durable on-prem UE intent and identity-correlated evidence.

No observed counter is derived from intent, pod replicas, or success log text.
The collector contract is deliberately versioned; missing collectors fail closed.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import ipaddress
import json
import math
import os
from pathlib import Path
import sqlite3
import time
from typing import Any
from urllib.request import Request, urlopen

SLICES = {
    "embb": {"sst": 1, "sd": "000001", "pool": "10.101.0.0/21"},
    "urllc": {"sst": 2, "sd": "000002", "pool": "10.102.0.0/21"},
    "mmtc": {"sst": 3, "sd": "000004", "pool": "10.103.0.0/21"},
    "v2x": {"sst": 4, "sd": "000005", "pool": "10.104.0.0/21"},
}
BASE_IMSI = 208930100000001
SOURCES = ("ue", "amf", "smf", "upf", "traffic")
ENDPOINTS = {name: f"172.22.{61 + index}.20" for index, name in enumerate(SLICES)}
COUNTERS = ("requested", "allocated", "registered", "pduEstablished", "trafficVerified", "failed")
# No independently audited native preflight/release adapter is installed yet.
# The operator CAS below and new-generation gate remain closed until pinned.
HOST_LOSS_RELEASE_VERIFIER_SHA256 = None


@contextmanager
def _host_release_fence(path: Path):
    """Same controller byte lock, for a separate operator release process."""
    handle = open(str(path) + ".lock", "a+b")
    try:
        if os.name == "nt":
            import msvcrt
            handle.seek(0)
            if not handle.read(1):
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise EvidenceUnavailable("UE controller owns host-loss release ledger") from None
    try:
        yield
    finally:
        handle.close()


def timestamp(value: float | None = None) -> str:
    return datetime.fromtimestamp(time.time() if value is None else value, timezone.utc).isoformat()


def seconds(value: Any) -> float:
    if not isinstance(value, str):
        raise ValueError("observation timestamp must be ISO 8601")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("observation timestamp must include timezone")
    return dt.timestamp()


def validate_counts(body: Any) -> dict[str, int]:
    if not isinstance(body, dict) or set(body) != set(SLICES):
        raise ValueError("Provide exactly embb, urllc, mmtc and v2x")
    if any(type(value) is not int or not 0 <= value <= 1000 for value in body.values()):
        raise ValueError("Each slice count must be an integer between 0 and 1000")
    if sum(body.values()) > 1000:
        raise ValueError("Total UE count must not exceed 1000")
    return {key: body[key] for key in SLICES}


def allocate(counts: dict[str, int]) -> list[dict[str, Any]]:
    """Stable credentials belong to immutable SUPI groups, not mutable slices."""
    result = []
    offset = 0
    for name, count in counts.items():
        for _ in range(count):
            result.append({"supi": f"imsi-{BASE_IMSI + offset}", "slice": name,
                           "credentialGroup": offset // 250})
            offset += 1
    return result


def shards(allocation: list[dict[str, Any]], batch_size: int = 50) -> list[dict[str, Any]]:
    """A fixed-count UERANSIM process is a launch unit (at most 250 UEs).

    Smaller units enforce the registration ramp; never cross credential groups.
    """
    if type(batch_size) is not int or not 1 <= batch_size <= 250:
        raise ValueError("batch_size must be between 1 and 250")
    result: list[dict[str, Any]] = []
    for item in allocation:
        if (not result or result[-1]["slice"] != item["slice"]
                or result[-1]["credentialGroup"] != item["credentialGroup"]
                or len(result[-1]["supis"]) >= batch_size):
            result.append({"slice": item["slice"], "credentialGroup": item["credentialGroup"], "supis": []})
        result[-1]["supis"].append(item["supi"])
    return result


def blank_status(generation: int = 0, counts: dict[str, int] | None = None) -> dict[str, Any]:
    counts = counts or {name: 0 for name in SLICES}
    slices = {name: {**{key: 0 for key in COUNTERS}, "requested": count,
                     "allocated": count if generation else 0, "status": "requested" if generation else "not_configured"}
              for name, count in counts.items()}
    return {"generation": generation, "status": "requested" if generation else "not_configured",
            **{key: sum(item[key] for item in slices.values()) for key in COUNTERS},
            "slices": slices, "observedAt": None, "evidenceSources": [], "errors": [],
            "stableSince": None, "perUe": [], "runtime": "kubeadm",
            "credentialModel": "shared-per-immutable-250-SUPI-group"}


def ran_connected(status, now=None):
    """RAN connectivity is independent of a clean/stopped zero-UE lifecycle."""
    now=time.time() if now is None else now
    health=status.get('ranHealth',{})
    trusted_slice_sources={'native-ngap-sctp/v2','free-ran-ue-api+native-ngap-sctp/v1'}
    try:
        return (health.get('source')=='native-ngap-sctp/v2' and health.get('connected') is True
                and set(health.get('slices',{}))==set(SLICES)
                and all(row.get('available') is True and row.get('ngapAssociated') is True
                        and row.get('source') in trusted_slice_sources
                        and row.get('gnbIncarnation') and row.get('amfIncarnation') and row.get('peer',{}).get('ngSetupState')=='CONNECTED'
                        and -1<=now-seconds(row.get('observedAt'))<=15 for row in health['slices'].values()))
    except (ValueError,TypeError,KeyError):return False


class GenerationStore:
    """SQLite transactions serialize intent writers across server processes."""
    def _assert_unrecorded_reboot(self, db):
        marker = self.path.with_name(self.path.name + ".unrecorded-reboot-quarantine.json")
        table = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                           "AND name='ue_unrecorded_host_reboots'").fetchone()
        # Either half alone is a durable warning. No local terminal transition
        # exists; a separate reviewed recovery path must settle this state.
        if marker.exists() or marker.is_symlink() or table:
            raise EvidenceUnavailable("Unrecorded host reboot quarantine requires separate recovery")

    def _assert_host_state_loss(self, db):
        """Fence every normal writer while an independent host-loss intent exists.

        A terminal journal is accepted only with its intact status, full zero
        snapshots, and a separately stored operator review receipt. This does
        not perform recovery or claim that a fresh network preflight passed.
        """
        self._assert_unrecorded_reboot(db)
        table = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                           "AND name='ue_host_state_loss_reconciliations'").fetchone()
        anchor_path = self.path.with_name(self.path.name + ".host-loss-intent.json")
        anchor_present = anchor_path.exists() or anchor_path.is_symlink()
        gen263 = db.execute("SELECT status FROM generations WHERE id=263").fetchone()
        if table is None:
            if anchor_present:
                raise EvidenceUnavailable("Host-state-loss external intent exists without journal")
            if gen263:
                try:
                    mode = json.loads(gen263[0]).get("recoveryMode")
                except (TypeError, ValueError, AttributeError):
                    mode = None
                if mode == "host-state-loss":
                    raise EvidenceUnavailable("Host-state-loss journal missing for terminal status")
            return False
        if not anchor_present or anchor_path.is_symlink() or not anchor_path.is_file():
            raise EvidenceUnavailable("Host-state-loss journal missing external intent anchor")
        columns = [row[1] for row in db.execute("PRAGMA table_info(ue_host_state_loss_reconciliations)")]
        if columns != ["generation_id", "phase", "owner", "baseline_sha", "record"]:
            raise EvidenceUnavailable("Host-state-loss journal schema changed")
        rows = db.execute("SELECT generation_id,phase,owner,baseline_sha,record "
                          "FROM ue_host_state_loss_reconciliations").fetchall()
        if len(rows) != 1 or rows[0][0] != 263 or gen263 is None:
            raise EvidenceUnavailable("Host-state-loss intent missing or ambiguous")
        _, phase, owner, baseline_sha, raw_record = rows[0]
        try:
            record = json.loads(raw_record)
            anchor_raw = anchor_path.read_bytes()
            anchor = json.loads(anchor_raw)
            base = {k: v for k, v in record.items() if k not in (
                "intentAnchorSha256", "hostAttestation", "firstSnapshot", "secondSnapshot",
                "zeroProofSha256", "terminalReceipt", "release")}
            canonical = lambda value: json.dumps(value, sort_keys=True,
                separators=(",", ":"), allow_nan=False).encode()
            if (record.get("intentAnchorSha256") != hashlib.sha256(anchor_raw).hexdigest()
                    or anchor.get("schemaVersion") != "cityverse.host-state-loss-intent-anchor/v1"
                    or anchor.get("generation") != 263
                    or anchor.get("ledgerName") != self.path.name
                    or anchor.get("owner") != owner
                    or anchor.get("baseline") != record.get("baseline")
                    or anchor.get("priorSnapshotSha256") != hashlib.sha256(
                        canonical(record.get("priorSnapshot"))).hexdigest()
                    or anchor.get("baseRecordSha256") != hashlib.sha256(canonical(base)).hexdigest()):
                raise EvidenceUnavailable("Host-state-loss external intent anchor drift")
        except (KeyError, TypeError, ValueError, OSError, AttributeError):
            raise EvidenceUnavailable("Host-state-loss external intent anchor unavailable") from None
        if phase != "terminal":
            raise EvidenceUnavailable("Host-state-loss intent pending or unknown")
        try:
            status = json.loads(gen263[0])
            baseline = record["baseline"]
            host = record["hostAttestation"]
            first, second = record["firstSnapshot"], record["secondSnapshot"]
            proof = record["zeroProofSha256"]
            terminal = record["terminalReceipt"]
            ack = terminal["acknowledgement"]
            canonical = lambda value: json.dumps(value, sort_keys=True,
                separators=(",", ":"), allow_nan=False).encode()
            digest = lambda value: hashlib.sha256(canonical(value)).hexdigest()
            status_sha = hashlib.sha256(gen263[0].encode()).hexdigest()
            migration = db.execute("SELECT state,status_sha,backup_path,backup_sha,receipt_sha "
                                   "FROM ue_gen263_migration WHERE generation_id=263").fetchone()
            if (record.get("schemaVersion") != "cityverse.host-state-loss/v1"
                    or not isinstance(owner, str) or not owner
                    or not isinstance(baseline_sha, str) or len(baseline_sha) != 64
                    or migration is None or migration[0] != "complete"
                    or baseline_sha != migration[1]
                    or baseline != {"statusSha256": migration[1],
                                    "migrationBackupPath": migration[2],
                                    "migrationBackupSha256": migration[3],
                                    "migrationReceiptSha256": migration[4]}
                    or db.execute("SELECT 1 FROM ue_exceptional_recoveries WHERE generation_id=263").fetchone()
                    or not isinstance(host, dict) or not isinstance(first, dict)
                    or not isinstance(second, dict)
                    or not isinstance(proof, str) or len(proof) != 64
                    or digest([host, first, second]) != proof
                    or terminal["originalStatusSha256"] != baseline_sha
                    or terminal["terminalStatusSha256"] != status_sha
                    or status.get("generation") != 263 or status.get("status") != "failed"
                    or status.get("recoveryMode") != "host-state-loss"
                    or status.get("hostStateLoss") != {"state": "verified", "zeroProofSha256": proof}
                    or any(status.get(key) != count for key, count in
                           (("requested", 500), ("registered", 500),
                            ("pduEstablished", 498), ("trafficVerified", 498)))
                    or ack.get("approved") is not True or ack.get("operator") == owner
                    or not isinstance(ack.get("operator"), str) or not ack["operator"]
                    or ack.get("zeroProofSha256") != proof):
                raise EvidenceUnavailable("Host-state-loss terminal proof or status drift")
            backup = Path(migration[2])
            migration_receipt = backup.with_suffix(".receipt.json")
            if (not backup.is_absolute() or backup.is_symlink()
                    or migration_receipt.is_symlink()
                    or not backup.is_file() or not migration_receipt.is_file()
                    or hashlib.sha256(backup.read_bytes()).hexdigest() != migration[3]
                    or hashlib.sha256(migration_receipt.read_bytes()).hexdigest() != migration[4]):
                raise EvidenceUnavailable("Host-state-loss migration provenance drift")
            receipt_sha = ack.get("reviewReceiptSha256")
            if not isinstance(receipt_sha, str) or len(receipt_sha) != 64 or any(
                    ch not in "0123456789abcdef" for ch in receipt_sha):
                raise EvidenceUnavailable("Host-state-loss operator receipt hash unavailable")
            expected_path = self.path.parent / "host-loss-review" / (receipt_sha + ".json")
            receipt_path = Path(ack.get("reviewReceiptPath", ""))
            if (receipt_path != expected_path or not receipt_path.is_absolute()
                    or receipt_path.is_symlink() or receipt_path.parent.is_symlink()
                    or not receipt_path.is_file()
                    or hashlib.sha256(receipt_path.read_bytes()).hexdigest() != receipt_sha):
                raise EvidenceUnavailable("Host-state-loss independent operator receipt unavailable")
            reviewed = json.loads(receipt_path.read_text(encoding="utf-8"))
            if reviewed != {"schemaVersion": "cityverse.host-state-loss-operator-review/v1",
                            "operator": ack["operator"], "intentOwner": owner,
                            "approved": True, "zeroProofSha256": proof,
                            "originalStatusSha256": baseline_sha,
                            "hostReceiptSha256": host.get("receiptSha256")}:
                raise EvidenceUnavailable("Host-state-loss operator receipt content drift")
            return True
        except (KeyError, TypeError, ValueError, AttributeError, OSError, sqlite3.Error):
            raise EvidenceUnavailable("Host-state-loss terminal evidence unavailable") from None

    def _assert_host_release(self, db, *, require_fresh: bool):
        table = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                           "AND name='ue_host_state_loss_reconciliations'").fetchone()
        if table is None:
            return
        if HOST_LOSS_RELEASE_VERIFIER_SHA256 is None:
            raise EvidenceUnavailable("Host-state-loss native release verifier not installed")
        row = db.execute("SELECT phase,owner,record FROM ue_host_state_loss_reconciliations "
                         "WHERE generation_id=263").fetchone()
        if row is None or row[0] != "terminal":
            raise EvidenceUnavailable("Host-state-loss release requires terminal journal")
        try:
            record = json.loads(row[2])
            release = record["release"]
            if (release["verifierSha256"] != HOST_LOSS_RELEASE_VERIFIER_SHA256
                    or not isinstance(release["releasedAt"], (int, float))):
                raise ValueError("release verifier drift")
            current = db.execute("SELECT status FROM generations WHERE id=263").fetchone()[0]
            terminal_sha = hashlib.sha256(current.encode()).hexdigest()
            zero_sha = record["zeroProofSha256"]
            def read_receipt(kind, sha_key, path_key):
                sha = release[sha_key]
                if (not isinstance(sha, str) or len(sha) != 64
                        or any(ch not in "0123456789abcdef" for ch in sha)):
                    raise ValueError("release receipt hash")
                expected = self.path.parent / ("host-loss-" + kind) / (sha + ".json")
                path = Path(release[path_key])
                if (path != expected or not path.is_absolute() or path.is_symlink()
                        or path.parent.is_symlink() or not path.is_file()
                        or hashlib.sha256(path.read_bytes()).hexdigest() != sha):
                    raise ValueError("release receipt path/hash")
                return json.loads(path.read_text(encoding="utf-8"))
            preflight = read_receipt("preflight", "preflightReceiptSha256", "preflightReceiptPath")
            operator = read_receipt("release", "operatorReceiptSha256", "operatorReceiptPath")
            canonical = lambda x: json.dumps(x, sort_keys=True, separators=(",", ":"),
                                             allow_nan=False).encode()
            if (preflight.get("schemaVersion") != "cityverse.host-loss-native-preflight/v1"
                    or preflight.get("source") != "direct-native-post-terminal/v1"
                    or preflight.get("generation") != 263
                    or preflight.get("clusterUid") != "39f0de2a-9987-4fe2-b6b7-4b6ee9cf3436"
                    or preflight.get("terminalStatusSha256") != terminal_sha
                    or preflight.get("zeroProofSha256") != zero_sha
                    or not isinstance(preflight.get("observation"), dict)
                    or preflight.get("nativeObservationSha256") !=
                       hashlib.sha256(canonical(preflight["observation"])).hexdigest()
                    or type(preflight.get("observedAt")) not in (int, float)
                    or preflight["observedAt"] <= record["secondSnapshot"]["observedAt"]
                    or operator != {"schemaVersion": "cityverse.host-loss-operator-release/v1",
                                    "operator": release["operator"], "intentOwner": row[1],
                                    "approved": True, "preflightReceiptSha256":
                                    release["preflightReceiptSha256"],
                                    "zeroProofSha256": zero_sha,
                                    "terminalStatusSha256": terminal_sha}
                    or not isinstance(release["operator"], str)
                    or not release["operator"] or release["operator"] == row[1]
                    or release["releasedAt"] < preflight["observedAt"]
                    or release["releasedAt"] - preflight["observedAt"] > 15):
                raise ValueError("release evidence content")
            if require_fresh and not 0 <= time.time() - preflight["observedAt"] <= 15:
                raise ValueError("native preflight expired before first generation")
        except (KeyError, TypeError, ValueError, AttributeError, OSError, sqlite3.Error):
            raise EvidenceUnavailable("Host-state-loss native preflight/operator release unavailable") from None

    def commit_host_release(self, *, preflight_path: Path, operator_path: Path,
                            verifier):
        """Offline-capable one-shot CAS; no production verifier is installed."""
        if (HOST_LOSS_RELEASE_VERIFIER_SHA256 is None or verifier is None
                or getattr(verifier, "provenance_sha256", None) !=
                   HOST_LOSS_RELEASE_VERIFIER_SHA256):
            raise EvidenceUnavailable("Host-state-loss native release verifier not installed")
        with _host_release_fence(self.path), self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            self._assert_gen263_migration(db)
            row = db.execute("SELECT phase,owner,record FROM ue_host_state_loss_reconciliations "
                             "WHERE generation_id=263").fetchone()
            if row is None or row[0] != "terminal":
                raise EvidenceUnavailable("Host-state-loss terminal CAS unavailable")
            record = json.loads(row[2])
            if "release" in record:
                raise EvidenceUnavailable("Host-state-loss release is one-shot")
            preflight_path, operator_path = Path(preflight_path), Path(operator_path)
            def exact_file(path, kind):
                if not path.is_absolute() or path.is_symlink() or not path.is_file():
                    raise EvidenceUnavailable("Host-state-loss release receipt unavailable")
                raw = path.read_bytes()
                sha = hashlib.sha256(raw).hexdigest()
                if path != self.path.parent / ("host-loss-" + kind) / (sha + ".json"):
                    raise EvidenceUnavailable("Host-state-loss release receipt path drift")
                return sha, json.loads(raw)
            pre_sha, preflight = exact_file(preflight_path, "preflight")
            op_sha, operator = exact_file(operator_path, "release")
            verifier.verify_preflight(preflight)
            verifier.verify_operator_release(operator, preflight_sha=pre_sha)
            status = db.execute("SELECT status FROM generations WHERE id=263").fetchone()[0]
            now = time.time()
            record["release"] = {"verifierSha256": HOST_LOSS_RELEASE_VERIFIER_SHA256,
                "preflightReceiptSha256": pre_sha, "preflightReceiptPath": str(preflight_path),
                "operatorReceiptSha256": op_sha, "operatorReceiptPath": str(operator_path),
                "operator": operator.get("operator"), "releasedAt": now}
            # Validate the exact proposed record against every on-disk receipt
            # before the SQLite CAS; errors roll back the entire release.
            proposed = json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False)
            db.execute("UPDATE ue_host_state_loss_reconciliations SET record=? "
                       "WHERE generation_id=263 AND phase='terminal' AND record=?",
                       (proposed, row[2]))
            if db.execute("SELECT changes()").fetchone()[0] != 1:
                raise EvidenceUnavailable("Host-state-loss release CAS lost")
            self._assert_host_release(db, require_fresh=True)
            return hashlib.sha256(proposed.encode()).hexdigest()

    def _assert_gen263_migration(self, db):
        host_terminal = self._assert_host_state_loss(db)
        latest = db.execute("SELECT id FROM generations ORDER BY id DESC LIMIT 1").fetchone()
        if latest != (263,):
            return
        journal = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                             "AND name='ue_exceptional_recoveries'").fetchone()
        if journal is None:
            raise EvidenceUnavailable("Gen263 ledger requires explicit backup and journal migration")
        migration_table = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                     "AND name='ue_gen263_migration'").fetchone()
        state = (db.execute("SELECT state,receipt_sha,backup_path,backup_sha,status_sha "
                            "FROM ue_gen263_migration WHERE generation_id=263").fetchone()
                 if migration_table else None)
        if (state is None or state[0] != "complete" or not isinstance(state[1], str)
                or len(state[1]) != 64 or any(ch not in "0123456789abcdef" for ch in state[1])
                or not isinstance(state[2], str) or not isinstance(state[3], str)
                or len(state[3]) != 64 or any(ch not in "0123456789abcdef" for ch in state[3])
                or not isinstance(state[4], str) or len(state[4]) != 64
                or any(ch not in "0123456789abcdef" for ch in state[4])):
            raise EvidenceUnavailable("Gen263 migration pending or unknown; operator reconciliation required")
        backup = Path(state[2])
        receipt = backup.with_suffix(".receipt.json")
        try:
            if (not backup.is_absolute() or backup.is_symlink() or receipt.is_symlink()
                    or not backup.is_file() or not receipt.is_file()
                    or hashlib.sha256(backup.read_bytes()).hexdigest() != state[3]
                    or hashlib.sha256(receipt.read_bytes()).hexdigest() != state[1]):
                raise EvidenceUnavailable("Gen263 migration backup or receipt requires operator reconciliation")
        except OSError:
            raise EvidenceUnavailable("Gen263 migration backup or receipt unavailable") from None
        status_raw = db.execute("SELECT status FROM generations WHERE id=263").fetchone()[0]
        if hashlib.sha256(status_raw.encode()).hexdigest() != state[4]:
            completed = db.execute("SELECT phase FROM ue_exceptional_recoveries "
                                   "WHERE generation_id=263").fetchone()
            try:
                result = json.loads(status_raw)
            except (TypeError, ValueError):
                result = None
            if (not host_terminal and
                    (completed != ("completed",) or not isinstance(result, dict)
                     or result.get("recoveryMode") != "exceptional-state-loss"
                     or not isinstance(result.get("exceptionalRecovery"), dict)
                     or result["exceptionalRecovery"].get("state") != "verified")):
                raise EvidenceUnavailable("Gen263 migration status SHA256 drift requires operator reconciliation")

    def __init__(self, path: Path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            generations_present = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                             "AND name='generations'").fetchone()
            journal_present = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                         "AND name='ue_exceptional_recoveries'").fetchone()
            if generations_present:
                self._assert_gen263_migration(db)
            elif (self.path.with_name(self.path.name + ".host-loss-intent.json").exists()
                  or self.path.with_name(self.path.name + ".host-loss-intent.json").is_symlink()
                  or db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                "AND name='ue_host_state_loss_reconciliations'").fetchone()):
                raise EvidenceUnavailable("Host-state-loss external intent forbids empty ledger bootstrap")
            elif (self.path.with_name(self.path.name + ".unrecorded-reboot-quarantine.json").exists()
                  or self.path.with_name(self.path.name + ".unrecorded-reboot-quarantine.json").is_symlink()
                  or db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                "AND name='ue_unrecorded_host_reboots'").fetchone()):
                raise EvidenceUnavailable("Unrecorded host reboot quarantine forbids empty ledger bootstrap")
            db.execute("CREATE TABLE IF NOT EXISTS generations (id INTEGER PRIMARY KEY AUTOINCREMENT, desired TEXT NOT NULL, allocation TEXT NOT NULL, created REAL NOT NULL, status TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS ue_reconciliation_watchdogs (generation_id INTEGER PRIMARY KEY, last_established REAL NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS ue_exceptional_recoveries (generation_id INTEGER PRIMARY KEY, plan_sha TEXT NOT NULL, baseline_sha TEXT NOT NULL, phase TEXT NOT NULL, record TEXT NOT NULL)")
            legacy = db.execute("SELECT g.id,g.desired,g.created,g.status FROM generations g LEFT JOIN ue_reconciliation_watchdogs w ON w.generation_id=g.id WHERE w.generation_id IS NULL AND g.id=(SELECT MAX(id) FROM generations)").fetchone()
            if legacy:
                result = json.loads(legacy[3])
                if result.get("generation") == legacy[0]:
                    # Migration retains an original historical observation, not
                    # restart time. It does not make public evidence fresh.
                    self._checkpoint(db, result, legacy[1], legacy[2], historical=True)

    def connect(self):
        return sqlite3.connect(self.path, timeout=30)

    @staticmethod
    def decode(row):
        if row is None:
            return None
        return {"generation": row[0], "desired": json.loads(row[1]), "allocation": json.loads(row[2]),
                "created": row[3], "result": json.loads(row[4]),
                "lastEstablishedAt": row[5] if len(row) > 5 else None}

    def current(self):
        with self.connect() as db:
            return self.decode(db.execute("SELECT g.*, w.last_established FROM generations g LEFT JOIN ue_reconciliation_watchdogs w ON w.generation_id=g.id ORDER BY g.id DESC LIMIT 1").fetchone())

    def read_generation(self, generation):
        """Read immutable allocation ownership for a historical generation."""
        if type(generation) is not int or generation <= 0:
            raise ValueError("A positive generation identity is required")
        with self.connect() as db:
            return self.decode(db.execute("SELECT * FROM generations WHERE id=?", (generation,)).fetchone())

    def complete_gen11_terminal_zero_release(self, audit_envelope, *, now):
        """Atomically preserve failed gen11 and append its exact zero successor."""
        canonical = lambda value: json.dumps(value, sort_keys=True, separators=(",", ":"),
                                             allow_nan=False).encode()
        digest = lambda value: hashlib.sha256(canonical(value)).hexdigest()
        def recent(value):
            try:
                return -1 <= now - seconds(value) <= 15
            except (TypeError, ValueError, OverflowError):
                return False
        expected_top = {"schema", "roundId", "roundSequence", "roundReleaseSha256",
                        "generation", "historicalStatusSha256", "historicalRequested",
                        "historicalExecutionOutcome", "coreZeroEnvelope", "nativeZeroEnvelope",
                        "physicalPostEnvelope", "writerFence", "observedAt", "mutationAuthorized"}
        if (not isinstance(audit_envelope, dict) or set(audit_envelope) != {"evidence", "sha256"}
                or digest(audit_envelope.get("evidence")) != audit_envelope.get("sha256")):
            raise EvidenceUnavailable("Gen11 terminal zero audit envelope is invalid")
        audit = audit_envelope["evidence"]
        if (not isinstance(audit, dict) or set(audit) != expected_top
                or audit.get("schema") != "cityverse.gen11-zero-terminal-release/v1"
                or audit.get("roundId") != "0f572103-06eb-4617-8ba4-ebf18e629d08"
                or audit.get("roundSequence") != 304
                or audit.get("roundReleaseSha256") != "1e39ece4870b2ba7aba168f21319dd68b9820f59268bfe687d889b75b173a9ab"
                or audit.get("generation") != 11 or audit.get("historicalRequested") != 50
                or audit.get("historicalExecutionOutcome") != "failed"
                or audit.get("mutationAuthorized") is not False
                or type(now) not in (int, float) or type(audit.get("observedAt")) not in (int, float)
                or not math.isfinite(now) or not math.isfinite(audit["observedAt"])
                or not 0 <= now - audit["observedAt"] <= 15):
            raise EvidenceUnavailable("Gen11 terminal zero audit identity is invalid or stale")
        def envelope(name, schema):
            value = audit.get(name)
            if (not isinstance(value, dict) or set(value) != {"evidence", "sha256"}
                    or digest(value.get("evidence")) != value.get("sha256")
                    or value["evidence"].get("schema") != schema
                    or value["evidence"].get("roundId") != audit["roundId"]
                    or value["evidence"].get("generation") != 11
                    or value["evidence"].get("mutationAuthorized") is not False):
                raise EvidenceUnavailable("Gen11 terminal zero source envelope is invalid")
            return value["evidence"]
        core = envelope("coreZeroEnvelope", "cityverse.zero-resident-native-readback/v1")
        native = envelope("nativeZeroEnvelope", "cityverse.zero-resident-ran-upf-readback/v1")
        physical = envelope("physicalPostEnvelope", "cityverse.wsl-zero-resident-post-retirement/v1")
        core_sources = {"native": "direct-amf-oam-registered-ue-context",
                        "smf": "direct-smf-oam-pinned-context-scope",
                        "pcf": "direct-pcf-oam-pinned-am-sm-scope",
                        "uePods": "pinned-kubernetes-namespace-pod-inventory"}
        if set(core) != {"schema", "roundId", "generation", *core_sources, "mutationAuthorized"}:
            raise EvidenceUnavailable("Gen11 terminal core zero proof is incomplete")
        for source, expected_source in core_sources.items():
            row = core.get(source, {})
            if (set(row) != {"count", "complete", "source", "observedAt"}
                    or row.get("count") != 0 or row.get("complete") is not True
                    or row.get("source") != expected_source or not recent(row.get("observedAt"))):
                raise EvidenceUnavailable("Gen11 terminal core zero proof is incomplete")
        if (set(native) != {"schema", "roundId", "generation", "actionId", "token",
                           "oldPodUid", "newPodUid", "gnb", "upf", "startedAt", "finishedAt",
                           "observedAt", "mutationAuthorized"}
                or native.get("actionId") != "0b7dd79f-d9a8-40e5-810a-29dc56f24ec2"
                or not isinstance(native.get("token"), str) or not native["token"]):
            raise EvidenceUnavailable("Gen11 terminal native zero ownership changed")
        for kind in ("gnb", "upf"):
            rows = native.get(kind)
            if not isinstance(rows, dict) or set(rows) != set(SLICES):
                raise EvidenceUnavailable("Gen11 terminal native zero proof is incomplete")
            if any(set(row) != {"count", "complete", "source", "observedAt"}
                   or row.get("count") != 0 or row.get("complete") is not True
                   or row.get("source") != f"direct-{kind}-{'ue-context' if kind == 'gnb' else 'pfcp-session'}-{name}"
                   or not recent(row.get("observedAt")) for name, row in rows.items()):
                raise EvidenceUnavailable("Gen11 terminal native zero proof is incomplete")
        required_absence = ("oldPodAbsent", "oldSandboxAbsent", "oldContainerAbsent",
                            "oldPidNamespaceAbsent", "oldNetNamespaceAbsent", "oldCgroupAbsent",
                            "oldSocketInodesAbsent", "namespaceScanComplete", "cgroupScanComplete",
                            "socketScanComplete", "newReady", "newTokenAbsent")
        physical_fields = {"schema", "beforeSha256", "roundId", "generation", "actionId",
                           "token", "oldPodUid", "oldSandboxId", "oldContainerId",
                           "oldPidNamespace", "oldNetNamespace", "oldPodAbsent",
                           "oldSandboxAbsent", "oldContainerAbsent", "oldPidNamespaceAbsent",
                           "oldNetNamespaceAbsent", "oldCgroupAbsent", "oldSocketInodesAbsent",
                           "namespaceScanComplete", "cgroupScanComplete", "socketScanComplete",
                           "newPodUid", "newOwnerUid", "newNode", "newImage", "newReady",
                           "newRestartCount", "newTokenAbsent", "newWorkers", "newFlowSockets",
                           "observedAt", "mutationAuthorized"}
        if (set(physical) != physical_fields
                or physical.get("actionId") != native.get("actionId")
                or physical.get("token") != native.get("token")
                or physical.get("oldPodUid") != "f3059c21-004d-4240-af0b-51e69a2396fc"
                or physical.get("newPodUid") != "06020838-ca6f-46ef-885c-b77524279e19"
                or any(physical.get(key) is not True for key in required_absence)
                or any(type(stamp) not in (int, float) or not -1 <= now - stamp <= 15
                       for stamp in physical.get("observedAt", {}).values())):
            raise EvidenceUnavailable("Gen11 terminal physical absence proof is incomplete")
        fence = audit.get("writerFence")
        fence_fields = {"backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent",
                        "checkedDatabasePaths", "nodeBootId", "startedAt", "finishedAt", "observedAt"}
        if (not isinstance(fence, dict) or set(fence) != fence_fields
                or any(fence.get(key) is not True for key in ("backendLifetimeLockHeld",
                    "sqliteExclusiveLockHeld", "launcherAbsent", "uvicornAbsent",
                    "portForwardsAbsent", "dbWritersAbsent"))
                or not ({str(self.path.resolve()),
                         "/home/kiki/.local/state/5gcityverse/onprem/ue-state.sqlite3"}
                        & set(fence.get("checkedDatabasePaths", [])))
                or any(type(fence.get(key)) not in (int, float) or not -1 <= now - fence[key] <= 15
                       for key in ("startedAt", "finishedAt", "observedAt"))):
            raise EvidenceUnavailable("Gen11 terminal writer fence is incomplete")
        with self.connect() as db:
            db.execute("BEGIN EXCLUSIVE")
            db.execute("CREATE TABLE IF NOT EXISTS ue_terminal_zero_releases (generation_id INTEGER PRIMARY KEY, audit_sha TEXT NOT NULL, next_generation_id INTEGER NOT NULL UNIQUE, record TEXT NOT NULL)")
            latest = db.execute("SELECT id,desired,allocation,created,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
            if latest is None or latest[0] != 11:
                raise EvidenceUnavailable("Gen11 is not the current generation")
            status_sha = hashlib.sha256(latest[4].encode()).hexdigest()
            status = json.loads(latest[4])
            if (status_sha != audit.get("historicalStatusSha256")
                    or json.loads(latest[1]) != {"embb": 50, "urllc": 0, "mmtc": 0, "v2x": 0}
                    or status.get("generation") != 11 or status.get("status") != "failed"
                    or status.get("requested") != 50
                    or db.execute("SELECT 1 FROM ue_terminal_zero_releases WHERE generation_id=11").fetchone()):
                raise EvidenceUnavailable("Historical gen11 failure changed or was already released")
            zero = dict.fromkeys(SLICES, 0)
            cursor = db.execute("INSERT INTO generations(desired,allocation,created,status) VALUES (?,?,?,?)",
                                (json.dumps(zero), "[]", now, "{}"))
            result = blank_status(cursor.lastrowid, zero)
            db.execute("UPDATE generations SET status=? WHERE id=?",
                       (json.dumps(result), cursor.lastrowid))
            record = {"schema": "cityverse.gen11-terminal-zero-ledger/v1",
                      "generation": 11, "historicalStatusSha256": status_sha,
                      "auditSha256": audit_envelope["sha256"],
                      "nextGeneration": cursor.lastrowid, "releasedAt": now}
            db.execute("INSERT INTO ue_terminal_zero_releases VALUES (?,?,?,?)",
                       (11, audit_envelope["sha256"], cursor.lastrowid,
                        json.dumps(record, sort_keys=True, allow_nan=False)))
            return {"released": True, "historicalGeneration": 11,
                    "historicalStatusSha256": status_sha,
                    "nextGeneration": cursor.lastrowid, "desired": zero,
                    "auditSha256": audit_envelope["sha256"]}

    def exceptional_revision(self):
        """Read the exact latest durable status bytes for an operator CAS fence."""
        with self.connect() as db:
            row = db.execute("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
            return None if row is None else {"generation": row[0],
                "statusSha256": hashlib.sha256(row[1].encode()).hexdigest(), "result": json.loads(row[1])}

    def reserve_exceptional(self, *, generation, status_sha256, plan_sha256, record):
        """One-shot durable maintenance intent; never performs network mutation."""
        if generation != 263 or not isinstance(record, dict):
            raise EvidenceUnavailable("Only the reviewed gen263 exceptional scope is supported")
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if self._assert_host_state_loss(db):
                raise EvidenceUnavailable("Host-state-loss intent owns gen263")
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                          "AND name='ue_host_state_loss_reconciliations'").fetchone():
                raise EvidenceUnavailable("Host-state-loss intent owns gen263")
            row = db.execute("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
            if (row is None or row[0] != generation
                    or hashlib.sha256(row[1].encode()).hexdigest() != status_sha256
                    or db.execute("SELECT 1 FROM ue_exceptional_recoveries WHERE generation_id=?", (generation,)).fetchone()):
                raise EvidenceUnavailable("Exceptional generation revision or ownership changed")
            db.execute("INSERT INTO ue_exceptional_recoveries VALUES (?,?,?,?,?)",
                (generation, plan_sha256, status_sha256, "reserved", json.dumps(record, sort_keys=True, allow_nan=False)))

    def exceptional_step(self, *, generation, plan_sha256, expected_phase, phase, receipt):
        """Append one sanitized intent/result receipt with an exact phase CAS."""
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if self._assert_host_state_loss(db):
                raise EvidenceUnavailable("Host-state-loss intent owns gen263")
            row = db.execute("SELECT plan_sha,phase,record FROM ue_exceptional_recoveries WHERE generation_id=?", (generation,)).fetchone()
            if row is None or row[0] != plan_sha256 or row[1] != expected_phase:
                raise EvidenceUnavailable("Exceptional receipt phase was superseded")
            record = json.loads(row[2])
            record.setdefault("receipts", []).append(receipt)
            changed = db.execute("UPDATE ue_exceptional_recoveries SET phase=?,record=? WHERE generation_id=? AND phase=?",
                (phase, json.dumps(record, sort_keys=True, allow_nan=False), generation, expected_phase))
            if changed.rowcount != 1:
                raise EvidenceUnavailable("Exceptional receipt CAS failed")
            return record

    def exceptional_record(self, generation):
        with self.connect() as db:
            row = db.execute("SELECT plan_sha,baseline_sha,phase,record FROM ue_exceptional_recoveries WHERE generation_id=?", (generation,)).fetchone()
            return None if row is None else {"planSha256": row[0], "baselineSha256": row[1],
                "phase": row[2], "record": json.loads(row[3])}

    def assert_no_active_exceptional(self):
        """Normal controller operations cannot act while an operator owns gen263."""
        with self.connect() as db:
            self._assert_gen263_migration(db)
            row = db.execute("SELECT id FROM generations ORDER BY id DESC LIMIT 1").fetchone()
            if row and db.execute("SELECT 1 FROM ue_exceptional_recoveries WHERE generation_id=? AND phase!='completed'",
                                  (row[0],)).fetchone():
                raise EvidenceUnavailable("Exceptional recovery owns the current generation")

    def exceptional_complete(self, *, generation, plan_sha256, proof):
        """Exact status-byte CAS preserves the failed counters and fences normal save."""
        if generation != 263 or not isinstance(proof, dict):
            raise EvidenceUnavailable("Invalid exceptional transition")
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if self._assert_host_state_loss(db):
                raise EvidenceUnavailable("Host-state-loss intent owns gen263")
            latest = db.execute("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
            journal = db.execute("SELECT plan_sha,baseline_sha,phase,record FROM ue_exceptional_recoveries WHERE generation_id=?", (generation,)).fetchone()
            if (latest is None or latest[0] != generation or journal is None or journal[0] != plan_sha256
                    or journal[2] != "zero_verified" or hashlib.sha256(latest[1].encode()).hexdigest() != journal[1]):
                raise EvidenceUnavailable("Exceptional ledger CAS or zero receipt unavailable")
            record = json.loads(journal[3])
            receipts = record.get("receipts", [])
            plan = record.get("plan", {})
            if (not isinstance(receipts, list) or len(receipts) != 7
                    or [r.get("kind") for r in receipts] != ["pcf_rollout", "pcf_rollout",
                        "amf_rollout", "amf_rollout", "v2x_gnb_rollout", "v2x_gnb_rollout", "zero_readback"]
                    or [r.get("phase") for r in receipts] != ["intent", "result", "intent", "result",
                                                          "intent", "result", "result"]
                    or receipts[-1].get("proof") != proof
                    or proof.get("schemaVersion") != "cityverse.gen263-exceptional-state-loss-zero/v1"
                    or proof.get("source") != "native-fresh-zero+pcf-new-epoch+callback-current-epoch"
                    or type(proof.get("stabilitySeconds")) not in (int, float)
                    or proof["stabilitySeconds"] < 60):
                raise EvidenceUnavailable("Complete exceptional action and zero receipts required")
            make_hash = lambda value: hashlib.sha256(json.dumps(
                value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
            if (plan.get("schemaVersion") != "cityverse.gen263-exceptional-state-loss-plan/v1"
                    or plan.get("recoveryMode") != "exceptional-state-loss"
                    or plan.get("prePcfState") != "unknown"
                    or plan.get("actions") != ["pcf_rollout", "amf_rollout", "v2x_gnb_rollout"]
                    or not isinstance(plan.get("reviewedPcfCandidate"), dict)
                    or plan.get("reviewedPcfCandidateSha256") !=
                       make_hash(plan.get("reviewedPcfCandidate"))
                    or plan.get("reviewedRegistryProvenanceSha256") !=
                       make_hash(plan.get("reviewedPcfCandidate", {}).get("registryProvenance"))
                    or plan.get("initialObservationSha256") != make_hash(plan.get("initialObservation"))
                    or proof.get("firstSha256") != make_hash(proof.get("firstObservation"))
                    or proof.get("secondSha256") != make_hash(proof.get("secondObservation"))):
                raise EvidenceUnavailable("Exceptional state-loss evidence bundle incomplete")
            for index, key in ((0, "pcf"), (2, "amf"), (4, "gnb-v2x")):
                intent, result = receipts[index:index + 2]
                expected = plan.get("identities", {}).get(key, {})
                candidate = plan.get("reviewedPcfCandidate", {})
                expected_new_image = (candidate.get("targetImageDigest") if key == "pcf"
                                      else intent.get("expectedImageDigest"))
                if (intent.get("oldPodUid") != expected.get("podUid")
                        or intent.get("oldBootEpoch") != expected.get("bootEpoch")
                        or intent.get("expectedImageDigest") != expected.get("imageDigest")
                        or intent.get("beforeSha256") != make_hash(intent.get("beforeObservation"))
                        or result.get("oldPodUid") != intent.get("oldPodUid")
                        or result.get("oldBootEpoch") != intent.get("oldBootEpoch")
                        or result.get("newPodUid") == intent.get("oldPodUid")
                        or result.get("newBootEpoch") == intent.get("oldBootEpoch")
                        or result.get("newImageDigest") != expected_new_image
                        or result.get("afterSha256") != make_hash(result.get("afterObservation"))):
                    raise EvidenceUnavailable("Exceptional rollout identity receipt incomplete")
                if key == "pcf":
                    after_pcf = result.get("afterObservation", {}).get("pcf", {})
                    current_state = after_pcf.get("currentState", {})
                    if (intent.get("targetImageDigest") != expected_new_image
                            or intent.get("registryProvenanceSha256") !=
                               plan.get("reviewedRegistryProvenanceSha256")
                            or intent.get("reviewedTemplateSha256") !=
                               candidate.get("reviewedTemplateSha256")
                            or after_pcf.get("imageDigest") != expected_new_image
                            or current_state.get("templateSha256") !=
                               candidate.get("reviewedTemplateSha256")
                            or current_state.get("binarySha256") != candidate.get("binarySha256")
                            or current_state.get("nrfRegistrationState") !=
                               "disabled-by-quarantine"):
                        raise EvidenceUnavailable("Exceptional PCF quarantine receipt incomplete")
            original = json.loads(latest[1])
            if (original.get("generation") != generation or original.get("requested") != 500
                    or original.get("registered") != 500 or original.get("pduEstablished") != 498
                    or original.get("trafficVerified") != 498 or original.get("exceptionalRecovery")):
                raise EvidenceUnavailable("Original 500/498 failure is not intact")
            updated = {**original, "status": "failed", "recoveryMode": "exceptional-state-loss",
                       "exceptionalRecovery": {"state": "verified", "planSha256": plan_sha256,
                           "originalStatus": original.get("status"), "originalResultSha256": journal[1],
                           "zeroProof": proof, "receipts": receipts}}
            changed = db.execute("UPDATE generations SET status=? WHERE id=? AND status=?",
                (json.dumps(updated, sort_keys=True, allow_nan=False), generation, latest[1]))
            if changed.rowcount != 1:
                raise EvidenceUnavailable("Exceptional ledger status CAS failed")
            db.execute("UPDATE ue_exceptional_recoveries SET phase='completed' WHERE generation_id=? AND phase='zero_verified'", (generation,))
            return updated

    def history_allocations(self) -> set[str]:
        with self.connect() as db:
            return {item["supi"] for row in db.execute("SELECT allocation FROM generations") for item in json.loads(row[0])}

    def request(self, counts: dict[str, int]):
        counts = validate_counts(counts)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            self._assert_gen263_migration(db)
            latest = db.execute("SELECT id FROM generations ORDER BY id DESC LIMIT 1").fetchone()
            self._assert_host_release(db, require_fresh=latest == (263,))
            current = self.decode(db.execute("SELECT * FROM generations ORDER BY id DESC LIMIT 1").fetchone())
            if current and db.execute("SELECT 1 FROM ue_exceptional_recoveries WHERE generation_id=? AND phase!='completed'", (current["generation"],)).fetchone():
                raise EvidenceUnavailable("Exceptional recovery owns the current generation")
            if current and current["desired"] == counts:
                return current, False
            cursor = db.execute("INSERT INTO generations(desired, allocation, created, status) VALUES (?, ?, ?, ?)",
                                (json.dumps(counts), json.dumps(allocate(counts)), time.time(), "{}"))
            result = blank_status(cursor.lastrowid, counts)
            db.execute("UPDATE generations SET status=? WHERE id=?", (json.dumps(result), cursor.lastrowid))
            return self.decode(db.execute("SELECT * FROM generations WHERE id=?", (cursor.lastrowid,)).fetchone()), True

    def request_round_owned_zero(self, *, expected_generation: int,
                                 expected_status_sha256: str,
                                 reservation_sha256: str):
        """Atomically append one zero generation for an exact round reservation."""
        valid_sha = lambda value: (type(value) is str and len(value) == 64
                                   and all(char in "0123456789abcdef" for char in value))
        if (expected_generation != 17
                or not valid_sha(expected_status_sha256)
                or not valid_sha(reservation_sha256)):
            raise EvidenceUnavailable("Invalid round-owned zero CAS authority")
        zero = dict.fromkeys(SLICES, 0)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE IF NOT EXISTS ue_round_owned_zero_releases "
                       "(source_generation INTEGER PRIMARY KEY, status_sha TEXT NOT NULL, "
                       "reservation_sha TEXT NOT NULL UNIQUE, next_generation INTEGER NOT NULL UNIQUE, "
                       "record TEXT NOT NULL)")
            receipt = db.execute(
                "SELECT status_sha,reservation_sha,next_generation,record "
                "FROM ue_round_owned_zero_releases WHERE source_generation=?",
                (expected_generation,)).fetchone()
            if receipt:
                expected_record = {"schema": "cityverse.round-owned-zero-release/v1",
                                   "sourceGeneration": expected_generation,
                                   "sourceStatusSha256": expected_status_sha256,
                                   "reservationSha256": reservation_sha256,
                                   "nextGeneration": receipt[2]}
                if (receipt[0] != expected_status_sha256 or receipt[1] != reservation_sha256):
                    raise EvidenceUnavailable("Round-owned zero receipt authority changed")
                try:
                    recorded = json.loads(receipt[3])
                except (TypeError, ValueError, json.JSONDecodeError):
                    recorded = None
                latest_id = db.execute(
                    "SELECT id FROM generations ORDER BY id DESC LIMIT 1").fetchone()
                if recorded != expected_record or latest_id != (receipt[2],):
                    raise EvidenceUnavailable("Round-owned zero receipt or successor changed")
                current = self.decode(db.execute(
                    "SELECT * FROM generations WHERE id=?", (receipt[2],)).fetchone())
                if current is None or current["desired"] != zero:
                    raise EvidenceUnavailable("Round-owned zero successor changed")
                return current, False
            self._assert_gen263_migration(db)
            self._assert_host_release(db, require_fresh=False)
            latest = db.execute(
                "SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
            if (latest is None or latest[0] != expected_generation
                    or hashlib.sha256(latest[1].encode()).hexdigest() != expected_status_sha256):
                raise EvidenceUnavailable("Round-owned zero generation or status changed")
            cursor = db.execute(
                "INSERT INTO generations(desired,allocation,created,status) VALUES (?,?,?,?)",
                (json.dumps(zero), "[]", time.time(), "{}"))
            result = blank_status(cursor.lastrowid, zero)
            db.execute("UPDATE generations SET status=? WHERE id=?",
                       (json.dumps(result), cursor.lastrowid))
            record = {"schema": "cityverse.round-owned-zero-release/v1",
                      "sourceGeneration": expected_generation,
                      "sourceStatusSha256": expected_status_sha256,
                      "reservationSha256": reservation_sha256,
                      "nextGeneration": cursor.lastrowid}
            db.execute("INSERT INTO ue_round_owned_zero_releases VALUES (?,?,?,?,?)",
                       (expected_generation, expected_status_sha256, reservation_sha256,
                        cursor.lastrowid, json.dumps(record, sort_keys=True)))
            return self.decode(db.execute(
                "SELECT * FROM generations WHERE id=?", (cursor.lastrowid,)).fetchone()), True

    def request_gen27_post_timeout_zero(self, *, expected_status_sha256: str,
                                        recovery_sha256: str, zero_proof: dict[str, Any],
                                        now: float | None = None):
        """Append one zero generation after exact gen27 timeout-release proof.

        This is a ledger-only CAS.  The caller must collect the proof after the
        ordinary generation cleanup has completed; this method never performs
        Kubernetes or core-network mutation.
        """
        valid_sha = lambda value: (type(value) is str and len(value) == 64
                                   and all(char in "0123456789abcdef" for char in value))
        if not valid_sha(expected_status_sha256) or not valid_sha(recovery_sha256):
            raise EvidenceUnavailable("Invalid gen27 recovery CAS authority")
        now = time.time() if now is None else now
        if type(now) not in (int, float) or not math.isfinite(now):
            raise EvidenceUnavailable("Invalid gen27 recovery clock")
        if not isinstance(zero_proof, dict) or set(zero_proof) != {
                "schema", "sourceGeneration", "sourceStatusSha256", "observedAt",
                "cleanup", "ownership", "nativeZero", "trafficAbsence"}:
            raise EvidenceUnavailable("Gen27 native-zero proof schema changed")
        if (zero_proof.get("schema") != "cityverse.gen27-post-timeout-zero/v1"
                or zero_proof.get("sourceGeneration") != 27
                or zero_proof.get("sourceStatusSha256") != expected_status_sha256):
            raise EvidenceUnavailable("Gen27 native-zero proof authority changed")
        try:
            observed = seconds(zero_proof["observedAt"])
        except (TypeError, ValueError, OverflowError):
            raise EvidenceUnavailable("Gen27 native-zero proof time is invalid") from None
        if observed > now + 1 or now - observed > 15:
            raise EvidenceUnavailable("Gen27 native-zero proof is stale")
        cleanup = zero_proof.get("cleanup")
        if (not isinstance(cleanup, dict) or set(cleanup) != {
                "generation", "observedAbsentAfterTimeout", "source"}
                or cleanup.get("generation") != 27
                or cleanup.get("observedAbsentAfterTimeout") is not True
                or cleanup.get("source") != "durable-timeout-status-plus-kubernetes-absence"):
            raise EvidenceUnavailable("Gen27 owned cleanup proof is incomplete")
        ownership = zero_proof.get("ownership")
        if (not isinstance(ownership, dict) or set(ownership) != {
                "namespace", "namespaceUid", "selector", "inventoryComplete",
                "ownedPods", "foreignPodsTouched"}
                or not isinstance(ownership.get("namespace"), str) or not ownership["namespace"]
                or not isinstance(ownership.get("namespaceUid"), str) or not ownership["namespaceUid"]
                or ownership.get("selector") != "cityverse.io/generation=27"
                or ownership.get("inventoryComplete") is not True
                or ownership.get("ownedPods") != []
                or ownership.get("foreignPodsTouched") is not False):
            raise EvidenceUnavailable("Gen27 ownership absence proof is incomplete")
        native = zero_proof.get("nativeZero")
        native_sources = {"ue", "amf", "smf", "upf"}
        if not isinstance(native, dict) or set(native) != native_sources:
            raise EvidenceUnavailable("Gen27 native-zero source set is incomplete")
        for name in native_sources:
            source = native.get(name)
            required = {"source", "observedAt", "complete", "count"}
            if name == "smf":
                required.add("inventoryComplete")
            if name == "upf":
                required.add("epochIdentities")
            try:
                source_time = seconds(source.get("observedAt")) if isinstance(source, dict) else 0
            except (TypeError, ValueError, OverflowError):
                source_time = 0
            if (not isinstance(source, dict) or set(source) != required
                    or not isinstance(source.get("source"), str) or not source["source"]
                    or source.get("complete") is not True or source.get("count") != 0
                    or source_time > now + 1 or now - source_time > 15):
                raise EvidenceUnavailable("Gen27 native-zero source proof is incomplete")
            if name == "smf" and source.get("inventoryComplete") is not True:
                raise EvidenceUnavailable("Gen27 SMF zero inventory is incomplete")
            if (name == "upf" and (not isinstance(source.get("epochIdentities"), dict)
                    or set(source["epochIdentities"]) != set(SLICES)
                    or any(value in (None, "", {}) for value in source["epochIdentities"].values()))):
                raise EvidenceUnavailable("Gen27 UPF epoch proof is incomplete")
        traffic = zero_proof.get("trafficAbsence")
        if (not isinstance(traffic, dict) or set(traffic) != {
                "source", "observedAt", "inventoryComplete", "generation",
                "ownedPods", "ownedWorkers"}
                or traffic.get("source") != "kubernetes-owned-generation-inventory/v1"
                or traffic.get("inventoryComplete") is not True
                or traffic.get("generation") != 27
                or traffic.get("ownedPods") != [] or traffic.get("ownedWorkers") != []):
            raise EvidenceUnavailable("Gen27 traffic absence proof is incomplete")
        try:
            traffic_time = seconds(traffic.get("observedAt"))
        except (TypeError, ValueError, OverflowError):
            traffic_time = 0
        if traffic_time > now + 1 or now - traffic_time > 15:
            raise EvidenceUnavailable("Gen27 traffic absence proof is stale")
        proof_sha256 = hashlib.sha256(json.dumps(
            zero_proof, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
        zero = dict.fromkeys(SLICES, 0)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE IF NOT EXISTS ue_gen27_post_timeout_zero "
                       "(source_generation INTEGER PRIMARY KEY, status_sha TEXT NOT NULL, "
                       "recovery_sha TEXT NOT NULL UNIQUE, proof_sha TEXT NOT NULL, "
                       "next_generation INTEGER NOT NULL UNIQUE, record TEXT NOT NULL)")
            receipt = db.execute(
                "SELECT status_sha,recovery_sha,proof_sha,next_generation,record "
                "FROM ue_gen27_post_timeout_zero WHERE source_generation=27").fetchone()
            if receipt:
                expected_record = {"schema": "cityverse.gen27-post-timeout-zero-receipt/v1",
                                   "sourceGeneration": 27,
                                   "sourceStatusSha256": expected_status_sha256,
                                   "recoverySha256": recovery_sha256,
                                   "zeroProofSha256": proof_sha256,
                                   "nextGeneration": receipt[3]}
                try:
                    recorded = json.loads(receipt[4])
                except (TypeError, ValueError, json.JSONDecodeError):
                    recorded = None
                latest = db.execute("SELECT id FROM generations ORDER BY id DESC LIMIT 1").fetchone()
                if (receipt[:3] != (expected_status_sha256, recovery_sha256, proof_sha256)
                        or recorded != expected_record or latest != (receipt[3],)):
                    raise EvidenceUnavailable("Gen27 recovery receipt or successor changed")
                current = self.decode(db.execute(
                    "SELECT * FROM generations WHERE id=?", (receipt[3],)).fetchone())
                if current is None or current["desired"] != zero:
                    raise EvidenceUnavailable("Gen27 zero successor changed")
                return current, False
            self._assert_gen263_migration(db)
            self._assert_host_release(db, require_fresh=False)
            latest = db.execute(
                "SELECT id,desired,created,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
            if (latest is None or latest[0] != 27
                    or hashlib.sha256(latest[3].encode()).hexdigest() != expected_status_sha256):
                raise EvidenceUnavailable("Gen27 generation or status changed")
            try:
                desired, status = json.loads(latest[1]), json.loads(latest[3])
            except (TypeError, ValueError, json.JSONDecodeError):
                raise EvidenceUnavailable("Gen27 durable state is malformed") from None
            timeout_error = "Reconciliation timed out; graceful UE shutdown requested; release remains independently verified"
            if (set(desired) != set(SLICES) or sum(desired.values()) != 50
                    or any(type(value) is not int or value < 0 for value in desired.values())
                    or status.get("generation") != 27 or status.get("status") not in {"failed", "degraded"}
                    or status.get("requested") != 50 or status.get("pduEstablished") != 0
                    or status.get("trafficVerified") != 0
                    or timeout_error not in status.get("errors", [])
                    or observed < latest[2]):
                raise EvidenceUnavailable("Gen27 is not the exact post-timeout failed fleet")
            cursor = db.execute(
                "INSERT INTO generations(desired,allocation,created,status) VALUES (?,?,?,?)",
                (json.dumps(zero), "[]", now, "{}"))
            result = blank_status(cursor.lastrowid, zero)
            db.execute("UPDATE generations SET status=? WHERE id=?",
                       (json.dumps(result), cursor.lastrowid))
            record = {"schema": "cityverse.gen27-post-timeout-zero-receipt/v1",
                      "sourceGeneration": 27,
                      "sourceStatusSha256": expected_status_sha256,
                      "recoverySha256": recovery_sha256,
                      "zeroProofSha256": proof_sha256,
                      "nextGeneration": cursor.lastrowid}
            db.execute("INSERT INTO ue_gen27_post_timeout_zero VALUES (?,?,?,?,?,?)",
                       (27, expected_status_sha256, recovery_sha256, proof_sha256,
                        cursor.lastrowid, json.dumps(record, sort_keys=True)))
            return self.decode(db.execute(
                "SELECT * FROM generations WHERE id=?", (cursor.lastrowid,)).fetchone()), True

    def request_gen30_post_timeout_zero(self, *, expected_status_sha256: str,
                                        recovery_sha256: str, zero_proof: dict[str, Any],
                                        now: float | None = None):
        """Append one zero generation after exact gen30 timeout-release proof.

        This is a ledger-only CAS.  The caller must collect the proof after the
        ordinary generation cleanup has completed; this method never performs
        Kubernetes or core-network mutation.
        """
        valid_sha = lambda value: (type(value) is str and len(value) == 64
                                   and all(char in "0123456789abcdef" for char in value))
        if not valid_sha(expected_status_sha256) or not valid_sha(recovery_sha256):
            raise EvidenceUnavailable("Invalid gen30 recovery CAS authority")
        now = time.time() if now is None else now
        if type(now) not in (int, float) or not math.isfinite(now):
            raise EvidenceUnavailable("Invalid gen30 recovery clock")
        if not isinstance(zero_proof, dict) or set(zero_proof) != {
                "schema", "sourceGeneration", "sourceStatusSha256", "observedAt",
                "cleanup", "ownership", "nativeZero", "trafficAbsence"}:
            raise EvidenceUnavailable("Gen30 native-zero proof schema changed")
        if (zero_proof.get("schema") != "cityverse.gen30-post-timeout-zero/v1"
                or zero_proof.get("sourceGeneration") != 30
                or zero_proof.get("sourceStatusSha256") != expected_status_sha256):
            raise EvidenceUnavailable("Gen30 native-zero proof authority changed")
        try:
            observed = seconds(zero_proof["observedAt"])
        except (TypeError, ValueError, OverflowError):
            raise EvidenceUnavailable("Gen30 native-zero proof time is invalid") from None
        if observed > now + 1 or now - observed > 15:
            raise EvidenceUnavailable("Gen30 native-zero proof is stale")
        cleanup = zero_proof.get("cleanup")
        if (not isinstance(cleanup, dict) or set(cleanup) != {
                "generation", "observedAbsentAfterTimeout", "source"}
                or cleanup.get("generation") != 30
                or cleanup.get("observedAbsentAfterTimeout") is not True
                or cleanup.get("source") != "durable-timeout-status-plus-kubernetes-absence"):
            raise EvidenceUnavailable("Gen30 owned cleanup proof is incomplete")
        ownership = zero_proof.get("ownership")
        if (not isinstance(ownership, dict) or set(ownership) != {
                "namespace", "namespaceUid", "selector", "inventoryComplete",
                "ownedPods", "foreignPodsTouched"}
                or not isinstance(ownership.get("namespace"), str) or not ownership["namespace"]
                or not isinstance(ownership.get("namespaceUid"), str) or not ownership["namespaceUid"]
                or ownership.get("selector") != "cityverse.io/generation=30"
                or ownership.get("inventoryComplete") is not True
                or ownership.get("ownedPods") != []
                or ownership.get("foreignPodsTouched") is not False):
            raise EvidenceUnavailable("Gen30 ownership absence proof is incomplete")
        native = zero_proof.get("nativeZero")
        native_sources = {"ue", "amf", "smf", "upf"}
        if not isinstance(native, dict) or set(native) != native_sources:
            raise EvidenceUnavailable("Gen30 native-zero source set is incomplete")
        for name in native_sources:
            source = native.get(name)
            required = {"source", "observedAt", "complete", "count"}
            if name == "smf":
                required.add("inventoryComplete")
            if name == "upf":
                required.add("epochIdentities")
            try:
                source_time = seconds(source.get("observedAt")) if isinstance(source, dict) else 0
            except (TypeError, ValueError, OverflowError):
                source_time = 0
            if (not isinstance(source, dict) or set(source) != required
                    or not isinstance(source.get("source"), str) or not source["source"]
                    or source.get("complete") is not True or source.get("count") != 0
                    or source_time > now + 1 or now - source_time > 15):
                raise EvidenceUnavailable("Gen30 native-zero source proof is incomplete")
            if name == "smf" and source.get("inventoryComplete") is not True:
                raise EvidenceUnavailable("Gen30 SMF zero inventory is incomplete")
            if (name == "upf" and (not isinstance(source.get("epochIdentities"), dict)
                    or set(source["epochIdentities"]) != set(SLICES)
                    or any(value in (None, "", {}) for value in source["epochIdentities"].values()))):
                raise EvidenceUnavailable("Gen30 UPF epoch proof is incomplete")
        traffic = zero_proof.get("trafficAbsence")
        if (not isinstance(traffic, dict) or set(traffic) != {
                "source", "observedAt", "inventoryComplete", "generation",
                "ownedPods", "ownedWorkers", "roundId", "sequence",
                "snapshotSha256", "tokens"}
                or traffic.get("source") != "authoritative-round-cleanup-ledger/v1"
                or traffic.get("inventoryComplete") is not True
                or traffic.get("generation") != 30
                or traffic.get("ownedPods") != [] or traffic.get("ownedWorkers") != []
                or not isinstance(traffic.get("roundId"), str) or not traffic["roundId"]
                or type(traffic.get("sequence")) is not int or traffic["sequence"] <= 0
                or not valid_sha(traffic.get("snapshotSha256"))
                or not isinstance(traffic.get("tokens"), list) or not traffic["tokens"]
                or any(not isinstance(token, str) or not token for token in traffic["tokens"])
                or traffic["tokens"] != sorted(set(traffic["tokens"]))):
            raise EvidenceUnavailable("Gen30 traffic absence proof is incomplete")
        try:
            traffic_time = seconds(traffic.get("observedAt"))
        except (TypeError, ValueError, OverflowError):
            traffic_time = 0
        if traffic_time > now + 1 or now - traffic_time > 15:
            raise EvidenceUnavailable("Gen30 traffic absence proof is stale")
        proof_sha256 = hashlib.sha256(json.dumps(
            zero_proof, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
        zero = dict.fromkeys(SLICES, 0)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE IF NOT EXISTS ue_gen30_post_timeout_zero "
                       "(source_generation INTEGER PRIMARY KEY, status_sha TEXT NOT NULL, "
                       "recovery_sha TEXT NOT NULL UNIQUE, proof_sha TEXT NOT NULL, "
                       "next_generation INTEGER NOT NULL UNIQUE, record TEXT NOT NULL)")
            receipt = db.execute(
                "SELECT status_sha,recovery_sha,proof_sha,next_generation,record "
                "FROM ue_gen30_post_timeout_zero WHERE source_generation=30").fetchone()
            if receipt:
                expected_record = {"schema": "cityverse.gen30-post-timeout-zero-receipt/v1",
                                   "sourceGeneration": 30,
                                   "sourceStatusSha256": expected_status_sha256,
                                   "recoverySha256": recovery_sha256,
                                   "zeroProofSha256": proof_sha256,
                                   "nextGeneration": receipt[3]}
                try:
                    recorded = json.loads(receipt[4])
                except (TypeError, ValueError, json.JSONDecodeError):
                    recorded = None
                latest = db.execute("SELECT id FROM generations ORDER BY id DESC LIMIT 1").fetchone()
                if (receipt[:3] != (expected_status_sha256, recovery_sha256, proof_sha256)
                        or recorded != expected_record or latest != (receipt[3],)):
                    raise EvidenceUnavailable("Gen30 recovery receipt or successor changed")
                current = self.decode(db.execute(
                    "SELECT * FROM generations WHERE id=?", (receipt[3],)).fetchone())
                if current is None or current["desired"] != zero:
                    raise EvidenceUnavailable("Gen30 zero successor changed")
                return current, False
            self._assert_gen263_migration(db)
            self._assert_host_release(db, require_fresh=False)
            latest = db.execute(
                "SELECT id,desired,created,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
            if (latest is None or latest[0] != 30
                    or hashlib.sha256(latest[3].encode()).hexdigest() != expected_status_sha256):
                raise EvidenceUnavailable("Gen30 generation or status changed")
            try:
                desired, status = json.loads(latest[1]), json.loads(latest[3])
            except (TypeError, ValueError, json.JSONDecodeError):
                raise EvidenceUnavailable("Gen30 durable state is malformed") from None
            timeout_error = "Reconciliation timed out; graceful UE shutdown requested; release remains independently verified"
            if (set(desired) != set(SLICES) or sum(desired.values()) != 100
                    or any(type(value) is not int or value < 0 for value in desired.values())
                    or status.get("generation") != 30 or status.get("status") not in {"failed", "degraded"}
                    or status.get("requested") != 100 or status.get("registered") != 0
                    or status.get("pduEstablished") != 0 or status.get("trafficVerified") != 0
                    or status.get("perUe") != []
                    or timeout_error not in status.get("errors", [])
                    or observed < latest[2]):
                raise EvidenceUnavailable("Gen30 is not the exact post-timeout failed fleet")
            cursor = db.execute(
                "INSERT INTO generations(desired,allocation,created,status) VALUES (?,?,?,?)",
                (json.dumps(zero), "[]", now, "{}"))
            result = blank_status(cursor.lastrowid, zero)
            db.execute("UPDATE generations SET status=? WHERE id=?",
                       (json.dumps(result), cursor.lastrowid))
            record = {"schema": "cityverse.gen30-post-timeout-zero-receipt/v1",
                      "sourceGeneration": 30,
                      "sourceStatusSha256": expected_status_sha256,
                      "recoverySha256": recovery_sha256,
                      "zeroProofSha256": proof_sha256,
                      "nextGeneration": cursor.lastrowid}
            db.execute("INSERT INTO ue_gen30_post_timeout_zero VALUES (?,?,?,?,?,?)",
                       (30, expected_status_sha256, recovery_sha256, proof_sha256,
                        cursor.lastrowid, json.dumps(record, sort_keys=True)))
            return self.decode(db.execute(
                "SELECT * FROM generations WHERE id=?", (cursor.lastrowid,)).fetchone()), True

    def save(self, result):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            self._assert_gen263_migration(db)
            row = db.execute("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
            if row and db.execute("SELECT 1 FROM ue_exceptional_recoveries WHERE generation_id=? AND phase!='completed'",
                                  (row[0],)).fetchone():
                raise EvidenceUnavailable("Exceptional recovery owns the current generation")
            if row and row[0] == result.get("generation"):
                durable = json.loads(row[1])
                if (durable.get("exceptionalRecovery", {}).get("state") == "verified"
                        or durable.get("hostStateLoss", {}).get("state") == "verified"):
                    return  # Ordinary reconciliation cannot erase a terminal receipt.
            self._assert_host_release(db, require_fresh=False)
            # An old reconciliation must never overwrite the active generation.
            updated = db.execute("UPDATE generations SET status=? WHERE id=? AND id=(SELECT MAX(id) FROM generations)",
                                 (json.dumps(result), result["generation"]))
            if not updated.rowcount:
                return
            desired, created = db.execute("SELECT desired, created FROM generations WHERE id=?", (result["generation"],)).fetchone()
            self._checkpoint(db, result, desired, created)

    @staticmethod
    def _checkpoint(db, result, desired, created, *, historical=False):
        requested = sum(json.loads(desired).values())
        try:
            observed = seconds(result.get("observedAt"))
        except (ValueError, TypeError, OverflowError):
            return
        # This is private watchdog state, never fresh public network evidence.
        age = time.time() - observed
        if (result.get("status") == "established" and requested > 0
                and created <= observed and age >= 0 and (historical or age <= 15)
                and all(type(result.get(key)) is int and result[key] == requested
                        for key in ("requested", "allocated", "registered", "pduEstablished", "trafficVerified"))
                and type(result.get("failed")) is int and result["failed"] == 0):
            db.execute("INSERT INTO ue_reconciliation_watchdogs(generation_id,last_established) VALUES (?,?) ON CONFLICT(generation_id) DO UPDATE SET last_established=MAX(last_established,excluded.last_established)",
                       (result["generation"], observed))


class EvidenceUnavailable(RuntimeError):
    pass


class HttpEvidenceAdapter:
    """Trusted read-only collector, NOT an API accepting evidence from the UI.

    v1 snapshot: generation, observedAt, sources (all five with available,
    source, observedAt), ues (one per SUPI), gnb (per-slice NGAP observation).
    The deployment must provide a native NF/PFCP collector implementing this
    contract. No generic Prometheus count is accepted as per-UE proof.
    """
    def __init__(self, url: str = "", token: str = ""):
        self.url, self.token = url, token

    def observe(self, generation: int):
        if not self.url:
            raise EvidenceUnavailable("CITYVERSE_ONPREM_EVIDENCE_URL is not configured")
        request = Request(f"{self.url.rstrip('/')}/v1/generations/{generation}/evidence",
                          headers={"Authorization": f"Bearer {self.token}"} if self.token else {})
        try:
            with urlopen(request, timeout=10) as response:
                data = json.load(response)
        except Exception:
            raise EvidenceUnavailable("NF evidence collector is unavailable") from None
        if not isinstance(data, dict) or data.get("schemaVersion") != "cityverse.evidence/v1":
            raise EvidenceUnavailable("Unsupported NF evidence collector schema")
        return data


class EvidenceVerifier:
    def __init__(self, max_age: float = 15, stable_seconds: float = 60, endpoints=None):
        self.max_age, self.stable_seconds = max_age, stable_seconds
        self.endpoints = dict(ENDPOINTS if endpoints is None else endpoints)
        self._generation = None
        self._epoch = None
        self._since: float | None = None
        self._last: float | None = None

    def reset(self):
        self._since = self._last = None

    def fresh(self, observed: Any, now: float, created: float, *, future_skew: float = 1):
        value = seconds(observed)
        return created <= value <= now + future_skew and now - value <= self.max_age

    def evaluate(self, generation: dict, evidence: dict, now: float | None = None):
        now = time.time() if now is None else now
        result = blank_status(generation["generation"], generation["desired"])
        # Retain original native source times/identities for UI and AI. Zero UE
        # cleanup can still be verified while transport health is unavailable.
        try:
            result['ranHealth']={'source':'native-ngap-sctp/v2','connected':True,
                                 'slices':json.loads(json.dumps(evidence.get('gnb',{})))}
            result['ranHealth']['connected']=bool(ran_connected(result,now))
            if evidence.get("generation") != generation["generation"]:
                raise EvidenceUnavailable("Evidence belongs to another generation")
            if not self.fresh(evidence.get("observedAt"), now, generation["created"]):
                raise EvidenceUnavailable("Evidence is stale or predates the generation")
            if result["requested"] == 0 and evidence.get("sources", {}).get("smf", {}).get("inventoryComplete") is False:
                raise EvidenceUnavailable("SMF exposes no complete context inventory; zero-session completion cannot be verified")
            for name in SOURCES:
                if name == "traffic" and result["requested"] == 0:
                    # A release-only snapshot deliberately does not run a UE
                    # traffic probe once no bearer should exist.
                    continue
                source = evidence.get("sources", {}).get(name, {})
                if source.get("available") is not True or not source.get("source") or not self.fresh(
                        source.get("observedAt"), now, generation["created"],
                        future_skew=5 if name in {"ue", "upf", "traffic"} else 1):
                    raise EvidenceUnavailable(f"{name} identity evidence is unavailable or stale")
                result["evidenceSources"].append(source["source"])
            rows = evidence.get("ues")
            if not isinstance(rows, list) or any(not isinstance(row, dict) or not isinstance(row.get("supi"), str) for row in rows):
                raise EvidenceUnavailable("Malformed per-UE evidence")
            identities = Counter(row["supi"] for row in rows)
            addresses = Counter(row.get("smf", {}).get("ip") for row in rows if row.get("smf", {}).get("ip"))
            interfaces = Counter((row.get("ue", {}).get("podUid"), row.get("ue", {}).get("tun")) for row in rows)
            pfcp_sessions = Counter((row.get("upf", {}).get("upf"), row.get("upf", {}).get("pfcpSeid")) for row in rows)
            uplink_tunnels = Counter((row.get("upf", {}).get("upf"), row.get("upf", {}).get("uplinkTeid")) for row in rows)
            expected = {item["supi"]: item["slice"] for item in generation["allocation"]}
            unexpected = [row["supi"] for row in rows if row["supi"] not in expected]
            if unexpected:
                result["errors"].append(f"Residual runtime contexts: {len(unexpected)}")
            by_supi = {row["supi"]: row for row in rows}
            try:
                upf_epochs = json.loads(evidence.get("sources", {}).get("upf", {}).get("epoch", "{}"))
            except (TypeError, ValueError):
                upf_epochs = {}
            if not isinstance(upf_epochs, dict):
                upf_epochs = {}
            for supi, name in expected.items():
                row = by_supi.get(supi, {})
                counts = result["slices"][name]
                amf, smf, upf, ue, probe = [row.get(source, {}) for source in ("amf", "smf", "upf", "ue", "traffic")]
                unique = identities[supi] == 1
                if row and (type(row.get("generation")) is not int or row["generation"] != generation["generation"]):
                    unique = False
                    result["errors"].append("Residual UE evidence from another generation")
                registered = unique and amf.get("registered") is True and self.fresh(amf.get("observedAt"), now, generation["created"])
                counts["registered"] += int(registered)
                ip = smf.get("ip")
                try:
                    network = ipaddress.ip_network(SLICES[name]["pool"])
                    address = ipaddress.ip_address(ip)
                    valid_ip = address in network and address not in {network.network_address, network.broadcast_address} and addresses[ip] == 1
                except (ValueError, TypeError):
                    valid_ip = False
                session_id = smf.get("sessionId")
                valid_session = isinstance(session_id, str) and session_id.isdigit() and 1 <= int(session_id) <= 255
                pdu = bool(registered and valid_session and type(smf.get("sessionCount")) is int and smf["sessionCount"] == 1
                           and smf.get("established") is True and type(smf.get("sst")) is int and smf["sst"] == SLICES[name]["sst"]
                           and smf.get("sd") == SLICES[name]["sd"] and smf.get("dnn") == "internet"
                           and smf.get("upf") == f"upf-{name}" and valid_ip
                           and self.fresh(smf.get("observedAt"), now, generation["created"]))
                counts["pduEstablished"] += int(pdu)
                traffic = bool(pdu and ue.get("running") is True and ue.get("podUid") and ue.get("tun")
                               and interfaces[(ue.get("podUid"), ue.get("tun"))] == 1
                               and ue.get("ip") == ip and ue.get("sessionId") == session_id
                               and upf.get("upf") == f"upf-{name}" and upf.get("sessionId") == session_id
                               and upf.get("ip") == ip and isinstance(upf.get("pfcpSeid"), str)
                               and upf["pfcpSeid"].isdigit() and 0 < int(upf["pfcpSeid"]) < 2**64
                               and pfcp_sessions[(upf.get("upf"), upf.get("pfcpSeid"))] == 1
                               and uplink_tunnels[(upf.get("upf"), upf.get("uplinkTeid"))] == 1
                               and all(type(upf.get(key)) is int and 0 < upf[key] < 2**32 for key in ("uplinkTeid", "downlinkTeid"))
                               and probe.get("success") is True and probe.get("interface") == ue.get("tun")
                               and probe.get("podUid") == ue.get("podUid") and probe.get("sourceIp") == ip
                               and probe.get("sessionId") == session_id and probe.get("endpoint") == self.endpoints.get(name)
                               and type(probe.get("received")) is int and type(probe.get("transmitted")) is int
                               and probe["received"] >= 1
                               and probe.get("transmitted", 0) >= probe.get("received", 0)
                               and self.fresh(ue.get("observedAt"), now, generation["created"], future_skew=5)
                               and self.fresh(upf.get("observedAt"), now, generation["created"], future_skew=5)
                               and self.fresh(probe.get("observedAt"), now, generation["created"], future_skew=5))
                counts["trafficVerified"] += int(traffic)
                nas = row.get('nas', {})
                nas_valid = (isinstance(nas, dict) and unique
                    and row.get('generation') == generation['generation']
                    and type(nas.get('generation')) is int and nas.get('generation') == generation['generation']
                    and nas.get('supi') == supi and bool(row.get('ownedPodUid'))
                    and nas.get('podUid') == row.get('ownedPodUid')
                    and nas.get('source') == 'owned-ueransim-nr-cli-status'
                    and self.fresh(nas.get('observedAt'), now, generation['created']))
                denied = bool(nas_valid and nas.get('rmState') == 'RM-DEREGISTERED'
                    and nas.get('updateState') == '5U3-ROAMING-NOT-ALLOWED'
                    and isinstance(nas.get('mmState'), str) and nas['mmState'].startswith('MM-DEREGISTERED/'))
                counts["failed"] += int(denied or bool(row.get("failed")) or not unique and supi in by_supi)
                # Whitelist every field; never forward arbitrary collector payload/secrets.
                result["perUe"].append({"supi": supi, "slice": name, "generation": row.get("generation"), "registered": registered,
                                        "pduEstablished": pdu, "trafficVerified": traffic,
                                        "ip": ip if valid_ip else None, "sessionId": session_id,
                                        "podUid": ue.get("podUid") or (nas.get('podUid') if nas_valid else None), "interface": ue.get("tun"),
                                        "failureCode": 'ue.registration_rejected' if denied else None,
                                        "nas": {key: nas.get(key) for key in ('source', 'supi', 'generation', 'podUid', 'observedAt', 'rmState', 'mmState', 'updateState')} if nas_valid else None,
                                        "upf": smf.get("upf"), "endpoint": probe.get("endpoint"),
                                        "smContextRef": smf.get("smContextRef"), "dnn": smf.get("dnn"),
                                        "sst": smf.get("sst"), "sd": smf.get("sd"),
                                        "pfcpSeid": upf.get("pfcpSeid"), "upfEpoch": upf_epochs.get(name),
                                        "observedAt": probe.get("observedAt") if traffic else None})
            for key in COUNTERS:
                result[key] = sum(item[key] for item in result["slices"].values())
            complete = (not result["errors"] and not unexpected and result["failed"] == 0 and all(result[key] == result["requested"] for key in COUNTERS[:-1]))
            epoch = evidence.get("sources", {}).get("upf", {}).get("epoch")
            if self._generation != result["generation"] or self._epoch != epoch or self._last is None or now - self._last > self.max_age:
                self._since = None
            self._epoch = epoch
            self._generation, self._last = result["generation"], now
            if complete:
                self._since = now if self._since is None else self._since
                result["stableSince"] = timestamp(self._since)
                # Collection can take seconds: evaluation time cannot extend
                # the native observation window, nor may tolerated clock skew.
                # Compare durations within their own precision domains: raw
                # evaluation clocks versus serialized observation clocks.
                observed_duration = max(0, min(now - self._since,
                    seconds(evidence["observedAt"]) - seconds(result["stableSince"])))
                result["status"] = ("established" if result["requested"] else "stopped") if observed_duration >= self.stable_seconds else "verifying_traffic"
            else:
                self._since = None
                result["status"] = "degraded" if unexpected else "registering" if result["registered"] < result["requested"] else "establishing_pdu" if result["pduEstablished"] < result["requested"] else "verifying_traffic"
            result["observedAt"] = evidence["observedAt"]
        except (EvidenceUnavailable, ValueError, TypeError, KeyError, AttributeError) as exc:
            self.reset()
            result = blank_status(generation["generation"], generation["desired"])
            result.update(status="verification_unavailable", errors=[str(exc) if isinstance(exc, EvidenceUnavailable) else "Malformed identity evidence"])
        for item in result["slices"].values():
            item["status"] = result["status"]
        return result


class UEController:
    def __init__(self, store: GenerationStore, adapter=None, driver=None, poll_seconds: float = 2):
        self.store = store
        if adapter is None and os.environ.get("CITYVERSE_ONPREM_EVIDENCE_MODE") == "native":
            from backend.onprem.evidence.collector import configured_native_collector
            adapter = configured_native_collector(store, driver)
        self.adapter = adapter or HttpEvidenceAdapter(os.environ.get("CITYVERSE_ONPREM_EVIDENCE_URL", ""), os.environ.get("CITYVERSE_ONPREM_EVIDENCE_TOKEN", ""))
        if adapter is None and os.environ.get("CITYVERSE_ONPREM_AMF_OAM_URL"):
            from backend.onprem.integrations.oam import CombinedEvidenceAdapter, NativeOamAdapter
            self.adapter = CombinedEvidenceAdapter(NativeOamAdapter(
                os.environ["CITYVERSE_ONPREM_AMF_OAM_URL"], os.environ.get("CITYVERSE_ONPREM_SMF_OAM_URL", ""),
                os.environ.get("CITYVERSE_ONPREM_OAM_TOKEN", ""), reference_db=store.path.with_suffix(".oam.sqlite3")), self.adapter)
        self.driver = driver
        self.verifier = EvidenceVerifier()
        self.poll_seconds = poll_seconds
        self._lock = asyncio.Lock()
        self._process_lock = None
        self.timeout = float(os.environ.get("CITYVERSE_ONPREM_UE_TIMEOUT", "900"))
        # Never write recovery state until this process owns the OS fence.
        self._needs_recovery = True
        self._bootstrap = {"generation": 0, "desired": {name: 0 for name in SLICES}, "allocation": [], "created": time.time()}
        self._bootstrap_result = blank_status()

    def status(self):
        current = self.store.current()
        if not current:
            if self._bootstrap_result.get("status") == "stopped" and time.time() - seconds(self._bootstrap_result.get("observedAt")) > self.verifier.max_age:
                self._bootstrap_result = blank_status()
                self._bootstrap_result.update(status="verification_unavailable", errors=["Native bootstrap observation expired"])
            return self._bootstrap_result
        if self._needs_recovery:
            result = blank_status(current["generation"], current["desired"])
            result.update(status="verification_unavailable", errors=["Runtime reconciliation pending after backend restart"])
            for item in result["slices"].values():
                item["status"] = result["status"]
            return result
        result = current["result"]
        if result.get("status") in {"established", "stopped"} and (not result.get("observedAt") or time.time() - seconds(result["observedAt"]) > self.verifier.max_age):
            self.verifier.reset()
            result = blank_status(current["generation"], current["desired"])
            result.update(status="verification_unavailable", errors=["Last observation expired"])
            for item in result["slices"].values():
                item["status"] = result["status"]
        return result

    def acquire(self):
        """One controller process owns a state DB; OS releases lock on crash."""
        handle = open(str(self.store.path) + ".lock", "a+b")
        try:
            if os.name == "nt":
                import msvcrt
                handle.seek(0)
                if not handle.read(1):
                    handle.write(b"0")
                    handle.flush()
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            raise RuntimeError("Another on-prem UE controller already owns this state database") from None
        self._process_lock = handle
        try:
            self.store.assert_no_active_exceptional()
            # A durable offline retirement intent must prevent even the
            # acquire-time status rewrite. The controller's OS lock is already
            # held, but reconciliation and save remain quarantined until a
            # trusted startup gate decides whether this process may run.
            guard = getattr(self, "startup_quarantine_check", None)
            self._startup_quarantined = bool(guard()) if guard is not None else False
            if not self._startup_quarantined:
                current = self.store.current()
                if current:
                    self.store.save(self.status())
                self._needs_recovery = False
        except Exception:
            self.release()
            raise

    def release(self):
        if self._process_lock:
            self._process_lock.close()
            self._process_lock = None

    def _assert_startup_not_quarantined(self):
        guard = getattr(self, "startup_quarantine_check", None)
        if getattr(self, "_startup_quarantined", False) or (guard is not None and guard()):
            raise EvidenceUnavailable("Durable UE retirement quarantine blocks controller mutation")

    async def request(self, counts):
        async with self._lock:
            self._assert_startup_not_quarantined()
            blocker = self.mutation_blocker(counts)
            if blocker:
                # All callers, including internal round/runtime adapters, must
                # obey the same residual-generation quarantine as the HTTP
                # route.  Do not let a new durable generation hide the failed
                # one before a separately authorized operator reconciliation.
                raise EvidenceUnavailable(blocker)
            current, changed = self.store.request(counts)
            if changed:
                self.verifier.reset()
            return current["result"]

    def mutation_blocker(self, counts):
        """Return a fixed fail-closed reason for unsafe generation changes."""
        current = self.store.current()
        if current is None or current.get("desired") == counts:
            return None
        status = self.status()
        recovery = current["result"].get("exceptionalRecovery", {})
        record = self.store.exceptional_record(current["generation"]) if recovery else None
        if (current["generation"] == 263 and current["result"].get("status") == "failed"
                and current["result"].get("recoveryMode") == "exceptional-state-loss"
                and isinstance(recovery, dict) and recovery.get("state") == "verified"
                and record is not None and record["phase"] == "completed"
                and record["planSha256"] == recovery.get("planSha256")):
            return None
        if (current["generation"] == 263 and current["result"].get("status") == "failed"
                and current["result"].get("recoveryMode") == "host-state-loss"
                and current["result"].get("hostStateLoss", {}).get("state") == "verified"):
            # The durable release receipt, including a fresh post-terminal
            # native preflight, is checked again under GenerationStore's
            # transaction when request() actually inserts a generation.
            with self.store.connect() as db:
                self.store._assert_gen263_migration(db)
                self.store._assert_host_release(db, require_fresh=True)
            return None
        rows = status.get("perUe", [])
        if not any(counts.values()) and status.get("status") in {"registering", "establishing_pdu", "verifying_traffic"} and not recovery:
            # Stopping a registering or not-yet-stable fleet is an explicit stop intent,
            # not proof that its Pods or native sessions have disappeared.
            # The ordinary retirement driver still verifies their release.
            try:
                observed = datetime.fromisoformat(status["observedAt"].replace("Z", "+00:00")).timestamp()
            except (KeyError, TypeError, ValueError, AttributeError):
                observed = float("-inf")
            expected = {(row["supi"], row["slice"]) for row in current.get("allocation", [])}
            actual = {(row.get("supi"), row.get("slice")) for row in rows}
            if (status.get("generation") == current.get("generation") and not status.get("errors")
                    and 0 <= time.time() - observed < 5
                    and len(rows) == len(actual) == len(expected) == sum(current["desired"].values())
                    and actual == expected
                    and all(row.get("generation") == current["generation"] for row in rows)):
                return None
        if (status.get("generation") != current.get("generation")
                or status.get("status") not in {"established", "stopped"}
                or status.get("errors")
                or any(row.get("generation") != current.get("generation") for row in rows)):
            return "Current UE generation requires operator reconciliation before resize or retirement"
        return None

    async def reconcile(self):
        async with self._lock:
            self._assert_startup_not_quarantined()
            self.store.assert_no_active_exceptional()
            self._needs_recovery = False
            current = self.store.current()
            if current is None:
                if os.environ.get("CITYVERSE_ONPREM_EVIDENCE_MODE") == "native":
                    try:
                        evidence = await asyncio.to_thread(self.adapter.observe, 0)
                        self._bootstrap_result = self.verifier.evaluate(self._bootstrap, evidence)
                    except Exception as exc:
                        self.verifier.reset()
                        self._bootstrap_result = blank_status()
                        self._bootstrap_result.update(status="verification_unavailable", errors=[str(exc) if isinstance(exc, EvidenceUnavailable) else "Native bootstrap evidence unavailable"])
                return self.status()
            if current["result"].get("recoveryMode") == "host-state-loss":
                # Terminal proof preserves the failed 500/498 status. It does
                # not authorize ordinary timeout cleanup or UE deployment.
                self.verifier.reset()
                result = blank_status(current["generation"], current["desired"])
                result.update(status="verification_unavailable",
                              errors=["Host-state-loss terminal requires fresh backend preflight"])
                return result
            try:
                # Zero is a persistent stop intent, not an expiring launch.
                # Its old-generation Pods must continue through ordinary guarded
                # retirement; cleanup(current_generation) cannot find those Pods.
                timeout_anchor = current["created"]
                last_established = current.get("lastEstablishedAt")
                if (type(last_established) in (int, float) and math.isfinite(last_established)
                        and timeout_anchor <= last_established <= time.time()):
                    timeout_anchor = last_established
                if self.driver is not None and sum(current["desired"].values()) > 0 and time.time() - timeout_anchor > self.timeout and current["result"].get("status") not in {"established", "stopped"}:
                    try:
                        evidence = await asyncio.to_thread(getattr(self.adapter, 'observe_release', self.adapter.observe), current["generation"])
                    except Exception:
                        evidence = None
                    cleanup_error = None
                    try:
                        self.store.assert_no_active_exceptional()
                        await asyncio.to_thread(self.driver.cleanup, current["generation"], evidence)
                    except EvidenceUnavailable as exc:
                        cleanup_error = str(exc)
                    result = self.verifier.evaluate(current, evidence) if evidence else dict(current["result"])
                    result.update(status="degraded" if evidence is None or evidence.get("ues") else "failed",
                                  errors=["Reconciliation timed out; graceful UE shutdown requested; release remains independently verified"] + ([cleanup_error] if cleanup_error else []))
                    for item in result["slices"].values():
                        item["status"] = result["status"]
                    self.verifier.reset()
                    self.store.save(result)
                    return result
                self.store.assert_no_active_exceptional()
                retirement = self.driver is not None and hasattr(self.driver, 'retirement_required') and await asyncio.to_thread(self.driver.retirement_required, current)
                observer = getattr(self.adapter, 'observe_release', self.adapter.observe) if retirement else self.adapter.observe
                evidence = await asyncio.to_thread(observer, current["generation"])
                if self.driver is not None:
                    self.store.assert_no_active_exceptional()
                    await asyncio.to_thread(self.driver.reconcile, current, evidence)
                result = self.verifier.evaluate(current, evidence)
            except Exception as exc:
                self.verifier.reset()
                result = blank_status(current["generation"], current["desired"])
                result.update(status="verification_unavailable", errors=[str(exc) if isinstance(exc, EvidenceUnavailable) else "Runtime or identity evidence adapter is unavailable; no completion inferred"])
                for item in result["slices"].values():
                    item["status"] = result["status"]
            self.store.save(result)
            return result

    async def run(self, broadcast, stop=None):
        stop = stop if stop is not None else asyncio.Event()
        while not stop.is_set():
            # Cancelling a to_thread await does not stop its native operation.
            # Keep reconciliation alive until it finishes before releasing the
            # process fence, even if the surrounding server is cancelled.
            active = asyncio.create_task(self.reconcile())
            try:
                result = await asyncio.shield(active)
            except asyncio.CancelledError:
                await asyncio.shield(active)
                raise
            await broadcast({"type": "ue_status", "payload": result})
            try:
                await asyncio.wait_for(stop.wait(), timeout=self.poll_seconds)
            except asyncio.TimeoutError:
                pass
