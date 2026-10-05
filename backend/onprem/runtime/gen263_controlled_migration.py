"""One-shot operator CLI for a fresh, fenced gen263 journal migration.

There is no caller-controlled ledger or backup path. Importing this module is
read-only; the CLI requires an explicit execute flag and reviewed hashes.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time
import uuid

from backend.onprem.runtime.gen263_journal_migration import (
    _backup_and_migrate_locked, _complete_migration_locked, _controller_fence,
)
from backend.onprem.runtime.gen263_read_only import (
    CONTEXT, NAMESPACE, Gen263ReadOnlyObserver, KubectlReadOnlyTransport,
    ReadOnlyPolicyOwner, ReadOnlyRoundOwner, preflight,
)
from backend.onprem.runtime.free_ran_ue import FreeRanKubeadmDriver
from backend.onprem.runtime.ue import EvidenceUnavailable, seconds


WORKSPACE = Path(__file__).resolve().parents[3]
CLUSTER_UID = "39f0de2a-9987-4fe2-b6b7-4b6ee9cf3436"
ORIGINAL_FAILURE_SHA256 = "ff11109625189991dce5c5dbbc3af0a037debee615f07dd55833aec40b67c3ca"
LEDGER_REL = (".cache", "kubeadm-lab", "ue-state.sqlite3")
KUBECONFIG_REL = (".cache", "kubeadm-lab", "kubeconfig")
ROUND_REL = (".tmp", "onprem-rounds.sqlite3")
POLICY_INVENTORY_REL = (".tmp", "onprem-policy-journal-inventory.json")
POLICY_QUARANTINE_REL = (".tmp", "onprem-policy-quarantine.json")
FAILURE_REL = (".tmp", "full-capacity-live-20261004", "post-blocked-ledger.json")
BACKUP_DIR_REL = (".tmp", "gen263-exceptional-migration-backups")
SCHEMA_BLOCKER = "Exceptional journal schema not installed in live ledger"


def _fixed_path(workspace: Path, parts: tuple[str, ...], *, directory=False) -> Path:
    """Reject symlinks/junction aliases in every component of a fixed path."""
    root = Path(workspace).absolute()
    target = root.joinpath(*parts)
    for part in (root, *(root.joinpath(*parts[:i]) for i in range(1, len(parts) + 1))):
        try:
            alias = part.is_symlink() or part.resolve(strict=True) != part
        except (OSError, RuntimeError):
            raise EvidenceUnavailable("Fixed migration path unavailable") from None
        if alias:
            raise EvidenceUnavailable("Fixed migration path has symlink or alias")
    if not (target.is_dir() if directory else target.is_file()):
        raise EvidenceUnavailable("Fixed migration source path unavailable")
    return target


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _without_time(value):
    if isinstance(value, dict):
        return {key: _without_time(item) for key, item in value.items()
                if key not in {"observedAt", "nativeObservedAt", "requestStartedAt",
                               "requestCompletedAt", "requestElapsedSeconds"}}
    if isinstance(value, list):
        return [_without_time(item) for item in value]
    return value


def _fresh_receipt(receipt: dict, now: float) -> None:
    if (receipt.get("blocker") != SCHEMA_BLOCKER
            or receipt.get("planAvailable") is not False
            or receipt.get("rolloutAuthorized") is not False
            or receipt.get("journalSchemaAvailable") is not False
            or receipt.get("candidatePlan", {}).get("firstStep") != "pcf_rollout"
            or receipt.get("candidatePlan", {}).get("futureGated") !=
               ["amf_rollout", "v2x_gnb_rollout"]
            or receipt.get("candidatePlan", {}).get("rolloutAuthorized") is not False
            or receipt.get("observation", {}).get("available") is not True):
        raise EvidenceUnavailable("Fresh exact gen263 preflight has another blocker")
    sources = receipt["observation"].get("sources", {})
    if not isinstance(sources, dict) or not sources:
        raise EvidenceUnavailable("Gen263 source inventory unavailable")
    stamps = [receipt.get("observedAt"), receipt["observation"].get("observedAt")]
    def epoch(stamp):
        if type(stamp) in (int, float):
            return float(stamp)
        return seconds(stamp)
    for name, source in sources.items():
        if not isinstance(source, dict) or source.get("available") is not True:
            raise EvidenceUnavailable("Gen263 source unavailable")
        stamps.append(source.get("observedAt"))
        if name == "smf":
            # The native RFC3339Nano timestamp is validated by NativeOamAdapter
            # against its 15s age / 10s skew contract. It is not on this host's
            # clock and must not be compared using the host's 1s future bound.
            if not isinstance(source.get("nativeObservedAt"), str):
                raise EvidenceUnavailable("gen263_smf_native_timestamp_missing")
            stamps.extend((source.get("requestStartedAt"),
                           source.get("requestCompletedAt")))
            elapsed = source.get("requestElapsedSeconds")
            try:
                start, end = (epoch(source[key]) for key in
                              ("requestStartedAt", "requestCompletedAt"))
            except (KeyError, TypeError, ValueError):
                raise EvidenceUnavailable("gen263_smf_collection_bracket_missing") from None
            if (type(elapsed) not in (int, float) or not 0 <= elapsed <= 15
                    or end < start or abs((end - start) - elapsed) > 1):
                raise EvidenceUnavailable("gen263_smf_collection_bracket_invalid")
    try:
        if any(not -1 <= now - epoch(stamp) <= 15 for stamp in stamps):
            raise EvidenceUnavailable("gen263_preflight_source_stale_or_future")
    except (TypeError, ValueError):
        raise EvidenceUnavailable("gen263_preflight_timestamp_missing") from None


def _production_observer(workspace: Path, clock):
    kubeconfig = _fixed_path(workspace, KUBECONFIG_REL)
    def runner(command, **kwargs):
        env = os.environ.copy()
        env["KUBECONFIG"] = str(kubeconfig)
        return subprocess.run(command, env=env, **kwargs)
    return Gen263ReadOnlyObserver(cluster_uid=CLUSTER_UID,
        transport=KubectlReadOnlyTransport(runner),
        round_owner=ReadOnlyRoundOwner(_fixed_path(workspace, ROUND_REL)),
        policy_owner=ReadOnlyPolicyOwner(
            _fixed_path(workspace, POLICY_INVENTORY_REL),
            _fixed_path(workspace, POLICY_QUARANTINE_REL)),
        gnb_driver=FreeRanKubeadmDriver(CONTEXT, NAMESPACE, runner=runner), clock=clock)


def _run_controlled_migration(*, workspace: Path, expected_db_sha256: str,
                              expected_status_sha256: str, observer=None,
                              clock=time.time, between_preflights=None):
    """Test seam; the CLI below pins workspace and constructs its own observer."""
    if any(not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value)
           for value in (expected_db_sha256, expected_status_sha256)):
        raise EvidenceUnavailable("Reviewed ledger and status SHA256 required")
    ledger = _fixed_path(workspace, LEDGER_REL)
    backup_dir = _fixed_path(workspace, BACKUP_DIR_REL, directory=True)
    failure = _fixed_path(workspace, FAILURE_REL)
    _fixed_path(workspace, KUBECONFIG_REL)
    _fixed_path(workspace, ROUND_REL)
    _fixed_path(workspace, POLICY_INVENTORY_REL)
    _fixed_path(workspace, POLICY_QUARANTINE_REL)
    observer = observer or _production_observer(Path(workspace), clock)
    backup_name = datetime.fromtimestamp(clock(), timezone.utc).strftime(
        "gen263-before-%Y%m%dT%H%M%SZ.sqlite3")
    backup = backup_dir / backup_name
    receipt = backup.with_suffix(".receipt.json")
    if backup.exists() or backup.is_symlink() or receipt.exists() or receipt.is_symlink():
        raise EvidenceUnavailable("Exact backup target already exists")
    with _controller_fence(ledger):
        if _sha256_file(ledger) != expected_db_sha256:
            raise EvidenceUnavailable("Reviewed ledger file SHA256 changed")
        kwargs = dict(ledger=ledger, cluster_uid=CLUSTER_UID, original_failure=failure,
                      original_sha256=ORIGINAL_FAILURE_SHA256, observer=observer, clock=clock)
        first = preflight(**kwargs)
        _fresh_receipt(first, clock())
        if between_preflights is not None:
            between_preflights()
        second = preflight(**kwargs)
        _fresh_receipt(second, clock())
        if _without_time(first["observation"]["sources"]) != _without_time(
                second["observation"]["sources"]):
            raise EvidenceUnavailable("Gen263 native source changed inside migration fence")
        if (_sha256_file(ledger) != expected_db_sha256
                or _sha256_file(failure) != ORIGINAL_FAILURE_SHA256):
            raise EvidenceUnavailable("Reviewed ledger or original failure changed")
        import sqlite3
        with sqlite3.connect(ledger.as_uri() + "?mode=ro", uri=True) as db:
            db.execute("PRAGMA query_only=ON")
            row = db.execute("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
        try:
            status = json.loads(row[1]) if row is not None else None
        except (ValueError, TypeError):
            status = None
        if (row is None or row[0] != 263
                or hashlib.sha256(row[1].encode()).hexdigest() != expected_status_sha256
                or not isinstance(status, dict)
                or status.get("generation") != 263
                or status.get("status") != "establishing_pdu"
                or any(status.get(key) != count for key, count in
                       (("requested", 500), ("registered", 500),
                        ("pduEstablished", 498), ("trafficVerified", 498)))):
            raise EvidenceUnavailable("Reviewed gen263 status SHA256 changed")
        _fresh_receipt(second, clock())
        if backup.exists() or backup.is_symlink() or receipt.exists() or receipt.is_symlink():
            raise EvidenceUnavailable("Exact backup target already exists")
        owner = "gen263-" + uuid.uuid4().hex
        migrated = _backup_and_migrate_locked(ledger, backup,
            status_sha256=expected_status_sha256, owner=owner)
        with sqlite3.connect(ledger.as_uri() + "?mode=ro", uri=True) as db:
            db.execute("PRAGMA query_only=ON")
            post = db.execute("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
        if (post is None or post[0] != 263
                or hashlib.sha256(post[1].encode()).hexdigest() != expected_status_sha256):
            raise EvidenceUnavailable("Post-migration gen263 status changed; reconciliation required")
        result = {"schemaVersion": "cityverse.gen263-controlled-migration/v1",
            "generation": 263, "preflightObservedAt": second["observedAt"],
            "preflightSourceSha256": hashlib.sha256(json.dumps(
                _without_time(second["observation"]["sources"]), sort_keys=True,
                separators=(",", ":"), allow_nan=False).encode()).hexdigest(),
            "preDbSha256": expected_db_sha256,
            "schemaCommittedDbSha256": _sha256_file(ledger),
            "statusSha256": expected_status_sha256,
            "migrationOwner": owner,
            "backup": str(backup), "backupSha256": migrated["backupSha256"],
            "journalSchemaInstalled": migrated["journalSchemaInstalled"],
            "migrationStateAtReceipt": "pending"}
        with receipt.open("x", encoding="utf-8") as stream:
            json.dump(result, stream, sort_keys=True, indent=2, allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        receipt_sha = _sha256_file(receipt)
        _complete_migration_locked(ledger, backup, receipt, owner=owner,
            status_sha256=expected_status_sha256,
            backup_sha256=migrated["backupSha256"], receipt_sha256=receipt_sha)
        return {**result, "receipt": str(receipt), "receiptSha256": receipt_sha,
                "postDbSha256": _sha256_file(ledger), "migrationState": "complete"}


def inspect_migration_for_reconciliation(*, workspace: Path) -> dict:
    """Read-only pending/complete evidence for a separately reviewed recovery."""
    import sqlite3
    ledger = _fixed_path(workspace, LEDGER_REL)
    backup_dir = _fixed_path(workspace, BACKUP_DIR_REL, directory=True)
    with sqlite3.connect(ledger.as_uri() + "?mode=ro", uri=True) as db:
        db.execute("PRAGMA query_only=ON")
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                      "AND name='ue_gen263_migration'").fetchone() is None:
            raise EvidenceUnavailable("Gen263 migration intent absent; do not infer completion")
        row = db.execute("SELECT state,owner,status_sha,backup_path,backup_sha,receipt_sha "
                         "FROM ue_gen263_migration WHERE generation_id=263").fetchone()
        current = db.execute("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
    if row is None or current is None:
        raise EvidenceUnavailable("Gen263 migration intent incomplete")
    state, owner, status_sha, backup_raw, backup_sha, receipt_sha = row
    backup = Path(backup_raw)
    if (not backup.is_absolute() or backup.parent != backup_dir
            or not re.fullmatch(r"gen263-before-[0-9]{8}T[0-9]{6}Z\.sqlite3", backup.name)):
        raise EvidenceUnavailable("Gen263 migration backup path changed")
    backup = _fixed_path(workspace, (*BACKUP_DIR_REL, backup.name))
    receipt = backup.with_suffix(".receipt.json")
    if receipt.exists() or receipt.is_symlink():
        receipt = _fixed_path(workspace, (*BACKUP_DIR_REL, receipt.name))
        actual_receipt_sha = _sha256_file(receipt)
    else:
        actual_receipt_sha = None
    status_matches = current[0] == 263 and hashlib.sha256(current[1].encode()).hexdigest() == status_sha
    backup_matches = _sha256_file(backup) == backup_sha
    receipt_matches = receipt_sha is not None and actual_receipt_sha == receipt_sha
    return {"schemaVersion": "cityverse.gen263-migration-inspection/v1",
            "generation": 263, "state": state, "owner": owner,
            "statusSha256Matches": status_matches,
            "backupSha256Matches": backup_matches,
            "receiptSha256": actual_receipt_sha,
            "receiptSha256Matches": receipt_matches,
            "ledgerSha256": _sha256_file(ledger),
            "reconciliationRequired": state != "complete" or not (
                status_matches and backup_matches and receipt_matches)}


def main(argv=None):
    parser = argparse.ArgumentParser(description="Exact gen263 journal migration gate")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--execute-reviewed-migration", action="store_true")
    action.add_argument("--inspect-pending-migration", action="store_true")
    parser.add_argument("--expected-db-sha256")
    parser.add_argument("--expected-status-sha256")
    args = parser.parse_args(argv)
    if args.inspect_pending_migration:
        if args.expected_db_sha256 or args.expected_status_sha256:
            parser.error("Inspection accepts no migration SHA arguments")
        print(json.dumps(inspect_migration_for_reconciliation(workspace=WORKSPACE), sort_keys=True))
        return
    if not args.expected_db_sha256 or not args.expected_status_sha256:
        parser.error("Reviewed ledger and status SHA256 required")
    result = _run_controlled_migration(workspace=WORKSPACE,
        expected_db_sha256=args.expected_db_sha256,
        expected_status_sha256=args.expected_status_sha256)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
