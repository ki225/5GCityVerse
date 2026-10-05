"""One-shot OFFLINE candidate for an already occurred, unrecorded host reboot.

This quarantine is not a host-state-loss proof and has no release operation.
Importing the module is read-only. Do not invoke reserve on the lab ledger
until an independent operator reviews the adoption evidence and exact path.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sqlite3

from backend.onprem.runtime.gen263_host_state_loss import (
    STATUS_SHA, _read_baseline, _canonical,
)
from backend.onprem.runtime.gen263_journal_migration import _controller_fence
from backend.onprem.runtime.gen263_unrecorded_observer import load_receipt
from backend.onprem.runtime.ue import EvidenceUnavailable


def marker_path(ledger: Path) -> Path:
    return ledger.with_name(ledger.name + ".unrecorded-reboot-quarantine.json")


class UnrecordedHostRebootQuarantine:
    def __init__(self, ledger: Path, *, status_sha: str = STATUS_SHA):
        self.ledger = Path(ledger)
        self.status_sha = status_sha

    def reserve(self, *, owner: str, observation_path: Path,
                observation_sha256: str) -> str:
        """Durably quarantine first; a SQLite failure leaves the marker blocking."""
        if not owner or not owner.isascii() or len(owner) > 128:
            raise EvidenceUnavailable("Unrecorded reboot quarantine owner unavailable")
        with _controller_fence(self.ledger), sqlite3.connect(self.ledger, timeout=5) as db:
            db.execute("BEGIN IMMEDIATE")
            observation = load_receipt(self.ledger, observation_path, observation_sha256)
            baseline = _read_baseline(db, self.status_sha)
            marker = marker_path(self.ledger)
            host_anchor = self.ledger.with_name(self.ledger.name + ".host-loss-intent.json")
            if (marker.exists() or marker.is_symlink() or host_anchor.exists()
                    or host_anchor.is_symlink()
                    or db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                  "AND name='ue_host_state_loss_reconciliations'").fetchone()
                    or db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                  "AND name='ue_unrecorded_host_reboots'").fetchone()):
                raise EvidenceUnavailable("Existing reboot or host-loss intent requires reconciliation")
            observation_sha = observation_sha256
            marker_value = {"schemaVersion": "cityverse.unrecorded-host-reboot-quarantine/v1",
                            "generation": 263, "ledgerName": self.ledger.name,
                            "owner": owner, "statusSha256": self.status_sha,
                            "migrationBackupSha256": baseline["migrationBackupSha256"],
                            "migrationReceiptSha256": baseline["migrationReceiptSha256"],
                            "postRebootObservationPath": str(observation_path),
                            "postRebootObservationSha256": observation_sha,
                            "postRebootObservation": observation,
                            "evidenceState": "unknown", "recoveryAuthorized": False,
                            "hostStateLossProof": False}
            raw = _canonical(marker_value).encode()
            try:
                fd = os.open(marker, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                raise EvidenceUnavailable("Unrecorded reboot marker already exists") from None
            with os.fdopen(fd, "wb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            if os.name != "nt":
                directory_fd = os.open(marker.parent, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            anchor_sha = hashlib.sha256(raw).hexdigest()
            record = {"schemaVersion": "cityverse.unrecorded-host-reboot-intent/v1",
                      "baseline": baseline, "owner": owner,
                      "postRebootObservation": observation,
                      "postRebootObservationPath": str(observation_path),
                      "postRebootObservationSha256": observation_sha,
                      "markerSha256": anchor_sha, "hostStateLossProof": False,
                      "recoveryAuthorized": False}
            db.execute("CREATE TABLE ue_unrecorded_host_reboots "
                       "(generation_id INTEGER PRIMARY KEY,state TEXT NOT NULL,"
                       "status_sha TEXT NOT NULL,marker_sha TEXT NOT NULL,record TEXT NOT NULL)")
            db.execute("INSERT INTO ue_unrecorded_host_reboots VALUES "
                       "(263,'quarantined',?,?,?)",
                       (self.status_sha, anchor_sha, _canonical(record)))
            return anchor_sha
