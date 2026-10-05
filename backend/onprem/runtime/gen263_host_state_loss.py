"""Offline candidate for a one-shot gen263 host-state-loss reconciliation.

There is deliberately no CLI, observer transport, or GenerationStore integration.
The caller must supply independently reviewed host and native receipts. Until the
GenerationStore guard is wired, this module must not be invoked on the live DB.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sqlite3
from typing import Protocol

from backend.onprem.runtime.gen263_journal_migration import _controller_fence
from backend.onprem.runtime.ue import EvidenceUnavailable


GENERATION = 263
CLUSTER_UID = "39f0de2a-9987-4fe2-b6b7-4b6ee9cf3436"
STATUS_SHA = "56334eaa35a5cbdf45994db38e538ac5c3cca392c246e52327a7f8e8d465e05e"
COMPONENTS = frozenset({"amf", "smf", "pcf", "callback", "nrf", *(
    f"{kind}-{slice_name}" for kind in ("gnb", "upf")
    for slice_name in ("embb", "urllc", "mmtc", "v2x"))})
DEPLOYMENTS = {"amf": "cityverse-free5gc-amf-amf", "smf": "smf",
               "pcf": "cityverse-free5gc-pcf-pcf",
               "callback": "cityverse-af-callback",
               "nrf": "cityverse-free5gc-nrf-nrf",
               **{f"{kind}-{name}": f"{kind}-{name}"
                  for kind in ("gnb", "upf")
                  for name in ("embb", "urllc", "mmtc", "v2x")}}
NATIVE_ZERO_FIELDS = {
    "amf": ("registeredUes", "pduSessions"),
    "smf": ("sessions",),
    "pcf": ("appSessions", "smPolicies", "uePolicies", "amfStatusSubscriptions", "mutations"),
    "callback": ("inFlight", "pending", "actions"),
    "nrf": ("stalePcfProfiles",),
    # gNB info reports exact SUPIs/UE count, not pending-operation counters.
    # Pending state can only be inferred cleared by a proved new process epoch
    # under a continuous ingress fence; never synthesize a native zero count.
    **{f"gnb-{name}": ("ues",)
       for name in ("embb", "urllc", "mmtc", "v2x")},
    **{f"upf-{name}": ("sessions", "pdrs", "qers", "residuals")
       for name in ("embb", "urllc", "mmtc", "v2x")},
}


def _fail(reason: str):
    raise EvidenceUnavailable("Host-state-loss reconciliation: " + reason)


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _file_sha(path: Path) -> str:
    if not path.is_absolute() or path.is_symlink() or not path.is_file():
        _fail("evidence path unavailable")
    return _sha(path.read_bytes())


def _canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _anchor_path(ledger: Path) -> Path:
    return ledger.with_name(ledger.name + ".host-loss-intent.json")


def _assert_anchor(ledger: Path, record: dict, owner: str) -> None:
    path = _anchor_path(ledger)
    if path.is_symlink() or not path.is_file():
        _fail("external intent anchor missing")
    raw = path.read_bytes()
    if _sha(raw) != record.get("intentAnchorSha256"):
        _fail("external intent anchor SHA drift")
    try:
        anchor = json.loads(raw)
        base = {k: v for k, v in record.items() if k not in (
            "intentAnchorSha256", "hostAttestation", "firstSnapshot", "secondSnapshot",
            "zeroProofSha256", "terminalReceipt", "release")}
    except (TypeError, ValueError):
        _fail("external intent anchor malformed")
    if (anchor.get("schemaVersion") != "cityverse.host-state-loss-intent-anchor/v1"
            or anchor.get("generation") != 263 or anchor.get("ledgerName") != ledger.name
            or anchor.get("owner") != owner
            or anchor.get("baseline") != record.get("baseline")
            or anchor.get("priorSnapshotSha256") != _sha(
                _canonical(record.get("priorSnapshot")).encode())
            or anchor.get("baseRecordSha256") != _sha(_canonical(base).encode())):
        _fail("external intent anchor content drift")


class HostLossEvidenceVerifier(Protocol):
    """Trust boundary for independent, immutable Windows/native/operator receipts.

    No production implementation is installed. Bare reviewed/approved flags and
    caller-supplied hashes are never sufficient without these verified reads.
    """

    def verify_host(self, receipt: dict) -> None: ...
    def verify_snapshot(self, receipt: dict) -> None: ...
    def verify_acknowledgement(self, receipt: dict, *, proof_sha: str) -> None: ...


def _read_baseline(db: sqlite3.Connection, status_sha: str) -> dict:
    row = db.execute("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
    if row is None or row[0] != GENERATION or _sha(row[1].encode()) != status_sha:
        _fail("gen263 status CAS drift")
    try:
        status = json.loads(row[1])
    except (TypeError, ValueError):
        _fail("gen263 status invalid")
    if (status.get("generation") != GENERATION or status.get("requested") != 500
            or status.get("registered") != 500
            or status.get("pduEstablished") != 498 or status.get("trafficVerified") != 498
            or status.get("recoveryMode") is not None):
        _fail("gen263 500/498 failure changed")
    if db.execute("SELECT 1 FROM ue_exceptional_recoveries WHERE generation_id=263").fetchone():
        _fail("existing exceptional recovery")
    migration = db.execute("SELECT state,status_sha,backup_path,backup_sha,receipt_sha "
                           "FROM ue_gen263_migration WHERE generation_id=263").fetchone()
    if migration is None or migration[0:2] != ("complete", status_sha):
        _fail("migration incomplete or drifted")
    backup = Path(migration[2])
    receipt = backup.with_suffix(".receipt.json")
    if _file_sha(backup) != migration[3] or _file_sha(receipt) != migration[4]:
        _fail("migration provenance drifted")
    return {"statusSha256": status_sha, "migrationBackupPath": str(backup),
            "migrationBackupSha256": migration[3], "migrationReceiptSha256": migration[4]}


def _validate_host(attestation: dict) -> tuple[float, tuple]:
    """Validate a reviewed Windows stop/start receipt; never infer a restart."""
    if (attestation.get("source") != "independent-windows-wsl-events/v1"
            or attestation.get("reviewed") is not True
            or not isinstance(attestation.get("receiptSha256"), str)
            or len(attestation["receiptSha256"]) != 64):
        _fail("independent Windows attestation missing")
    stopped, started = attestation.get("stoppedAt"), attestation.get("startedAt")
    if (type(stopped) not in (int, float) or type(started) not in (int, float)
            or stopped <= 0 or started <= stopped):
        _fail("Windows stop/start boundary invalid")
    guests = attestation.get("guests")
    if not isinstance(guests, dict) or set(guests) != {"cv5g-cp", "cv5g-upf", "cv5g-ran"}:
        _fail("three guest boot attestations missing")
    boots = []
    for name in sorted(guests):
        guest = guests[name]
        if (not isinstance(guest.get("bootId"), str) or not guest["bootId"]
                or type(guest.get("bootedAt")) not in (int, float)
                or guest["bootedAt"] < stopped or guest["bootedAt"] > started + 120):
            _fail("guest boot epoch unavailable")
        if (not isinstance(guest.get("priorBootId"), str)
                or not guest["priorBootId"]
                or guest["priorBootId"] == guest["bootId"]):
            _fail("guest boot ID replayed")
        boots.append((name, guest["bootId"]))
    if len({boot for _, boot in boots}) != 3:
        _fail("guest boot IDs reused")
    return started, tuple(boots)


def _validate_snapshot(snapshot: dict, *, boundary: float, boots: tuple) -> tuple:
    if (snapshot.get("context") != "cityverse-kubeadm-lab"
            or snapshot.get("namespace") != "free5gc-onprem"
            or snapshot.get("clusterUid") != CLUSTER_UID
            or snapshot.get("uePods") != 0
            or snapshot.get("foreignUePods") != 0
            or snapshot.get("ingressTrafficFence") is not True):
        _fail("cluster identity or UE pod zero drift")
    if (snapshot.get("activeRound") is not False or snapshot.get("activeBatch") is not False
            or snapshot.get("activeRecovery") is not False):
        _fail("active control-plane work")
    at = snapshot.get("observedAt")
    if type(at) not in (int, float) or at <= boundary or at > boundary + 3600:
        _fail("snapshot observation time invalid")
    fence_since = snapshot.get("ingressFenceSince")
    fence_epoch = snapshot.get("ingressFenceEpoch")
    if (type(fence_since) not in (int, float) or not boundary <= fence_since < at
            or not isinstance(fence_epoch, str) or not fence_epoch):
        _fail("ingress fence duration or epoch unavailable")
    if tuple(sorted(snapshot.get("guestBootIds", {}).items())) != boots:
        _fail("guest epoch drift")
    pods = snapshot.get("pods")
    native = snapshot.get("native")
    if not isinstance(pods, dict) or set(pods) != COMPONENTS:
        _fail("complete exact Pod inventory unavailable")
    if not isinstance(native, dict) or set(native) != COMPONENTS:
        _fail("complete native inventory unavailable")
    pod_epochs = []
    for name in sorted(COMPONENTS):
        pod = pods[name]
        deployment = DEPLOYMENTS[name]
        if (pod.get("ready") is not True or not pod.get("uid")
                or not pod.get("ownerReplicaSetUid") or not pod.get("ownerDeploymentUid")
                or pod.get("ownerDeploymentName") != deployment
                or not str(pod.get("ownerReplicaSetName", "")).startswith(deployment + "-")
                or not str(pod.get("name", "")).startswith(pod["ownerReplicaSetName"] + "-")
                or pod.get("podOwnerKind") != "ReplicaSet"
                or pod.get("replicaSetOwnerKind") != "Deployment"
                or pod.get("ownerChainVerified") is not True
                or pod.get("guest") not in dict(boots)
                or pod.get("guestBootId") != dict(boots)[pod["guest"]]
                or not pod.get("imageDigest", "").startswith("sha256:")
                or not isinstance(pod.get("containers"), dict) or not pod["containers"]):
            _fail("Pod identity or owner chain unavailable")
        for container, started_at in pod["containers"].items():
            if (not container or type(started_at) not in (int, float)
                    or started_at <= boundary or started_at > at):
                _fail("container process epoch not post-restart")
            if name.startswith("gnb-") and fence_since > started_at:
                _fail("ingress fence did not precede gNB process")
        pod_epochs.append((name, pod["uid"], pod["name"], pod["guest"],
                           pod["ownerReplicaSetName"], pod["ownerDeploymentName"],
                           pod["ownerReplicaSetUid"],
                           pod["ownerDeploymentUid"], pod["imageDigest"],
                           tuple(sorted(pod["containers"].items()))))
        source = native[name]
        if (source.get("direct") is not True or source.get("complete") is not True
                or not isinstance(source.get("source"), str) or not source["source"]
                or not isinstance(source.get("lineageSha256"), str)
                or len(source["lineageSha256"]) != 64
                or source.get("podUid") != pod["uid"]
                or source.get("guestBootId") != pod["guestBootId"]
                or type(source.get("observedAt")) not in (int, float)
                or not 0 <= at - source["observedAt"] <= 15):
            _fail("native source stale, cached, or incomplete")
        if name == "nrf" and source.get("priorEpochExternalState") == "unknown":
            if (source.get("stalePcfProfiles") is not None
                    or snapshot.get("isolationFence") is not True
                    or snapshot.get("nfRegistrationGate") is not True):
                _fail("unknown NRF without isolation and registration gates")
        elif any(source.get(field) != 0 for field in NATIVE_ZERO_FIELDS[name]):
            _fail("native nonzero or unknown state")
        if name.startswith("gnb-") and (source.get("supis") != []
                                         or source.get("pendingOperations") !=
                                         "unobserved/inferred-cleared-from-new-epoch"):
            _fail("gNB SUPI zero or pending inference unavailable")
        if name == "pcf" and (source.get("quarantineGate") is not True
                              or source.get("nrfRegistrationSkipped") is not True):
            _fail("PCF mutation/NRF gate unavailable")
        if name == "callback" and source.get("writeFence") is not True:
            _fail("callback write fence unavailable")
    if any(not native[name].get("gateEpoch") for name in ("pcf", "callback", "nrf")):
        _fail("mutation or registration gate epoch unavailable")
    return (at, tuple(pod_epochs), fence_epoch, fence_since,
            tuple((name, native[name].get("gateEpoch")) for name in ("pcf", "callback", "nrf")))


class HostStateLossCandidate:
    """Testable offline ledger protocol; intentionally not wired to production."""

    def __init__(self, ledger: Path, *, status_sha: str = STATUS_SHA,
                 evidence_verifier: HostLossEvidenceVerifier | None = None):
        self.ledger = Path(ledger)
        self.status_sha = status_sha
        self.evidence_verifier = evidence_verifier

    def _trusted(self) -> HostLossEvidenceVerifier:
        if self.evidence_verifier is None:
            _fail("independent evidence verifier not configured")
        return self.evidence_verifier

    def reserve(self, *, owner: str, prior_snapshot: dict) -> str:
        if not owner or not owner.isascii() or len(owner) > 128:
            _fail("operator owner missing")
        if prior_snapshot.get("freshness") != "stale_or_unknown":
            _fail("pre-host snapshot freshness must be explicit")
        with _controller_fence(self.ledger), sqlite3.connect(self.ledger, timeout=5) as db:
            db.execute("BEGIN IMMEDIATE")
            baseline = _read_baseline(db, self.status_sha)
            anchor_path = _anchor_path(self.ledger)
            if anchor_path.exists() or anchor_path.is_symlink():
                _fail("external intent anchor already exists")
            unrecorded = self.ledger.with_name(
                self.ledger.name + ".unrecorded-reboot-quarantine.json")
            if (unrecorded.exists() or unrecorded.is_symlink()
                    or db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                  "AND name='ue_unrecorded_host_reboots'").fetchone()):
                _fail("unrecorded reboot quarantine cannot become host-loss proof")
            db.execute("CREATE TABLE IF NOT EXISTS ue_host_state_loss_reconciliations "
                       "(generation_id INTEGER PRIMARY KEY, phase TEXT NOT NULL, owner TEXT NOT NULL, "
                       "baseline_sha TEXT NOT NULL, record TEXT NOT NULL)")
            if db.execute("SELECT 1 FROM ue_host_state_loss_reconciliations WHERE generation_id=263").fetchone():
                _fail("one-shot intent already exists")
            record = {"schemaVersion": "cityverse.host-state-loss/v1", "baseline": baseline,
                      "priorSnapshot": prior_snapshot, "hostAttestation": None,
                      "zeroProofSha256": None, "terminalReceipt": None}
            base = {k: v for k, v in record.items() if k not in (
                "hostAttestation", "zeroProofSha256", "terminalReceipt")}
            anchor = {"schemaVersion": "cityverse.host-state-loss-intent-anchor/v1",
                      "generation": GENERATION, "ledgerName": self.ledger.name,
                      "owner": owner, "baseline": baseline,
                      "priorSnapshotSha256": _sha(_canonical(prior_snapshot).encode()),
                      "baseRecordSha256": _sha(_canonical(base).encode())}
            anchor_raw = _canonical(anchor).encode()
            # Durable external intent precedes the SQLite commit. If anything
            # fails afterward, preserve this anchor and require reconciliation.
            try:
                fd = os.open(anchor_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                _fail("external intent anchor already exists")
            with os.fdopen(fd, "wb") as stream:
                stream.write(anchor_raw)
                stream.flush()
                os.fsync(stream.fileno())
            if os.name != "nt":
                directory_fd = os.open(anchor_path.parent, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            record["intentAnchorSha256"] = _sha(anchor_raw)
            db.execute("INSERT INTO ue_host_state_loss_reconciliations VALUES (263,'pending',?,?,?)",
                       (owner, self.status_sha, _canonical(record)))
            return _sha(_canonical(record).encode())

    def verify_zero(self, *, owner: str, host_attestation: dict,
                    first: dict, second: dict) -> str:
        verifier = self._trusted()
        verifier.verify_host(host_attestation)
        verifier.verify_snapshot(first)
        verifier.verify_snapshot(second)
        boundary, boots = _validate_host(host_attestation)
        a = _validate_snapshot(first, boundary=boundary, boots=boots)
        b = _validate_snapshot(second, boundary=boundary, boots=boots)
        if b[0] - a[0] < 60 or a[1:] != b[1:]:
            _fail("two native zero snapshots insufficient or drifted")
        proof_sha = _sha(_canonical([host_attestation, first, second]).encode())
        with _controller_fence(self.ledger), sqlite3.connect(self.ledger, timeout=5) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT phase,owner,baseline_sha,record "
                             "FROM ue_host_state_loss_reconciliations WHERE generation_id=263").fetchone()
            if row is None or row[:3] != ("pending", owner, self.status_sha):
                _fail("pending intent CAS mismatch")
            baseline = _read_baseline(db, self.status_sha)
            record = json.loads(row[3])
            _assert_anchor(self.ledger, record, owner)
            if record["baseline"] != baseline:
                _fail("baseline provenance changed")
            prior = record.get("priorSnapshot", {}).get("priorGuestBootIds")
            if (not isinstance(prior, dict) or set(prior) != set(host_attestation["guests"])
                    or any(prior[name] != guest["priorBootId"]
                           for name, guest in host_attestation["guests"].items())):
                _fail("pinned prior guest boot baseline unavailable or drifted")
            record.update(hostAttestation=host_attestation, firstSnapshot=first,
                          secondSnapshot=second, zeroProofSha256=proof_sha)
            changed = db.execute("UPDATE ue_host_state_loss_reconciliations SET phase='zero_verified',record=? "
                                 "WHERE generation_id=263 AND phase='pending' AND owner=? AND baseline_sha=?",
                                 (_canonical(record), owner, self.status_sha)).rowcount
            if changed != 1:
                _fail("zero verification CAS lost")
        return proof_sha

    def terminal(self, *, owner: str, proof_sha: str, acknowledgement: dict) -> str:
        """Separate operator acknowledgement and atomic status + terminal CAS."""
        self._trusted().verify_acknowledgement(acknowledgement, proof_sha=proof_sha)
        if (not acknowledgement.get("operator") or acknowledgement.get("operator") == owner
                or acknowledgement.get("approved") is not True
                or acknowledgement.get("zeroProofSha256") != proof_sha
                or not isinstance(acknowledgement.get("reviewReceiptSha256"), str)
                or len(acknowledgement["reviewReceiptSha256"]) != 64):
            _fail("independent operator acknowledgement missing")
        with _controller_fence(self.ledger), sqlite3.connect(self.ledger, timeout=5) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT phase,owner,baseline_sha,record "
                             "FROM ue_host_state_loss_reconciliations WHERE generation_id=263").fetchone()
            if row is None or row[:3] != ("zero_verified", owner, self.status_sha):
                _fail("zero-verified intent CAS mismatch")
            baseline = _read_baseline(db, self.status_sha)
            record = json.loads(row[3])
            _assert_anchor(self.ledger, record, owner)
            persisted_proof = _sha(_canonical([record.get("hostAttestation"),
                                               record.get("firstSnapshot"),
                                               record.get("secondSnapshot")]).encode())
            if (record["baseline"] != baseline or record["zeroProofSha256"] != proof_sha
                    or persisted_proof != proof_sha):
                _fail("proof or baseline provenance changed")
            raw = db.execute("SELECT status FROM generations WHERE id=263").fetchone()[0]
            status = json.loads(raw)
            status.update(status="failed", recoveryMode="host-state-loss",
                          hostStateLoss={"state": "verified", "zeroProofSha256": proof_sha})
            after = _canonical(status)
            record["terminalReceipt"] = {"acknowledgement": acknowledgement,
                                          "originalStatusSha256": self.status_sha,
                                          "terminalStatusSha256": _sha(after.encode())}
            if db.execute("UPDATE generations SET status=? WHERE id=263 AND status=?",
                          (after, raw)).rowcount != 1:
                _fail("terminal status CAS lost")
            if db.execute("UPDATE ue_host_state_loss_reconciliations SET phase='terminal',record=? "
                          "WHERE generation_id=263 AND phase='zero_verified' AND owner=?",
                          (_canonical(record), owner)).rowcount != 1:
                _fail("terminal journal CAS lost")
        return _sha(after.encode())
