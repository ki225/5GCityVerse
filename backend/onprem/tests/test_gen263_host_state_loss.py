"""Offline-only protocol tests; never open the lab ledger."""
import copy
import hashlib
import json
import sqlite3

import pytest

from backend.onprem.runtime.gen263_host_state_loss import (
    COMPONENTS, DEPLOYMENTS, HostStateLossCandidate, NATIVE_ZERO_FIELDS,
)
from backend.onprem.runtime.ue import EvidenceUnavailable


class OfflineFakeVerifier:
    """Only test fixture; no production trust adapter exists."""

    def verify_host(self, receipt):
        if receipt.get("source") != "independent-windows-wsl-events/v1":
            raise EvidenceUnavailable("fake host receipt invalid")

    def verify_snapshot(self, receipt):
        if receipt.get("context") != "cityverse-kubeadm-lab":
            raise EvidenceUnavailable("fake native receipt invalid")

    def verify_acknowledgement(self, receipt, *, proof_sha):
        if receipt.get("zeroProofSha256") != proof_sha:
            raise EvidenceUnavailable("fake acknowledgement invalid")


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _fixture(tmp_path):
    ledger = tmp_path / "ledger.sqlite"
    backup = tmp_path / "migration.sqlite"
    receipt = backup.with_suffix(".receipt.json")
    backup.write_bytes(b"immutable migration backup")
    receipt.write_bytes(b'{"migration":"complete"}')
    status = {"generation": 263, "requested": 500, "registered": 500,
              "pduEstablished": 498, "trafficVerified": 498,
              "status": "establishing_pdu"}
    raw = json.dumps(status, separators=(",", ":"))
    with sqlite3.connect(ledger) as db:
        db.execute("CREATE TABLE generations (id INTEGER PRIMARY KEY,status TEXT)")
        db.execute("INSERT INTO generations VALUES (263,?)", (raw,))
        db.execute("CREATE TABLE ue_exceptional_recoveries (generation_id INTEGER PRIMARY KEY)")
        db.execute("CREATE TABLE ue_gen263_migration (generation_id INTEGER PRIMARY KEY,"
                   "state TEXT,status_sha TEXT,backup_path TEXT,backup_sha TEXT,receipt_sha TEXT)")
        db.execute("INSERT INTO ue_gen263_migration VALUES (263,'complete',?,?,?,?)",
                   (_sha(raw.encode()), str(backup), _sha(backup.read_bytes()),
                    _sha(receipt.read_bytes())))
    return HostStateLossCandidate(ledger, status_sha=_sha(raw.encode()),
                                  evidence_verifier=OfflineFakeVerifier()), raw, backup, receipt


def _evidence():
    host = {"source": "independent-windows-wsl-events/v1", "reviewed": True,
            "receiptSha256": "a" * 64, "stoppedAt": 1000, "startedAt": 1010,
            "guests": {name: {"bootId": name + "-new", "priorBootId": name + "-old",
                              "bootedAt": 1012}
                       for name in ("cv5g-cp", "cv5g-upf", "cv5g-ran")}}
    pods = {name: {"ready": True, "uid": name + "-same-uid-allowed",
                   "name": DEPLOYMENTS[name] + "-rs-0",
                   "ownerReplicaSetName": DEPLOYMENTS[name] + "-rs",
                   "ownerDeploymentName": DEPLOYMENTS[name],
                   "ownerReplicaSetUid": name + "-rs", "ownerDeploymentUid": name + "-dep",
                   "podOwnerKind": "ReplicaSet", "replicaSetOwnerKind": "Deployment",
                   "ownerChainVerified": True, "guest": "cv5g-cp", "guestBootId": "cv5g-cp-new",
                   "imageDigest": "sha256:" + "b" * 64,
                   "containers": {"main": 1020}} for name in COMPONENTS}
    native = {name: {"direct": True, "complete": True, "observedAt": 1095,
                     "podUid": pods[name]["uid"], "guestBootId": "cv5g-cp-new",
                     "source": name + "-native/v1", "lineageSha256": "d" * 64,
                     "gateEpoch": name + "-gate", **{field: 0 for field in fields}}
              for name, fields in NATIVE_ZERO_FIELDS.items()}
    native["pcf"].update(quarantineGate=True, nrfRegistrationSkipped=True)
    native["callback"]["writeFence"] = True
    for name in COMPONENTS:
        if name.startswith("gnb-"):
            native[name].update(supis=[], pendingOperations="unobserved/inferred-cleared-from-new-epoch")
    first = {"context": "cityverse-kubeadm-lab", "namespace": "free5gc-onprem",
             "clusterUid": "39f0de2a-9987-4fe2-b6b7-4b6ee9cf3436",
             "uePods": 0, "foreignUePods": 0, "ingressTrafficFence": True,
             "ingressFenceSince": 1015, "ingressFenceEpoch": "fence-1",
             "activeRound": False, "activeBatch": False,
             "activeRecovery": False, "observedAt": 1100,
             "guestBootIds": {n: g["bootId"] for n, g in host["guests"].items()},
             "pods": pods, "native": native, "isolationFence": True,
             "nfRegistrationGate": True}
    second = copy.deepcopy(first)
    second["observedAt"] = 1161
    for source in second["native"].values():
        source["observedAt"] = 1156
    return host, first, second


def _reserve(candidate):
    return candidate.reserve(owner="reviewer-1",
                             prior_snapshot={"freshness": "stale_or_unknown",
                                             "lastPodEpochs": "unknown",
                                             "priorGuestBootIds": {
                                                 name: name + "-old" for name in
                                                 ("cv5g-cp", "cv5g-upf", "cv5g-ran")},
                                             "sourceFileSha256": "e" * 64,
                                             "sourceObservedAt": 900})


def test_pending_zero_and_terminal_are_distinct_atomic_states(tmp_path):
    candidate, original, backup, receipt = _fixture(tmp_path)
    backup_bytes, receipt_bytes = backup.read_bytes(), receipt.read_bytes()
    intent = _reserve(candidate)
    assert len(intent) == 64
    with sqlite3.connect(candidate.ledger) as db:
        assert db.execute("SELECT phase FROM ue_host_state_loss_reconciliations").fetchone() == ("pending",)
        assert db.execute("SELECT status FROM generations").fetchone()[0] == original
    host, first, second = _evidence()
    proof = candidate.verify_zero(owner="reviewer-1", host_attestation=host,
                                  first=first, second=second)
    with sqlite3.connect(candidate.ledger) as db:
        assert db.execute("SELECT phase FROM ue_host_state_loss_reconciliations").fetchone() == ("zero_verified",)
        assert db.execute("SELECT status FROM generations").fetchone()[0] == original
        record = json.loads(db.execute("SELECT record FROM ue_host_state_loss_reconciliations").fetchone()[0])
        assert record["firstSnapshot"] == first and record["secondSnapshot"] == second
    with pytest.raises(EvidenceUnavailable):
        candidate.terminal(owner="reviewer-1", proof_sha=proof, acknowledgement={})
    terminal_sha = candidate.terminal(owner="reviewer-1", proof_sha=proof,
                                      acknowledgement={"operator": "independent-operator-2",
                                                       "approved": True,
                                                       "zeroProofSha256": proof,
                                                       "reviewReceiptSha256": "c" * 64})
    with sqlite3.connect(candidate.ledger) as db:
        terminal = json.loads(db.execute("SELECT status FROM generations").fetchone()[0])
        assert db.execute("SELECT phase FROM ue_host_state_loss_reconciliations").fetchone() == ("terminal",)
    assert terminal["status"] == "failed" and terminal["recoveryMode"] == "host-state-loss"
    assert (terminal["requested"], terminal["pduEstablished"], terminal["trafficVerified"]) == (500, 498, 498)
    assert len(terminal_sha) == 64
    assert backup.read_bytes() == backup_bytes and receipt.read_bytes() == receipt_bytes
    with pytest.raises(EvidenceUnavailable):
        _reserve(candidate)


@pytest.mark.parametrize("change", [
    lambda h, a, b: h.update(reviewed=False),
    lambda h, a, b: h["guests"]["cv5g-cp"].update(bootId="cv5g-cp-old"),
    lambda h, a, b: a["pods"]["smf"]["containers"].update(main=1005),
    lambda h, a, b: a["pods"]["pcf"].update(ownerChainVerified=False),
    lambda h, a, b: a.update(uePods=1),
    lambda h, a, b: a.update(foreignUePods=1),
    lambda h, a, b: a.update(ingressTrafficFence=False),
    lambda h, a, b: a.update(ingressFenceSince=1025),
    lambda h, a, b: b.update(ingressFenceEpoch="fence-changed"),
    lambda h, a, b: a["native"]["gnb-v2x"].update(supis=["imsi-foreign"]),
    lambda h, a, b: a["native"]["gnb-v2x"].update(pendingOperations="native-zero"),
    lambda h, a, b: a["native"]["upf-v2x"].update(qers=1),
    lambda h, a, b: a["native"]["amf"].update(direct=False),
    lambda h, a, b: a["native"]["pcf"].update(quarantineGate=False),
    lambda h, a, b: b.update(observedAt=1150),
    lambda h, a, b: b["pods"]["smf"].update(ownerReplicaSetUid="other"),
])
def test_bad_host_or_native_evidence_stays_pending(tmp_path, change):
    candidate, original, _, _ = _fixture(tmp_path)
    _reserve(candidate)
    host, first, second = _evidence()
    change(host, first, second)
    with pytest.raises(EvidenceUnavailable):
        candidate.verify_zero(owner="reviewer-1", host_attestation=host,
                              first=first, second=second)
    with sqlite3.connect(candidate.ledger) as db:
        assert db.execute("SELECT phase FROM ue_host_state_loss_reconciliations").fetchone() == ("pending",)
        assert db.execute("SELECT status FROM generations").fetchone()[0] == original


def test_unknown_external_nrf_needs_both_fences(tmp_path):
    candidate, _, _, _ = _fixture(tmp_path)
    _reserve(candidate)
    host, first, second = _evidence()
    for snapshot in (first, second):
        snapshot["native"]["nrf"].update(priorEpochExternalState="unknown",
                                          stalePcfProfiles=None)
    first["nfRegistrationGate"] = False
    with pytest.raises(EvidenceUnavailable):
        candidate.verify_zero(owner="reviewer-1", host_attestation=host,
                              first=first, second=second)
    first["nfRegistrationGate"] = True
    assert len(candidate.verify_zero(owner="reviewer-1", host_attestation=host,
                                     first=first, second=second)) == 64


def test_backup_or_status_drift_blocks_cas(tmp_path):
    candidate, _, backup, _ = _fixture(tmp_path)
    backup.write_bytes(b"changed")
    with pytest.raises(EvidenceUnavailable):
        _reserve(candidate)


def test_provenance_drift_after_pending_blocks_zero(tmp_path):
    candidate, original, _, receipt = _fixture(tmp_path)
    _reserve(candidate)
    receipt.write_bytes(b"changed")
    host, first, second = _evidence()
    with pytest.raises(EvidenceUnavailable):
        candidate.verify_zero(owner="reviewer-1", host_attestation=host,
                              first=first, second=second)
    with sqlite3.connect(candidate.ledger) as db:
        assert db.execute("SELECT phase FROM ue_host_state_loss_reconciliations").fetchone() == ("pending",)
        assert db.execute("SELECT status FROM generations").fetchone()[0] == original


def test_missing_verifier_and_prior_boot_proof_fail_closed(tmp_path):
    candidate, _, _, _ = _fixture(tmp_path)
    _reserve(candidate)
    host, first, second = _evidence()
    candidate.evidence_verifier = None
    with pytest.raises(EvidenceUnavailable, match="verifier not configured"):
        candidate.verify_zero(owner="reviewer-1", host_attestation=host,
                              first=first, second=second)
    candidate.evidence_verifier = OfflineFakeVerifier()
    host["guests"]["cv5g-cp"].pop("priorBootId")
    with pytest.raises(EvidenceUnavailable, match="guest boot ID replayed"):
        candidate.verify_zero(owner="reviewer-1", host_attestation=host,
                              first=first, second=second)