"""Offline fault injection only; no Kubernetes or rollout calls."""
import asyncio
from copy import deepcopy
import hashlib
import json
import sqlite3

import pytest

from backend.onprem.runtime.exceptional_recovery import (
    AMF_NF, AMF_UID, PCF_UID, SMF_EPOCH, SMF_UID, SUPIS, V2X_IMAGE, V2X_UID,
    V2X_UPF_UID, Gen263ExceptionalRecovery,
    digest,
)
from backend.onprem.runtime.ue import EvidenceUnavailable, GenerationStore, SLICES, UEController, blank_status


class Rig:
    def __init__(self, tmp_path):
        self.now = 1000.0
        self.stage = 0
        self.fail_action = None
        self.ack_fault = None
        self.mutate = None
        self.pcf_candidate = {"schemaVersion": "cityverse.gen263-pcf-quarantine-candidate/v1",
            "clusterContext": "cityverse-kubeadm-lab", "namespace": "free5gc-onprem",
            "targetImageDigest": "sha256:" + "d" * 64,
            "reviewedTemplateSha256": "e" * 64,
            "binarySha256": "sha256:47e72bbda1c3312537162deb42a08337a047da113412bd80981ce1e14c899299",
            "rolloutAuthorized": False}
        provenance = {"schemaVersion": "cityverse.pcf-registry-distribution/v1",
            "registry": "registry-1.docker.io", "repository": "docker.io/cityverse/pcf",
            "reference": "docker.io/cityverse/pcf@" + self.pcf_candidate["targetImageDigest"],
            "manifestDigest": self.pcf_candidate["targetImageDigest"],
            "fetchedManifestSha256": self.pcf_candidate["targetImageDigest"],
            "fetchedAt": self.now - 1,
            "manifestMediaType": "application/vnd.oci.image.manifest.v1+json",
            "fetchTransport": "https",
            "localOciManifestDigest": "sha256:88a07a99ee88e5ed5f7830f4e4e605787acc67a8ca08f6d695e04153828163c2",
            "sourceCommit": "df6c0daacbc7fe5f610f19665e169f013eb05721",
            "sourcePatchSha256": "7fae0b8b6d8d38bb80452af03146bd4875ea5ce501196b3d17198018ea213fdf",
            "binarySha256": self.pcf_candidate["binarySha256"],
            "reviewedTemplateSha256": self.pcf_candidate["reviewedTemplateSha256"],
            "reviewedSigner": "offline-fake-reviewer"}
        provenance["reviewedPayloadSha256"] = digest(provenance)
        self.pcf_candidate["registryProvenance"] = provenance
        self.store = GenerationStore(tmp_path / "ue.db")
        desired = dict.fromkeys(SLICES, 125)
        result = blank_status(263, desired)
        result.update(status="establishing_pdu", requested=500, allocated=500,
                      registered=500, pduEstablished=498, trafficVerified=498, failed=2)
        backup = tmp_path / "migration-backup.sqlite3"
        receipt = backup.with_suffix(".receipt.json")
        backup.write_bytes(b"isolated migration backup")
        receipt.write_bytes(b"isolated migration receipt")
        with sqlite3.connect(self.store.path) as db:
            db.execute("INSERT INTO generations VALUES (?,?,?,?,?)",
                       (263, json.dumps(desired), "[]", 900.0, json.dumps(result)))
            db.execute("CREATE TABLE ue_gen263_migration "
                       "(generation_id INTEGER PRIMARY KEY, state TEXT NOT NULL, "
                       "receipt_sha TEXT, backup_path TEXT, backup_sha TEXT, status_sha TEXT)")
            db.execute("INSERT INTO ue_gen263_migration VALUES (263,'complete',?,?,?,?)",
                       (hashlib.sha256(receipt.read_bytes()).hexdigest(), str(backup),
                        hashlib.sha256(backup.read_bytes()).hexdigest(),
                        hashlib.sha256(json.dumps(result).encode()).hexdigest()))
        failure = tmp_path / "original-failure.json"
        failure.write_text(json.dumps({"generation": 263, "desired": desired,
            "status": "establishing_pdu", "requested": 500, "registered": 500,
            "pduEstablished": 498, "trafficVerified": 498}))
        callback_intent = {"schemaVersion": "cityverse.gen263-callback-first-intent/v1",
            "generation": 263, "clusterUid": "cluster-uid", "oldCallbackState": "unknown",
            "prePcfState": "unknown", "oldInFlight": "unknown",
            "newEpochZeroScope": "new-process-only", "rolloutAuthorized": False,
            "identities": {"callback": {"podUid": "old-callback-uid"},
                           "pcf": {"podUid": PCF_UID}},
            "oldJournalSha256": "a" * 64, "pvcUid": "pvc-uid", "pvUid": "pv-uid",
            "targetSourceChecksum": "c" * 64,
            "reviewedTemplateSha256": "b" * 64, "policyRevision": "policy-rev-1"}
        callback_intent["reviewedCandidate"] = {
            "candidateConfigMapName": "cityverse-af-callback-source-gen263-" + "c" * 12,
            "configMapUid": "old-configmap-uid", "oldReplicaSetUid": "old-rs-uid",
            "targetTemplateSha256": "b" * 64, "targetSourceChecksum": "c" * 64}
        callback_intent["reviewedCandidateSha256"] = digest(callback_intent["reviewedCandidate"])
        callback_ack = {"schemaVersion": "cityverse.callback-first-rollout-ack/v1",
            "accepted": True, "intentSha256": digest(callback_intent)}
        callback_receipt = {"schemaVersion": "cityverse.gen263-callback-first-receipt/v1",
            "generation": 263, "intentSha256": digest(callback_intent),
            "oldCallbackState": "unknown", "oldInFlight": "unknown",
            "newEpochZeroScope": "new-process-only", "prePcfState": "unknown",
            "newPodUid": "callback-uid", "newBootEpoch": "callback-uid",
            "fenceEpoch": "11111111-2222-3333-4444-555555555555",
            "pvcUid": "pvc-uid", "pvUid": "pv-uid", "journalSha256": "a" * 64,
            "sourceChecksum": "c" * 64, "templateSha256": "b" * 64,
            "deploymentUid": "deployment-uid", "replicaSetUid": "rs-uid",
            "configMapUid": "configmap-uid",
            "sourceConfigMapName": "cityverse-af-callback-source-gen263-" + "c" * 12,
            "rolloutAck": callback_ack, "rolloutAckSha256": digest(callback_ack),
            "rolloutAuthorized": False}
        self.callback_record = {"phase": "completed", "intent": callback_intent,
            "intentSha256": digest(callback_intent), "receipt": callback_receipt}
        self.service = Gen263ExceptionalRecovery(self.store, self, cluster_uid="cluster-uid",
            original_failure_path=failure, original_failure_sha256=hashlib.sha256(failure.read_bytes()).hexdigest(),
            authorizer=lambda _: True, callback_commissioning=self,
            rollout=self, waiter=self.wait, reviewed_pcf_candidate=self.pcf_candidate,
            reviewed_registry_provenance_sha256=digest(provenance),
            clock=lambda: self.now)

    def read(self):
        return deepcopy(self.callback_record)

    def wait(self, seconds):
        self.now += seconds

    def observe(self, *, expected_pod_uids=None, changing=None):
        stamp = self.now
        row = lambda uid, image="sha256:" + "b" * 64: {
            "podUid": uid, "imageDigest": image, "bootEpoch": uid, "observedAt": stamp}
        gnbs = {name: {**row("gnb-" + name), "supis": []} for name in SLICES}
        gnbs["v2x"] = {**row(V2X_UID if self.stage < 3 else "new-v2x-uid", V2X_IMAGE),
                        "supis": sorted(SUPIS) if self.stage < 3 else []}
        upfs = {name: {**row("upf-" + name), "complete": True,
                       "sessions": 0, "pdrs": 0, "qers": 0, "residuals": 0} for name in SLICES}
        upfs["v2x"]["podUid"] = V2X_UPF_UID
        contexts = [{"supi": supi, "amfUeNgapId": amf, "ranUeNgapId": ran, "pduSessions": 0}
                    for supi, amf, ran in (("imsi-208930100000389", 680, 3870),
                                           ("imsi-208930100000437", 732, 3887))]
        value = {"clusterUid": "cluster-uid", "context": "cityverse-kubeadm-lab",
                 "namespace": "free5gc-onprem", "observedAt": stamp, "uePods": [],
                 "activeRound": False, "activeBatch": False, "activeRecovery": False,
                 "gnbs": gnbs, "upfs": upfs,
                 "amf": {**row(AMF_UID if self.stage < 2 else "new-amf-uid"),
                         "nfInstanceId": AMF_NF, "contexts": contexts if self.stage < 2 else []},
                 "smf": {**row(SMF_UID), "bootEpoch": SMF_EPOCH, "complete": True, "sessions": 0},
                 "pcf": {**row(PCF_UID if self.stage == 0 else "new-pcf-uid",
                                "sha256:" + "b" * 64 if self.stage == 0 else
                                self.pcf_candidate["targetImageDigest"]),
                         "nfInstanceId": "pcf-nf-id",
                         "preResetState": "unknown" if self.stage == 0 else "reset",
                         "bootAttestation": None if self.stage == 0 else {
                             "source": "native-pcf-pre-listener-boot/v1", "observedAt": stamp,
                             "bootObservedAt": stamp - 1, "podUid": "new-pcf-uid",
                             "bootEpoch": "new-pcf-uid", "sourceRevision": self.pcf_candidate["binarySha256"],
                             "nfInstanceId": "pcf-nf-id", "preListenerPoolsEmpty": True,
                             "ueCount": 0, "appSessionCount": 0, "bdtPolicyCount": 0,
                             "amfStatusSubsCount": 0,
                             "priorEpochState": "unknown"},
                         "currentState": None if self.stage == 0 else {
                             "source": "native-pcf-quarantine-current/v1", "observedAt": stamp,
                             "complete": True, "atomicSnapshot": True,
                             "podUid": "new-pcf-uid", "bootEpoch": "new-pcf-uid",
                             "binarySha256": self.pcf_candidate["binarySha256"],
                             "imageDigest": self.pcf_candidate["targetImageDigest"],
                             "quarantineActive": True, "currentZero": True,
                             "gateEpoch": "f" * 32,
                             "templateSha256": self.pcf_candidate["reviewedTemplateSha256"],
                             "deploymentUid": "pcf-deployment-uid", "replicaSetUid": "pcf-rs-uid",
                             "rolloutNonce": "pcf-nonce",
                             "pools": dict.fromkeys(("ue", "appSession", "bdtPolicy", "amfStatusSubs"), 0),
                             "mutations": {name: {"attemptedStores": 0, "deniedStores": 0,
                                 "attemptedDeletes": 0, "deniedDeletes": 0} for name in
                                 ("ue", "appSession", "bdtPolicy", "amfStatusSubs")},
                             "priorEpochState": "unknown", "externalPolicyState": "unknown",
                             "priorEpochExternalNrfState": "unknown",
                             "nrfRegistrationState": "disabled-by-quarantine"}},
                 "callback": {"source": "native-callback-current-epoch/v1",
                              "observedAt": stamp, "complete": True, "atomicSnapshot": True,
                              **row("callback-uid"), "pvcUid": "pvc-uid", "pvUid": "pv-uid",
                              "fenceEpoch": "11111111-2222-3333-4444-555555555555",
                              "recordsSha256": "a" * 64, "sourceChecksum": "c" * 64,
                              "templateSha256": "b" * 64,
                              "deploymentUid": "deployment-uid", "replicaSetUid": "rs-uid",
                              "configMapUid": "configmap-uid",
                              "sourceConfigMapName": "cityverse-af-callback-source-gen263-" + "c" * 12,
                              "prePcfState": "unknown",
                              "readWriteFence": "active", "inFlight": 0,
                              "actions": 0, "receipts": 0, "pending": 0, "unfinished": 0},
                 "policy": {"observedAt": stamp, "source": "durable-local-policy-journals/v1",
                            "ownedGroupQer": 0, "unfinishedCleanup": 0,
                            "revision": "policy-rev-1", "scope": "this-service-durable-journals",
                            "registeredActionsSafe": True, "roundGroupActions": 0,
                            "nativeQers": 0, "serviceGroupQerOwnerState": "unknown",
                            "externalPolicyState": "unknown", "stateLossRequired": True}}
        if self.mutate:
            self.mutate(value)
        if expected_pod_uids is not None:
            identities = Gen263ExceptionalRecovery._identities(value)
            assert set(expected_pod_uids) == set(identities)
            for name, expected in expected_pod_uids.items():
                if name != changing and identities[name]["podUid"] != expected:
                    raise EvidenceUnavailable("Pinned native Pod UID changed")
        return value

    def execute(self, kind, intent):
        if self.fail_action == kind:
            raise TimeoutError("ambiguous rollout response")
        self.stage += 1
        if kind == "pcf_rollout":
            ack = {"accepted": True, "kind": kind, "oldPodUid": intent["oldPodUid"],
                "newPodUid": "new-pcf-uid", "newBootEpoch": "new-pcf-uid",
                "newImageDigest": self.pcf_candidate["targetImageDigest"],
                "deploymentUid": "pcf-deployment-uid", "rolloutNonce": "pcf-nonce"}
            if self.ack_fault:
                ack[self.ack_fault] = "replayed-or-unreviewed"
            return ack
        return {"accepted": True}


def test_exact_gen263_protocol_preserves_original_failure_and_blocks_stale_save(tmp_path):
    rig = Rig(tmp_path)
    plan = rig.service.plan()
    original = deepcopy(rig.store.current()["result"])
    result = rig.service.execute(plan["planSha256"])
    assert result["status"] == "failed" and result["recoveryMode"] == "exceptional-state-loss"
    assert (result["requested"], result["registered"], result["pduEstablished"],
            result["trafficVerified"]) == (500, 500, 498, 498)
    assert len(result["exceptionalRecovery"]["receipts"]) == 7
    assert rig.store.exceptional_record(263)["phase"] == "completed"
    rig.store.save(original)
    assert rig.store.current()["result"] == result
    controller = UEController(rig.store, adapter=object())
    assert controller.mutation_blocker(dict.fromkeys(SLICES, 0)) is None


@pytest.mark.parametrize("fault", ["missing", "replayed_uid", "fence_epoch",
                                    "pvc_drift", "source_drift", "unknown_state"])
def test_callback_first_commissioning_is_required_before_pcf_plan(tmp_path, fault):
    rig = Rig(tmp_path)
    if fault == "missing":
        rig.service.callback_commissioning = None
    elif fault == "replayed_uid":
        rig.callback_record["receipt"]["newPodUid"] = "old-callback-uid"
    elif fault == "fence_epoch":
        rig.callback_record["receipt"]["fenceEpoch"] = "other-epoch"
    elif fault == "pvc_drift":
        rig.callback_record["receipt"]["pvcUid"] = "other-pvc"
    elif fault == "source_drift":
        rig.callback_record["receipt"]["sourceChecksum"] = "d" * 64
    elif fault == "unknown_state":
        rig.callback_record["receipt"]["oldCallbackState"] = "empty"
    with pytest.raises(EvidenceUnavailable, match="callback-first|Callback-first"):
        rig.service.plan()
    assert rig.store.exceptional_record(263) is None


@pytest.mark.parametrize("fault", ["amf_uid", "amf_nf", "third_ue", "smf_nonzero", "upf_nonzero",
                                    "policy_nonzero", "missing_readback", "gnb_uid"])
def test_plan_refuses_missing_or_changed_native_fence(tmp_path, fault):
    rig = Rig(tmp_path)
    def mutate(value):
        if fault == "amf_uid": value["amf"]["podUid"] = "other"
        if fault == "amf_nf": value["amf"]["nfInstanceId"] = "other"
        if fault == "third_ue": value["amf"]["contexts"].append({"supi": "imsi-other"})
        if fault == "smf_nonzero": value["smf"]["sessions"] = 1
        if fault == "upf_nonzero": value["upfs"]["v2x"]["qers"] = 1
        if fault == "policy_nonzero": value["policy"]["ownedGroupQer"] = 1
        if fault == "missing_readback": value["upfs"].pop("embb")
        if fault == "gnb_uid": value["gnbs"]["v2x"]["podUid"] = "other"
    rig.mutate = mutate
    with pytest.raises(EvidenceUnavailable):
        rig.service.plan()
    assert rig.store.exceptional_record(263) is None


def test_old_pcf_occupancy_is_unknown_not_false_zero(tmp_path):
    rig = Rig(tmp_path)
    rig.mutate = lambda value: value["pcf"].update(associations=5)
    plan = rig.service.plan()
    assert plan["prePcfState"] == "unknown"
    assert plan["actions"][0] == "pcf_rollout"
    assert plan["initialObservation"]["policy"]["externalPolicyState"] == "unknown"
    assert plan["initialObservation"]["pcf"]["associations"] == 5


@pytest.mark.parametrize("fault", ["claimed_owner_absent", "missing_state_loss",
                                    "group_action", "native_qer", "unsafe_journal"])
def test_unknown_policy_owner_cannot_be_relabelled_by_forged_local_hash(tmp_path, fault):
    rig = Rig(tmp_path)
    def mutate(value):
        value["policy"]["serviceConfigurationSha256"] = "f" * 64
        if fault == "claimed_owner_absent": value["policy"]["serviceGroupQerOwnerState"] = "absent"
        if fault == "missing_state_loss": value["policy"]["stateLossRequired"] = False
        if fault == "group_action": value["policy"]["roundGroupActions"] = 1
        if fault == "native_qer": value["policy"]["nativeQers"] = 1
        if fault == "unsafe_journal": value["policy"]["registeredActionsSafe"] = False
    rig.mutate = mutate
    with pytest.raises(EvidenceUnavailable, match="state-loss fence"):
        rig.service.plan()
    assert rig.store.exceptional_record(263) is None


@pytest.mark.parametrize("fault", ["missing_boot", "stale_boot_read", "replayed_boot_uid",
                                    "missing_current", "nonzero_current", "missing_callback",
                                    "nonzero_callback", "callback_fence_missing", "same_pcf_epoch",
                                    "wrong_image", "wrong_template", "current_mutation",
                                    "nrf_registered", "callback_epoch_drift"])
def test_new_pcf_and_callback_source_faults_quarantine(tmp_path, fault):
    rig = Rig(tmp_path)
    plan = rig.service.plan()
    def mutate(value):
        if rig.stage == 0:
            return
        if fault == "missing_boot": value["pcf"]["bootAttestation"] = None
        if fault == "stale_boot_read": value["pcf"]["bootAttestation"]["observedAt"] -= 30
        if fault == "replayed_boot_uid": value["pcf"]["bootAttestation"]["podUid"] = PCF_UID
        if fault == "missing_current": value["pcf"]["currentState"] = None
        if fault == "nonzero_current": value["pcf"]["currentState"]["pools"]["ue"] = 1
        if fault == "missing_callback": value.pop("callback")
        if fault == "nonzero_callback": value["callback"]["pending"] = 1
        if fault == "callback_fence_missing": value["callback"]["readWriteFence"] = "unavailable"
        if fault == "same_pcf_epoch": value["pcf"]["bootEpoch"] = PCF_UID
        if fault == "wrong_image": value["pcf"]["imageDigest"] = "sha256:" + "a" * 64
        if fault == "wrong_template": value["pcf"]["currentState"]["templateSha256"] = "0" * 64
        if fault == "current_mutation":
            value["pcf"]["currentState"]["mutations"]["ue"]["attemptedStores"] = 1
        if fault == "nrf_registered": value["pcf"]["currentState"]["nrfRegistrationState"] = "registered"
        if fault == "callback_epoch_drift": value["callback"]["fenceEpoch"] = "changed"
    rig.mutate = mutate
    with pytest.raises(EvidenceUnavailable, match="operator reconciliation"):
        rig.service.execute(plan["planSha256"])
    assert rig.store.exceptional_record(263)["phase"] == "blocked"
    assert rig.store.current()["result"]["status"] == "establishing_pdu"


@pytest.mark.parametrize("fault", ["newPodUid", "newImageDigest", "rolloutNonce"])
def test_pcf_rollout_ack_must_match_native_quarantine_receipt(tmp_path, fault):
    rig = Rig(tmp_path)
    plan = rig.service.plan()
    rig.ack_fault = fault
    with pytest.raises(EvidenceUnavailable, match="operator reconciliation"):
        rig.service.execute(plan["planSha256"])
    assert rig.store.exceptional_record(263)["phase"] == "blocked"


def test_reviewed_pcf_candidate_required_before_plan_or_execute(tmp_path):
    rig = Rig(tmp_path)
    rig.service.reviewed_pcf_candidate = None
    with pytest.raises(EvidenceUnavailable, match="Reviewed PCF quarantine"):
        rig.service.plan()
    second = tmp_path / "second"
    second.mkdir()
    rig = Rig(second)
    plan = rig.service.plan()
    rig.service.reviewed_pcf_candidate["targetImageDigest"] = "sha256:" + "0" * 64
    with pytest.raises(EvidenceUnavailable, match="candidate changed"):
        rig.service.execute(plan["planSha256"])


@pytest.mark.parametrize("fault", ["local_oci_as_registry", "missing_receipt",
                                    "wrong_source", "wrong_binary", "stale_fetch",
                                    "review_hash", "unreviewed_hash"])
def test_pcf_registry_distribution_provenance_fails_closed(tmp_path, fault):
    rig = Rig(tmp_path)
    candidate = rig.service.reviewed_pcf_candidate
    receipt = candidate["registryProvenance"]
    if fault == "local_oci_as_registry":
        candidate["targetImageDigest"] = receipt["localOciManifestDigest"]
    if fault == "missing_receipt":
        candidate.pop("registryProvenance")
    if fault == "wrong_source": receipt["sourceCommit"] = "0" * 40
    if fault == "wrong_binary": receipt["binarySha256"] = "sha256:" + "0" * 64
    if fault == "stale_fetch": receipt["fetchedAt"] = rig.now - 301
    if fault == "review_hash": receipt["reviewedPayloadSha256"] = "0" * 64
    if fault == "unreviewed_hash":
        rig.service.reviewed_registry_provenance_sha256 = "0" * 64
    with pytest.raises(EvidenceUnavailable, match="provenance|registry image"):
        rig.service.plan()


def test_third_rollout_ambiguous_result_preserves_two_action_receipts(tmp_path):
    rig = Rig(tmp_path)
    plan = rig.service.plan()
    rig.fail_action = "v2x_gnb_rollout"
    with pytest.raises(EvidenceUnavailable, match="operator reconciliation"):
        rig.service.execute(plan["planSha256"])
    receipts = rig.store.exceptional_record(263)["record"]["receipts"]
    assert [r["phase"] for r in receipts] == [
        "intent", "result", "intent", "result", "intent", "unknown"]
    assert rig.store.current()["result"]["status"] == "establishing_pdu"


def test_plan_and_execute_refuse_ledger_revision_change(tmp_path):
    rig = Rig(tmp_path)
    plan = rig.service.plan()
    changed = deepcopy(rig.store.current()["result"])
    changed["observedAt"] = "new-observation"
    rig.store.save(changed)
    with pytest.raises(EvidenceUnavailable):
        rig.service.execute(plan["planSha256"])
    assert rig.stage == 0 and rig.store.exceptional_record(263) is None


def test_unknown_rollout_is_one_shot_and_keeps_generation_fenced(tmp_path):
    rig = Rig(tmp_path)
    plan = rig.service.plan()
    rig.fail_action = "pcf_rollout"
    with pytest.raises(EvidenceUnavailable, match="operator reconciliation"):
        rig.service.execute(plan["planSha256"])
    record = rig.store.exceptional_record(263)
    assert record["phase"] == "blocked"
    assert [r["phase"] for r in record["record"]["receipts"]] == ["intent", "unknown"]
    with pytest.raises(EvidenceUnavailable):
        rig.service.execute(plan["planSha256"])
    with pytest.raises(EvidenceUnavailable):
        rig.store.request(dict.fromkeys(SLICES, 0))


def test_second_rollout_ambiguity_preserves_first_receipt_and_blocks_transition(tmp_path):
    rig = Rig(tmp_path)
    plan = rig.service.plan()
    rig.fail_action = "amf_rollout"
    with pytest.raises(EvidenceUnavailable, match="operator reconciliation"):
        rig.service.execute(plan["planSha256"])
    record = rig.store.exceptional_record(263)
    assert record["phase"] == "blocked"
    assert [r["phase"] for r in record["record"]["receipts"]] == [
        "intent", "result", "intent", "unknown"]
    assert rig.store.current()["result"]["status"] == "establishing_pdu"


def test_original_failure_archive_or_policy_revision_change_refuses_execution(tmp_path):
    rig = Rig(tmp_path)
    plan = rig.service.plan()
    rig.service.original_failure_path.write_text("tampered")
    with pytest.raises(EvidenceUnavailable, match="Original failure receipt changed"):
        rig.service.execute(plan["planSha256"])
    assert rig.store.exceptional_record(263) is None
    rig = Rig(tmp_path / "other")
    plan = rig.service.plan()
    rig.mutate = lambda value: value["policy"].update(revision="new-policy-revision")
    with pytest.raises(EvidenceUnavailable, match="superseded"):
        rig.service.execute(plan["planSha256"])
    assert rig.store.exceptional_record(263) is None


def test_zero_readback_failure_never_transitions_ledger(tmp_path):
    rig = Rig(tmp_path)
    plan = rig.service.plan()
    original_wait = rig.wait
    def lose_zero(seconds):
        original_wait(seconds)
        rig.mutate = lambda value: value["upfs"]["v2x"].update(sessions=1)
    rig.service.waiter = lose_zero
    with pytest.raises(EvidenceUnavailable, match="native zero"):
        rig.service.execute(plan["planSha256"])
    assert rig.store.exceptional_record(263)["phase"] == "blocked"
    assert rig.store.current()["result"]["status"] == "establishing_pdu"


def reserve_operator_intent(rig):
    plan = rig.service.plan()
    rig.store.reserve_exceptional(generation=263, status_sha256=plan["ledgerStatusSha256"],
                                  plan_sha256=plan["planSha256"], record={"plan": plan, "receipts": []})
    return plan


def test_active_intent_blocks_stale_save_and_controller_acquire(tmp_path):
    rig = Rig(tmp_path)
    plan = reserve_operator_intent(rig)
    stale = deepcopy(rig.store.current()["result"])
    stale["status"] = "verification_unavailable"
    with pytest.raises(EvidenceUnavailable, match="Exceptional recovery owns"):
        rig.store.save(stale)
    assert rig.store.exceptional_revision()["statusSha256"] == plan["ledgerStatusSha256"]
    controller = UEController(rig.store, adapter=object())
    with pytest.raises(EvidenceUnavailable, match="Exceptional recovery owns"):
        controller.acquire()
    assert controller._process_lock is None


@pytest.mark.parametrize("timeout_cleanup", [False, True])
def test_reservation_during_reconcile_observation_blocks_driver_mutation(tmp_path, timeout_cleanup):
    rig = Rig(tmp_path)
    plan = rig.service.plan()
    class Adapter:
        def observe(self, generation):
            assert generation == 263
            rig.store.reserve_exceptional(generation=263, status_sha256=plan["ledgerStatusSha256"],
                plan_sha256=plan["planSha256"], record={"plan": plan, "receipts": []})
            return {}

        observe_release = observe

    class Driver:
        def __init__(self):
            self.calls = []

        def retirement_required(self, _current):
            return False

        def cleanup(self, *_args):
            self.calls.append("cleanup")

        def reconcile(self, *_args):
            self.calls.append("reconcile")

    driver = Driver()
    controller = UEController(rig.store, adapter=Adapter(), driver=driver)
    controller._needs_recovery = False
    controller.timeout = 0 if timeout_cleanup else 10**20
    with pytest.raises(EvidenceUnavailable, match="Exceptional recovery owns"):
        asyncio.run(controller.reconcile())
    assert driver.calls == []
    assert rig.store.exceptional_record(263)["phase"] == "reserved"
    assert rig.store.exceptional_revision()["statusSha256"] == plan["ledgerStatusSha256"]


def test_operator_execute_refuses_running_controller_lock(tmp_path):
    rig = Rig(tmp_path)
    plan = rig.service.plan()
    controller = UEController(rig.store, adapter=object())
    controller.acquire()
    try:
        with pytest.raises(EvidenceUnavailable, match="UE controller still owns"):
            rig.service.execute(plan["planSha256"])
        assert rig.stage == 0 and rig.store.exceptional_record(263) is None
    finally:
        controller.release()
