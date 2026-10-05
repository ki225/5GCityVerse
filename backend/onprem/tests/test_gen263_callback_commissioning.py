from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy

import pytest

from backend.onprem.runtime.gen263_callback_commissioning import (
    CallbackFirstCommissioning, EMPTY_JOURNAL_SHA256, ReadOnlyCallbackFirstCommissioning,
)
from backend.onprem.runtime.ue import EvidenceUnavailable


NOW = 1_800_000_000


def observation(*, new=False):
    row = lambda uid: {"podUid": uid, "bootEpoch": uid,
                       "imageDigest": "sha256:" + "a" * 64, "observedAt": NOW}
    callback = {**row("new-callback" if new else "old-callback"),
                "source": ("native-callback-current-epoch/v1" if new else
                           "callback-current-journal-full-table/v1"),
                "pvcUid": "pvc-uid", "pvUid": "pv-uid",
                "prePcfState": "unknown", "recordsSha256": EMPTY_JOURNAL_SHA256,
                "sourceChecksum": "e" * 64 if not new else "c" * 64,
                "actions": 0, "receipts": 0,
                "readWriteFence": "active" if new else "unavailable"}
    if new:
        callback.update(complete=True, atomicSnapshot=True, inFlight=0,
                        pending=0, unfinished=0, sourceChecksum="c" * 64,
                        templateSha256="b" * 64, deploymentUid="deployment-uid",
                        replicaSetUid="rs-uid", configMapUid="new-configmap-uid",
                        sourceConfigMapName="cityverse-af-callback-source-gen263-" + "c" * 12,
                        fenceEpoch="11111111-2222-3333-4444-555555555555")
    return {"clusterUid": "cluster-uid", "uePods": [], "activeRound": False,
            "activeBatch": False, "activeRecovery": False,
            "pcf": {**row("old-pcf"), "preResetState": "unknown"},
            "amf": row("amf"), "smf": row("smf"),
            "callback": callback, "policy": {"revision": "policy-rev"},
            "gnbs": {name: row("gnb-" + name) for name in ("embb", "urllc", "mmtc", "v2x")},
            "upfs": {name: row("upf-" + name) for name in ("embb", "urllc", "mmtc", "v2x")}}


class Observer:
    def __init__(self):
        self.new = False
        self.fault = None

    def observe(self, *, expected_pod_uids=None, changing=None):
        value = observation(new=self.new)
        if self.fault == "uid_replay":
            value["callback"]["podUid"] = "old-callback"
        if self.fault == "epoch_drift":
            value["callback"].pop("fenceEpoch", None)
        if self.fault == "pvc_drift":
            value["callback"]["pvcUid"] = "other-pvc"
        if self.fault == "source_drift":
            value["callback"]["sourceChecksum"] = "d" * 64
        if self.fault == "template_drift":
            value["callback"]["templateSha256"] = "0" * 64
        if self.fault == "owner_drift":
            value["callback"]["replicaSetUid"] = None
        if self.fault == "journal_write":
            value["callback"]["actions"] = 1
        if self.fault == "writer_lock":
            value["callback"]["readWriteFence"] = "unavailable"
        if expected_pod_uids is not None:
            assert changing == "callback"
            for name, uid in expected_pod_uids.items():
                row = value[name] if name in {"amf", "smf", "pcf", "callback"} else (
                    value["gnbs"][name[4:]] if name.startswith("gnb-") else
                    value["upfs"][name[4:]])
                if name != "callback" and uid != row["podUid"]:
                    raise EvidenceUnavailable("Other Pod changed")
        return deepcopy(value)


def ledger(tmp_path):
    observer = Observer()
    journal = CallbackFirstCommissioning(tmp_path / "callback-first.sqlite",
        observer=observer, cluster_uid="cluster-uid", clock=lambda: NOW)
    return journal, observer


def prepare(journal, *, template_sha="b" * 64):
    candidate = {"schemaVersion": "cityverse.callback-rollout-candidate/v1",
        "clusterContext": "cityverse-kubeadm-lab", "namespace": "free5gc-onprem",
        "deploymentUid": "deployment-uid", "deploymentResourceVersion": "100",
        "deploymentGeneration": 1, "oldReplicaSetUid": "old-rs",
        "oldPodUid": "old-callback", "oldPodBootEpoch": "old-callback",
        "configMapUid": "configmap-uid", "configMapResourceVersion": "101",
        "oldSourceChecksum": "e" * 64, "targetSourceChecksum": "c" * 64,
        "candidateConfigMapName": "cityverse-af-callback-source-gen263-" + "c" * 12,
        "oldTemplateSha256": "d" * 64, "targetTemplateSha256": template_sha,
        "targetImageDigest": "sha256:" + "a" * 64,
        "pvcUid": "pvc-uid", "pvUid": "pv-uid", "oldCallbackState": "unknown",
        "oldInFlight": "unknown", "newEpochZeroScope": "new-process-only",
        "rolloutAuthorized": False}
    return journal.prepare(reviewed_source_checksum="c" * 64,
                           reviewed_template_sha256=template_sha,
                           reviewed_candidate=candidate)


def ack(intent):
    return {"schemaVersion": "cityverse.callback-first-rollout-ack/v1",
        "accepted": True, "kind": "callback_first_rollout",
        "intentSha256": intent["intentSha256"], "deploymentUid": "deployment-uid",
        "oldPodUid": "old-callback", "newPodUid": "new-callback",
        "newBootEpoch": "new-callback", "newReplicaSetUid": "rs-uid",
        "newConfigMapUid": "new-configmap-uid",
        "sourceConfigMapName": "cityverse-af-callback-source-gen263-" + "c" * 12,
        "fenceEpoch": "11111111-2222-3333-4444-555555555555",
        "targetTemplateSha256": "b" * 64, "sourceChecksum": "c" * 64,
        "pvcUid": "pvc-uid", "pvUid": "pv-uid",
        "journalSha256": EMPTY_JOURNAL_SHA256}


def test_callback_first_durable_intent_attempt_and_receipt(tmp_path):
    journal, observer = ledger(tmp_path)
    intent = prepare(journal)
    assert intent["oldCallbackState"] == "unknown"
    assert intent["oldInFlight"] == "unknown"
    assert intent["newEpochZeroScope"] == "new-process-only"
    assert intent["prePcfState"] == "unknown"
    assert intent["rolloutAuthorized"] is False
    assert journal.read()["phase"] == "prepared"
    assert journal.claim_attempt(intent["intentSha256"], authorizer=lambda _: True)["outcome"] == "unknown"
    assert journal.read()["phase"] == "attempted"
    observer.new = True
    receipt = journal.complete(intent["intentSha256"], rollout_ack=ack(intent))
    assert receipt["newPodUid"] == "new-callback"
    assert receipt["fenceEpoch"] == "11111111-2222-3333-4444-555555555555"
    assert receipt["templateSha256"] == "b" * 64
    assert receipt["replicaSetUid"] == "rs-uid"
    assert receipt["rolloutAuthorized"] is False
    assert receipt["oldInFlight"] == "unknown"
    assert receipt["newEpochZeroScope"] == "new-process-only"
    assert journal.read()["phase"] == "completed"
    reopened = CallbackFirstCommissioning(journal.path, observer=observer,
        cluster_uid="cluster-uid", clock=lambda: NOW)
    assert reopened.read()["receipt"] == receipt
    before_bytes = journal.path.read_bytes()
    readonly = ReadOnlyCallbackFirstCommissioning(journal.path.resolve())
    assert readonly.read() == reopened.read()
    assert journal.path.read_bytes() == before_bytes
    observer.new = False
    with pytest.raises(EvidenceUnavailable, match="already reserved"):
        prepare(reopened)
    with pytest.raises(EvidenceUnavailable, match="unavailable"):
        reopened.complete(intent["intentSha256"], rollout_ack=ack(intent))


def test_callback_first_attempt_is_one_shot_even_under_concurrency(tmp_path):
    journal, _ = ledger(tmp_path)
    intent = prepare(journal)
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(journal.claim_attempt, intent["intentSha256"],
                               authorizer=lambda _: True) for _ in range(8)]
    accepted = 0
    for future in futures:
        try:
            future.result()
            accepted += 1
        except EvidenceUnavailable:
            pass
    assert accepted == 1
    assert journal.read()["phase"] == "attempted"


@pytest.mark.parametrize("fault", ["uid_replay", "epoch_drift", "pvc_drift",
                                    "source_drift", "journal_write", "writer_lock",
                                    "template_drift", "owner_drift"])
def test_callback_first_completion_faults_keep_unknown_attempt(tmp_path, fault):
    journal, observer = ledger(tmp_path)
    intent = prepare(journal)
    journal.claim_attempt(intent["intentSha256"], authorizer=lambda _: True)
    observer.new = True
    observer.fault = fault
    with pytest.raises(EvidenceUnavailable):
        journal.complete(intent["intentSha256"], rollout_ack=ack(intent))
    assert journal.read()["phase"] == "attempted"


def test_callback_first_no_authorizer_or_old_journal_change_blocks(tmp_path):
    journal, observer = ledger(tmp_path)
    intent = prepare(journal)
    with pytest.raises(EvidenceUnavailable, match="authority"):
        journal.claim_attempt(intent["intentSha256"], authorizer=None)
    observer.fault = "journal_write"
    with pytest.raises(EvidenceUnavailable, match="Old callback journal"):
        journal.claim_attempt(intent["intentSha256"], authorizer=lambda _: True)
    assert journal.read()["phase"] == "prepared"


def test_unrelated_reviewed_template_hash_cannot_complete(tmp_path):
    journal, observer = ledger(tmp_path)
    intent = prepare(journal, template_sha="0" * 64)
    journal.claim_attempt(intent["intentSha256"], authorizer=lambda _: True)
    observer.new = True
    with pytest.raises(EvidenceUnavailable, match="new Pod, source or journal lineage"):
        journal.complete(intent["intentSha256"], rollout_ack=ack(intent))
    assert journal.read()["phase"] == "attempted"
