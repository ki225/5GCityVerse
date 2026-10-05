"""Separate, durable callback-first commissioning journal; no Kubernetes mutator.

This journal never authorizes a live rollout by itself. Claiming an attempt is
one-shot and must be persisted before an independently reviewed operator action.
An attempted action with no completion receipt has an unknown outcome.
"""
from __future__ import annotations

from copy import deepcopy
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import time

from backend.onprem.runtime.exceptional_recovery import Gen263ExceptionalRecovery, digest
from backend.onprem.runtime.ue import EvidenceUnavailable


EMPTY_JOURNAL_SHA256 = hashlib.sha256(b"[[],[]]").hexdigest()
HEX64 = re.compile(r"[0-9a-f]{64}\Z")


def need(ok, reason):
    if not ok:
        raise EvidenceUnavailable(reason)


class CallbackFirstCommissioning:
    """Durable intent/attempt/result only; external rollout is deliberately absent."""

    def __init__(self, path, *, observer, cluster_uid, clock=time.time):
        self.path = Path(path)
        self.observer = observer
        self.cluster_uid = cluster_uid
        self.clock = clock
        need(isinstance(cluster_uid, str) and bool(cluster_uid), "Pinned cluster UID required")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.execute("CREATE TABLE IF NOT EXISTS callback_first_commissioning ("
                       "generation INTEGER PRIMARY KEY CHECK(generation=263), "
                       "phase TEXT NOT NULL, intent TEXT NOT NULL, "
                       "intent_sha256 TEXT NOT NULL, receipt TEXT)")

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute("PRAGMA synchronous=FULL")
        return db

    @staticmethod
    def _identities(observation):
        return Gen263ExceptionalRecovery._identities(observation)

    def _old(self, value):
        callback = value.get("callback") if isinstance(value, dict) else None
        need(value.get("clusterUid") == self.cluster_uid
             and value.get("uePods") == []
             and all(value.get(key) is False for key in
                     ("activeRound", "activeBatch", "activeRecovery"))
             and value.get("pcf", {}).get("preResetState") == "unknown"
             and isinstance(callback, dict)
             and callback.get("source") == "callback-current-journal-full-table/v1"
             and callback.get("readWriteFence") == "unavailable"
             and callback.get("prePcfState") == "unknown"
             and callback.get("actions") == callback.get("receipts") == 0
             and callback.get("recordsSha256") == EMPTY_JOURNAL_SHA256
             and all(isinstance(callback.get(key), str) and callback[key]
                     for key in ("podUid", "bootEpoch", "imageDigest", "pvcUid", "pvUid")),
             "Old callback journal or isolated ownership unavailable")
        return callback

    def prepare(self, *, reviewed_source_checksum, reviewed_template_sha256,
                reviewed_candidate):
        for value in (reviewed_source_checksum, reviewed_template_sha256):
            need(isinstance(value, str) and HEX64.fullmatch(value),
                 "Reviewed callback source and template digests required")
        before = self.observer.observe()
        old = self._old(before)
        candidate = reviewed_candidate
        need(isinstance(candidate, dict)
             and candidate.get("schemaVersion") == "cityverse.callback-rollout-candidate/v1"
             and candidate.get("clusterContext") == "cityverse-kubeadm-lab"
             and candidate.get("namespace") == "free5gc-onprem"
             and candidate.get("oldPodUid") == old["podUid"]
             and candidate.get("oldPodBootEpoch") == old["bootEpoch"]
             and candidate.get("oldSourceChecksum") == old.get("sourceChecksum")
             and candidate.get("targetSourceChecksum") == reviewed_source_checksum
             and candidate.get("candidateConfigMapName") ==
                 "cityverse-af-callback-source-gen263-" + reviewed_source_checksum[:12]
             and candidate.get("targetTemplateSha256") == reviewed_template_sha256
             and candidate.get("targetImageDigest") == old["imageDigest"]
             and candidate.get("pvcUid") == old["pvcUid"]
             and candidate.get("pvUid") == old["pvUid"]
             and candidate.get("oldCallbackState") == "unknown"
             and candidate.get("oldInFlight") == "unknown"
             and candidate.get("newEpochZeroScope") == "new-process-only"
             and candidate.get("rolloutAuthorized") is False
             and all(isinstance(candidate.get(key), str) and candidate[key] for key in
                     ("deploymentUid", "deploymentResourceVersion", "oldReplicaSetUid",
                      "configMapUid", "configMapResourceVersion"))
             and type(candidate.get("deploymentGeneration")) is int
             and candidate["deploymentGeneration"] > 0
             and all(isinstance(candidate.get(key), str) and HEX64.fullmatch(candidate[key])
                     for key in ("oldTemplateSha256", "oldSourceChecksum")),
             "Reviewed callback rollout candidate or old lineage unavailable")
        intent = {"schemaVersion": "cityverse.gen263-callback-first-intent/v1",
                  "generation": 263, "clusterUid": self.cluster_uid,
                  "observedAt": self.clock(), "prePcfState": "unknown",
                  "oldCallbackState": "unknown", "oldInFlight": "unknown",
                  "newEpochZeroScope": "new-process-only", "rolloutAuthorized": False,
                  "beforeObservationSha256": digest(before),
                  "identities": self._identities(before),
                  "oldJournalSha256": old["recordsSha256"],
                  "pvcUid": old["pvcUid"], "pvUid": old["pvUid"],
                  "policyRevision": before["policy"]["revision"],
                  "targetSourceChecksum": reviewed_source_checksum,
                  "reviewedTemplateSha256": reviewed_template_sha256,
                  "reviewedCandidate": deepcopy(candidate),
                  "reviewedCandidateSha256": digest(candidate)}
        intent_sha = digest(intent)
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM callback_first_commissioning WHERE generation=263").fetchone():
                raise EvidenceUnavailable("Callback-first commissioning already reserved")
            db.execute("INSERT INTO callback_first_commissioning VALUES (263,'prepared',?,?,NULL)",
                       (json.dumps(intent, sort_keys=True, separators=(",", ":")), intent_sha))
        return {**intent, "intentSha256": intent_sha}

    def read(self):
        with self._connect() as db:
            row = db.execute("SELECT phase,intent,intent_sha256,receipt "
                             "FROM callback_first_commissioning WHERE generation=263").fetchone()
        if row is None:
            return None
        return {"phase": row[0], "intent": json.loads(row[1]),
                "intentSha256": row[2], "receipt": json.loads(row[3]) if row[3] else None}

    def claim_attempt(self, intent_sha, *, authorizer):
        record = self.read()
        need(record is not None and record["phase"] == "prepared"
             and record["intentSha256"] == intent_sha
             and digest(record["intent"]) == intent_sha,
             "Callback-first intent unavailable or already attempted")
        need(callable(authorizer) and authorizer(deepcopy(record["intent"])) is True,
             "Independent callback rollout authority unavailable")
        before = self.observer.observe()
        old = self._old(before)
        intent = record["intent"]
        need(self._identities(before) == intent["identities"]
             and old["recordsSha256"] == intent["oldJournalSha256"]
             and old["pvcUid"] == intent["pvcUid"] and old["pvUid"] == intent["pvUid"]
             and before["policy"]["revision"] == intent["policyRevision"],
             "Callback-first pre-action identity or journal drifted")
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            changed = db.execute("UPDATE callback_first_commissioning SET phase='attempted' "
                                 "WHERE generation=263 AND phase='prepared' AND intent_sha256=?",
                                 (intent_sha,)).rowcount
            need(changed == 1, "Callback-first attempt already claimed")
        return {"phase": "attempted", "intentSha256": intent_sha,
                "rolloutAuthorized": False, "outcome": "unknown"}

    def complete(self, intent_sha, *, rollout_ack):
        record = self.read()
        need(record is not None and record["phase"] == "attempted"
             and record["intentSha256"] == intent_sha
             and digest(record["intent"]) == intent_sha,
             "Callback-first attempt unavailable")
        intent = record["intent"]
        expected = {name: row["podUid"] for name, row in intent["identities"].items()}
        after = self.observer.observe(expected_pod_uids=expected, changing="callback")
        validator = object.__new__(Gen263ExceptionalRecovery)
        validator.clock = self.clock
        validator._callback_fenced(after)
        new_ids = self._identities(after)
        old_ids = intent["identities"]
        callback = after["callback"]
        need(after["clusterUid"] == self.cluster_uid
             and after["pcf"]["preResetState"] == "unknown"
             and all(new_ids[name] == old_ids[name] for name in old_ids if name != "callback")
             and new_ids["callback"]["podUid"] != old_ids["callback"]["podUid"]
             and new_ids["callback"]["bootEpoch"] != old_ids["callback"]["bootEpoch"]
             and new_ids["callback"]["imageDigest"] == old_ids["callback"]["imageDigest"]
             and callback["pvcUid"] == intent["pvcUid"]
             and callback["pvUid"] == intent["pvUid"]
             and callback["recordsSha256"] == intent["oldJournalSha256"]
             and callback["sourceChecksum"] == intent["targetSourceChecksum"]
             and callback.get("templateSha256") == intent["reviewedTemplateSha256"]
             and callback.get("deploymentUid") == intent["reviewedCandidate"]["deploymentUid"]
             and callback.get("configMapUid") != intent["reviewedCandidate"]["configMapUid"]
             and callback.get("sourceConfigMapName") ==
                 intent["reviewedCandidate"]["candidateConfigMapName"]
             and callback.get("replicaSetUid") != intent["reviewedCandidate"]["oldReplicaSetUid"]
             and callback.get("imageDigest") == intent["reviewedCandidate"]["targetImageDigest"]
             and all(isinstance(callback.get(key), str) and callback[key] for key in
                     ("deploymentUid", "replicaSetUid", "configMapUid"))
             and after["policy"]["revision"] == intent["policyRevision"],
             "Callback-first new Pod, source or journal lineage unavailable")
        ack = rollout_ack
        need(isinstance(ack, dict)
             and ack.get("schemaVersion") == "cityverse.callback-first-rollout-ack/v1"
             and ack.get("accepted") is True and ack.get("kind") == "callback_first_rollout"
             and ack.get("intentSha256") == intent_sha
             and ack.get("deploymentUid") == callback["deploymentUid"]
             and ack.get("oldPodUid") == old_ids["callback"]["podUid"]
             and ack.get("newPodUid") == callback["podUid"]
             and ack.get("newBootEpoch") == callback["bootEpoch"]
             and ack.get("newReplicaSetUid") == callback["replicaSetUid"]
             and ack.get("newConfigMapUid") == callback["configMapUid"]
             and ack.get("sourceConfigMapName") == callback["sourceConfigMapName"]
             and ack.get("fenceEpoch") == callback["fenceEpoch"]
             and ack.get("targetTemplateSha256") == callback["templateSha256"]
             and ack.get("sourceChecksum") == callback["sourceChecksum"]
             and ack.get("pvcUid") == callback["pvcUid"]
             and ack.get("pvUid") == callback["pvUid"]
             and ack.get("journalSha256") == callback["recordsSha256"],
             "Callback-first controlled rollout acknowledgement unavailable")
        receipt = {"schemaVersion": "cityverse.gen263-callback-first-receipt/v1",
                   "generation": 263, "intentSha256": intent_sha, "observedAt": self.clock(),
                   "oldCallbackState": "unknown", "oldInFlight": "unknown",
                   "newEpochZeroScope": "new-process-only", "prePcfState": "unknown",
                   "newPodUid": callback["podUid"], "newBootEpoch": callback["bootEpoch"],
                   "fenceEpoch": callback["fenceEpoch"],
                   "pvcUid": callback["pvcUid"], "pvUid": callback["pvUid"],
                   "journalSha256": callback["recordsSha256"],
                   "sourceChecksum": callback["sourceChecksum"],
                   "templateSha256": callback["templateSha256"],
                   "deploymentUid": callback["deploymentUid"],
                   "replicaSetUid": callback["replicaSetUid"],
                   "configMapUid": callback["configMapUid"],
                   "sourceConfigMapName": callback["sourceConfigMapName"],
                   "afterObservationSha256": digest(after),
                   "rolloutAck": deepcopy(ack),
                   "rolloutAckSha256": digest(ack),
                   "rolloutAuthorized": False}
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            changed = db.execute("UPDATE callback_first_commissioning "
                                 "SET phase='completed',receipt=? "
                                 "WHERE generation=263 AND phase='attempted' AND intent_sha256=?",
                                 (json.dumps(receipt, sort_keys=True, separators=(",", ":")), intent_sha)).rowcount
            need(changed == 1, "Callback-first receipt superseded")
        return receipt


class ReadOnlyCallbackFirstCommissioning:
    """Open an already-created commissioning journal without schema mutation."""

    def __init__(self, path):
        self.path = Path(path)
        need(self.path.is_absolute() and self.path.is_file() and not self.path.is_symlink(),
             "Existing callback-first commissioning journal required")

    def read(self):
        with sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=5) as db:
            db.execute("PRAGMA query_only=ON")
            columns = [row[1] for row in db.execute(
                "PRAGMA table_info(callback_first_commissioning)")]
            need(columns == ["generation", "phase", "intent", "intent_sha256", "receipt"],
                 "Callback-first commissioning schema unavailable")
            row = db.execute("SELECT phase,intent,intent_sha256,receipt "
                             "FROM callback_first_commissioning WHERE generation=263").fetchone()
        if row is None:
            return None
        try:
            return {"phase": row[0], "intent": json.loads(row[1]),
                    "intentSha256": row[2], "receipt": json.loads(row[3]) if row[3] else None}
        except (TypeError, ValueError):
            raise EvidenceUnavailable("Callback-first commissioning journal malformed") from None
