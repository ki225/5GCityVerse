"""Operator-only gen263 recovery protocol. No HTTP route or live rollout wiring.

The observer and rollout ports must be separately reviewed trusted startup
dependencies. A supplied plan hash is never authority to mutate the cluster.
"""
from __future__ import annotations

from copy import deepcopy
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import re
import time

from backend.onprem.runtime.ue import EvidenceUnavailable, SLICES


GENERATION = 263
SUPIS = frozenset({"imsi-208930100000389", "imsi-208930100000437"})
AMF_UID = "c3bde39d-e0e1-489c-b4a7-653d559de16f"
AMF_NF = "23e12894-5c6a-4fb4-8bd0-010000000001"
SMF_UID = "ab43bda3-a3d9-4d67-b83b-c43268cdcc85"
SMF_EPOCH = "ce519c2d-fac4-49f6-92ee-7480a402ecae"
PCF_UID = "1ecefbea-a277-4b94-b5f9-d84fba07e674"
V2X_UID = "32c39857-5cc0-4be5-934c-a25e25939cc5"
V2X_IMAGE = "sha256:be15100a4ce6fa74161ee982657d3f61ff4438b11378160992a7b09a32682228"
V2X_UPF_UID = "c706a6c5-0bfb-4073-a028-12dada4ae978"
AMF_CONTEXTS = {
    "imsi-208930100000389": (680, 3870),
    "imsi-208930100000437": (732, 3887),
}
ZERO_KEYS = ("sessions", "pdrs", "qers", "residuals")
LOCAL_POLICY_ZERO_KEYS = ("ownedGroupQer", "unfinishedCleanup")


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def need(ok, reason):
    if not ok:
        raise EvidenceUnavailable(reason)


class Gen263ExceptionalRecovery:
    """Fail-closed reviewed protocol; never a normal NAS/PDU release receipt."""

    def __init__(self, store, observer, *, cluster_uid, original_failure_path, original_failure_sha256,
                 authorizer=None, rollout=None, waiter=None, callback_commissioning=None,
                 reviewed_pcf_candidate=None, reviewed_registry_provenance_sha256=None,
                 clock=time.time):
        need(isinstance(cluster_uid, str) and bool(cluster_uid), "Pinned cluster UID required")
        need(isinstance(original_failure_sha256, str) and len(original_failure_sha256) == 64,
             "Pinned original failure receipt required")
        source = Path(original_failure_path)
        need(source.is_absolute() and source.is_file() and not source.is_symlink(),
             "Original failure receipt file unavailable")
        self.store, self.observer = store, observer
        self.cluster_uid = cluster_uid
        self.original_failure_path = source
        self.original_failure_sha256 = original_failure_sha256
        self.authorizer, self.rollout = authorizer, rollout
        self.callback_commissioning = callback_commissioning
        self.reviewed_pcf_candidate = deepcopy(reviewed_pcf_candidate)
        self.reviewed_registry_provenance_sha256 = reviewed_registry_provenance_sha256
        self.waiter = waiter
        self.clock = clock
        self._plans = {}

    def _failure_pin(self):
        raw = self.original_failure_path.read_bytes()
        need(hashlib.sha256(raw).hexdigest()
             == self.original_failure_sha256, "Original failure receipt changed")
        try:
            value = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            raise EvidenceUnavailable("Original failure receipt malformed") from None
        need(isinstance(value, dict) and value.get("generation") == GENERATION
             and value.get("desired") == dict.fromkeys(SLICES, 125)
             and value.get("status") == "establishing_pdu"
             and all(value.get(key) == count for key, count in
                     (("requested", 500), ("registered", 500),
                      ("pduEstablished", 498), ("trafficVerified", 498))),
             "Original failure receipt no longer matches gen263")

    def _fresh(self, row):
        stamp = row.get("observedAt") if isinstance(row, dict) else None
        return type(stamp) in (int, float) and math.isfinite(stamp) and -1 <= self.clock() - stamp <= 15

    def _common(self, value, *, pcf_reset=False):
        need(isinstance(value, dict) and value.get("clusterUid") == self.cluster_uid
             and value.get("context") == "cityverse-kubeadm-lab"
             and value.get("namespace") == "free5gc-onprem" and self._fresh(value),
             "Fresh pinned cluster observation unavailable")
        need(value.get("uePods") == [] and value.get("activeRound") is False
             and value.get("activeBatch") is False and value.get("activeRecovery") is False,
             "Unexpected UE or scenario owner")
        for name in ("amf", "smf", "pcf"):
            need(self._fresh(value.get(name)), "NF observation unavailable")
        gnbs, upfs = value.get("gnbs"), value.get("upfs")
        need(isinstance(gnbs, dict) and set(gnbs) == set(SLICES)
             and isinstance(upfs, dict) and set(upfs) == set(SLICES),
             "Four gNB and UPF observations required")
        for row in list(gnbs.values()) + list(upfs.values()):
            need(self._fresh(row) and isinstance(row.get("podUid"), str) and row["podUid"]
                 and isinstance(row.get("imageDigest"), str) and row["imageDigest"].startswith("sha256:")
                 and isinstance(row.get("bootEpoch"), str) and row["bootEpoch"],
                 "Native pod identity or epoch unavailable")
        policy = value.get("policy")
        need(self._fresh(policy) and isinstance(policy.get("revision"), (str, int))
             and policy["revision"] != ""
             and policy.get("source") == "durable-local-policy-journals/v1"
             and all(policy.get(key) == 0 for key in LOCAL_POLICY_ZERO_KEYS),
             "Local policy ownership is not absent")
        need(policy.get("scope") == "this-service-durable-journals"
             and policy.get("registeredActionsSafe") is True
             and policy.get("roundGroupActions") == 0
             and policy.get("nativeQers") == 0
             and policy.get("serviceGroupQerOwnerState") == "unknown"
             and policy.get("externalPolicyState") == "unknown"
             and policy.get("stateLossRequired") is True,
             "Unknown live policy owner requires explicit state-loss fence")
        self._callback_fenced(value)
        if pcf_reset:
            self._new_pcf_empty(value)
        else:
            need(value["pcf"].get("preResetState") == "unknown",
                 "Pre-reset PCF state must be marked unknown")
        smf = value["smf"]
        need(smf.get("complete") is True and smf.get("sessions") == 0,
             "SMF inventory is nonzero or incomplete")
        for row in upfs.values():
            need(row.get("complete") is True and all(row.get(key) == 0 for key in ZERO_KEYS),
                 "UPF inventory is nonzero or incomplete")

    def _new_pcf_empty(self, value):
        pcf = value["pcf"]
        boot, current = pcf.get("bootAttestation"), pcf.get("currentState")
        need(pcf.get("preResetState") == "reset", "New PCF epoch reset scope unavailable")
        need(self._fresh(boot) and boot.get("source") == "native-pcf-pre-listener-boot/v1"
             and boot.get("podUid") == pcf.get("podUid")
             and boot.get("bootEpoch") == pcf.get("bootEpoch")
             and boot.get("nfInstanceId") == pcf.get("nfInstanceId")
             and isinstance(boot.get("sourceRevision"), str)
             and boot["sourceRevision"].startswith("sha256:")
             and len(boot["sourceRevision"]) == 71
             and type(boot.get("bootObservedAt")) in (int, float)
             and math.isfinite(boot["bootObservedAt"])
             and boot["bootObservedAt"] <= boot["observedAt"] + 1
             and boot.get("preListenerPoolsEmpty") is True
             and boot.get("priorEpochState") == "unknown"
             and all(type(boot.get(key)) is int and boot[key] == 0 for key in
                     ("ueCount", "appSessionCount", "bdtPolicyCount", "amfStatusSubsCount")),
             "New PCF pre-listener boot attestation unavailable")
        pools = current.get("pools") if isinstance(current, dict) else None
        mutations = current.get("mutations") if isinstance(current, dict) else None
        names = {"ue", "appSession", "bdtPolicy", "amfStatusSubs"}
        need(self._fresh(current) and current.get("source") == "native-pcf-quarantine-current/v1"
             and current.get("complete") is True and current.get("atomicSnapshot") is True
             and current.get("podUid") == pcf.get("podUid")
             and current.get("bootEpoch") == pcf.get("bootEpoch")
             and current.get("binarySha256") == boot.get("sourceRevision")
             and current.get("imageDigest") == pcf.get("imageDigest")
             and current.get("quarantineActive") is True and current.get("currentZero") is True
             and isinstance(current.get("gateEpoch"), str)
             and re.fullmatch(r"[0-9a-f]{32}", current["gateEpoch"])
             and isinstance(current.get("templateSha256"), str)
             and re.fullmatch(r"[0-9a-f]{64}", current["templateSha256"])
             and isinstance(current.get("deploymentUid"), str) and current["deploymentUid"]
             and isinstance(current.get("replicaSetUid"), str) and current["replicaSetUid"]
             and isinstance(current.get("rolloutNonce"), str) and current["rolloutNonce"]
             and isinstance(pools, dict) and set(pools) == names
             and all(type(pools[k]) is int and pools[k] == 0 for k in names)
             and isinstance(mutations, dict) and set(mutations) == names
             and all(isinstance(mutations[k], dict)
                     and set(mutations[k]) == {"attemptedStores", "deniedStores",
                                              "attemptedDeletes", "deniedDeletes"}
                     and type(mutations[k].get("attemptedStores")) is int
                     and type(mutations[k].get("deniedStores")) is int
                     and type(mutations[k].get("attemptedDeletes")) is int
                     and type(mutations[k].get("deniedDeletes")) is int
                     and all(v >= 0 for v in mutations[k].values())
                     and mutations[k]["attemptedStores"] == mutations[k]["deniedStores"]
                     and mutations[k]["attemptedDeletes"] == mutations[k]["deniedDeletes"]
                     for k in names)
             and current.get("priorEpochState") == "unknown"
             and current.get("externalPolicyState") == "unknown"
             and current.get("priorEpochExternalNrfState") == "unknown"
             and current.get("nrfRegistrationState") == "disabled-by-quarantine",
             "Current PCF quarantine four-pool inventory unavailable")

    def _callback_fenced(self, value):
        callback = value.get("callback")
        need(self._fresh(callback) and callback.get("source") == "native-callback-current-epoch/v1"
             and callback.get("complete") is True and callback.get("atomicSnapshot") is True
             and isinstance(callback.get("podUid"), str) and callback["podUid"]
             and isinstance(callback.get("bootEpoch"), str) and callback["bootEpoch"]
             and isinstance(callback.get("fenceEpoch"), str) and callback["fenceEpoch"]
             and isinstance(callback.get("pvcUid"), str) and callback["pvcUid"]
             and isinstance(callback.get("pvUid"), str) and callback["pvUid"]
             and isinstance(callback.get("recordsSha256"), str)
             and len(callback["recordsSha256"]) == 64
             and isinstance(callback.get("sourceChecksum"), str)
             and len(callback["sourceChecksum"]) == 64
             and callback.get("sourceConfigMapName") ==
                 "cityverse-af-callback-source-gen263-" + callback["sourceChecksum"][:12]
             and isinstance(callback.get("templateSha256"), str)
             and len(callback["templateSha256"]) == 64
             and all(isinstance(callback.get(key), str) and callback[key] for key in
                     ("deploymentUid", "replicaSetUid", "configMapUid"))
             and callback.get("prePcfState") == "unknown"
             and callback.get("readWriteFence") == "active"
             and all(type(callback.get(key)) is int and callback[key] == 0 for key in
                     ("inFlight", "actions", "receipts", "pending", "unfinished")),
             "Current callback write fence and zero inventory unavailable")

    def _initial(self, value):
        self._common(value)
        need(value["amf"].get("podUid") == AMF_UID and value["amf"].get("nfInstanceId") == AMF_NF,
             "AMF incarnation changed")
        contexts = value["amf"].get("contexts")
        need(isinstance(contexts, list) and len(contexts) == 2
             and {row.get("supi") for row in contexts if isinstance(row, dict)} == SUPIS,
             "Unexpected AMF UE context")
        for row in contexts:
            need((row.get("amfUeNgapId"), row.get("ranUeNgapId")) == AMF_CONTEXTS[row["supi"]]
                 and row.get("pduSessions") == 0, "AMF context identity or PDU changed")
        need(value["smf"].get("podUid") == SMF_UID and value["smf"].get("bootEpoch") == SMF_EPOCH
             and value["pcf"].get("podUid") == PCF_UID
             and value["upfs"]["v2x"].get("podUid") == V2X_UPF_UID,
             "SMF, PCF or UPF incarnation changed")
        for name, row in value["gnbs"].items():
            need(row.get("supis") == (sorted(SUPIS) if name == "v2x" else []),
                 "Unexpected gNB UE ownership")
        need(value["gnbs"]["v2x"].get("podUid") == V2X_UID
             and value["gnbs"]["v2x"].get("imageDigest") == V2X_IMAGE,
             "V2X gNB incarnation changed")

    @staticmethod
    def _identities(value):
        return {name: {key: deepcopy(row.get(key)) for key in
                       (("podUid", "imageDigest", "bootEpoch", "nfInstanceId", "fenceEpoch")
                        if name == "callback" else
                        ("podUid", "imageDigest", "bootEpoch", "nfInstanceId"))}
                for name, row in (("amf", value["amf"]), ("smf", value["smf"]),
                                  ("pcf", value["pcf"]), ("callback", value["callback"]),
                                  *(("gnb-" + n, row) for n, row in value["gnbs"].items()),
                                  *(("upf-" + n, row) for n, row in value["upfs"].items()))}

    def _observe_fenced(self, previous, changing=None):
        expected = {name: row["podUid"] for name, row in self._identities(previous).items()}
        return self.observer.observe(expected_pod_uids=expected, changing=changing)

    def _commissioning_receipt(self, observed):
        ledger = getattr(self, "callback_commissioning", None)
        record = ledger.read() if ledger is not None else None
        need(isinstance(record, dict) and record.get("phase") == "completed",
             "Independent callback-first commissioning receipt unavailable")
        intent, receipt = record.get("intent"), record.get("receipt")
        candidate = intent.get("reviewedCandidate") if isinstance(intent, dict) else None
        ack = receipt.get("rolloutAck") if isinstance(receipt, dict) else None
        need(isinstance(intent, dict) and isinstance(receipt, dict)
             and isinstance(candidate, dict) and isinstance(ack, dict)
             and intent.get("schemaVersion") == "cityverse.gen263-callback-first-intent/v1"
             and receipt.get("schemaVersion") == "cityverse.gen263-callback-first-receipt/v1"
             and intent.get("generation") == receipt.get("generation") == GENERATION
             and intent.get("clusterUid") == self.cluster_uid
             and intent.get("oldCallbackState") == receipt.get("oldCallbackState") == "unknown"
             and intent.get("oldInFlight") == receipt.get("oldInFlight") == "unknown"
             and intent.get("newEpochZeroScope") == receipt.get("newEpochZeroScope") == "new-process-only"
             and intent.get("prePcfState") == receipt.get("prePcfState") == "unknown"
             and intent.get("rolloutAuthorized") is False
             and receipt.get("rolloutAuthorized") is False
             and record.get("intentSha256") == digest(intent)
             and intent.get("reviewedCandidateSha256") == digest(candidate)
             and intent.get("reviewedTemplateSha256") == candidate.get("targetTemplateSha256")
             and intent.get("targetSourceChecksum") == candidate.get("targetSourceChecksum")
             and receipt.get("rolloutAckSha256") == digest(ack)
             and ack.get("schemaVersion") == "cityverse.callback-first-rollout-ack/v1"
             and ack.get("accepted") is True
             and ack.get("intentSha256") == record["intentSha256"]
             and receipt.get("intentSha256") == record["intentSha256"],
             "Independent callback-first commissioning lineage invalid")
        callback = observed["callback"]
        prior = intent.get("identities", {}).get("callback", {})
        need(receipt.get("newPodUid") == callback["podUid"]
             and prior.get("podUid") != callback["podUid"]
             and receipt.get("newBootEpoch") == callback["bootEpoch"]
             and receipt.get("fenceEpoch") == callback["fenceEpoch"]
             and receipt.get("pvcUid") == intent.get("pvcUid") == callback["pvcUid"]
             and receipt.get("pvUid") == intent.get("pvUid") == callback["pvUid"]
             and receipt.get("journalSha256") == intent.get("oldJournalSha256") == callback["recordsSha256"]
             and receipt.get("sourceChecksum") == intent.get("targetSourceChecksum") == callback["sourceChecksum"]
             and receipt.get("templateSha256") == intent.get("reviewedTemplateSha256") == callback["templateSha256"]
             and receipt.get("deploymentUid") == callback["deploymentUid"]
             and receipt.get("replicaSetUid") == callback["replicaSetUid"]
             and receipt.get("configMapUid") == callback["configMapUid"]
             and receipt.get("sourceConfigMapName") ==
                 intent.get("reviewedCandidate", {}).get("candidateConfigMapName") ==
                 callback["sourceConfigMapName"]
             and receipt.get("configMapUid") !=
                 intent.get("reviewedCandidate", {}).get("configMapUid")
             and receipt.get("replicaSetUid") !=
                 intent.get("reviewedCandidate", {}).get("oldReplicaSetUid")
             and intent.get("policyRevision") == observed["policy"]["revision"]
             and intent.get("identities", {}).get("pcf", {}).get("podUid") == observed["pcf"]["podUid"],
             "Callback-first commissioned Pod or storage lineage drifted")
        return digest(record)

    def _registry_provenance(self, candidate):
        receipt = candidate.get("registryProvenance") if isinstance(candidate, dict) else None
        need(isinstance(receipt, dict) and set(receipt) == {
                 "schemaVersion", "registry", "repository", "reference", "manifestDigest",
                 "fetchedManifestSha256", "fetchedAt", "manifestMediaType", "fetchTransport",
                 "localOciManifestDigest", "sourceCommit", "sourcePatchSha256",
                 "binarySha256", "reviewedTemplateSha256", "reviewedSigner",
                 "reviewedPayloadSha256"},
             "Reviewed PCF registry distribution provenance unavailable")
        payload = {key: value for key, value in receipt.items() if key != "reviewedPayloadSha256"}
        target = candidate["targetImageDigest"]
        need(receipt["schemaVersion"] == "cityverse.pcf-registry-distribution/v1"
             and receipt["registry"] == "registry-1.docker.io"
             and receipt["repository"] == "docker.io/cityverse/pcf"
             and receipt["reference"] == "docker.io/cityverse/pcf@" + target
             and receipt["manifestDigest"] == target
             and receipt["fetchedManifestSha256"] == target
             and receipt["manifestMediaType"] == "application/vnd.oci.image.manifest.v1+json"
             and receipt["fetchTransport"] == "https"
             and receipt["localOciManifestDigest"] ==
                 "sha256:88a07a99ee88e5ed5f7830f4e4e605787acc67a8ca08f6d695e04153828163c2"
             and receipt["sourceCommit"] == "df6c0daacbc7fe5f610f19665e169f013eb05721"
             and receipt["sourcePatchSha256"] ==
                 "7fae0b8b6d8d38bb80452af03146bd4875ea5ce501196b3d17198018ea213fdf"
             and receipt["binarySha256"] == candidate["binarySha256"]
             and receipt["reviewedTemplateSha256"] == candidate["reviewedTemplateSha256"]
             and isinstance(receipt["reviewedSigner"], str) and receipt["reviewedSigner"]
             and receipt["reviewedPayloadSha256"] == digest(payload)
             and type(receipt["fetchedAt"]) in (int, float)
             and math.isfinite(receipt["fetchedAt"])
             and -1 <= self.clock() - receipt["fetchedAt"] <= 300
             and isinstance(self.reviewed_registry_provenance_sha256, str)
             and re.fullmatch(r"[0-9a-f]{64}", self.reviewed_registry_provenance_sha256)
             and digest(receipt) == self.reviewed_registry_provenance_sha256,
             "Reviewed PCF registry distribution provenance unavailable")
        return self.reviewed_registry_provenance_sha256

    def plan(self, generation=GENERATION):
        self._failure_pin()
        revision = self.store.exceptional_revision()
        need(generation == GENERATION and revision is not None and revision["generation"] == GENERATION,
             "Exact failed generation required")
        current = self.store.current()
        result = revision["result"]
        need(current["desired"] == dict.fromkeys(SLICES, 125)
             and all(result.get(key) == expected for key, expected in
                     (("generation", 263), ("requested", 500), ("registered", 500),
                      ("pduEstablished", 498), ("trafficVerified", 498)))
             and result.get("status") == "establishing_pdu" and not result.get("exceptionalRecovery"),
             "Original 500/498 PDU failure changed")
        observed = self.observer.observe()
        self._initial(observed)
        commissioning_sha = self._commissioning_receipt(observed)
        candidate = self.reviewed_pcf_candidate
        need(isinstance(candidate, dict) and set(candidate) == {
                 "schemaVersion", "clusterContext", "namespace", "targetImageDigest",
                 "reviewedTemplateSha256", "binarySha256", "registryProvenance",
                 "rolloutAuthorized"}
             and candidate.get("schemaVersion") == "cityverse.gen263-pcf-quarantine-candidate/v1"
             and candidate.get("clusterContext") == "cityverse-kubeadm-lab"
             and candidate.get("namespace") == "free5gc-onprem"
             and isinstance(candidate.get("targetImageDigest"), str)
             and re.fullmatch(r"sha256:[0-9a-f]{64}", candidate["targetImageDigest"])
             and candidate["targetImageDigest"] != observed["pcf"]["imageDigest"]
             and isinstance(candidate.get("reviewedTemplateSha256"), str)
             and re.fullmatch(r"[0-9a-f]{64}", candidate["reviewedTemplateSha256"])
             and candidate.get("binarySha256") ==
                 "sha256:47e72bbda1c3312537162deb42a08337a047da113412bd80981ce1e14c899299"
             and candidate.get("rolloutAuthorized") is False,
             "Reviewed PCF quarantine registry image and template unavailable")
        provenance_sha = self._registry_provenance(candidate)
        plan = {"schemaVersion": "cityverse.gen263-exceptional-state-loss-plan/v1", "generation": GENERATION,
                "ledgerStatusSha256": revision["statusSha256"],
                "originalFailureSha256": self.original_failure_sha256,
                "clusterUid": self.cluster_uid, "observedAt": self.clock(),
                "initialObservationSha256": digest(observed),
                "initialObservation": deepcopy(observed), "identities": self._identities(observed),
                "policyRevision": observed["policy"]["revision"],
                "callbackCommissioningSha256": commissioning_sha,
                "reviewedPcfCandidate": deepcopy(candidate),
                "reviewedPcfCandidateSha256": digest(candidate),
                "reviewedRegistryProvenanceSha256": provenance_sha,
                "supis": sorted(SUPIS), "actions": ["pcf_rollout", "amf_rollout", "v2x_gnb_rollout"],
                "prePcfState": "unknown", "recoveryMode": "exceptional-state-loss",
                "originalCounters": {key: result[key] for key in
                    ("requested", "registered", "pduEstablished", "trafficVerified")}}
        plan_hash = digest(plan)
        self._plans[plan_hash] = deepcopy(plan)
        return {**plan, "planSha256": plan_hash}

    def _phase(self, plan_hash, before, after, receipt):
        self.store.exceptional_step(generation=GENERATION, plan_sha256=plan_hash,
                                    expected_phase=before, phase=after, receipt=receipt)

    def _zero(self, value, previous):
        self._common(value, pcf_reset=True)
        need(value["amf"].get("contexts") == []
             and all(row.get("supis") == [] for row in value["gnbs"].values()),
             "Native UE contexts remain")
        need(self._identities(value) == self._identities(previous),
             "Native identity changed during zero stability window")

    @contextmanager
    def _controller_fence(self):
        """A running UEController owns this OS byte lock for its whole lifetime."""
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
            raise EvidenceUnavailable("UE controller still owns the generation") from None
        try:
            yield
        finally:
            handle.close()

    def execute(self, plan_hash):
        """One shot. Unknown rollout result remains fenced for manual reconciliation."""
        with self._controller_fence():
            return self._execute_locked(plan_hash)

    def _execute_locked(self, plan_hash):
        plan = self._plans.get(plan_hash)
        self._failure_pin()
        need(plan is not None and digest(plan) == plan_hash,
             "Reviewed plan hash unavailable")
        need(isinstance(self.reviewed_pcf_candidate, dict)
             and plan.get("reviewedPcfCandidateSha256") == digest(self.reviewed_pcf_candidate)
             and plan.get("reviewedPcfCandidate") == self.reviewed_pcf_candidate,
             "Reviewed PCF quarantine candidate changed")
        need(plan.get("reviewedRegistryProvenanceSha256") ==
             self._registry_provenance(self.reviewed_pcf_candidate),
             "Reviewed PCF registry distribution provenance changed")
        need(callable(self.authorizer) and self.authorizer(deepcopy(plan)) is True
             and self.rollout is not None and callable(self.waiter),
             "Separate operator authority or reviewed ports unavailable")
        observed = self.observer.observe()
        self._initial(observed)
        revision = self.store.exceptional_revision()
        need(revision is not None and revision["generation"] == GENERATION
             and revision["statusSha256"] == plan["ledgerStatusSha256"]
             and self._identities(observed) == plan["identities"]
             and observed["policy"]["revision"] == plan["policyRevision"],
             "Plan ledger or native identity was superseded")
        need(self._commissioning_receipt(observed) == plan["callbackCommissioningSha256"],
             "Callback-first commissioning receipt changed")
        self.store.reserve_exceptional(generation=GENERATION,
            status_sha256=plan["ledgerStatusSha256"], plan_sha256=plan_hash,
            record={"plan": plan, "receipts": [], "originalFailureSha256": self.original_failure_sha256})
        phase = "reserved"
        previous = observed
        for kind, key in (("pcf_rollout", "pcf"), ("amf_rollout", "amf"),
                          ("v2x_gnb_rollout", "gnb-v2x")):
            before = self._observe_fenced(previous)
            self._common(before, pcf_reset=kind != "pcf_rollout")
            need(self.store.exceptional_revision()["statusSha256"] == plan["ledgerStatusSha256"],
                 "Ledger changed before exceptional action")
            prior = self._identities(before)
            need(prior == self._identities(previous)
                 and before["policy"]["revision"] == plan["policyRevision"],
                 "Native or policy fence changed before action")
            need(before["amf"].get("contexts") == ([] if kind == "v2x_gnb_rollout"
                                                   else previous["amf"].get("contexts"))
                 and before["gnbs"]["v2x"].get("supis") == sorted(SUPIS)
                 and all(row.get("supis") == [] for name, row in before["gnbs"].items()
                         if name != "v2x"),
                 "Exceptional action did not preserve isolated contexts")
            intent = {"kind": kind, "phase": "intent", "at": self.clock(),
                      "beforeSha256": digest(before), "beforeObservation": deepcopy(before),
                      "oldPodUid": prior[key]["podUid"],
                      "oldBootEpoch": prior[key]["bootEpoch"],
                      "expectedImageDigest": prior[key]["imageDigest"]}
            if kind == "pcf_rollout":
                intent.update(targetImageDigest=plan["reviewedPcfCandidate"]["targetImageDigest"],
                              reviewedTemplateSha256=plan["reviewedPcfCandidate"]["reviewedTemplateSha256"],
                              registryProvenanceSha256=plan["reviewedRegistryProvenanceSha256"])
            self._phase(plan_hash, phase, kind + "_intent", intent)
            phase = kind + "_intent"
            try:
                ack = self.rollout.execute(kind, deepcopy(intent))
                need(isinstance(ack, dict) and ack.get("accepted") is True,
                     "Exceptional rollout acknowledgement unavailable")
                after = self._observe_fenced(before, changing=key)
                self._common(after, pcf_reset=True)
                identities = self._identities(after)
                expected_image = (plan["reviewedPcfCandidate"]["targetImageDigest"]
                                  if kind == "pcf_rollout" else prior[key]["imageDigest"])
                need(identities[key]["podUid"] != prior[key]["podUid"]
                     and identities[key]["bootEpoch"] != prior[key]["bootEpoch"]
                     and identities[key]["imageDigest"] == expected_image
                     and all(identities[name] == prior[name] for name in prior if name != key)
                     and after["policy"]["revision"] == plan["policyRevision"],
                     "Exceptional rollout changed an unrelated NF")
                if kind == "pcf_rollout":
                    current = after["pcf"]["currentState"]
                    need(ack.get("kind") == kind
                         and ack.get("oldPodUid") == prior[key]["podUid"]
                         and ack.get("newPodUid") == after["pcf"]["podUid"]
                         and ack.get("newBootEpoch") ==
                             after["pcf"]["bootAttestation"]["bootEpoch"]
                         and ack.get("newImageDigest") == expected_image
                         and ack.get("deploymentUid") == current.get("deploymentUid")
                         and ack.get("rolloutNonce") == current.get("rolloutNonce")
                         and current.get("templateSha256") ==
                             plan["reviewedPcfCandidate"]["reviewedTemplateSha256"]
                         and current.get("binarySha256") ==
                             plan["reviewedPcfCandidate"]["binarySha256"],
                         "PCF quarantine rollout acknowledgement or template drifted")
                need(after["amf"].get("contexts") == ([] if kind != "pcf_rollout"
                                                     else before["amf"].get("contexts"))
                     and (after["gnbs"]["v2x"].get("supis") == []
                          if kind == "v2x_gnb_rollout" else
                          after["gnbs"]["v2x"].get("supis") == sorted(SUPIS)),
                     "Exceptional context readback incomplete")
                result = {"kind": kind, "phase": "result", "at": self.clock(),
                          "accepted": True, "oldPodUid": prior[key]["podUid"],
                          "oldBootEpoch": prior[key]["bootEpoch"],
                          "newPodUid": identities[key]["podUid"],
                          "newBootEpoch": identities[key]["bootEpoch"],
                          "newImageDigest": identities[key]["imageDigest"],
                          "newNfInstanceId": identities[key]["nfInstanceId"],
                          "afterSha256": digest(after), "afterObservation": deepcopy(after)}
                self._phase(plan_hash, phase, kind + "_done", result)
                phase = kind + "_done"
                previous = after
            except Exception:
                self._phase(plan_hash, phase, "blocked", {"kind": kind, "phase": "unknown",
                    "at": self.clock(), "outcomeUnknown": True})
                raise EvidenceUnavailable("Exceptional rollout outcome requires operator reconciliation") from None
        try:
            first = self._observe_fenced(after)
            self._zero(first, after)
            self.waiter(60)
            second = self._observe_fenced(first)
            self._zero(second, first)
            need(second["observedAt"] - first["observedAt"] >= 60,
                 "Stable native zero interval is incomplete")
        except Exception:
            self._phase(plan_hash, phase, "blocked", {"kind": "zero_readback",
                "phase": "unknown", "at": self.clock(), "outcomeUnknown": True})
            raise EvidenceUnavailable("Exceptional native zero requires operator reconciliation") from None
        proof = {"schemaVersion": "cityverse.gen263-exceptional-state-loss-zero/v1",
                 "source": "native-fresh-zero+pcf-new-epoch+callback-current-epoch",
                 "observedAt": second["observedAt"], "stabilitySeconds": second["observedAt"] - first["observedAt"],
                 "firstSha256": digest(first), "secondSha256": digest(second),
                 "firstObservation": deepcopy(first), "secondObservation": deepcopy(second)}
        self._phase(plan_hash, phase, "zero_verified", {"kind": "zero_readback", "phase": "result",
            "at": self.clock(), "proof": proof})
        return self.store.exceptional_complete(generation=GENERATION, plan_sha256=plan_hash, proof=proof)
