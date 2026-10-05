"""One-shot callback-first CAS rollout port; never invoked by read-only preflight.

The separate commissioning journal must be durably `attempted` before this
port makes its first Kubernetes call. An ambiguous result is never retried.
"""
from __future__ import annotations

from copy import deepcopy
import hashlib
import json
from pathlib import Path
import re
import subprocess
import threading
import time

from backend.onprem.runtime.exceptional_recovery import digest
from backend.onprem.runtime.gen263_read_only import (
    CALLBACK_CLAIM, CALLBACK_FENCE_SCRIPT, CALLBACK_JOURNAL_SCRIPT,
    Gen263ReadOnlyObserver, NAMESPACE, callback_pod_inventory,
)
from backend.onprem.runtime.ue import EvidenceUnavailable


IMAGE = re.compile(r"docker\.io/cityverse/af-callback-deps@(sha256:[0-9a-f]{64})\Z")
SOURCE_KEYS = {"onprem__policy__policy_callback.py", "onprem__api__policy_callback_asgi.py"}
POD_UID_ENV = {"name": "CITYVERSE_AF_POD_UID", "valueFrom": {
    "fieldRef": {"fieldPath": "metadata.uid"}}}
FENCE_ENV = {"name": "CITYVERSE_AF_RECOVERY_FENCE", "value": "1"}
SOURCE_ANNOTATION = "checksum/callback-source"


def source_sha(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()


class _ReadOnlyCallbackTransport:
    def __init__(self, port):
        self.port = port

    def get(self, *args):
        return self.port._call(*args)

    def read_callback_lineage(self):
        return (self.get("get", "pvc", CALLBACK_CLAIM, "-o", "json"),
                self.get("get", "pv", CALLBACK_CLAIM, "-o", "json"))

    def _exec_json(self, pod, script):
        return self.port._call("exec", pod, "-c", "callback", "--", "python", "-c", script)

    def read_callback_journal(self, pod):
        return self._exec_json(pod, CALLBACK_JOURNAL_SCRIPT)

    def read_callback_fence_receipt(self, pod):
        return self._exec_json(pod, CALLBACK_FENCE_SCRIPT)


class CallbackFirstRolloutPort:
    def __init__(self, *, kubeconfig, commissioning, reviewed_template,
                 reviewed_configmap_data, reviewed_candidate, runner=subprocess.run,
                 clock=time.monotonic, wall_clock=time.time, sleep=time.sleep,
                 timeout_seconds=120):
        self.kubeconfig = Path(kubeconfig).resolve(strict=True)
        if not self.kubeconfig.is_file():
            raise EvidenceUnavailable("Explicit callback rollout kubeconfig required")
        self.commissioning = commissioning
        self.template = deepcopy(reviewed_template)
        self.data = deepcopy(reviewed_configmap_data)
        self.candidate = deepcopy(reviewed_candidate)
        self.runner = runner
        self.clock, self.wall_clock, self.sleep = clock, wall_clock, sleep
        self.timeout = timeout_seconds
        self._attempted = False
        self._lock = threading.Lock()
        if (not isinstance(self.data, dict) or set(self.data) != SOURCE_KEYS
                or not all(isinstance(v, str) for v in self.data.values())
                or not isinstance(self.template, dict)
                or not isinstance(self.candidate, dict)
                or self.candidate.get("schemaVersion") != "cityverse.callback-rollout-candidate/v1"
                or self.candidate.get("clusterContext") != "cityverse-kubeadm-lab"
                or self.candidate.get("namespace") != NAMESPACE
                or self.candidate.get("targetSourceChecksum") != source_sha(self.data)
                or self.candidate.get("candidateConfigMapName") !=
                   CALLBACK_CLAIM + "-source-gen263-" + source_sha(self.data)[:12]
                or self.candidate.get("targetTemplateSha256") != digest(self.template)
                or type(timeout_seconds) not in (int, float) or not 0 < timeout_seconds <= 300):
            raise EvidenceUnavailable("Reviewed callback candidate unavailable")

    def _call(self, *args, timeout=15, input_data=None):
        command = ["kubectl", "--kubeconfig", str(self.kubeconfig),
                   "--context", "cityverse-kubeadm-lab", "--namespace", NAMESPACE, *args]
        try:
            result = self.runner(command, text=True, capture_output=True,
                                 timeout=timeout, check=False, input=input_data)
        except (OSError, subprocess.TimeoutExpired):
            raise EvidenceUnavailable("Callback rollout Kubernetes result unavailable") from None
        if result.returncode or len(result.stdout.encode()) > 1024 * 1024:
            raise EvidenceUnavailable("Callback rollout Kubernetes result unavailable")
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise EvidenceUnavailable("Callback rollout Kubernetes result malformed") from None

    def _pod(self):
        deployment = self._call("get", "deployment", CALLBACK_CLAIM, "-o", "json")
        dep_uid = deployment.get("metadata", {}).get("uid")
        items = self._call("get", "pods", "-o", "json").get("items")
        replicas = self._call("get", "replicasets", "-o", "json").get("items")
        matches = callback_pod_inventory(items, replicas, dep_uid,
                                         prior_uid=self.candidate.get("oldPodUid"))
        if len(matches) != 1:
            raise EvidenceUnavailable("Callback Pod missing or overlapping")
        return matches[0]

    def _workload(self, pod):
        transport = _ReadOnlyCallbackTransport(self)
        observer = object.__new__(Gen263ReadOnlyObserver)
        observer.transport = transport
        observer.clock = self.wall_clock
        checksum = pod.get("metadata", {}).get("annotations", {}).get(SOURCE_ANNOTATION)
        if not isinstance(checksum, str) or not re.fullmatch(r"[0-9a-f]{64}", checksum):
            raise EvidenceUnavailable("Callback Pod source checksum unavailable")
        return observer._callback_workload_lineage(pod, checksum)

    def _storage(self):
        pvc = self._call("get", "pvc", CALLBACK_CLAIM, "-o", "json")
        pv = self._call("get", "pv", CALLBACK_CLAIM, "-o", "json")
        pm, vm = pvc.get("metadata", {}), pv.get("metadata", {})
        if (pm.get("name") != CALLBACK_CLAIM or pm.get("namespace") != NAMESPACE
                or not pm.get("uid") or pvc.get("status", {}).get("phase") != "Bound"
                or pvc.get("spec", {}).get("volumeName") != CALLBACK_CLAIM
                or vm.get("name") != CALLBACK_CLAIM or not vm.get("uid")
                or pv.get("status", {}).get("phase") != "Bound"
                or pv.get("spec", {}).get("claimRef", {}).get("uid") != pm["uid"]
                or pv.get("spec", {}).get("local", {}).get("path") != "/var/lib/cityverse-af-callback"
                or pv.get("spec", {}).get("persistentVolumeReclaimPolicy") != "Retain"):
            raise EvidenceUnavailable("Callback PVC/PV lineage unavailable")
        return {"pvcUid": pm["uid"], "pvUid": vm["uid"]}

    def inspect(self):
        """Read-only current owner/config/storage summary for candidate review."""
        pod = self._pod()
        workload = self._workload(pod)
        storage = self._storage()
        deployment = self._call("get", "deployment", CALLBACK_CLAIM, "-o", "json")
        configmap = self._call("get", "configmap", CALLBACK_CLAIM + "-source", "-o", "json")
        status = pod.get("status", {}).get("containerStatuses", [])
        if (len(status) != 1 or status[0].get("name") != "callback"
                or status[0].get("ready") is not True
                or pod.get("status", {}).get("phase") != "Running"
                or pod.get("metadata", {}).get("deletionTimestamp")):
            raise EvidenceUnavailable("Callback Pod readiness unavailable")
        image = status[0].get("imageID", "")
        match = IMAGE.fullmatch(image)
        epoch = status[0].get("state", {}).get("running", {}).get("startedAt")
        if not match or not isinstance(epoch, str) or not epoch:
            raise EvidenceUnavailable("Callback Pod image or epoch unavailable")
        dm, cm = deployment.get("metadata", {}), configmap.get("metadata", {})
        if (dm.get("uid") != workload["deploymentUid"]
                or dm.get("generation") != workload["deploymentGeneration"]
                or cm.get("uid") != workload["configMapUid"]
                or not dm.get("resourceVersion") or not cm.get("resourceVersion")):
            raise EvidenceUnavailable("Callback workload changed during inspection")
        return {**workload, **storage, "oldPodUid": pod["metadata"]["uid"],
                "oldPodBootEpoch": epoch, "targetImageDigest": match.group(1),
                "oldSourceChecksum": pod["metadata"]["annotations"][SOURCE_ANNOTATION],
                "oldTemplateSha256": workload["templateSha256"],
                "deploymentResourceVersion": dm["resourceVersion"],
                "configMapResourceVersion": cm["resourceVersion"]}

    def _transition(self, old_template):
        expected = deepcopy(old_template)
        old_rows = expected.get("spec", {}).get("containers", [])
        new_rows = self.template.get("spec", {}).get("containers", [])
        if len(old_rows) != 1 or len(new_rows) != 1 or old_rows[0].get("name") != "callback":
            raise EvidenceUnavailable("Callback candidate container ambiguous")
        old = old_rows[0]
        if (old.get("image") != new_rows[0].get("image")
                or IMAGE.fullmatch(old.get("image", "")) is None
                or any(row.get("name") in {"CITYVERSE_AF_RECOVERY_FENCE", "CITYVERSE_AF_POD_UID"}
                       for row in old.get("env", []))):
            raise EvidenceUnavailable("Callback candidate image or old fence changed")
        expected["metadata"]["annotations"][SOURCE_ANNOTATION] = self.candidate["targetSourceChecksum"]
        source_volumes = [v for v in expected["spec"].get("volumes", []) if v.get("name") == "source"]
        if (len(source_volumes) != 1
                or source_volumes[0].get("configMap", {}).get("name") != CALLBACK_CLAIM + "-source"):
            raise EvidenceUnavailable("Old callback source volume changed")
        source_volumes[0]["configMap"]["name"] = self.candidate["candidateConfigMapName"]
        old["env"] = old.get("env", []) + [FENCE_ENV, POD_UID_ENV]
        old["readinessProbe"] = new_rows[0].get("readinessProbe")
        if expected != self.template:
            raise EvidenceUnavailable("Callback candidate differs from reviewed minimal transition")

    def execute(self, intent_sha):
        with self._lock:
            if self._attempted:
                raise EvidenceUnavailable("Callback rollout port already attempted")
            self._attempted = True  # Set before all API calls, including ambiguous reads.
        record = self.commissioning.read()
        intent = record.get("intent") if isinstance(record, dict) else None
        if (not isinstance(intent, dict) or record.get("phase") != "attempted"
                or record.get("intentSha256") != intent_sha
                or digest(intent) != intent_sha
                or intent.get("reviewedCandidateSha256") != digest(self.candidate)
                or intent.get("reviewedCandidate") != self.candidate
                or intent.get("reviewedTemplateSha256") != digest(self.template)
                or intent.get("targetSourceChecksum") != source_sha(self.data)):
            raise EvidenceUnavailable("Durable callback-first attempted intent unavailable")
        before = self.inspect()
        for key in ("deploymentUid", "deploymentResourceVersion", "deploymentGeneration",
                    "oldReplicaSetUid", "oldPodUid", "oldPodBootEpoch", "configMapUid",
                    "configMapResourceVersion", "oldSourceChecksum", "oldTemplateSha256",
                    "targetImageDigest", "pvcUid", "pvUid"):
            observed = before["replicaSetUid"] if key == "oldReplicaSetUid" else before.get(key)
            if observed != self.candidate.get(key):
                raise EvidenceUnavailable("Callback reviewed old lineage drifted")
        if (intent.get("identities", {}).get("callback", {}).get("podUid") != before["oldPodUid"]
                or intent.get("pvcUid") != before["pvcUid"]
                or intent.get("pvUid") != before["pvUid"]):
            raise EvidenceUnavailable("Callback attempted intent storage or Pod drifted")
        deployment = self._call("get", "deployment", CALLBACK_CLAIM, "-o", "json")
        configmap = self._call("get", "configmap", CALLBACK_CLAIM + "-source", "-o", "json")
        old_template = deployment.get("spec", {}).get("template")
        if (deployment.get("metadata", {}).get("uid") != before["deploymentUid"]
                or deployment.get("metadata", {}).get("resourceVersion") != before["deploymentResourceVersion"]
                or configmap.get("metadata", {}).get("uid") != before["configMapUid"]
                or configmap.get("metadata", {}).get("resourceVersion") != before["configMapResourceVersion"]
                or digest(old_template) != before["oldTemplateSha256"]
                or source_sha(configmap.get("data")) != before["oldSourceChecksum"]):
            raise EvidenceUnavailable("Callback Deployment or ConfigMap drifted before CAS")
        self._transition(old_template)
        new_cm = {"apiVersion": "v1", "kind": "ConfigMap",
                  "metadata": {"name": self.candidate["candidateConfigMapName"],
                               "namespace": NAMESPACE, "labels": {
                                   "app.kubernetes.io/name": "cityverse-af-callback",
                                   "app.kubernetes.io/part-of": "cityverse",
                                   "cityverse.io/runtime": "kubeadm"}},
                  "immutable": True, "data": self.data}
        changed_cm = self._call("create", "-f", "-", "-o", "json",
                                input_data=json.dumps(new_cm, separators=(",", ":")))
        new_cm_meta = changed_cm.get("metadata", {})
        if (new_cm_meta.get("name") != self.candidate["candidateConfigMapName"]
                or new_cm_meta.get("namespace") != NAMESPACE
                or not new_cm_meta.get("uid") or new_cm_meta["uid"] == before["configMapUid"]
                or changed_cm.get("immutable") is not True
                or changed_cm.get("data") != self.data):
            raise EvidenceUnavailable("New immutable callback ConfigMap acknowledgement ambiguous")
        dep_patch = [{"op": "test", "path": "/metadata/uid", "value": before["deploymentUid"]},
                     {"op": "test", "path": "/metadata/resourceVersion", "value": before["deploymentResourceVersion"]},
                     {"op": "test", "path": "/metadata/generation", "value": before["deploymentGeneration"]},
                     {"op": "test", "path": "/spec/template", "value": old_template},
                     {"op": "replace", "path": "/spec/template", "value": self.template}]
        changed_dep = self._call("patch", "deployment", CALLBACK_CLAIM, "--type=json",
                                 "-p", json.dumps(dep_patch, separators=(",", ":")), "-o", "json")
        if (changed_dep.get("metadata", {}).get("uid") != before["deploymentUid"]
                or changed_dep.get("metadata", {}).get("resourceVersion") == before["deploymentResourceVersion"]
                or changed_dep.get("metadata", {}).get("generation") != before["deploymentGeneration"] + 1
                or changed_dep.get("spec", {}).get("template") != self.template):
            raise EvidenceUnavailable("Callback Deployment CAS acknowledgement ambiguous")
        return self._wait(before, intent_sha, new_cm_meta["uid"])

    def _wait(self, before, intent_sha, new_cm_uid):
        deadline = self.clock() + self.timeout
        while self.clock() < deadline:
            deployment = self._call("get", "deployment", CALLBACK_CLAIM, "-o", "json")
            meta, spec, status = (deployment.get("metadata", {}), deployment.get("spec", {}),
                                  deployment.get("status", {}))
            if (meta.get("uid") != before["deploymentUid"]
                    or meta.get("generation") != before["deploymentGeneration"] + 1
                    or spec.get("strategy") != {"type": "Recreate"}
                    or spec.get("replicas") != 1 or spec.get("template") != self.template):
                raise EvidenceUnavailable("Callback Deployment drifted after CAS")
            pods = self._call("get", "pods", "-o", "json").get("items")
            replicas = self._call("get", "replicasets", "-o", "json").get("items")
            matches = callback_pod_inventory(pods, replicas, before["deploymentUid"],
                                             prior_uid=before["oldPodUid"])
            if len(matches) > 1:
                raise EvidenceUnavailable("Callback Recreate overlap or Pod inventory unavailable")
            ready = (status.get("observedGeneration") == meta["generation"]
                     and all(type(status.get(key)) is int and status[key] == 1 for key in
                             ("replicas", "readyReplicas", "updatedReplicas", "availableReplicas")))
            if (len(matches) == 1 and ready
                    and matches[0].get("metadata", {}).get("uid") != before["oldPodUid"]):
                pod = matches[0]
                rows = pod.get("status", {}).get("containerStatuses", [])
                if (len(rows) != 1 or rows[0].get("name") != "callback"
                        or rows[0].get("ready") is not True
                        or rows[0].get("imageID") !=
                           "docker.io/cityverse/af-callback-deps@" + before["targetImageDigest"]
                        or pod.get("status", {}).get("phase") != "Running"):
                    raise EvidenceUnavailable("New callback Pod identity or readiness unavailable")
                epoch = rows[0].get("state", {}).get("running", {}).get("startedAt")
                if not isinstance(epoch, str) or not epoch or epoch == before["oldPodBootEpoch"]:
                    raise EvidenceUnavailable("New callback Pod epoch unavailable")
                workload = self._workload(pod)
                if (workload["deploymentUid"] != before["deploymentUid"]
                        or workload["replicaSetUid"] == before["replicaSetUid"]
                        or workload["configMapUid"] != new_cm_uid
                        or workload["sourceConfigMapName"] != self.candidate["candidateConfigMapName"]
                        or workload["templateSha256"] != self.candidate["targetTemplateSha256"]
                        or self._storage() != {key: before[key] for key in ("pvcUid", "pvUid")}):
                    raise EvidenceUnavailable("New callback owner or storage lineage unavailable")
                adapter = _ReadOnlyCallbackTransport(self)
                observer = object.__new__(Gen263ReadOnlyObserver)
                observer.transport, observer.clock = adapter, self.wall_clock
                callback = observer._callback_source([pod], {"callback": {
                    "pod": pod["metadata"]["name"], "podUid": pod["metadata"]["uid"],
                    "imageDigest": before["targetImageDigest"], "containerStartedAt": epoch}})
                if (callback.get("source") != "native-callback-current-epoch/v1"
                        or callback.get("readWriteFence") != "active"
                        or callback.get("templateSha256") != self.candidate["targetTemplateSha256"]
                        or callback.get("sourceChecksum") != self.candidate["targetSourceChecksum"]
                        or any(callback.get(key) != 0 for key in
                               ("inFlight", "actions", "receipts", "pending", "unfinished"))):
                    raise EvidenceUnavailable("New callback fence receipt unavailable")
                final_pods = self._call("get", "pods", "-o", "json").get("items")
                final_replicas = self._call("get", "replicasets", "-o", "json").get("items")
                final_matches = callback_pod_inventory(
                    final_pods, final_replicas, before["deploymentUid"],
                    prior_uid=before["oldPodUid"])
                if (len(final_matches) != 1 or
                        final_matches[0].get("metadata", {}).get("uid") != callback["podUid"]):
                    raise EvidenceUnavailable("Callback Pod inventory drifted after fence receipt")
                return {"schemaVersion": "cityverse.callback-first-rollout-ack/v1",
                    "accepted": True, "kind": "callback_first_rollout",
                    "intentSha256": intent_sha, "deploymentUid": before["deploymentUid"],
                    "oldPodUid": before["oldPodUid"],
                    "newPodUid": callback["podUid"], "newBootEpoch": callback["bootEpoch"],
                    "newReplicaSetUid": callback["replicaSetUid"],
                    "newConfigMapUid": callback["configMapUid"],
                    "sourceConfigMapName": callback["sourceConfigMapName"],
                    "fenceEpoch": callback["fenceEpoch"],
                    "targetTemplateSha256": callback["templateSha256"],
                    "sourceChecksum": callback["sourceChecksum"],
                    "pvcUid": callback["pvcUid"], "pvUid": callback["pvUid"],
                    "journalSha256": callback["recordsSha256"]}
            self.sleep(min(2, max(0, deadline - self.clock())))
        raise EvidenceUnavailable("Callback-first bounded rollout wait timed out")
