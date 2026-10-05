"""Unwired, three-action Kubernetes rollout port for operator-only gen263.

The service owns authorization and durable intent. This port permits one
attempt per action and uses a Deployment resourceVersion JSON Patch test.
Any uncertain result is terminal for this port instance and service journal.
"""
from __future__ import annotations

import json
import hashlib
from copy import deepcopy
from pathlib import Path
import re
import subprocess
import threading
import time
import uuid

from backend.onprem.runtime.ue import EvidenceUnavailable

TARGETS = {
    "pcf_rollout": ("cityverse-free5gc-pcf-pcf", "pcf"),
    "amf_rollout": ("cityverse-free5gc-amf-amf", "amf"),
    "v2x_gnb_rollout": ("gnb-v2x", "gnb-v2x"),
}
PCF_IMAGE_PATTERN = re.compile(r"docker\.io/cityverse/pcf@(sha256:[0-9a-f]{64})\Z")
PCF_POD_UID_ENV = {"name": "CITYVERSE_PCF_POD_UID", "valueFrom": {"fieldRef": {
    "apiVersion": "v1", "fieldPath": "metadata.uid"}}}
PCF_QUARANTINE_ENV = {"name": "CITYVERSE_PCF_RECOVERY_QUARANTINE", "value": "1"}
PCF_RECEIPT_PROBE = {"exec": {"command": ["/bin/sh", "-ec",
    "wget -q -O /dev/null http://127.0.0.1:8080/npcf-oam/v1/boot-receipt && "
    "wget -q -O /dev/null http://127.0.0.1:8080/npcf-oam/v1/recovery-current"]},
    "initialDelaySeconds": 10, "periodSeconds": 5, "timeoutSeconds": 3,
    "failureThreshold": 12}


def _sha256(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                             allow_nan=False).encode()).hexdigest()


class Gen263KubernetesRolloutPort:
    def __init__(self, *, kubeconfig: Path, runner=subprocess.run,
                 reviewed_pcf_template=None, reviewed_pcf_template_sha256=None,
                 clock=time.monotonic, sleep=time.sleep, rollout_timeout_seconds=120):
        self.kubeconfig = Path(kubeconfig).resolve(strict=True)
        if not self.kubeconfig.is_file():
            raise EvidenceUnavailable("Explicit kubeconfig required")
        self.runner = runner
        self.attempted = set()
        self._attempt_lock = threading.Lock()
        self.reviewed_pcf_template = deepcopy(reviewed_pcf_template)
        self.reviewed_pcf_template_sha256 = reviewed_pcf_template_sha256
        self.clock, self.sleep = clock, sleep
        if (type(rollout_timeout_seconds) not in (int, float)
                or not 0 < rollout_timeout_seconds <= 300):
            raise EvidenceUnavailable("PCF rollout timeout invalid")
        self.rollout_timeout_seconds = rollout_timeout_seconds

    def _call(self, *args, timeout=20):
        command = ["kubectl", "--kubeconfig", str(self.kubeconfig),
                   "--context", "cityverse-kubeadm-lab", "--namespace", "free5gc-onprem", *args]
        result = self.runner(command, text=True, capture_output=True, timeout=timeout, check=False)
        if result.returncode or len(result.stdout.encode()) > 1024 * 1024:
            raise EvidenceUnavailable("Exceptional Kubernetes rollout response unavailable")
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise EvidenceUnavailable("Exceptional Kubernetes rollout response malformed") from None

    def _pcf_transition(self, old_template, old_image, intent):
        candidate = deepcopy(self.reviewed_pcf_template)
        reviewed_sha = self.reviewed_pcf_template_sha256
        if (not isinstance(candidate, dict)
                or not isinstance(reviewed_sha, str)
                or not re.fullmatch(r"[0-9a-f]{64}", reviewed_sha)
                or intent.get("reviewedTemplateSha256") != reviewed_sha
                or not isinstance(intent.get("registryProvenanceSha256"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", intent["registryProvenanceSha256"])
                or _sha256(candidate) != reviewed_sha):
            raise EvidenceUnavailable("Reviewed PCF template unavailable")
        try:
            old_rows = old_template["spec"]["containers"]
            rows = candidate["spec"]["containers"]
            old = [row for row in old_rows if row.get("name") == "pcf"]
            selected = [row for row in rows if row.get("name") == "pcf"]
            if len(old) != 1 or len(selected) != 1:
                raise ValueError
            candidate_image = selected[0]["image"]
            match = PCF_IMAGE_PATTERN.fullmatch(candidate_image)
            if (match is None or match.group(1) != intent.get("targetImageDigest")
                    or candidate_image == old_image):
                raise ValueError
            old_env = old[0].get("env", [])
            expected_env = old_env if PCF_POD_UID_ENV in old_env else old_env + [PCF_POD_UID_ENV]
            expected_env = expected_env + [PCF_QUARANTINE_ENV]
            if (selected[0].get("env") != expected_env
                    or selected[0].get("readinessProbe") != PCF_RECEIPT_PROBE):
                raise ValueError
            selected[0]["image"] = old_image
            if "env" in old[0]:
                selected[0]["env"] = deepcopy(old_env)
            else:
                selected[0].pop("env")
            if "readinessProbe" in old[0]:
                selected[0]["readinessProbe"] = deepcopy(old[0]["readinessProbe"])
            else:
                selected[0].pop("readinessProbe")
            if candidate != old_template:
                raise ValueError
        except (KeyError, TypeError, ValueError, AttributeError):
            raise EvidenceUnavailable("Reviewed PCF template differs from renderer-only transition") from None
        return deepcopy(self.reviewed_pcf_template), candidate_image

    def _canonical_pod_spec(self, pod, expected_spec):
        """Remove only observed, exact admission/scheduling additions."""
        try:
            actual = deepcopy(pod["spec"])
            if not isinstance(actual, dict) or not isinstance(expected_spec, dict):
                raise ValueError
            defaults = {"enableServiceLinks": True,
                        "preemptionPolicy": "PreemptLowerPriority",
                        "priority": 0, "serviceAccount": "default",
                        "serviceAccountName": "default"}
            for key, value in defaults.items():
                if key not in expected_spec:
                    observed = actual.pop(key)
                    if type(observed) is not type(value) or observed != value:
                        raise ValueError
            if "nodeName" not in expected_spec:
                node_name = actual.pop("nodeName")
                if not isinstance(node_name, str) or not node_name:
                    raise ValueError
                host_ip = pod["status"]["hostIP"]
                if not isinstance(host_ip, str) or not host_ip:
                    raise ValueError
                node = self._call("get", "node", node_name, "-o", "json")
                addresses = node["status"]["addresses"]
                if (node["metadata"].get("name") != node_name
                        or [row.get("address") for row in addresses
                            if row.get("type") == "InternalIP"] != [host_ip]):
                    raise ValueError
            if "tolerations" not in expected_spec:
                tolerations = actual.pop("tolerations")
                required = {"node.kubernetes.io/not-ready", "node.kubernetes.io/unreachable"}
                if (not isinstance(tolerations, list) or len(tolerations) != 2
                        or {row.get("key") for row in tolerations} != required
                        or any(row != {"key": key, "operator": "Exists",
                                       "effect": "NoExecute", "tolerationSeconds": 300}
                               for row in tolerations for key in [row.get("key")])):
                    raise ValueError
            expected_volumes = expected_spec.get("volumes", [])
            volumes = actual.get("volumes", [])
            if not isinstance(expected_volumes, list) or not isinstance(volumes, list):
                raise ValueError
            injected = [row for row in volumes if isinstance(row, dict)
                        and isinstance(row.get("name"), str)
                        and re.fullmatch(r"kube-api-access-[a-z0-9]{5}", row["name"])]
            if len(injected) != 1:
                raise ValueError
            name = injected[0]["name"]
            projected = {"defaultMode": 420, "sources": [
                {"serviceAccountToken": {"expirationSeconds": 3607, "path": "token"}},
                {"configMap": {"name": "kube-root-ca.crt",
                               "items": [{"key": "ca.crt", "path": "ca.crt"}]}},
                {"downwardAPI": {"items": [{"path": "namespace", "fieldRef": {
                    "apiVersion": "v1", "fieldPath": "metadata.namespace"}}]}}]}
            if (injected[0] != {"name": name, "projected": projected}
                    or [row for row in volumes if row is not injected[0]] != expected_volumes):
                raise ValueError
            if "volumes" in expected_spec:
                actual["volumes"] = deepcopy(expected_volumes)
            else:
                actual.pop("volumes", None)
            mount = {"name": name,
                     "mountPath": "/var/run/secrets/kubernetes.io/serviceaccount",
                     "readOnly": True}
            for collection in ("containers", "initContainers"):
                expected_rows = expected_spec.get(collection, [])
                actual_rows = actual.get(collection, [])
                if (not isinstance(expected_rows, list) or not isinstance(actual_rows, list)
                        or len(actual_rows) != len(expected_rows)):
                    raise ValueError
                for observed, expected in zip(actual_rows, expected_rows):
                    mounts = observed.get("volumeMounts", [])
                    if not isinstance(mounts, list) or mounts.count(mount) != 1:
                        raise ValueError
                    without_sa = [row for row in mounts if row != mount]
                    if "volumeMounts" in expected:
                        observed["volumeMounts"] = without_sa
                    else:
                        observed.pop("volumeMounts", None)
            if actual != expected_spec:
                raise ValueError
            return actual
        except (KeyError, TypeError, ValueError, AttributeError):
            raise EvidenceUnavailable("Pod spec differs from reviewed Deployment template") from None

    def _owned_replica_set(self, pod, replica_sets, *, deployment, deployment_uid,
                           expected_spec):
        """Require the Pod's controller RS to be owned by this exact Deployment UID."""
        if not isinstance(replica_sets, list):
            raise EvidenceUnavailable("Target Pod owner lineage unavailable")
        try:
            pod_owners = pod["metadata"]["ownerReferences"]
            if len(pod_owners) != 1:
                raise ValueError
            pod_owner = pod_owners[0]
            if (pod_owner.get("apiVersion") != "apps/v1"
                    or pod_owner.get("kind") != "ReplicaSet"
                    or pod_owner.get("controller") is not True
                    or not isinstance(pod_owner.get("uid"), str)
                    or not pod_owner["uid"]):
                raise ValueError
            matches = [row for row in replica_sets
                       if row.get("metadata", {}).get("uid") == pod_owner["uid"]]
            if len(matches) != 1:
                raise ValueError
            replica_set = matches[0]
            meta = replica_set["metadata"]
            owners = meta["ownerReferences"]
            replica_spec = replica_set["spec"]["template"]["spec"]
            if (meta.get("name") != pod_owner.get("name")
                    or meta.get("namespace") != "free5gc-onprem"
                    or meta.get("deletionTimestamp")
                    or len(owners) != 1 or replica_spec != expected_spec):
                raise ValueError
            self._canonical_pod_spec(pod, expected_spec)
            owner = owners[0]
            if (owner.get("apiVersion") != "apps/v1"
                    or owner.get("kind") != "Deployment"
                    or owner.get("controller") is not True
                    or owner.get("name") != deployment
                    or owner.get("uid") != deployment_uid):
                raise ValueError
            return meta["uid"]
        except (KeyError, TypeError, ValueError, AttributeError):
            raise EvidenceUnavailable("Target Pod owner lineage unavailable") from None

    def _wait_pcf(self, *, deployment, uid, generation, expected_template,
                  candidate_image, old_pod_uid, old_boot_epoch, old_replica_set_uid):
        deadline = self.clock() + self.rollout_timeout_seconds
        candidate_rows = [row for row in expected_template["spec"]["containers"]
                          if row.get("name") == "pcf"]
        if len(candidate_rows) != 1:
            raise EvidenceUnavailable("Reviewed PCF container unavailable")
        while True:
            remaining = deadline - self.clock()
            if remaining <= 0:
                raise EvidenceUnavailable("PCF rollout readiness timed out")
            dep = self._call("get", "deployment", deployment, "-o", "json",
                             timeout=min(20, remaining))
            meta, spec, status = dep.get("metadata", {}), dep.get("spec", {}), dep.get("status", {})
            if (meta.get("uid") != uid or meta.get("generation") != generation
                    or meta.get("deletionTimestamp") or spec.get("strategy") != {"type": "Recreate"}
                    or spec.get("replicas") != 1 or spec.get("template") != expected_template):
                raise EvidenceUnavailable("PCF Deployment drifted during rollout")
            pods = self._call("get", "pods", "-o", "json",
                              timeout=min(20, max(0.001, deadline - self.clock()))).get("items")
            if not isinstance(pods, list):
                raise EvidenceUnavailable("PCF rollout Pod inventory unavailable")
            matches = [p for p in pods if p.get("metadata", {}).get("name", "").startswith(deployment + "-")]
            if len(matches) > 1:
                raise EvidenceUnavailable("PCF Recreate overlap or ambiguous Pod")
            ready = (status.get("observedGeneration") == generation
                     and all(type(status.get(key)) is int and status[key] == 1
                             for key in ("replicas", "readyReplicas", "updatedReplicas", "availableReplicas"))
                     and status.get("unavailableReplicas", 0) == 0)
            if len(matches) == 1 and matches[0].get("metadata", {}).get("uid") != old_pod_uid:
                pod = matches[0]
                if not ready or pod.get("status", {}).get("phase") != "Running":
                    self.sleep(min(2, max(0, deadline - self.clock())))
                    continue
                replica_sets = self._call("get", "replicasets", "-o", "json",
                    timeout=min(20, max(0.001, deadline - self.clock()))).get("items")
                new_rs_uid = self._owned_replica_set(pod, replica_sets,
                    deployment=deployment, deployment_uid=uid,
                    expected_spec=expected_template["spec"])
                if new_rs_uid == old_replica_set_uid:
                    raise EvidenceUnavailable("PCF new Pod reuses old ReplicaSet")
                rows = [row for row in pod.get("status", {}).get("containerStatuses", [])
                        if row.get("name") == "pcf"]
                specs = [row for row in pod.get("spec", {}).get("containers", [])
                         if row.get("name") == "pcf"]
                epoch = rows[0].get("state", {}).get("running", {}).get("startedAt") if len(rows) == 1 else None
                if (pod.get("metadata", {}).get("namespace") != "free5gc-onprem"
                        or pod.get("metadata", {}).get("deletionTimestamp")
                        or not isinstance(epoch, str) or not epoch or epoch == old_boot_epoch
                        or len(rows) != 1 or len(specs) != 1
                        or specs[0].get("image") != candidate_image
                        or not rows[0].get("imageID", "").endswith("@" + candidate_image.split("@", 1)[1])):
                    raise EvidenceUnavailable("PCF new Pod identity or image drifted")
                if (self.clock() <= deadline and ready
                        and pod.get("status", {}).get("phase") == "Running"
                        and rows[0].get("ready") is True):
                    return {"newPodUid": pod["metadata"]["uid"],
                            "newBootEpoch": epoch, "newImageDigest": candidate_image.split("@", 1)[1],
                            "deploymentGeneration": generation}
            self.sleep(min(2, max(0, deadline - self.clock())))

    def execute(self, kind, intent):
        if (kind not in TARGETS or not isinstance(intent, dict)
                or intent.get("kind") != kind or intent.get("phase") != "intent"
                or not isinstance(intent.get("oldPodUid"), str) or not intent["oldPodUid"]
                or not isinstance(intent.get("oldBootEpoch"), str) or not intent["oldBootEpoch"]
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", intent.get("expectedImageDigest", ""))):
            raise EvidenceUnavailable("Exceptional rollout intent invalid or already attempted")
        deployment, container = TARGETS[kind]
        with self._attempt_lock:
            if kind in self.attempted:
                raise EvidenceUnavailable("Exceptional rollout intent invalid or already attempted")
            self.attempted.add(kind)  # Set before any network call; uncertain GET/patch is not retried.
        pods = self._call("get", "pods", "-o", "json").get("items")
        if not isinstance(pods, list):
            raise EvidenceUnavailable("Target Pod inventory unavailable")
        matches = [p for p in pods if p.get("metadata", {}).get("name", "").startswith(deployment + "-")]
        if len(matches) != 1:
            raise EvidenceUnavailable("Target Pod identity ambiguous")
        pod = matches[0]
        rows = [r for r in pod.get("status", {}).get("containerStatuses", [])
                if r.get("name") == container]
        pod_specs = [r for r in pod.get("spec", {}).get("containers", [])
                     if r.get("name") == container]
        started_at = (rows[0].get("state", {}).get("running", {}).get("startedAt")
                      if len(rows) == 1 else None)
        if (pod.get("metadata", {}).get("uid") != intent["oldPodUid"]
                or pod.get("metadata", {}).get("namespace") != "free5gc-onprem"
                or pod.get("metadata", {}).get("deletionTimestamp")
                or pod.get("status", {}).get("phase") != "Running"
                or len(rows) != 1 or rows[0].get("ready") is not True
                or started_at != intent["oldBootEpoch"]
                or len(pod_specs) != 1
                or not pod_specs[0].get("image", "").endswith("@" + intent["expectedImageDigest"])
                or not rows[0].get("imageID", "").endswith("@" + intent["expectedImageDigest"])):
            raise EvidenceUnavailable("Target Pod drifted before rollout")
        dep = self._call("get", "deployment", deployment, "-o", "json")
        meta = dep.get("metadata", {})
        rv, uid = meta.get("resourceVersion"), meta.get("uid")
        generation = meta.get("generation")
        spec, status = dep.get("spec", {}), dep.get("status", {})
        template_rows = [r for r in spec.get("template", {}).get("spec", {}).get("containers", [])
                         if r.get("name") == container]
        ready = (type(generation) is int and generation > 0
                 and status.get("observedGeneration") == generation
                 and type(spec.get("replicas")) is int and spec["replicas"] == 1
                 and all(type(status.get(key)) is int and status[key] == 1
                         for key in ("replicas", "readyReplicas", "updatedReplicas", "availableReplicas"))
                 and status.get("unavailableReplicas", 0) == 0)
        if kind == "pcf_rollout" and spec.get("strategy") != {"type": "Recreate"}:
            raise EvidenceUnavailable("PCF rollout requires exclusive Recreate strategy")
        if (meta.get("name") != deployment or meta.get("namespace") != "free5gc-onprem"
                or meta.get("deletionTimestamp") or not isinstance(rv, str) or not rv
                or not isinstance(uid, str) or not uid or not ready
                or len(template_rows) != 1
                or template_rows[0].get("image") != pod_specs[0]["image"]):
            raise EvidenceUnavailable("Target Deployment template or rollout state unavailable")
        replica_sets = self._call("get", "replicasets", "-o", "json").get("items")
        old_rs_uid = self._owned_replica_set(pod, replica_sets,
            deployment=deployment, deployment_uid=uid,
            expected_spec=spec["template"]["spec"])
        old_template = spec["template"]
        candidate_image = None
        if kind == "pcf_rollout":
            candidate_template, candidate_image = self._pcf_transition(
                old_template, pod_specs[0]["image"], intent)
        nonce = str(uuid.uuid4())
        annotations = dep.get("spec", {}).get("template", {}).get("metadata", {}).get("annotations")
        patch = [{"op": "test", "path": "/metadata/uid", "value": uid},
                 {"op": "test", "path": "/metadata/resourceVersion", "value": rv},
                 {"op": "test", "path": "/metadata/generation", "value": generation},
                 {"op": "test", "path": "/spec/template", "value": old_template}]
        if kind == "pcf_rollout":
            candidate_template.setdefault("metadata", {}).setdefault("annotations", {})[
                "cityverse.io/gen263-exceptional-rollout"] = nonce
            patch.append({"op": "replace", "path": "/spec/template", "value": candidate_template})
        else:
            if annotations is None:
                patch.append({"op": "add", "path": "/spec/template/metadata/annotations", "value": {}})
            patch.append({"op": "add", "path": "/spec/template/metadata/annotations/cityverse.io~1gen263-exceptional-rollout",
                          "value": nonce})
        changed = self._call("patch", "deployment", deployment, "--type=json",
                             "-p", json.dumps(patch, separators=(",", ":")), "-o", "json")
        new_meta = changed.get("metadata", {})
        new_annotations = changed.get("spec", {}).get("template", {}).get("metadata", {}).get("annotations", {})
        if (new_meta.get("uid") != uid or new_meta.get("resourceVersion") == rv
                or new_annotations.get("cityverse.io/gen263-exceptional-rollout") != nonce
                or (kind == "pcf_rollout" and (new_meta.get("generation") != generation + 1
                     or changed.get("spec", {}).get("template") != candidate_template))):
            raise EvidenceUnavailable("Exceptional rollout patch acknowledgement ambiguous")
        outcome = {"accepted": True, "kind": kind, "deploymentUid": uid,
                "oldResourceVersion": rv, "newResourceVersion": new_meta["resourceVersion"],
                "rolloutNonce": nonce, "oldPodUid": intent["oldPodUid"]}
        if kind == "pcf_rollout":
            outcome.update(self._wait_pcf(deployment=deployment, uid=uid,
                generation=generation + 1, expected_template=candidate_template,
                candidate_image=candidate_image, old_pod_uid=intent["oldPodUid"],
                old_boot_epoch=intent["oldBootEpoch"],
                old_replica_set_uid=old_rs_uid))
        return outcome
