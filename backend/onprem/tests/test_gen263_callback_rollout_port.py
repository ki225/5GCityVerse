"""Pure fake Kubernetes tests. No live patch is issued by this suite."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.onprem.runtime.exceptional_recovery import digest
from backend.onprem.runtime.gen263_callback_rollout_port import (
    CallbackFirstRolloutPort, FENCE_ENV, POD_UID_ENV, source_sha,
)
from backend.onprem.runtime.ue import EvidenceUnavailable


NOW = 1_800_000_000
IMAGE = "docker.io/cityverse/af-callback-deps@sha256:" + "a" * 64
OLD_DATA = {"onprem__policy__policy_callback.py": "old policy",
            "onprem__api__policy_callback_asgi.py": "old api"}
NEW_DATA = {"onprem__policy__policy_callback.py": "new fenced policy",
            "onprem__api__policy_callback_asgi.py": "new fenced api"}
EMPTY_SHA = hashlib.sha256(b"[[],[]]").hexdigest()


class FakeKube:
    def __init__(self, fault=None):
        self.fault = fault
        self.patches = []
        self.stage = "old"
        self.new_pod_reads = 0
        self.new_cm_name = "cityverse-af-callback-source-gen263-" + source_sha(NEW_DATA)[:12]
        self.old_template = self._template(old=True)
        self.target_template = self._template(old=False)
        self.candidate = {"schemaVersion": "cityverse.callback-rollout-candidate/v1",
            "clusterContext": "cityverse-kubeadm-lab", "namespace": "free5gc-onprem",
            "deploymentUid": "dep-uid", "deploymentResourceVersion": "100",
            "deploymentGeneration": 1, "oldReplicaSetUid": "old-rs",
            "oldPodUid": "old-pod", "oldPodBootEpoch": "old-boot",
            "configMapUid": "cm-uid", "configMapResourceVersion": "101",
            "oldSourceChecksum": source_sha(OLD_DATA),
            "targetSourceChecksum": source_sha(NEW_DATA),
            "candidateConfigMapName": self.new_cm_name,
            "oldTemplateSha256": digest(self.old_template),
            "targetTemplateSha256": digest(self.target_template),
            "targetImageDigest": "sha256:" + "a" * 64,
            "pvcUid": "pvc-uid", "pvUid": "pv-uid",
            "oldCallbackState": "unknown", "oldInFlight": "unknown",
            "newEpochZeroScope": "new-process-only", "rolloutAuthorized": False}
        intent = {"reviewedCandidate": deepcopy(self.candidate),
                  "reviewedCandidateSha256": digest(self.candidate),
                  "reviewedTemplateSha256": digest(self.target_template),
                  "targetSourceChecksum": source_sha(NEW_DATA),
                  "identities": {"callback": {"podUid": "old-pod"}},
                  "pvcUid": "pvc-uid", "pvUid": "pv-uid"}
        self.record = {"phase": "attempted", "intent": intent,
                       "intentSha256": digest(intent)}

    def _template(self, *, old):
        env = [{"name": "PYTHONDONTWRITEBYTECODE", "value": "1"}]
        if not old:
            env += [FENCE_ENV, POD_UID_ENV]
        readiness = ({"httpGet": {"path": "/health", "port": "http"}, "periodSeconds": 5}
                     if old else {"exec": {"command": ["python", "-c", "fence-check"]},
                                   "periodSeconds": 5})
        return {"metadata": {"labels": {"app.kubernetes.io/name": "cityverse-af-callback"},
                             "annotations": {"checksum/callback-source": source_sha(OLD_DATA if old else NEW_DATA)}},
                "spec": {"automountServiceAccountToken": False,
                         "nodeSelector": {"kubernetes.io/hostname": "cv5g-cp"},
                         "volumes": [{"name": "source", "configMap": {
                             "name": "cityverse-af-callback-source" if old else
                                     "cityverse-af-callback-source-gen263-" + source_sha(NEW_DATA)[:12]}},
                             {"name": "state", "persistentVolumeClaim": {
                                 "claimName": "cityverse-af-callback"}}],
                         "containers": [{"name": "callback", "image": IMAGE,
                             "env": env, "readinessProbe": readiness,
                             "volumeMounts": [
                                 {"name": "source", "mountPath": "/opt/cityverse/backend", "readOnly": True},
                                 {"name": "state", "mountPath": "/state"}]}]}}

    def read(self):
        return deepcopy(self.record)

    def _dep(self):
        new = self.stage == "new"
        return {"metadata": {"name": "cityverse-af-callback", "namespace": "free5gc-onprem",
                             "uid": "dep-uid", "resourceVersion": "102" if new else "100",
                             "generation": 2 if new else 1},
                "spec": {"strategy": {"type": "Recreate"}, "replicas": 1,
                         "template": deepcopy(self.target_template if new else self.old_template)},
                "status": {"observedGeneration": 2 if new else 1,
                           "replicas": 1, "readyReplicas": 1,
                           "updatedReplicas": 1, "availableReplicas": 1}}

    def _cm(self, name="cityverse-af-callback-source"):
        if name == self.new_cm_name:
            assert self.stage != "old"
            return {"metadata": {"name": name, "namespace": "free5gc-onprem",
                                 "uid": "new-cm-uid", "resourceVersion": "103"},
                    "immutable": True, "data": deepcopy(NEW_DATA)}
        assert name == "cityverse-af-callback-source"
        return {"metadata": {"name": name, "namespace": "free5gc-onprem",
                             "uid": "cm-uid", "resourceVersion": "101"},
                "data": deepcopy(OLD_DATA)}

    def _rs(self):
        new = self.stage == "new"
        template = deepcopy(self.target_template if new else self.old_template)
        template["metadata"]["labels"]["pod-template-hash"] = "newhash" if new else "oldhash"
        result = {"metadata": {"name": "new-rs" if new else "old-rs",
                               "namespace": "free5gc-onprem",
                               "uid": "new-rs" if new else "old-rs",
                               "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment",
                                   "controller": True, "name": "cityverse-af-callback",
                                   "uid": "dep-uid"}]},
                  "spec": {"replicas": 1, "template": template}}
        if self.fault == "rs_owner":
            result["metadata"]["ownerReferences"][0]["uid"] = "other-dep"
        if self.fault == "rs_template":
            result["spec"]["template"]["spec"]["automountServiceAccountToken"] = True
        return result

    def _pod(self, *, old=False):
        new = self.stage == "new" and not old
        template = deepcopy(self.target_template if new else self.old_template)
        spec = template["spec"]
        spec.update({"nodeName": "cv5g-cp", "enableServiceLinks": True,
            "preemptionPolicy": "PreemptLowerPriority", "priority": 0,
            "serviceAccount": "default", "serviceAccountName": "default",
            "tolerations": [
                {"effect": "NoExecute", "key": "node.kubernetes.io/not-ready",
                 "operator": "Exists", "tolerationSeconds": 300},
                {"effect": "NoExecute", "key": "node.kubernetes.io/unreachable",
                 "operator": "Exists", "tolerationSeconds": 300}]})
        metadata = {"name": "cityverse-af-callback-" + ("new" if new else "old"),
                    "namespace": "free5gc-onprem", "uid": "new-pod" if new else "old-pod",
                    "labels": {**template["metadata"]["labels"],
                               "pod-template-hash": "newhash" if new else "oldhash"},
                    "annotations": {**template["metadata"]["annotations"],
                        "k8s.v1.cni.cncf.io/network-status": "[]"},
                    "ownerReferences": [{"apiVersion": "apps/v1", "kind": "ReplicaSet",
                        "controller": True, "name": "new-rs" if new else "old-rs",
                        "uid": "new-rs" if new else "old-rs"}]}
        if self.fault == "pod_owner":
            metadata["ownerReferences"][0]["uid"] = "other-rs"
        if self.fault == "pod_annotation":
            metadata["annotations"]["checksum/callback-source"] = "0" * 64
        if self.fault == "pod_volume":
            spec["volumes"][1]["persistentVolumeClaim"]["claimName"] = "other"
        return {"metadata": metadata, "spec": spec,
                "status": {"phase": "Running", "containerStatuses": [{
                    "name": "callback", "ready": True, "imageID": IMAGE,
                    "state": {"running": {"startedAt": "new-boot" if new else "old-boot"}}}]}}

    def __call__(self, command, **kwargs):
        args = command[command.index("free5gc-onprem") + 1:]
        verb, kind = args[:2]
        if verb == "get":
            if kind == "pods":
                if self.stage == "new":
                    self.new_pod_reads += 1
                items = [self._pod()]
                if self.fault == "overlap" and self.stage == "new":
                    items.append(self._pod())
                if (self.fault == "old_hidden_label" and self.stage == "new"
                        or self.fault == "old_hidden_label_after_fence"
                        and self.new_pod_reads > 1
                        or self.fault == "old_hidden_orphan" and self.stage == "new"):
                    hidden = self._pod(old=True)
                    hidden["metadata"]["labels"].pop("app.kubernetes.io/name")
                    if self.fault == "old_hidden_orphan":
                        hidden["metadata"]["name"] = "renamed-old-callback"
                        hidden["metadata"]["ownerReferences"] = []
                    items.append(hidden)
                if "-l" in args:
                    items = [p for p in items if p["metadata"]["labels"].get(
                        "app.kubernetes.io/name") == "cityverse-af-callback"]
                value = {"items": items}
            elif kind == "deployment": value = self._dep()
            elif kind == "replicasets": value = {"items": [self._rs()]}
            elif kind == "configmap": value = self._cm(args[2])
            elif kind == "pvc":
                value = {"metadata": {"name": "cityverse-af-callback", "namespace": "free5gc-onprem",
                                      "uid": "pvc-uid"}, "status": {"phase": "Bound"},
                         "spec": {"volumeName": "cityverse-af-callback"}}
            elif kind == "pv":
                value = {"metadata": {"name": "cityverse-af-callback", "uid": "pv-uid"},
                         "status": {"phase": "Bound"}, "spec": {"claimRef": {"uid": "pvc-uid"},
                         "local": {"path": "/var/lib/cityverse-af-callback"},
                         "persistentVolumeReclaimPolicy": "Retain"}}
                value["spec"]["claimRef"].update({"name": "cityverse-af-callback",
                                                   "namespace": "free5gc-onprem"})
            else: raise AssertionError(args)
        elif verb == "create":
            self.patches.append("create-configmap")
            if self.fault == "create_conflict":
                return SimpleNamespace(returncode=1, stdout="", stderr="AlreadyExists")
            manifest = json.loads(kwargs["input"])
            assert manifest["metadata"]["name"] == self.new_cm_name
            assert manifest["immutable"] is True and manifest["data"] == NEW_DATA
            assert self.stage == "old"
            self.stage = "created"
            assert self._pod()["spec"]["volumes"][0]["configMap"]["name"] == "cityverse-af-callback-source"
            assert self._cm("cityverse-af-callback-source")["data"] == OLD_DATA
            value = self._cm(self.new_cm_name)
        elif verb == "patch":
            self.patches.append(kind)
            patch = json.loads(args[args.index("-p") + 1])
            if self.fault == "dep_cas_conflict":
                return SimpleNamespace(returncode=1, stdout="", stderr="conflict")
            if kind == "deployment":
                assert self.stage == "created"
                assert patch[0]["value"] == "dep-uid" and patch[1]["value"] == "100"
                assert patch[3]["value"] == self.old_template
                assert patch[4]["value"] == self.target_template
                self.stage = "new"
                value = self._dep()
            else: raise AssertionError(args)
        elif verb == "exec":
            script = args[-1]
            if "internal/recovery-fence" in script:
                if self.fault == "fence_missing":
                    return SimpleNamespace(returncode=1, stdout="", stderr="404")
                value = {"source": "native-callback-current-epoch/v1",
                    "podUid": "new-pod", "fenceEpoch": "11111111-2222-3333-4444-555555555555",
                    "observedAt": NOW, "readWriteFence": "active", "inFlight": 0,
                    "actions": 0, "receipts": 0, "journalSha256": EMPTY_SHA,
                    "complete": True, "atomicSnapshot": True}
            else:
                value = {"schemaVersion": "cityverse.callback-journal-read/v1",
                         "actions": 0, "receipts": 0, "sha256": EMPTY_SHA}
        else: raise AssertionError(args)
        return SimpleNamespace(returncode=0, stdout=json.dumps(value), stderr="")


def port(tmp_path, *, fault=None):
    kube = FakeKube(fault)
    config = tmp_path / "kubeconfig"
    config.write_text("test-only")
    obj = CallbackFirstRolloutPort(kubeconfig=config, commissioning=kube,
        reviewed_template=kube.target_template, reviewed_configmap_data=NEW_DATA,
        reviewed_candidate=kube.candidate, runner=kube,
        clock=lambda: NOW, wall_clock=lambda: NOW, sleep=lambda _: None)
    return obj, kube


def test_callback_rollout_cas_and_new_fence_receipt(tmp_path):
    obj, kube = port(tmp_path)
    summary = obj.inspect()
    assert summary["deploymentUid"] == "dep-uid"
    assert summary["replicaSetUid"] == "old-rs"
    assert summary["oldTemplateSha256"] == kube.candidate["oldTemplateSha256"]
    result = obj.execute(kube.record["intentSha256"])
    assert result["accepted"] is True and result["newPodUid"] == "new-pod"
    assert result["newReplicaSetUid"] == "new-rs"
    assert result["targetTemplateSha256"] == kube.candidate["targetTemplateSha256"]
    assert kube.patches == ["create-configmap", "deployment"]
    assert kube._cm("cityverse-af-callback-source")["data"] == OLD_DATA
    with pytest.raises(EvidenceUnavailable, match="already attempted"):
        obj.execute(kube.record["intentSha256"])


@pytest.mark.parametrize("fault", ["rs_owner", "rs_template", "pod_owner",
                                    "pod_annotation", "pod_volume"])
def test_callback_rollout_rejects_false_old_lineage_before_patch(tmp_path, fault):
    obj, kube = port(tmp_path, fault=fault)
    with pytest.raises(EvidenceUnavailable):
        obj.execute(kube.record["intentSha256"])
    assert kube.patches == []


@pytest.mark.parametrize("fault", ["create_conflict", "dep_cas_conflict", "overlap",
                                    "old_hidden_label", "old_hidden_label_after_fence",
                                    "old_hidden_orphan",
                                    "fence_missing"])
def test_callback_rollout_ambiguous_or_bad_new_state_never_retries(tmp_path, fault):
    obj, kube = port(tmp_path, fault=fault)
    with pytest.raises(EvidenceUnavailable):
        obj.execute(kube.record["intentSha256"])
    before = list(kube.patches)
    with pytest.raises(EvidenceUnavailable, match="already attempted"):
        obj.execute(kube.record["intentSha256"])
    assert kube.patches == before


def test_callback_rollout_requires_durable_attempt_and_exact_reviewed_template(tmp_path):
    obj, kube = port(tmp_path)
    kube.record["phase"] = "prepared"
    with pytest.raises(EvidenceUnavailable, match="Durable"):
        obj.execute(kube.record["intentSha256"])
    assert kube.patches == []
    obj, kube = port(tmp_path)
    obj.template["spec"]["containers"][0]["image"] = "docker.io/other@sha256:" + "0" * 64
    with pytest.raises(EvidenceUnavailable, match="Durable"):
        obj.execute(kube.record["intentSha256"])
    assert kube.patches == []
