import copy
import hashlib
import json

import pytest

from backend.onprem.runtime.gen263_read_only import Gen263ReadOnlyObserver, KubectlReadOnlyTransport
from backend.onprem.runtime.ue import EvidenceUnavailable
from backend.onprem.tests.test_gen263_read_only import FakeTransport, FakeGnb, FakePolicy, FakeRound


NOW = 1_800_000_000
EPOCH = "11111111-2222-3333-4444-555555555555"
SOURCE_DATA = {"onprem__policy__policy_callback.py": "policy source",
               "onprem__api__policy_callback_asgi.py": "asgi source"}
SOURCE_SHA = hashlib.sha256(json.dumps(SOURCE_DATA, sort_keys=True).encode()).hexdigest()
SOURCE_NAME = "cityverse-af-callback-source-gen263-" + SOURCE_SHA[:12]


class FencedTransport(FakeTransport):
    def __init__(self, fault=None):
        super().__init__()
        self.fault = fault
        self.fence_reads = 0
        self.lineage_reads = 0

    def get(self, *args):
        if args[1] == "deployment":
            value = {"metadata": {"name": "cityverse-af-callback", "namespace": "free5gc-onprem",
                                 "uid": "deployment-uid", "generation": 2},
                    "spec": {"strategy": {"type": "Recreate"}, "replicas": 1,
                             "template": self._template()},
                    "status": {"observedGeneration": 2, "replicas": 1, "readyReplicas": 1,
                               "updatedReplicas": 1, "availableReplicas": 1}}
            if self.fault == "deployment_strategy":
                value["spec"]["strategy"] = {"type": "RollingUpdate"}
            return value
        if args[1] == "replicasets":
            template = self._template()
            template["metadata"]["labels"]["pod-template-hash"] = "hash123"
            value = {"items": [{"metadata": {"name": "callback-rs", "namespace": "free5gc-onprem",
                "uid": "rs-uid", "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment",
                    "controller": True, "name": "cityverse-af-callback", "uid": "deployment-uid"}]},
                "spec": {"replicas": 1, "template": template}}]}
            if self.fault == "rs_owner":
                value["items"][0]["metadata"]["ownerReferences"][0]["uid"] = "other-deployment"
            if self.fault == "rs_template":
                value["items"][0]["spec"]["template"]["spec"]["automountServiceAccountToken"] = True
            if self.fault == "rs_duplicate":
                value["items"].append(copy.deepcopy(value["items"][0]))
            if self.fault == "old_hidden_label":
                old = copy.deepcopy(value["items"][0])
                old["metadata"]["name"] = "old-callback-rs"
                old["metadata"]["uid"] = "old-callback-rs-uid"
                value["items"].append(old)
            return value
        if args[1] == "configmap":
            return {"metadata": {"name": SOURCE_NAME, "namespace": "free5gc-onprem",
                                 "uid": "configmap-uid"},
                    "immutable": True,
                    "data": {**SOURCE_DATA, **({"other": "injected"} if self.fault == "source_drift" else {})}}
        value = super().get(*args)
        if args[1] == "pods":
            if self.fault == "old_hidden_label":
                hidden = copy.deepcopy(next(p for p in value["items"] if p["metadata"]["name"].startswith(
                    "cityverse-af-callback-")))
                hidden["metadata"].update(name="renamed-old-callback", uid="old-hidden-pod",
                    labels={"pod-template-hash": "oldhash"},
                    ownerReferences=[{"apiVersion": "apps/v1", "kind": "ReplicaSet",
                                      "controller": True, "name": "old-callback-rs",
                                      "uid": "old-callback-rs-uid"}])
                value["items"].append(hidden)
            for pod in value["items"]:
                if pod["metadata"]["name"].startswith("cityverse-af-callback-"):
                    template = self._template()
                    pod["metadata"].update(labels={**template["metadata"]["labels"],
                                                    "pod-template-hash": "hash123"},
                                           annotations={**template["metadata"]["annotations"],
                                               "k8s.v1.cni.cncf.io/network-status": "[]"},
                                           ownerReferences=[{"apiVersion": "apps/v1", "kind": "ReplicaSet",
                                               "controller": True, "name": "callback-rs", "uid": "rs-uid"}])
                    pod["spec"] = copy.deepcopy(template["spec"])
                    pod["spec"].update({"nodeName": "cv5g-cp", "enableServiceLinks": True,
                        "preemptionPolicy": "PreemptLowerPriority", "priority": 0,
                        "serviceAccount": "default", "serviceAccountName": "default",
                        "tolerations": [
                            {"effect": "NoExecute", "key": "node.kubernetes.io/not-ready",
                             "operator": "Exists", "tolerationSeconds": 300},
                            {"effect": "NoExecute", "key": "node.kubernetes.io/unreachable",
                             "operator": "Exists", "tolerationSeconds": 300}]})
                    if self.fault == "pod_owner":
                        pod["metadata"]["ownerReferences"][0]["uid"] = "other-rs"
                    if self.fault == "pod_annotation":
                        pod["metadata"]["annotations"]["checksum/callback-source"] = "0" * 64
                    if self.fault == "pod_volume":
                        pod["spec"]["volumes"][1]["persistentVolumeClaim"]["claimName"] = "other"
                    if self.fault == "pod_default":
                        pod["spec"]["serviceAccountName"] = "privileged"
        return value

    def _template(self):
        return {"metadata": {"labels": {"app.kubernetes.io/name": "cityverse-af-callback"},
                             "annotations": {"checksum/callback-source": SOURCE_SHA}},
                "spec": {"automountServiceAccountToken": False,
                         "nodeSelector": {"kubernetes.io/hostname": "cv5g-cp"},
                         "volumes": [{"name": "source", "configMap": {
                             "name": SOURCE_NAME}},
                             {"name": "state", "persistentVolumeClaim": {
                                 "claimName": "cityverse-af-callback"}}],
                         "containers": [{"name": "callback", "volumeMounts": [
                             {"name": "source", "mountPath": "/opt/cityverse/backend", "readOnly": True},
                             {"name": "state", "mountPath": "/state"}],
                             "env": [{"name": "CITYVERSE_AF_RECOVERY_FENCE", "value": "1"},
                                     {"name": "CITYVERSE_AF_POD_UID", "valueFrom": {
                                         "fieldRef": {"fieldPath": "metadata.uid"}}}]}]}}

    def read_callback_lineage(self):
        self.lineage_reads += 1
        pvc, pv = super().read_callback_lineage()
        if self.fault == "pvc_drift" and self.lineage_reads > 1:
            pvc["metadata"]["uid"] = "replacement-pvc"
        return pvc, pv

    def read_callback_fence_receipt(self, _pod):
        self.fence_reads += 1
        value = {"source": "native-callback-current-epoch/v1", "podUid": "uid-callback",
                 "fenceEpoch": EPOCH, "observedAt": NOW,
                 "readWriteFence": "active", "inFlight": 0, "actions": 0,
                 "receipts": 0, "journalSha256": "a" * 64,
                 "complete": True, "atomicSnapshot": True}
        if self.fault == "missing":
            raise EvidenceUnavailable("Callback loopback fence receipt unavailable")
        if self.fault == "replay":
            value["podUid"] = "old-callback-pod"
        if self.fault == "stale":
            value["observedAt"] = NOW - 100
        if self.fault == "hash":
            value["journalSha256"] = "b" * 64
        if self.fault == "writer_lock":
            value["readWriteFence"] = "unavailable"
        if self.fault == "inflight":
            value["inFlight"] = 1
        if self.fault == "nonzero":
            value["actions"] = 1
        if self.fault == "epoch_drift" and self.fence_reads > 1:
            value["fenceEpoch"] = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
        return value


def observe(fault=None):
    transport = FencedTransport(fault)
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1", transport=transport,
        gnb_driver=FakeGnb(NOW), round_owner=FakeRound(), policy_owner=FakePolicy(),
        clock=lambda: NOW)
    return observer, transport


def test_callback_receipt_matches_pod_pvc_pv_and_journal_twice():
    observer, transport = observe()
    value = observer.observe()
    callback = value["callback"]
    assert callback["source"] == "native-callback-current-epoch/v1"
    assert callback["fenceEpoch"] == EPOCH and callback["podUid"] == "uid-callback"
    assert callback["pvcUid"] == "pvc-uid" and callback["pvUid"] == "pv-uid"
    assert callback["readWriteFence"] == "active" and callback["inFlight"] == 0
    assert callback["recordsSha256"] == "a" * 64
    assert callback["sourceChecksum"] == SOURCE_SHA
    assert callback["deploymentUid"] == "deployment-uid"
    assert callback["replicaSetUid"] == "rs-uid"
    assert callback["configMapUid"] == "configmap-uid"
    assert callback["sourceConfigMapName"] == SOURCE_NAME
    assert callback["pending"] == callback["unfinished"] == 0
    assert transport.fence_reads == 2


@pytest.mark.parametrize("fault,reason", [
    ("missing", "unavailable"), ("replay", "identity or journal"),
    ("stale", "identity or journal"), ("hash", "identity or journal"),
    ("writer_lock", "identity or journal"), ("inflight", "identity or journal"),
    ("nonzero", "identity or journal"), ("epoch_drift", "epoch or journal"),
    ("pvc_drift", "lineage"),
    ("deployment_strategy", "Deployment"), ("rs_owner", "ReplicaSet"),
    ("rs_template", "ReplicaSet"), ("rs_duplicate", "ambiguous"),
    ("pod_owner", "ReplicaSet owner ambiguous"), ("pod_annotation", "ConfigMap"),
    ("pod_volume", "pinned journal claim"), ("pod_default", "API defaults"),
    ("source_drift", "ConfigMap"),
    ("old_hidden_label", "overlap"),
])
def test_callback_fence_faults_fail_closed(fault, reason):
    observer, _ = observe(fault)
    with pytest.raises(EvidenceUnavailable, match=reason):
        observer.observe()


def test_callback_transport_uses_exact_pod_and_loopback_only():
    commands = []
    def runner(command, **_kwargs):
        commands.append(command)
        return type("Result", (), {"returncode": 0, "stdout": '{"source":"x"}'})()
    transport = KubectlReadOnlyTransport(runner)
    assert transport.read_callback_fence_receipt("cityverse-af-callback-abc") == {"source": "x"}
    assert "127.0.0.1:9082/internal/recovery-fence" in commands[0][-1]
    with pytest.raises(EvidenceUnavailable, match="Pod name"):
        transport.read_callback_fence_receipt("other-pod")
    assert len(commands) == 1
