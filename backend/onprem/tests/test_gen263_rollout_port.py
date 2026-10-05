"""Offline fault injection for the exceptional rollout port."""
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
import json
import subprocess

import pytest

from backend.onprem.runtime.gen263_rollout_port import (
    Gen263KubernetesRolloutPort, TARGETS, PCF_POD_UID_ENV, PCF_QUARANTINE_ENV,
    PCF_RECEIPT_PROBE, _sha256)
from backend.onprem.runtime.ue import EvidenceUnavailable

OLD = "sha256:" + "a" * 64
NEW = "sha256:" + "b" * 64
OLD_IMAGE = "docker.io/example@" + OLD
NEW_IMAGE = "docker.io/cityverse/pcf@" + NEW
OLD_TEMPLATE = {"metadata": {"annotations": {}},
                "spec": {"containers": [{"name": "pcf", "image": OLD_IMAGE}],
                         "initContainers": [{"name": "pcf-init", "image": OLD_IMAGE}],
                         "volumes": [{"name": name, "emptyDir": {}}
                                     for name in ("config", "cert", "state")]}}
CANDIDATE = deepcopy(OLD_TEMPLATE)
CANDIDATE["spec"]["containers"][0].update(
    image=NEW_IMAGE, env=[PCF_POD_UID_ENV, PCF_QUARANTINE_ENV],
    readinessProbe=PCF_RECEIPT_PROBE)
SA_NAME = "kube-api-access-abc12"
SA_MOUNT = {"name": SA_NAME,
            "mountPath": "/var/run/secrets/kubernetes.io/serviceaccount",
            "readOnly": True}
SA_VOLUME = {"name": SA_NAME, "projected": {"defaultMode": 420, "sources": [
    {"serviceAccountToken": {"expirationSeconds": 3607, "path": "token"}},
    {"configMap": {"name": "kube-root-ca.crt",
                   "items": [{"key": "ca.crt", "path": "ca.crt"}]}},
    {"downwardAPI": {"items": [{"path": "namespace", "fieldRef": {
        "apiVersion": "v1", "fieldPath": "metadata.namespace"}}]}}]}}
TOLERATIONS = [{"key": key, "operator": "Exists", "effect": "NoExecute",
                "tolerationSeconds": 300}
               for key in ("node.kubernetes.io/not-ready",
                           "node.kubernetes.io/unreachable")]


def intent(kind):
    value = {"kind": kind, "phase": "intent", "oldPodUid": "pod-old",
             "oldBootEpoch": "epoch-old", "expectedImageDigest": OLD}
    if kind == "pcf_rollout":
        value.update(targetImageDigest=NEW, reviewedTemplateSha256=_sha256(CANDIDATE),
                     registryProvenanceSha256="f" * 64)
    return value


class FakeRunner:
    def __init__(self, *, pre_fault=None, post_fault=None, ready_after=1):
        self.pre_fault, self.post_fault, self.ready_after = pre_fault, post_fault, ready_after
        self.calls, self.template, self.polls = [], None, 0

    def _pod(self, deployment, container, new=False):
        image = NEW_IMAGE if new else OLD_IMAGE
        digest = NEW if new else OLD
        uid = "pod-new" if new else "pod-old"
        epoch = "epoch-new" if new else "epoch-old"
        if not new and self.pre_fault == "pod_uid":
            uid = "wrong"
        if not new and self.pre_fault == "pod_epoch":
            epoch = "wrong"
        if new and self.post_fault == "same_epoch":
            epoch = "epoch-old"
        if new and self.post_fault == "wrong_image":
            digest = OLD
        rs_uid = deployment + ("-rs-new" if new else "-rs-old")
        rs_name = deployment + ("-new-rs" if new else "-old-rs")
        if (new and self.post_fault == "wrong_owner"
                or not new and self.pre_fault == "wrong_owner"):
            rs_uid = "foreign-rs"
        if new and self.post_fault == "replayed_rs":
            rs_uid, rs_name = deployment + "-rs-old", deployment + "-old-rs"
        spec = deepcopy(CANDIDATE["spec"] if new else OLD_TEMPLATE["spec"])
        target = spec["containers"][0]
        target["name"] = container
        for row in spec["containers"] + spec["initContainers"]:
            row["volumeMounts"] = [deepcopy(SA_MOUNT)]
        spec["volumes"].append(deepcopy(SA_VOLUME))
        spec.update(enableServiceLinks=True, preemptionPolicy="PreemptLowerPriority",
                    priority=0, serviceAccount="default", serviceAccountName="default",
                    nodeName="node-1", tolerations=deepcopy(TOLERATIONS))
        fault = self.post_fault if new else self.pre_fault
        if fault in ("new_pod_env", "old_pod_env"):
            target["env"] = []
        if fault in ("new_pod_probe", "old_pod_probe"):
            target["readinessProbe"] = True
        for suffix, field, value in (
                ("command", "command", ["/bin/true"]),
                ("args", "args", ["--unexpected"]),
                ("volume_mounts", "volumeMounts", [{"name": "unexpected", "mountPath": "/tmp/x"}]),
                ("ports", "ports", [{"containerPort": 9999}])):
            if fault == ("new_pod_" if new else "old_pod_") + suffix:
                target[field] = value
        pod_prefix = "new_pod_" if new else "old_pod_"
        if fault == pod_prefix + "sidecar":
            spec["containers"].append({"name": "rogue", "image": image})
        if fault == pod_prefix + "volume":
            spec["volumes"].append({"name": "rogue", "emptyDir": {}})
        if fault == pod_prefix + "init":
            spec["initContainers"].append({"name": "rogue-init", "image": image})
        if fault == pod_prefix + "sa_source":
            spec["volumes"][-1]["projected"]["sources"][0]["serviceAccountToken"]["path"] = "rogue"
        if fault == pod_prefix + "sa_mount":
            target["volumeMounts"][0]["readOnly"] = False
        if fault == pod_prefix + "sa_init_mount":
            spec["initContainers"][0]["volumeMounts"][0]["mountPath"] = "/tmp/rogue"
        if fault == pod_prefix + "sa_default_mode":
            spec["volumes"][-1]["projected"]["defaultMode"] = 511
        if fault == pod_prefix + "sa_config":
            spec["volumes"][-1]["projected"]["sources"][1]["configMap"]["name"] = "rogue"
        if fault == pod_prefix + "sa_downward":
            spec["volumes"][-1]["projected"]["sources"][2]["downwardAPI"]["items"][0]["path"] = "rogue"
        if fault == pod_prefix + "default":
            spec["enableServiceLinks"] = False
        if fault == pod_prefix + "toleration":
            spec["tolerations"][0]["tolerationSeconds"] = 301
        if fault == pod_prefix + "unknown_field":
            spec["hostNetwork"] = True
        host_ip = "10.0.0.2" if fault == pod_prefix + "node_host" else "10.0.0.1"
        return {"metadata": {"name": deployment + ("-new" if new else "-old"),
                             "namespace": "free5gc-onprem", "uid": uid,
                             "ownerReferences": [{"apiVersion": "apps/v1",
                                 "kind": "ReplicaSet", "controller": True,
                                 "name": rs_name, "uid": rs_uid}]},
                "spec": spec,
                "status": {"phase": "Running", "hostIP": host_ip, "containerStatuses": [{
                    "name": container, "ready": True, "imageID": "example@" + digest,
                    "state": {"running": {"startedAt": epoch}}}]}}

    def _rs(self, deployment, container, new=False):
        spec = deepcopy(CANDIDATE["spec"] if new else OLD_TEMPLATE["spec"])
        target = spec["containers"][0]
        target["name"] = container
        fault = self.post_fault if new else self.pre_fault
        if fault in ("new_rs_env", "old_rs_env"):
            target["env"] = []
        if fault in ("new_rs_probe", "old_rs_probe"):
            target["readinessProbe"] = True
        for suffix, field, value in (
                ("command", "command", ["/bin/true"]),
                ("args", "args", ["--unexpected"]),
                ("volume_mounts", "volumeMounts", [{"name": "unexpected", "mountPath": "/tmp/x"}]),
                ("ports", "ports", [{"containerPort": 9999}])):
            if fault == ("new_rs_" if new else "old_rs_") + suffix:
                target[field] = value
        rs_prefix = "new_rs_" if new else "old_rs_"
        if fault == rs_prefix + "sidecar":
            spec["containers"].append({"name": "rogue", "image": target["image"]})
        if fault == rs_prefix + "volume":
            spec["volumes"].append({"name": "rogue", "emptyDir": {}})
        if fault == rs_prefix + "init":
            spec["initContainers"].append({"name": "rogue-init", "image": target["image"]})
        return {"metadata": {"name": deployment + ("-new-rs" if new else "-old-rs"),
                 "namespace": "free5gc-onprem",
                 "uid": deployment + ("-rs-new" if new else "-rs-old"),
                 "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment",
                     "controller": True, "name": deployment, "uid": "deployment-uid"}]},
                "spec": {"template": {"spec": spec}}}

    def __call__(self, command, **_kwargs):
        self.calls.append(command)
        action = command[command.index("--namespace") + 2:]
        if action[:2] == ["get", "pods"]:
            pods = [self._pod(dep, container) for dep, container in TARGETS.values()]
            if self.template is not None and self.polls >= self.ready_after:
                fresh = self._pod(*TARGETS["pcf_rollout"], new=True)
                if self.post_fault == "overlap":
                    pods.append(fresh)
                else:
                    pods[0] = fresh
            return subprocess.CompletedProcess(command, 0, json.dumps({"items": pods}), "")
        if action[:2] == ["get", "replicasets"]:
            sets = [self._rs(dep, container) for dep, container in TARGETS.values()]
            if self.template is not None:
                sets.append(self._rs(*TARGETS["pcf_rollout"], new=True))
            if (self.pre_fault == "wrong_rs_owner"
                    or self.post_fault == "wrong_rs_owner" and self.template is not None):
                target = sets[-1] if self.template is not None else sets[0]
                target["metadata"]["ownerReferences"][0]["uid"] = "foreign-deployment"
            if self.post_fault == "missing_rs" and self.template is not None:
                sets.pop()
            return subprocess.CompletedProcess(command, 0, json.dumps({"items": sets}), "")
        if action[:2] == ["get", "node"]:
            return subprocess.CompletedProcess(command, 0, json.dumps({
                "metadata": {"name": "node-1"},
                "status": {"addresses": [{"type": "InternalIP", "address": "10.0.0.1"}]}}), "")
        kind = next(k for k, (deployment, _) in TARGETS.items() if deployment == action[2])
        if action[:2] == ["get", "deployment"]:
            deployment, container = TARGETS[kind]
            after = kind == "pcf_rollout" and self.template is not None
            if after:
                self.polls += 1
            template = deepcopy(self.template if after else OLD_TEMPLATE)
            template["spec"]["containers"][0]["name"] = container
            if not after and self.pre_fault == "template_image":
                template["spec"]["containers"][0]["image"] = "wrong@" + OLD
            if after and self.post_fault == "template_drift":
                template["metadata"]["annotations"]["unreviewed"] = "x"
            generation = 6 if after else 5
            if after and self.post_fault == "generation_drift":
                generation = 7
            ready = not after or self.polls >= self.ready_after
            if self.pre_fault == "rollout_ready":
                ready = False
            status = {"observedGeneration": generation if ready else 4,
                      "replicas": 1, "readyReplicas": 1 if ready else 0,
                      "updatedReplicas": 1 if ready else 0,
                      "availableReplicas": 1 if ready else 0}
            return subprocess.CompletedProcess(command, 0, json.dumps({
                "metadata": {"name": deployment, "namespace": "free5gc-onprem",
                             "uid": "deployment-uid", "resourceVersion": "11" if after else "10",
                             "generation": generation},
                "spec": {"replicas": 1, "strategy": {"type": "RollingUpdate" if self.pre_fault == "strategy" else "Recreate"},
                         "template": template}, "status": status}), "")
        if action[:2] == ["patch", "deployment"]:
            if self.pre_fault == "patch_error":
                raise subprocess.TimeoutExpired(command, 20)
            operations = json.loads(command[command.index("-p") + 1])
            if kind == "pcf_rollout":
                self.template = deepcopy(operations[-1]["value"])
                annotations = self.template["metadata"]["annotations"]
            else:
                annotations = {"cityverse.io/gen263-exceptional-rollout": operations[-1]["value"]}
            return subprocess.CompletedProcess(command, 0, json.dumps({
                "metadata": {"uid": "deployment-uid",
                             "resourceVersion": "10" if self.pre_fault == "patch_ambiguous" else "11",
                             "generation": 6 if kind == "pcf_rollout" else 5},
                "spec": {"template": self.template if kind == "pcf_rollout" else
                         {"metadata": {"annotations": annotations}}}}), "")
        raise AssertionError(command)


def make_port(tmp_path, runner, *, candidate=CANDIDATE, clock=None):
    config = tmp_path / "kubeconfig"
    config.write_text("fake")
    options = {"kubeconfig": config, "runner": runner,
               "reviewed_pcf_template": candidate,
               "reviewed_pcf_template_sha256": _sha256(candidate),
               "rollout_timeout_seconds": 6}
    if clock is not None:
        options.update(clock=clock, sleep=lambda _seconds: None)
    return Gen263KubernetesRolloutPort(**options)


def test_reviewed_pcf_image_transition_waits_for_exact_new_ready_pod(tmp_path):
    runner = FakeRunner(ready_after=3)
    port = make_port(tmp_path, runner, clock=lambda: runner.polls)
    outcome = port.execute("pcf_rollout", intent("pcf_rollout"))
    assert (outcome["newPodUid"], outcome["newBootEpoch"],
            outcome["newImageDigest"], outcome["deploymentGeneration"]) == (
            "pod-new", "epoch-new", NEW, 6)
    assert runner.polls == 3
    patch = next(c for c in runner.calls if "patch" in c)
    operations = json.loads(patch[patch.index("-p") + 1])
    assert {"op": "test", "path": "/spec/template", "value": OLD_TEMPLATE} in operations
    assert {"op": "test", "path": "/metadata/resourceVersion", "value": "10"} in operations
    assert operations[-1]["value"]["spec"]["containers"][0]["image"] == NEW_IMAGE
    with pytest.raises(EvidenceUnavailable, match="already attempted"):
        port.execute("pcf_rollout", intent("pcf_rollout"))


@pytest.mark.parametrize("kind", ["amf_rollout", "v2x_gnb_rollout"])
def test_other_nf_remain_annotation_only(tmp_path, kind):
    runner = FakeRunner()
    port = make_port(tmp_path, runner)
    assert port.execute(kind, intent(kind))["accepted"] is True
    patch = next(c for c in runner.calls if "patch" in c)
    operations = json.loads(patch[patch.index("-p") + 1])
    assert all(op["path"] != "/spec/template" or op["op"] == "test" for op in operations)
    assert len(runner.calls) == 5


@pytest.mark.parametrize("fault", ["pod_uid", "pod_epoch", "template_image",
                                    "rollout_ready", "strategy", "patch_ambiguous",
                                    "patch_error", "wrong_owner", "wrong_rs_owner",
                                    "old_pod_env", "old_pod_probe",
                                    "old_rs_env", "old_rs_probe",
                                    *[kind + suffix for kind in ("old_pod_", "old_rs_")
                                      for suffix in ("command", "args", "volume_mounts", "ports",
                                                     "sidecar", "volume", "init")],
                                    *["old_pod_" + suffix for suffix in
                                      ("sa_source", "sa_mount", "sa_init_mount",
                                       "sa_default_mode", "sa_config", "sa_downward",
                                       "default", "toleration", "unknown_field", "node_host")]])
def test_prepatch_drift_and_ambiguous_ack_are_one_shot(tmp_path, fault):
    runner = FakeRunner(pre_fault=fault)
    port = make_port(tmp_path, runner)
    with pytest.raises((EvidenceUnavailable, subprocess.TimeoutExpired)):
        port.execute("pcf_rollout", intent("pcf_rollout"))
    count = len(runner.calls)
    with pytest.raises(EvidenceUnavailable, match="already attempted"):
        port.execute("pcf_rollout", intent("pcf_rollout"))
    assert len(runner.calls) == count


@pytest.mark.parametrize("fault", ["overlap", "wrong_image", "same_epoch",
                                    "template_drift", "generation_drift", "wrong_owner",
                                    "wrong_rs_owner", "missing_rs", "replayed_rs",
                                    "new_pod_env", "new_pod_probe",
                                    "new_rs_env", "new_rs_probe",
                                    *[kind + suffix for kind in ("new_pod_", "new_rs_")
                                      for suffix in ("command", "args", "volume_mounts", "ports",
                                                     "sidecar", "volume", "init")],
                                    *["new_pod_" + suffix for suffix in
                                      ("sa_source", "sa_mount", "sa_init_mount",
                                       "sa_default_mode", "sa_config", "sa_downward",
                                       "default", "toleration", "unknown_field", "node_host")]])
def test_postpatch_drift_blocks_replay(tmp_path, fault):
    runner = FakeRunner(post_fault=fault)
    port = make_port(tmp_path, runner)
    with pytest.raises(EvidenceUnavailable):
        port.execute("pcf_rollout", intent("pcf_rollout"))
    count = len(runner.calls)
    with pytest.raises(EvidenceUnavailable, match="already attempted"):
        port.execute("pcf_rollout", intent("pcf_rollout"))
    assert len(runner.calls) == count


def test_timeout_is_bounded_and_terminal(tmp_path):
    runner = FakeRunner(ready_after=100)
    ticks = iter(range(20))
    port = make_port(tmp_path, runner, clock=lambda: next(ticks))
    with pytest.raises(EvidenceUnavailable, match="timed out"):
        port.execute("pcf_rollout", intent("pcf_rollout"))
    with pytest.raises(EvidenceUnavailable, match="already attempted"):
        port.execute("pcf_rollout", intent("pcf_rollout"))


def test_concurrent_replay_cannot_patch_twice(tmp_path):
    runner = FakeRunner()
    port = make_port(tmp_path, runner)
    def attempt(_):
        try:
            return port.execute("pcf_rollout", intent("pcf_rollout"))["accepted"]
        except EvidenceUnavailable:
            return False
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(attempt, range(2))) == [False, True]
    assert sum("patch" in command for command in runner.calls) == 1


@pytest.mark.parametrize("fault", ["missing_sha", "wrong_sha", "wrong_digest", "extra_edit"])
def test_reviewed_candidate_is_exact(tmp_path, fault):
    runner = FakeRunner()
    candidate = deepcopy(CANDIDATE)
    if fault == "wrong_digest":
        candidate["spec"]["containers"][0]["image"] = "docker.io/cityverse/pcf@sha256:" + "c" * 64
    if fault == "extra_edit":
        candidate["spec"]["serviceAccountName"] = "unreviewed"
    port = make_port(tmp_path, runner, candidate=candidate)
    request = intent("pcf_rollout")
    if fault == "missing_sha":
        request.pop("reviewedTemplateSha256")
    if fault == "wrong_sha":
        request["reviewedTemplateSha256"] = "c" * 64
    if fault in {"wrong_digest", "extra_edit"}:
        request["reviewedTemplateSha256"] = _sha256(candidate)
    with pytest.raises(EvidenceUnavailable):
        port.execute("pcf_rollout", request)
    assert not any("patch" in call for call in runner.calls)
