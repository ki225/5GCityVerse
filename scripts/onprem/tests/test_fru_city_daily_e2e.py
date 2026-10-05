import importlib.util
import copy
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import yaml

SPEC = importlib.util.spec_from_file_location("fru_e2e", Path(__file__).parents[1] / "fru_city_daily_e2e.py")
mod = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(mod)


def manifest():
    docs = []
    for index, name in enumerate(mod.SLICES, 1):
        config = {"gnb": {"gnbName": f"cv-fru-{name}", "ranN2Ip": f"172.22.2.{30+index}",
                  "ranN3Ip": f"172.22.{30+index}.31", "amfN2Ip": "172.22.2.10",
                  "upfN3Ip": f"172.22.{30+index}.10", "amfN2Port": 38412, "upfN3Port": 2152}}
        networks = [{"name":"n2","interface":"n2","ips":[f"172.22.2.{30+index}/24"]},
                    {"name":f"n3-{name}","interface":"n3","ips":[f"172.22.{30+index}.31/24"]}]
        docs += [
            {"kind":"ConfigMap","metadata":{"name":f"gnb-{name}-config","namespace":"free5gc-onprem"},"data":{"gnb.json":json.dumps(config)}},
            {"kind":"Deployment","metadata":{"name":f"gnb-{name}","namespace":"free5gc-onprem"},"spec":{"template":{"metadata":{"annotations":{"k8s.v1.cni.cncf.io/networks":json.dumps(networks)}},"spec":{"containers":[{"name":f"gnb-{name}","image":mod.GNB_IMAGE,"command":["/bin/sh","-c","exec ./free-ran-ue gnb -c /etc/cityverse/gnb.json"]}]}}}},
            {"kind":"Service","metadata":{"name":f"gnb-{name}","namespace":"free5gc-onprem"},"spec":{"clusterIP":"None","ports":[{"name":"control","port":31413,"targetPort":31413,"protocol":"TCP"},{"name":"data","port":31414,"targetPort":31414,"protocol":"UDP"}]}}
        ]
    docs.append({"kind": "ConfigMap", "metadata": {"name": "cityverse-ran-evidence-source", "namespace": "free5gc-onprem"},
                 "data": {"evidence_endpoint.py": "read-only endpoint"}})
    for doc in docs:
        if doc["kind"] == "Deployment":
            doc["spec"]["replicas"] = 1
    return docs


def test_exact_four_slice_free_ran_contract_passes():
    assert mod.validate_manifest(manifest(), "free5gc-onprem")["status"] == "passed"


def test_renderer_digest_is_single_source_of_truth():
    runtime = __import__("runpy").run_path(str(mod.RUNTIME))
    assert mod.GNB_IMAGE == runtime["FREE_RAN_UE_GNB_IMAGE"]
    docs = manifest()
    next(d for d in docs if d["kind"] == "Deployment")["spec"]["template"]["spec"]["containers"][0]["image"] = "docker.io/alonza0314/free-ran-ue@sha256:" + "7" * 64
    assert mod.validate_manifest(docs, "free5gc-onprem")["status"] == "failed"


def live_manifest():
    docs = copy.deepcopy(manifest())
    for doc in docs:
        doc["metadata"]["uid"] = "live-" + doc["metadata"]["name"]
        if doc["kind"] == "Deployment":
            doc["metadata"]["generation"] = 1
            doc["spec"]["replicas"] = 1
            doc["status"] = {"observedGeneration": 1, "readyReplicas": 1,
                             "updatedReplicas": 1, "availableReplicas": 1}
    return docs


def test_existing_formal_gnbs_pass_exact_read_only_gate():
    result = mod.validate_live_gnbs(manifest(), live_manifest(), "free5gc-onprem")
    assert result["status"] == "passed"
    assert result["applyDecision"] == "skip-reviewed-apply"
    assert result["expectedObjects"] == result["liveObjects"] == 13


@pytest.mark.parametrize("change", ["missing", "extra", "old-image", "changed-config", "missing-uid", "not-ready"])
def test_formal_gnb_drift_stops_run(change):
    live = live_manifest()
    if change == "missing":
        live.pop()
    elif change == "extra":
        live.append({"kind": "Service", "metadata": {"name": "gnb-shadow", "namespace": "free5gc-onprem", "uid": "other"}, "spec": {}})
    elif change == "old-image":
        next(d for d in live if d["kind"] == "Deployment")["spec"]["template"]["spec"]["containers"][0]["image"] = "retired-image"
    elif change == "changed-config":
        next(d for d in live if d["kind"] == "ConfigMap")["data"]["gnb.json"] = "{}"
    elif change == "missing-uid":
        del live[0]["metadata"]["uid"]
    else:
        next(d for d in live if d["kind"] == "Deployment")["status"]["readyReplicas"] = 0
    result = mod.validate_live_gnbs(manifest(), live, "free5gc-onprem")
    assert result["status"] == "failed"
    assert result["applyDecision"] == "stop-for-operator-review"


def test_live_gate_uses_explicit_context_and_read_only_get(tmp_path, monkeypatch):
    manifest_path = tmp_path / "runtime.yaml"
    manifest_path.write_text(yaml.safe_dump_all(manifest()), encoding="utf-8")
    kubectl, kubeconfig = tmp_path / "kubectl", tmp_path / "kubeconfig"
    kubectl.touch()
    kubeconfig.touch()
    commands = []
    def fake_get(command, **kwargs):
        commands.append(command)
        return json.dumps({"items": live_manifest()})
    monkeypatch.setattr(mod.subprocess, "check_output", fake_get)
    args = SimpleNamespace(kubectl=kubectl, kubeconfig=kubeconfig,
                           context="cityverse-kubeadm-lab", namespace="free5gc-onprem",
                           manifest=manifest_path, output=tmp_path / "review.json",
                           allow_reviewed_package_equivalence=False)
    assert mod.check_live_gnbs(args)["status"] == "passed"
    assert commands[0][1:] == ["--kubeconfig", str(kubeconfig.resolve()),
                              "--context", "cityverse-kubeadm-lab", "-n", "free5gc-onprem",
                              "get", "deployments,services,configmaps", "-o", "json"]
    assert args.output.is_file()


def test_live_gate_requires_explicit_clients(tmp_path):
    args = SimpleNamespace(kubectl=tmp_path / "missing", kubeconfig=tmp_path / "missing-too")
    with pytest.raises(ValueError, match="explicit kubectl and kubeconfig"):
        mod.check_live_gnbs(args)


def reviewable_manifests():
    desired = manifest()
    source = next(d for d in desired if d["metadata"]["name"] == "cityverse-ran-evidence-source")
    source["data"] = {"onprem__api__evidence_endpoint.py": "same source bytes"}
    new_checksum = hashlib.sha256(json.dumps(source["data"], sort_keys=True).encode()).hexdigest()
    for doc in desired:
        if doc["kind"] != "Deployment":
            continue
        doc["spec"]["replicas"] = 1
        template = doc["spec"]["template"]
        template["metadata"]["annotations"]["checksum/ran-evidence"] = new_checksum
        template["spec"]["containers"].append({"name": "gnb-evidence",
            "command": ["python", "-m", "backend.onprem.api.evidence_endpoint"]})
        template["spec"]["volumes"] = [{"name": "ran-evidence-source", "configMap": {
            "name": "cityverse-ran-evidence-source", "items": [{"key": "onprem__api__evidence_endpoint.py",
                                                        "path": "onprem/api/evidence_endpoint.py"}]}}]
    live = copy.deepcopy(desired)
    old_source = next(d for d in live if d["metadata"]["name"] == "cityverse-ran-evidence-source")
    old_source["data"] = {"onprem_evidence_endpoint.py": "same source bytes"}
    old_checksum = hashlib.sha256(json.dumps(old_source["data"], sort_keys=True).encode()).hexdigest()
    for doc in live:
        doc["metadata"]["uid"] = "live-" + doc["metadata"]["name"]
        if doc["kind"] != "Deployment":
            continue
        doc["metadata"]["generation"] = 3
        doc["status"] = {"observedGeneration": 3, "readyReplicas": 1,
                         "updatedReplicas": 1, "availableReplicas": 1}
        template = doc["spec"]["template"]
        template["metadata"]["annotations"]["checksum/ran-evidence"] = old_checksum
        template["spec"]["containers"][1]["command"] = ["python", "-m", "backend.onprem_evidence_endpoint"]
        del template["spec"]["volumes"][0]["configMap"]["items"]
    return desired, live


def test_reviewed_package_equivalence_is_explicit_and_sha_bound():
    desired, live = reviewable_manifests()
    assert mod.validate_live_gnbs(desired, live, "free5gc-onprem")["status"] == "failed"
    result = mod.validate_live_gnbs(desired, live, "free5gc-onprem", True)
    assert result["status"] == "passed"
    assert result["reviewMode"] == "reviewed-package-equivalence"
    assert result["evidenceSourceSha256"] == hashlib.sha256(b"same source bytes").hexdigest()


@pytest.mark.parametrize("drift", ["source", "checksum", "command", "items", "ready", "generation",
                                   "uid", "image", "config", "service", "service-extra",
                                   "container-extra", "networks", "extra-key"])
def test_reviewed_equivalence_rejects_other_drift(drift):
    desired, live = reviewable_manifests()
    dep = next(d for d in live if d["kind"] == "Deployment")
    cm = next(d for d in live if d["metadata"]["name"] == "cityverse-ran-evidence-source")
    if drift == "source": cm["data"]["onprem_evidence_endpoint.py"] += " changed"
    elif drift == "checksum": dep["spec"]["template"]["metadata"]["annotations"]["checksum/ran-evidence"] = "bad"
    elif drift == "command": dep["spec"]["template"]["spec"]["containers"][1]["command"] = ["sh", "-c", "true"]
    elif drift == "items": dep["spec"]["template"]["spec"]["volumes"][0]["configMap"]["items"] = []
    elif drift == "ready": dep["status"]["readyReplicas"] = 0
    elif drift == "generation": dep["status"]["observedGeneration"] = 2
    elif drift == "uid": del dep["metadata"]["uid"]
    elif drift == "image": dep["spec"]["template"]["spec"]["containers"][0]["image"] = "wrong"
    elif drift == "config": next(d for d in live if d["metadata"]["name"] == "gnb-embb-config")["data"]["gnb.json"] = "{}"
    elif drift == "service": next(d for d in live if d["kind"] == "Service")["spec"]["ports"] = []
    elif drift == "service-extra": next(d for d in live if d["kind"] == "Service")["spec"]["externalIPs"] = ["203.0.113.1"]
    elif drift == "container-extra": dep["spec"]["template"]["spec"]["containers"][0]["args"] = ["unexpected"]
    elif drift == "networks": dep["spec"]["template"]["metadata"]["annotations"]["k8s.v1.cni.cncf.io/networks"] = "[]"
    else: cm["data"]["unexpected.py"] = "extra"
    result = mod.validate_live_gnbs(desired, live, "free5gc-onprem", True)
    assert result["status"] == "failed"
    assert result["applyDecision"] == "stop-for-operator-review"


def test_ueransim_or_wrong_network_fails_closed():
    docs = manifest()
    dep = next(d for d in docs if d["kind"] == "Deployment")
    dep["spec"]["template"]["spec"]["containers"][0]["command"] = ["/ueransim/nr-gnb"]
    assert mod.validate_manifest(docs, "free5gc-onprem")["status"] == "failed"


def test_live_readiness_requires_terminal_clean_native_state(monkeypatch):
    replies = iter([{"runtimeSelector":"kubeadm","kubernetes":{"mutationsEnabled":True}},
                    {"runtime":"kubeadm","status":"stopped","errors":[]}])
    monkeypatch.setattr(mod, "get_json", lambda *_: next(replies))
    assert mod.validate_live("http://local")["status"] == "passed"
    replies = iter([{"runtimeSelector":"kubeadm","mutationsEnabled":True,
                     "kubernetes":{"mutationsEnabled":False}},
                    {"runtime":"kubeadm","status":"starting","errors":["bad"]}])
    monkeypatch.setattr(mod, "get_json", lambda *_: next(replies))
    assert mod.validate_live("http://local")["status"] == "failed"


def test_controlled_plan_has_owner_timeouts_cleanup_and_all_evidence(tmp_path):
    with pytest.raises(ValueError):
        mod.controlled_plan("operator", tmp_path)
    plan = mod.controlled_plan("alice", tmp_path)
    assert plan["cleanupOwner"] == "alice"
    assert all(stage["timeoutSeconds"] > 0 for stage in plan["stages"])
    names = {stage["name"] for stage in plan["stages"]}
    assert {"single-ue-native", "daily-ui-native-baseline", "normal-deregistration",
            "preflight-benchmark-objects-absent", "live-formal-gnb-reviewed-gate",
            "reviewed-skip-of-apply", "postflight-native-zero-evidence"} <= names
    assert "pre-cutover-fru-objects-absent" not in names
    assert "operator-owned-apply" not in names
    assert all(not stage["mutating"] for stage in plan["stages"][:4])
    assert "check-live-gnbs" in plan["stages"][2]["command"]
    assert "--allow-reviewed-package-equivalence" in plan["stages"][2]["command"]
    assert "runtime.yaml" in plan["stages"][2]["command"]
    baseline = next(stage for stage in plan["stages"] if stage["name"] == "daily-ui-native-baseline")
    assert "--case baseline" in baseline["command"]
    assert "/ui-baseline" in baseline["command"]
    assert "strategy=none" in baseline["required"]
    assert "one baseline UE and zero AI events" in baseline["required"]
    assert "AI/UI rendered evidence" not in baseline["required"]
    cleanup = next(stage for stage in plan["stages"] if stage["name"] == "normal-deregistration")
    assert "--set-zero" in cleanup["command"].split()
    assert "--execute" not in cleanup["command"].split()
    assert "postflight-fru-objects-absent" not in names
    native_gate = next(stage for stage in plan["stages"] if stage["name"] == "postflight-native-zero-evidence")
    assert "check_fru_native_zero.py" in native_gate["command"]
    assert "--intent" in native_gate["command"]
    assert "--output" in native_gate["command"]
