"""Fail-closed free-ran-ue cutover preparation and city-daily E2E receipt tool.

This tool is read-only unless ``prepare-render`` is selected.  That action only
writes an effective inventory and invokes the offline renderer; it never calls
``kubectl apply``.  Live workload changes remain an operator-owned runbook step.
"""
from __future__ import annotations

import argparse
import copy
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import runpy
import subprocess
import sys
from urllib.request import urlopen

import yaml

SLICES = ("embb", "urllc", "mmtc", "v2x")
RUNTIME = Path(__file__).resolve().parents[2] / "infrastructure/onprem/kubeadm/runtime.py"
# The renderer owns this digest; a second literal here can silently reject its output.
GNB_IMAGE = runpy.run_path(str(RUNTIME))["FREE_RAN_UE_GNB_IMAGE"]


def load_documents(path: Path) -> list[dict]:
    docs = list(yaml.safe_load_all(path.read_text(encoding="utf-8")))
    return [item for item in docs if isinstance(item, dict)]


def validate_manifest(docs: list[dict], namespace: str) -> dict:
    errors: list[str] = []
    by_key = {(d.get("kind"), d.get("metadata", {}).get("name")): d for d in docs}
    if len(by_key) != len(docs):
        errors.append("manifest contains duplicate kind/name keys")
    for index, name in enumerate(SLICES, 1):
        expected_n2, expected_n3 = f"172.22.2.{30 + index}/24", f"172.22.{30 + index}.31/24"
        dep = by_key.get(("Deployment", f"gnb-{name}"))
        svc = by_key.get(("Service", f"gnb-{name}"))
        cm = by_key.get(("ConfigMap", f"gnb-{name}-config"))
        if not all((dep, svc, cm)):
            errors.append(f"{name}: missing Deployment, Service or ConfigMap")
            continue
        if dep.get("metadata", {}).get("namespace") != namespace:
            errors.append(f"{name}: wrong namespace")
        pod = dep.get("spec", {}).get("template", {}).get("spec", {})
        containers = pod.get("containers", [])
        primary = next((c for c in containers if c.get("name") == f"gnb-{name}"), {})
        if primary.get("image") != GNB_IMAGE:
            errors.append(f"{name}: image is not the pinned free-ran-ue digest")
        command = " ".join(primary.get("command", []))
        if "free-ran-ue gnb" not in command or "UERANSIM" in command or "nr-gnb" in command:
            errors.append(f"{name}: command is not exclusively free-ran-ue")
        annotations = dep.get("spec", {}).get("template", {}).get("metadata", {}).get("annotations", {})
        try:
            networks = json.loads(annotations["k8s.v1.cni.cncf.io/networks"])
        except (KeyError, TypeError, json.JSONDecodeError):
            networks = []
        actual = {(n.get("name"), n.get("interface"), tuple(n.get("ips", []))) for n in networks}
        expected = {("n2", "n2", (expected_n2,)), (f"n3-{name}", "n3", (expected_n3,))}
        if actual != expected:
            errors.append(f"{name}: N2/N3 attachment mismatch")
        ports = {(p.get("name"), p.get("port"), p.get("targetPort"), p.get("protocol"))
                 for p in svc.get("spec", {}).get("ports", [])}
        if svc.get("spec", {}).get("clusterIP") != "None" or ports != {
                ("control", 31413, 31413, "TCP"), ("data", 31414, 31414, "UDP")}:
            errors.append(f"{name}: service wire contract mismatch")
        try:
            config = json.loads(cm["data"]["gnb.json"])["gnb"]
        except (KeyError, TypeError, json.JSONDecodeError):
            config = {}
        required = {"gnbName": f"cv-fru-{name}", "ranN2Ip": expected_n2[:-3],
                    "ranN3Ip": expected_n3[:-3], "amfN2Ip": "172.22.2.10",
                    "upfN3Ip": f"172.22.{30 + index}.10", "amfN2Port": 38412,
                    "upfN3Port": 2152}
        if any(config.get(k) != v for k, v in required.items()):
            errors.append(f"{name}: gNB JSON wire contract mismatch")
    gnb_deps = [d for d in docs if d.get("kind") == "Deployment" and d.get("metadata", {}).get("name", "").startswith("gnb-")]
    if len(gnb_deps) != 4:
        errors.append("render must contain exactly four gNB Deployments")
    # Embedded backend source may legitimately describe the retired launcher.
    # Limit the negative assertion to rendered gNB-owned resources.
    gnb_owned = [d for d in docs if d.get("metadata", {}).get("name", "").startswith("gnb-")]
    rendered_gnbs = json.dumps(gnb_owned, sort_keys=True)
    if "UERANSIM" in rendered_gnbs or "/ueransim/" in rendered_gnbs or "nr-gnb" in rendered_gnbs:
        errors.append("render still contains UERANSIM gNB material")
    return {"status": "passed" if not errors else "failed", "errors": errors,
            "gnbCount": len(gnb_deps), "ranBackend": "free-ran-ue"}


def _gnb_resources(docs: list[dict]) -> dict[tuple[str, str], dict]:
    kinds = {"Deployment", "Service", "ConfigMap"}
    return {(d.get("kind"), d.get("metadata", {}).get("name")): d for d in docs
            if d.get("kind") in kinds and
            (d.get("metadata", {}).get("name", "").startswith("gnb-") or
             (d.get("kind"), d.get("metadata", {}).get("name")) ==
             ("ConfigMap", "cityverse-ran-evidence-source"))}


def _compare_required(expected, actual, path: str, errors: list[str]) -> None:
    """Compare every rendered field, including exact list length and order."""
    if isinstance(expected, dict):
        if not isinstance(actual, dict):
            errors.append(path + ": object differs")
            return
        for key, value in expected.items():
            _compare_required(value, actual.get(key), path + "." + key, errors)
    elif isinstance(expected, list):
        if not isinstance(actual, list) or len(expected) != len(actual):
            errors.append(path + ": list differs")
            return
        for index, (left, right) in enumerate(zip(expected, actual)):
            _compare_required(left, right, f"{path}[{index}]", errors)
    elif expected != actual:
        errors.append(path + ": value differs")


def _accepted_server_default(path: str, key: str, value) -> bool:
    if path.startswith("Service/") and path.endswith(".spec"):
        return (key, json.dumps(value, sort_keys=True)) in {
            ("clusterIPs", '["None"]'), ("internalTrafficPolicy", '"Cluster"'),
            ("ipFamilies", '["IPv4"]'), ("ipFamilyPolicy", '"SingleStack"'),
            ("sessionAffinity", '"None"'), ("type", '"ClusterIP"')}
    if not path.startswith("Deployment/"):
        return False
    if path.endswith(".spec") and ((key == "progressDeadlineSeconds" and value == 600)
                                    or (key == "revisionHistoryLimit" and value == 10)):
        return True
    if path.endswith(".template.metadata.annotations") and key == "kubectl.kubernetes.io/restartedAt":
        return isinstance(value, str) and bool(value)
    defaults = {"failureThreshold": 3, "successThreshold": 1, "timeoutSeconds": 1,
                "scheme": "HTTP", "imagePullPolicy": "IfNotPresent",
                "terminationMessagePath": "/dev/termination-log", "terminationMessagePolicy": "File",
                "apiVersion": "v1", "protocol": "TCP", "dnsPolicy": "ClusterFirst",
                "restartPolicy": "Always", "schedulerName": "default-scheduler",
                "securityContext": {}, "terminationGracePeriodSeconds": 30,
                "defaultMode": 420}
    return key in defaults and value == defaults[key]


def _reject_unexpected_fields(expected, actual, path: str, errors: list[str]) -> None:
    if isinstance(expected, dict) and isinstance(actual, dict):
        for key, value in actual.items():
            if key not in expected:
                if not _accepted_server_default(path, key, value):
                    errors.append(path + "." + key + ": unexpected live field")
            else:
                _reject_unexpected_fields(expected[key], value, path + "." + key, errors)
    elif isinstance(expected, list) and isinstance(actual, list):
        for index, (left, right) in enumerate(zip(expected, actual)):
            _reject_unexpected_fields(left, right, f"{path}[{index}]", errors)


def _validate_live_gnbs_exact(rendered: list[dict], live: list[dict], namespace: str) -> dict:
    """Read-only gate for the already deployed formal gNB objects."""
    semantic = validate_manifest(rendered, namespace)
    errors = list(semantic["errors"])
    live_semantic = validate_manifest(live, namespace)
    errors.extend("live: " + error for error in live_semantic["errors"])
    desired = _gnb_resources(rendered)
    current = _gnb_resources(live)
    if len(desired) != 13:
        errors.append("render must contain four formal gNB triplets and their evidence ConfigMap")
    for key in sorted(set(desired) | set(current)):
        if key not in desired or key not in current:
            errors.append(f"{key[0]}/{key[1]}: missing or unexpected live object")
            continue
        want, have = desired[key], current[key]
        if have.get("metadata", {}).get("namespace") != namespace:
            errors.append(f"{key[0]}/{key[1]}: live namespace differs")
        if not have.get("metadata", {}).get("uid"):
            errors.append(f"{key[0]}/{key[1]}: live UID missing")
        prefix = f"{key[0]}/{key[1]}"
        if key[0] == "Deployment":
            metadata, status = have.get("metadata", {}), have.get("status", {})
            if (not isinstance(metadata.get("generation"), int)
                    or status.get("observedGeneration") != metadata["generation"]
                    or have.get("spec", {}).get("replicas") != 1
                    or any(status.get(field) != 1 for field in
                           ("readyReplicas", "updatedReplicas", "availableReplicas"))):
                errors.append(prefix + ": live generation/Ready fence failed")
        _compare_required(want.get("metadata", {}).get("labels", {}),
                          have.get("metadata", {}).get("labels", {}), prefix + ".labels", errors)
        field = "data" if key[0] == "ConfigMap" else "spec"
        _compare_required(want.get(field), have.get(field), prefix + "." + field, errors)
        if field == "spec":
            _reject_unexpected_fields(want.get(field), have.get(field), prefix + ".spec", errors)
        if field == "data" and set(want.get("data", {})) != set(have.get("data", {})):
            errors.append(prefix + ".data: key set differs")
    return {"status": "passed" if not errors else "failed", "errors": errors,
            "scope": "formal-gnb-only", "expectedObjects": len(desired),
            "liveObjects": len(current), "applyDecision": "skip-reviewed-apply" if not errors else "stop-for-operator-review"}


def _review_legacy_package_equivalence(rendered: list[dict], live: list[dict]) -> tuple[list[dict] | None, str]:
    """Normalize only the known flat-to-package evidence endpoint migration."""
    desired = _gnb_resources(rendered)
    current = _gnb_resources(live)
    source_key = ("ConfigMap", "cityverse-ran-evidence-source")
    if set(desired) != set(current) or len(desired) != 13:
        return None, "formal gNB object set differs"
    old_data = current[source_key].get("data", {})
    new_data = desired[source_key].get("data", {})
    old_key, new_key = "onprem_evidence_endpoint.py", "onprem__api__evidence_endpoint.py"
    if set(old_data) != {old_key} or set(new_data) != {new_key}:
        return None, "evidence source key mapping differs"
    old_sha = hashlib.sha256(old_data[old_key].encode("utf-8")).hexdigest()
    new_sha = hashlib.sha256(new_data[new_key].encode("utf-8")).hexdigest()
    if old_sha != new_sha:
        return None, "evidence source bytes differ"
    old_checksum = hashlib.sha256(json.dumps(old_data, sort_keys=True).encode("utf-8")).hexdigest()
    new_checksum = hashlib.sha256(json.dumps(new_data, sort_keys=True).encode("utf-8")).hexdigest()
    normalized = copy.deepcopy(live)
    normal = _gnb_resources(normalized)
    normal[source_key]["data"] = copy.deepcopy(new_data)
    for name in SLICES:
        key = ("Deployment", "gnb-" + name)
        want, have = desired[key], current[key]
        metadata, status = have.get("metadata", {}), have.get("status", {})
        replicas = have.get("spec", {}).get("replicas")
        if (not metadata.get("uid") or not isinstance(metadata.get("generation"), int)
                or status.get("observedGeneration") != metadata["generation"]
                or replicas != 1 or any(status.get(field) != 1 for field in
                                     ("readyReplicas", "updatedReplicas", "availableReplicas"))):
            return None, f"gnb-{name} UID/generation/Ready fence failed"
        pod = have["spec"]["template"]["spec"]
        desired_pod = want["spec"]["template"]["spec"]
        evidence = [c for c in pod.get("containers", []) if c.get("name") == "gnb-evidence"]
        expected_evidence = [c for c in desired_pod.get("containers", []) if c.get("name") == "gnb-evidence"]
        volumes = [v for v in pod.get("volumes", []) if v.get("name") == "ran-evidence-source"]
        expected_volumes = [v for v in desired_pod.get("volumes", []) if v.get("name") == "ran-evidence-source"]
        if len(evidence) != 1 or len(expected_evidence) != 1 or len(volumes) != 1 or len(expected_volumes) != 1:
            return None, f"gnb-{name} evidence container or volume differs"
        if (evidence[0].get("command") != ["python", "-m", "backend.onprem_evidence_endpoint"]
                or expected_evidence[0].get("command") != ["python", "-m", "backend.onprem.api.evidence_endpoint"]
                or volumes[0].get("configMap", {}).get("name") != source_key[1]
                or "items" in volumes[0].get("configMap", {})
                or expected_volumes[0].get("configMap", {}).get("items") !=
                   [{"key": new_key, "path": "onprem/api/evidence_endpoint.py"}]):
            return None, f"gnb-{name} evidence module or mount mapping differs"
        annotations = have["spec"]["template"].get("metadata", {}).get("annotations", {})
        desired_annotations = want["spec"]["template"].get("metadata", {}).get("annotations", {})
        if (annotations.get("checksum/ran-evidence") != old_checksum
                or desired_annotations.get("checksum/ran-evidence") != new_checksum):
            return None, f"gnb-{name} evidence checksum differs"
        normal_dep = normal[key]["spec"]["template"]
        normal_dep["metadata"]["annotations"]["checksum/ran-evidence"] = new_checksum
        next(c for c in normal_dep["spec"]["containers"] if c["name"] == "gnb-evidence")["command"] = copy.deepcopy(expected_evidence[0]["command"])
        next(v for v in normal_dep["spec"]["volumes"] if v["name"] == "ran-evidence-source")["configMap"]["items"] = copy.deepcopy(expected_volumes[0]["configMap"]["items"])
    return normalized, old_sha


def validate_live_gnbs(rendered: list[dict], live: list[dict], namespace: str,
                       allow_reviewed_package_equivalence: bool = False) -> dict:
    exact = _validate_live_gnbs_exact(rendered, live, namespace)
    if exact["status"] == "passed":
        return {**exact, "reviewMode": "exact"}
    if not allow_reviewed_package_equivalence:
        return exact
    normalized, detail = _review_legacy_package_equivalence(rendered, live)
    if normalized is None:
        exact["errors"].append("package equivalence rejected: " + detail)
        return exact
    reviewed = _validate_live_gnbs_exact(rendered, normalized, namespace)
    if reviewed["status"] != "passed":
        exact["errors"].append("package equivalence rejected: other live drift remains")
        return exact
    return {**reviewed, "reviewMode": "reviewed-package-equivalence", "evidenceSourceSha256": detail}


def check_live_gnbs(args) -> dict:
    if not args.kubectl.is_file() or not args.kubeconfig.is_file():
        raise ValueError("explicit kubectl and kubeconfig files are required")
    command = [str(args.kubectl.resolve()), "--kubeconfig", str(args.kubeconfig.resolve()),
               "--context", args.context, "-n", args.namespace, "get",
               "deployments,services,configmaps", "-o", "json"]
    response = json.loads(subprocess.check_output(command, text=True, timeout=60))
    result = validate_live_gnbs(load_documents(args.manifest), response["items"], args.namespace,
                                args.allow_reviewed_package_equivalence)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def get_json(url: str, timeout: float = 15) -> dict:
    with urlopen(url, timeout=timeout) as response:
        value = json.load(response)
    if not isinstance(value, dict):
        raise ValueError(f"non-object response: {url}")
    return value


def validate_live(api_url: str) -> dict:
    health = get_json(api_url.rstrip("/") + "/health")
    ue = get_json(api_url.rstrip("/") + "/api/onprem/ue")
    errors = []
    if health.get("runtimeSelector") != "kubeadm": errors.append("backend runtime is not kubeadm")
    kubernetes = health.get("kubernetes")
    if not isinstance(kubernetes, dict) or kubernetes.get("mutationsEnabled") is not True:
        errors.append("backend mutations are not enabled")
    if ue.get("runtime") != "kubeadm": errors.append("UE API runtime is not kubeadm")
    if ue.get("status") not in {"stopped", "established"}: errors.append("UE controller is not at a terminal baseline")
    if ue.get("errors") != []: errors.append("UE controller reports errors")
    return {"status": "passed" if not errors else "failed", "errors": errors, "health": health, "ue": ue}


def prepare_render(args) -> dict:
    inventory = json.loads(args.inventory.read_text(encoding="utf-8"))
    inventory["ranBackend"] = "free-ran-ue"
    args.output.mkdir(parents=True, exist_ok=False)
    effective = args.output / "inventory.free-ran-ue.json"
    effective.write_text(json.dumps(inventory, indent=2), encoding="utf-8")
    command = [sys.executable, str(args.runtime), "render", "--inventory", str(effective), "--output", str(args.output / "render")]
    if args.upstream: command += ["--upstream", str(args.upstream)]
    subprocess.run(command, check=True, timeout=args.timeout)
    report = validate_manifest(load_documents(args.output / "render" / "runtime.yaml"), inventory["namespace"])
    (args.output / "semantic-report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    if report["status"] != "passed": raise RuntimeError("free-ran-ue render semantic validation failed")
    return report


def controlled_plan(owner: str, evidence: Path) -> dict:
    if not owner.strip() or owner.lower() in {"unknown", "operator", "none"}:
        raise ValueError("a named human cutover owner is required")
    root = str(evidence)
    return {"status": "planned", "owner": owner, "mutatesLiveCluster": True,
            "rule": "Run one stage at a time; any nonzero exit stops the cutover. Never infer success from Pod Running.",
            "stages": [
        {"name": "preflight-benchmark-objects-absent", "timeoutSeconds": 60, "mutating": False,
         "command": "python scripts/onprem/check_fru_zero.py --kubectl .cache/kubeadm-lab/bin/kubectl.exe --kubeconfig .cache/kubeadm-lab/kubeconfig"},
        {"name": "offline-render-and-semantic-gate", "timeoutSeconds": 600, "mutating": False,
         "evidence": root + "/render", "required": "four pinned FRU gNBs, exact N2/N3 and service; no UERANSIM gNB"},
        {"name": "live-formal-gnb-reviewed-gate", "timeoutSeconds": 90, "mutating": False,
         "command": f"python scripts/onprem/fru_city_daily_e2e.py check-live-gnbs --manifest {root}/render/runtime.yaml --kubectl .cache/kubeadm-lab/bin/kubectl.exe --kubeconfig .cache/kubeadm-lab/kubeconfig --context cityverse-kubeadm-lab --namespace free5gc-onprem --allow-reviewed-package-equivalence --output {root}/live-gnb-review.json",
         "required": "four formal gNB triplets and evidence ConfigMap must match exactly, or only the SHA-identical reviewed evidence module path migration may differ; UID/generation/Ready fences must pass"},
        {"name": "reviewed-skip-of-apply", "timeoutSeconds": 60, "mutating": False,
         "required": "Only after live-formal-gnb-reviewed-gate passes, record the exact or SHA-identical package-equivalent result. Never apply broad runtime.yaml from this plan; any other mismatch needs a separately reviewed scoped cutover and rollback."},
        {"name": "single-ue-native", "timeoutSeconds": 1800, "mutating": True,
         "command": f"python scripts/onprem/run_ue_acceptance.py --base-url http://127.0.0.1:8000 --output {root}/single-ue --execute --gates 1",
         "required": "registration + PDU + N6 traffic, fresh per-UE evidence"},
        {"name": "daily-ui-native-baseline", "timeoutSeconds": 1800, "mutating": True,
         "command": f"python scripts/onprem/run_browser_native_smoke.py --output {root}/ui-baseline --execute --case baseline --timeout 1800",
         "required": "real browser baseline POST with strategy=none, one baseline UE and zero AI events; backend result and UI native traffic evidence"},
        {"name": "normal-deregistration", "timeoutSeconds": 1800, "mutating": True,
         "command": f"python scripts/onprem/run_browser_ue_acceptance.py --output {root}/cleanup-ui --set-zero --timeout 1800",
         "required": "normal release requested through owned UI generation"},
        {"name": "postflight-native-zero-evidence", "timeoutSeconds": 1800, "mutating": False,
         "command": f"python scripts/onprem/check_fru_native_zero.py --kubectl .cache/kubeadm-lab/bin/kubectl.exe --kubeconfig .cache/kubeadm-lab/kubeconfig --intent {root}/cleanup-ui/intent.json --output {root}/native-zero.json",
         "required": "Verify the owned zero generation stopped with zero counts and fresh AMF/SMF/four UPF/four gNB evidence before handoff; FRU gNB infrastructure remains"},
    ], "cleanupOwner": owner, "cleanupOnFailure": "submit only the owned zero generation; require native zero proof before handoff",
       "generatedAt": datetime.now(timezone.utc).isoformat()}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    render = sub.add_parser("prepare-render")
    render.add_argument("--inventory", type=Path, required=True)
    render.add_argument("--runtime", type=Path, default=Path("infrastructure/onprem/kubeadm/runtime.py"))
    render.add_argument("--output", type=Path, required=True)
    render.add_argument("--upstream", type=Path)
    render.add_argument("--timeout", type=float, default=600)
    check = sub.add_parser("check-manifest")
    check.add_argument("--manifest", type=Path, required=True)
    check.add_argument("--namespace", default="free5gc-onprem")
    live_gnbs = sub.add_parser("check-live-gnbs")
    live_gnbs.add_argument("--manifest", type=Path, required=True)
    live_gnbs.add_argument("--kubectl", type=Path, required=True)
    live_gnbs.add_argument("--kubeconfig", type=Path, required=True)
    live_gnbs.add_argument("--context", default="cityverse-kubeadm-lab")
    live_gnbs.add_argument("--namespace", default="free5gc-onprem")
    live_gnbs.add_argument("--allow-reviewed-package-equivalence", action="store_true")
    live_gnbs.add_argument("--output", type=Path, required=True)
    live = sub.add_parser("live-readiness")
    live.add_argument("--api-url", default="http://127.0.0.1:8000")
    live.add_argument("--output", type=Path, required=True)
    plan = sub.add_parser("plan-live-run")
    plan.add_argument("--owner", required=True)
    plan.add_argument("--output", type=Path, required=True)
    plan.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.action == "prepare-render": result = prepare_render(args)
    elif args.action == "check-manifest": result = validate_manifest(load_documents(args.manifest), args.namespace)
    elif args.action == "check-live-gnbs": result = check_live_gnbs(args)
    elif args.action == "live-readiness":
        result = validate_live(args.api_url)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        result.update(observedAt=datetime.now(timezone.utc).isoformat(), owner="operator", mode="read-only")
        args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    else:
        result = controlled_plan(args.owner, args.evidence)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
