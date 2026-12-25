#!/usr/bin/env python3
"""Validate the rendered virtual-site contract before packaging or installation."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from collections import defaultdict
from decimal import Decimal, InvalidOperation, ROUND_CEILING
from pathlib import Path

import yaml

# The executable and its reusable contract validators are installed together.
sys.path.insert(0, str(Path(__file__).resolve().with_name('validation')))
from bootstrap_contract import validate_bootstrap
from compiled_contract import validate_compiled_city


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()


def checked_payload(value, version):
    require(value.get("schemaVersion") == version, f"unsupported schema: {value.get('schemaVersion')}")
    content = {key: item for key, item in value.items() if key not in ("schemaVersion", "topologyRevision", "contentSha256", "effectState")}
    # The N3 plan includes its revision in the hashed payload; inventory does not.
    if version == "cityverse.n3-delay/v1":
        content["schemaVersion"] = version
        content["topologyRevision"] = value["topologyRevision"]
    require(digest(content) == value.get("contentSha256"), f"{version} digest mismatch")


def cpu_m(value):
    value = str(value)
    amount = Decimal(value[:-1]) if value.endswith("m") else Decimal(value) * 1000
    require(amount.is_finite() and amount >= 0, "CPU request must be finite and nonnegative")
    return int(amount.to_integral_value(rounding=ROUND_CEILING))


def memory_mib(value):
    value = str(value)
    units = {"Ki": Decimal(1) / 1024, "Mi": Decimal(1), "Gi": Decimal(1024), "Ti": Decimal(1024 * 1024)}
    for suffix, factor in units.items():
        if value.endswith(suffix):
            amount = Decimal(value[:-len(suffix)]) * factor
            break
    else:
        amount = Decimal(value) / (1024 * 1024)
    require(amount.is_finite() and amount >= 0, "memory request must be finite and nonnegative")
    return amount


def pod_requests(spec):
    # Unsupported scheduling semantics must not silently lower host admission.
    require("resources" not in spec, "unsupported Pod-level resource accounting")
    require(not spec.get("runtimeClassName"), "unsupported runtimeClass admission overhead")
    require(not spec.get("ephemeralContainers"), "unsupported ephemeral-container accounting")
    require(all("restartPolicy" not in container for container in spec.get("initContainers", [])),
            "unsupported restartable init-container accounting")

    def total(containers):
        cpu = Decimal(0)
        memory = Decimal(0)
        for container in containers:
            resources = container.get("resources", {})
            requests = resources.get("requests", {})
            limits = resources.get("limits", {})
            cpu += cpu_m(requests.get("cpu", limits.get("cpu", "0")))
            memory += memory_mib(requests.get("memory", limits.get("memory", "0")))
        return cpu, memory

    regular = total(spec.get("containers", []))
    init = [total([container]) for container in spec.get("initContainers", [])]
    overhead = spec.get("overhead", {})
    return (max([regular[0]] + [item[0] for item in init]) + cpu_m(overhead.get("cpu", "0")),
            max([regular[1]] + [item[1] for item in init]) + memory_mib(overhead.get("memory", "0")))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("--node-json", type=Path, help="kubectl get node <name> -o json output for live preflight")
    parser.add_argument("--export-dir", type=Path)
    parser.add_argument("--require-deployable", action="store_true",
                        help="reject a bootstrap whose pinned RAN cannot advertise all services")
    args = parser.parse_args()
    docs = [doc for doc in yaml.safe_load_all(args.runtime.read_text(encoding="utf-8")) if doc]
    names = {(doc["kind"], doc["metadata"]["name"]): doc for doc in docs}
    require(len(names) == len(docs), "duplicate resource identity")
    bootstrap_status = validate_bootstrap(names)
    if args.require_deployable:
        require(bootstrap_status in {"offline_artifact_verified", "offline_pair_capability_verified"},
                "bootstrap blocked: explicit trusted offline RAN artifact proof required")
    authority_present = bool(os.environ.get("CITYVERSE_CITY_INPUTS_FILE"))
    authority_status = "offline-preview"
    if args.require_deployable or authority_present:
        proof = subprocess.run([os.environ.get("CITYVERSE_PYTHON", sys.executable), "-m",
            "infrastructure.onprem.city_compiler.admission", "--rendered", str(args.runtime.resolve())],
            cwd=Path(__file__).resolve().parents[3], capture_output=True, text=True, timeout=60)
        require(proof.returncode == 0, proof.stderr.strip())
        evidence = json.loads(proof.stderr)
        require(evidence["cityAuthorityStatus"] == "external-input-recompiled" and evidence["liveReady"] is False,
                "invalid external authority verifier response")
        authority_status = evidence["cityAuthorityStatus"]
    if args.require_deployable:
        require(bootstrap_status == "offline_pair_capability_verified",
                "bootstrap blocked: historical multi-slice RAN is not a deferred registration pair")
    inventory = json.loads(names[("ConfigMap", "cityverse-virtual-sites")]["data"]["virtual-sites.json"])
    delay = json.loads(names[("ConfigMap", "cityverse-transport-delay")]["data"]["n3-delay.json"])
    checked_payload(inventory, "cityverse.virtual-sites/v1")
    checked_payload(delay, "cityverse.n3-delay/v1")
    require(isinstance(delay.get("enabled"), bool), "N3 effect control must be boolean")
    require(inventory["topologyRevision"] == delay["topologyRevision"], "inventory and N3 revision mismatch")
    require(inventory.get("effectState") == "declared", "rendered effect state must be declared")
    validate_compiled_city(names, inventory, pod_requests)

    sites = {site["siteId"]: site for site in inventory["sites"]}
    cells = {cell["cellId"]: cell for cell in inventory["cells"]}
    workloads = {item["workloadId"]: item for item in inventory["fixedWorkloads"]}
    require(len(sites) == len(inventory["sites"]), "duplicate site IDs")
    require(len(cells) == len(inventory["cells"]), "duplicate cell IDs")
    require(len(workloads) == len(inventory["fixedWorkloads"]), "duplicate workload IDs")
    for cell in cells.values():
        if cell.get("deployed", cell.get("bootstrapSelected", True)):
            require(cell["gnbWorkload"] in workloads, f"missing selected gNB for {cell['cellId']}")
        else:
            require(cell["gnbWorkload"] not in workloads, f"unselected gNB deployed: {cell['cellId']}")

    occupancy = defaultdict(lambda: {"cpuMillicores": 0, "memoryBytes": Decimal(0), "upfInstances": 0})
    ran_cpu = 0
    ran_memory = Decimal(0)
    rendered = {}
    hostnames = set()
    city = json.loads(names[("ConfigMap", "cityverse-city-inventory")]["data"]["city.json"])
    slots = {u["name"]: u for u in city.get("upfs", []) if u["replicas"] == 0}
    slot_counts = defaultdict(int)
    # Explicit non-workload allowlist: Pod/Job/DaemonSet/custom operators and
    # scaling controllers cannot bypass census by having an unhandled kind.
    non_workload_kinds = {
        "ConfigMap", "Secret", "Service", "ServiceAccount", "NetworkPolicy",
        "PersistentVolume", "PersistentVolumeClaim", "StorageClass",
        "PodDisruptionBudget", "Role", "RoleBinding", "ClusterRole",
        "ClusterRoleBinding", "Namespace", "NetworkAttachmentDefinition",
    }
    for doc in docs:
        if doc["kind"] not in ("Deployment", "StatefulSet"):
            require(doc["kind"] in non_workload_kinds,
                    f"unsupported resource kind for host accounting: {doc['kind']}")
            continue
        name = doc["metadata"]["name"]
        require(name not in rendered, f"duplicate rendered workload {name}")
        rendered[name] = doc
        if name in slots:
            site = slots[name]["site"]
            template = doc["spec"]["template"]
            hostname = template["spec"].get("nodeSelector", {}).get("kubernetes.io/hostname")
            require(doc["kind"] == "Deployment" and name not in workloads and doc["spec"].get("replicas") == 0,
                    f"inactive UPF slot must be an uncounted zero-replica Deployment: {name}")
            require(isinstance(hostname, str) and hostname, f"single-node hostname selector missing: {name}")
            require(site in sites and template["metadata"].get("labels", {}).get("cityverse.io/compute-site-id") == site,
                    f"compute site mismatch: {name}")
            hostnames.add(hostname)
            slot_counts[site] += 1
            continue
        require(name in workloads, f"workload absent from inventory: {name}")
        item = workloads[name]
        template = doc["spec"]["template"]
        hostname = template["spec"].get("nodeSelector", {}).get("kubernetes.io/hostname")
        require(isinstance(hostname, str) and hostname, f"single-node hostname selector missing: {name}")
        hostnames.add(hostname)
        labels = template["metadata"].get("labels", {})
        replicas = doc["spec"].get("replicas", 1)
        require(isinstance(replicas, int) and replicas == 1, f"fixed-address workload must have one replica: {name}")
        containers = template["spec"].get("containers", [])
        require(containers and containers[0].get("resources", {}).get("requests", {}) == item["resources"]["requests"], f"inventory main-container requests mismatch: {name}")
        cpu, memory = pod_requests(template["spec"])
        if "cellId" in item:
            require(item["cellId"] in cells and labels.get("cityverse.io/cell-id") == item["cellId"], f"cell label mismatch: {name}")
            ran_cpu += cpu
            ran_memory += memory
        else:
            site = item.get("computeSiteId")
            require(site in sites and labels.get("cityverse.io/compute-site-id") == site, f"compute site mismatch: {name}")
            occupancy[site]["cpuMillicores"] += cpu
            occupancy[site]["memoryBytes"] += memory * 1024**2
            occupancy[site]["upfInstances"] += item["kind"] == "UPF"
    require(set(rendered) == set(workloads) | set(slots), "inventory and rendered workloads differ")
    require(len(hostnames) == 1, "fixed workloads target different Kubernetes nodes")

    total_cpu = 0
    total_memory = 0
    report_sites = {}
    for site_id, site in sites.items():
        budget = site["admissionBudget"]
        used = occupancy[site_id]
        for metric in ("cpuMillicores", "memoryBytes"):
            require(used[metric] <= int(budget[metric]), f"{site_id} baseline exceeds {metric} budget")
        require(used["upfInstances"] + slot_counts[site_id] <= budget["maxUpfInstances"], f"{site_id} UPF count exceeds budget")
        total_cpu += budget["cpuMillicores"]
        total_memory += int(budget["memoryBytes"])
        report_sites[site_id] = {"usedCpuMillicores": int(used["cpuMillicores"]), "usedMemoryBytes": str(used["memoryBytes"]), "upfInstances": used["upfInstances"], "budget": budget}

    envelope = inventory["hostEnvelope"]
    reserve_cpu = sum(envelope[key]["cpuMillicores"] for key in ("systemReserve", "ranReserve", "ueReserve"))
    reserve_memory = sum(int(envelope[key]["memoryBytes"]) for key in ("systemReserve", "ranReserve", "ueReserve"))
    require(ran_cpu <= envelope["ranReserve"]["cpuMillicores"] and ran_memory * 1024**2 <= int(envelope["ranReserve"]["memoryBytes"]), "gNB baseline exceeds RAN reserve")
    # Site budgets are logical ceilings, including empty sites, not reservations.
    # Non-RAN rendered workloads (core, UPFs, receivers and sidecars) are charged
    # once here. RAN requests fit inside ranReserve and are NOT charged again.
    # systemReserve and ueReserve cover only workloads outside this manifest;
    # this is a static preflight, not a concurrent runtime reservation ledger.
    baseline_cpu = sum(item["cpuMillicores"] for item in occupancy.values())
    baseline_memory = sum(item["memoryBytes"] for item in occupancy.values())
    if not envelope["allowOvercommit"]:
        require(baseline_cpu + reserve_cpu <= envelope["cpuMillicores"], "rendered requests and reserves exceed host CPU envelope")
        require(baseline_memory + reserve_memory <= int(envelope["memoryBytes"]), "rendered requests and reserves exceed host memory envelope")
    if args.node_json:
        node = json.loads(args.node_json.read_text(encoding="utf-8"))
        require(node["metadata"]["name"] in hostnames, "live preflight node name differs from rendered hostname")
        require(not node.get("spec", {}).get("unschedulable", False), "target node is cordoned")
        allocatable = node["status"]["allocatable"]
        require(envelope["cpuMillicores"] <= cpu_m(allocatable["cpu"]), "host CPU envelope exceeds node allocatable")
        require(int(envelope["memoryBytes"]) <= memory_mib(allocatable["memory"]) * 1024**2, "host memory envelope exceeds node allocatable")

    links = inventory["links"]
    require("upfs" in city or len(links) == sum(item["kind"] == "gNB" for item in workloads.values()) * 2,
            "N3 link count mismatch")
    kinds = {**{name: item["kind"] for name, item in workloads.items()}, **{name: "UPF" for name in slots}}
    expected = defaultdict(list)
    for link in links:
        require(link["plane"] == "N3" and link["direction"] in ("uplink", "downlink"), "unsupported link")
        require(link["computeSiteId"] in sites, "N3 link references unknown site")
        require(link["sourceId"] in rendered and link["targetId"] in rendered, "N3 link references unknown workload")
        source_kind = kinds[link["sourceId"]]
        target_kind = kinds[link["targetId"]]
        require((source_kind, target_kind) == (("gNB", "UPF") if link["direction"] == "uplink" else ("UPF", "gNB")), "N3 link direction disagrees with workload kinds")
        expected[link["sourceId"]].append((link["peerIp"], link["delayUs"], link["computeSiteId"]))
    require(set(expected) == set(delay["endpoints"]), "N3 endpoint set mismatch")
    for endpoint, plan in delay["endpoints"].items():
        require(plan["interface"] == "n3", f"unsupported interface for {endpoint}")
        actual = [(peer["ip"], peer["delayUs"], peer["site"]) for peer in plan["peers"]]
        require(sorted(actual) == sorted(expected[endpoint]), f"N3 peer plan mismatch: {endpoint}")
        require(len(actual) == len(set(peer[0] for peer in actual)), f"duplicate N3 peer IP: {endpoint}")

    report = {"topologyRevision": inventory["topologyRevision"], "contentSha256": inventory["contentSha256"], "effectState": "declared", "targetNode": next(iter(hostnames)), "sites": report_sites, "totalBudget": {"cpuMillicores": total_cpu, "memoryBytes": str(total_memory)}, "siteBudgetsReserveHostCapacity": False, "hostBaselineWithReserves": {"cpuMillicores": int(baseline_cpu + reserve_cpu), "memoryBytes": str(baseline_memory + reserve_memory)}, "reserveAccounting": {"systemReserve": "unrendered-system-workloads-only", "ranReserve": "includes-rendered-ran-not-added-twice", "ueReserve": "unrendered-ue-workloads-only"}, "ranBaseline": {"cpuMillicores": int(ran_cpu), "memoryBytes": str(ran_memory * 1024**2)}, "liveNodeChecked": bool(args.node_json)}
    report["bootstrapConfigurationStatus"] = bootstrap_status
    report["cityAuthorityStatus"] = authority_status
    if args.export_dir:
        args.export_dir.mkdir(parents=True, exist_ok=True)
        for filename, value in (("virtual-sites.json", inventory), ("n3-delay.json", delay), ("virtual-sites-validation.json", report)):
            (args.export_dir / filename).write_text(json.dumps(value, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (KeyError, TypeError, ValueError, InvalidOperation, yaml.YAMLError) as error:
        print(f"virtual-site validation failed: {error}", file=sys.stderr)
        sys.exit(1)
