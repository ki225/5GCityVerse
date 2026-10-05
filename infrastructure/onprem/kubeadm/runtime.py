"""Deterministic, unpatched upstream chart renderer and explicit-context preflight.

Requires Python 3.10+, PyYAML, git, Helm 3; preflight also needs kubectl/SSH.
This tool never installs workloads or changes the selected Kubernetes context.
"""
from __future__ import annotations

import argparse
import base64
import concurrent.futures
import hashlib
import json
import ipaddress
import os
import re
import runpy
import shutil
import subprocess
import tempfile
import urllib.request
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent
LOCK = json.loads((ROOT / "upstream.lock.json").read_text())
IMAGES = json.loads((ROOT / "images.lock.json").read_text())
SLICES = [("embb", 1, "000001"), ("urllc", 2, "000002"), ("mmtc", 3, "000004"), ("v2x", 4, "000005")]
TRAFFIC_IMAGE = "networkstatic/iperf3@sha256:c1e4a239a83d1d60975bce1c9b7661af5517e362bf335f66a2c5b6adaeb4f19f"
FREE_RAN_UE_GNB_IMAGE = "docker.io/cityverse/free-ran-ue@sha256:be15100a4ce6fa74161ee982657d3f61ff4438b11378160992a7b09a32682228"
RAN_EVIDENCE_PORT = 9083


def selected_gnb_image(name, inventory):
    """Allow an explicit immutable eMBB-only canary; preserve other slices."""
    if "embbGnbCanaryImage" not in inventory:
        return FREE_RAN_UE_GNB_IMAGE
    candidate = inventory["embbGnbCanaryImage"]
    if not isinstance(candidate, str) or not re.fullmatch(
            r"docker\.io/cityverse/free-ran-ue@sha256:[0-9a-f]{64}", candidate):
        raise ValueError("embbGnbCanaryImage must be an immutable free-ran-ue digest")
    return candidate if name == "embb" else FREE_RAN_UE_GNB_IMAGE


def ran_evidence_sidecar(role):
    return {"name": role + "-evidence", "image": python_image(),
            "workingDir": "/opt/cityverse",
            "command": ["python", "-m", "backend.onprem.api.evidence_endpoint"],
            "args": ["--role", role, "--host", "$(POD_IP)", "--port", str(RAN_EVIDENCE_PORT)],
            "env": [{"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}},
                    {"name": "PYTHONDONTWRITEBYTECODE", "value": "1"}],
            "ports": [{"name": "ran-evidence", "containerPort": RAN_EVIDENCE_PORT}],
            "securityContext": {"runAsNonRoot": True, "runAsUser": 65532,
                                "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                "capabilities": {"drop": ["ALL"]}},
            "resources": {"requests": {"cpu": "10m", "memory": "24Mi"},
                          "limits": {"cpu": "100m", "memory": "64Mi"}},
            "volumeMounts": [{"name": "ran-evidence-source", "mountPath": "/opt/cityverse/backend", "readOnly": True}],
            "readinessProbe": {"httpGet": {"path": "/healthz", "port": RAN_EVIDENCE_PORT},
                               "periodSeconds": 5}}


def attach_ran_evidence(deployment, role, checksum):
    template = deployment["spec"]["template"]
    template.setdefault("metadata", {}).setdefault("annotations", {})["checksum/ran-evidence"] = checksum
    pod = template["spec"]
    pod.setdefault("volumes", []).append({"name": "ran-evidence-source",
                                          "configMap": {"name": "cityverse-ran-evidence-source", "items": source_items(["onprem/api/evidence_endpoint.py"])}})
    sidecar = ran_evidence_sidecar(role)
    if role == "gnb":
        sidecar["volumeMounts"].append({"name": "config", "mountPath": "/etc/cityverse", "readOnly": True})
    pod["containers"].append(sidecar)

# Stable UUIDv4 identities make NRF registration an idempotent PUT across Pod
# recreation.  Changing one is an explicit identity migration that must first
# be reconciled with the old NRF profile.
NF_INSTANCE_IDS = {
    "amf": "23e12894-5c6a-4fb4-8bd0-010000000001",
    "ausf": "23e12894-5c6a-4fb4-8bd0-010000000002",
    "udm": "23e12894-5c6a-4fb4-8bd0-010000000003",
    "udr": "23e12894-5c6a-4fb4-8bd0-010000000004",
    "smf": "23e12894-5c6a-4fb4-8bd0-010000000005",
    "nssf": "23e12894-5c6a-4fb4-8bd0-010000000006",
    "pcf": "23e12894-5c6a-4fb4-8bd0-010000000007",
}


def add_n6_traffic_worker(deployment):
    """Idle tooling only: a round must explicitly own/start every server process."""
    pod = deployment["spec"]["template"]["spec"]
    pod.setdefault("volumes", []).append({"name": "traffic-tmp", "emptyDir": {"sizeLimit": "32Mi"}})
    pod["containers"].append({"name": "traffic", "image": TRAFFIC_IMAGE, "imagePullPolicy": "IfNotPresent",
        # Keep Bash as PID 1 to reap orphaned exec-worker descendants.
        "command": ["bash", "-c", "trap 'exit 0' TERM INT; while :; do sleep 1 & wait $!; done"],
        "securityContext": {"runAsNonRoot": True, "runAsUser": 1337, "allowPrivilegeEscalation": False,
                            "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}},
        "resources": {"requests": {"cpu": "25m", "memory": "32Mi"}, "limits": {"cpu": "1000m", "memory": "128Mi"}},
        "volumeMounts": [{"name": "traffic-tmp", "mountPath": "/tmp"}],
        "readinessProbe": {"exec": {"command": ["iperf3", "--version"]}, "periodSeconds": 10}})
    return deployment


class UniqueLoader(yaml.SafeLoader):
    """Reject duplicate manifest keys rather than silently accepting the last."""


def unique_mapping(loader, node, deep=False):
    mapping = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in mapping:
            raise ValueError("duplicate YAML key: " + str(key))
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


UniqueLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, unique_mapping)


def resolve_image(image):
    image = image.split("@", 1)[0]
    repo, tag = image.rsplit(":", 1)
    repo = repo.removeprefix("docker.io/")
    if "/" not in repo:
        repo = "library/" + repo
    with urllib.request.urlopen("https://auth.docker.io/token?service=registry.docker.io&scope=repository:" + repo + ":pull", timeout=20) as response:
        token = json.load(response)["token"]
    request = urllib.request.Request("https://registry-1.docker.io/v2/" + repo + "/manifests/" + tag,
                                    headers={"Authorization": "Bearer " + token, "Accept": "application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json"})
    with urllib.request.urlopen(request, timeout=20) as response:
        return image, response.headers["Docker-Content-Digest"]


def image_result(image):
    try:
        return resolve_image(image)
    except Exception as exc:
        return image, {"error": str(exc)}


def run(*args, cwd=None):
    result = subprocess.run(args, cwd=cwd, text=True, capture_output=True, check=True)
    return result.stdout


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def obj(kind, name, spec=None, **kwargs):
    api = "apps/v1" if kind in ("Deployment", "StatefulSet") else "v1"
    result = {"apiVersion": api, "kind": kind, "metadata": {"name": name}}
    if spec is not None:
        result["spec"] = spec
    result.update(kwargs)
    return result


def nad(name, master):
    return {"apiVersion": "k8s.cni.cncf.io/v1", "kind": "NetworkAttachmentDefinition", "metadata": {"name": name},
            "spec": {"config": json.dumps({"cniVersion": "0.3.1", "type": "ipvlan", "master": master, "mode": "l2", "ipam": {"type": "static"}})}}


def attachment(name, ip, interface):
    return {"name": name, "interface": interface, "ips": [ip + "/24"]}


def deployment(name, role, image, command, config, networks=(), privileged=False, ports=()):
    labels = {"app.kubernetes.io/name": name, "cityverse.io/runtime": "kubeadm", "cityverse.io/role": role}
    if name.startswith(("gnb-", "upf-")):
        labels["cityverse.io/component"], labels["cityverse.io/slice"] = name.split("-", 1)
    security = {"capabilities": {"drop": ["ALL"]}, "allowPrivilegeEscalation": False}
    if privileged:
        security = {"privileged": True}
    immutable_image = image if "@sha256:" in image else image + "@" + IMAGES[image]
    container = {"name": name, "image": immutable_image, "imagePullPolicy": "IfNotPresent", "command": command,
                 "securityContext": security, "resources": {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "2", "memory": "2Gi"}},
                 "volumeMounts": [{"name": "config", "mountPath": "/etc/cityverse", "readOnly": True}]}
    if name in NF_INSTANCE_IDS:
        container["env"] = [{"name": name.upper() + "_NF_INSTANCE_ID", "value": NF_INSTANCE_IDS[name]}]
    if ports:
        container["ports"] = list(ports)
    pod = {"automountServiceAccountToken": False, "nodeSelector": {"cityverse.io/role": role}, "containers": [container],
           "volumes": [{"name": "config", "configMap": {"name": name + "-config"}}]}
    if role == "upf":
        pod["nodeSelector"]["cityverse.io/gtp5g-ready"] = "true"
    annotations = {"checksum/config": digest(yaml.safe_dump(config))}
    if networks:
        annotations["k8s.v1.cni.cncf.io/networks"] = json.dumps(networks)
    return obj("Deployment", name, {"replicas": 1, "strategy": {"type": "Recreate"}, "selector": {"matchLabels": labels},
               "template": {"metadata": {"labels": labels, "annotations": annotations}, "spec": pod}})


def configmap(name, data):
    return obj("ConfigMap", name + "-config", data={k: yaml.safe_dump(v, sort_keys=False) for k, v in data.items()})


def free_ran_gnb_objects(name, index, sst, sd, n3, inventory):
    """The pinned, independently benchmarked free-ran-ue gNB wire contract."""
    gnb = "gnb-" + name
    config = {"gnb": {
        "amfN2Ip": "172.22.2.10", "ranN2Ip": f"172.22.2.{30 + index}",
        "upfN3Ip": n3 + ".10", "ranN3Ip": n3 + ".31",
        "ranControlPlaneIp": "0.0.0.0", "ranDataPlaneIp": "0.0.0.0",
        "amfN2Port": 38412, "ranN2Port": 38413,
        "upfN3Port": 2152, "ranN3Port": 2152,
        "ranControlPlanePort": 31413, "ranDataPlanePort": 31414,
        "gnbId": f"00035{index}", "gnbName": f"cv-fru-{name}",
        "plmnId": {"mcc": "208", "mnc": "93"},
        "tai": {"tac": "000001", "broadcastPlmnId": {"mcc": "208", "mnc": "93"}},
        "snssai": {"sst": str(sst), "sd": sd},
        "api": {"ip": "127.0.0.1", "port": 40104}},
        "logger": {"level": "info"}}
    source = obj("ConfigMap", gnb + "-config", data={"gnb.json": json.dumps(config, separators=(",", ":"))})
    dep = deployment(gnb, "ran", selected_gnb_image(name, inventory),
                     ["/bin/sh", "-c", "exec ./free-ran-ue gnb -c /etc/cityverse/gnb.json"], config,
                     [attachment("n2", f"172.22.2.{30 + index}", "n2"),
                      attachment("n3-" + name, n3 + ".31", "n3")])
    pod = dep["spec"]["template"]["spec"]
    pod["containers"][0]["securityContext"] = {"capabilities": {"drop": ["ALL"], "add": ["NET_ADMIN"]},
                                                 "allowPrivilegeEscalation": False}
    pod["containers"][0]["readinessProbe"] = {"tcpSocket": {"port": 31413},
                                                   "initialDelaySeconds": 5, "periodSeconds": 5}
    evidence_source = source_configmap("cityverse-ran-evidence-source", ["onprem/api/evidence_endpoint.py"])
    attach_ran_evidence(dep, "gnb", digest(json.dumps(evidence_source["data"], sort_keys=True)))
    pod["initContainers"] = [{"name": "wait-amf", "image": "curlimages/curl:8.7.1@" + IMAGES["curlimages/curl:8.7.1"],
        "command": ["/bin/sh", "-ec", f"until curl -sS --connect-timeout 2 --max-time 3 -o /dev/null http://{inventory['release']}-free5gc-amf-service:8080/; do sleep 2; done"],
        "resources": {"requests": {"cpu": "10m", "memory": "16Mi"}, "limits": {"cpu": "100m", "memory": "64Mi"}}}]
    service = obj("Service", gnb, {"clusterIP": "None", "selector": {"app.kubernetes.io/name": gnb},
        "ports": [{"name": "control", "port": 31413, "targetPort": 31413, "protocol": "TCP"},
                  {"name": "data", "port": 31414, "targetPort": 31414, "protocol": "UDP"}]})
    return source, dep, service


def python_image():
    return "python:3.11-slim@" + IMAGES["python:3.11-slim"]


def source_configmap(name, modules):
    """Mount the actual reviewed stdlib collector/provisioner, never a placeholder."""
    backend = ROOT.parents[2] / "backend"
    return obj("ConfigMap", name, data={module.replace("/", "__"): (backend / module).read_text(encoding="utf-8") for module in modules})


def source_items(modules):
    """Project ConfigMap keys into the backend package tree in the container."""
    return [{"key": module.replace("/", "__"), "path": module} for module in modules]


def add_upf_collector(dep, slice_name, source_checksum):
    pod = dep["spec"]["template"]["spec"]
    dep["spec"]["template"]["metadata"]["annotations"]["checksum/upf-collector"] = source_checksum
    pod["volumes"].append({"name": "collector-source", "configMap": {"name": "cityverse-upf-collector-source", "items": source_items(["onprem/integrations/upf.py"])}})
    pod["containers"].append({"name": "upf-evidence", "image": python_image(), "workingDir": "/opt/cityverse",
        "command": ["python", "-m", "backend.onprem.integrations.upf"],
        "args": ["--upf", "upf-" + slice_name, "--interface", "upfgtp", "--host", "$(POD_IP)", "--port", "9081", "--loopback-listener"],
        "env": [{"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}}, {"name": "PYTHONDONTWRITEBYTECODE", "value": "1"}],
        "ports": [{"name": "upf-evidence", "containerPort": 9081}],
        "securityContext": {"runAsUser": 0, "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                            "capabilities": {"drop": ["ALL"], "add": ["NET_ADMIN"]}},
        "volumeMounts": [{"name": "collector-source", "mountPath": "/opt/cityverse/backend", "readOnly": True}],
        "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}, "limits": {"cpu": "500m", "memory": "256Mi"}},
        "readinessProbe": {"tcpSocket": {"port": 9081}, "periodSeconds": 5}})
    return obj("Service", "upf-" + slice_name + "-evidence", {"selector": {"app.kubernetes.io/name": "upf-" + slice_name},
               "ports": [{"name": "http-evidence", "port": 9081, "targetPort": "upf-evidence", "protocol": "TCP"}]})


def provisioning_objects():
    subscriber_modules = ["onprem/api/subscribers.py", "onprem/runtime/ue.py"]
    source = source_configmap("cityverse-subscriber-source", subscriber_modules)
    pod = {"restartPolicy": "Never", "automountServiceAccountToken": False, "nodeSelector": {"cityverse.io/role": "core"},
           "containers": [{"name": "provision", "image": python_image(), "workingDir": "/opt/cityverse",
                           "command": ["python", "-m", "backend.onprem.api.subscribers"],
                           "args": ["--apply", "--credentials-file", "/var/run/cityverse/credentials/groups.json"],
                           "env": [{"name": "PYTHONDONTWRITEBYTECODE", "value": "1"},
                                   {"name": "CITYVERSE_ONPREM_WEBCONSOLE_URL", "valueFrom": {"secretKeyRef": {"name": "cityverse-webconsole-access", "key": "url"}}},
                                   {"name": "CITYVERSE_ONPREM_WEBCONSOLE_TOKEN", "valueFrom": {"secretKeyRef": {"name": "cityverse-webconsole-access", "key": "token"}}}],
                           "securityContext": {"runAsUser": 1000, "runAsNonRoot": True, "readOnlyRootFilesystem": True, "allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}},
                           "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}, "limits": {"cpu": "1", "memory": "512Mi"}},
                           "volumeMounts": [{"name": "source", "mountPath": "/opt/cityverse/backend", "readOnly": True},
                                            {"name": "credentials", "mountPath": "/var/run/cityverse/credentials", "readOnly": True}]}],
           "volumes": [{"name": "source", "configMap": {"name": source["metadata"]["name"], "items": source_items(subscriber_modules)}},
                       {"name": "credentials", "secret": {"secretName": "cityverse-ue-credentials", "defaultMode": 292}}]}
    job = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "cityverse-subscriber-provision"},
           "spec": {"suspend": True, "backoffLimit": 0, "activeDeadlineSeconds": 1800,
                    "template": {"metadata": {"labels": {"cityverse.io/component": "subscriber-provisioner"}, "annotations": {"checksum/source": digest(json.dumps(source["data"], sort_keys=True))}}, "spec": pod}}}
    return [source, job]


def burst_resources(cpu_request, memory_request, memory_limit):
    # A null value removes the upstream chart's CPU ceiling during Helm merge.
    # The dedicated lab retains scheduling requests and hard memory bounds.
    return {"requests": {"cpu": cpu_request, "memory": memory_request},
            "limits": {"cpu": None, "memory": memory_limit}}


def upf_bootstrap_command(pool, n6):
    """Keep UPF networking safe to replay after a container-only restart."""
    return ["/bin/sh", "-ec", (
        "echo 1 > /proc/sys/net/ipv4/ip_forward; "
        "iptables -C FORWARD -j ACCEPT 2>/dev/null || iptables -A FORWARD -j ACCEPT; "
        f"iptables -t nat -C POSTROUTING -s {pool} -o n6 -j MASQUERADE 2>/dev/null || "
        f"iptables -t nat -A POSTROUTING -s {pool} -o n6 -j MASQUERADE; "
        f"ip rule show | grep -Fq 'from {pool} lookup 1200' || ip rule add from {pool} table 1200; "
        f"ip route replace {n6}.0/24 dev n6 table 1200; "
        f"ip route replace default via {n6}.1 dev n6 table 1200; "
        "exec /free5gc/upf -c /etc/cityverse/upfcfg.yaml"
    )]


def build_values(source, inventory):
    if inventory.get("ranBackend", "free-ran-ue") != "free-ran-ue":
        raise ValueError("Only free-ran-ue is supported as the on-prem RAN backend")
    slices = [{"sst": sst, "sd": sd} for _, sst, sd in SLICES]
    plmn = {"mcc": "208", "mnc": "93"}
    core = {"deploySmf": False, "deployUpf": False, "deployNssf": False, "deployN3iwf": False, "deployNef": False, "deployChf": False,
            "deployDbPython": False, "mongodb": {"useStatefulSet": True, "extraDeploy": [], "nodeSelector": {"cityverse.io/role": "core"},
            "persistence": {"enabled": True, "size": "10Gi", "storageClass": inventory["storageClass"]}}}
    for nf in ("amf", "ausf", "nrf", "nssf", "pcf", "udm", "udr", "webui"):
        core["free5gc-" + nf] = {nf: {"nodeSelector": {"cityverse.io/role": "core"}, "image": {"tag": "v4.2.2@" + IMAGES["free5gc/" + nf + ":v4.2.2"]}},
                               "initcontainers": {"curl": {"tag": "8.7.1@" + IMAGES["curlimages/curl:8.7.1"]}, "busybox": {"tag": "1.32.0@" + IMAGES["busybox:1.32.0"]}}}
    core["mongodb"]["image"] = {"digest": IMAGES["docker.io/bitnamilegacy/mongodb:7.0.9-debian-12-r4"]}
    # Real burst tests hit CFS throttling and Mongo probe timeouts. Do not cap
    # latency-sensitive NFs below a core; requests still arbitrate CPU sharing.
    for nf in ("amf", "ausf", "nrf", "udm", "udr", "pcf"):
        core["free5gc-" + nf][nf]["resources"] = burst_resources("150m" if nf == "amf" else "100m", "128Mi", "256Mi")
    core["mongodb"]["resources"] = burst_resources("500m", "512Mi", "768Mi")
    # Mongo's explicit resources replaces its preset instead of merging an
    # existing CPU key. Unlike NF values it must omit, not emit, a null CPU.
    core["mongodb"]["resources"]["limits"].pop("cpu")
    core["mongodb"]["resources"]["requests"]["ephemeral-storage"] = "50Mi"
    core["mongodb"]["resources"]["limits"]["ephemeral-storage"] = "1Gi"
    core["free5gc-webui"]["webui"]["service"] = {"type": "ClusterIP", "nodePort": None}
    mongo_values = yaml.safe_load((source / "charts/free5gc/charts/mongodb-15.6.0/values.yaml").read_text(encoding="utf-8"))
    core["mongodb"]["initContainers"] = mongo_values["initContainers"]
    tini_path = ROOT / "assets/tini-0.19.0-bookworm-amd64"
    tini_bytes = tini_path.read_bytes()
    if hashlib.sha256(tini_bytes).hexdigest() != "3a809bd78682d860096f95718e77db0d3bb6d8e93c38135036d6c5b4e857d275":
        raise ValueError("pinned MongoDB tini binary checksum mismatch")
    if len(core["mongodb"]["initContainers"]) != 1 or core["mongodb"]["initContainers"][0]["name"] != "install-tini":
        raise ValueError("unexpected MongoDB init container layout")
    tini_init = core["mongodb"]["initContainers"][0]
    tini_init["command"] = ["sh", "-ec", "cp /opt/cityverse-tini/tini /tmp/tini\nchmod +x /tmp/tini"]
    tini_init["volumeMounts"].append({"name": "cityverse-mongodb-tini", "mountPath": "/opt/cityverse-tini", "readOnly": True})
    core["mongodb"]["extraVolumes"] = mongo_values["extraVolumes"] + [
        {"name": "cityverse-mongodb-tini", "configMap": {"name": "cityverse-mongodb-tini", "defaultMode": 365}}]
    for container in core["mongodb"]["initContainers"]:
        container["image"] += "@" + IMAGES[container["image"]]
    core["free5gc-nrf"]["db"] = {"enabled": False}
    # v4.2.2 has an unconditional readinessProbe plus a duplicate conditional one.
    core["free5gc-nrf"]["nrf"]["readinessProbe"] = {"enabled": False}
    # Official AMF supports custom configuration in both network modes.
    upstream = yaml.safe_load((source / "charts/free5gc/charts/free5gc-amf/values.yaml").read_text())
    amf_config = yaml.safe_load(upstream["amf"]["configuration"]["configuration"])
    amf_config.pop("serviceNameList", None)  # emitted by the upstream template itself
    amf_config["plmnSupportList"] = [{"plmnId": plmn, "snssaiList": slices}]
    amf_config["servedGuamiList"] = [{"plmnId": plmn, "amfId": "cafe00"}]
    amf_config["supportTaiList"] = [{"plmnId": plmn, "tac": "000001"}]
    core["free5gc-amf"]["amf"]["configuration"] = {"configuration": yaml.safe_dump(amf_config, sort_keys=False)}
    nssf_config = {"nssfName": "NSSF", "supportedPlmnList": [plmn],
                   "supportedNssaiInPlmnList": [{"plmnId": plmn, "supportedSnssaiList": slices}],
                   "taList": [{"tai": {"plmnId": plmn, "tac": "000001"}, "accessType": "3GPP_ACCESS", "supportedSnssaiList": slices}]}
    core["free5gc-nssf"]["nssf"]["configuration"] = {"configuration": yaml.safe_dump(nssf_config, sort_keys=False)}
    # Disable upstream NAD generation; use its supported AMF attachment name.
    core["global"] = {"amf": {"multus": {"enabled": True, "n2if": {"ipAddress": "172.22.2.10"},
                      "n2network": {"enabled": False, "name": "n2", "cidr": 24, "gatewayIP": "172.22.2.1"}},
                      "service": {"ngap": {"enabled": False}}}}
    release = inventory["release"]
    core["free5gc-amf"]["amf"]["podAnnotations"] = {"k8s.v1.cni.cncf.io/networks": json.dumps([attachment("n2", "172.22.2.10", "n2")])}
    objects = [nad("n2", inventory["interfaces"]["n2"]), nad("n4", inventory["interfaces"]["n4"])]
    objects.append({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "cityverse-mongodb-tini"},
                    "binaryData": {"tini": base64.b64encode(tini_bytes).decode("ascii")}})
    collector_source = source_configmap("cityverse-upf-collector-source", ["onprem/integrations/upf.py"])
    objects.append(collector_source)
    objects.append(source_configmap("cityverse-ran-evidence-source", ["onprem/api/evidence_endpoint.py"]))
    collector_checksum = digest(json.dumps(collector_source["data"], sort_keys=True))
    objects.extend(provisioning_objects())
    # Standard NetworkPolicy covers the primary CNI. The listener binds only PodIP,
    # so it cannot be reached on N3/N4/N6 Multus addresses.
    objects.append({"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy", "metadata": {"name": "cityverse-upf-evidence"},
                    "spec": {"podSelector": {"matchLabels": {"cityverse.io/role": "upf"}}, "policyTypes": ["Ingress"],
                             "ingress": [{"ports": [{"protocol": "TCP", "port": 9081}], "from": [{"podSelector": {"matchLabels": {"cityverse.io/component": "coordinator"}}}]}]}})
    nssf_config.update({"serviceNameList": ["nnssf-nsselection", "nnssf-nssaiavailability"],
                        "sbi": {"scheme": "http", "registerIPv4": "nssf", "bindingIPv4": "0.0.0.0", "port": 8000},
                        "nrfUri": "http://nrf-nnrf:8000",
                        "nsiList": [{"snssai": snssai, "nsiInformationList": [{"nrfId": "http://nrf-nnrf:8000/nnrf-nfm/v1/nf-instances", "nsiId": str(index)}]} for index, snssai in enumerate(slices, 1)],
                        "amfSetList": [], "amfList": []})
    nssf_document = {"info": {"version": "1.0.2", "description": "CityVerse four-slice selection"}, "configuration": nssf_config,
                     "logger": {"enable": True, "level": "info", "reportCaller": False}}
    objects.append(configmap("nssf", {"nssfcfg.yaml": nssf_document}))
    nssf_dep = deployment("nssf", "core", "free5gc/nssf:v4.2.2", ["/free5gc/nssf", "-c", "/etc/cityverse/nssfcfg.yaml"], nssf_document)
    nssf_dep["spec"]["template"]["spec"]["containers"][0]["readinessProbe"] = {"tcpSocket": {"port": 8000}, "periodSeconds": 5}
    objects.append(nssf_dep)
    objects.append(obj("Service", "nssf", {"selector": {"app.kubernetes.io/name": "nssf"}, "ports": [{"name": "sbi", "port": 8000, "targetPort": 8000}]}))
    # Upstream SMF selects the first abstract AN before S-NSSAI UPF matching.
    # One logical access vertex avoids nondeterministic disconnected paths;
    # physical gNBs and their isolated N3 networks remain four distinct workloads.
    upnodes, links, infos = {"ran-access": {"type": "AN"}}, [], []
    for index, (name, sst, sd) in enumerate(SLICES, 1):
        pool = f"10.{100 + index}.0.0/21"
        n3, n4, n6 = f"172.22.{30 + index}", f"172.22.4.{20 + index}", f"172.22.{60 + index}"
        for net in ("n3-" + name, "n6-" + name):
            objects.append(nad(net, inventory["interfaces"][net]))
        upf = "upf-" + name
        config = {"version": "1.0.3", "description": name + " dedicated UPF", "pfcp": {"addr": n4, "nodeID": n4, "retransTimeout": "1s", "maxRetrans": 3},
                  "gtpu": {"forwarder": "gtp5g", "ifList": [{"addr": n3 + ".10", "type": "N3"}]},
                  "dnnList": [{"dnn": "internet", "cidr": pool, "natifname": "n6"}], "logger": {"enable": True, "level": "info", "reportCaller": False}}
        objects.append(configmap(upf, {"upfcfg.yaml": config}))
        command = upf_bootstrap_command(pool, n6)
        dep = deployment(upf, "upf", LOCK["images"]["upf"], command, config,
                         [attachment("n3-" + name, n3 + ".10", "n3"), attachment("n4", n4, "n4"), attachment("n6-" + name, n6 + ".10", "n6")], True)
        dep["spec"]["template"]["spec"]["containers"][0]["readinessProbe"] = {"exec": {"command": ["/bin/sh", "-ec", "ip link show upfgtp; grep -qi ':2265 ' /proc/net/udp"]}, "initialDelaySeconds": 5, "periodSeconds": 5}
        objects.append(add_upf_collector(dep, name, collector_checksum))
        if inventory.get('enablePolicyCaptureWorker') is True and name == 'embb':
            runpy.run_path(str(ROOT / 'capture_sidecar.py'))['add_capture_sidecar'](dep, inventory.get('policyCaptureImage'))
        objects.append(dep)
        objects.extend(free_ran_gnb_objects(name, index, sst, sd, n3, inventory))
        # Kernel ICMP replies on the isolated N6 address; no management-network destination.
        endpoint = "n6-" + name
        objects.append(configmap(endpoint, {}))
        endpoint_deployment = deployment(endpoint, "upf", LOCK["images"]["probe"], ["/bin/sh", "-ec", "exec sleep infinity"], {}, [attachment(endpoint, n6 + ".20", "n6")])
        endpoint_deployment["spec"]["template"]["spec"]["containers"][0]["resources"] = {"requests": {"cpu": "10m", "memory": "16Mi"}, "limits": {"cpu": "100m", "memory": "64Mi"}}
        if inventory.get("enableTrafficWorkers") is True:
            add_n6_traffic_worker(endpoint_deployment)
        objects.append(endpoint_deployment)
        snssai = {"sst": sst, "sd": sd}
        upnodes[upf] = {"type": "UPF", "nodeID": n4, "addr": n4,
                       "sNssaiUpfInfos": [{"sNssai": snssai, "dnnUpfInfoList": [{"dnn": "internet", "pools": [{"cidr": pool}]}]}],
                       "interfaces": [{"interfaceType": "N3", "endpoints": [n3 + ".10"], "networkInstances": ["internet"]}]}
        links.append({"A": "ran-access", "B": upf})
        infos.append({"sNssai": snssai, "dnnInfos": [{"dnn": "internet", "dns": {"ipv4": "1.1.1.1"}}]})
    smf_config = {"info": {"version": "1.0.7", "description": "CityVerse four dedicated slice UPFs"}, "configuration": {
        "smfName": "SMF", "sbi": {"scheme": "http", "registerIPv4": "smf", "bindingIPv4": "0.0.0.0", "port": 8000},
        "serviceNameList": ["nsmf-pdusession", "nsmf-event-exposure", "nsmf-oam"], "nrfUri": "http://nrf-nnrf:8000",
        # SMF 2232d299 exits its recovery loop when heartbeatInterval is zero.
        "pfcp": {"nodeID": "172.22.4.10", "listenAddr": "172.22.4.10", "externalAddr": "172.22.4.10",
                 "heartbeatInterval": "5s", "assocFailRetryInterval": "5s", "assocFailAlertInterval": "5m"},
        "snssaiInfos": infos, "plmnList": [plmn], "userplaneInformation": {"upNodes": upnodes, "links": links},
        "locality": "area1", "urrPeriod": 10, "urrThreshold": 1_000_000, "requestedUnit": 1000,
        "t3591": {"enable": True, "expireTime": "16s", "maxRetryTimes": 3}, "t3592": {"enable": True, "expireTime": "16s", "maxRetryTimes": 3}},
        "logger": {"enable": True, "level": "info", "reportCaller": False}}
    objects.append(configmap("smf", {"smfcfg.yaml": smf_config, "uerouting.yaml": {"info": {"version": "1.0.7", "description": "Per slice SMF selection"}, "ueRoutingInfo": {}}}))
    smf_inventory_image = selected_smf_inventory_image(inventory)
    smf_qer_image = selected_smf_group_qer_image(inventory)
    smf_dep = deployment("smf", "core", smf_qer_image or smf_inventory_image or LOCK["images"]["smf"], ["/free5gc/smf", "-c", "/etc/cityverse/smfcfg.yaml", "-u", "/etc/cityverse/uerouting.yaml"], smf_config, [attachment("n4", "172.22.4.10", "n4")])
    if smf_inventory_image:
        smf_dep["spec"]["template"]["spec"]["containers"][0].setdefault("env", []).append({
            "name": "CITYVERSE_SMF_INVENTORY_TOKEN",
            "valueFrom": {"secretKeyRef": {"name": "cityverse-smf-inventory", "key": "token"}},
        })
    if smf_qer_image:
        smf_pod = smf_dep["spec"]["template"]["spec"]
        # The pinned distroless/nonroot SMF must be able to read its Secret
        # without making the actuator credential world-readable.
        smf_pod.setdefault("securityContext", {})["fsGroup"] = 65532
        smf_container = smf_pod["containers"][0]
        smf_container.setdefault("env", []).extend([
            {"name": "SMF_QER_ACTUATOR_SUPI_ONLY", "value": "true"},
            {"name": "SMF_QER_ACTUATOR_TOKEN_FILE", "value": "/var/run/secrets/5gcityverse/qer-actuator/token"},
        ])
        smf_container.setdefault("volumeMounts", []).append({"name": "qer-actuator-token",
            "mountPath": "/var/run/secrets/5gcityverse/qer-actuator", "readOnly": True})
        # Non-optional Secret volume: kubelet cannot start or mark the Pod ready
        # until the operator provisions this credential outside the renderer.
        smf_pod.setdefault("volumes", []).append({"name": "qer-actuator-token", "secret": {
            "secretName": "smf-qer-actuator-token", "optional": False, "defaultMode": 288,
            "items": [{"key": "token", "path": "token"}]}})
    smf_dep["spec"]["template"]["spec"]["containers"][0]["readinessProbe"] = {"tcpSocket": {"port": 8000}, "periodSeconds": 5}
    objects.append(smf_dep)
    objects.append(obj("Service", "smf", {"selector": {"app.kubernetes.io/name": "smf"}, "ports": [{"name": "sbi", "port": 8000, "targetPort": 8000}]}))
    for document in objects:
        document["metadata"]["namespace"] = inventory["namespace"]
    return {"free5gc": core, "runtimeObjects": objects}


def verify_upstream(source):
    if run("git", "rev-parse", "HEAD", cwd=source).strip() != LOCK["revision"]:
        raise ValueError("upstream revision mismatch")
    if run("git", "status", "--porcelain", "--untracked-files=all", cwd=source).strip():
        raise ValueError("upstream source modified; refusing render")
    return run("git", "rev-parse", "HEAD^{tree}", cwd=source).strip()


NAMESPACED_KINDS = {"ConfigMap", "Secret", "Service", "ServiceAccount", "Pod", "Deployment", "StatefulSet", "DaemonSet", "Job", "CronJob",
                    "Role", "RoleBinding", "PersistentVolumeClaim", "NetworkAttachmentDefinition", "NetworkPolicy", "PodDisruptionBudget", "HorizontalPodAutoscaler", "Ingress"}
CLUSTER_KINDS = {"Namespace", "ClusterRole", "ClusterRoleBinding", "PersistentVolume", "StorageClass", "CustomResourceDefinition"}


def selected_amf_image(inventory):
    """Optional lab-only custom binary; never infer an unpinned image/tag."""
    if "amfImage" not in inventory:
        return None
    image = inventory["amfImage"]
    if not isinstance(image, str) or not re.fullmatch(r"docker\.io/cityverse/amf@sha256:[0-9a-f]{64}", image):
        raise ValueError("amfImage must be an immutable cityverse AMF distribution digest")
    return image


def selected_ausf_image(inventory):
    """Optional immutable AUSF binary overlay for persistent NRF profiles."""
    if "ausfImage" not in inventory:
        return None
    image = inventory["ausfImage"]
    if not isinstance(image, str) or not re.fullmatch(r"docker\.io/cityverse/ausf@sha256:[0-9a-f]{64}", image):
        raise ValueError("ausfImage must be an immutable cityverse AUSF distribution digest")
    return image


def selected_udm_image(inventory):
    """Optional immutable UDM binary overlay for transient NRF discovery retries."""
    if "udmImage" not in inventory:
        return None
    image = inventory["udmImage"]
    if not isinstance(image, str) or not re.fullmatch(r"docker\.io/cityverse/udm@sha256:[0-9a-f]{64}", image):
        raise ValueError("udmImage must be an immutable cityverse UDM distribution digest")
    return image


def selected_pcf_boot_image(inventory):
    """Explicit offline candidate; a new PCF process cannot prove the prior epoch."""
    if "pcfBootReceipt" not in inventory:
        return None
    setting = inventory["pcfBootReceipt"]
    if (not isinstance(setting, dict) or set(setting) != {"enabled", "image"}
            or setting["enabled"] is not True or not isinstance(setting["image"], str)
            or not re.fullmatch(r"docker\.io/cityverse/pcf@sha256:[0-9a-f]{64}", setting["image"])):
        raise ValueError("pcfBootReceipt requires enabled true and immutable cityverse PCF image")
    return setting["image"]


def selected_pcf_recovery_image(inventory):
    """Separate explicit PCF quarantine candidate; never infer from boot receipt."""
    if "pcfRecoveryQuarantine" not in inventory:
        return None
    if "pcfBootReceipt" in inventory:
        raise ValueError("PCF recovery quarantine and boot receipt selections are exclusive")
    setting = inventory["pcfRecoveryQuarantine"]
    if (not isinstance(setting, dict) or set(setting) != {"enabled", "image"}
            or setting["enabled"] is not True or not isinstance(setting["image"], str)
            or not re.fullmatch(r"docker\.io/cityverse/pcf@sha256:[0-9a-f]{64}", setting["image"])):
        raise ValueError("pcfRecoveryQuarantine requires enabled true and immutable cityverse PCF image")
    return setting["image"]


def selected_smf_inventory_image(inventory):
    """Opt-in authoritative inventory image; reject tags and local image IDs."""
    if "smfInventoryImage" not in inventory:
        return None
    image = inventory["smfInventoryImage"]
    if not isinstance(image, str) or not re.fullmatch(
            r"docker\.io/cityverse/free5gc-smf@sha256:[0-9a-f]{64}", image):
        raise ValueError("smfInventoryImage must be an immutable cityverse/free5gc-smf distribution digest")
    return image


def selected_smf_group_qer_image(inventory):
    """An independently opted-in, immutable SUPI-only SMF; never infer from inventory."""
    if "smfGroupQer" not in inventory:
        return None
    setting = inventory["smfGroupQer"]
    if not isinstance(setting, dict) or set(setting) != {"enabled", "image"} or setting["enabled"] is not True:
        raise ValueError("smfGroupQer requires enabled=true and an explicit image")
    image = setting["image"]
    if not isinstance(image, str) or not re.fullmatch(
            r"docker\.io/cityverse/free5gc-smf@sha256:[0-9a-f]{64}", image):
        raise ValueError("smfGroupQer.image must be an immutable cityverse/free5gc-smf digest")
    inventory_image = selected_smf_inventory_image(inventory)
    if inventory_image is not None and inventory_image != image:
        raise ValueError("smfGroupQer.image must equal smfInventoryImage when both are set")
    return image


def compose_namespace(text, namespace, amf_image=None, ausf_image=None, udm_image=None,
                      pcf_boot_image=None, pcf_recovery_image=None):
    """Fill namespace and enforce singleton AMF Recreate; preserve NF config."""
    if not re.fullmatch(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?", namespace) or len(namespace) > 63:
        raise ValueError("invalid namespace")
    if amf_image is not None:
        selected_amf_image({"amfImage": amf_image})
    if ausf_image is not None:
        selected_ausf_image({"ausfImage": ausf_image})
    if udm_image is not None:
        selected_udm_image({"udmImage": udm_image})
    if pcf_boot_image is not None:
        selected_pcf_boot_image({"pcfBootReceipt": {"enabled": True, "image": pcf_boot_image}})
    if pcf_recovery_image is not None:
        selected_pcf_recovery_image({"pcfRecoveryQuarantine": {"enabled": True, "image": pcf_recovery_image}})
    if pcf_boot_image is not None and pcf_recovery_image is not None:
        raise ValueError("PCF candidate selections are exclusive")
    docs = [d for d in yaml.load_all(text, Loader=UniqueLoader) if d]
    selected_amf = selected_ausf = selected_udm = selected_pcf = 0
    for document in docs:
        if document["kind"] == "PersistentVolume":
            raise ValueError("runtime must not provision upstream demo PersistentVolume")
        if document["kind"] == "Service" and document.get("spec", {}).get("type", "ClusterIP") in ("NodePort", "LoadBalancer"):
            raise ValueError("externally exposed Service is forbidden in private runtime")
        kind = document["kind"]
        if kind in NAMESPACED_KINDS:
            metadata = document["metadata"]
            if metadata.get("namespace", namespace) != namespace:
                raise ValueError("resource targets unexpected namespace: " + metadata["name"])
            metadata["namespace"] = namespace
            if kind == "Deployment":
                nf = metadata.get("labels", {}).get("nf")
                if (nf in NF_INSTANCE_IDS
                        and metadata.get("labels", {}).get("app.kubernetes.io/name") == "free5gc-" + nf):
                    containers = [c for c in document["spec"]["template"]["spec"]["containers"]
                                  if c.get("name") == nf]
                    if len(containers) != 1:
                        raise ValueError("stable NF identity requires exact named container: " + nf)
                    env = containers[0].setdefault("env", [])
                    key = nf.upper() + "_NF_INSTANCE_ID"
                    existing = [item for item in env if item.get("name") == key]
                    if existing and existing != [{"name": key, "value": NF_INSTANCE_IDS[nf]}]:
                        raise ValueError("upstream defines conflicting NF identity: " + nf)
                    if not existing:
                        env.append({"name": key, "value": NF_INSTANCE_IDS[nf]})
            # Pinned upstream AMF chart exposes no Deployment strategy value.
            # Its fixed N2 address must never overlap between two AMF Pods.
            if (kind == "Deployment" and metadata.get("labels", {}).get("app.kubernetes.io/name") == "free5gc-amf"
                    and metadata.get("labels", {}).get("nf") == "amf"):
                if type(document["spec"].get("replicas")) is not int or document["spec"]["replicas"] != 1:
                    raise ValueError("fixed-address AMF requires one replica")
                document["spec"]["strategy"] = {"type": "Recreate"}
                source = source_configmap("cityverse-ran-evidence-source", ["onprem/api/evidence_endpoint.py"])
                attach_ran_evidence(document, "amf", digest(json.dumps(source["data"], sort_keys=True)))
                if amf_image is not None:
                    containers = [c for c in document["spec"]["template"]["spec"]["containers"] if c.get("name") == "amf"]
                    if len(containers) != 1:
                        raise ValueError("AMF image selection requires exact named container")
                    containers[0]["image"] = amf_image
                    selected_amf += 1
            if (kind == "Deployment" and metadata.get("labels", {}).get("app.kubernetes.io/name") == "free5gc-ausf"
                    and metadata.get("labels", {}).get("nf") == "ausf" and ausf_image is not None):
                containers = [c for c in document["spec"]["template"]["spec"]["containers"] if c.get("name") == "ausf"]
                if len(containers) != 1:
                    raise ValueError("AUSF image selection requires exact named container")
                containers[0]["image"] = ausf_image
                selected_ausf += 1
            if (kind == "Deployment" and metadata.get("labels", {}).get("app.kubernetes.io/name") == "free5gc-udm"
                    and metadata.get("labels", {}).get("nf") == "udm" and udm_image is not None):
                containers = [c for c in document["spec"]["template"]["spec"]["containers"] if c.get("name") == "udm"]
                if len(containers) != 1:
                    raise ValueError("UDM image selection requires exact named container")
                containers[0]["image"] = udm_image
                selected_udm += 1
            if (kind == "Deployment" and metadata.get("labels", {}).get("app.kubernetes.io/name") == "free5gc-pcf"
                    and metadata.get("labels", {}).get("nf") == "pcf"
                    and (pcf_boot_image is not None or pcf_recovery_image is not None)):
                containers = [c for c in document["spec"]["template"]["spec"]["containers"] if c.get("name") == "pcf"]
                if len(containers) != 1:
                    raise ValueError("PCF boot image selection requires exact named container")
                container = containers[0]
                container["image"] = pcf_recovery_image if pcf_recovery_image is not None else pcf_boot_image
                env = container.setdefault("env", [])
                pod_uid_env = {"name": "CITYVERSE_PCF_POD_UID", "valueFrom": {"fieldRef": {
                    "apiVersion": "v1", "fieldPath": "metadata.uid"}}}
                existing = [item for item in env if item.get("name") == "CITYVERSE_PCF_POD_UID"]
                if existing and existing != [pod_uid_env]:
                    raise ValueError("upstream defines conflicting PCF Pod UID")
                if not existing:
                    env.append(pod_uid_env)
                if pcf_recovery_image is not None:
                    if type(document["spec"].get("replicas")) is not int or document["spec"]["replicas"] != 1:
                        raise ValueError("PCF quarantine requires one replica")
                    document["spec"]["strategy"] = {"type": "Recreate"}
                    quarantine_env = {"name": "CITYVERSE_PCF_RECOVERY_QUARANTINE", "value": "1"}
                    existing = [item for item in env if item.get("name") == quarantine_env["name"]]
                    if existing and existing != [quarantine_env]:
                        raise ValueError("upstream defines conflicting PCF quarantine mode")
                    if not existing:
                        env.append(quarantine_env)
                # The receipt route admits only loopback. Kubelet httpGet uses
                # Pod IP, so an exec probe must query localhost in the PCF Pod.
                container["readinessProbe"] = {"exec": {"command": ["/bin/sh", "-ec",
                    ("wget -q -O /dev/null http://127.0.0.1:8080/npcf-oam/v1/boot-receipt && "
                     "wget -q -O /dev/null http://127.0.0.1:8080/npcf-oam/v1/recovery-current")
                    if pcf_recovery_image is not None else
                    "wget -q -O /dev/null http://127.0.0.1:8080/npcf-oam/v1/boot-receipt"]},
                    "initialDelaySeconds": 10, "periodSeconds": 5, "timeoutSeconds": 3, "failureThreshold": 12}
                selected_pcf += 1
        elif kind not in CLUSTER_KINDS:
            raise ValueError("unknown resource scope: " + kind)
    if amf_image is not None and selected_amf != 1:
        raise ValueError("AMF image selection requires exact singleton Deployment")
    if ausf_image is not None and selected_ausf != 1:
        raise ValueError("AUSF image selection requires exact singleton Deployment")
    if udm_image is not None and selected_udm != 1:
        raise ValueError("UDM image selection requires exact singleton Deployment")
    if pcf_boot_image is not None and selected_pcf != 1:
        raise ValueError("PCF boot image selection requires exact singleton Deployment")
    if pcf_recovery_image is not None and selected_pcf != 1:
        raise ValueError("PCF recovery image selection requires exact singleton Deployment")
    return yaml.safe_dump_all(docs, sort_keys=False, explicit_start=True)


def validate_smf_topology(config):
    topology = config['configuration']['userplaneInformation']
    nodes = topology['upNodes']
    access = [name for name, node in nodes.items() if node['type'] == 'AN']
    expected = {'upf-' + name for name, _, _ in SLICES}
    if len(access) != 1:
        raise ValueError('SMF requires one logical AN for deterministic UPF selection')
    if {name for name, node in nodes.items() if node['type'] == 'UPF'} != expected:
        raise ValueError('SMF requires four dedicated slice UPFs')
    if {(link['A'], link['B']) for link in topology['links']} != {(access[0], name) for name in expected}:
        raise ValueError('SMF logical AN must reach all four dedicated UPFs')


def validate_render(text, namespace=None):
    docs = [d for d in yaml.load_all(text, Loader=UniqueLoader) if d]
    identities = [(d["kind"], d["metadata"]["name"]) for d in docs]
    if len(identities) != len(set(identities)):
        raise ValueError("duplicate resource identity")
    for document in docs:
        if document["kind"] == "PersistentVolume":
            raise ValueError("runtime must not provision upstream demo PersistentVolume")
        if document["kind"] == "Service" and document.get("spec", {}).get("type", "ClusterIP") in ("NodePort", "LoadBalancer"):
            raise ValueError("externally exposed Service is forbidden in private runtime")
        if namespace and document["kind"] in NAMESPACED_KINDS and document["metadata"].get("namespace") != namespace:
            raise ValueError("missing or wrong explicit namespace: " + document["metadata"]["name"])
        if document["kind"] == "ConfigMap":
            if document['metadata']['name'] == 'smf-config':
                validate_smf_topology(yaml.load(document['data']['smfcfg.yaml'], Loader=UniqueLoader))
            for name, content in document.get("data", {}).items():
                if name.endswith((".yaml", ".yml")):
                    list(yaml.load_all(content, Loader=UniqueLoader))
    deployments = [d for d in docs if d["kind"] == "Deployment"]
    for prefix in ("upf-", "gnb-", "n6-"):
        actual = {d["metadata"]["name"] for d in deployments if d["metadata"]["name"].startswith(prefix)}
        if actual != {prefix + name for name, _, _ in SLICES}:
            raise ValueError("four-slice workload mismatch: " + prefix)
    for dep in deployments:
        if not dep["spec"]["template"]["spec"].get("nodeSelector"):
            raise ValueError("missing node placement: " + dep["metadata"]["name"])
        name = dep["metadata"]["name"]
        if name.endswith("-amf") or name == "smf" or name.startswith(("upf-", "gnb-", "n6-")):
            if not dep["spec"]["template"]["metadata"].get("annotations", {}).get("k8s.v1.cni.cncf.io/networks"):
                raise ValueError("missing Multus attachment: " + name)
    for workload in [d for d in docs if d["kind"] in ("Pod", "Deployment", "StatefulSet", "DaemonSet", "Job", "CronJob")]:
        if workload["kind"] == "Pod":
            pod = workload["spec"]
        elif workload["kind"] == "CronJob":
            pod = workload["spec"]["jobTemplate"]["spec"]["template"]["spec"]
        else:
            pod = workload["spec"]["template"]["spec"]
        for container in pod.get("containers", []) + pod.get("initContainers", []):
            if "@sha256:" not in container["image"]:
                raise ValueError("image digest missing: " + container["image"])
            for quantities in container.get("resources", {}).values():
                if any(value is None for value in quantities.values()):
                    raise ValueError("null resource quantity: " + container["name"])
    return {"resources": len(docs), "deployments": len(deployments), "sha256": digest(text)}


def render(inventory, output, source_override=None):
    amf_image = selected_amf_image(inventory)
    ausf_image = selected_ausf_image(inventory)
    udm_image = selected_udm_image(inventory)
    pcf_boot_image = selected_pcf_boot_image(inventory)
    pcf_recovery_image = selected_pcf_recovery_image(inventory)
    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="cityverse-helm-") as tmp:
        stage = Path(tmp)
        source = stage / "upstream"
        if source_override:
            verify_upstream(source_override)
            run("git", "clone", "--no-hardlinks", str(source_override.resolve()), str(source))
        else:
            run("git", "clone", "--depth", "1", "--branch", LOCK["tag"], LOCK["repository"], str(source))
        tree = verify_upstream(source)
        chart = stage / "chart"
        shutil.copytree(ROOT / "chart", chart)
        values = stage / "values.yaml"
        values.write_text(yaml.safe_dump(build_values(source, inventory), sort_keys=False), encoding="utf-8")
        run("helm", "dependency", "update", str(chart))
        run("helm", "lint", str(chart), "--strict", "-f", str(values))
        args = ("helm", "template", inventory["release"], str(chart), "--skip-tests", "-n", inventory["namespace"], "-f", str(values))
        raw_first, raw_second = run(*args), run(*args)
        first = compose_namespace(raw_first, inventory["namespace"], amf_image, ausf_image, udm_image,
                                  pcf_boot_image, pcf_recovery_image)
        second = compose_namespace(raw_second, inventory["namespace"], amf_image, ausf_image, udm_image,
                                   pcf_boot_image, pcf_recovery_image)
        if first != second:
            raise ValueError("non-deterministic Helm output")
        verify_upstream(source)
        report = validate_render(first, inventory["namespace"])
        report.update(upstreamRevision=LOCK["revision"], upstreamTree=tree, rawHelmSha256=digest(raw_first), composition="explicit-namespace-and-singleton-amf-recreate", liveValidation="not_configured")
        (output / "runtime.yaml").write_text(first, encoding="utf-8")
        (output / "render-report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        shutil.copy2(chart / "Chart.lock", output / "Chart.lock")
        shutil.copy2(values, output / "values.yaml")
        run("helm", "package", str(chart), "--destination", str(output.resolve()))
        print(json.dumps(report, indent=2))


def validate_route_lookup(routes, expected):
    """Validate kernel route selection only, never infer packet reachability."""
    if not isinstance(routes, list) or len(routes) != 1:
        raise ValueError("route lookup must return exactly one route")
    route = routes[0]
    if route.get("type", "unicast") != "unicast" or route.get("dev") != expected["interface"]:
        raise ValueError("route selects wrong interface or non-unicast path")
    if expected.get("gateway") and route.get("gateway") != expected["gateway"]:
        raise ValueError("route selects wrong gateway")
    return {"destination": expected["destination"], "interface": route["dev"], "gateway": route.get("gateway"), "reachable": "not_tested"}


REQUIRED_NF_TYPES = ("AMF", "AUSF", "UDM", "UDR", "SMF", "NSSF", "PCF")


def expected_nf_instance_ids():
    return {nf.upper(): instance_id for nf, instance_id in NF_INSTANCE_IDS.items()}


def nf_endpoint_identity(instance):
    """Return only advertised service identity; never infer liveness from it."""
    endpoints = []
    for service in instance.get("nfServices") or []:
        for endpoint in service.get("ipEndPoints") or []:
            endpoints.append((service.get("serviceName"), service.get("scheme"),
                              endpoint.get("ipv4Address"), endpoint.get("ipv6Address"),
                              endpoint.get("port"), endpoint.get("transport")))
    identity = (tuple(sorted(instance.get("ipv4Addresses") or [])),
                tuple(sorted(instance.get("ipv6Addresses") or [])),
                tuple(sorted(endpoints)))
    if not any(identity):
        raise ValueError("NF profile has no advertised endpoint identity: " + str(instance.get("nfInstanceId")))
    return identity


def plan_nf_reconciliation(profiles):
    """Classify duplicates without mutation; ambiguity is a hard failure."""
    current, stale = {}, {}
    for nf, expected_id in expected_nf_instance_ids().items():
        instances = profiles.get(nf, {}).get("nfInstances")
        if not isinstance(instances, list) or not instances:
            raise ValueError("no discoverable NF instance: " + nf)
        matches = [item for item in instances if item.get("nfInstanceId") == expected_id]
        if len(matches) != 1 or matches[0].get("nfType") != nf or matches[0].get("nfStatus") != "REGISTERED":
            raise ValueError("stable current NF identity is not uniquely REGISTERED: " + nf)
        fingerprint = nf_endpoint_identity(matches[0])
        candidates = []
        for item in instances:
            candidate_id = item.get("nfInstanceId")
            if candidate_id == expected_id:
                continue
            if (not candidate_id or item.get("nfType") != nf or item.get("nfStatus") != "REGISTERED"
                    or nf_endpoint_identity(item) != fingerprint):
                raise ValueError("ambiguous stale NF profile; refusing reconciliation: " + nf)
            candidates.append(candidate_id)
        current[nf], stale[nf] = expected_id, sorted(candidates)
    return {"mode": "dry-run", "current": current, "staleCandidates": stale,
            "deletionAllowed": False, "activeSessionSafety": "not_proven"}


def validate_nf_registration(profiles):
    for nf in REQUIRED_NF_TYPES:
        instances = profiles.get(nf, {}).get("nfInstances")
        if not isinstance(instances, list) or len(instances) != 1:
            raise ValueError("expected one discoverable NF instance: " + nf)
        instance = instances[0]
        if instance.get("nfType") != nf or instance.get("nfStatus") != "REGISTERED" or not instance.get("nfInstanceId"):
            raise ValueError("NF not REGISTERED: " + nf)
    return {nf: profiles[nf]["nfInstances"][0]["nfInstanceId"] for nf in REQUIRED_NF_TYPES}


def check_nf_registration(inventory, kubeconfig, kubectl_binary):
    context = inventory["context"]
    if not kubeconfig or re.search(r"kind|docker-desktop|minikube|arn:aws|eks|REPLACE", context, re.I):
        raise ValueError("explicit kubeconfig and kubeadm context required")
    command = [kubectl_binary, "--kubeconfig", str(kubeconfig), "--context", context,
               "--request-timeout=15s", "-n", inventory["namespace"]]
    profiles = {}
    for nf in REQUIRED_NF_TYPES:
        profiles[nf] = json.loads(run(*command, "exec", "deployment/" + inventory["release"] + "-free5gc-nrf-nrf",
                                     "-c", "nrf", "--", "wget", "-T", "10", "-qO-",
                                     "http://127.0.0.1:8000/nnrf-disc/v1/nf-instances?requester-nf-type=AMF&target-nf-type=" + nf))
    print(json.dumps({"context": context, "registeredNfs": validate_nf_registration(profiles),
                      "trafficAcceptance": "not_tested"}, indent=2))


def plan_live_nf_reconciliation(inventory, kubeconfig, kubectl_binary):
    context = inventory["context"]
    if not kubeconfig or re.search(r"kind|docker-desktop|minikube|arn:aws|eks|REPLACE", context, re.I):
        raise ValueError("explicit kubeconfig and kubeadm context required")
    command = [kubectl_binary, "--kubeconfig", str(kubeconfig), "--context", context,
               "--request-timeout=15s", "-n", inventory["namespace"]]
    profiles = {nf: json.loads(run(*command, "exec", "deployment/" + inventory["release"] + "-free5gc-nrf-nrf",
                                    "-c", "nrf", "--", "wget", "-T", "10", "-qO-",
                                    "http://127.0.0.1:8000/nnrf-disc/v1/nf-instances?requester-nf-type=AMF&target-nf-type=" + nf))
                for nf in REQUIRED_NF_TYPES}
    print(json.dumps({"context": context, **plan_nf_reconciliation(profiles)}, indent=2))


def preflight_ssh(destination, command, identity, known_hosts):
    """Use a private RAM copy of the lab key with pinned host verification."""
    with tempfile.NamedTemporaryFile(dir="/dev/shm", prefix="cityverse-preflight-key-") as private_key:
        private_key.write(identity.read_bytes())
        private_key.flush()
        return run("ssh", "-F", "none", "-i", private_key.name,
                   "-o", "IdentitiesOnly=yes", "-o", "IdentityAgent=none",
                   "-o", "PreferredAuthentications=publickey", "-o", "BatchMode=yes",
                   "-o", "ConnectTimeout=10", "-o", "GlobalKnownHostsFile=/dev/null",
                   "-o", "StrictHostKeyChecking=yes", "-o", "UpdateHostKeys=no",
                   "-o", "UserKnownHostsFile=" + str(known_hosts), destination, command)


def preflight(inventory, kubeconfig=None, kubectl_binary="kubectl", ssh_identity=None, ssh_known_hosts=None):
    context = inventory["context"]
    if re.search(r"kind|docker-desktop|minikube|arn:aws|eks|REPLACE", context, re.I):
        raise ValueError("explicit kubeadm context required; unsupported context: " + context)
    if not kubeconfig or not Path(kubeconfig).is_file():
        raise ValueError("preflight requires an existing explicit --kubeconfig")
    if not ssh_identity or not Path(ssh_identity).is_file() or Path(ssh_identity).is_symlink():
        raise ValueError("preflight requires an existing regular --ssh-identity")
    if not ssh_known_hosts or not Path(ssh_known_hosts).is_file() or Path(ssh_known_hosts).is_symlink():
        raise ValueError("preflight requires an existing regular --ssh-known-hosts")
    if os.name != "posix" or not Path("/dev/shm").is_dir():
        raise ValueError("preflight SSH must run in WSL/Linux with /dev/shm and a route to the lab management network")
    identity, known_hosts = Path(ssh_identity), Path(ssh_known_hosts)
    def kubectl(*args):
        return json.loads(run(kubectl_binary, "--kubeconfig", str(kubeconfig), "--context", context,
                              "--request-timeout=15s", *args, "-o", "json"))
    kubectl("-n", "kube-system", "get", "configmap", "kubeadm-config")
    nodes = kubectl("get", "nodes")["items"]
    by_name = {n["metadata"]["name"]: n for n in nodes}
    expected = inventory["nodes"]
    if (len({n["name"] for n in expected}) != 3
            or {n["role"] for n in expected} != {"core", "upf", "ran"}
            or sum(n.get("controlPlane") is True for n in expected) != 1
            or next(n for n in expected if n.get("controlPlane") is True)["role"] != "core"):
        raise ValueError("inventory requires exactly three distinct role nodes: core, upf and ran")
    kubectl("get", "crd", "network-attachment-definitions.k8s.cni.cncf.io")
    kubectl("get", "storageclass", inventory["storageClass"])
    daemonsets = kubectl("-n", "kube-system", "get", "daemonsets")["items"]
    multus = [d for d in daemonsets if "multus" in d["metadata"]["name"]]
    if not multus or any(d["status"].get("numberReady", 0) != d["status"].get("desiredNumberScheduled", -1) for d in multus):
        raise ValueError("Multus DaemonSet unavailable")
    route_evidence = []
    for node in expected:
        actual = by_name[node["name"]]
        info = actual["status"]["nodeInfo"]
        if info["operatingSystem"] != "linux" or not info["containerRuntimeVersion"].startswith("containerd://"):
            raise ValueError("Linux/containerd required: " + node["name"])
        if not any(c["type"] == "Ready" and c["status"] == "True" for c in actual["status"]["conditions"]):
            raise ValueError("node not Ready: " + node["name"])
        role = node["role"]
        if actual["metadata"]["labels"].get("cityverse.io/role") != role:
            raise ValueError("missing role label: " + node["name"])
        if node.get("controlPlane") is True:
            if "node-role.kubernetes.io/control-plane" not in actual["metadata"]["labels"]:
                raise ValueError("combined core node is not the kubeadm control-plane: " + node["name"])
            blocking = [taint for taint in actual["spec"].get("taints", [])
                        if taint.get("key") == "node-role.kubernetes.io/control-plane"
                        and taint.get("effect") == "NoSchedule"]
            if blocking:
                raise ValueError("combined core node retains control-plane NoSchedule taint: " + node["name"])
        if role == "upf" and actual["metadata"]["labels"].get("cityverse.io/gtp5g-ready") != "true":
            raise ValueError("missing gtp5g-ready label: " + node["name"])
        needed = [key for key in inventory["interfaces"] if (role == "core" and key in ("n2", "n4")) or (role == "upf" and key != "n2") or (role == "ran" and (key == "n2" or key.startswith("n3-")))]
        commands = ["test $(sysctl -n net.ipv4.ip_forward) = 1", "test -d /sys/module/sctp", "test -S /run/containerd/containerd.sock",
                    "sudo find /etc/cni/net.d -maxdepth 1 -type f -print -quit | grep -q ."]
        if role == "upf":
            commands.append("test -d /sys/module/gtp5g")
        for key in needed:
            iface = inventory["interfaces"][key]
            if not re.fullmatch(r"[a-zA-Z0-9_.:-]+", iface):
                raise ValueError("invalid interface name")
            commands.append("ip link show dev " + iface + " >/dev/null")
        commands.append("ip -j route show")
        if not re.fullmatch(r"[a-zA-Z0-9_.@:-]+", node["ssh"]) or node["ssh"].startswith("-"):
            raise ValueError("invalid SSH destination")
        preflight_ssh(node["ssh"], "sh -ec '" + "; ".join(commands) + "'", identity, known_hosts)
        for route in node.get("routeChecks", []):
            ipaddress.ip_address(route["destination"])
            if not re.fullmatch(r"[a-zA-Z0-9_.:-]+", route["interface"]):
                raise ValueError("invalid expected route interface")
            observed = json.loads(preflight_ssh(node["ssh"], "ip -j route get " + route["destination"], identity, known_hosts))
            route_evidence.append({"node": node["name"], **validate_route_lookup(observed, route)})
    print(json.dumps({"hostPrerequisites": "passed", "routeVerification": "selection_checked" if route_evidence else "pending", "routeEvidence": route_evidence, "crossPodConnectivity": "pending",
                      "preflight": "incomplete", "context": context, "nodes": list(by_name), "trafficAcceptance": "not_run"}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["render", "preflight", "resolve-images", "check-nf-registration", "plan-nf-reconciliation"])
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=Path("artifacts/onprem-kubeadm"))
    parser.add_argument("--upstream", type=Path)
    parser.add_argument("--kubeconfig", type=Path)
    parser.add_argument("--kubectl", default="kubectl")
    parser.add_argument("--ssh-identity", type=Path, help="SSH private key; copied to /dev/shm for each read-only check")
    parser.add_argument("--ssh-known-hosts", type=Path, help="Pinned known_hosts file for strict host key checking")
    args = parser.parse_args()
    inventory = json.loads(args.inventory.read_text())
    if args.action == "render":
        render(inventory, args.output, args.upstream)
    elif args.action == "preflight":
        preflight(inventory, args.kubeconfig, args.kubectl, args.ssh_identity, args.ssh_known_hosts)
    elif args.action == "check-nf-registration":
        check_nf_registration(inventory, args.kubeconfig, args.kubectl)
    elif args.action == "plan-nf-reconciliation":
        plan_live_nf_reconciliation(inventory, args.kubeconfig, args.kubectl)
    else:
        docs = yaml.safe_load_all((args.output / "runtime.yaml").read_text(encoding="utf-8"))
        images = sorted({c["image"] for d in docs if d and d["kind"] in ("Deployment", "StatefulSet")
                         for c in d["spec"]["template"]["spec"].get("containers", []) + d["spec"]["template"]["spec"].get("initContainers", [])})
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            results = dict(pool.map(image_result, images))
            print(json.dumps(results, indent=2))
            if any(isinstance(result, dict) for result in results.values()):
                raise SystemExit(1)
