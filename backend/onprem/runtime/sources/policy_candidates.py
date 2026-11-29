"""Collect native Kubernetes identities and resource pins for infrastructure policy review."""

from datetime import datetime, timezone
import re
from backend.onprem.domain.intents.infrastructure import digest
from backend.onprem.domain.city.profiles import NATIVE_IMAGE_DIGEST


_MEMORY = re.compile(r"^([0-9]+)(Ki|Mi|Gi)?$")


def _memory_mib(value):
    match = _MEMORY.fullmatch(str(value))
    if match is None:
        raise ValueError("Native node memory capacity is unavailable")
    amount, unit = int(match[1]), match[2]
    return {None: amount // (1024 * 1024), "Ki": amount // 1024,
            "Mi": amount, "Gi": amount * 1024}[unit]


def _cpu_millicores(value):
    raw = str(value)
    if raw.endswith("m") and raw[:-1].isdigit():
        return int(raw[:-1])
    if raw.isdigit():
        return int(raw) * 1000
    raise ValueError("Native node CPU capacity is unavailable")


def _image_digest(pod):
    statuses = pod.get("status", {}).get("containerStatuses", [])
    if not statuses:
        raise ValueError("Native container status is missing")
    images = []
    for status in statuses:
        matched = NATIVE_IMAGE_DIGEST.search(status.get("imageID", ""))
        if matched is None:
            raise ValueError("Native image digest is missing")
        images.append((status.get("name"), matched[1]))
    return digest(sorted(images))


def _ready(pod):
    statuses = pod.get("status", {}).get("containerStatuses", [])
    return (pod.get("status", {}).get("phase") == "Running" and bool(statuses)
            and all(row.get("ready") is True and row.get("containerID") for row in statuses)
            and not pod.get("metadata", {}).get("deletionTimestamp"))


def _native_epoch(pod):
    statuses = pod.get("status", {}).get("containerStatuses", [])
    return digest(sorted((row.get("name"), row.get("containerID"), row.get("restartCount"))
                         for row in statuses)) if statuses else None


def collect_policy_candidates(driver, namespace_name, *, expected_scope=None):
    """Expose real pins for operator review; this does not issue a policy."""
    namespace = driver._read_kubectl("get", "namespace", namespace_name, "-o", "json")
    cluster = driver._read_kubectl("get", "namespace", "kube-system", "-o", "json")
    nodes = driver._read_kubectl("get", "nodes", "-o", "json")
    pods = driver.read_pods()
    namespace_after = driver._read_kubectl("get", "namespace", namespace_name, "-o", "json")
    namespace_uid = namespace.get("metadata", {}).get("uid")
    cluster_uid = cluster.get("metadata", {}).get("uid")
    if (not namespace_uid or not cluster_uid
            or namespace_uid != namespace_after.get("metadata", {}).get("uid")
            or (expected_scope is not None and (namespace_uid, cluster_uid) != expected_scope)):
        raise ValueError("Native namespace or cluster identity changed")
    observed_at = datetime.now(timezone.utc)
    rows = []
    for pod in pods.get("items", []):
        meta = pod.get("metadata", {})
        if meta.get("namespace") != namespace_name or not meta.get("uid") or not meta.get("name"):
            raise ValueError("Incomplete native Pod identity")
        epoch = _native_epoch(pod)
        rows.append({"namespace": meta["namespace"], "name": meta["name"], "native_uid": meta["uid"],
                     "native_epoch": epoch, "image_digest": _image_digest(pod),
                     "configuration_digest": digest(pod.get("spec", {})),
                     "ready": _ready(pod), "node_name": pod.get("spec", {}).get("nodeName"),
                     "labels": meta.get("labels", {}),
                     "owner_references": meta.get("ownerReferences", []),
                     "resource_version": meta.get("resourceVersion")})
    node_rows = []
    for node in nodes.get("items", []):
        meta, status = node.get("metadata", {}), node.get("status", {})
        if not meta.get("uid") or not meta.get("name"):
            raise ValueError("Incomplete native node identity")
        alloc = status.get("allocatable", {})
        node_rows.append({"name": meta["name"], "uid": meta["uid"],
                          "boot_id": status.get("nodeInfo", {}).get("bootID"),
                          "ready": any(row.get("type") == "Ready" and row.get("status") == "True"
                                       for row in status.get("conditions", [])),
                          "cpu_millicores": _cpu_millicores(alloc.get("cpu")),
                          "memory_mib": _memory_mib(alloc.get("memory")),
                          "resource_version": meta.get("resourceVersion")})
    return {"namespace_uid": namespace_uid, "cluster_uid": cluster_uid,
            "observed_at": observed_at, "pods": tuple(rows), "nodes": tuple(node_rows),
            "evidence_ref": digest({"namespace": namespace_uid, "cluster": cluster_uid,
                                    "pods": rows, "nodes": node_rows})}
