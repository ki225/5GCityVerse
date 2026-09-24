"""Local-only Kubernetes adapter for the on-prem CityVerse server.

All kubectl calls are pinned to the dedicated kubeconfig and kind context.  The
adapter never reads the user's default kubeconfig and only deletes resources
that carry a CityVerse execution-id label.
"""
from __future__ import annotations

from copy import deepcopy
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import subprocess
import threading
import time
from typing import Any, Callable


Runner = Callable[..., subprocess.CompletedProcess[str]]
ALLOWED_CONTEXT = "kind-5gcityverse-onprem"
COMPONENTS = ("UPF", "AMF", "SMF", "NEF", "PCF", "NSSF", "NRF", "UDR", "UDM", "AUSF", "CHF", "UERANSIM", "IPERF3", "MONGODB", "WEBUI")
SLICE_BY_EVENT = {
    "baseline": ("eMBB", 1, "000001"),
    "concert": ("eMBB", 1, "000001"),
    "medical": ("URLLC", 2, "000002"),
    "typhoon": ("URLLC", 2, "000003"),
    "iot_surge": ("mMTC", 3, "000004"),
    "accident": ("V2X", 4, "000005"),
}
IPERF_PROFILES = {
    "concert": {"rateMbps": 80.0, "packetBytes": 1400, "parallel": 1, "durationSeconds": 120},
    "medical": {"rateMbps": 13.0, "packetBytes": 200, "parallel": 1, "durationSeconds": 120},
    "typhoon": {"rateMbps": 12.0, "packetBytes": 200, "parallel": 1, "durationSeconds": 120},
    "iot_surge": {"rateMbps": 0.417, "packetBytes": 64, "parallel": 12, "durationSeconds": 120},
    "accident": {"rateMbps": 36.0, "packetBytes": 1400, "parallel": 1, "durationSeconds": 30},
}
SOURCE_BY_EVENT = {
    "baseline": "residential",
    "concert": "mall",
    "medical": "hospital",
    "typhoon": "disaster",
    "iot_surge": "factory",
    "accident": "highway",
}


class LocalKubernetesError(RuntimeError):
    pass


class ScenarioRuntimeError(LocalKubernetesError):
    def __init__(self, message: str, evidence: dict[str, Any]):
        super().__init__(message)
        self.evidence = evidence


class ReceiverEvidenceWindow:
    """Track uninterrupted positive destination observations."""

    def __init__(self, max_gap_seconds: float = 5.0) -> None:
        self.max_gap_seconds = max_gap_seconds
        self.positive_since: float | None = None
        self.last_positive: float | None = None

    def observe(self, throughput_mbps: float | None, observed_at: float) -> float:
        if throughput_mbps is None or throughput_mbps <= 0:
            self.positive_since = None
            self.last_positive = None
            return 0.0
        if self.positive_since is None or (self.last_positive is not None and observed_at - self.last_positive > self.max_gap_seconds):
            self.positive_since = observed_at
        self.last_positive = observed_at
        return observed_at - self.positive_since


def local_traffic_profile(event_type: str, max_mbps: float, max_pps: float = 150.0) -> dict[str, Any]:
    requested = IPERF_PROFILES[event_type]
    if not math.isfinite(max_mbps) or max_mbps <= 0:
        raise LocalKubernetesError("CITYVERSE_LOCAL_MAX_TRAFFIC_MBPS must be greater than zero")
    if not math.isfinite(max_pps) or max_pps <= 0:
        raise LocalKubernetesError("CITYVERSE_LOCAL_MAX_TRAFFIC_PPS must be greater than zero")
    parallel = int(requested["parallel"])
    requested_aggregate = float(requested["rateMbps"]) * parallel
    applied_packet = min(int(requested["packetBytes"]), 800)
    pps_limited_mbps = max_pps * applied_packet * 8 / 1_000_000
    applied_aggregate = round(min(requested_aggregate, max_mbps, pps_limited_mbps), 9)
    applied_rate = round(applied_aggregate / parallel, 9)
    bitrate = f"{applied_rate:g}M" if applied_rate >= 1 else f"{applied_rate * 1000:g}K"
    duration = int(requested["durationSeconds"])
    args = ["-u", "-b", bitrate]
    if parallel > 1:
        args.extend(["-P", str(parallel)])
    args.extend(["-t", str(duration), "-l", str(applied_packet), "-i", "1", "--forceflush"])
    return {
        "requested": {
            **deepcopy(requested),
            "aggregateRateMbps": requested_aggregate,
            "estimatedAggregatePps": requested_aggregate * 1_000_000 / (int(requested["packetBytes"]) * 8),
        },
        "applied": {
            "rateMbps": applied_rate,
            "aggregateRateMbps": applied_aggregate,
            "estimatedAggregatePps": applied_aggregate * 1_000_000 / (applied_packet * 8),
            "packetBytes": applied_packet,
            "parallel": parallel,
            "durationSeconds": duration,
            "args": args,
        },
        "capMbps": max_mbps,
        "capPps": max_pps,
        "capped": applied_aggregate < requested_aggregate or applied_packet < int(requested["packetBytes"]),
    }


def iperf_watchdog_seconds(duration_seconds: int, configured: str | None = None) -> int:
    if configured is None or not configured.strip():
        return max(duration_seconds + 15, 45)
    try:
        value = int(configured)
    except ValueError as exc:
        raise LocalKubernetesError("CITYVERSE_LOCAL_IPERF_WATCHDOG_SECONDS must be an integer") from exc
    if value <= duration_seconds:
        raise LocalKubernetesError(
            "CITYVERSE_LOCAL_IPERF_WATCHDOG_SECONDS must exceed the iperf duration"
        )
    return value


def scenario_traffic_command(
    event_type: str,
    server_name: str,
    namespace: str,
    traffic_profile: dict[str, Any],
    watchdog_seconds: int,
) -> str:
    applied_args = " ".join(traffic_profile["applied"]["args"])
    return (
        "until test -e /sys/class/net/uesimtun0; do sleep 1; done; while true; do "
        f"echo SCENARIO={event_type} TRANSPORT=free5gc-tun INTERFACE=uesimtun0 "
        f"REQUESTED_AGGREGATE_MBPS={traffic_profile['requested']['aggregateRateMbps']} "
        f"APPLIED_AGGREGATE_MBPS={traffic_profile['applied']['aggregateRateMbps']} "
        f"APPLIED_PER_STREAM_MBPS={traffic_profile['applied']['rateMbps']} "
        f"LOCAL_CAP_MBPS={traffic_profile['capMbps']} LOCAL_CAP_PPS={traffic_profile['capPps']}; "
        f"timeout -k 5 {watchdog_seconds} iperf3 --connect-timeout 3000 --bind-dev uesimtun0 "
        f"-c {server_name}.{namespace}.svc.cluster.local {applied_args}; rc=$?; "
        f"if [ \"$rc\" -eq 124 ] || [ \"$rc\" -eq 137 ]; then "
        f"echo TRAFFIC_WATCHDOG_EXPIRED={watchdog_seconds} EXIT_CODE=$rc; tail -f /dev/null; fi; "
        "sleep 1; done"
    )


class LocalKubernetesRuntime:
    def __init__(
        self,
        project_root: Path,
        *,
        kubeconfig: Path | None = None,
        context: str | None = None,
        namespace: str | None = None,
        kubectl: Path | None = None,
        runner: Runner = subprocess.run,
        cache_seconds: float = 2.0,
        enabled: bool = True,
    ) -> None:
        self.project_root = project_root.resolve()
        self.kubeconfig = (kubeconfig or Path(os.environ.get("CITYVERSE_KUBECONFIG", self.project_root / ".cache" / "onprem" / "kubeconfig"))).resolve()
        self.context = context or os.environ.get("CITYVERSE_KUBE_CONTEXT", ALLOWED_CONTEXT)
        self.namespace = namespace or os.environ.get("CITYVERSE_KUBE_NAMESPACE", "free5gc")
        self.kubectl = (kubectl or Path(os.environ.get("CITYVERSE_KUBECTL", self.project_root / ".tools" / "kubectl-1.34.0" / "kubectl.exe"))).resolve()
        self.runner = runner
        self.enabled = enabled
        self.cache_seconds = cache_seconds
        self._cache: dict[str, Any] | None = None
        self._cache_at = 0.0
        self._lock = threading.Lock()
        if self.context != ALLOWED_CONTEXT:
            raise LocalKubernetesError(
                f"Refusing Kubernetes context {self.context!r}; on-prem backend requires {ALLOWED_CONTEXT!r}"
            )

    def configuration(self) -> dict[str, Any]:
        missing = []
        if not self.enabled:
            missing.append("CITYVERSE_LOCAL_KUBERNETES_ENABLED is not true")
        if not self.kubeconfig.is_file():
            missing.append(f"kubeconfig not found: {self.kubeconfig}")
        if not self.kubectl.is_file():
            missing.append(f"kubectl not found: {self.kubectl}")
        return {
            "configured": not missing,
            "kubeconfig": str(self.kubeconfig),
            "context": self.context,
            "namespace": self.namespace,
            "detail": "; ".join(missing) if missing else "Pinned local kubeconfig and kind context are configured",
        }

    def _base(self) -> list[str]:
        return [str(self.kubectl), "--kubeconfig", str(self.kubeconfig), "--context", self.context, "--namespace", self.namespace]

    def _run(self, args: list[str], *, stdin: str | None = None, timeout: float = 8.0, check: bool = True) -> str:
        configured = self.configuration()
        if not configured["configured"]:
            raise LocalKubernetesError(configured["detail"])
        try:
            result = self.runner(
                self._base() + args,
                input=stdin,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                cwd=str(self.project_root),
                shell=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise LocalKubernetesError(f"kubectl timed out after {timeout:g}s") from exc
        except OSError as exc:
            raise LocalKubernetesError(f"kubectl could not start: {exc}") from exc
        if check and result.returncode != 0:
            detail = (result.stderr or result.stdout or "kubectl failed").strip()
            raise LocalKubernetesError(detail[-1200:])
        return result.stdout

    def _json(self, args: list[str], *, timeout: float = 8.0) -> dict[str, Any]:
        raw = self._run(args, timeout=timeout)
        try:
            value = json.loads(raw or "{}")
        except json.JSONDecodeError as exc:
            raise LocalKubernetesError("kubectl returned invalid JSON") from exc
        if not isinstance(value, dict):
            raise LocalKubernetesError("kubectl returned an unexpected JSON value")
        return value

    @staticmethod
    def _component(pod: dict[str, Any]) -> str:
        metadata = pod.get("metadata") or {}
        labels = metadata.get("labels") or {}
        text = " ".join([str(metadata.get("name") or ""), *(str(value) for value in labels.values())]).lower()
        if "ueransim" in text or "cityverse-ue" in text:
            return "UERANSIM"
        if "iperf3" in text:
            return "IPERF3"
        if "mongo" in text:
            return "MONGODB"
        for component in COMPONENTS:
            if component.lower() in text:
                return component
        return "UNKNOWN"

    @staticmethod
    def _pod_ready(pod: dict[str, Any]) -> bool:
        status = pod.get("status") or {}
        containers = status.get("containerStatuses") or []
        return status.get("phase") == "Running" and bool(containers) and all(bool(item.get("ready")) for item in containers)

    @staticmethod
    def _throughput(log: str) -> float | None:
        sum_values = re.findall(
            r"(?m)^\[SUM\].*?([0-9]+(?:\.[0-9]+)?)\s+([KMG]?)bits/sec",
            log,
        )
        values = sum_values or re.findall(r"([0-9]+(?:\.[0-9]+)?)\s+([KMG]?)bits/sec", log)
        if not values:
            return None
        value, unit = values[-1]
        scale = {"": 0.000001, "K": 0.001, "M": 1.0, "G": 1000.0}[unit]
        return float(value) * scale

    def snapshot(self, *, force: bool = False) -> dict[str, Any]:
        with self._lock:
            if not force and self._cache is not None and time.monotonic() - self._cache_at < self.cache_seconds:
                return deepcopy(self._cache)
            value = self._snapshot_uncached()
            self._cache = value
            self._cache_at = time.monotonic()
            return deepcopy(value)

    def _snapshot_uncached(self) -> dict[str, Any]:
        now_ms = int(time.time() * 1000)
        configured = self.configuration()
        if not configured["configured"]:
            return self._unavailable_snapshot(configured["detail"], now_ms)
        try:
            pods = self._json(["get", "pods", "-o", "json"], timeout=8).get("items") or []
        except LocalKubernetesError as exc:
            return self._unavailable_snapshot(str(exc), now_ms)

        grouped: dict[str, list[dict[str, Any]]] = {}
        ready_count = 0
        scenario_samples: list[dict[str, Any]] = []
        event_servers: dict[str, list[dict[str, Any]]] = {}
        baseline_servers: list[dict[str, Any]] = []
        for pod in pods:
            if self._component(pod) != "IPERF3" or not self._pod_ready(pod):
                continue
            labels = (pod.get("metadata") or {}).get("labels") or {}
            execution_id = str(labels.get("5gcityverse.io/execution-id") or "")
            if execution_id:
                event_servers.setdefault(execution_id, []).append(pod)
            elif str((pod.get("metadata") or {}).get("name") or "").startswith("iperf3-server-"):
                baseline_servers.append(pod)

        for pod in pods:
            metadata = pod.get("metadata") or {}
            labels = metadata.get("labels") or {}
            annotations = metadata.get("annotations") or {}
            name = str(metadata.get("name") or "")
            component = self._component(pod)
            ready = self._pod_ready(pod)
            ready_count += int(ready)
            phase = str((pod.get("status") or {}).get("phase") or "Unknown")
            grouped.setdefault(component, []).append({"name": name, "phase": phase, "reason": None if ready else self._pod_reason(pod)})
            event_type = labels.get("5gcityverse.io/scenario")
            is_resident = labels.get("5gcityverse.io/traffic-source") == "resident-ue-tun" or name.startswith("ueransim-city-ue-")
            if (event_type in SLICE_BY_EVENT or is_resident) and component == "UERANSIM" and ready:
                event_type = str(event_type or "baseline")
                execution_id = str(labels.get("5gcityverse.io/execution-id") or "")
                ue_container = "ue"
                traffic_container = "resident-baseline-iperf3" if is_resident else "scenario-iperf3"
                ue_log = self._run(["logs", name, "-c", ue_container, "--tail=180"], timeout=6, check=False)
                container_specs = ((pod.get("spec") or {}).get("containers") or [])
                source_bound = any(
                    item.get("name") == traffic_container
                    and "--bind-dev uesimtun0" in " ".join([*(str(value) for value in item.get("command") or []), *(str(value) for value in item.get("args") or [])])
                    for item in container_specs
                )
                receiver_rates: list[float] = []
                destination_pods = baseline_servers if is_resident else event_servers.get(execution_id, [])
                if source_bound:
                    for destination in destination_pods:
                        destination_name = str((destination.get("metadata") or {}).get("name") or "")
                        destination_container = "iperf3" if is_resident else "iperf3-server"
                        receiver_log = self._run(["logs", destination_name, "-c", destination_container, "--since=15s"], timeout=6, check=False)
                        receiver_rate = self._throughput(receiver_log)
                        if receiver_rate is not None:
                            receiver_rates.append(receiver_rate)
                throughput = max(receiver_rates) if receiver_rates else None
                scenario_samples.append({
                    "scenario": event_type,
                    "executionId": execution_id,
                    "pod": name,
                    "bearerReady": "PDU Session establishment is successful" in ue_log,
                    "supi": labels.get("5gcityverse.io/supi") or ("imsi-208930000000001" if is_resident else None) or (re.search(r"imsi-\d{15}", ue_log) or [None])[0],
                    "throughputMbps": throughput,
                    "measurementSource": "dn-iperf3-receiver" if throughput is not None else "unavailable",
                    "requestedTrafficMbps": self._number_or_none(annotations.get("5gcityverse.io/requested-traffic-mbps")),
                    "appliedTrafficMbps": self._number_or_none(annotations.get("5gcityverse.io/applied-traffic-mbps")),
                    "localTrafficCapMbps": self._number_or_none(annotations.get("5gcityverse.io/local-traffic-cap-mbps")),
                    "localTrafficCapPps": self._number_or_none(annotations.get("5gcityverse.io/local-traffic-cap-pps")),
                    "appliedPacketBytes": self._number_or_none(annotations.get("5gcityverse.io/applied-packet-bytes")),
                    "observedAt": now_ms,
                })

        required = {"AMF", "SMF", "UPF", "NRF", "AUSF", "UDM", "UDR", "NEF", "PCF", "NSSF", "CHF"}
        ready_components = {self._component(pod) for pod in pods if self._pod_ready(pod)}
        core_ready = required.issubset(ready_components)
        pod_components = [
            {"component": component, "pods": values, "desired": len(values)}
            for component, values in sorted(grouped.items())
        ]
        pdu_sessions = sum(1 for item in scenario_samples if item["bearerReady"])
        measured = [float(item["throughputMbps"]) for item in scenario_samples if item["throughputMbps"] is not None]
        throughput = sum(measured) if measured else None
        upf_count = sum(1 for pod in pods if self._component(pod) == "UPF" and self._pod_ready(pod))
        amf_count = sum(1 for pod in pods if self._component(pod) == "AMF" and self._pod_ready(pod))
        metrics = {
            "upfCpuPercent": None,
            "upfPodCount": upf_count,
            "amfPodCount": amf_count,
            "gtpPacketsPerSec": None,
            "pduSessionCount": pdu_sessions,
            "latencyMs": None,
            "throughputMbps": throughput,
            "timestamp": now_ms,
            "dataSource": "kubernetes+iperf3" if measured else "kubernetes",
            "evidenceLevel": "live-bearer" if measured else "live-kubernetes",
            "unavailableMetrics": ["upfCpuPercent", "gtpPacketsPerSec", "latencyMs"],
            "podComponents": pod_components,
            "scenarioTraffic": scenario_samples,
        }
        slices = self._slices(scenario_samples)
        edges = self._edges(scenario_samples)
        registered_ues = [
            {"Supi": item.get("supi"), "CmState": "CONNECTED", "AccessType": "3GPP_ACCESS", "PduSessions": 1, "scenario": item["scenario"]}
            for item in scenario_samples if item["bearerReady"]
        ]
        profiles = sorted(component for component in ready_components if component not in {"UNKNOWN", "UERANSIM", "IPERF3", "MONGODB", "WEBUI"})
        free5gc = {
            "connected": core_ready,
            "status": "ready" if core_ready else "degraded",
            "source": f"kubectl:{self.context}/{self.namespace}",
            "subscriberInventoryStatus": "unavailable",
            "subscribers": [],
            "eventSubscribers": [],
            "unavailableInventory": ["subscribers", "eventSubscribers"],
            "registeredUes": registered_ues,
            "registeredUeCount": len(registered_ues),
            "profiles": profiles,
            "profileCount": len(profiles),
            "metrics": metrics,
            "slices": slices,
            "networkSnapshot": {"id": f"local-{now_ms}", "timestamp": now_ms, "source": metrics["dataSource"], "metrics": metrics, "slices": slices, "edges": edges, "evidenceLevel": metrics["evidenceLevel"]},
            "podComponents": pod_components,
            "checkedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "podSummary": {"total": len(pods), "ready": ready_count},
        }
        runtime = {
            "configured": True,
            "status": "ready" if core_ready else "degraded",
            "detail": f"{ready_count}/{len(pods)} pods ready in {self.namespace}",
            "context": self.context,
            "namespace": self.namespace,
        }
        return {"runtime": runtime, "free5gc": free5gc, "metrics": metrics, "slices": slices}

    @staticmethod
    def _number_or_none(value: Any) -> float | None:
        try:
            return float(value) if value is not None else None
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _pod_reason(pod: dict[str, Any]) -> str | None:
        status = pod.get("status") or {}
        for item in status.get("containerStatuses") or []:
            waiting = ((item.get("state") or {}).get("waiting") or {})
            if waiting.get("reason"):
                return str(waiting["reason"])
        return str(status.get("reason") or "NotReady")

    @staticmethod
    def _slices(samples: list[dict[str, Any]]) -> list[dict[str, Any]]:
        result = []
        for slice_type, sst, sd in (("eMBB", 1, "000001"), ("URLLC", 2, "000002"), ("mMTC", 3, "000004"), ("V2X", 4, "000005")):
            count = sum(1 for item in samples if SLICE_BY_EVENT[item["scenario"]][1] == sst and item["bearerReady"])
            result.append({"sst": sst, "type": slice_type, "sd": sd, "load": 0, "sessions": count, "trend": "stable", "dataSource": "kubernetes", "loadSource": "unavailable", "selectionStage": "observed-runtime"})
        return result

    @staticmethod
    def _edges(samples: list[dict[str, Any]]) -> list[dict[str, Any]]:
        edges: list[dict[str, Any]] = []
        for sample in samples:
            throughput = sample.get("throughputMbps")
            if not sample.get("bearerReady") or throughput is None or throughput <= 0:
                continue
            slice_type = SLICE_BY_EVENT[sample["scenario"]][0]
            base = {"sliceType": slice_type, "plane": "user", "scenario": sample["scenario"], "active": True, "throughputMbps": throughput, "uplinkMbps": throughput, "downlinkMbps": None, "latencyMs": None, "evidenceCount": 1, "lastObservedEpochMillis": sample["observedAt"]}
            prefix = f"local-{sample['executionId'][:8] or 'baseline'}"
            edges.extend([
                {"id": f"{prefix}-ran", "sourceNodeId": SOURCE_BY_EVENT[sample["scenario"]], "targetNodeId": "gnb1", **base},
                {"id": f"{prefix}-n3", "sourceNodeId": "gnb1", "targetNodeId": "upf", **base},
                {"id": f"{prefix}-n6", "sourceNodeId": "upf", "targetNodeId": "dn", **base},
            ])
        return edges

    def _unavailable_snapshot(self, detail: str, now_ms: int) -> dict[str, Any]:
        metrics = {"upfCpuPercent": None, "upfPodCount": 0, "amfPodCount": 0, "gtpPacketsPerSec": None, "pduSessionCount": 0, "latencyMs": None, "throughputMbps": None, "timestamp": now_ms, "dataSource": "unavailable", "evidenceLevel": "unavailable", "error": detail}
        slices = self._slices([])
        free5gc = {"connected": False, "status": "not_configured", "source": "on-prem backend", "error": detail, "subscribers": [], "eventSubscribers": [], "registeredUes": [], "profiles": [], "metrics": metrics, "slices": slices, "networkSnapshot": {"id": f"unavailable-{now_ms}", "timestamp": now_ms, "source": "unavailable", "metrics": metrics, "slices": slices, "edges": [], "evidenceLevel": "unavailable"}, "podComponents": [], "checkedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        return {"runtime": {"configured": False, "status": "not_configured", "detail": detail, "context": self.context, "namespace": self.namespace}, "free5gc": free5gc, "metrics": metrics, "slices": slices}

    def start_scenario(self, event_type: str, cfg: Any, execution_id: str) -> dict[str, Any]:
        if event_type not in SLICE_BY_EVENT:
            raise LocalKubernetesError(f"Unsupported scenario: {event_type}")
        before = self.snapshot(force=True)
        if not before["free5gc"]["connected"]:
            raise LocalKubernetesError(f"free5GC core is not ready: {before['runtime']['detail']}")
        suffix = re.sub(r"[^a-z0-9-]", "-", execution_id.lower())[:8].strip("-")
        safe_event = event_type.replace("_", "-")
        owner = f"cv-{safe_event}-{suffix}"[:63].rstrip("-")
        labels = {"app.kubernetes.io/managed-by": "cityverse-onprem", "app.kubernetes.io/part-of": "5gcityverse", "app.kubernetes.io/component": "ueransim", "5gcityverse.io/scenario": event_type, "5gcityverse.io/execution-id": execution_id, "5gcityverse.io/supi": str(cfg.ue_ids[0])}
        try:
            max_traffic_mbps = float(os.environ.get("CITYVERSE_LOCAL_MAX_TRAFFIC_MBPS", "1"))
            max_traffic_pps = float(os.environ.get("CITYVERSE_LOCAL_MAX_TRAFFIC_PPS", "150"))
        except ValueError as exc:
            raise LocalKubernetesError("local traffic caps must be numbers") from exc
        traffic_profile = local_traffic_profile(event_type, max_traffic_mbps, max_traffic_pps)
        source_config = self._json(["get", "configmap", "ue-configmap", "-o", "json"])
        source_deployment = self._json(["get", "deployment", "ueransim-city-ue", "-o", "json"])
        gnb_address = self._gnb_address()
        config_name = f"{owner}-ue"
        configmap = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": config_name, "namespace": self.namespace, "labels": labels}, "data": {"wrapper.sh": (source_config.get("data") or {}).get("wrapper.sh", "#!/bin/sh\n./nr-ue -c ./config/ue-config.yaml\n"), "ue-config.yaml": self._ue_config(cfg, gnb_address)}}

        server_name = f"{owner}-iperf"
        server_labels = {**labels, "app": server_name, "app.kubernetes.io/component": "iperf3-server"}
        iperf_image = os.environ.get("CITYVERSE_IPERF3_IMAGE", "networkstatic/iperf3@sha256:c1e4a239a83d1d60975bce1c9b7661af5517e362bf335f66a2c5b6adaeb4f19f")
        server_deployment = {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": server_name, "namespace": self.namespace, "labels": server_labels}, "spec": {"replicas": 1, "selector": {"matchLabels": {"app": server_name}}, "template": {"metadata": {"labels": server_labels}, "spec": {"containers": [{"name": "iperf3-server", "image": iperf_image, "imagePullPolicy": "IfNotPresent", "command": ["iperf3", "-s", "-p", "5201", "-i", "1", "--forceflush"], "ports": [{"name": "tcp", "containerPort": 5201, "protocol": "TCP"}, {"name": "udp", "containerPort": 5201, "protocol": "UDP"}]}]}}}}
        service = {"apiVersion": "v1", "kind": "Service", "metadata": {"name": server_name, "namespace": self.namespace, "labels": server_labels}, "spec": {"selector": {"app": server_name}, "ports": [{"name": "tcp", "port": 5201, "targetPort": 5201, "protocol": "TCP"}, {"name": "udp", "port": 5201, "targetPort": 5201, "protocol": "UDP"}]}}

        pod_spec = deepcopy((((source_deployment.get("spec") or {}).get("template") or {}).get("spec") or {}))
        pod_spec.pop("serviceAccount", None)
        ue_containers = [deepcopy(item) for item in pod_spec.get("containers") or [] if item.get("name") == "ue"]
        if not ue_containers:
            raise LocalKubernetesError("resident UERANSIM deployment has no ue container")
        ue_containers[0]["image"] = os.environ.get("CITYVERSE_UERANSIM_IMAGE", "localhost:5002/5gcityverse/ueransim@sha256:bc06482c511ea041da1798c52ceba05f3722484cce652f7a2302d9e560dc0556")
        traffic_watchdog_seconds = iperf_watchdog_seconds(
            int(traffic_profile["applied"]["durationSeconds"]),
            os.environ.get("CITYVERSE_LOCAL_IPERF_WATCHDOG_SECONDS"),
        )
        traffic_profile["applied"]["watchdogSeconds"] = traffic_watchdog_seconds
        traffic_command = scenario_traffic_command(
            event_type, server_name, self.namespace, traffic_profile, traffic_watchdog_seconds
        )
        ue_containers.append({"name": "scenario-iperf3", "image": iperf_image, "imagePullPolicy": "IfNotPresent", "command": ["sh", "-c", traffic_command], "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"], "add": ["NET_ADMIN"]}}, "volumeMounts": [{"name": "ue-tmp", "mountPath": "/tmp"}]})
        pod_spec["containers"] = ue_containers
        for volume in pod_spec.get("volumes") or []:
            if volume.get("name") == "ue-volume":
                volume["configMap"] = {"name": config_name, "defaultMode": 420, "items": [{"key": "ue-config.yaml", "path": "ue-config.yaml"}, {"key": "wrapper.sh", "path": "wrapper.sh", "mode": 493}]}
        deployment = {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": owner, "namespace": self.namespace, "labels": labels}, "spec": {"replicas": 1, "selector": {"matchLabels": {"5gcityverse.io/execution-id": execution_id, "app.kubernetes.io/component": "ueransim"}}, "template": {"metadata": {"labels": labels, "annotations": {"5gcityverse.io/sst": str(cfg.slice_sst), "5gcityverse.io/sd": str(cfg.slice_sd), "5gcityverse.io/dnn": str(cfg.dnn), "5gcityverse.io/requested-traffic-mbps": str(traffic_profile["requested"]["aggregateRateMbps"]), "5gcityverse.io/applied-traffic-mbps": str(traffic_profile["applied"]["aggregateRateMbps"]), "5gcityverse.io/local-traffic-cap-mbps": str(traffic_profile["capMbps"]), "5gcityverse.io/local-traffic-cap-pps": str(traffic_profile["capPps"]), "5gcityverse.io/applied-packet-bytes": str(traffic_profile["applied"]["packetBytes"])}}, "spec": pod_spec}}}
        manifest = {"apiVersion": "v1", "kind": "List", "items": [configmap, server_deployment, service, deployment]}
        self._run(["apply", "-f", "-"], stdin=json.dumps(manifest), timeout=30)
        self._run(["rollout", "status", f"deployment/{server_name}", "--timeout=60s"], timeout=65)
        self._run(["rollout", "status", f"deployment/{owner}", "--timeout=90s"], timeout=95)

        deadline = time.monotonic() + 60
        receiver_window = ReceiverEvidenceWindow(max_gap_seconds=5)
        required_sustained_seconds = 35.0
        while time.monotonic() < deadline:
            sample = self.observe_execution(execution_id, event_type)
            throughput = float(sample.get("throughputMbps") or 0) if sample and sample.get("bearerReady") else None
            sustained_seconds = receiver_window.observe(throughput, time.monotonic())
            if sample and sustained_seconds >= required_sustained_seconds:
                    last_snapshot = self.snapshot(force=True)
                    return {"status": "success", "executionId": execution_id, "deployment": owner, "service": server_name, "bearerReady": True, "throughputMbps": float(sample["throughputMbps"]), "sustainedSeconds": round(sustained_seconds, 1), "requestedTrafficProfile": traffic_profile["requested"], "appliedTrafficProfile": traffic_profile["applied"], "localTrafficCapMbps": traffic_profile["capMbps"], "localTrafficCapPps": traffic_profile["capPps"], "snapshot": last_snapshot, "actions": [f"applied execution-owned ConfigMap, Service, and Deployments for {event_type}", f"applied local workload cap: requested aggregate {traffic_profile['requested']['aggregateRateMbps']:g} Mbps/{traffic_profile['requested']['packetBytes']} bytes, generated aggregate {traffic_profile['applied']['aggregateRateMbps']:g} Mbps/{traffic_profile['applied']['packetBytes']} bytes ({traffic_profile['applied']['estimatedAggregatePps']:g} packets/s)", f"verified PDU session in {sample['pod']}", f"measured destination receiver traffic continuously for {sustained_seconds:.1f}s on the TUN-bound flow"]}
            time.sleep(2)
        raise ScenarioRuntimeError(
            f"scenario {event_type} did not sustain verified destination receiver traffic for {required_sustained_seconds:.0f}s within the 60s observation window",
            {"status": "error", "observedBeforePlanning": False, "requestedTrafficProfile": traffic_profile["requested"], "appliedTrafficProfile": traffic_profile["applied"], "localTrafficCapMbps": traffic_profile["capMbps"], "localTrafficCapPps": traffic_profile["capPps"]},
        )

    def observe_execution(self, execution_id: str, event_type: str) -> dict[str, Any] | None:
        selector = f"5gcityverse.io/execution-id={execution_id}"
        pods = self._json(["get", "pods", "-l", selector, "-o", "json"], timeout=8).get("items") or []
        ue_pod = next((pod for pod in pods if self._component(pod) == "UERANSIM" and self._pod_ready(pod)), None)
        receiver_pod = next((pod for pod in pods if self._component(pod) == "IPERF3" and self._pod_ready(pod)), None)
        if not ue_pod or not receiver_pod:
            return None
        ue_name = str((ue_pod.get("metadata") or {}).get("name") or "")
        receiver_name = str((receiver_pod.get("metadata") or {}).get("name") or "")
        container_specs = ((ue_pod.get("spec") or {}).get("containers") or [])
        source_bound = any(
            item.get("name") == "scenario-iperf3"
            and "--bind-dev uesimtun0" in " ".join([*(str(value) for value in item.get("command") or []), *(str(value) for value in item.get("args") or [])])
            for item in container_specs
        )
        if not source_bound:
            return None
        ue_log = self._run(["logs", ue_name, "-c", "ue", "--tail=180"], timeout=6, check=False)
        receiver_log = self._run(["logs", receiver_name, "-c", "iperf3-server", "--since=15s"], timeout=6, check=False)
        annotations = (ue_pod.get("metadata") or {}).get("annotations") or {}
        return {
            "scenario": event_type,
            "executionId": execution_id,
            "pod": ue_name,
            "bearerReady": "PDU Session establishment is successful" in ue_log,
            "throughputMbps": self._throughput(receiver_log),
            "measurementSource": "dn-iperf3-receiver",
            "requestedTrafficMbps": self._number_or_none(annotations.get("5gcityverse.io/requested-traffic-mbps")),
            "appliedTrafficMbps": self._number_or_none(annotations.get("5gcityverse.io/applied-traffic-mbps")),
            "localTrafficCapMbps": self._number_or_none(annotations.get("5gcityverse.io/local-traffic-cap-mbps")),
            "localTrafficCapPps": self._number_or_none(annotations.get("5gcityverse.io/local-traffic-cap-pps")),
            "observedAt": int(time.time() * 1000),
        }

    def _gnb_address(self) -> str:
        endpoints = self._json(["get", "endpoints", "gnb-service", "-o", "json"])
        for subset in endpoints.get("subsets") or []:
            for address in subset.get("addresses") or []:
                value = str(address.get("ip") or "")
                try:
                    parsed = ipaddress.ip_address(value)
                except ValueError:
                    continue
                if parsed.version == 4:
                    return value
        raise LocalKubernetesError("gnb-service has no ready IPv4 Pod endpoint")

    @staticmethod
    def _ue_config(cfg: Any, gnb_address: str) -> str:
        supi = cfg.ue_ids[0]
        suffix = str(cfg.imsi_suffix)[-1:]
        return f"""supi: '{supi}'
mcc: '208'
mnc: '93'
protectionScheme: 0
homeNetworkPublicKey: '5a8d38864820197c3394b92613b20b91633cbd897119273bf8e4a6f4eec0a650'
homeNetworkPublicKeyId: 1
routingIndicator: '0000'
key: '8baf473f2f8fd09487cccbd7097c6862'
op: '8e27b6af0e692e750f32667a3b14605d'
opType: 'OPC'
amf: '8000'
imei: '35693803564380{suffix}'
imeiSv: '437081612581615{suffix}'
gnbSearchList:
  - {gnb_address}
uacAic:
  mps: false
  mcs: false
uacAcc:
  normalClass: 0
  class11: false
  class12: false
  class13: false
  class14: false
  class15: false
sessions:
  - type: 'IPv4'
    apn: '{cfg.dnn}'
    slice:
      sst: {cfg.slice_sst}
      sd: '{cfg.slice_sd}'
configured-nssai:
  - sst: {cfg.slice_sst}
    sd: '{cfg.slice_sd}'
default-nssai:
  - sst: {cfg.slice_sst}
    sd: '{cfg.slice_sd}'
integrity:
  IA1: true
  IA2: true
  IA3: true
ciphering:
  EA1: true
  EA2: true
  EA3: true
integrityMaxRate:
  uplink: 'full'
  downlink: 'full'
"""

    def cleanup_execution(self, execution_id: str) -> dict[str, Any]:
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,63}", execution_id):
            raise LocalKubernetesError("invalid execution id for cleanup")
        selector = f"5gcityverse.io/execution-id={execution_id}"
        output = self._run(["delete", "deployment,service,configmap", "-l", selector, "--ignore-not-found=true", "--wait=true", "--timeout=30s"], timeout=35)
        remaining = self._json(["get", "deployment,service,configmap", "-l", selector, "-o", "json"], timeout=8).get("items") or []
        if remaining:
            raise LocalKubernetesError(f"cleanup left {len(remaining)} execution-owned resources")
        self._cache_at = 0
        return {"status": "success", "executionId": execution_id, "detail": output.strip() or "No execution-owned resources remained"}
