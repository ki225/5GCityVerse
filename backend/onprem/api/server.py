"""Local HTTP/WebSocket adapter for the 5G CityVerse frontend.

This process deliberately does not initialize boto3, EKS, or free5GC clients.
It reuses the scenario catalog and OpenAI adapter while reporting unavailable
infrastructure as unavailable.  The AWS Lambda entrypoint remains unchanged.
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
from datetime import datetime, timezone
import json
import os
import re
import hashlib
from pathlib import Path
import sys
import time
from typing import Any
from uuid import uuid4

from dotenv import load_dotenv
from starlette.applications import Starlette
from starlette.middleware.cors import CORSMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocket, WebSocketDisconnect


PROJECT_ROOT = Path(__file__).resolve().parents[3]
AWS_APP_DIR = Path(__file__).resolve().parents[2] / "cloud" / "app"
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
if str(AWS_APP_DIR) not in sys.path:
    sys.path.insert(0, str(AWS_APP_DIR))

# Loading is intentionally confined to this backend process. Values are never
# returned to clients or logged.
load_dotenv(PROJECT_ROOT / ".env", override=False)

from backend.onprem.integrations.openai.openai_client import ALLOWED_MODEL, OpenAIClient, OpenAIError  # noqa: E402
from backend.onprem.runtime.local_kubernetes import LocalKubernetesError, LocalKubernetesRuntime, ScenarioRuntimeError  # noqa: E402
from backend.onprem.runtime.ue import GenerationStore, UEController, validate_counts, shards, EvidenceUnavailable  # noqa: E402
from backend.onprem.runtime.kubeadm import configured_driver, TRAFFIC_IMAGE, validate_terminal_recovery_receipt  # noqa: E402
from backend.onprem.scenarios.rounds import MAX_ROUND_UES, RoundConflict, RoundUnavailable, RoundLedger, validate_scenario_request, ScenarioRequestError, RequestIdConflict, maintenance_pending, maintenance_digest  # noqa: E402
from backend.onprem.scenarios.traffic_counts import with_traffic_counts  # noqa: E402
from backend.onprem.policy.policy_safety import policy_inventory_clear, policy_quarantine_clear  # noqa: E402
from backend.onprem.scenarios.round_runtime import NativeRoundCoordinator, NativeRoundResources, RoundRuntimeBlocked, native_receiver_pods  # noqa: E402
from backend.onprem.policy.policy_traffic import IperfCapabilityTraffic  # noqa: E402
from backend.onprem.evidence.collector import NativeCollector  # noqa: E402
from backend.onprem.runtime.bootstrap import CityBootstrap  # noqa: E402
from config import EVENT_CONFIG  # noqa: E402


EVENT_DURATION_SECONDS = 180
TERMINAL_STATUSES = {
    "AGENT_COMPLETE", "AGENT_DEGRADED", "AGENT_BLOCKED", "AGENT_FAILED",
    "AGENT_CANCELLED", "SIMULATION_COMPLETE", "SIMULATION_DEGRADED",
    "SIMULATION_BLOCKED",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def epoch_millis() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def unavailable_metrics() -> dict[str, Any]:
    return {
        "upfCpuPercent": 0,
        "upfPodCount": 0,
        "amfPodCount": 0,
        "gtpPacketsPerSec": 0,
        "pduSessionCount": 0,
        "latencyMs": 0,
        "throughputMbps": 0,
        "timestamp": epoch_millis(),
        "dataSource": "unavailable",
        "evidenceLevel": "unavailable",
        "error": "Local Kubernetes/free5GC runtime is not configured",
    }


def configured_slices() -> list[dict[str, Any]]:
    return [
        {"sst": 1, "type": "eMBB", "sd": "000001", "load": 0, "sessions": 0,
         "trend": "stable", "dataSource": "unavailable", "selectionStage": "configured"},
        {"sst": 2, "type": "URLLC", "sd": "000002", "load": 0, "sessions": 0,
         "trend": "stable", "dataSource": "unavailable", "selectionStage": "configured"},
        {"sst": 3, "type": "mMTC", "sd": "000004", "load": 0, "sessions": 0,
         "trend": "stable", "dataSource": "unavailable", "selectionStage": "configured"},
        {"sst": 4, "type": "V2X", "sd": "000005", "load": 0, "sessions": 0,
         "trend": "stable", "dataSource": "unavailable", "selectionStage": "configured"},
    ]


def unavailable_free5gc_status() -> dict[str, Any]:
    metrics = unavailable_metrics()
    slices = configured_slices()
    return {
        "connected": False,
        "status": "not_configured",
        "source": "on-prem backend",
        "error": "free5GC/Kubernetes runtime is not configured",
        "subscribers": [],
        "eventSubscribers": [],
        "registeredUes": [],
        "profiles": [],
        "metrics": metrics,
        "slices": slices,
        "networkSnapshot": {
            "id": f"unavailable-{epoch_millis()}",
            "timestamp": metrics["timestamp"],
            "source": "unavailable",
            "metrics": metrics,
            "slices": slices,
            "edges": [],
            "evidenceLevel": "unavailable",
        },
        "podComponents": [],
        "checkedAt": utc_now(),
    }


def public_record(record: dict[str, Any]) -> dict[str, Any]:
    value = deepcopy(record)
    value.pop("sessionId", None)
    return value


def json_error(status: int, error: str, detail: str) -> JSONResponse:
    return JSONResponse({"error": error, "detail": detail}, status_code=status)


class LocalState:
    """Small JSON-backed store suitable for one local server process."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.executions: dict[str, dict[str, Any]] = {}
        self._lock = asyncio.Lock()

    async def load(self) -> None:
        if not self.path.exists():
            return
        try:
            raw = await asyncio.to_thread(self.path.read_text, encoding="utf-8")
            body = json.loads(raw)
            if isinstance(body, dict) and isinstance(body.get("executions"), dict):
                self.executions = body["executions"]
                for item in self.executions.values():
                    if item.get("status") not in TERMINAL_STATUSES:
                        item.update({
                            "status": "AGENT_CANCELLED",
                            "progressStage": "server_restarted",
                            "detail": "Local server restarted before execution completed",
                            "completed_at": utc_now(),
                        })
        except (OSError, ValueError, TypeError):
            # A corrupt optional cache must not prevent the local server starting.
            self.executions = {}

    async def save(self) -> None:
        async with self._lock:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            payload = json.dumps({"version": 1, "executions": self.executions}, ensure_ascii=False, indent=2)
            temporary = self.path.with_suffix(self.path.suffix + ".tmp")
            await asyncio.to_thread(temporary.write_text, payload, encoding="utf-8")
            await asyncio.to_thread(os.replace, temporary, self.path)

    async def put(self, execution_id: str, record: dict[str, Any]) -> None:
        self.executions[execution_id] = record
        await self.save()

    async def update(self, execution_id: str, patch: dict[str, Any]) -> dict[str, Any] | None:
        record = self.executions.get(execution_id)
        if record is None:
            return None
        record.update(patch)
        record["updated_at"] = utc_now()
        await self.save()
        return record

    async def clear(self) -> list[dict[str, Any]]:
        previous = list(self.executions.values())
        self.executions.clear()
        await self.save()
        return previous

    async def clear_session(self, session_id: str) -> list[dict[str, Any]]:
        previous = [record for record in self.executions.values() if record.get("sessionId") == session_id]
        self.executions = {
            execution_id: record for execution_id, record in self.executions.items()
            if record.get("sessionId") != session_id
        }
        await self.save()
        return previous


class OnPremService:
    def __init__(self, state: LocalState, runtime: Any | None = None, *, daily_observer: Any | None = None,
                 daily_observation_ttl: float = 5.0, clock=time.time, monotonic=time.monotonic) -> None:
        self.state = state
        enabled = os.environ.get("CITYVERSE_LOCAL_KUBERNETES_ENABLED", "false").lower() in {"1", "true", "yes"}
        self.kubernetes = runtime or LocalKubernetesRuntime(PROJECT_ROOT, enabled=enabled)
        self.websockets: dict[WebSocket, str] = {}
        self.tasks: set[asyncio.Task[Any]] = set()
        self.traffic_rendered: dict[str, asyncio.Event] = {}
        self.resets: dict[str, dict[str, Any]] = {}
        self.daily_observer = daily_observer
        self.daily_observation_ttl = max(0.0, float(daily_observation_ttl))
        self._clock = clock
        self._monotonic = monotonic
        self._daily_observation_cache: dict[str, Any] | None = None
        self._daily_observation_cached_at = float("-inf")
        self._daily_observation_lock = asyncio.Lock()
        self._ai_verified_status: str | None = None

    def ai_runtime_status(self) -> dict[str, Any]:
        configured = bool(os.environ.get("OPENAI_API_KEY"))
        status = self._ai_verified_status or ("unverified" if configured else "not_configured")
        reason = {
            "unverified": "Credential is present but has not been validated by a successful API response",
            "authentication_failed": "OpenAI rejected the configured credential",
            "unavailable": "OpenAI request failed",
        }.get(status)
        return {"provider": "openai", "model": ALLOWED_MODEL,
                "configured": configured, "verified": status == "available", "status": status,
                **({"reason": reason} if reason else {})}

    @staticmethod
    def _daily_snapshot_id(observation: dict[str, Any]) -> str:
        canonical = json.dumps(observation, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
        return "daily-native-" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    async def daily_native_observation(self, *, force: bool = False) -> dict[str, Any]:
        """Return one completed immutable observation; concurrent UI polls share one native read."""
        async with self._daily_observation_lock:
            now = self._monotonic()
            cached = self._daily_observation_cache
            if (not force and cached is not None
                    and now - self._daily_observation_cached_at <= self.daily_observation_ttl):
                return deepcopy(cached)
            if self.daily_observer is None:
                observed = {
                    "schemaVersion": "cityverse.daily-native-observation/v1",
                    "available": False,
                    "reason": "daily native observation is not configured",
                    "observedAt": None,
                    "source": "unavailable",
                    "evidenceTrust": "lower-trust-native",
                    "criticalOperationEligible": False,
                    "strongBinding": False,
                    "independentNgapProvenance": False,
                    "mutationsPerformed": False,
                    "podIncarnations": {}, "ues": [], "slices": {},
                }
            else:
                observed = await asyncio.to_thread(self.daily_observer.read)
                if not isinstance(observed, dict):
                    raise LocalKubernetesError("Daily native observer returned an invalid result")
                observed = deepcopy(observed)
            observed["snapshotId"] = self._daily_snapshot_id(observed)
            self._daily_observation_cache = deepcopy(observed)
            self._daily_observation_cached_at = self._monotonic()
            return observed

    def daily_ai_summary(self, observation: dict[str, Any], *, require_fresh: bool = True) -> dict[str, Any]:
        """Bounded aggregate view; AI callers additionally require point-fresh evidence."""
        if observation.get("available") is not True:
            raise LocalKubernetesError("Daily native observation is unavailable")
        try:
            observed_at = str(observation["observedAt"])
            age = self._clock() - datetime.fromisoformat(observed_at.replace("Z", "+00:00")).timestamp()
        except (KeyError, TypeError, ValueError):
            raise LocalKubernetesError("Daily native observation timestamp is unavailable") from None
        if require_fresh and not -1 <= age <= 15:
            raise LocalKubernetesError("Daily native observation is stale or future-dated")
        slices = observation.get("slices")
        if not isinstance(slices, dict):
            raise LocalKubernetesError("Daily native slice summary is unavailable")
        generation = observation.get("generation")
        if type(generation) is not int or generation < 0:
            raise LocalKubernetesError("Daily native generation is unavailable")
        bounded_slices = {}
        for name in ("embb", "urllc", "mmtc", "v2x"):
            value = slices.get(name)
            if not isinstance(value, dict):
                raise LocalKubernetesError("Daily native slice summary is incomplete")
            bounded_slices[name] = {
                "ueCount": value.get("ueCount", value.get("registered", 0)),
                "upfSessionCount": (value.get("upf") or {}).get("sessionCount", value.get("pduEstablished", 0)),
                "gnbSctpReciprocal": (value.get("gnb") or {}).get("sctpReciprocal"),
                "n6Observed": bool(value.get("n6")) if "n6" in value else value.get("n6Verified"),
                "available": value.get("available", True),
                "reason": value.get("reason"),
            }
        return {
            "snapshotId": observation["snapshotId"], "observedAt": observed_at,
            "generation": generation,
            "source": observation.get("source"), "availability": "available",
            "evidenceTrust": observation.get("evidenceTrust"),
            "criticalOperationEligible": False, "strongBinding": False,
            "ueCount": len(observation.get("ues", [])), "slices": bounded_slices,
        }

    def public_daily_observation(self, observation: dict[str, Any]) -> dict[str, Any]:
        """Expose aggregate evidence state without leaking up to 500 subscriber identities."""
        result = {key: observation.get(key) for key in (
            "schemaVersion", "snapshotId", "available", "reason", "observedAt", "generation", "source", "evidenceTrust",
            "criticalOperationEligible", "strongBinding", "independentNgapProvenance", "mutationsPerformed",
            "diagnostic",
        )}
        result["ueCount"] = len(observation.get("ues", []))
        result["ues"] = []
        result["detailsRedacted"] = True
        if observation.get("available") is True:
            # GET is an evidence view, not an AI authorization. Preserve the
            # observer's truthful availability and timestamp even when a
            # bounded multi-source read makes its earliest source older than
            # the stricter AI point-freshness gate by response time.
            result["slices"] = self.daily_ai_summary(observation, require_fresh=False)["slices"]
        else:
            result["slices"] = {}
        return result

    @staticmethod
    def validate_daily_trend_grounding(summary: dict[str, Any], generated: str) -> None:
        """Reject traffic claims that the aggregate AI input cannot substantiate."""
        # The daily summary carries UE/session counts and N6 path availability,
        # but no measured UE packet or receiver counters. A model may describe
        # those counts; it cannot turn the N6 path flag into traffic evidence.
        unsupported = re.compile(
            r"\btraffic\s+(?:(?:is|was|has\s+been)\s+)?"
            r"(?:observed|detected|active|flowing|present|healthy|normal)\b"
            r"|\b(?:observed|detected|active|flowing)\s+(?:\w+\s+){0,3}traffic\b",
            re.IGNORECASE,
        )
        negated = re.compile(r"\b(?:no|not|without|zero)\b(?:\W+\w+){0,4}\W+traffic\b$", re.IGNORECASE)
        denied_after = re.compile(
            r"\btraffic\s+(?:(?:is|was|has\s+been)\s+)?"
            r"(?:not|never)\s+(?:proven|verified|confirmed|measured|observed|established)\b",
            re.IGNORECASE,
        )
        for clause in re.split(r"[.!?;,]|\b(?:but|however|while|and)\b", generated, flags=re.IGNORECASE):
            for match in unsupported.finditer(clause):
                traffic = re.search(r"\btraffic\b", match.group(), flags=re.IGNORECASE)
                if traffic is None:
                    continue
                traffic_start = match.start() + traffic.start()
                traffic_end = match.start() + traffic.end()
                if negated.search(clause[:traffic_end]) or denied_after.match(clause[traffic_start:]):
                    continue
                raise OpenAIError("OpenAI trend made an unsupported active-traffic claim")

    @staticmethod
    def _audit_rejected_daily_trend(summary: dict[str, Any], generated: str) -> None:
        """Opt-in local diagnostic, confined to ignored .cache and aggregate facts."""
        if os.environ.get("CITYVERSE_PRIVATE_TREND_AUDIT") != "1":
            return
        audit_dir = (PROJECT_ROOT / ".cache" / "private-ai-trend-audit").resolve()
        try:
            audit_dir.mkdir(parents=True, exist_ok=True)
            # The model receives only aggregates. Still mask any invented UE
            # identity or address before keeping its rejected answer locally.
            sanitized = re.sub(r"(?i)\b(?:imsi-|supi-|msisdn-)?\d{10,16}\b", "[redacted-id]", generated[:2048])
            sanitized = re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}\b", "[redacted-ip]", sanitized)
            record = {
                "snapshotId": summary.get("snapshotId"),
                "ueCount": summary.get("ueCount"),
                "slices": {
                    name: {key: values.get(key) for key in ("ueCount", "upfSessionCount", "n6Observed")}
                    for name, values in summary.get("slices", {}).items() if isinstance(values, dict)
                },
                "generated": sanitized,
            }
            path = audit_dir / f"rejected-{uuid4().hex}.json"
            descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                json.dump(record, handle, ensure_ascii=False)
        except OSError:
            # Audit I/O must never turn a grounding rejection into success or
            # replace its original error.
            return

    async def daily_trend(self) -> dict[str, Any]:
        observation = await self.daily_native_observation(force=True)
        input_summary = self.daily_ai_summary(observation)
        try:
            client = OpenAIClient.from_env()
            # Trend text is deliberately brief: an unbounded model response can
            # outlive the 15-second native point-freshness publication gate.
            client.max_output_tokens = min(client.max_output_tokens, 512)
            client.reasoning_effort = "low"
            prompt = (
                "In at most 80 words, describe city-wide network trends and safe monitoring priorities from this completed native snapshot. "
                "Do not identify individual UEs, authorize UE-specific operations, or claim any mutation occurred. "
                "The n6Observed field indicates that the N6 observation path is present; it does not prove active UE traffic. "
                "Only claim UE traffic when measured UE packet or receiver counters are supplied; this summary contains no such counters. "
                "When ueCount and UPF session counts are zero, say no UE traffic was observed. Facts:\n"
                + json.dumps(input_summary, ensure_ascii=False, allow_nan=False)
            )
            generated = await asyncio.to_thread(client.generate_text, prompt, self.system_instruction("en"))
        except OpenAIError as exc:
            self._ai_verified_status = "authentication_failed" if "HTTP 401" in str(exc) else "unavailable"
            raise
        self._ai_verified_status = "available"
        try:
            self.validate_daily_trend_grounding(input_summary, generated)
        except OpenAIError:
            self._audit_rejected_daily_trend(input_summary, generated)
            raise
        # Re-observe after model latency. Only publish against a fresh native
        # snapshot in the same generation with identical facts supplied to AI.
        current_observation = await self.daily_native_observation(force=True)
        summary = self.daily_ai_summary(current_observation)
        stable_keys = ("generation", "source", "availability", "evidenceTrust", "ueCount", "slices")
        if any(input_summary[key] != summary[key] for key in stable_keys):
            raise LocalKubernetesError("Daily native observation changed during AI generation")
        generated_at = datetime.fromtimestamp(self._clock(), timezone.utc).isoformat().replace("+00:00", "Z")
        return {"snapshotId": summary["snapshotId"], "observedAt": summary["observedAt"],
                "generation": summary["generation"],
                "source": summary["source"], "availability": summary["availability"],
                "evidenceTrust": summary["evidenceTrust"], "criticalOperationEligible": False,
                "strongBinding": False, "summary": summary, "trend": generated.strip(),
                "ai": {"provider": "openai", "model": client.model, "status": "success",
                       "generatedAt": generated_at, "inputSnapshotId": input_summary["snapshotId"]}}

    def runtime_status(self, *, observed=None) -> dict[str, Any]:
        if os.environ.get("CITYVERSE_ONPREM_RUNTIME", "legacy") == "kubeadm":
            observed = ue_controller.status() if observed is None else observed
            from backend.onprem.runtime.ue import ran_connected
            ran_ready = ran_connected(observed)
            ready = observed["status"] in {"established", "stopped"} and ran_ready
            return {"mode": "onprem", "runtimeSelector": "kubeadm", "status": "ready" if ready else "degraded",
                    "ai": self.ai_runtime_status(),
                    "kubernetes": {"configured": ue_controller.driver is not None or getattr(getattr(ue_controller, "adapter", None), "driver", None) is not None,
                                   "mutationsEnabled": ue_controller.driver is not None,
                                   "status": observed["status"], "context": os.environ.get("CITYVERSE_ONPREM_KUBE_CONTEXT"),
                                   "namespace": os.environ.get("CITYVERSE_ONPREM_NAMESPACE", "free5gc-onprem"),
                                   "detail": "; ".join(observed["errors"])},
                    "free5gc": {"configured": os.environ.get("CITYVERSE_ONPREM_EVIDENCE_MODE") == "native" or bool(os.environ.get("CITYVERSE_ONPREM_EVIDENCE_URL")), "status": "verification_unavailable" if not ready and observed["status"] in {"established", "stopped"} else observed["status"],
                                "detail": "; ".join(observed["errors"]) or ("" if ran_ready else "Current NGAP/SCTP peer proof unavailable"),
                                "ranHealth": observed.get('ranHealth')},
                    "ue": observed, "persistence": {"type": "sqlite", "path": str(ue_controller.store.path)}}
        snapshot = self.kubernetes.snapshot()
        kubernetes = snapshot["runtime"]
        free5gc = snapshot["free5gc"]
        return {
            "mode": "onprem",
            "status": "ready" if kubernetes.get("status") == "ready" and free5gc.get("connected") else "degraded",
            "ai": self.ai_runtime_status(),
            "kubernetes": kubernetes,
            "free5gc": {
                "configured": bool(kubernetes.get("configured")),
                "status": free5gc.get("status"),
                "detail": free5gc.get("error") or kubernetes.get("detail"),
            },
            "persistence": {"type": "json", "path": str(self.state.path)},
        }

    async def snapshot(self, *, force: bool = False) -> dict[str, Any]:
        if os.environ.get("CITYVERSE_ONPREM_RUNTIME", "legacy") == "kubeadm":
            status = ue_controller.status()
            from backend.onprem.runtime.ue import ran_connected
            ran_ready = ran_connected(status)
            connected = status["status"] in {"established", "stopped"} and ran_ready
            metrics = {"registeredUeCount": status["registered"], "pduSessionCount": status["pduEstablished"],
                       "trafficVerified": status["trafficVerified"], "throughputMbps": None, "latencyMs": None,
                       "timestamp": epoch_millis(), "dataSource": "nf-evidence" if status["observedAt"] else "unavailable"}
            slice_values = [{"type": name, **item} for name, item in status["slices"].items()]
            free5gc = {"connected": connected, "status": "verification_unavailable" if not connected and status["status"] in {"established", "stopped"} else status["status"],
                       "registeredUes": [row for row in status["perUe"] if row["registered"]],
                       "metrics": metrics, "slices": slice_values, "checkedAt": status["observedAt"],
                       "source": status["evidenceSources"], "error": "; ".join(status["errors"]) or ("" if ran_ready else "Current NGAP/SCTP peer proof unavailable"),
                       "ranHealth": status.get('ranHealth'), "ue": status}
            daily = await self.daily_native_observation(force=force)
            public_daily = self.public_daily_observation(daily)
            free5gc["dailyNativeObservation"] = public_daily
            return {"runtime": self.runtime_status(observed=status)["kubernetes"], "free5gc": free5gc,
                    "metrics": metrics, "slices": slice_values, "dailyNativeObservation": public_daily}
        return await asyncio.to_thread(self.kubernetes.snapshot, force=force)

    async def broadcast(self, message: dict[str, Any], session_id: str = "") -> None:
        stale: list[WebSocket] = []
        for socket, socket_session in list(self.websockets.items()):
            if session_id and socket_session and socket_session != session_id:
                continue
            try:
                await socket.send_json(message)
            except (RuntimeError, WebSocketDisconnect):
                stale.append(socket)
        for socket in stale:
            self.websockets.pop(socket, None)

    async def reset_session(self, reset_id: str, session_id: str) -> None:
        reset = self.resets[reset_id]
        reset.update({"status": "running", "progressStage": "cleanup", "progressPercent": 10})
        records = [record for record in self.state.executions.values() if record.get("sessionId") == session_id]
        try:
            for index, record in enumerate(records):
                execution_id = str(record.get("executionId") or "")
                if execution_id:
                    await asyncio.to_thread(self.kubernetes.cleanup_execution, execution_id)
                reset["progressPercent"] = 10 + int(80 * (index + 1) / max(1, len(records)))
            previous = await self.state.clear_session(session_id)
            for record in previous:
                self.traffic_rendered.pop(str(record.get("executionId") or ""), None)
                await self.broadcast({
                    "type": "event_reset",
                    "payload": {"executionId": record.get("executionId"), "eventType": record.get("eventType"), "status": "AGENT_CANCELLED", "reason": "session reset"},
                }, session_id)
            reset.update({"status": "success", "progressStage": "complete", "progressPercent": 100, "message": f"Cleaned {len(previous)} execution(s) owned by this browser session"})
        except LocalKubernetesError as exc:
            reset.update({"status": "failed", "progressStage": "failed", "progressPercent": 100, "message": "Local scenario cleanup failed", "error": str(exc)})

    async def create_execution(
        self, event_type: str, event_scale: int, city_residents: int,
        locale: str, session_id: str, slice_strategy: str,
    ) -> dict[str, Any]:
        execution_id = str(uuid4())
        now = utc_now()
        snapshot = await self.snapshot()
        runtime_ready = bool(snapshot["free5gc"].get("connected"))
        runtime_prime = {
            "executionId": execution_id,
            "eventType": event_type,
            "status": "queued" if runtime_ready else "blocked",
            "startedAt": now,
            "observedBeforePlanning": False,
            "awaitingTrafficRenderAck": False,
            "expectedScenarios": [event_type],
            "observedScenarios": [],
            "missingScenarios": [event_type],
            "actions": [],
            "reason": None if runtime_ready else snapshot["runtime"].get("detail"),
            "detail": "Queued for live on-prem scenario creation" if runtime_ready else "Local free5GC is unavailable",
        }
        record = {
            "executionId": execution_id,
            "eventType": event_type,
            "eventScale": event_scale,
            "cityResidents": city_residents,
            "sliceStrategy": slice_strategy,
            "locale": locale,
            "sessionId": session_id,
            "status": "AGENT_QUEUED",
            "progressStage": "queued",
            "runtimePrime": runtime_prime,
            "awaitingTrafficRenderAck": False,
            "free5gc": snapshot["free5gc"],
            "runtime": self.runtime_status(),
            "created_at": now,
            "updated_at": now,
        }
        await self.state.put(execution_id, record)
        task = asyncio.create_task(self.run_workflow(execution_id))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return record

    async def run_workflow(self, execution_id: str) -> None:
        record = self.state.executions.get(execution_id)
        if not record:
            return
        session_id = str(record.get("sessionId") or "")
        await self.state.update(execution_id, {"status": "AGENT_RUNNING", "progressStage": "runtime_priming"})
        await self.broadcast({
            "type": "event_started",
            "payload": {"executionId": execution_id, "eventType": record["eventType"], "status": "AGENT_RUNNING"},
        }, session_id)
        try:
            cfg = EVENT_CONFIG[record["eventType"]]
            live = await asyncio.to_thread(
                self.kubernetes.start_scenario,
                record["eventType"], cfg, execution_id,
            )
            snapshot = live["snapshot"]
            started_ms = epoch_millis()
            runtime_prime = {
                "executionId": execution_id,
                "eventType": record["eventType"],
                "status": "success",
                "startedAt": record["created_at"],
                "trafficStartedEpochMillis": started_ms,
                "trafficEndsEpochMillis": started_ms + EVENT_DURATION_SECONDS * 1000,
                "observedBeforePlanning": True,
                "awaitingTrafficRenderAck": True,
                "expectedScenarios": [record["eventType"]],
                "observedScenarios": [record["eventType"]],
                "missingScenarios": [],
                "actions": live["actions"],
                "detail": f"Verified bearer traffic at {live['throughputMbps']} Mbps",
                "requestedTrafficProfile": live["requestedTrafficProfile"],
                "appliedTrafficProfile": live["appliedTrafficProfile"],
                "localTrafficCapMbps": live["localTrafficCapMbps"],
                "localTrafficCapPps": live["localTrafficCapPps"],
            }
            await self.state.update(execution_id, {
                "progressStage": "traffic_observed",
                "runtimePrime": runtime_prime,
                "awaitingTrafficRenderAck": True,
                "free5gc": snapshot["free5gc"],
            })
            await self.broadcast({"type": "metrics_update", "payload": snapshot["metrics"]}, session_id)
            render_event = self.traffic_rendered.setdefault(execution_id, asyncio.Event())
            try:
                await asyncio.wait_for(render_event.wait(), timeout=90)
            except asyncio.TimeoutError as exc:
                raise LocalKubernetesError("frontend did not acknowledge rendering measured traffic within 90s") from exc
            await self.state.update(execution_id, {"progressStage": "planning", "awaitingTrafficRenderAck": False})
            client = OpenAIClient.from_env()
            prompt = self.build_prompt(record)
            generated = await asyncio.to_thread(client.generate_text, prompt, self.system_instruction(record["locale"]))
            decision = self.build_decision(record, generated, client.model, live)
            finished = utc_now()
            updated = await self.state.update(execution_id, {
                "status": "AGENT_COMPLETE",
                "progressStage": "complete",
                "agentDecision": decision,
                "ai": {"provider": "openai", "model": client.model, "status": "success", "generatedAt": finished},
                "detail": "Live on-prem bearer traffic was created and verified; QER changes remain proposed",
                "completed_at": finished,
            })
            if updated:
                await self.broadcast({"type": "agent_decision", "payload": decision}, session_id)
        except (OpenAIError, LocalKubernetesError) as exc:
            finished = utc_now()
            detail = str(exc)
            runtime_prime = record.get("runtimePrime") or {}
            if isinstance(exc, ScenarioRuntimeError):
                runtime_prime = {
                    **runtime_prime,
                    **exc.evidence,
                    "status": "traffic_not_observed",
                    "reason": detail,
                    "detail": detail,
                    "missingScenarios": [record["eventType"]],
                }
            await self.state.update(execution_id, {
                "status": "AGENT_FAILED" if isinstance(exc, OpenAIError) else "AGENT_BLOCKED",
                "progressStage": "ai_failed" if isinstance(exc, OpenAIError) else "runtime_blocked",
                "error": "AI_GENERATION_FAILED" if isinstance(exc, OpenAIError) else "LOCAL_RUNTIME_FAILED",
                "detail": detail,
                "runtimePrime": runtime_prime,
                "ai": {"provider": "openai", "status": "failed", "error": detail} if isinstance(exc, OpenAIError) else {"provider": "openai", "status": "not_started"},
                "completed_at": finished,
            })
            await self.broadcast({
                "type": "event_blocked",
                "payload": {"executionId": execution_id, "error": "AI_GENERATION_FAILED" if isinstance(exc, OpenAIError) else "LOCAL_RUNTIME_FAILED", "detail": detail, "runtimePrime": runtime_prime},
            }, session_id)

    @staticmethod
    def system_instruction(locale: str) -> str:
        language = "Traditional Chinese (Taiwan)" if locale == "zh-TW" else "English"
        return (
            "You are a careful 5G network slicing planner. Write in " + language + ". "
            "The supplied runtime facts are authoritative observations from a local Kubernetes/free5GC lab. "
            "Describe verified bearer traffic as observed, but never claim a QER or policy was applied. "
            "Label network policy changes as proposed. Keep the answer under 180 words. "
            "Return plain text, not JSON or Markdown."
        )

    @staticmethod
    def build_prompt(record: dict[str, Any]) -> str:
        cfg = EVENT_CONFIG[record["eventType"]]
        facts = {
            "scenario": record["eventType"],
            "eventScale": record["eventScale"],
            "cityResidents": record["cityResidents"],
            "sliceStrategy": record["sliceStrategy"],
            "configuredSlice": {"type": str(cfg.slice_type), "sst": cfg.slice_sst, "sd": cfg.slice_sd},
            "configuredPolicy": {"fiveQi": cfg.five_qi, "dnn": cfg.dnn, "trafficProfile": cfg.traffic_profile},
            "evidence": record.get("runtimePrime") or {},
        }
        return "Recommend a safe handling plan for this scenario. Facts:\n" + json.dumps(facts, ensure_ascii=False)

    @staticmethod
    def build_decision(record: dict[str, Any], generated: str, model: str, live: dict[str, Any]) -> dict[str, Any]:
        cfg = EVENT_CONFIG[record["eventType"]]
        now = utc_now()
        slice_name = str(cfg.slice_type)
        throughput = float(live.get("throughputMbps") or 0)
        requested_profile = live.get("requestedTrafficProfile") or {}
        applied_profile = live.get("appliedTrafficProfile") or {}
        requested_mbps = float(requested_profile.get("aggregateRateMbps", requested_profile.get("rateMbps")) or 0)
        applied_mbps = float(applied_profile.get("aggregateRateMbps", applied_profile.get("rateMbps")) or 0)
        packet_bytes = int(applied_profile.get("packetBytes") or 0)
        return {
            "executionId": record["executionId"],
            "agentName": f"OpenAI Planner ({model})",
            "riskLevel": str(cfg.risk),
            "decision": generated.strip(),
            "observations": [
                {"label": "Scenario intent", "value": f"{record['eventType']} -> {slice_name} SST={cfg.slice_sst} 5QI={cfg.five_qi}", "severity": str(cfg.risk), "source": "event_config"},
                {"label": "Runtime evidence", "value": f"PDU session and {throughput} Mbps UE-TUN traffic verified", "severity": "low", "source": "local-kubernetes"},
                {"label": "Local workload cap", "value": f"Requested aggregate {requested_mbps:g} Mbps; generated aggregate {applied_mbps:g} Mbps with {packet_bytes}-byte packets", "severity": "medium", "source": "onprem-safety-cap"},
            ],
            "hypotheses": ["A QER adjustment may improve the measured scenario, but remains proposed until an actuator confirms it."],
            "selectedPlan": {
                "name": "OpenAI configuration recommendation (unapplied)",
                "rationale": generated.strip(),
                "expectedImpact": "Preserve the verified bearer while reviewing the proposed policy",
                "status": "proposed",
            },
            "rejectedPlans": [],
            "actions": [
                {"type": "free-ran-ue", "description": f"Started {record['eventType']} UE with local capped aggregate traffic ({applied_mbps:g} Mbps, {packet_bytes} bytes; requested aggregate {requested_mbps:g} Mbps)", "api": "local kubectl", "status": "success", "httpStatus": 200, "because": "Execution-owned resources passed readback and sustained receiver verification", "expectedImpact": "Bounded local scenario traffic", "verificationMetric": f"{throughput} Mbps at destination receiver"},
                {"type": "free5gc_qer", "description": f"Proposed {slice_name} policy for {record['eventType']}", "api": "QER actuator", "status": "skipped", "httpStatus": 0, "because": "No actuator confirmation was produced", "expectedImpact": "Not applied", "verificationMetric": "unavailable"},
            ],
            "verification": [
                {"metric": "UE bearer throughput", "before": 0, "target": "> 0 Mbps", "actual": throughput, "status": "passed", "passCondition": "PDU session log and UE-TUN iperf3 sample"},
                {"metric": "Requested scenario throughput", "before": 0, "target": requested_mbps, "actual": throughput, "status": "passed" if throughput >= requested_mbps else "failed", "passCondition": "Destination receiver throughput meets the original requested profile", "detail": f"Local generator was capped at {applied_mbps:g} Mbps"},
            ],
            "verificationSummary": {"status": "degraded", "passed": 1, "failed": 1 if throughput < requested_mbps else 0, "pending": 1, "detail": "Sustained bearer verified under the local workload cap; original requested throughput was not exercised and QER remains unverified"},
            "expectedOutcome": "Bounded local bearer verified; original requested load and proposed policy remain unverified",
            "startedAt": record["created_at"],
            "completedAt": now,
            "evidenceLevel": "live_bearer",
            "aiProvider": "openai",
            "aiModel": model,
        }


state_path = Path(os.environ.get("CITYVERSE_LOCAL_STATE_FILE", PROJECT_ROOT / ".tmp" / "cityverse-onprem-state.json"))
state = LocalState(state_path)
service = OnPremService(state)
ue_controller = UEController(GenerationStore(Path(os.environ.get(
    "CITYVERSE_ONPREM_UE_STATE_FILE", PROJECT_ROOT / ".tmp" / "onprem-ue.sqlite3",
))), driver=configured_driver())


def configured_daily_native_observer() -> Any | None:
    """Wire the observation-only FRU reader; UERANSIM remains explicitly unavailable."""
    driver = ue_controller.driver
    if driver is None:
        return None
    from backend.onprem.evidence.daily_native_observation import CityDailyNativeObserver

    kubeconfig = os.environ.get("KUBECONFIG", "")
    ran_backend = getattr(driver, "backend", None)

    def kubectl(args, *, timeout):
        command = ["kubectl"]
        if kubeconfig:
            command += ["--kubeconfig", kubeconfig]
        command += ["--context", driver.context, *args]
        result = driver.runner(command, text=True, capture_output=True, timeout=timeout, check=False)
        stdout = result.stdout or ""
        if result.returncode != 0 or len(stdout.encode("utf-8")) > 16 * 1024 * 1024:
            raise LocalKubernetesError("Daily native kubectl read failed")
        return stdout

    placeholders = {name: f"unavailable-{name}" for name in ("embb", "urllc", "mmtc", "v2x")}
    amf_pod = "unavailable-amf"
    gnb_pods, upf_pods, n6_pods = dict(placeholders), dict(placeholders), dict(placeholders)
    if ran_backend == "free-ran-ue":
        inventory = json.loads(kubectl(["get", "pods", "-n", driver.namespace, "-o", "json"], timeout=5))

        def one(*, app=None, nf=None, role=None, runtime=None):
            matches = []
            for pod in inventory.get("items", []):
                labels = pod.get("metadata", {}).get("labels", {})
                if ((app is None or labels.get("app.kubernetes.io/name") == app)
                        and (nf is None or labels.get("nf") == nf)
                        and (role is None or labels.get("cityverse.io/role") == role)
                        and (runtime is None or labels.get("cityverse.io/runtime") == runtime)):
                    matches.append(pod.get("metadata", {}).get("name"))
            if len(matches) != 1 or not isinstance(matches[0], str):
                raise LocalKubernetesError("Daily native pod inventory is ambiguous or incomplete")
            return matches[0]

        amf_pod = one(app="free5gc-amf", nf="amf")
        gnb_pods = {name: one(app=f"gnb-{name}", role="ran", runtime="kubeadm") for name in placeholders}
        upf_pods = {name: one(app=f"upf-{name}", role="upf") for name in placeholders}
        n6_pods = {name: one(app=f"n6-{name}", role="upf") for name in placeholders}
    return CityDailyNativeObserver(
        kubectl, lambda timeout: ue_controller.status(), driver.namespace, amf_pod,
        gnb_pods, {name: f"upf-{name}-evidence" for name in placeholders}, upf_pods, n6_pods,
        ran_backend=ran_backend,
    )


async def submit_city_baseline(counts):
    async with application_admission_lock:
        if application_shutting_down or maintenance_blocked() or not runtime_policy_clear():
            raise EvidenceUnavailable("City bootstrap admission is blocked")
        current_round = round_ledger.current()
        if current_round.get("roundId") and current_round.get("stage") != "completed":
            raise EvidenceUnavailable("An active scenario owns UE resources")
        await ue_controller.request(counts)


city_bootstrap = CityBootstrap(ue_controller, submit_baseline=submit_city_baseline, guard=lambda: (
    "Runtime is draining or maintenance is unresolved" if application_shutting_down or maintenance_blocked()
    else "An active scenario owns UE resources" if round_ledger.current().get("roundId") and round_ledger.current().get("stage") != "completed"
    else "Policy ownership is unresolved" if not runtime_policy_clear()
    else None
))
round_ledger = RoundLedger(Path(os.environ.get(
    "CITYVERSE_ONPREM_ROUND_STATE_FILE", PROJECT_ROOT / ".tmp" / "onprem-rounds.sqlite3",
)))
# The native coordinator is installed only after its policy/traffic capability
# package is verified. Absence is explicit, never a simulated success path.
round_coordinator = None
application_admission_lock = asyncio.Lock()


def policy_quarantine_registry_from_environment(environment):
    """Resolve the trusted startup-only quarantine registry location."""
    configured = environment.get("CITYVERSE_ONPREM_POLICY_QUARANTINE_REGISTRY")
    if configured is None:
        return PROJECT_ROOT / ".tmp" / "onprem-policy-quarantine.json"
    registry = Path(configured)
    parent = registry.parent
    invalid_parent = (parent.is_symlink() or not parent.is_dir()
                      or (os.name != "nt" and parent.stat().st_mode & 0o077 != 0))
    if (not registry.is_absolute() or registry.is_symlink() or invalid_parent
            or (registry.exists() and not registry.is_file())):
        raise RoundRuntimeBlocked(
            "Configured policy quarantine registry requires an absolute path in a private directory")
    return registry


policy_quarantine_registry = policy_quarantine_registry_from_environment(os.environ)
application_shutting_down = False
application_maintenance = False


def maintenance_blocked():
    return application_maintenance or maintenance_pending(round_ledger.current())


def load_maintenance_startup():
    """Trusted startup-only reservation. No physical dispatch or acknowledgement.

    OS-fence acquisition precedes this function. A separately audited graceful
    drain receipt is mandatory: lock availability is NOT evidence of graceful drain.
    Existing unresolved reservations quarantine startup even with flags removed.
    """
    names = ("CITYVERSE_ONPREM_MAINTENANCE_PLAN_FILE", "CITYVERSE_ONPREM_MAINTENANCE_PLAN_SHA256",
             "CITYVERSE_ONPREM_MAINTENANCE_DRAIN_FILE", "CITYVERSE_ONPREM_MAINTENANCE_DRAIN_SHA256")
    values = [os.environ.get(name, "") for name in names]
    if not any(values) and os.environ.get("CITYVERSE_ONPREM_MAINTENANCE_ENABLED") != "true":
        return maintenance_pending(round_ledger.current())
    if not all(values) or os.environ.get("CITYVERSE_ONPREM_MAINTENANCE_ENABLED") != "true":
        raise RoundRuntimeBlocked("Complete trusted maintenance startup configuration required")
    def read(path, digest):
        try:
            target = Path(path)
            if not target.is_absolute() or target.is_symlink() or not re.fullmatch(r"[0-9a-f]{64}", digest):
                raise ValueError()
            with target.open("rb") as stream:
                raw = stream.read(131073)
            if len(raw) > 131072 or hashlib.sha256(raw).hexdigest() != digest:
                raise ValueError()
            value = json.loads(raw)
            if maintenance_digest(value) != digest:
                raise ValueError()
            return value
        except (OSError, ValueError, TypeError):
            raise RoundRuntimeBlocked("Invalid pinned canonical maintenance artifact") from None
    plan, drain = read(values[0], values[1]), read(values[2], values[3])
    if plan.get("drainDigest") != values[3]:
        raise RoundRuntimeBlocked("Maintenance drain artifact is not bound to plan")
    round_ledger.reserve_maintenance(plan, plan_sha256=values[1], drain=drain, now=time.time())
    return True
round_unavailable_reason = "Native scenario traffic/policy capability verification is incomplete"


def scenario_runtime_enabled():
    return os.environ.get("CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED", "false").lower() == "true"


def runtime_policy_clear():
    if not policy_quarantine_clear(policy_quarantine_registry):
        return False
    if not scenario_runtime_enabled():
        return True  # Preserve the older optional quarantine contract.
    inventory = Path(os.environ.get("CITYVERSE_ONPREM_POLICY_JOURNAL_INVENTORY",
                                   PROJECT_ROOT / ".tmp" / "onprem-policy-journal-inventory.json"))
    return inventory.is_absolute() and policy_inventory_clear(inventory)


class CapacityStartupBlocked(RoundRuntimeBlocked):
    """Stop backend startup when neither allowed capacity mode is configured."""


async def configured_round_coordinator():
    """Start only receipt-verified AI100 or explicit unverified commissioning."""
    if not scenario_runtime_enabled():
        return None
    from backend.onprem.scenarios.calibration import calibration_from_environment
    calibration = calibration_from_environment(os.environ)
    driver, adapter = ue_controller.driver, ue_controller.adapter
    if (os.environ.get("CITYVERSE_ONPREM_RUNTIME") != "kubeadm"
            or os.environ.get("CITYVERSE_ONPREM_EVIDENCE_MODE") != "native"
            or driver is None or not driver.traffic_enabled
            or not isinstance(adapter, NativeCollector) or adapter.driver is not driver
            or getattr(adapter.native, "reference_db", None) is None):
        raise RoundRuntimeBlocked("NONE scenarios require native durable evidence and traffic-enabled kubeadm mutation driver")
    if any(not re.fullmatch(r".+@sha256:[0-9a-f]{64}", image) for image in (driver.image, driver.init_image, TRAFFIC_IMAGE)):
        raise RoundRuntimeBlocked("NONE scenarios require digest-pinned UE and traffic images")
    kubeconfig = Path(os.environ.get("KUBECONFIG", ""))
    if not kubeconfig.is_absolute() or not kubeconfig.is_file():
        raise RoundRuntimeBlocked("NONE scenarios require one explicit existing KUBECONFIG shared with the native driver")
    if not await asyncio.to_thread(runtime_policy_clear):
        raise RoundRuntimeBlocked("Configured policy inventory or quarantine is unresolved")
    pods = (await asyncio.to_thread(driver.kubectl, "get", "pods", "-o", "json"))["items"]
    native_receiver_pods(pods, driver.namespace)
    traffic = IperfCapabilityTraffic("kubectl", kubeconfig, driver.context, driver.namespace)
    from backend.onprem.policy.pcf_absence import PcfRoundAbsence
    resources = NativeRoundResources(ue_controller, traffic, policy_quiet=runtime_policy_clear,
        pcf_absence=PcfRoundAbsence(driver, round_ledger.current,
                                    release_reader=round_ledger.released_snapshot_matches,
                                    generation_reader=ue_controller.store.read_generation),
        duration=5, concurrency=4)
    resources.subset_leasing_enabled = True
    from backend.onprem.scenarios.round_batch import NativeRoundBatch
    batch_enabled = os.environ.get("CITYVERSE_ONPREM_BATCH_TRAFFIC_ENABLED", "false").lower() == "true"
    detached_enabled = os.environ.get("CITYVERSE_ONPREM_DETACHED_BATCH_ENABLED", "false").lower() == "true"
    if detached_enabled and (os.environ.get("CITYVERSE_ONPREM_PROFILE") != "wsl-kubeadm"
                             or not batch_enabled or not scenario_runtime_enabled()):
        raise RoundRuntimeBlocked("Detached batch requires WSL scenario and batch modes")
    resources.batch = NativeRoundBatch(resources, round_ledger,
        enabled=batch_enabled, detached=detached_enabled)
    if calibration.enabled and not resources.batch.enabled:
        raise RoundRuntimeBlocked("Commissioning requires the fixed-profile native batch provider")
    from backend.onprem.agents.startup import UnverifiedAiTrial, load_adaptive_startup
    capacity_grant, capacity_grant_reader, adaptive_runtime = await asyncio.to_thread(
        load_adaptive_startup, os.environ, driver, TRAFFIC_IMAGE, round_ledger)
    ai_trial = type(capacity_grant) is UnverifiedAiTrial
    if capacity_grant is None and not calibration.enabled:
        raise CapacityStartupBlocked(
            "Scenario backend requires a verified capacity grant, explicit AI trial, or unverified commissioning")
    if capacity_grant is not None and calibration.enabled:
        raise CapacityStartupBlocked("Verified AI startup and unverified commissioning cannot be combined")
    if capacity_grant is not None and (not callable(capacity_grant_reader) or adaptive_runtime is None):
        raise CapacityStartupBlocked("100-UE AI startup requires a complete adaptive runtime")
    if adaptive_runtime is not None and not resources.batch.enabled:
        raise RoundRuntimeBlocked("100-UE AI requires the fixed-profile native batch provider")
    coordinator = NativeRoundCoordinator(
        round_ledger, resources,
        verified_max_ues=0 if ai_trial or capacity_grant is None else capacity_grant.verified_max_ues,
        capacity_grant=capacity_grant, capacity_grant_reader=capacity_grant_reader,
        adaptive_runtime=adaptive_runtime, calibration=calibration,
        group_ai_reason=("100-UE adaptive AI unavailable: complete capacity receipts, "
                         "patched SMF QER actuator and native UPF readback "
                         "are not configured"))
    driver.terminal_authorizer = terminal_cleanup_authorizer(ue_controller, round_ledger,
        recovery_receipt=load_terminal_recovery_receipt(os.environ))
    return coordinator


def load_terminal_recovery_receipt(environ):
    """Optional operator startup file with explicit raw-file SHA256 pin. No HTTP input."""
    filename = environ.get('CITYVERSE_ONPREM_TERMINAL_RECOVERY_FILE')
    expected = environ.get('CITYVERSE_ONPREM_TERMINAL_RECOVERY_SHA256')
    if filename is None and expected is None:
        return None
    try:
        if (not isinstance(filename, str) or not Path(filename).is_absolute()
                or not isinstance(expected, str) or not re.fullmatch(r'[0-9a-f]{64}', expected)):
            raise ValueError('Invalid startup receipt configuration')
        with Path(filename).open('rb') as stream:
            raw = stream.read(16385)
        if len(raw) > 16384 or hashlib.sha256(raw).hexdigest() != expected:
            raise ValueError('Receipt pin mismatch')
        receipt = json.loads(raw)
        validate_terminal_recovery_receipt(receipt, now=datetime.now(timezone.utc).timestamp())
        return receipt
    except (OSError, ValueError, TypeError, EvidenceUnavailable):
        raise RoundRuntimeBlocked('Pinned operator terminal recovery receipt is unavailable or invalid') from None


def terminal_cleanup_authorizer(controller, ledger, *, recovery_receipt=None):
    """Internal durable failed-round authority; no HTTP grant or status rewrite."""
    def authorize(pod):
        denied = 'Failed-round terminal cleanup ownership is not proven'
        snapshot = ledger.current()
        if (snapshot.get('stage') != 'cleaning' or snapshot.get('executionOutcome') not in {'failed', 'cancelled'}
                or not snapshot.get('roundId') or type(snapshot.get('generation')) is not int):
            raise EvidenceUnavailable(denied)
        generation = snapshot['generation']
        allocations = [a for a in snapshot.get('actions', []) if a.get('kind') == 'ue_allocation']
        stops = [a for a in snapshot.get('actions', []) if a.get('kind') == 'ue_stop']
        if (len(allocations) != 1 or allocations[0].get('accepted') is not True
                or allocations[0].get('generation') != generation or len(stops) != 1
                or stops[0].get('accepted') is not True or type(stops[0].get('generation')) is not int
                or stops[0]['generation'] <= generation):
            raise EvidenceUnavailable(denied)
        with controller.store.connect() as db:
            # Read both rows in one read transaction. Driver repeatedly calls
            # this grant under its existing generation reconciliation lock.
            db.execute('BEGIN')
            current = controller.store.decode(db.execute('SELECT * FROM generations ORDER BY id DESC LIMIT 1').fetchone())
            historical = controller.store.decode(db.execute('SELECT * FROM generations WHERE id=?', (generation,)).fetchone())
        if (not current or not historical or current['generation'] != stops[0]['generation']
                or current['allocation'] or validate_counts(current['desired']) != dict.fromkeys(('embb', 'urllc', 'mmtc', 'v2x'), 0)
                or allocations[0].get('counts') != historical['desired']):
            raise EvidenceUnavailable(denied)
        meta = pod.get('metadata', {})
        labels = meta.get('labels', {})
        try:
            supis = json.loads(meta.get('annotations', {}).get('cityverse.io/supis', 'null'))
        except (ValueError, TypeError):
            raise EvidenceUnavailable(denied) from None
        expected = {f'cv-ue-g{generation}-{index}': part
                    for index, part in enumerate(shards(historical['allocation'], controller.driver.batch_size))}
        part = expected.get(meta.get('name'))
        if (not part or labels.get('cityverse.io/generation') != str(generation)
                or labels.get('cityverse.io/managed-by') != 'onprem-ue-controller'
                or labels.get('cityverse.io/slice') != part['slice'] or supis != part['supis']
                or not isinstance(meta.get('uid'), str) or not meta['uid']):
            raise EvidenceUnavailable(denied)
        again = ledger.current()
        keys = ('roundId', 'generation', 'stage', 'executionOutcome')
        if any(again.get(k) != snapshot.get(k) for k in keys):
            raise EvidenceUnavailable(denied)
        # Action receipts must not be swapped between the two ledger reads.
        if [a for a in again.get('actions', []) if a.get('kind') in {'ue_allocation', 'ue_stop'}] != [
                a for a in snapshot.get('actions', []) if a.get('kind') in {'ue_allocation', 'ue_stop'}]:
            raise EvidenceUnavailable(denied)
        grant = {'roundId': snapshot['roundId'], 'generation': generation, 'podUid': meta['uid'],
                 'supis': supis, 'stage': 'cleaning', 'executionOutcome': snapshot['executionOutcome']}
        if recovery_receipt is not None and all(recovery_receipt.get(k) == grant[k] for k in ('roundId', 'generation', 'podUid')):
            grant['preDispatchRecovery'] = deepcopy(recovery_receipt)
        return grant
    return authorize


async def scenario_round_current(_request: Request) -> JSONResponse:
    view = _request.query_params.get("view", "full")
    if view not in {"full", "summary"}:
        return json_error(400, "INVALID_SCENARIO_VIEW", "View must be full or summary")
    def response(snapshot):
        snapshot = with_traffic_counts(snapshot)
        if view == "summary":
            from backend.onprem.scenarios.round_summary import project_round_summary
            snapshot = project_round_summary(snapshot)
        return JSONResponse(snapshot)
    if round_coordinator is not None:
        snapshot = await round_coordinator.snapshot()
        if application_shutting_down or maintenance_blocked() or not await asyncio.to_thread(runtime_policy_clear):
            snapshot["capabilities"] = {**snapshot["capabilities"], "start": False, "staticPolicy": False, "aiPolicy": False,
                                        "reason": "Admission stopped or policy ownership is unresolved"}
        return response(snapshot)
    snapshot = round_ledger.current()
    from backend.onprem.scenarios.calibration import CalibrationAdmission
    snapshot["capabilities"] = {
        **CalibrationAdmission().capabilities(),
        "start": False, "staticPolicy": False, "aiPolicy": False,
        "reason": round_unavailable_reason,
    }
    return response(snapshot)


async def scenario_round_start(request: Request) -> JSONResponse:
    try:
        body = validate_scenario_request(await request.json())
    except ScenarioRequestError as exc:
        return json_error(400, exc.code, str(exc))
    except (ValueError, TypeError, UnicodeDecodeError) as exc:
        return json_error(400, "INVALID_SCENARIO_ALLOCATION", str(exc))
    try:
        replay = await asyncio.to_thread(round_ledger.replay_request, body)
    except RequestIdConflict as exc:
        return json_error(409, "REQUEST_ID_CONFLICT", str(exc))
    if replay is not None:
        return JSONResponse(with_traffic_counts(replay), status_code=202)
    if not await asyncio.to_thread(runtime_policy_clear):
        return json_error(409, "POLICY_OUTCOME_UNKNOWN", "Native policy ownership is unresolved; new rounds are blocked")
    if round_coordinator is None:
        return json_error(503, "RUNTIME_UNAVAILABLE",
                          "Native scenario traffic/policy capability verification is incomplete")
    try:
        async with application_admission_lock:
            if maintenance_blocked():
                return json_error(409, "MAINTENANCE_UNRESOLVED", "Native maintenance remains quarantined")
            if application_shutting_down:
                return json_error(503, "RUNTIME_STOPPING", "Native runtime is draining owned work")
            if not await asyncio.to_thread(runtime_policy_clear):
                return json_error(409, "POLICY_OUTCOME_UNKNOWN", "Native policy ownership is unresolved")
            snapshot = await round_coordinator.start(body)
    except RequestIdConflict as exc:
        return json_error(409, "REQUEST_ID_CONFLICT", str(exc))
    except (RoundRuntimeBlocked, RoundUnavailable) as exc:
        return json_error(503, "RUNTIME_UNAVAILABLE", str(exc))
    except RoundConflict as exc:
        return json_error(409, "ROUND_CONFLICT", str(exc))
    return JSONResponse(with_traffic_counts(snapshot), status_code=202)


async def scenario_round_cancel(request: Request) -> JSONResponse:
    if round_coordinator is None:
        return json_error(503, "SCENARIO_CAPABILITY_UNAVAILABLE", "Native coordinator is unavailable")
    try:
        async with application_admission_lock:
            if application_shutting_down or maintenance_blocked():
                return json_error(409, "MAINTENANCE_UNRESOLVED", "Native admission is stopped")
            snapshot = await round_coordinator.cancel(request.path_params["round_id"])
    except RoundConflict as exc:
        return json_error(409, "ROUND_CONFLICT", str(exc))
    return JSONResponse(snapshot, status_code=202)


async def ue_status(_request: Request) -> JSONResponse:
    return JSONResponse(ue_controller.status())


async def city_bootstrap_status(_request: Request) -> JSONResponse:
    return JSONResponse(await city_bootstrap.status())


async def city_bootstrap_start(_request: Request) -> JSONResponse:
    async with application_admission_lock:
        result, status = await city_bootstrap.start()
    return JSONResponse(result, status_code=status)


async def ue_desired(request: Request) -> JSONResponse:
    try:
        counts = validate_counts(await request.json())
        if sum(counts.values()) > MAX_ROUND_UES:
            raise ValueError(f"On-prem application total UE count must not exceed {MAX_ROUND_UES}")
    except (ValueError, TypeError, UnicodeDecodeError) as exc:
        return json_error(400, "INVALID_UE_COUNTS", str(exc))
    async with application_admission_lock:
        if maintenance_blocked():
            return json_error(409, "MAINTENANCE_UNRESOLVED", "Native maintenance blocks all UE writes")
        if application_shutting_down:
            return json_error(503, "RUNTIME_STOPPING", "Native runtime is draining owned work")
        if sum(counts.values()) and not await asyncio.to_thread(runtime_policy_clear):
            return json_error(409, "POLICY_OUTCOME_UNKNOWN",
                              "Native policy ownership is unresolved; only zero-UE cleanup is allowed")
        current_round = round_ledger.current()
        if current_round["roundId"] and current_round["stage"] != "completed":
            return json_error(409, "ROUND_OWNS_UE_RESOURCES",
                              "Use scenario-round cancellation; compatibility UE requests cannot replace active round resources")
        blocker = ue_controller.mutation_blocker(counts)
        if blocker:
            return json_error(409, "UE_GENERATION_RECONCILIATION_REQUIRED", blocker)
        result = await ue_controller.request(counts)
    await service.broadcast({"type": "ue_status", "payload": result})
    return JSONResponse(result, status_code=202)


def request_session_id(request: Request) -> str:
    return (
        request.headers.get("x-cityverse-session-id")
        or request.headers.get("x-session-id")
        or "local-session"
    )[:256]


async def health(_request: Request) -> JSONResponse:
    runtime = await asyncio.to_thread(service.runtime_status)
    return JSONResponse({"ok": runtime.get("status") == "ready", **runtime})


async def runtime_status(_request: Request) -> JSONResponse:
    return JSONResponse(await asyncio.to_thread(service.runtime_status))


async def trigger(request: Request) -> JSONResponse:
    if os.environ.get("CITYVERSE_ONPREM_RUNTIME", "legacy") == "kubeadm":
        return json_error(409, "USE_UE_ORCHESTRATION", "Configure four slice UE counts through /api/onprem/ue")
    try:
        body = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return json_error(400, "INVALID_REQUEST", "Request body must be valid JSON")
    if not isinstance(body, dict):
        return json_error(400, "INVALID_REQUEST", "Request body must be a JSON object")
    raw_scenarios = body.get("scenarios")
    scenarios = raw_scenarios if isinstance(raw_scenarios, list) else [body]
    if not scenarios:
        return json_error(400, "INVALID_REQUEST", "At least one scenario is required")
    if len(scenarios) > len(EVENT_CONFIG):
        return json_error(400, "INVALID_REQUEST", f"At most {len(EVENT_CONFIG)} scenarios are supported")
    normalized: list[tuple[str, int]] = []
    for item in scenarios:
        if not isinstance(item, dict):
            return json_error(400, "INVALID_REQUEST", "Each scenario must be an object")
        event_type = str(item.get("event_type") or "")
        if event_type not in EVENT_CONFIG:
            return json_error(400, "INVALID_REQUEST", f"Unknown event_type: {event_type or '(missing)'}")
        try:
            event_scale = int(item.get("event_scale", 1))
        except (TypeError, ValueError):
            return json_error(400, "INVALID_REQUEST", "event_scale must be an integer")
        if event_scale < 1:
            return json_error(400, "INVALID_REQUEST", "event_scale must be at least 1")
        normalized.append((event_type, event_scale))
    try:
        city_residents = int(body.get("city_residents", 1))
    except (TypeError, ValueError):
        return json_error(400, "INVALID_REQUEST", "city_residents must be an integer")
    if city_residents < 1:
        return json_error(400, "INVALID_REQUEST", "city_residents must be at least 1")
    session_id = request_session_id(request)
    locale = str(body.get("locale") or "en")
    slice_strategy = str(body.get("slice_strategy") or "none")
    records = [
        await service.create_execution(event_type, event_scale, city_residents, locale, session_id, slice_strategy)
        for event_type, event_scale in normalized
    ]
    batch_id = records[0]["executionId"] if len(records) == 1 else str(uuid4())
    payload = {
        "executionId": batch_id,
        "executionIds": [record["executionId"] for record in records],
        "events": [
            {"executionId": record["executionId"], "eventType": record["eventType"],
             "eventScale": record["eventScale"], "eventDurationSeconds": EVENT_DURATION_SECONDS}
            for record in records
        ],
        "status": "AGENT_QUEUED",
        "mode": "onprem",
    }
    return JSONResponse(payload, status_code=202)


async def execution_status(request: Request) -> JSONResponse:
    execution_id = request.path_params["execution_id"]
    record = service.state.executions.get(execution_id)
    if not record or record.get("sessionId") != request_session_id(request):
        return json_error(404, "NOT_FOUND", "Execution not found in this browser session")
    return JSONResponse(public_record(record))


async def traffic_rendered(request: Request) -> JSONResponse:
    execution_id = request.path_params["execution_id"]
    record = service.state.executions.get(execution_id)
    if not record or record.get("sessionId") != request_session_id(request):
        return json_error(404, "NOT_FOUND", "Execution not found in this browser session")
    if not record.get("runtimePrime", {}).get("observedBeforePlanning"):
        return json_error(409, "TRAFFIC_NOT_READY", "No measured local bearer traffic is available")
    edges = (((record.get("free5gc") or {}).get("networkSnapshot") or {}).get("edges") or [])
    measured = [edge for edge in edges if edge.get("active") and edge.get("plane") != "control" and float(edge.get("throughputMbps") or 0) > 0]
    if not measured:
        return json_error(409, "TRAFFIC_NOT_READY", "No measured bearer edge is available")
    await service.state.update(execution_id, {"awaitingTrafficRenderAck": False, "progressStage": "traffic_rendered"})
    service.traffic_rendered.setdefault(execution_id, asyncio.Event()).set()
    return JSONResponse({"executionId": execution_id, "trafficRenderedAt": utc_now(), "measuredEdgeCount": len(measured)})


async def reset(request: Request) -> JSONResponse:
    if os.environ.get("CITYVERSE_ONPREM_RUNTIME", "legacy") == "kubeadm":
        return json_error(409, "USE_SCENARIO_ROUND_CANCELLATION",
                          "Cancel the owned scenario round; legacy cleanup cannot manage native resources")
    session_id = request_session_id(request)
    reset_id = str(uuid4())
    service.resets[reset_id] = {
        "resetId": reset_id, "sessionId": session_id, "status": "queued",
        "progressStage": "queued", "progressPercent": 0, "message": "Local scenario cleanup queued",
    }
    task = asyncio.create_task(service.reset_session(reset_id, session_id))
    service.tasks.add(task)
    task.add_done_callback(service.tasks.discard)
    return JSONResponse({
        "resetId": reset_id, "status": "queued", "progressStage": "queued",
        "progressPercent": 0, "message": "Local scenario cleanup queued",
        "statusUrl": f"/events/reset/{reset_id}",
    }, status_code=202)


async def reset_status(request: Request) -> JSONResponse:
    reset_id = request.path_params["reset_id"]
    reset_record = service.resets.get(reset_id)
    if not reset_record or reset_record.get("sessionId") != request_session_id(request):
        return json_error(404, "NOT_FOUND", "Reset job not found in this browser session")
    return JSONResponse({key: value for key, value in reset_record.items() if key != "sessionId"})


async def slices(_request: Request) -> JSONResponse:
    return JSONResponse((await service.snapshot())["slices"])


async def metrics(_request: Request) -> JSONResponse:
    return JSONResponse((await service.snapshot())["metrics"])


async def free5gc(_request: Request) -> JSONResponse:
    return JSONResponse((await service.snapshot())["free5gc"])


async def daily_native_observation(_request: Request) -> JSONResponse:
    observation = await service.daily_native_observation()
    return JSONResponse(service.public_daily_observation(observation))


async def daily_trend(_request: Request) -> JSONResponse:
    try:
        return JSONResponse(await service.daily_trend())
    except LocalKubernetesError as exc:
        return json_error(503, "DAILY_NATIVE_OBSERVATION_UNAVAILABLE", str(exc))
    except OpenAIError as exc:
        return json_error(502, "AI_GENERATION_FAILED", str(exc))


async def websocket_endpoint(websocket: WebSocket) -> None:
    session_id = websocket.query_params.get("sessionId", "")[:256]
    await websocket.accept()
    service.websockets[websocket] = session_id
    try:
        await websocket.send_json({"type": "runtime_status", "payload": await asyncio.to_thread(service.runtime_status)})
        await websocket.send_json({"type": "ue_status", "payload": ue_controller.status()})
        while True:
            # API Gateway clients can send keepalive messages; accept and ignore them.
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        service.websockets.pop(websocket, None)


@asynccontextmanager
async def lifespan(_app: Starlette):
    global round_coordinator, round_unavailable_reason, application_shutting_down, application_admission_lock, application_maintenance
    await service.state.load()
    # Read the durable retirement marker only after acquire obtains the UE
    # process lock, before acquire can rewrite its raw status bytes.
    ue_controller.startup_quarantine_check = lambda: maintenance_pending(round_ledger.current())
    ue_controller.acquire()
    try:
        service.daily_observer = await asyncio.to_thread(configured_daily_native_observer)
    except (LocalKubernetesError, ValueError, TypeError, OSError, json.JSONDecodeError):
        service.daily_observer = None
    service._daily_observation_cache = None
    service._daily_observation_cached_at = float("-inf")
    if ue_controller.driver is not None:
        ue_controller.driver.terminal_authorizer = None
    application_shutting_down = False
    application_admission_lock = asyncio.Lock()
    stop = asyncio.Event()
    ue_task = None
    round_coordinator = None
    round_unavailable_reason = "Native scenario runtime is disabled unless explicitly configured"
    try:
        # No autonomous controller, transport, or round recovery may start until
        # the startup reservation gate has run under the exclusive OS fence.
        startup_maintenance = load_maintenance_startup()
        application_maintenance = bool(getattr(ue_controller, "_startup_quarantined", False)) or startup_maintenance
        if application_maintenance:
            round_unavailable_reason = "Startup maintenance quarantine; physical recovery is not wired"
        else:
            ue_task = asyncio.create_task(ue_controller.run(service.broadcast, stop=stop))
            try:
                round_coordinator = await configured_round_coordinator()
            except CapacityStartupBlocked:
                raise
            except RoundRuntimeBlocked as exc:
                round_unavailable_reason = str(exc)
            from backend.onprem.policy.gen13_round_owned_ue_stop import (
                load_startup_intent, run_startup_intent,
            )
            gen13_stop = load_startup_intent(os.environ)
            if gen13_stop is not None and round_coordinator is None:
                raise RoundRuntimeBlocked("Gen13 UE-stop startup requires the native round coordinator")
            if round_coordinator is not None:
                if gen13_stop is not None:
                    await run_startup_intent(
                        intent=gen13_stop, ledger=round_ledger,
                        resources=round_coordinator.resources,
                        application_lock=application_admission_lock,
                        coordinator_lock=round_coordinator._lock, now=time.time)
                await round_coordinator.recover()
        yield
    finally:
        async with application_admission_lock:
            application_shutting_down = True
        try:
            if round_coordinator is not None and not application_maintenance:
                await drain_native_task(asyncio.create_task(round_coordinator.close()))
        finally:
            stop.set()
            try:
                if ue_task is not None:
                    await drain_native_task(ue_task)
            finally:
                ue_controller.release()
                round_coordinator = None
                application_shutting_down = False
                application_maintenance = False
        for task in list(service.tasks):
            task.cancel()
        if service.tasks:
            await asyncio.gather(*service.tasks, return_exceptions=True)


async def drain_native_task(task):
    """Keep the process fence until thread-backed work has actually returned."""
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            continue
    return task.result()


routes = [
    Route("/api/onprem/bootstrap", city_bootstrap_status, methods=["GET"]),
    Route("/api/onprem/bootstrap/start", city_bootstrap_start, methods=["POST"]),
    Route("/api/onprem/scenario-rounds/current", scenario_round_current, methods=["GET"]),
    Route("/api/onprem/scenario-rounds", scenario_round_start, methods=["POST"]),
    Route("/api/onprem/scenario-rounds/{round_id:str}/cancel", scenario_round_cancel, methods=["POST"]),
    Route("/api/onprem/ue", ue_status, methods=["GET"]),
    Route("/api/onprem/ue/status", ue_status, methods=["GET"]),
    Route("/api/onprem/ue", ue_desired, methods=["POST"]),
    Route("/health", health, methods=["GET"]),
    Route("/api/runtime/status", runtime_status, methods=["GET"]),
    Route("/api/scenario/trigger", trigger, methods=["POST"]),
    Route("/events/trigger", trigger, methods=["POST"]),
    Route("/events/status/{execution_id:str}/traffic-rendered", traffic_rendered, methods=["POST"]),
    Route("/events/status/{execution_id:str}", execution_status, methods=["GET"]),
    Route("/events/reset", reset, methods=["POST"]),
    Route("/events/reset/{reset_id:str}", reset_status, methods=["GET"]),
    Route("/network/slices", slices, methods=["GET"]),
    Route("/metrics/current", metrics, methods=["GET"]),
    Route("/free5gc/status", free5gc, methods=["GET"]),
    Route("/api/onprem/daily-observation", daily_native_observation, methods=["GET"]),
    Route("/api/onprem/daily-trend", daily_trend, methods=["POST"]),
    WebSocketRoute("/ws", websocket_endpoint),
]

app = Starlette(debug=False, routes=routes, lifespan=lifespan)
origins = [item.strip() for item in os.environ.get(
    "CITYVERSE_CORS_ORIGINS",
    "http://localhost:5173,http://127.0.0.1:5173",
).split(",") if item.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=[
        "Authorization",
        "Content-Type",
        "X-CityVerse-Session-Id",
        "X-Session-Id",
    ],
)


def main() -> None:
    try:
        import uvicorn
    except ImportError:
        raise SystemExit("uvicorn is required; install backend/onprem/requirements.txt") from None
    host = os.environ.get("CITYVERSE_HOST", "127.0.0.1")
    port = int(os.environ.get("CITYVERSE_PORT", "8000"))
    uvicorn.run(app, host=host, port=port, log_level="info")


if __name__ == "__main__":
    main()
