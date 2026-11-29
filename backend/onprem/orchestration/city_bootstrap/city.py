from __future__ import annotations
from backend.onprem.domain.evidence.measurements import daily_observation_summary
from backend.onprem.storage.journals.audit import audit_rejected_daily_trend

import asyncio

from copy import deepcopy

from datetime import datetime, timezone

import hashlib

import json

import os

import re

import time

from typing import Any



from backend.onprem.core.settings import PROJECT_ROOT

from backend.onprem.core.time_codec import utc_now

from backend.onprem.storage.intents.applications import ExecutionRepository

from backend.onprem.agents.model.model_client import ALLOWED_MODEL, OpenAIClient, OpenAIError

from backend.onprem.core.errors import LocalKubernetesError

TERMINAL_STATUSES = frozenset({'AGENT_COMPLETE', 'AGENT_DEGRADED', 'AGENT_BLOCKED', 'AGENT_FAILED',
    'AGENT_CANCELLED', 'SIMULATION_COMPLETE', 'SIMULATION_DEGRADED', 'SIMULATION_BLOCKED'})

def recover_executions(records, *, clock=utc_now):
    """Apply restart policy after loading the optional UI execution cache."""
    for item in records.values():
        if item.get('status') not in TERMINAL_STATUSES:
            item.update(status='AGENT_CANCELLED', progressStage='server_restarted',
                        detail='Local server restarted before execution completed', completed_at=clock())

class CityService:
    def __init__(self, state: ExecutionRepository, runtime: Any | None = None, *, ue_controller=None, daily_observer: Any | None = None,
                 daily_observation_ttl: float = 5.0, clock=time.time, monotonic=time.monotonic) -> None:
        self.state = state
        self.ue_controller = ue_controller
        self.kubernetes = runtime
        self.publisher = None
        self.tasks: set[asyncio.Task[Any]] = set()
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
                return await asyncio.to_thread(deepcopy, cached)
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
            def seal():
                value = deepcopy(observed)
                value["snapshotId"] = self._daily_snapshot_id(value)
                return value, deepcopy(value)
            observed, self._daily_observation_cache = await asyncio.to_thread(seal)
            self._daily_observation_cached_at = self._monotonic()
            return observed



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


    async def daily_trend(self) -> dict[str, Any]:
        observation = await self.daily_native_observation(force=True)
        input_summary = daily_observation_summary(observation, now=self._clock())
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
            generated = await asyncio.to_thread(client.generate_text, prompt, self.system_instruction())
        except OpenAIError as exc:
            self._ai_verified_status = "authentication_failed" if "HTTP 401" in str(exc) else "unavailable"
            raise
        self._ai_verified_status = "available"
        try:
            self.validate_daily_trend_grounding(input_summary, generated)
        except OpenAIError:
            audit_rejected_daily_trend(input_summary, generated, project_root=PROJECT_ROOT)
            raise
        # Re-observe after model latency. Only publish against a fresh native
        # snapshot in the same generation with identical facts supplied to AI.
        current_observation = await self.daily_native_observation(force=True)
        summary = daily_observation_summary(current_observation, now=self._clock())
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



    async def broadcast(self, message: dict[str, Any], session_id: str = '') -> None:
        if self.publisher is not None:
            await self.publisher.publish(message, session_id)

    @staticmethod
    def system_instruction() -> str:
        return (
            "You are a careful 5G network slicing planner. Write in Traditional Chinese (Taiwan). "
            "The supplied runtime facts are authoritative observations from a local Kubernetes/free5GC lab. "
            "Describe verified bearer traffic as observed, but never claim a QER or policy was applied. "
            "Label network policy changes as proposed. Keep the answer under 180 words. "
            "Return plain text, not JSON or Markdown."
        )








