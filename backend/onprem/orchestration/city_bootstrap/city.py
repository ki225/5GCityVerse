from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
from datetime import datetime, timezone
from typing import Any

from backend.onprem.agents.model.model_client import ALLOWED_MODEL, OpenAIClient, OpenAIError
from backend.onprem.domain.evidence.measurements import daily_observation_summary


class CityService:
    def __init__(self, context):
        self.context = context
        self._ai_verified_status = None
        self._clock = time.time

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

    async def daily_native_observation(self, status=None):
        from backend.onprem.core.settings import SLICES
        status = status if status is not None else await asyncio.to_thread(self.context.network_queries.observed_status)
        slices = {name: dict(ueCount=sum(r['slice'] == name and r['registered'] for r in status['perUe']),
                             pduEstablished=status['slices'][name]['pduEstablished'], n6Verified=None)
                  for name in SLICES}
        value = dict(schemaVersion='cityverse.daily-native-observation/v1', source='kube-cache-and-registration',
            available=status['observedAt'] is not None, reason=None if status['observedAt'] else 'no_registration_sample',
            observedAt=status['observedAt'], generation=status['generation'], evidenceTrust='lower-trust-native',
            criticalOperationEligible=False, strongBinding=False, independentNgapProvenance=False,
            mutationsPerformed=False, ues=[r for r in status['perUe'] if r['registered']], slices=slices)
        value['snapshotId'] = self._daily_snapshot_id(value)
        return value

    async def daily_trend(self) -> dict[str, Any]:
        observation = await self.daily_native_observation()
        input_summary = daily_observation_summary(observation)
        try:
            client = OpenAIClient.from_env()
            client.max_output_tokens = min(client.max_output_tokens, 512)
            client.reasoning_effort = "low"
            prompt = (
                "In at most 80 words, describe city-wide network trends and safe monitoring priorities from this completed native snapshot. "
                "Do not identify individual UEs, authorize UE-specific operations, or claim any mutation occurred. "
                "The n6Observed field indicates that the N6 observation path is present; it does not prove active UE traffic. "
                "Only claim UE traffic when measured UE packet or receiver counters are supplied; this summary contains no such counters. "
                "When receiver measurements are absent, describe traffic as unknown. Facts:\n"
                + json.dumps(input_summary, ensure_ascii=False, allow_nan=False)
            )
            generated = await asyncio.to_thread(client.generate_text, prompt, self.system_instruction())
        except OpenAIError as exc:
            self._ai_verified_status = "authentication_failed" if "HTTP 401" in str(exc) else "unavailable"
            raise
        self._ai_verified_status = "available"
        summary = input_summary
        generated_at = datetime.fromtimestamp(self._clock(), timezone.utc).isoformat().replace("+00:00", "Z")
        return {"snapshotId": summary["snapshotId"], "observedAt": summary["observedAt"],
                "generation": summary["generation"],
                "source": summary["source"], "availability": summary["availability"],
                "evidenceTrust": summary["evidenceTrust"], "criticalOperationEligible": False,
                "strongBinding": False, "summary": summary, "trend": generated.strip(),
                "ai": {"provider": "openai", "model": client.model, "status": "success",
                       "generatedAt": generated_at, "inputSnapshotId": input_summary["snapshotId"]}}


    @staticmethod
    def system_instruction() -> str:
        return (
            "You are a careful 5G network slicing planner. Write in Traditional Chinese (Taiwan). "
            "The supplied runtime facts are authoritative observations from a local Kubernetes/free5GC lab. "
            "Describe verified bearer traffic as observed, but never claim a QER or policy was applied. "
            "Label network policy changes as proposed. Keep the answer under 180 words. "
            "Return plain text, not JSON or Markdown."
        )
