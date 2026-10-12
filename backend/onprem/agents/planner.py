"""Aggregate-only model planner."""
from __future__ import annotations

import json
import urllib.request

from backend.onprem.agents.contracts import AgentLoopBlocked


class PlannerAgent:
    """One strict model tool call per cycle; its view has no SUPIs."""

    def __init__(self, client):
        self.client = client

    def plan(self, view: dict) -> dict:
        if getattr(self.client, "model", None) != "gpt-5.5":
            raise AgentLoopBlocked("Commissioned planner model is unavailable")
        choices = [row["id"] for row in view["candidates"]]
        if not 1 <= len(choices) <= 16 or len(set(choices)) != len(choices):
            raise AgentLoopBlocked("Planner candidate set is unavailable or unbounded")
        schema = {"type": "object", "additionalProperties": False,
                  "properties": {"candidateId": {"anyOf": [{"type": "string", "enum": choices},
                                                              {"type": "null"}]},
                                 "rationale": {"type": "string"}},
                  "required": ["candidateId", "rationale"]}
        payload = {"model": self.client.model, "store": False,
                   "max_output_tokens": self.client.max_output_tokens,
                   "parallel_tool_calls": False,
                   "instructions": "Choose one commissioned candidate or null. Use only supplied aggregate facts. "
                                   "Never invent identities, actions or effects.",
                   "input": json.dumps(view, sort_keys=True, allow_nan=False),
                   "tools": [{"type": "function", "name": "propose_adaptive_policy",
                              "strict": True, "parameters": schema}],
                   "tool_choice": {"type": "function", "name": "propose_adaptive_policy"}}
        request = urllib.request.Request(
            self.client.API_URL, data=json.dumps(payload).encode(),
            headers={"Authorization": "Bearer " + self.client._api_key,
                     "Content-Type": "application/json"}, method="POST")
        raw = self.client._send_with_retry(request)
        try:
            body = json.loads(raw)
            calls = [item for item in body["output"] if item.get("type") == "function_call"]
            if (body["status"] != "completed" or len(calls) != 1
                    or calls[0].get("name") != "propose_adaptive_policy"
                    or not isinstance(body.get("id"), str) or not body["id"]):
                raise ValueError
            decision = json.loads(calls[0]["arguments"])
        except (KeyError, TypeError, ValueError, AttributeError):
            raise AgentLoopBlocked("Planner returned no complete policy tool call") from None
        if (not isinstance(decision, dict) or set(decision) != {"candidateId", "rationale"}
                or (decision["candidateId"] is not None and
                    decision["candidateId"] not in {row["id"] for row in view["candidates"]})
                or not isinstance(decision["rationale"], str)
                or not 1 <= len(decision["rationale"]) <= 1000):
            raise AgentLoopBlocked("Planner selected an uncommissioned action")
        return {**decision, "responseId": body["id"]}
