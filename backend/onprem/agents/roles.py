"""LLM roles with stage-specific, independently enforced tool permissions."""
from __future__ import annotations

from dataclasses import dataclass
import json
import math
from pathlib import Path
import re
import urllib.request

from backend.onprem.agents.contracts import AgentLoopBlocked


def object_schema(properties=None):
    properties = properties or {}
    return {"type": "object", "properties": properties, "required": list(properties), "additionalProperties": False}


def check_arguments(value, schema):
    """Small closed JSON schema subset used by the public tool interfaces."""
    if "anyOf" in schema:
        for option in schema["anyOf"]:
            try:
                check_arguments(value, option)
                return
            except AgentLoopBlocked:
                pass
        raise AgentLoopBlocked("tool.invalid_arguments")
    kind = schema.get("type")
    valid = {"object": type(value) is dict, "string": type(value) is str,
             "integer": type(value) is int, "number": type(value) in (int, float),
             "null": value is None, "boolean": type(value) is bool}.get(kind, False)
    if not valid or ("enum" in schema and value not in schema["enum"]):
        raise AgentLoopBlocked("tool.invalid_arguments")
    if kind == "object":
        if set(value) != set(schema["properties"]):
            raise AgentLoopBlocked("tool.invalid_arguments")
        for key, item in value.items():
            check_arguments(item, schema["properties"][key])
    if kind in {"integer", "number"} and (not math.isfinite(value)
            or value < schema.get("minimum", -math.inf) or value > schema.get("maximum", math.inf)):
        raise AgentLoopBlocked("tool.invalid_arguments")
    if kind == "string" and (len(value) > schema.get("maxLength", 256)
                             or len(value) < schema.get("minLength", 0)):
        raise AgentLoopBlocked("tool.invalid_arguments")


@dataclass(frozen=True)
class StageTool:
    name: str
    description: str
    schema: dict
    handler: object
    terminal: bool = False
    writes: bool = False

    def definition(self):
        return {"type": "function", "name": self.name, "description": self.description,
                "parameters": self.schema, "strict": True}


PHASE_ROLES = {"plan": "planner", "precheck": "validator", "apply": "executor",
               "postcheck": "validator", "restore": "executor", "restoration": "validator"}


class ResponsesToolModel:
    """Use the existing private OpenAI transport; prompts contain role views only."""

    def __init__(self, client, *, model=None):
        self.client = client
        self.model = model or client.model
        if not isinstance(self.model, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", self.model):
            raise ValueError("Invalid role model configuration")

    def complete(self, *, role, phase, messages, tools, instruction):
        payload = {"model": self.model, "store": False, "input": messages,
                   "instructions": instruction, "tools": tools, "tool_choice": "required",
                   "parallel_tool_calls": False, "max_output_tokens": self.client.max_output_tokens}
        request = urllib.request.Request(self.client.API_URL, data=json.dumps(payload).encode(),
            headers={"Authorization": "Bearer " + self.client._api_key, "Content-Type": "application/json"}, method="POST")
        try:
            raw = self.client._send_with_retry(request)
            if len(raw) > 2 * 1024 * 1024:
                raise ValueError
            body = json.loads(raw)
            if (body.get("status") != "completed" or not isinstance(body.get("id"), str)
                    or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", body["id"])):
                raise ValueError
            calls = [{"id": item["call_id"], "name": item["name"], "arguments": json.loads(item["arguments"])}
                     for item in body["output"] if item.get("type") == "function_call"]
            return {"response_id": body["id"], "calls": calls, "continuation": body["output"]}
        except Exception:
            raise AgentLoopBlocked("model.response_unavailable") from None


class RoleAgent:
    """The model selects tools. Only this dispatcher can execute permitted calls."""

    def __init__(self, role, model, *, maximum_turns=8, maximum_calls=24, audit=None):
        if role not in set(PHASE_ROLES.values()) or maximum_turns < 1 or maximum_calls < 1:
            raise ValueError("Invalid role budget")
        self.role, self.model = role, model
        self.maximum_turns, self.maximum_calls = maximum_turns, maximum_calls
        self.audit = audit or (lambda **_: None)
        self.knowledge = (Path(__file__).parent / "knowledge" / (role + ".md")).read_text(encoding="utf-8")

    def run(self, phase, view, tools):
        if PHASE_ROLES.get(phase) != self.role:
            raise AgentLoopBlocked("tool.role_phase_denied")
        registry = {tool.name: tool for tool in tools}
        if len(registry) != len(tools) or not any(tool.terminal for tool in tools):
            raise ValueError("Invalid stage tool registry")
        messages = [{"role": "user", "content": json.dumps(view, sort_keys=True, allow_nan=False)}]
        used = 0
        for _ in range(self.maximum_turns):
            response = self.model.complete(role=self.role, phase=phase, messages=messages,
                tools=[tool.definition() for tool in tools], instruction=self.knowledge + "\nCurrent phase: " + phase)
            calls, response_id = response.get("calls"), response.get("response_id")
            if (not isinstance(calls, list) or not calls or len(calls) > self.maximum_calls - used
                    or not isinstance(response_id, str) or not response_id):
                raise AgentLoopBlocked("model.tool_call_required")
            # Validate the ENTIRE batch before any side effect, including hidden
            # stage/role injection and a second write in the same model response.
            ids = set()
            for call in calls:
                if (not isinstance(call, dict) or set(call) != {"id", "name", "arguments"}
                        or not isinstance(call["id"], str) or not call["id"] or call["id"] in ids
                        or call.get("name") not in registry):
                    raise AgentLoopBlocked("tool.not_allowed")
                ids.add(call["id"])
                check_arguments(call["arguments"], registry[call["name"]].schema)
            if len(calls) > 1 and any(registry[c["name"]].writes or registry[c["name"]].terminal for c in calls):
                raise AgentLoopBlocked("tool.serial_stage_required")
            messages.extend(response.get("continuation") or [
                {"type": "function_call", "call_id": c["id"], "name": c["name"], "arguments": json.dumps(c["arguments"])} for c in calls])
            for call in calls:
                tool = registry[call["name"]]
                used += 1
                metadata = {"role": self.role, "phase": phase, "tool": tool.name, "response_id": response_id,
                            "model": getattr(self.model, "model", "configured-model")}
                self.audit(**metadata, status="started")
                try:
                    result = tool.handler(**call["arguments"])
                except Exception:
                    self.audit(**metadata, status="failed")
                    raise
                self.audit(**metadata, status="completed")
                if tool.terminal:
                    return {"result": result, "response_id": response_id}
                messages.append({"type": "function_call_output", "call_id": call["id"],
                                 "output": json.dumps(result, sort_keys=True, allow_nan=False)})
        raise AgentLoopBlocked("model.stage_budget_exhausted")
