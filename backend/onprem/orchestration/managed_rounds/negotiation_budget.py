"""Track the shared negotiation budget."""
import asyncio
import json
import logging
import time

import httpx
from decimal import Decimal

from backend.onprem.core import agent_gateway
from backend.onprem.core.decision_settings import ITERATION_DEFAULTS
from backend.onprem.orchestration.managed_rounds.negotiation import NegotiationFailed


class RoundBudget:
    def __init__(self, record, tokens, calls, rounds, reserve_ratio=ITERATION_DEFAULTS["reviewReserveRatio"]):
        self.tokens, self.calls, self.rounds = tokens, calls, rounds
        reserve = int(tokens * Decimal(str(reserve_ratio)))
        self.ledger = record["budget"] = dict(tokenLimit=tokens, toolCallLimit=calls, toolRoundLimit=rounds,
                                               reviewReserveTokens=reserve, spentTokens=0, toolCalls=0, toolRounds=0,
                                               duplicateQueries=0, cacheHits=0, refusedTools=0)
        self.pending = {}
        self.cost = 0
        self.seen = set()

    def settle(self, agent, usage, requests):
        self.pending.pop(agent, None)
        if usage:
            spent = usage.get("input_tokens", 0) + usage.get("output_tokens", 0)
            self.ledger["spentTokens"] += spent
            self.cost = max(self.cost, spent // max(1, requests or 0))

    def check(self, agent, phase, usage):
        previous = self.pending.get(agent, 0)
        self.pending[agent] = sum(usage.values())
        self.cost = max(self.cost, self.pending[agent] - previous)
        reserve = 0 if "review" in phase else self.ledger["reviewReserveTokens"]
        available = self.tokens - self.ledger["spentTokens"] - sum(self.pending.values())
        remaining = available - reserve
        if remaining <= 0 or available < self.cost * (len(self.pending) + bool(reserve)):
            self.pending.pop(agent, None)
            raise NegotiationFailed(phase, "token_budget")
        return remaining > (1 + len(self.pending)) * self.cost

    def allowance(self, agent, phase, call_tool):
        keep = 0 if "review" in phase else 1
        repeated, in_round, cached = False, False, False

        def available():
            return (not repeated and self.ledger["toolCalls"] < self.calls - keep
                    and (in_round or self.ledger["toolRounds"] < self.rounds - keep))

        def before_request(usage):
            nonlocal in_round
            in_round = False
            return self.check(agent, phase, usage) and not cached and available()

        def tool(name, args):
            nonlocal repeated, in_round, cached
            key = agent, phase, name, json.dumps(args, sort_keys=True)
            with agent_gateway.join("tool", name) as gate:
                if key in self.seen:
                    repeated = True
                    self.ledger["duplicateQueries"] += 1
                if not available():
                    self.ledger["refusedTools"] += 1
                    gate.settle("denied", "call_limit")
                    return dict(error="call_limit")
                self.seen.add(key)
                if not in_round:
                    self.ledger["toolRounds"] += 1
                    in_round = True
                self.ledger["toolCalls"] += 1
                result = call_tool(name, args)
                if gate.outcome == "cache_hit":
                    cached = True
                    self.ledger["cacheHits"] += 1
                return result

        return before_request, tool


LOG = logging.getLogger("uvicorn.error.scenario_ai")
MODEL_RETRY_BACKOFF_SECONDS = (2, 4, 8)


def retryable_model_error(error):
    if isinstance(error, (httpx.ConnectError, httpx.ConnectTimeout, httpx.ReadTimeout)):
        return True
    status = getattr(error, "http_status", None)
    return isinstance(status, int) and (status == 429 or 500 <= status <= 599)


async def request_with_retry(call, deadline, attempts, label):
    attempts["count"] = 0
    while True:
        attempts["count"] += 1
        try:
            return await call()
        except Exception as error:
            retry = attempts["count"] - 1
            if not retryable_model_error(error) or retry >= len(MODEL_RETRY_BACKOFF_SECONDS):
                raise
            pause = MODEL_RETRY_BACKOFF_SECONDS[retry]
            if deadline is not None and asyncio.get_running_loop().time() + pause >= deadline.when():
                raise
            LOG.warning("scenario_model_retry %s attempt=%s error=%s status=%s wait=%ss", label, attempts["count"],
                        type(error).__name__, getattr(error, "http_status", None), pause)
            await asyncio.sleep(pause)


class ModelSession:
    """Share the same tool limits and retry accounting between live and replayed decisions."""
    def __init__(self, client, deadline, budget):
        self.client, self.deadline, self.budget = client, deadline, budget
        self.attempts = []

    async def ask(self, agent, phase, prompt, instructions, name, schema, tools, call_tool):
        if self.client is None:
            from backend.onprem.agents.model.model_client import OpenAIClient
            self.client = OpenAIClient.from_env()
        budget_phase = "self_review" if agent == "single" and phase == "revise" else phase
        check, tool = self.budget.allowance(agent, budget_phase, call_tool)
        attempts = []

        async def send():
            check({})
            started = time.monotonic()
            try:
                answer, meta = await self.client.structured_with_tools(
                    prompt, instructions, name=name, schema=schema, tools=tools, call_tool=tool,
                    max_tool_rounds=self.budget.rounds, max_tool_calls=self.budget.calls, before_request=check)
            except (asyncio.CancelledError, Exception) as exc:
                error, meta = type(exc).__name__, vars(exc)
                raise
            else:
                error = None
                return answer, meta
            finally:
                usage, requests = meta.get("usage"), meta.get("requests") or 0
                self.budget.settle(agent, usage, requests)
                row = dict(agent=agent, phase=phase, attempt=len(attempts) + 1, error=error, usage=usage,
                           usageIncomplete=bool(meta.get("usage_incomplete")), requests=requests,
                           reportedModel=meta.get("reported_model"), seconds=round(time.monotonic() - started, 6))
                attempts.append(row)
                self.attempts.append(row)

        try:
            answer, meta = await request_with_retry(send, self.deadline, {}, name)
        except BaseException as exc:
            exc.attempts = attempts
            raise
        return answer, dict(meta, attempts=attempts, model=self.client.model)
