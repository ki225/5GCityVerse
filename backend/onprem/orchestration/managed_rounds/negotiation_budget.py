"""One tool and token ledger for all agents, iterations and transport retries in a round."""
import json

from backend.onprem.core import agent_gateway
from backend.onprem.orchestration.managed_rounds.negotiation import NegotiationFailed


class RoundBudget:
    def __init__(self, record, tokens, calls, rounds):
        self.tokens, self.calls, self.rounds = tokens, calls, rounds
        self.ledger = record["budget"] = dict(tokenLimit=tokens, toolCallLimit=calls, toolRoundLimit=rounds,
                                               reviewReserveTokens=tokens // 4, spentTokens=0, toolCalls=0, toolRounds=0,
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
        # Protect at least one measured review turn while allowing an exact fit on a small budget.
        if remaining <= 0 or available < self.cost * (len(self.pending) + bool(reserve)):
            self.pending.pop(agent, None)
            raise NegotiationFailed(phase, "token_budget")
        # A last answer is still needed after a tool call. Never budget on unreported future usage alone.
        return remaining > (1 + len(self.pending)) * self.cost

    def allowance(self, agent, phase, call_tool):
        """Callbacks share atomic synchronous counters. No lock is held across model I/O."""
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
