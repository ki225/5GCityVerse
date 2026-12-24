"""Experiment-only decision makers. Nothing in this module owns an actuator or a live policy."""
import asyncio
import json
import time
from copy import deepcopy

from backend.onprem.agents.roles import DOMAIN_OF, PROPOSERS, ROLES, Role
from backend.onprem.agents.roles.base import MAX_PROPOSALS, brief_schema, proposal_schema, valid_decision
from backend.onprem.agents.tools import evidence, round_tools
from backend.onprem.core import agent_gateway
from backend.onprem.domain.city.priority import rank
from backend.onprem.orchestration.managed_rounds import negotiation as protocol
from backend.onprem.orchestration.managed_rounds import negotiation_audit, negotiation_recheck
from backend.onprem.orchestration.managed_rounds.direct_decision import request_with_retry
from backend.onprem.orchestration.managed_rounds.negotiation_budget import RoundBudget
from backend.onprem.orchestration.managed_rounds.negotiation_conflicts import conflicts
from backend.onprem.orchestration.managed_rounds.selection import assess

# Local to the replay process. Proposer views still suppress positions and subscriber identifiers.
SINGLE = Role(name="single", goal="Resolve sustained target misses across both radio and core while preserving met targets.",
              tools=tuple(dict.fromkeys(name for role in ROLES.values() for name in role.tools)),
              proposal_kinds=tuple(DOMAIN_OF), phases={
                  "propose": "Identify measured issues, protected UEs and candidate IDs. Rank up to two per domain.",
                  "revise": "Self-check the first draft against evidence and protected paths. Keep, replace or withdraw it."})


class Session:
    def __init__(self, view, client, limits, deadline):
        self.view, self.client, self.deadline = view, client, deadline
        self.record = protocol.new_record(view)
        self.budget = RoundBudget(self.record, limits["tokens"], limits["calls"], limits["rounds"])
        self.attempts, self.cache = [], {}

    async def ask(self, agent, phase, prompt, instructions, name, schema, tools, call_tool):
        """Use the deployed adapter, gateway, shared caps and transport retry schedule even on a mock transport."""
        budget_phase = "self_review" if agent == SINGLE.name and phase == "revise" else phase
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

    async def consult(self, role, phase, body, schema, facts):
        names = role.tools_for(phase)

        def read(name, args):
            with agent_gateway.join("tool", name) as gate:
                if name not in names:
                    gate.settle("denied", "not_authorized")
                    return dict(error="not_authorized")
                shared = name in ("get_round_overview", "get_cell_load", "get_notes")
                key = (None if shared else role.name, name, json.dumps(args, sort_keys=True))
                gate.note(snapshotVersion=self.view.version, capturedAt=self.view.captured_at)
                if key in self.cache:
                    result, origin = self.cache[key]
                    gate.settle("cache_hit", sourceCallId=origin)
                    return deepcopy(result)
                result = round_tools.call_tool(self.view, role, name, args, dict(facts=facts))
                if role is SINGLE and name == "get_access_options":
                    for access in result.get("demands", {}).values():
                        access["options"] = [{k: row[k] for k in round_tools.RAN_OPTION_KEYS if k in row}
                                             for row in access.get("options", ())]
                if not result.get("error"):
                    self.cache[key] = deepcopy(result), gate.id
                return result

        prompt = dict(body, roundId=self.view.round_id, snapshotVersion=self.view.version, capturedAt=self.view.captured_at)
        with agent_gateway.call("agent", f"{role.name}.{phase}", roundId=self.view.round_id, agent=role.name, phase=phase) as gate:
            gate.note(snapshotVersion=self.view.version, capturedAt=self.view.captured_at, model=self.client.model)
            answer, _ = await self.ask(role.name, phase, json.dumps(round_tools.opaque(prompt), ensure_ascii=False, separators=(",", ":")),
                                       role.instructions(phase), f"negotiation_{role.name}_{phase}", schema,
                                       round_tools.tool_specs(role, names), read)
            if not valid_decision(answer, schema):
                raise protocol.NegotiationFailed(phase, "invalid_decision")
            return answer

    async def prepare(self):
        view = self.view
        self.by_id = {c["id"]: c for c in view.candidates}
        own = {a: protocol.domain_candidates(view.candidates, a) for a in PROPOSERS}
        self.facts, excluded = protocol.assess_candidates(view, own)
        self.record["ruleExclusions"] = excluded
        await negotiation_recheck.reconcile(view, self.by_id, self.facts, excluded, self.record, None, protocol.together)
        self.gaps = evidence.service_gaps(view)
        with agent_gateway.span("round_overview", roundId=view.round_id):
            self.overview = round_tools.get_round_overview(view, {}, {})

    def proposals(self, ids):
        result = {a: [] for a in PROPOSERS}
        for cid in dict.fromkeys(ids):
            candidate = self.by_id[cid]
            agent = DOMAIN_OF[candidate["kind"]]
            if len(result[agent]) >= MAX_PROPOSALS:
                raise protocol.NegotiationFailed("propose", "domain_limit")
            result[agent].append(evidence.proposal(self.view, candidate, self.facts[cid]))
        return result

    def choose(self, brief, proposals):
        view = self.view
        priorities = {ue: rank(row.get("priority")) for ue, row in self.overview["ues"].items()}
        reviews = {}
        for agent, items in proposals.items():
            for item in items:
                cid = item["candidateId"]
                evidence_rows = [evidence.reading(view, agent, k, v) for k, v in self.facts[cid].items()]
                for eid, row in zip(item["evidenceIds"], evidence_rows):
                    self.record["evidence"][eid] = row
                scope = item["affectedUeIds"] + item["beneficiaryUeIds"]
                for index, issue in enumerate(brief["issues"]):
                    if issue["ueId"] in scope:
                        eid = f"{view.version}:service:gap:{index}"
                        self.record["evidence"][eid] = evidence.reading(view, "service", "targetGap", issue)
                        item["evidenceIds"].append(eid)
                item["expiresAt"] = min(self.record["evidence"][eid]["expiresAt"] for eid in item["evidenceIds"])
                reviews[cid] = (dict(verdict="accept", reviewed=False) if time.time() < item["expiresAt"]
                                else dict(verdict="object", reviewed=False, reason="evidence_expired"))
        with agent_gateway.span("arbitrate", roundId=view.round_id):
            cid, reason, ranking = protocol.arbitrate(brief, proposals, reviews, self.by_id, priorities)
        self.record.update(brief=brief, proposals=proposals, reviews=reviews,
                           arbitration=dict(candidateId=cid, reason=reason, ranking=ranking))
        negotiation_audit.explain(self.record)
        return cid

    async def single(self):
        await self.prepare()
        view = self.view
        if not self.facts:
            return self.choose(self.gaps, self.proposals([]))
        schema = proposal_schema(ids=list(self.facts))
        schema["properties"]["proposals"]["maxItems"] = len(PROPOSERS) * MAX_PROPOSALS
        fields = brief_schema(ue_ids=view.ue_ids())["properties"]
        schema["properties"].update(fields)
        schema["required"] = list(schema["properties"])
        options = [dict(id=cid, kind=self.by_id[cid]["kind"], ueId=self.by_id[cid].get("ueId"), evidence=rows)
                   for cid, rows in self.facts.items()]
        shortlist = [c for agent in PROPOSERS for c in [item for item in options if DOMAIN_OF[item["kind"]] == agent][:24]]
        body = dict(overview=round_tools.bounded_result(self.overview), gaps=round_tools.bounded_result(self.gaps),
                    candidates=shortlist, total=len(options))
        for phase in ("propose", "revise"):
            answer = await self.consult(SINGLE, phase, body, schema, self.facts)
            brief = evidence.service_brief(view, self.gaps, answer)
            proposed = self.proposals(p["candidateId"] for p in answer["proposals"])
            if phase == "propose":
                self.record["firstDraft"] = proposed
                # Give the self-check the same protection test on alternatives without publishing private resource paths.
                checks = {}
                for choice in shortlist:
                    cid = choice["id"]
                    scope = conflicts(view, self.proposals([cid]), self.by_id, brief["protectedUeIds"])[cid]
                    checks[cid] = dict(protectedUeIds=scope["protectedUeIds"])
                body.update(previousProposals=proposed, brief=brief, conflicts=checks)
        return self.choose(brief, proposed)

    async def rules(self):
        await self.prepare()
        pool = [c for c in self.view.candidates if c["id"] in self.facts or c["id"] == protocol.HOLD_ID]
        scores = assess(self.view.demands, pool, self.view.history, self.view.notes.get("rateBounds", {}))
        self.record["ruleRanking"] = scores["ranking"]
        draft = self.proposals(cid for cid in scores["domainOnly"].values() if cid != protocol.HOLD_ID)
        return self.choose(evidence.service_brief(self.view, self.gaps, {}), draft)

    async def domains(self):
        await self.prepare()
        if not self.facts:
            return self.choose(self.gaps, self.proposals([]))
        view = self.view
        body = dict(overview=round_tools.bounded_result(self.overview), gaps=round_tools.bounded_result(self.gaps),
                    capabilities=self.record["roleCapabilities"]["service"])
        summary = await self.consult(ROLES["service"], "brief", body, brief_schema(ue_ids=view.ue_ids()), self.facts)
        brief = evidence.service_brief(view, self.gaps, summary)
        for index, issue in enumerate(brief["issues"]):
            issue["evidenceId"] = f"{view.version}:service:gap:{index}"

        async def propose(agent):
            role = ROLES[agent]
            ids = [cid for cid in self.facts if self.by_id[cid]["kind"] in role.proposal_kinds]
            if not ids:
                return []
            choices = [dict(id=cid, kind=self.by_id[cid]["kind"], ueId=self.by_id[cid].get("ueId"), evidence=self.facts[cid])
                       for cid in ids[:24]]
            recent = [{k: row.get(k) for k in ("choice", "outcome", "improved")}
                      for row in round_tools.recent_decisions(view, role, 3)]
            prompt = dict(brief=round_tools.bounded_result(brief), candidates=choices, total=len(ids), recent=recent,
                          capabilities=self.record["roleCapabilities"][agent])
            try:
                answer = await self.consult(role, "propose", prompt, proposal_schema(ids=ids), self.facts)
            except agent_gateway.GatewayUnavailable:
                raise
            except Exception as error:
                self.record["abstained"][agent] = type(error).__name__
                return []
            return [p["candidateId"] for p in answer["proposals"]]

        batches = await protocol.together(*(propose(agent) for agent in PROPOSERS))
        return self.choose(brief, self.proposals(cid for batch in batches for cid in batch))

    async def decide(self, group):
        if group in ("D", "E"):
            plan = await protocol.negotiate(self.view, self.ask, self.record, review_all=group == "D")
            cid = plan["candidateId"]
        else:
            cid = await {"A": self.rules, "B": self.single, "C": self.domains}[group]()
        if self.budget.ledger["spentTokens"] > self.budget.tokens or any(
                m.get("error") == "token_budget" for m in self.record["messages"]):
            raise protocol.NegotiationFailed("negotiation", "token_budget")
        return cid
