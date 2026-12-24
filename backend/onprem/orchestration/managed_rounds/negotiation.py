"""Multi-agent negotiation of one decision round (decisionPolicy "negotiate").

Three model agents with different goals, tools and levers read the same RoundView through read tools (agents/tools/round_tools.py):
- service: owns the UEs' requirements. It writes the round's brief (which UEs miss which targets, how badly) and reviews
  material risks and disputes; it cannot propose a change itself.
- ran: proposes from the radio candidates (reattach_ue, deploy_gnb).
- core: proposes QoS, placement, session, UPF and stateless NF changes.

Protocol (brief-propose-review-revise-arbitrate/v2), bounded: brief -> proposals (ran and core at once, up to
MAX_PROPOSALS each) -> review -> one revision by an agent whose proposals were all objected to -> review of the revised
proposals -> deterministic arbitration. Agents only name candidate ids built by action_candidates and cannot execute
anything; the arbiter, not a model, picks the one change: the accepted proposal that addresses the most severe issue in the
brief, then beneficiary priority, then the least disruptive kind, then the proposing agent's own ranking, then agent order and id. A proposal the
reviewer leaves out counts as objected to. No accepted proposal means hold.

negotiate() fills the round record (the verbatim transcript) as it goes, so a timeout or a failure still leaves what was done.
"""
import asyncio
from copy import deepcopy
import json
import logging
import time

from backend.onprem.domain.city.priority import rank as priority_rank
from backend.onprem.agents.roles import DOMAIN_OF, PROPOSERS, ROLES
from backend.onprem.agents.roles.base import MAX_PROPOSALS, valid_decision
from backend.onprem.agents.tools import evidence, round_tools
from backend.onprem.core import agent_gateway
from backend.onprem.orchestration.managed_rounds import negotiation_audit, negotiation_recheck, negotiation_review
from backend.onprem.orchestration.managed_rounds.action_candidates import HOLD_ID, MIN_RTT_GAIN, OVERLOAD
from backend.onprem.orchestration.managed_rounds.negotiation_conflicts import conflicts, low_risk

LOG = logging.getLogger("uvicorn.error.scenario_ai")

PROTOCOL = "brief-propose-review-revise-arbitrate/v2"
SEVERITY = {"critical": 3, "major": 2, "minor": 1}
# Lower is less disruptive: no traffic pause first, then one demand's pause, then a UE re-attach, then new workloads.
DISRUPTION = {"update_qos": 0, "start_service_flows": 0, "place_application": 1, "reestablish_sessions": 1,
              "steer_session": 2, "reattach_ue": 2, "scale_nf": 3, "deploy_gnb": 3, "deploy_upf": 3, "drain_upf": 3}


def disruption(candidate):
    """Sort key of how disruptive a candidate is. A restrict update_qos caps another UE's rate (no pause): between no change
    and a re-attach."""
    if (candidate.get("params") or {}).get("restrict"):
        return 1
    return DISRUPTION.get(candidate["kind"], 9)


def relief_of(candidate, severity, priorities):
    """Keep severity and priority paired for each UE that can benefit."""
    def score(ue):
        return severity.get(ue, 0), priorities.get(ue, 0)

    kind = candidate["kind"]
    expected = candidate.get("expected") if isinstance(candidate.get("expected"), dict) else {}
    if kind == "scale_nf" or (kind == "drain_upf" and expected.get("sessions") == 0):
        return 0, 0
    if (candidate.get("params") or {}).get("restrict") or kind == "deploy_upf":
        key = "beneficiaries" if kind == "deploy_upf" else "protects"
        return max((score(p.get("ueId")) for p in expected.get(key) or [] if isinstance(p, dict)), default=(0, 0))
    ue = candidate.get("ueId")
    return score(ue) if ue else (max(severity.values(), default=0), 0)


class NegotiationFailed(Exception):
    """The negotiation cannot go on (the brief failed); the round holds."""

    def __init__(self, phase, code):
        super().__init__(f"negotiation failed at {phase}: {code}")
        self.phase, self.code = phase, code


# Review text can repeat a user's position. Pass only structured decisions to proposers.
OBJECTION_FIELDS = ("candidateId", "verdict", "affectedUe", "metric", "reasonCode", "condition", "evidenceId", "reviewed")


def _only(rows, keys):
    return [{k: row[k] for k in keys if k in row} for row in rows]


def domain_candidates(pool, domain):
    return [c for c in pool if DOMAIN_OF.get(c["kind"]) == domain]


def _rule_exclusion(view, candidate, facts):
    if not facts:
        return "insufficient_evidence"
    kind = candidate["kind"]
    if kind == "reattach_ue":
        move = facts["access"]
        current, moved = move["utilizationNow"], move["utilizationIfMoved"]
        if moved > OVERLOAD:
            return "destination_overloaded"
        # Both ratios use offered load / capacity. A measured ratio cannot replace either side.
        misses = {metric for d in view.demands.values() if d.get("ueId") == candidate["ueId"]
                  and (d.get("roundVerdict") or {}).get("state") == "not_met"
                  for metric in d["roundVerdict"].get("failedMetrics") or ()}
        if moved < current and (misses != {"rtt_p95"} or current > OVERLOAD
                                or (candidate.get("expected") or {}).get("bottleneckNow") == "congested"):
            return
        before, after = move["modelRttMsNow"], move["modelRttMs"]
        if (moved <= current and "rtt_p95" in misses and evidence.number(before) and before > 0 and evidence.number(after)
                and 0 <= after <= before * (1 - MIN_RTT_GAIN) and move.get("bottleneck") != "congested"):
            return
        return "no_improvement_with_interruption"
    if kind == "place_application":
        path = facts["sessionPath"]
        before, after = path.get("modelRttMsNow"), path.get("modelRttMs")
        if not evidence.number(before) or not evidence.number(after):
            return "insufficient_evidence"
        if before <= 0 or after < 0 or after > before * (1 - MIN_RTT_GAIN):
            return "no_improvement_with_interruption"


def assess_candidates(view, own):
    """Only comparable snapshot evidence can establish a gain. Preserve exclusions alongside the decision."""
    facts, excluded = {}, {}
    for agent, candidates in own.items():
        collect = evidence.radio_facts if agent == "ran" else evidence.core_facts
        for candidate in candidates:
            cid = candidate["id"]
            rows = collect(view, candidate)
            code = _rule_exclusion(view, candidate, rows)
            if code:
                excluded[cid] = dict(agent=agent, reason=code)
            else:
                facts[cid] = rows
    return facts, excluded


def clean_proposals(answer, allowed, exclude=()):
    """The answer's proposals restricted to `allowed` ids, without duplicates, `exclude`d ids or hold, at most MAX_PROPOSALS."""
    seen, result = set(exclude), []
    for p in (answer or {}).get("proposals") or []:
        cid = p.get("candidateId")
        if isinstance(cid, str) and cid in allowed and cid not in seen and cid != HOLD_ID:
            seen.add(cid)
            result.append(dict(p))
    return result[:MAX_PROPOSALS]


def alternatives(candidates, previous):
    """A renamed copy of a rejected operation is not a revision. Evidence is frozen until the next round."""
    def operation(candidate):
        return candidate["kind"], candidate.get("ueId"), json.dumps(candidate["params"], sort_keys=True)

    tried = {operation(c) for c in previous}
    return [c for c in candidates if operation(c) not in tried]


def arbitrate(brief, proposals, reviews, by_id, priorities=None):
    """(candidateId, reason, ranking): the deterministic choice among the accepted proposals; H when none is accepted.

    proposals = {agent: [proposal]} in the agent's own order; reviews = {candidateId: review}. A proposal without an
    accept review does not compete. ranking lists the accepted ones, the chosen first, with their sort keys."""
    severity = {}
    for issue in (brief or {}).get("issues") or []:
        ue = issue.get("ueId")
        severity[ue] = max(severity.get(ue, 0), SEVERITY.get(issue.get("severity"), 0))
    ranked, count = [], 0
    for agent in PROPOSERS:
        for rank, p in enumerate(proposals.get(agent) or []):
            count += 1
            cid = p["candidateId"]
            if (reviews.get(cid) or {}).get("verdict") != "accept" or cid not in by_id:
                continue
            c = by_id[cid]
            if "beneficiaryUeIds" in p:
                relief, priority = max(((severity.get(ue, 0), (priorities or {}).get(ue, 0))
                                        for ue in p["beneficiaryUeIds"]), default=(0, 0))
            else:  # Legacy proposals predate explicit beneficiary scope.
                relief, priority = relief_of(c, severity, priorities or {})
            ranked.append(dict(candidateId=cid, agent=agent, kind=c["kind"], ueId=c.get("ueId"), severity=relief,
                               priority=priority, disruption=disruption(c), rank=rank))
    if not ranked:
        why = "沒有任何提案" if not count else "沒有被服務代理接受的提案"
        return HOLD_ID, f"仲裁:{why},維持現狀。", []
    ranked.sort(key=negotiation_audit.order_key)
    best = ranked[0]
    reason = (f"仲裁:採用 {best['agent']} 代理的提案 {best['candidateId']}({best['kind']},對象 {best['ueId'] or '全域'});"
              f"它處理的問題嚴重度為 {best['severity']}(依嚴重度、受益 UE 優先級、干擾程度與代理排序)"
              + (f",共 {len(ranked)} 個被接受的提案。" if len(ranked) > 1 else "。"))
    return best["candidateId"], reason, ranked


def new_record(view):
    own = {agent: [c["id"] for c in domain_candidates(view.candidates, agent)] for agent in PROPOSERS}
    return dict(protocol=PROTOCOL, startedAt=time.time(), candidatesByAgent=own, messages=[], proposals={a: [] for a in PROPOSERS},
                roleCapabilities={k: role.capabilities(view.captured_at) for k, role in ROLES.items()},
                reviews={}, revisions={}, abstained={}, abstentions={}, evidence={}, arbitration=None, totals=None)


def abstain(record, agent, phase, code, detail=None):
    record["abstained"][agent] = detail or code
    record["abstentions"][agent] = dict(phase=phase, code=code, snapshotVersion=record["snapshot"]["snapshotVersion"])


def abstention_reason(answer, message, candidate_ids, facts):
    error = message.get("error")
    if error in ("token_budget", "tool_budget", "TimeoutError") or any(
            row.get("error") == "call_limit" for row in message.get("toolCalls", ())):
        return "budget_exhausted"
    if error in ("not_authorized", "forbidden", "PermissionError"):
        return "no_authority"
    if error in ("invalid_decision", "SchemaMismatch"):
        return "invalid_proposal"
    if error or not answer:
        return "agent_failure"
    if not any(facts.get(cid) for cid in candidate_ids):
        return "insufficient_evidence"
    if answer.get("proposals"):
        return "invalid_proposal"
    return "no_improvement" if answer.get("abstainReason") == "no_improvement" else "insufficient_evidence"


def finalize(record):
    """Fill totals from the messages; safe to call again and on a partial record."""
    messages = record["messages"]
    if record.get("arbitration"):
        record["contributions"] = negotiation_audit.contributions(record)
    record["totals"] = dict(
        # Every attempt counts, failed and retried ones too (a message's usage / requests are the sum over its attempts).
        modelCalls=sum(m.get("requests") or 0 for m in messages),
        attemptsWithoutUsage=sum(1 for m in messages for a in m.get("attempts") or []
                                 if a.get("usage") is None or a.get("usageIncomplete")),
        toolCalls=sum(len(m.get("toolCalls") or []) for m in messages),
        inputTokens=sum((m.get("usage") or {}).get("input_tokens", 0) for m in messages),
        outputTokens=sum((m.get("usage") or {}).get("output_tokens", 0) for m in messages),
        seconds=round(time.time() - record["startedAt"], 3))
    return record


def _code(error):
    return str(getattr(error, "code", None) or type(error).__name__)[:80]


def _attempt_usage(usage):
    return None if usage is None else dict(input_tokens=(usage or {}).get("input_tokens", 0),
                                           output_tokens=(usage or {}).get("output_tokens", 0))


def _settle(message, attempts):
    """Put `attempts` on the message and make its usage / requests the sum over all of them (a null usage adds nothing)."""
    message["attempts"] = attempts
    message["requests"] = sum(a.get("requests") or 0 for a in attempts)
    message["usage"] = dict(input_tokens=sum((a.get("usage") or {}).get("input_tokens", 0) for a in attempts),
                            output_tokens=sum((a.get("usage") or {}).get("output_tokens", 0) for a in attempts))


async def together(*requests):
    tasks = [asyncio.create_task(request) for request in requests]
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        # A cancelled child does not cause gather to stop its siblings.
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    return [task.result() for task in tasks]


async def negotiate(view, ask, record, *, review_all=False, refresh=None, checkpoint=None):
    """The chosen plan dict(reason, candidateId); `record` (new_record) is filled with the transcript as it happens.

    ask(agent, phase, prompt, instructions, name, schema, tools, call_tool) -> (answer, meta) is one model call with tool use
    (OpenAIClient.structured_with_tools); meta carries model / response_id / reported_model, toolCalls, usage, requests.
    review_all is for paired offline evaluation only. It is not exposed as a decision policy."""
    by_id = {c["id"]: c for c in view.candidates}
    ue_ids = view.ue_ids()
    own = {agent: domain_candidates(view.candidates, agent) for agent in PROPOSERS}
    snapshot = record["snapshot"] = dict(snapshotVersion=view.version, capturedAt=view.captured_at)
    record["reviewPolicy"] = "full" if review_all else "conflict_driven"
    for agent, candidates in own.items():
        if not candidates:
            abstain(record, agent, "propose", "no_authority", "no candidates")
    facts, excluded = assess_candidates(view, own)
    record["ruleExclusions"] = excluded
    await negotiation_recheck.reconcile(view, by_id, facts, excluded, record, refresh, together)
    for agent, candidates in own.items():
        own[agent] = [c for c in candidates if c["id"] in facts]
        if candidates and not own[agent]:
            reasons = {excluded[c["id"]]["reason"] for c in candidates}
            code = "insufficient_evidence" if "insufficient_evidence" in reasons else "no_improvement"
            if "evidence_conflict" in reasons:
                code = "evidence_conflict"
            abstain(record, agent, "propose", code)
    if not any(own.values()):
        plan = dict(candidateId=HOLD_ID, reason="沒有符合本輪限制的調整選項，維持現狀。")
        record["arbitration"] = dict(plan, ranking=[], holdReason="no_eligible_candidate" if excluded else "no_candidates")
        if any(row["reason"] == "evidence_conflict" for row in excluded.values()):
            record["arbitration"]["holdReason"] = "evidence_conflict"
        negotiation_audit.explain(record)
        negotiation_audit.attribute(record)
        finalize(record)
        return plan
    header = dict(roundId=view.round_id, **snapshot)
    with agent_gateway.span("round_overview", roundId=view.round_id):
        overview = round_tools.get_round_overview(view, {}, {})
    cache = {}
    priorities = {ue: priority_rank(row.get("priority")) for ue, row in overview["ues"].items()}

    async def call(agent, phase, body, schema, ctx=None):
        """(answer or None, message); the message is appended to the transcript before the call so a cut-off keeps it."""
        role = ROLES[agent]
        names = role.tools_for(phase)
        message = dict(agent=agent, phase=phase, **snapshot, startedAt=time.time(), seconds=0, toolCalls=[], answer=None, model=None,
                       responseId=None, usage=dict(input_tokens=0, output_tokens=0), requests=0, error=None, attempts=[])
        record["messages"].append(message)
        opened = time.monotonic()
        # Another agent's rationale stays readable, without the addresses and subscriber identities it may quote.
        prompt = json.dumps(round_tools.opaque(dict(header, capabilities=record["roleCapabilities"][agent], **body)),
                            ensure_ascii=False, separators=(",", ":"))
        message["promptBytes"] = len(prompt.encode())
        answer = None

        def tool(name, args):
            started = time.monotonic()
            with agent_gateway.join("tool", name) as gate:
                if name not in names:  # authorized for this role and phase before the shared cache is looked at
                    result = dict(error="tool unavailable in this phase")
                    gate.settle("denied", "not_authorized")
                elif name == "list_proposed" or (name in ("explain_candidate", "list_my_candidates") and phase != "propose"):
                    # Review assignments change after each revision. Never use another phase's scope.
                    result = round_tools.call_tool(view, role, name, args, ctx)
                else:
                    gate.note(snapshotVersion=view.version, capturedAt=view.captured_at)
                    # Only answers that are the same for every role are shared; the others are cut to the caller's domain.
                    key = (None if name in ("get_round_overview", "get_cell_load", "get_notes") else agent,
                           name, json.dumps(args, sort_keys=True))
                    if key in cache:
                        result, source = cache[key]
                        result = deepcopy(result)
                        gate.settle("cache_hit", sourceCallId=source)
                    else:
                        result = round_tools.call_tool(view, role, name, args, ctx)
                        if not result.get("error"):
                            cache[key] = deepcopy(result), gate.id
            if name == "get_notes" and result.get("topic") == "standards":
                message["consultedReferences"] = [{k: r[k] for k in ("id", "document", "version", "clause")}
                                                   for r in result["references"]]
            # Visible while the next model request is in flight. The adapter supplies the final receipts.
            message["toolCalls"].append(dict(name=name, ms=round((time.monotonic()-started)*1000, 1),
                                             error=bool(result.get("error")) if isinstance(result, dict) else False))
            return result

        try:
            # Every delegation to an agent leaves here; its model turns and tool calls are children of this call.
            with agent_gateway.call("agent", f"{agent}.{phase}", roundId=view.round_id, agent=agent, phase=phase) as gate:
                gate.note(**snapshot)
                message["callId"] = gate.id
                try:
                    answer, meta = await ask(agent, phase, prompt, role.instructions(phase),
                                             f"negotiation_{agent}_{phase}", schema, round_tools.tool_specs(role, names),
                                             tool)
                    gate.note(model=meta.get("model") or gate.fields.get("model"), reportedModel=meta.get("reported_model"))
                    if not valid_decision(answer, schema):
                        gate.settle("failed", "invalid")
                        answer = None
                        message["error"] = "invalid_decision"
                except NegotiationFailed as refusal:  # the budget refused it, the agent did not fail
                    gate.settle("denied", refusal.code)
                    raise
            # Only the final try supplies full receipts. Keep earlier tries' live tool entries.
            receipts = meta.get("toolCalls") or []
            invoked = sum(t.get("error") not in ("invalid_arguments", "call_limit") for t in receipts)
            if invoked:
                del message["toolCalls"][-invoked:]
            message["toolCalls"].extend(receipts)
            message.update(answer=None if phase == "propose" else answer, model=meta.get("model") or meta.get("reported_model"),
                           responseId=meta.get("response_id"))
            # ask() lists each try in meta["attempts"]; one that does not is taken as a single successful try.
            _settle(message, list(meta.get("attempts") or [dict(
                attempt=1, error=None, usage=_attempt_usage(meta.get("usage")), requests=meta.get("requests") or 0,
                seconds=round(time.monotonic() - opened, 3))]))
        except (asyncio.CancelledError, Exception) as error:
            message["error"] = "cancelled" if isinstance(error, asyncio.CancelledError) else _code(error)
            # The tries ask() made before giving up; else one failed try with whatever usage the error carried.
            attempts = getattr(error, "attempts", None)
            _settle(message, list(attempts) if attempts is not None else [dict(
                attempt=1, error=_code(error), usage=_attempt_usage(getattr(error, "usage", None)),
                usageIncomplete=getattr(error, "usage_incomplete", False), requests=getattr(error, "requests", None) or 0,
                seconds=round(time.monotonic() - opened, 3))])
            if isinstance(error, (asyncio.CancelledError, agent_gateway.GatewayUnavailable)):  # no agent can go on: not an abstention
                raise
            answer = None
        finally:
            message["seconds"] = round(time.monotonic() - opened, 3)
            LOG.info("scenario_negotiation round=%s agent=%s phase=%s tools=%s tokens=%s seconds=%s result=%s", view.round_id,
                     agent, phase, len(message["toolCalls"]),
                     message["usage"].get("input_tokens", 0) + message["usage"].get("output_tokens", 0), message["seconds"],
                     message["error"] or "ok")
        return answer, message

    gaps = evidence.service_gaps(view)
    fast = None
    if not review_all and len(facts) == 1 and own["core"]:
        candidate = own["core"][0]
        cid = candidate["id"]
        item = evidence.proposal(view, candidate, facts[cid])
        scope = conflicts(view, {"core": [item]}, by_id, gaps["protectedUeIds"])[cid]
        if item["targetIds"] and low_risk(view, candidate, facts[cid], gaps, scope):
            fast = item
    async def save_phase(phase, candidates=()):
        """One durable marker per completed parallel group. Arbitration already persists the final transcript."""
        if checkpoint is None:
            return
        calls = [dict(role=m["agent"], callId=m.get("callId"), failed=bool(m.get("error")))
                 for m in record["messages"] if m["phase"] in (phase, "cross_" + phase)]
        if calls:
            await checkpoint(phase, dict(snapshotVersion=view.version, calls=calls,
                                         candidateIds=sorted(set(candidates))))

    answer = {}
    if not fast:
        answer, message = await call("service", "brief", dict(overview=round_tools.bounded_result(overview),
                                                             gaps=round_tools.bounded_result(gaps)),
                                     ROLES["service"].output_schema("brief", ue_ids=ue_ids))
        if answer is None:
            abstain(record, "service", "brief", abstention_reason(answer, message, (), {}), message["error"])
            raise NegotiationFailed("brief", message["error"] or "no_answer")
    brief = record["brief"] = evidence.service_brief(view, gaps, answer)
    checks = {}
    for index, issue in enumerate(brief["issues"]):
        eid = issue["evidenceId"] = f"{view.version}:service:gap:{index}"
        record["evidence"][eid] = evidence.reading(view, "service", "targetGap", issue)
        checks.setdefault(issue["ueId"], []).append(eid)
    protected = f"{view.version}:service:protected"
    record["evidence"][protected] = evidence.reading(view, "service", "ueProtection", brief["protectedUeIds"])
    await save_phase("brief")

    sealed = {}

    def publish(submitted):
        for item in submitted:
            rows = facts[item["candidateId"]]
            for eid, (kind, value) in zip(item["evidenceIds"], rows.items()):
                agent = DOMAIN_OF[by_id[item["candidateId"]]["kind"]]
                record["evidence"][eid] = evidence.reading(view, agent, kind, value)
            item["evidenceIds"].append(protected)
            for index, row in enumerate(record.get("rechecks", ())):
                if row["candidateId"] == item["candidateId"] and row["resolved"]:
                    eid = f"{view.version}:recheck:{index}"
                    record["evidence"][eid] = dict(row, kind="authorityRead", statistic=row["field"],
                                                   expiresAt=view.captured_at + ROLES[agent].validity_seconds)
                    item["evidenceIds"].append(eid)
            for ue in sorted(set(item["beneficiaryUeIds"] + item["affectedUeIds"])):
                item["evidenceIds"].extend(checks.get(ue, ()))
            item["expiresAt"] = min(record["evidence"][eid]["expiresAt"] for eid in item["evidenceIds"])

    async def propose(agent, phase, extra=None):
        previous = [by_id[p["candidateId"]] for p in (extra or {}).get("previousProposals", ())]
        available = alternatives(own[agent], previous) if previous else own[agent]
        ids = [c["id"] for c in available]
        if not ids:
            if previous:
                record["revisions"][agent] = dict(objections=extra["objections"], proposals=[], reason="no_new_candidate")
            return None
        shortlist = [dict(id=c["id"], kind=c["kind"], ueId=c.get("ueId"), evidence=facts.get(c["id"])) for c in available[:24]]
        recent = [{k: d.get(k) for k in ("choice", "outcome", "improved")}
                  for d in round_tools.recent_decisions(view, ROLES[agent], 3)]
        body = dict(brief=round_tools.bounded_result(brief), candidates=shortlist, total=len(ids), recent=recent)
        if extra:
            body.update(extra, objections=_only(extra["objections"], OBJECTION_FIELDS))
        answer, message = await call(agent, phase, body, ROLES[agent].output_schema(phase, ids=ids),
                                     ctx=dict(facts={cid: facts[cid] for cid in ids}))
        proposals = []
        for item in clean_proposals(answer, set(ids)):
            cid = item["candidateId"]
            if facts.get(cid) and facts[cid].keys() <= set(ROLES[agent].evidence_kinds):
                proposals.append(evidence.proposal(view, by_id[cid], facts[cid]))
        if not proposals:
            code = abstention_reason(answer, message, ids, facts)
            abstain(record, agent, phase, code, message["error"])
        if phase == "propose":
            sealed[agent] = message, answer, proposals
        else:
            publish(proposals)
            for item in proposals:
                item["replacesCandidateIds"] = [c["id"] for c in previous]
            record["revisions"][agent] = dict(objections=extra["objections"], proposals=proposals)

    # Release first drafts together. On cancellation keep any completed work in the partial transcript.
    if fast:
        record["decisionPath"] = "single_low_risk"
        record["proposals"]["core"] = [fast]
        publish([fast])
    else:
        try:
            await together(*(propose(agent, "propose") for agent in PROPOSERS))
        finally:
            for agent, (message, answer, submitted) in sealed.items():
                publish(submitted)
                message["answer"] = answer
                record["proposals"][agent] = submitted
    proposals = record["proposals"]
    record["conflicts"] = conflicts(view, proposals, by_id, brief["protectedUeIds"])
    await save_phase("propose", (p["candidateId"] for rows in proposals.values() for p in rows))

    async def review(current, phase):
        return await negotiation_review.review(view, current, phase, record, by_id, facts, call, together, review_all)

    reviews, ok = await review(proposals, "review")
    record["reviews"] = dict(reviews)
    rejected = [a for a in PROPOSERS if ok and 0 < len(proposals[a]) < len(own[a]) and all(
        reviews[p["candidateId"]].get("condition") for p in proposals[a])]
    effective = {a: list(proposals[a]) for a in PROPOSERS}
    if rejected:
        await save_phase("review", reviews)
        objections = {a: [dict(candidateId=p["candidateId"], **reviews[p["candidateId"]]) for p in proposals[a]]
                      for a in rejected}
        await together(*(
            propose(a, "revise", dict(previousProposals=proposals[a], objections=objections[a])) for a in rejected))
        fresh = {a: record["revisions"][a]["proposals"] for a in rejected}
        for agent in rejected:
            effective[agent] += fresh[agent]
        if any(fresh.values()):
            await save_phase("revise", (p["candidateId"] for rows in fresh.values() for p in rows))
            record["conflicts"] = conflicts(view, effective, by_id, brief["protectedUeIds"])
            second, _ = await review(fresh, "review_revision")
            reviews.update(second)
            record["reviews"] = dict(reviews)
    with agent_gateway.span("arbitrate", roundId=view.round_id):
        # Score the sealed first drafts once with the review gate bypassed for attribution only.
        all_ids = {p["candidateId"]: dict(verdict="accept") for rows in proposals.values() for p in rows}
        before, _, baseline = arbitrate(brief, proposals, all_ids, by_id, priorities)
        initial = next((row["candidateId"] for row in baseline if reviews[row["candidateId"]]["verdict"] == "accept"), HOLD_ID)
        revised = arbitrate(brief, effective, reviews, by_id, priorities)[0] if record["revisions"] else initial
        now = time.time()
        expired = []
        deadlines = {}
        for agent in PROPOSERS:
            for proposal in effective[agent]:
                deadlines[proposal["candidateId"]] = proposal["expiresAt"]
                if now >= proposal["expiresAt"]:
                    expired.append(proposal["candidateId"])
                    reviews[proposal["candidateId"]] = dict(verdict="object", reviewed=False, reason="evidence_expired")
        record["reviews"] = dict(reviews)
        cid, reason, ranking = arbitrate(brief, effective, reviews, by_id, priorities)
    record["arbitration"] = dict(candidateId=cid, reason=reason, ranking=ranking)
    if cid in deadlines:
        record["arbitration"]["expiresAt"] = deadlines[cid]
    if expired:
        record["arbitration"]["expiredCandidateIds"] = expired
        if cid == HOLD_ID:
            reason = record["arbitration"]["reason"] = "提案證據已過期，維持現狀並於下一輪重新取證。"
            record["arbitration"]["holdReason"] = "evidence_expired"
    negotiation_audit.explain(record)
    negotiation_audit.attribute(record, before, initial, revised)
    finalize(record)
    accepted = sum(1 for r in reviews.values() if r["verdict"] == "accept")
    LOG.info("scenario_negotiation_arbitration round=%s chosen=%s accepted=%s objected=%s", view.round_id, cid, accepted,
             len(reviews) - accepted)
    return dict(reason=reason, candidateId=cid)
