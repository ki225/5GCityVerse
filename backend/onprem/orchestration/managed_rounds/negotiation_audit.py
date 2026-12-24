"""Deterministic arbitration trace. Replay operates on persisted scores, without tools or a model."""
import json

from backend.onprem.agents.tools.evidence import SOURCES
from backend.onprem.agents.roles import PROPOSERS
from backend.onprem.orchestration.managed_rounds.action_candidates import HOLD_ID

ORDER = ("severity", "priority", "disruption", "rank", "agent", "candidateId")


def contributions(record):
    """A fact is unique to a role only if its source, statistic and value are not shared with another role."""
    result = {role: dict(uniqueEvidence=0, kinds={}, changedWinner=False) for role in ("service", *PROPOSERS)}
    facts = {}
    for item in (record.get("evidence") or {}).values():
        role, kind = item.get("agent"), item.get("kind")
        if role not in result or kind not in SOURCES or item.get("value") is None:
            continue
        value = item["value"]
        if isinstance(value, dict):
            value = {k: v for k, v in value.items() if k not in ("evidenceId", "sampledAt")}
        key = (item.get("source"), item.get("statistic"), json.dumps(value, sort_keys=True, default=str))
        facts.setdefault(key, {})[role] = kind
    for owners in facts.values():
        if len(owners) == 1:
            role, kind = next(iter(owners.items()))
            result[role]["uniqueEvidence"] += 1
            counts = result[role]["kinds"]
            counts[kind] = counts.get(kind, 0) + 1
    arbitration = record.get("arbitration") or {}
    winner = arbitration.get("candidateId")
    changes = arbitration.get("changes") or []
    if not changes or winner == arbitration.get("winnerBeforeReview"):
        return result
    # Attribute only the final change. Expiry, incomplete review and authoritative rereads are never role credits.
    final = changes[-1]
    if final.get("source") != "objection" or final.get("winner") != winner:
        return result
    roles = set(final.get("reviewers") or ())
    if final.get("stage") == "revision":
        for role, revision in (record.get("revisions") or {}).items():
            if any(p.get("candidateId") == winner for p in revision.get("proposals", ())):
                roles.add(role)
        for cid in final.get("replaced", ()):
            votes = record.get("reviewVotes", {}).get(cid, {})
            roles.update(role for role, vote in votes.items() if vote.get("condition"))
    for role in roles & result.keys():
        result[role]["changedWinner"] = True
    return result


def order_key(row, agents=PROPOSERS):
    return (-row["severity"], -row.get("priority", 0), row["disruption"], row["rank"],
            agents.index(row["agent"]), row["candidateId"])


def replay(arbitration):
    agents = arbitration.get("agentOrder") or PROPOSERS
    winner = min(arbitration.get("ranking") or (), key=lambda r: order_key(r, agents), default=None)
    return winner["candidateId"] if winner else HOLD_ID


def attribute(record, before=HOLD_ID, initial=HOLD_ID, revised=HOLD_ID):
    """Compare winners on the same admitted pool. A changed choice is not a measured service improvement."""
    result = record["arbitration"]
    winner = result["candidateId"]
    changes = []
    if before != initial:
        objections = record.get("reviewVotes", {}).get(before, {})
        verified = {role: row for role, row in objections.items() if row.get("condition")}
        changes.append(dict(stage="review", previous=before, winner=initial,
                            source="objection" if verified else "rule",
                            reason="verified_objection" if verified else "review_incomplete",
                            reviewers=sorted(verified), evidenceIds=sorted({row["evidenceId"] for row in verified.values()})))
    if initial != revised:
        replacement = next(p for batch in record["revisions"].values() for p in batch["proposals"]
                           if p["candidateId"] == revised)
        prior = [record["reviews"][cid] for cid in replacement["replacesCandidateIds"]]
        changes.append(dict(stage="revision", previous=initial, winner=revised, source="objection", reason="changed_candidate",
                            replaced=replacement["replacesCandidateIds"],
                            evidenceIds=[r["evidenceId"] for r in prior if r.get("evidenceId")]))
    if revised != winner:
        changes.append(dict(stage="arbitration", previous=revised, winner=winner, source="rule", reason="evidence_expired"))
    result.update(winnerBeforeReview=before, winnerAfterInitialReview=initial, winnerAfterReview=winner,
                  changeSource=changes[0]["source"] if changes else "unchanged", changes=changes)
    # Rechecks precede proposals. Count fresh evidence separately, never as a model's contribution.
    result["authorityEvidence"] = [dict(candidateId=row["candidateId"], callId=row["callId"],
                                        source="new_evidence" if row["authoritative"] is not None else "unavailable",
                                        resolved=row["resolved"]) for row in record.get("rechecks", ())]


def explain(record):
    result = record["arbitration"]
    ranking = result["ranking"]
    eliminated = {}
    result.update(orderBy=list(ORDER), agentOrder=list(PROPOSERS), eliminations=eliminated)
    for agent, ids in record["candidatesByAgent"].items():
        for cid in ids:
            exclusion = record["ruleExclusions"].get(cid)
            review = record["reviews"].get(cid)
            if exclusion:
                eliminated[cid] = dict(stage="rule", reason=exclusion["reason"])
            elif not review:
                abstention = record["abstentions"].get(agent) or {}
                eliminated[cid] = dict(stage="proposal", reason=abstention.get("code", "not_proposed"))
            elif review["verdict"] != "accept":
                reason = review.get("reasonCode") or review.get("reason")
                if not review.get("reviewed", True) and reason not in ("evidence_expired", "invalid_objection"):
                    reason = "review_incomplete"
                eliminated[cid] = dict(stage="review", reason=reason, evidenceId=review.get("evidenceId"))
    for position, row in enumerate(ranking, 1):
        row["position"] = position
        row["sortKey"] = list(order_key(row))
        if position > 1:
            winner = ranking[0]
            field = next(key for key in ORDER if row[key] != winner[key])
            eliminated[row["candidateId"]] = dict(stage="arbitration", reason=field, against=winner["candidateId"],
                                                   value=row[field], winningValue=winner[field])
