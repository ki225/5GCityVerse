"""Deterministic arbitration trace. Replay operates on persisted scores, without tools or a model."""
from backend.onprem.agents.roles import PROPOSERS
from backend.onprem.orchestration.managed_rounds.action_candidates import HOLD_ID

ORDER = ("severity", "priority", "disruption", "rank", "agent", "candidateId")


def order_key(row, agents=PROPOSERS):
    return (-row["severity"], -row.get("priority", 0), row["disruption"], row["rank"],
            agents.index(row["agent"]), row["candidateId"])


def replay(arbitration):
    agents = arbitration.get("agentOrder") or PROPOSERS
    winner = min(arbitration.get("ranking") or (), key=lambda r: order_key(r, agents), default=None)
    return winner["candidateId"] if winner else HOLD_ID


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
