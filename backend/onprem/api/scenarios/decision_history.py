"""On-demand, bounded projections for one round's decision. Never return prompts, tool arguments or raw errors."""
import re

from backend.onprem.domain.scenarios.decision_verification import verification

PHASES = {"brief", "propose", "review", "cross_review", "revise", "review_revision", "cross_review_revision"}
ROLES = ("service", "ran", "core")


def _candidate(value):
    return value if isinstance(value, str) and re.fullmatch(r"H|C[0-9]{1,8}", value) else None


def review_rows(record, phase, agent, answer):
    """A duplicate, invalid or missing reply can differ from the vote used by arbitration."""
    votes = record.get("reviewVotes")
    if not isinstance(votes, dict):
        return [row for row in (answer.get("reviews") or [])[:20] if isinstance(row, dict)]
    revisions = {_candidate(p.get("candidateId")) for group in (record.get("revisions") or {}).values()
                 if isinstance(group, dict) for p in group.get("proposals") or [] if isinstance(p, dict)}
    return [dict(by_role[agent], candidateId=cid) for cid, by_role in votes.items()
            if _candidate(cid) and (cid in revisions) == phase.endswith("_revision")
            and isinstance(by_role, dict) and isinstance(by_role.get(agent), dict)][:20]


def timeline(d):
    record = d.get("negotiation") or {}
    events = []
    for message in (record.get("messages") or [])[:16]:
        if not isinstance(message, dict) or message.get("agent") not in ROLES or message.get("phase") not in PHASES:
            continue
        answer = message.get("answer") if isinstance(message.get("answer"), dict) else {}
        phase, agent = message["phase"], message["agent"]
        proposals = answer.get("proposals") or []
        if phase == "propose":
            proposals = record.get("proposals", {}).get(agent, proposals)
        elif phase == "revise":
            proposals = (record.get("revisions", {}).get(agent) or {}).get("proposals", proposals)
        proposed = [_candidate(p.get("candidateId")) for p in proposals[:8] if isinstance(p, dict)]
        rows = review_rows(record, phase, agent, answer) if "review" in phase else []
        reviews = [dict(candidateId=cid, verdict=r["verdict"]) for r in rows
                   if r.get("verdict") in ("accept", "object") and (cid := _candidate(r.get("candidateId")))]
        events.append(dict(phase=phase, agent=agent, at=message.get("startedAt"), seconds=message.get("seconds"),
                           failed=bool(message.get("error")), proposed=list(filter(None, proposed)), reviews=reviews,
                           issues=len(answer.get("issues") or ())))
    arbitration = record.get("arbitration") or {}
    if cid := _candidate(arbitration.get("candidateId")):
        events.append(dict(phase="arbitrate", candidateId=cid))
    if d.get("action") == "hold":
        events.append(dict(phase="hold", at=d.get("endedAt")))
    elif d.get("action"):
        status = verification(d)
        events.append(dict(phase="execute", at=d.get("executionClaimedAt"), accepted=status["accepted"], applied=status["applied"]))
        if d.get("applied") is True:
            events.append(dict(phase="verify", at=d.get("measuredAt"), effective=status["dataPlaneEffective"],
                               fulfilled=status["serviceFulfilled"], missing=len(d.get("pendingDemandIds") or [])))
    return events


def gateway_page(ledger, run, decision, after):
    import sqlite3
    from backend.onprem.core.agent_telemetry import safe_fields

    if ledger is None:
        return dict(status="unavailable", events=[], nextCursor=after, hasMore=False)
    try:
        rows, cursor, more = ledger.page(decision["id"], after)
    except (OSError, sqlite3.Error, ValueError):
        return dict(status="unavailable", events=[], nextCursor=after, hasMore=False)
    scope = safe_fields(dict(roundId=run))["roundId"]
    trace = (decision.get("traceparent") or "").split("-")
    events = []
    for raw in rows:
        if (not isinstance(raw, dict) or raw.get("decisionId") != decision["id"]
                or raw.get("event") not in ("call.received", "call.finished", "attempt.started", "attempt.finished")
                or raw.get("roundId") not in (None, scope)
                or (len(trace) == 4 and raw.get("traceId") and raw["traceId"] != trace[1])):
            continue
        entry = safe_fields(raw)
        entry.pop("roundId", None)
        if not entry.get("callId") or entry["callId"] == "other":
            continue
        stamp = raw.get("at")
        events.append(dict(entry, event=raw["event"], at=stamp if type(stamp) in (float, int) and 0 <= stamp < 2**40 else None))
    return dict(status="available", events=events, nextCursor=cursor, hasMore=more)
