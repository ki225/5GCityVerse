"""On-demand, bounded projections for one round's decision. Never return prompts, tool arguments or raw errors."""
import re

from backend.onprem.domain.scenarios.decision_verification import verification

PHASES = {"brief", "propose", "review", "cross_review", "revise", "review_revision", "cross_review_revision"}
ROLES = ("service", "ran", "core")


def _candidate(value):
    return value if isinstance(value, str) and re.fullmatch(r"H|C[0-9]{1,8}", value) else None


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
        reviews = [dict(candidateId=cid, verdict=r["verdict"]) for r in (answer.get("reviews") or [])[:20]
                   if isinstance(r, dict) and r.get("verdict") in ("accept", "object")
                   and (cid := _candidate(r.get("candidateId")))]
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
