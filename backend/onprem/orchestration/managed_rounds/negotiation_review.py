"""Conflict-driven review. A reviewer sees only its assigned proposals and can veto only those."""
from backend.onprem.agents.roles import ROLES
from backend.onprem.agents.tools import evidence
from backend.onprem.orchestration.managed_rounds.negotiation_conflicts import low_risk


def reviewers(view, candidate, facts, brief, scope, all_scopes, review_all):
    if not review_all and low_risk(view, candidate, facts, brief, scope):
        return []
    # Service owns interruptions, uncertain benefit, and any risk to a protected target.
    roles = ["service"]
    affected = {key for ids in scope["protectedResources"].values() for key in ids}
    for other, ids in scope["sharedResources"].items():
        if all_scopes[other]["agent"] != scope["agent"]:
            # Incidental path overlap alone is not a dispute over a resource.
            for key in ids:
                if key.startswith("gnb:") and (view.gnb_load.get(key[4:]) or {}).get("overCapacity"):
                    affected.add(key)
                if key.startswith("upf:") and (view.upf_load.get(key[4:]) or {}).get("overloaded"):
                    affected.add(key)
    if scope["agent"] == "ran" and any(key.startswith(("upf:", "site:")) for key in affected):
        roles.append("core")
    if scope["agent"] == "core" and any(key.startswith("gnb:") for key in affected):
        roles.append("ran")
    return roles


def verdicts_for(answer, ids, message):
    verdicts = {}
    for row in (answer or {}).get("reviews") or []:
        cid = row["candidateId"]
        if cid in verdicts:
            verdicts[cid] = dict(verdict="object", reason="重複審查，無法確認同意。", reviewed=False)
        elif cid in ids:
            verdicts[cid] = {k: v for k, v in row.items() if k != "candidateId"}
    for cid in ids:
        verdicts.setdefault(cid, dict(verdict="object", affectedUe="none", metric="none", reviewed=False,
                                      reason="審查沒有涵蓋此提案,視為反對。" if answer is not None
                                      else f"審查失敗({message['error']}),不接受此提案。"))
    return verdicts


async def review(view, current, phase, record, by_id, facts, call, together, review_all):
    scopes, brief = record["conflicts"], record["brief"]
    required, assignments, decisions = {}, {}, {}
    for agent, rows in current.items():
        for item in rows:
            cid = item["candidateId"]
            required[cid] = ([] if record.get("decisionPath") == "single_low_risk" else
                             reviewers(view, by_id[cid], facts[cid], brief, scopes[cid], scopes, review_all))
            if not required[cid]:
                cell = view.demands[by_id[cid]["params"]["demandId"]]["actualGnbId"]
                eid = f"{view.version}:{cid}:headroom"
                row = record["evidence"][eid] = evidence.reading(view, "ran", "radio", evidence.radio_reading(view, cell))
                item["evidenceIds"].append(eid)
                item["expiresAt"] = min(item["expiresAt"], row["expiresAt"])
            for reviewer in required[cid]:
                assignments.setdefault(reviewer, {}).setdefault(agent, []).append(item)
    record.setdefault("reviewers", {}).update(required)

    async def check(reviewer, assigned):
        listing = []
        for owner, rows in assigned.items():
            for item in rows:
                cid = item["candidateId"]
                candidate = by_id[cid]
                row = dict(agent=owner, **item, kind=candidate["kind"], conflict=scopes[cid])
                if reviewer == "service":
                    row.update(evidence=facts[cid], params=candidate["params"])
                listing.append(row)
        ids = [row["candidateId"] for row in listing]
        task = phase if reviewer == "service" else "cross_" + phase
        schema = ROLES[reviewer].output_schema(task, ids=ids, ue_ids=view.ue_ids())
        answer, message = await call(reviewer, task, dict(brief=brief, proposals=listing), schema,
                                     ctx=dict(proposals=assigned, facts={cid: facts[cid] for cid in ids}))
        decisions[reviewer] = verdicts_for(answer, ids, message), answer is not None

    await together(*(check(role, rows) for role, rows in assignments.items()))
    result = {}
    for cid, roles in required.items():
        votes = {role: decisions[role][0][cid] for role in roles}
        record.setdefault("reviewVotes", {})[cid] = votes
        default = dict(verdict="accept", reasonCode=record.get("decisionPath", "low_risk"), reviewed=False)
        result[cid] = next((r for r in votes.values() if r["verdict"] == "object"), votes.get("service", default))
    return result, all(ok for _, ok in decisions.values())
