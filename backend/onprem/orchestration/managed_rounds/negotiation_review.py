"""Conflict-driven review. A reviewer sees only its assigned proposals and can veto only those."""
from backend.onprem.agents.roles import ROLES
from backend.onprem.agents.tools import evidence
from backend.onprem.orchestration.managed_rounds.negotiation_conflicts import low_risk
from backend.onprem.runtime.observability.link_verdict import CONGESTED, NOT_CONGESTED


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
                if not key.startswith(("gnb:", "upf:")):
                    continue
                load = (view.gnb_load if key.startswith("gnb:") else view.upf_load).get(key[4:]) or {}
                verdict = load.get("bottleneck")
                if verdict == CONGESTED or (verdict != NOT_CONGESTED and (load.get("overCapacity") or load.get("overloaded"))):
                    affected.add(key)
    if scope["agent"] == "ran" and any(key.startswith(("upf:", "site:")) for key in affected):
        roles.append("core")
    if scope["agent"] == "core" and any(key.startswith("gnb:") for key in affected):
        roles.append("ran")
    return roles


def visible_scope(reviewer, scope):
    if reviewer == "service":
        return scope
    prefix = "gnb:" if reviewer == "ran" else ("upf:", "site:", "deployment:")

    def allowed(keys):
        return [key for key in keys if key.startswith(prefix)]

    return dict(scope, resourceIds=allowed(scope["resourceIds"]),
                protectedResources={ue: allowed(ids) for ue, ids in scope["protectedResources"].items()},
                sharedResources={cid: allowed(ids) for cid, ids in scope["sharedResources"].items()})


def objections(view, record, item, scope, facts):
    """Enumerate verifiable grounds. No unsupported reviewer-supplied claims enter a revision."""
    cid = item["candidateId"]
    eid = f"{view.version}:{cid}:review"
    targets = [i["evidenceId"] for i in record["brief"]["issues"] if i["confirmed"] and i["ueId"] in item["beneficiaryUeIds"]]
    row = evidence.reading(view, "service", "reviewScope", dict(scope, confirmedGapIds=targets))
    record["evidence"][eid] = row
    item["evidenceIds"].append(eid)
    item["expiresAt"] = min(item["expiresAt"], row["expiresAt"])
    options = []

    def add(reason, condition, ue="none", source=eid):
        options.append(dict(reasonCode=reason, condition=condition, evidenceId=source, affectedUe=ue, metric="none"))

    if not targets and (item["targetIds"] or "radio" in facts):
        add("no_improvement", "no_confirmed_target_gap")
    for ue in scope["protectedUeIds"]:
        add("protected_ue_risk", "protected_resource_overlap", ue)
    if scope["mutuallyExclusive"]:
        add("quota_conflict", "exclusive_operation")
    if scope["sharedResources"]:
        add("quota_conflict", "shared_resource_contention")
    if (facts.get("interruption") or {}).get("pausesTraffic"):
        for ue in item["affectedUeIds"]:
            add("continuity_risk", "traffic_interruption", ue, f"{view.version}:{cid}:interruption")
    if "upf" in facts and facts["upf"].get("serving") and not evidence.number(facts["quota"].get("capacityMbps")):
        add("insufficient_evidence", "unknown_capacity", source=f"{view.version}:{cid}:quota")
    return options


def verdicts_for(answer, ids, message, options):
    verdicts = {}
    for row in (answer or {}).get("reviews") or []:
        cid = row["candidateId"]
        if cid in verdicts:
            verdicts[cid] = dict(verdict="object", reason="重複審查，無法確認同意。", reviewed=False)
        elif cid in ids:
            basis = {k: v for k, v in row.items() if k not in ("candidateId", "verdict")}
            if row["verdict"] == "object" and basis not in options[cid]:
                verdicts[cid] = dict(verdict="object", reviewed=False, reason="invalid_objection")
            else:
                verdicts[cid] = dict(basis, verdict=row["verdict"])
    for cid in ids:
        verdicts.setdefault(cid, dict(verdict="object", affectedUe="none", metric="none", reviewed=False,
                                      reason="審查沒有涵蓋此提案,視為反對。" if answer is not None
                                      else f"審查失敗({message['error']}),不接受此提案。"))
    return verdicts


async def review(view, current, phase, record, by_id, facts, call, together, review_all):
    scopes, brief = record["conflicts"], record["brief"]
    required, assignments, decisions, options = {}, {}, {}, {}
    for agent, rows in current.items():
        for item in rows:
            cid = item["candidateId"]
            required[cid] = ([] if record.get("decisionPath") == "single_low_risk" else
                             reviewers(view, by_id[cid], facts[cid], brief, scopes[cid], scopes, review_all))
            if required[cid]:
                options[cid] = objections(view, record, item, scopes[cid], facts[cid])
            else:
                cell = view.demands[by_id[cid]["params"]["demandId"]]["actualGnbId"]
                eid = f"{view.version}:{cid}:headroom"
                row = record["evidence"][eid] = evidence.reading(view, "ran", "radio", evidence.radio_reading(view, cell))
                item["evidenceIds"].append(eid)
                item["expiresAt"] = min(item["expiresAt"], row["expiresAt"])
            for reviewer in required[cid]:
                assignments.setdefault(reviewer, {}).setdefault(agent, []).append(item)
    record.setdefault("reviewers", {}).update(required)

    async def check(reviewer, assigned):
        listing, allowed = [], {}
        for owner, rows in assigned.items():
            for item in rows:
                cid = item["candidateId"]
                candidate = by_id[cid]
                scope = visible_scope(reviewer, scopes[cid])
                allowed[cid] = options[cid] if reviewer == "service" else [
                    option for option in options[cid] if scope["protectedResources"].get(option["affectedUe"])
                    or (option["reasonCode"] == "quota_conflict" and any(scope["sharedResources"].values()))]
                row = dict(agent=owner, **item, kind=candidate["kind"], conflict=scope, objectionOptions=allowed[cid])
                if reviewer == "service":
                    row.update(evidence=facts[cid], params=candidate["params"])
                listing.append(row)
        ids = [row["candidateId"] for row in listing]
        task = phase if reviewer == "service" else "cross_" + phase
        schema = ROLES[reviewer].output_schema(task, ids=ids, ue_ids=view.ue_ids())
        answer, message = await call(reviewer, task, dict(brief=brief, proposals=listing), schema,
                                     ctx=dict(proposals=assigned, facts={cid: facts[cid] for cid in ids}))
        decisions[reviewer] = verdicts_for(answer, ids, message, allowed), answer is not None

    await together(*(check(role, rows) for role, rows in assignments.items()))
    result = {}
    for cid, roles in required.items():
        votes = {role: decisions[role][0][cid] for role in roles}
        record.setdefault("reviewVotes", {})[cid] = votes
        default = dict(verdict="accept", reasonCode=record.get("decisionPath", "low_risk"), reviewed=False)
        result[cid] = next((r for r in votes.values() if r["verdict"] == "object"), votes.get("service", default))
    return result, all(ok for _, ok in decisions.values())
