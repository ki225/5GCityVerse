from statistics import median

from backend.onprem.governance.managed_actions import ACTION_FIELDS


def summarize(outcomes):
    actions, timings = {}, {}
    for record in outcomes:
        action = record["action"]
        changes = record["deficitChanges"].values()
        if action not in ACTION_FIELDS or not changes:
            continue
        row = actions.setdefault(action, dict(action=action, samples=0, improved=0, regressed=0, met=0))
        row["samples"] += 1
        row["met"] += record["fulfilment"] == "met"
        if "costReduced" in record:
            row.setdefault("costReduced", 0)
        regressed = any(delta < 0 for delta in changes)
        improved = (not regressed and not record.get("costReduced") and record["improved"] is True
                    and any(delta > 0 for delta in changes))
        row["regressed"] += regressed
        row["improved"] += improved
        if not regressed and record.get("costReduced"):
            row["costReduced"] += 1
        if trial := record.get("reconnect"):
            kind = trial["trial"]
            group = row.setdefault("reconnect", {}).setdefault(kind, dict(measured=0, improved=0, regressed=0))
            group["measured"] += 1
            group["improved"] += improved
            group["regressed"] += regressed
            if trial["executionSeconds"] is not None:
                timings.setdefault((action, kind), []).append(trial["executionSeconds"])
    for (action, kind), values in timings.items():
        actions[action]["reconnect"][kind].update(timedSamples=len(values),
                                                  medianActionExecutionSeconds=median(values))
    return sorted(actions.values(), key=lambda r: (r["improved"] - r["regressed"]) / (r["samples"] + 2),
                  reverse=True)


def guidance(state):
    rules = [dict(source="ETSI GS ZSM 022 V1.1.1 5.2.5-06",
                  instruction="Use only delegated capabilities of active agents. Discovery alone does not grant execution.")]
    if state["assurance"]["needsRenegotiation"]:
        rules.append(dict(source="3GPP TS 28.312 V19.5.0 4.6.3",
                          instruction="Compare achievable outcomes and ask the consumer to choose revised targets."))
    if any(review["assessment"] == "unknown" for review in state["agentReviews"]):
        rules.append(dict(source="3GPP TS 28.312 V19.5.0 4.6.2",
                          instruction="Evaluate feasibility or explore alternatives without changing the network."))
    return rules
