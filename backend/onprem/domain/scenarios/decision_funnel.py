"""Count proposed, selected and applied actions."""

from collections import Counter

HOLD = "hold"
REJECTED = "validation_rejected"
NEVER_OFFERED = "never_offered"
OTHER = "other"
REASON_CATEGORIES = (
    ("cooldown", ("one of the last", "decisions ago", "applied since the candidates", "tried since the candidates", "restricted to protect")),
    (NEVER_OFFERED, ("stops a requested service", "stops requested traffic", "no control-plane load observation")),
    ("site_budget", ("free application places", "allows no application", "cpu budget", "memory budget", "admission budget",
                     "requests unknown", "the requests of", "cannot take the applications", "no site to move")),
    ("budget", ("budget",)),
    ("no_benefit", ("no running ue misses its rtt target", "rtt target missed")),
    ("not_congested", ("not the bottleneck", "cannot be relieved", "do not share an overloaded cell", "no longer overloaded",
                       "no higher-priority ue misses", "no deployed gnb is over", "no qer policing")),
    ("stale_state", ("no longer", "already uses", "already runs", "has failed", "not absent", "not a declared",
                     "cannot be drained", "not deployed any more", "information is unavailable", "unavailable",
                     "no protected demand", "must be one value", "needs at least")),
    ("latency_gain", ("model rtt", "not be faster", "rtt target", "modelrttmswithapp")),
    ("capacity_load", ("overload", "not be lighter", "utilization", "would be at", "cell load", "host cpu pressure",
                       "would fit", "would load it", "would put", "capacity")),
)
CATEGORIES = tuple(c for c, _ in REASON_CATEGORIES) + (OTHER,)


def classify_reason(text):
    """Group exclusion reasons by category."""
    lowered = text.lower() if isinstance(text, str) else ""
    return next((name for name, words in REASON_CATEGORIES if any(w in lowered for w in words)), OTHER)


def mapping(value):
    return value if isinstance(value, dict) else {}


def rows_of(value):
    return [r for r in value if isinstance(r, dict)] if isinstance(value, list) else []


def text_of(value):
    return value if isinstance(value, str) else None


def chosen_kind(decision):
    return text_of(mapping(decision.get("choice")).get("kind")) or text_of(decision.get("action"))


def bucket(decision):
    """Classify a decision by stage and outcome."""
    skip = text_of(decision.get("skipReason"))
    if skip == REJECTED:
        return "chosen", None
    if skip:
        return "hold", skip
    kind = chosen_kind(decision)
    if kind == HOLD:
        return "hold", "none"
    if kind is not None:
        return "chosen", None
    phase, outcome = decision.get("phase"), decision.get("outcome")
    return "notDecided", "failed" if "failed" in (phase, outcome) else "cancelled" if "cancelled" in (phase, outcome) else "in_flight"


def applied_state(decision):
    if "applied" in decision:
        value = decision["applied"]
    else:
        outcome = decision.get("outcome")
        value = False if outcome == "failed" else None if outcome in (None, "cancelled") else True
    return "applied" if value is True else "notApplied" if value is False else "unknown"


def proposal_ids(proposals):
    ids = [p.get("candidateId") for p in proposals if isinstance(p, dict)] if isinstance(proposals, list) else []
    return [i for i in ids if isinstance(i, str)]


def negotiation_counts(records):
    total = Counter()
    for record in records:
        reviews = mapping(record.get("reviews"))
        revisions = mapping(record.get("revisions"))
        first = [cid for ids in mapping(record.get("proposals")).values() for cid in proposal_ids(ids)]
        revised = [cid for r in revisions.values() for cid in proposal_ids(mapping(r).get("proposals"))]
        accepted = lambda cid: mapping(reviews.get(cid)).get("verdict") == "accept"
        total.update(negotiations=1, proposals=len(first), objected=sum(not accepted(c) for c in first),
                     revisions=len(revisions), revisedProposals=len(revised), revisedAccepted=sum(accepted(c) for c in revised),
                     abstained=len(mapping(record.get("abstained"))),
                     arbitrationHold=int(mapping(record.get("arbitration")).get("candidateId") == "H"))
    keys = ("negotiations", "proposals", "objected", "revisions", "revisedProposals", "revisedAccepted", "abstained",
            "arbitrationHold")
    return {k: total[k] for k in keys}


def decision_funnel(decisions):
    rows = [d for d in decisions or [] if isinstance(d, dict)] if isinstance(decisions, list) else []
    holds, executed, undecided = Counter(), Counter(), Counter()
    rejected = 0
    offered, excluded, reasons, never, errors = Counter(), Counter(), {}, Counter(), Counter()
    records = []
    for d in rows:
        name, detail = bucket(d)
        if name == "hold":
            holds[detail] += 1
        elif name == "notDecided":
            undecided[detail] += 1
        elif text_of(d.get("skipReason")) == REJECTED:
            rejected += 1
            errors[classify_reason(d.get("validationError"))] += 1
        else:
            executed[applied_state(d)] += 1
        for c in rows_of(d.get("candidates")):
            if c.get("kind") not in (None, HOLD) and isinstance(c.get("kind"), str):
                offered[c["kind"]] += 1
        for e in rows_of(d.get("excludedCandidates")):
            kind, category = e.get("kind"), classify_reason(e.get("reason"))
            if not isinstance(kind, str) or not kind:
                continue
            if category == NEVER_OFFERED:
                never[kind] += 1
                continue
            excluded[kind] += 1
            reasons.setdefault(kind, Counter())[category] += 1
        if isinstance(d.get("negotiation"), dict):
            records.append(d["negotiation"])
    kinds = sorted(set(offered) | set(excluded))
    chosen = rejected + sum(executed.values())
    result = dict(
        decisions=dict(total=len(rows), holds=dict(holds), chosenChange=chosen, validationRejected=rejected,
                       executed={k: executed[k] for k in ("applied", "notApplied", "unknown")},
                       notDecided=dict(total=sum(undecided.values()), **{k: undecided[k] for k in ("failed", "cancelled", "in_flight")}),
                       rejectionRate=round(rejected / chosen, 4) if chosen else None),
        candidates=dict(byKind={k: dict(offered=offered[k], excluded=excluded[k], reasons=dict(reasons.get(k) or {}))
                                for k in kinds},
                        neverOffered=dict(never), validationErrors=dict(errors)))
    if records:
        result["negotiation"] = negotiation_counts(records)
    return result
