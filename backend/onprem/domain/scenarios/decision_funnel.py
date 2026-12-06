"""Decision funnel of one round: how many decisions held, how many chose a change, how many of those were turned back.

Pure functions over the round's aiDecisions (domain/scenarios/decision_results.record_event). Every field is read defensively
(wrong types count as missing): an older or exported record (decisions.json of run_matrix.py carries action / outcome and, only for
the newest decisions, an `evidence` object; no choice or applied) gives fewer numbers, never an error. Nothing here is stored;
callers compute it when they read.

Every decision falls into exactly one bucket, so decisions.total = sum(holds) + chosenChange + notDecided.total.

Exclusion reasons and validation errors are free text built in orchestration/managed_rounds/action_candidates.py,
runtime/resources/site_budget.py and the rule baseline. They are grouped by the keyword table REASON_CATEGORIES (first match wins,
case-insensitive); a text that matches nothing is "other". tests/test_decision_funnel.py keeps the table covering the strings.
"""

from collections import Counter

HOLD = "hold"
REJECTED = "validation_rejected"
NEVER_OFFERED = "never_offered"
OTHER = "other"
# (category, keywords): the first category with a keyword inside the text wins, so the order matters.
REASON_CATEGORIES = (
    ("cooldown", ("one of the last", "decisions ago", "applied since the candidates", "tried since the candidates", "restricted to protect")),
    (NEVER_OFFERED, ("stops a requested service", "stops requested traffic", "no control-plane load observation")),
    ("site_budget", ("free application places", "allows no application", "cpu budget", "memory budget", "admission budget",
                     "requests unknown", "the requests of", "cannot take the applications", "no site to move")),
    ("budget", ("budget",)),  # a count budget of one kind of action (design A); the site budgets are matched above
    # No UE would benefit from the change: nothing to relieve (before latency_gain: such texts also name the RTT model).
    ("no_benefit", ("no running ue misses its rtt target", "rtt target missed")),
    ("not_congested", ("not the bottleneck", "cannot be relieved", "do not share an overloaded cell", "no longer overloaded",
                       "no higher-priority ue misses", "no deployed gnb is over", "no qer policing")),
    # The candidate was fine when built but the round moved on (or the input is missing) before dispatch.
    ("stale_state", ("no longer", "already uses", "already runs", "has failed", "not absent", "not a declared",
                     "cannot be drained", "not deployed any more", "information is unavailable", "unavailable",
                     "no protected demand", "must be one value", "needs at least")),
    # The move is allowed but gains too little latency.
    ("latency_gain", ("model rtt", "not be faster", "rtt target", "modelrttmswithapp")),
    ("capacity_load", ("overload", "not be lighter", "utilization", "would be at", "cell load", "host cpu pressure",
                       "would fit", "would load it", "would put", "capacity")),
)
CATEGORIES = tuple(c for c, _ in REASON_CATEGORIES) + (OTHER,)


def classify_reason(text):
    """The category of an exclusion reason or validation error ('other' when no keyword matches or it is not text)."""
    lowered = text.lower() if isinstance(text, str) else ""
    return next((name for name, words in REASON_CATEGORIES if any(w in lowered for w in words)), OTHER)


def mapping(value):
    return value if isinstance(value, dict) else {}


def rows_of(value):
    """The dict rows of a list field (anything else is no rows)."""
    return [r for r in value if isinstance(r, dict)] if isinstance(value, list) else []


def text_of(value):
    return value if isinstance(value, str) else None


def chosen_kind(decision):
    """The kind the decision acted on or held with (choice.kind, else action), None while nothing was chosen."""
    return text_of(mapping(decision.get("choice")).get("kind")) or text_of(decision.get("action"))


def bucket(decision):
    """The one place of the funnel a decision belongs to: ('hold', skipReason or 'none'), ('chosen', None) for a change that
    ran, failed or was turned back at dispatch, or ('notDecided', failed / cancelled / in_flight) when nothing was chosen.
    policy hold, rule_no_match and the other skipReasons are holds by the policy, never a choice."""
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


def chose_change(decision):
    return bucket(decision)[0] == "chosen"


def applied_state(decision):
    """'applied' / 'notApplied' / 'unknown' of an executed decision (unknown includes decisions still running). Exports without
    the applied flag use the outcome."""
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
    """Totals over the negotiation records: proposals, objected (a proposal the service left out counts as objected), revisions,
    revised proposals that were accepted, arbitrations that ended in hold."""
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
    """Three layers of one round's decisions (a list of aiDecisions rows):

    decisions: total, holds by skipReason ('none' = the decider chose hold), chosenChange, validationRejected, executed
    (applied / notApplied / unknown, unknown includes decisions still running), notDecided (failed / cancelled / in_flight before
    anything was chosen) and rejectionRate = validationRejected / chosenChange (None when nothing was chosen).
    candidates: per kind how often it was offered and excluded (with reason categories), the never-offered kinds counted apart
    (they are listed every round and would drown the rest), and the categories of the validation errors.
    negotiation: only when a decision carries a negotiation record."""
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
