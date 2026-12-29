#!/usr/bin/env python3
"""Decision funnel table of one or more decisions.json files (written by run_matrix.py or exported from a round), grouped by
decisionPolicy, in the same order as run_matrix.py.

Run it with the backend's Python (it reuses the funnel of the API, domain/scenarios/decision_funnel.py):

    ~/.venvs/5gcityverse-onprem/bin/python scripts/experiments/decision_funnel_table.py 'docs/data/**/decisions.json'

Each argument is a path or a glob (** works). A decision_funnel.json beside a decisions.json (saved by run_matrix.py from the
round view, whole round) is preferred; else the funnel is computed from decisions.json, where only the newest decisions carry
candidates / exclusions / negotiation (their `evidence` object). Prints a markdown table: decisions, chosen non-hold changes, validation_rejected,
rejectionRate, executed changes and the top 3 exclusion reasons (category x count). An export without choice / candidates
(the ones in docs/data) has no rejection or exclusion data: those cells read 0 / '-'.
"""
import argparse
import glob
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))

from backend.onprem.domain.scenarios.decision_funnel import decision_funnel  # noqa: E402

from scripts.experiments.run_matrix import RECORDED_POLICIES as POLICY_ORDER


def flatten(decision):
    """A decision of run_matrix's decisions.json (observation view): the evidence object holds candidates, excludedCandidates,
    negotiation, rejectedCandidate, validationError; it is lifted to the top level (None never overwrites a field)."""
    evidence = decision.get("evidence") if isinstance(decision.get("evidence"), dict) else {}
    return dict(decision, **{k: v for k, v in evidence.items() if v is not None and decision.get(k) is None})


def merge(into, other):
    """Add the numbers of funnel `other` to `into` (nested dicts of counts); rejectionRate is recomputed by the caller."""
    for key, value in other.items():
        if isinstance(value, dict):
            merge(into.setdefault(key, {}), value)
        elif isinstance(value, int) and not isinstance(value, bool):
            into[key] = into.get(key, 0) + value
    return into


def load(paths):
    """({policy: funnel}, file count). A directory with decision_funnel.json (the funnel of the whole round, saved by run_matrix)
    uses it; otherwise the funnel is computed from decisions.json, which carries the evidence of the newest decisions only."""
    files = sorted({f for p in paths for f in glob.glob(p, recursive=True)})
    groups = {}
    for name in files:
        path = Path(name)
        data = json.loads(path.read_text(encoding="utf-8"))
        decisions = [flatten(d) for d in ((data.get("decisions") if isinstance(data, dict) else data) or []) if isinstance(d, dict)]
        saved = path.with_name("decision_funnel.json")
        if saved.exists():
            by_policy = {(decisions[0].get("decisionPolicy") if decisions else None) or "unknown": json.loads(saved.read_text(encoding="utf-8"))}
        else:
            policies = defaultdict(list)
            for d in decisions:
                policies[d.get("decisionPolicy") or "unknown"].append(d)
            by_policy = {policy: decision_funnel(rows) for policy, rows in policies.items()}
        for policy, funnel in by_policy.items():
            merge(groups.setdefault(policy, {}), funnel)
    return groups, len(files)


def row(policy, funnel):
    d, c = funnel["decisions"], funnel["candidates"]
    chosen, rejected = d.get("chosenChange", 0), d.get("validationRejected", 0)
    reasons = Counter()
    for kind in c.get("byKind", {}).values():
        reasons.update(kind.get("reasons", {}))
    top = ", ".join(f"{k} x{v}" for k, v in reasons.most_common(3)) or "-"
    rate = f"{rejected / chosen:.1%}" if chosen else "-"
    executed = d.get("executed", {})
    return [policy, d.get("total", 0), chosen, rejected, rate,
            f"{sum(executed.values())} ({executed.get('applied', 0)} ok)", top]


def table(groups):
    header = ["policy", "decisions", "chose non-hold", "validation_rejected", "rejectionRate", "executed", "top exclusion reasons"]
    order = sorted(groups, key=lambda p: POLICY_ORDER.index(p) if p in POLICY_ORDER else len(POLICY_ORDER))
    rows = [header] + [row(p, groups[p]) for p in order]
    lines = ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    lines.insert(1, "|" + "|".join("---" for _ in header) + "|")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("paths", nargs="+", help="decisions.json files or globs")
    args = parser.parse_args()
    groups, count = load(args.paths)
    if not groups:
        sys.exit("no decisions found in " + " ".join(args.paths))
    print(f"{count} file(s)\n")
    print(table(groups))
    print()
    print("executed: 'ok' counts applied; the total includes unknown (unknown includes decisions still in progress).")


if __name__ == "__main__":
    main()
