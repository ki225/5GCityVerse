#!/usr/bin/env python3
"""Pair independent receiver trials. python scripts/experiments/compare.py scores.json --output comparison.json"""
import argparse
from collections import defaultdict
from itertools import combinations
import json
import math
from pathlib import Path
import random
import statistics
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.experiments.end_state import number
from scripts.experiments.paired import matched

GROUPS = ("A", "B", "C", "D", "E")


def intervals(deltas, rng, draws):
    """Paired percentile bootstrap. One difference per whole repetition, including ties."""
    n = len(deltas)
    if n < 2:
        return None
    samples = sorted(sum(rng.choices(deltas, k=n)) / n for _ in range(draws))
    return [samples[math.floor((draws - 1) * .025)], samples[math.ceil((draws - 1) * .975)]]


def metrics(rows):
    success = sum(r["success"] for r in rows)
    times = [r["firstSustainedSeconds"] for r in rows if r["success"]]
    costs = [r.get("costUsd") for r in rows]
    total = sum(costs) if all(map(number, costs)) else None
    delays = [r.get("decisionSeconds") for r in rows]
    p95 = None
    if all(isinstance(seq, list) and seq and all(map(number, seq)) for seq in delays):
        values = sorted(value for seq in delays for value in seq)
        p95 = values[math.ceil(.95 * len(values)) - 1]
    actions = [r.get("actionCount") for r in rows]
    known_actions = all(type(n) is int and n >= 0 for n in actions)
    return dict(n=len(rows), successes=success, successRate=success / len(rows), p95Seconds=p95, totalCostUsd=total,
                meanCostUsd=total / len(rows) if total is not None else None,
                costPerSuccessUsd=total / success if success and total is not None else None,
                medianFirstSustainedSeconds=statistics.median(times) if times else None,
                noChangeRuns=actions.count(0) if known_actions else None,
                unsuccessfulHolds=sum(r["actionCount"] == 0 and not r["success"] for r in rows) if known_actions else None,
                actionsWhenAlreadyMet=sum(r["actionCount"] for r in rows if r["stratum"] == "healthy") if known_actions else None,
                hardViolationRuns=sum("hard_violation" in r["reasons"] for r in rows),
                missingRuns=sum("insufficient_samples" in r["reasons"] for r in rows))


def strata(row):
    yield "overall"
    yield row["stratum"]
    if row["stratum"] in ("ran", "core"):
        yield "single"


def compare(report, groups=GROUPS, seed=7, draws=2000):
    if report.get("kind") != "receiver_scores" or report.get("source") not in ("synthetic", "measured"):
        raise ValueError("Receiver scores required. Decision replay has no terminal measurements")
    if len(groups) < 2 or len(set(groups)) != len(groups) or not set(groups) <= set(GROUPS) or draws < 100:
        raise ValueError("Choose at least two distinct A-E groups and 100 or more bootstrap draws")
    rows = [dict(r) for r in report["runs"] if r["policy"] in groups]
    requested = [g for g in GROUPS if g in groups]
    matched(rows, requested)
    blocks = defaultdict(dict)
    for row in rows:
        if not row.get("excluded"):
            block = tuple(row[k] for k in ("load", "workload", "experimentVersion", "seed", "rep"))
            blocks[block][row["policy"]] = row
    paired, common, infeasible = defaultdict(list), defaultdict(list), defaultdict(list)
    for block in blocks.values():
        for baseline, candidate in combinations((g for g in requested if g in block), 2):
            a, b = block[baseline], block[candidate]
            if a.get("infeasible"):
                continue
            for name in strata(a):
                paired[name, baseline, candidate].append((a, b))
        # The graph compares all selected arms on identical workloads. Missing an arm never changes just one bar.
        if len(block) == len(requested):
            for policy, trial in block.items():
                if trial.get("infeasible"):
                    infeasible[policy].append(trial)
                else:
                    for name in strata(trial):
                        common[name, policy].append(trial)
    comparisons = []
    for (name, baseline, candidate), pairs in sorted(paired.items()):
        diffs = [int(b["success"]) - int(a["success"]) for a, b in pairs]
        rng = random.Random(f"{seed}:{name}:{baseline}:{candidate}")
        comparisons.append(dict(stratum=name, baseline=baseline, candidate=candidate, pairs=len(diffs),
                                wins=diffs.count(1), ties=diffs.count(0), losses=diffs.count(-1),
                                successDelta=statistics.mean(diffs), bootstrap95=intervals(diffs, rng, draws),
                                differences=[dict(baselineRun=a["run"], candidateRun=b["run"], delta=d)
                                             for (a, b), d in zip(pairs, diffs)]))
    arms = [dict(stratum=name, policy=g, **metrics(batch)) for (name, g), batch in sorted(common.items())]
    rejection = [dict(policy=g, n=len(batch), refusalRate=statistics.mean(r["correctlyRefused"] for r in batch),
                      alternativeRate=statistics.mean(r["correctAlternative"] for r in batch)) for g, batch in infeasible.items()]
    return dict(kind="paired_receiver_scores", source=report["source"], experimentVersion=report["experimentVersion"],
                comparable=bool(comparisons), bootstrapSeed=seed, draws=draws, groups=requested, settings=report["settings"],
                comparisons=comparisons, commonCohort=arms, infeasible=rejection,
                exclusions=[dict(run=r.get("run"), reason=r["excluded"]) for r in rows if r.get("excluded")])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scores", type=Path)
    parser.add_argument("--groups", nargs="+", choices=GROUPS, default=GROUPS)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--draws", type=int, default=2000)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = compare(json.loads(args.scores.read_text(encoding="utf8")), args.groups, args.seed, args.draws)
    text = json.dumps(report, indent=2, ensure_ascii=False, allow_nan=False)
    if args.output:
        args.output.write_text(text + "\n", encoding="utf8")
    else:
        print(text)
