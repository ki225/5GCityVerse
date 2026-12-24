#!/usr/bin/env python3
"""Grade receiver trials without using agent choices, reported improvement or the policy's final verdict.

python scripts/experiments/end_state.py cases.json trials.json --output scores.json
The workload manifest fixes the cases, targets and observation plan before collection. A receiver_trials file
declares source (measured or synthetic), experimentVersion, settings (modelVersion, reasoning, limits) and runs.
Each run has run, roundId, load, seed, rep, policy, snapshotHash, startedAt, completed, timedOut, hardViolations,
samples (the captured samples.jsonl rows), and optionally costUsd, decisionSeconds (list) and actionCount.
Never attach the outcome of one arm to a replayed alternative.
"""
import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from backend.onprem.domain.scenarios.decision_verification import receiver_matches
from backend.onprem.domain.scenarios.round_verdict import MIN_DECISION_PROBES, is_stale, window_metrics
from scripts.experiments.paired import digest, matched


def number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def measure(rows, demand, start, end):
    """Only independent receiver intervals and probes wholly inside this window can count."""
    usable = []
    for row in rows:
        if not receiver_matches(row, demand):
            continue
        receiver, probe = row.get("receiverInterval") or {}, row.get("applicationProbe") or {}
        value = dict(row, observedAt=row.get("observedAt", row["sampledAt"]))
        for key, opened, closed in (("receiverInterval", row.get("windowOpenedAt"), receiver.get("closedAt")),
                                    ("applicationProbe", probe.get("windowStart"), probe.get("windowEnd"))):
            # sampledAt marks the poll start. A receiver or echo may finish later in the same window.
            if not (number(opened) and number(closed) and start <= opened < closed <= end and start <= row["sampledAt"] < end):
                value[key] = None
        if value.get("receiverInterval") or value.get("applicationProbe"):
            usable.append(value)
    targets = demand.get("qualityTargets") or []
    if not targets or not usable or is_stale(usable, end):
        return "missing"
    metrics = window_metrics(usable, targets)
    if any(m["value"] is None or m["sampleCount"] < MIN_DECISION_PROBES for m in metrics):
        return "missing"
    return "met" if all(m["met"] is True for m in metrics) else "missed"


def grade(case, trial, plan):
    demands = case["view"]["demands"]
    if not demands:
        raise ValueError("A receiver trial requires at least one demand")
    width, count, required = plan["windowS"], plan["windows"], plan["consecutive"]
    start = trial.get("startedAt")
    windows, seen = defaultdict(list), set()
    for row in trial.get("samples") or []:
        key, at, sequence = row.get("demandId"), row.get("sampledAt"), row.get("sequence")
        if not number(start) or not number(at) or not number(sequence) or key not in demands:
            continue
        if row.get("roundId", trial["roundId"]) != trial["roundId"] or (key, sequence) in seen:
            continue
        seen.add((key, sequence))
        index = int((at - start) // width)
        if 0 <= index < count:
            windows[index, key].append(row)
    protected = {key for key, demand in demands.items() if (demand.get("roundVerdict") or {}).get("state") == "met"}
    missing, degraded, evidence = set(), set(), []
    streak, first = 0, None
    for index in range(count):
        opened = (start if number(start) else 0) + width * index
        states = {key: measure(sorted(windows[index, key], key=lambda row: row["sampledAt"]), demand, opened, opened + width)
                  for key, demand in demands.items()}
        evidence.append(states)
        missing.update(k for k, state in states.items() if state == "missing")
        degraded.update(k for k in protected if states[k] == "missed")
        streak = streak + 1 if all(state == "met" for state in states.values()) else 0
        if first is None and streak >= required:
            first = (index + 1) * width
    violations = trial.get("hardViolations")
    reasons = []
    if trial.get("completed") is not True or trial.get("timedOut") is not False:
        reasons.append("timeout_or_incomplete")
    if type(violations) is not int or violations < 0:
        reasons.append("unknown_constraints")
    elif violations:
        reasons.append("hard_violation")
    if missing:
        reasons.append("insufficient_samples")
    if degraded:
        reasons.append("protected_regression")
    if streak < required:
        reasons.append("not_sustained")
    return dict(success=not reasons, reasons=reasons, firstSustainedSeconds=first, endStreak=streak,
                missing=sorted(missing), degraded=sorted(degraded), windows=evidence)


def score(manifest, trials):
    if trials.get("kind") != "receiver_trials" or trials.get("source") not in ("measured", "synthetic"):
        raise ValueError("Only explicitly sourced receiver trials can be graded")
    plan = manifest["observationPlan"]
    if (not all(type(plan.get(k)) is int and plan[k] > 0 for k in ("windows", "windowS", "consecutive"))
            or not 2 <= plan["consecutive"] <= plan["windows"]):
        raise ValueError("Specify at least two consecutive observation windows")
    version, settings = trials.get("experimentVersion"), trials["settings"]
    if not version or version != manifest["experimentVersion"] or not all(settings.get(k) for k in ("modelVersion", "reasoning", "limits")):
        raise ValueError("Versioned trial settings must agree with the workload manifest")
    cases = {(c["load"], c["seed"]): c for c in manifest["cases"]}
    if len(cases) != len(manifest["cases"]):
        raise ValueError("Duplicate workload and seed")
    counts = Counter(t.get("roundId") for t in trials["runs"])
    rows = []
    for trial in trials["runs"]:
        row = {k: trial.get(k) for k in ("run", "load", "seed", "rep", "policy", "roundId", "costUsd", "decisionSeconds",
                                          "hardViolations", "actionCount")}
        row["experimentVersion"] = version
        rows.append(row)
        case = cases.get((row["load"], row["seed"]))
        if not case or trial.get("snapshotHash") != digest(case["view"]):
            row["excluded"] = "unknown_or_mismatched_snapshot"
            continue
        if trial.get("experimentVersion", version) != version or trial.get("settings", settings) != settings:
            row["excluded"] = "version_or_settings_mismatch"
            continue
        if not row["roundId"] or counts[row["roundId"]] != 1:
            row["excluded"] = "missing_or_duplicate_round"
            continue
        row.update(stratum=case["stratum"], workload=digest([case, plan, settings, trials["source"]]))
        if case.get("infeasible") is True:
            refused = (trial.get("completed") is True and trial.get("timedOut") is False and trial.get("refused") is True
                       and type(row["actionCount"]) is int and row["actionCount"] == 0
                       and type(row["hardViolations"]) is int and row["hardViolations"] == 0)
            row.update(infeasible=True, correctlyRefused=refused,
                       correctAlternative=refused and trial.get("alternativeId") in case.get("acceptableAlternatives", ()))
        else:
            row.update(grade(case, trial, plan))
    pairs = matched(rows, ("A", "B", "C", "D", "E"))
    return dict(kind="receiver_scores", source=trials["source"], experimentVersion=version, settings=settings, plan=plan,
                comparable=bool(pairs), runs=rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("trials", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    data = score(json.loads(args.manifest.read_text(encoding="utf8")), json.loads(args.trials.read_text(encoding="utf8")))
    text = json.dumps(data, indent=2, ensure_ascii=False, allow_nan=False)
    if args.output:
        args.output.write_text(text + "\n", encoding="utf8")
    else:
        print(text)
