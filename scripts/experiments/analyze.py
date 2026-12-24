#!/usr/bin/env python3
"""Analyse the raw data of run_matrix.py: CSVs, table 1 (final target rate with Wilson CI), table 2 (L3 secondary metrics and
cost with bootstrap CI), and a bar chart (PNG when matplotlib is available, always an SVG).

Run it with the backend's Python (it imports the backend's window_metrics so the final window is judged by the same code as
the round verdict):

    ~/.venvs/5gcityverse-onprem/bin/python scripts/experiments/analyze.py docs/experiments/<dir> [--secondary-load L3]
    python scripts/experiments/analyze.py --paired <matrix-dir>
    python scripts/experiments/analyze.py --snapshots B-final.json C-final.json D-last.json

The two JSON reports use the saved backend verdict, not recomputed thresholds. A paired delta is candidate minus
baseline for the same demand list, city revision, final window duration, stage and repetition. Resample independent
run pairs, never UE rows. Standalone observations without a run plan are descriptive only.

Writes into <dir>/analysis/: runs.csv, ues.csv, table1.md/.csv, table2.md/.csv, figure_attainment.svg (+ .png).
"""
import argparse
import csv
import json
import math
import random
import re
import statistics
import sys
from collections import Counter, defaultdict
from itertools import product
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))

from scripts.experiments.run_matrix import RECORDED_POLICIES as POLICY_ORDER, build_demands
from scripts.experiments.paired import digest, matched

POLICY_NAMES = {"hold": "P0 不動作", "rule": "P1 規則", "greedy": "貪婪", "proactive": "預測",
                "ai": "P2 AI", "negotiate": "協商", "hybrid": "混合"}
PSI_HIGH = 30.0  # runs whose host PSI max exceeds this are flagged, never dropped
KEYS = ("rate", "loss", "rtt_p95")


# ---------------------------------------------------------------------------------------------------- statistics
def wilson(k, n, z=1.96):
    """Wilson score interval (low, high) of k successes in n trials; (None, None) when n is 0."""
    if n <= 0:
        return None, None
    p = k / n
    denom = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / denom
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / denom
    return (0.0 if k == 0 else centre - half), (1.0 if k == n else centre + half)


def bootstrap_median(values, seed=7, resamples=2000):
    """(median, low, high) with a 95% percentile bootstrap interval; Nones when there are no values."""
    values = [v for v in values if v is not None]
    if not values:
        return None, None, None
    rng = random.Random(seed)
    medians = sorted(statistics.median(rng.choices(values, k=len(values))) for _ in range(resamples))
    return statistics.median(values), medians[int(0.025 * resamples)], medians[min(resamples - 1, int(0.975 * resamples))]


# ---------------------------------------------------------------------------------------------------- loading
def read_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return default


def read_jsonl(path):
    try:
        return [json.loads(line) for line in Path(path).read_text(encoding="utf8").splitlines() if line.strip()]
    except OSError:
        return []


def targets_for(demand):
    """Quality targets of a demand, the same function the backend uses for its quality profile."""
    from backend.onprem.domain.intents.quality_targets import QUALITY_THRESHOLDS, quality_targets
    send = demand["traffic"]["loadParameters"]["targetSendRateBps"]
    return quality_targets(QUALITY_THRESHOLDS[demand["qualityLevel"]], 5000, send)


def final_window_metrics(rows, targets, start, end):
    """window_metrics of the demand's samples inside [start, end]: the backend's windowed value at the end of the window."""
    from backend.onprem.domain.intents.quality_targets import rate_direction, scale_rate_targets
    from backend.onprem.domain.scenarios.round_verdict import is_stale, window_metrics
    inside = [r for r in rows if start <= r["sampledAt"] <= end]
    if not inside or is_stale(inside, end):
        return inside, {}
    # One traffic profile per demand. The quality thresholds are already scaled to its send rate.
    directions = {rate_direction(r.get("direction")) for r in inside}
    if directions == {"DL"}:
        targets = scale_rate_targets(targets, 1, 1, "DL")
    elif directions != {"UL"}:
        return inside, {}
    return inside, {m["key"]: m for m in window_metrics(inside, targets)}


def ue_rows(run_dir, meta):
    """One dict per UE of the run: final-window values and whether every target is met."""
    samples = read_jsonl(Path(run_dir) / "samples.jsonl")
    window = meta.get("finalWindow") or {}
    result = []
    for demand in meta.get("demands") or []:
        rows = sorted((r for r in samples if r["demandId"] == demand["demandId"] and r["ueId"] == demand["ueId"]),
                      key=lambda r: r["sequence"])
        inside, found = final_window_metrics(rows, targets_for(demand), window.get("start", 0), window.get("end", 0))
        row = dict(run=meta["key"], load=meta["load"], policy=meta["policy"], rep=meta["rep"], ueId=demand["ueId"],
                   quality=demand["qualityLevel"], sendMbps=demand["traffic"]["loadParameters"]["targetSendRateBps"] / 1e6,
                   samplesInWindow=len(inside))
        for key in KEYS:
            row[key] = (found.get(key) or {}).get("value")
            row[key + "_met"] = (found.get(key) or {}).get("met")
        row["rate_mbps"] = None if row["rate"] is None else row["rate"] / 1e6
        row["loss_pct"] = None if row["loss"] is None else row["loss"] * 100
        flags = [row[key + "_met"] for key in KEYS]
        row["all_met"] = None if None in flags else all(flags)
        result.append(row)
    return result


def recorded_decisions(obs):
    """Older exports record installation under changes rather than on the decision itself."""
    installed = {c["decisionId"]: c.get("installed") for c in obs.get("changes") or [] if c.get("decisionId")}
    return [dict(applied=installed.get(d.get("id"))) | d for d in obs.get("decisions") or []]


def decision_rows(run_dir):
    """Decisions of the run (observation-view decisions, newest data) as dicts."""
    return recorded_decisions(read_json(Path(run_dir) / "decisions.json") or {})


def applied_changes(decisions):
    changes = [d for d in decisions if d.get("action") not in (None, "hold")]
    applied = [d for d in changes if d.get("applied") is True]
    known = decisions and all(isinstance(d.get("applied"), bool) for d in changes)
    return applied, len(applied) if known else None


def action_cost(run_dir, meta):
    """Actions of the run: count, first action time since submit, UE disconnect seconds, sample gaps, outcomes."""
    decisions = decision_rows(run_dir)
    ai_events = read_json(Path(run_dir) / "ai_events.json", []) or []
    round_events = (read_json(Path(run_dir) / "round_events.json", {}) or {}).get("events") or []
    samples = read_jsonl(Path(run_dir) / "samples.jsonl")
    acted, count = applied_changes(decisions)
    outcomes = {}
    for d in acted:
        outcomes[d.get("outcome") or "unknown"] = outcomes.get(d.get("outcome") or "unknown", 0) + 1
    # Bound each attempt by the next move of the same UE. A missing receipt must
    # not let two attempts claim the same deregistration or sample gap.
    owners = {r["demandId"]: r["ueId"] for r in samples}
    owners.update({d["demandId"]: d["ueId"] for d in meta.get("demands") or []})
    moves = defaultdict(dict)
    for event in ai_events:
        choice = event.get("inputSummary") or {}
        if event.get("status") != "applying" or choice.get("kind") != "reattach_ue":
            continue
        at = _epoch(event.get("at") or event.get("timestamp"))
        key = choice.get("demandId")
        if at is not None and key in owners:
            moves[owners[key]].setdefault(event.get("actionId") or at, (at, key))
    journal = defaultdict(list)
    for event in round_events:
        if event.get("at") and event.get("kind") in ("net.ue.deregistered", "net.ue.pdu_established"):
            ue = event.get("ueId") or str(event.get("text", "")).split(" ")[0]
            journal[ue].append((event["at"] / 1000, event["kind"]))
    disconnect, gaps = [], []
    for ue, attempts in moves.items():
        ordered = sorted(attempts.values())
        for i, (at, key) in enumerate(ordered):
            end = ordered[i + 1][0] if i + 1 < len(ordered) else math.inf
            down = min((t for t, k in journal[ue] if k == "net.ue.deregistered" and at <= t < end), default=None)
            if down is not None:
                up = min((t for t, k in journal[ue] if k == "net.ue.pdu_established" and down < t < end), default=None)
                if up is not None:
                    disconnect.append(round(up - down, 1))
            times = [r["sampledAt"] for r in samples if r["demandId"] == key and r["ueId"] == ue]
            before = max((t for t in times if t <= at), default=None)
            after = min((t for t in times if at < t < end), default=None)
            if before is not None and after is not None:
                gaps.append(round(after - before, 1))
    submitted = meta.get("submittedAt")
    first = min((_epoch(d.get("at")) for d in acted if _epoch(d.get("at"))), default=None)
    skip = {}
    for d in decisions:
        if d.get("skipReason"):
            skip[d["skipReason"]] = skip.get(d["skipReason"], 0) + 1
    return dict(actions=count, firstActionS=None if first is None or submitted is None else round(first - submitted, 1),
                disconnectS=disconnect, gapS=gaps, outcomes=outcomes, decisionsTotal=len(decisions), skipReasons=skip,
                policies=sorted({d.get("decisionPolicy") for d in decisions if d.get("decisionPolicy")}))


def _epoch(value):
    """Epoch seconds from the API's timestamps (ISO strings, epoch seconds or milliseconds); None when unknown."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return value / 1000 if value > 1e11 else float(value)
    from datetime import datetime
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def host_stats(run_dir):
    rows = read_jsonl(Path(run_dir) / "host.jsonl")
    psi = [r["psiAvg10"] for r in rows if r.get("psiAvg10") is not None]
    load = [r["load1"] for r in rows if r.get("load1") is not None]
    return dict(psiMedian=statistics.median(psi) if psi else None, psiMax=max(psi) if psi else None, loadMax=max(load) if load else None)


def reversals(applied):
    """Count A -> B -> A for consecutive readbacks of the same resource. Missing receipts break the chain."""
    previous = {}
    seen = count = 0
    for d in applied:
        kind = d["action"]
        r = d.get("readback") or (d.get("trace") or {}).get("receipt") or {}
        choice = d.get("choice") or {}
        subject = r.get("ueId") or r.get("demandId") or choice.get("demandId")
        if kind == "steer_session":
            move = r.get("upf") or ((d.get("evidence") or {}).get("steer") or {}).get("upf") or {}
            before, after = move.get("before"), move.get("after")
        elif kind == "update_qos":
            before, after = r.get("beforeAmbrKbps"), r.get("afterAmbrKbps")
            if subject and r.get("pduSessionId") is not None:
                subject = (subject, r["pduSessionId"])
        elif kind == "scale_nf":
            subject = r.get("component") or choice.get("deployment")
            before, after = ((r.get(side) or {}).get("replicas") for side in ("before", "after"))
        elif kind in ("deploy_upf", "drain_upf"):
            subject = choice.get("slot") or r.get("slotId")
            before, after = kind == "drain_upf", kind == "deploy_upf"
            kind = "upf_slot"
        elif kind in ("reattach_ue", "place_application"):
            if kind == "place_application":
                subject = r.get("demandId") or choice.get("demandId")
            key = "actualGnbId" if kind == "reattach_ue" else "applicationSite"
            before, after = ((r.get(side) or {}).get(key) for side in ("before", "after"))
        else:
            continue
        if not subject or before is None or after is None:
            previous.clear()
            continue
        seen += 1
        key = kind, subject
        count += before != after and previous.get(key) == (after, before)
        previous[key] = before, after
    return count, seen


def observed_run(data):
    """Usage and trace subtotals can cover fewer decisions than the verdict."""
    obs = data.get("observation") or data.get("observability") or data
    choices = {e["actionId"]: e["inputSummary"] for e in data.get("events") or [] if e.get("actionId") and e.get("inputSummary")}
    decisions = sorted((dict(d, choice=d.get("choice") or choices.get(d.get("id"))) for d in recorded_decisions(obs)),
                       key=lambda d: d.get("cycle", 0))
    applied, count = applied_changes(decisions)
    reversed_count, receipts = reversals(applied)
    evidence = [d.get("evidence") or {} for d in decisions]
    totals = [e["negotiation"]["totals"] for e in evidence if (e.get("negotiation") or {}).get("totals")]
    # A recorded deterministic route used no model. Missing telemetry for an AI route is still unknown.
    usage = []
    for d, e in zip(decisions, evidence):
        assessment = d.get("assessment") or {}
        measured_usage = (e.get("negotiation") or {}).get("totals") or assessment.get("modelUsage")
        if measured_usage:
            usage.append(measured_usage)
        elif assessment.get("route") in ("fast", "greedy", "proactive", "rule", "hold"):
            usage.append(dict(modelCalls=0, toolCalls=0, inputTokens=0, outputTokens=0, attemptsWithoutUsage=0, seconds=0))
    steps = [s for d in decisions for s in (d.get("trace") or {}).get("steps", []) if not s.get("running")]
    routes = Counter((d.get("assessment") or {}).get("route") for d in decisions if (d.get("assessment") or {}).get("route"))
    assessments = [d["assessment"] for d in decisions if (d.get("assessment") or {}).get("ranking")]
    shadows = [dict(greedy=a["ranking"][0]["candidateId"], domainOnly=a.get("domainOnly"),
                    beforeConstraints=a.get("beforeConstraints", a["ranking"][0]["candidateId"]),
                    filteredCount=a.get("filteredCount")) for a in assessments]
    skips = Counter(d["skipReason"] for d in decisions if d.get("skipReason"))
    policies = {d["decisionPolicy"] for d in decisions if d.get("decisionPolicy")}
    city = obs.get("city") or {}
    if city.get("policy"):
        policies.add(city["policy"])
    verdict = obs.get("verdict") or {}
    counts = verdict.get("counts") or {}
    categories = ("met", "not_met", "undecided")
    valid = all(type(counts.get(k)) is int and counts[k] >= 0 for k in categories)
    n = sum(counts[k] for k in categories) if valid else 0
    votes = Counter(r.get("verdict") for r in verdict.get("perUe") or [])
    complete = n and not counts["undecided"] and (not votes or votes == Counter(counts))
    impacts = [d["impact"] for d in applied if (d.get("impact") or {}).get("status") == "complete"]
    effects = [{k: a.get(k) for k in ("utilityDelta", "violationUeSeconds", "collateralUes", "newViolations")} for a in impacts]
    measured = [a["utilityDelta"] for a in impacts if a.get("utilityDelta") is not None]
    gains = sum(v > 0 for v in measured)
    # Cost per gain needs the entire run, including failed attempts, holds and missing telemetry.
    complete_cost = (len(usage) == len(decisions) and len(measured) == count
                     and all(t.get("attemptsWithoutUsage") == 0 and t.get("inputTokens") is not None
                             and t.get("outputTokens") is not None for t in usage))
    return dict(roundId=obs.get("roundId"), policy=next(iter(policies)) if len(policies) == 1 else None,
                ues=n or len(city.get("demands") or []) or None, verdictCounts=counts,
                attainment=counts["met"] / n if complete else None,
                decisions=len(decisions), applied=count,
                outcomes=Counter(d.get("outcome") or "unknown" for d in applied), completeImpacts=effects,
                tokensPerPositiveImpact=(sum(t["inputTokens"] + t["outputTokens"] for t in usage) / gains
                                         if complete_cost and gains else None),
                reversals=reversed_count if receipts else None, comparableReadbacks=receipts,
                shadowChoices=shadows, changedGreedyChoice=sum(s["greedy"] != s["beforeConstraints"] for s in shadows) if shadows else None,
                routes=routes, hybridFallbacks=routes["hybrid_fallback"] if routes else None, skips=skips,
                insufficientSamples=skips["insufficient_samples"] if decisions else None,
                decisionsWithEvidence=sum(bool(e) for e in evidence),
                validationErrors=sum(bool(e.get("validationError")) for e in evidence) if any(evidence) else None,
                negotiationErrors=sum(e.get("negotiationOutcome") in ("failed", "timeout", "error") for e in evidence) if any(evidence) else None,
                reportedNegotiations=len(totals), agentSteps=len(steps), runningSteps=sum(
                    bool(s.get("running")) for d in decisions for s in (d.get("trace") or {}).get("steps", [])),
                agentErrors=sum(bool(s.get("error")) for s in steps) if steps else None,
                toolErrors=sum(bool(t.get("failed")) for s in steps for t in s.get("tools", [])) if steps else None,
                **{k: sum(t[k] for t in usage) if usage and all(t.get(k) is not None for t in usage) else None
                   for k in ("modelCalls", "toolCalls", "inputTokens", "outputTokens", "seconds", "attemptsWithoutUsage")})


def legacy_round_matches(directory, meta, data, matrix):
    """Old exports lack decisions.roundId. Bind them via the round's AI events and saved snapshot."""
    rid = meta.get("roundId")
    draft = meta.get("draft") or {}
    template = matrix.get("loads", {}).get(meta.get("load"))
    if not (rid and template and draft.get("scenarioRunId") == rid
            and draft.get("serviceDemands") == meta.get("demands") == build_demands(template)):
        return False
    snapshot = read_json(directory / "snapshot.json") or {}
    if snapshot.get("roundId") != rid or snapshot.get("decisionPolicy") != meta.get("policy"):
        return False
    events = read_json(directory / "ai_events.json") or []
    ids = {e["actionId"] for e in events if e.get("actionId") and e.get("id", "").startswith(rid + ":")}
    decisions = data.get("decisions") or []
    return len(ids) == len(decisions) > 0 and ids == {d.get("id") for d in decisions}


def complete_window(window, duration):
    if not isinstance(window, dict) or not all(type(v) in (int, float) and math.isfinite(v)
                                               for v in (duration, window.get("start"), window.get("end"))):
        return False
    return duration > 0 and window["end"] - window["start"] + 0.001 >= duration


def paired_report(root):
    runs, pairs = [], []
    matrix = read_json(Path(root) / "matrix.json") or {}
    for done in sorted((Path(root) / "runs").glob("*/done.json")):
        meta = read_json(done) or {}
        data = read_json(done.with_name("decisions.json"), {}) or {}
        row = observed_run(data)
        plan = meta.get("demands") or []
        city = meta.get("cityDefinitionRef") or (meta.get("draft") or {}).get("cityDefinitionRef")
        rid = meta.get("roundId")
        duration = meta.get("finalWindowS")
        window = meta.get("finalWindow") or {}
        if ("roundId" not in data and "finalWindowS" not in meta
                and legacy_round_matches(done.parent, meta, data, matrix)):
            duration = matrix.get("finalWindowS")
            row.update(roundId=rid, roundIdSource="snapshot_and_events")
        entries = (data.get("verdict") or {}).get("perUe") or []
        reason = None
        if meta.get("ok") is not True or not window:
            reason = "unfinished"
        elif not (rid and city and plan and meta.get("key") and meta.get("load") and meta.get("rep") and duration):
            reason = "incomplete_plan"
        elif not complete_window(window, duration):
            reason = "incomplete_window"
        elif row["roundId"] != rid or row["policy"] not in POLICY_ORDER or row["policy"] != meta.get("policy"):
            reason = "round_or_policy_mismatch"
        elif (row["ues"] != len(plan) or row["attainment"] is None or
              Counter((r.get("ueId"), r.get("demandId")) for r in entries) !=
              Counter((d.get("ueId"), d.get("demandId")) for d in plan)):
            reason = "incomplete_verdict"
        seed = meta.get("workloadSeed", meta.get("seed"))
        version = meta.get("experimentVersion")
        if not reason and (("workloadSeed" in matrix and matrix["workloadSeed"] != seed)
                           or ("experimentVersion" in matrix and matrix["experimentVersion"] != version)):
            reason = "manifest_mismatch"
        workload = digest([city, plan, duration, meta.get("stage"), meta.get("modelVersion"), meta.get("modelSettings")])
        row.update(run=meta.get("key") or done.parent.name, load=meta.get("load"), rep=meta.get("rep"),
                   seed=seed, experimentVersion=version, workload=workload, requestedPolicy=meta.get("policy"), excluded=reason)
        runs.append(row)
    counts = Counter(row.get("roundId") for row in runs)
    for row in runs:
        if not row["excluded"] and counts[row["roundId"]] > 1:
            row["excluded"] = "duplicate_round"
    deltas = defaultdict(list)
    for a, b in matched(runs, POLICY_ORDER):
        diff = b["attainment"] - a["attainment"]
        pairs.append(dict(baseline=a["run"], candidate=b["run"], rep=a["rep"], seed=a["seed"],
                          experimentVersion=a["experimentVersion"], delta=diff))
        deltas[a["load"], a["workload"], a["experimentVersion"], a["policy"], b["policy"]].append(diff)
    summary = []
    for (load, fingerprint, version, base, candidate), values in deltas.items():
        median, low, high = bootstrap_median(values)
        wins, losses = sum(x > 0 for x in values), sum(x < 0 for x in values)
        n = wins + losses
        # Two-sided exact paired sign test, excluding ties. One independent pair per repeat.
        p = min(1., 2 * sum(math.comb(n, i) for i in range(min(wins, losses) + 1)) / 2**n) if n else None
        summary.append(dict(load=load, workload=fingerprint, experimentVersion=version, baseline=base, candidate=candidate, pairs=len(values),
                            wins=wins, losses=losses, ties=len(values)-n, signTestP=p,
                            meanDelta=statistics.mean(values), sdDelta=statistics.stdev(values) if len(values)>1 else None,
                            medianDelta=median, bootstrap95=[low, high] if len(values) >= 2 else None))
    if not runs:
        raise ValueError(f"no runs under {root}")
    return dict(comparable=bool(pairs), runs=runs, pairs=pairs, attainmentByRun=summary)


def load_runs(root):
    runs, ues = [], []
    matrix = read_json(Path(root) / "matrix.json") or {}
    for done in sorted((Path(root) / "runs").glob("*/done.json")):
        meta = read_json(done)
        if not meta or not meta.get("finalWindow"):
            continue
        run_dir = done.parent
        duration = meta.get("finalWindowS", matrix.get("finalWindowS"))
        complete = complete_window(meta["finalWindow"], duration)
        excluded = None if complete else "incomplete_window"
        if meta.get("ok") is not True:
            excluded = "unfinished"
        rows = ue_rows(run_dir, meta if complete else dict(meta, finalWindow={}))
        for row in rows:
            row["excluded"] = excluded
        cost = action_cost(run_dir, meta)
        host = host_stats(run_dir)
        met = sum(1 for r in rows if r["all_met"])
        missing = sum(r["all_met"] is None for r in rows)
        runs.append(dict(run=meta["key"], load=meta["load"], policy=meta["policy"], rep=meta["rep"], roundId=meta.get("roundId"),
                         ok=meta.get("ok"), excluded=excluded, ues=len(rows), ues_met=met, ues_undecided=missing,
                         attainment=met / len(rows) if rows and not missing and not excluded else None,
                         actions=cost["actions"], firstActionS=cost["firstActionS"], disconnectS=cost["disconnectS"], gapS=cost["gapS"],
                         outcomes=cost["outcomes"], skipReasons=cost["skipReasons"], decisionPolicies=cost["policies"],
                         psiMedian=host["psiMedian"], psiMax=host["psiMax"], loadMax=host["loadMax"],
                         psiHigh=bool(host["psiMax"] and host["psiMax"] > PSI_HIGH), aiWaitS=meta.get("aiWaitS"), cleanedS=meta.get("cleanedS"),
                         durationS=meta.get("durationS"), psiWaitS=meta.get("psiWaitS")))
        ues += rows
    return runs, ues


# ---------------------------------------------------------------------------------------------------- outputs
def pct(value):
    return "-" if value is None else f"{value * 100:.0f}%"


def table1(ues, loads):
    """{(load, policy): (k, n, low, high)} pooled over UEs with a complete window."""
    cells = {}
    for load in loads:
        for policy in POLICY_ORDER:
            rows = [r for r in ues if r["load"] == load and r["policy"] == policy
                    and not r.get("excluded") and r["all_met"] is not None]
            if rows:
                k = sum(1 for r in rows if r["all_met"])
                cells[(load, policy)] = (k, len(rows), *wilson(k, len(rows)))
    return cells


def write_csv(path, rows, fields=None):
    fields = fields or sorted({k for r in rows for k in r})
    with open(path, "w", newline="", encoding="utf8") as out:
        writer = csv.DictWriter(out, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: json.dumps(v, ensure_ascii=False) if isinstance(v, (list, dict)) else v for k, v in row.items()})


def fmt(triple, digits=1):
    m, lo, hi = triple
    return "-" if m is None else f"{m:.{digits}f} [{lo:.{digits}f}, {hi:.{digits}f}]"


def write_table1(out, cells, loads):
    lines = ["| 負載 | " + " | ".join(POLICY_NAMES[p] for p in POLICY_ORDER) + " |", "|---|" + "---|" * len(POLICY_ORDER)]
    csv_rows = []
    for load in loads:
        cols = []
        for policy in POLICY_ORDER:
            if (load, policy) in cells:
                k, n, lo, hi = cells[(load, policy)]
                cols.append(f"{k}/{n} = {pct(k / n)} [{pct(lo)}, {pct(hi)}]")
                csv_rows.append(dict(load=load, policy=policy, met=k, ues=n, rate=k / n, wilson_low=lo, wilson_high=hi))
            else:
                cols.append("-")
        lines.append(f"| {load} | " + " | ".join(cols) + " |")
    lines.append("")
    lines.append("各格只統計成功結束且觀測時間足夠的回合，列出有完整資料的 UE 達標比例與 Wilson 95% 信賴區間。速率、掉包與 RTT p95 需全部達標。排除原因及缺資料的 UE 數見 runs.csv。")
    (out / "table1.md").write_text("\n".join(lines) + "\n", encoding="utf8")
    write_csv(out / "table1.csv", csv_rows, ["load", "policy", "met", "ues", "rate", "wilson_low", "wilson_high"])


def write_table2(out, runs, ues, load):
    runs = [r for r in runs if not r.get("excluded")]
    ues = [r for r in ues if not r.get("excluded")]
    lines = [f"表 2:{load} 次要指標與代價(中位數 [bootstrap 95% CI];速率/掉包/RTT 為各 UE 最後窗口值)", "",
             "| 策略 | 次數 | UE 速率 Mbps | UE 掉包 % | UE RTT p95 ms | 動作次數/次 | 斷線秒 | 樣本空窗秒 | 判定分布 | 最高 PSI |", "|---|---|---|---|---|---|---|---|---|---|"]
    csv_rows = []
    # A load name may occur in several independent stages. Keep every stage and UE count separate.
    names = sorted({r["load"] for r in runs if r["load"] == load or re.fullmatch(rf"S\d+-{re.escape(load)}-\d+ue", r["load"])})
    for name, policy in product(names, POLICY_ORDER):
        mine = [r for r in runs if r["load"] == name and r["policy"] == policy]
        rows = [r for r in ues if r["load"] == name and r["policy"] == policy]
        if not mine:
            continue
        rate = bootstrap_median([r["rate_mbps"] for r in rows])
        loss = bootstrap_median([r["loss_pct"] for r in rows])
        rtt = bootstrap_median([r["rtt_p95"] for r in rows])
        acts = bootstrap_median([r["actions"] for r in mine])
        down = bootstrap_median([x for r in mine for x in r["disconnectS"]])
        gap = bootstrap_median([x for r in mine for x in r["gapS"]])
        outcomes = {}
        for r in mine:
            for k, v in r["outcomes"].items():
                outcomes[k] = outcomes.get(k, 0) + v
        dist = ", ".join(f"{k} {v}" for k, v in sorted(outcomes.items())) or "-"
        psi_max = max((r["psiMax"] for r in mine if r["psiMax"] is not None), default=None)
        flagged = sum(1 for r in mine if r["psiHigh"])
        label = POLICY_NAMES[policy] if name == load else f"{name} {POLICY_NAMES[policy]}"
        lines.append(f"| {label} | {len(mine)} | {fmt(rate, 2)} | {fmt(loss, 2)} | {fmt(rtt, 0)} | {fmt(acts)} | {fmt(down)} | {fmt(gap)} | {dist} | "
                     f"{'-' if psi_max is None else f'{psi_max:.0f}'}{f' ({flagged} 次 > {PSI_HIGH:.0f})' if flagged else ''} |")
        csv_rows.append(dict(load=name, policy=policy, runs=len(mine), rate_mbps=rate[0], rate_low=rate[1], rate_high=rate[2],
                             loss_pct=loss[0], loss_low=loss[1], loss_high=loss[2], rtt_p95_ms=rtt[0], rtt_low=rtt[1], rtt_high=rtt[2],
                             actions_median=acts[0], disconnect_s_median=down[0], gap_s_median=gap[0], outcomes=outcomes, psi_max=psi_max))
    (out / "table2.md").write_text("\n".join(lines) + "\n", encoding="utf8")
    write_csv(out / "table2.csv", csv_rows)


def svg_chart(cells, loads):
    colors = {"hold": "#8c8c8c", "rule": "#3b78c3", "ai": "#d9822b", "greedy": "#9271ad",
              "negotiate": "#218776", "hybrid": "#b94354", "proactive": "#695a37"}
    width, height, left, top, bottom = max(850, 80 + 300 * len(loads)), 360, 60, 30, 60
    plot_h, plot_w = height - top - bottom, width - left - 20
    group = plot_w / max(1, len(loads))
    bar = group * 0.7 / len(POLICY_ORDER)
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" font-family="sans-serif" font-size="12">',
             f'<rect width="{width}" height="{height}" fill="white"/>']
    for tick in range(0, 101, 20):
        y = top + plot_h * (1 - tick / 100)
        parts.append(f'<line x1="{left}" y1="{y:.1f}" x2="{width - 20}" y2="{y:.1f}" stroke="#ddd"/><text x="{left - 8}" y="{y + 4:.1f}" text-anchor="end">{tick}%</text>')
    for gi, load in enumerate(loads):
        x0 = left + gi * group + group * 0.15
        for pi, policy in enumerate(POLICY_ORDER):
            if (load, policy) not in cells:
                continue
            k, n, lo, hi = cells[(load, policy)]
            x = x0 + pi * bar
            h = plot_h * k / n
            parts.append(f'<rect x="{x:.1f}" y="{top + plot_h - h:.1f}" width="{bar * 0.9:.1f}" height="{h:.1f}" fill="{colors[policy]}"/>')
            cx = x + bar * 0.45
            parts.append(f'<line x1="{cx:.1f}" y1="{top + plot_h * (1 - hi):.1f}" x2="{cx:.1f}" y2="{top + plot_h * (1 - lo):.1f}" stroke="black"/>')
            parts.append(f'<text x="{cx:.1f}" y="{top + plot_h + 14}" text-anchor="middle" font-size="10">{k}/{n}</text>')
        parts.append(f'<text x="{x0 + bar * len(POLICY_ORDER) / 2:.1f}" y="{height - 28}" text-anchor="middle" font-size="13">{load}</text>')
    for i, policy in enumerate(POLICY_ORDER):
        parts.append(f'<rect x="{left + i * 110}" y="{height - 18}" width="12" height="12" fill="{colors[policy]}"/><text x="{left + i * 110 + 16}" y="{height - 8}">{POLICY_NAMES[policy]}</text>')
    parts.append(f'<text x="14" y="{top + plot_h / 2}" transform="rotate(-90 14 {top + plot_h / 2})" text-anchor="middle">最終達標率(UE)</text></svg>')
    return "\n".join(parts)


def write_figure(out, cells, loads):
    (out / "figure_attainment.svg").write_text(svg_chart(cells, loads), encoding="utf8")
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return False
    fig, ax = plt.subplots(figsize=(7, 4))
    width = 0.8 / len(POLICY_ORDER)
    for pi, policy in enumerate(POLICY_ORDER):
        xs, ys, errs = [], [], [[], []]
        for gi, load in enumerate(loads):
            if (load, policy) in cells:
                k, n, lo, hi = cells[(load, policy)]
                xs.append(gi + (pi - (len(POLICY_ORDER) - 1) / 2) * width)
                ys.append(k / n * 100)
                errs[0].append((k / n - lo) * 100)
                errs[1].append((hi - k / n) * 100)
        ax.bar(xs, ys, width, yerr=errs, capsize=3, label=POLICY_NAMES[policy])
    ax.set_xticks(range(len(loads)))
    ax.set_xticklabels(loads)
    ax.set_ylabel("final attainment (% of UEs)")
    ax.set_ylim(0, 105)
    ax.legend()
    fig.tight_layout()
    fig.savefig(out / "figure_attainment.png", dpi=150)
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("root", nargs="?", help="experiment directory written by run_matrix.py")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--paired", action="store_true", help="JSON with paired run deltas and bootstrap median 95%% CI")
    mode.add_argument("--snapshots", nargs="+", type=Path, help="describe observation snapshots without assuming pairing")
    parser.add_argument("--secondary-load", default="L3")
    args = parser.parse_args()
    if args.snapshots:
        rows = [dict(observed_run(json.loads(p.read_text(encoding="utf-8-sig"))), file=p.name) for p in args.snapshots]
        print(json.dumps(dict(runs=rows, pairs=[], reason="no_run_plan"), indent=2))
        return
    if not args.root:
        parser.error("a matrix directory is required")
    root = Path(args.root)
    if args.paired:
        print(json.dumps(paired_report(root), indent=2))
        return
    runs, ues = load_runs(root)
    if not runs:
        sys.exit("no finished runs with a final window under " + str(root))
    out = root / "analysis"
    out.mkdir(exist_ok=True)
    loads = sorted({r["load"] for r in runs})
    write_csv(out / "runs.csv", runs, ["run", "load", "policy", "rep", "roundId", "ok", "ues", "ues_met", "attainment", "actions", "firstActionS",
                                       "disconnectS", "gapS", "outcomes", "skipReasons", "decisionPolicies", "psiMedian", "psiMax", "loadMax",
                                       "psiHigh", "psiWaitS", "aiWaitS", "cleanedS", "durationS", "ues_undecided", "excluded"])
    write_csv(out / "ues.csv", ues, ["run", "load", "policy", "rep", "ueId", "quality", "sendMbps", "samplesInWindow", "rate_mbps", "rate_met",
                                     "loss_pct", "loss_met", "rtt_p95", "rtt_p95_met", "all_met", "excluded"])
    cells = table1(ues, loads)
    write_table1(out, cells, loads)
    write_table2(out, runs, ues, args.secondary_load)
    png = write_figure(out, cells, loads)
    print(f"{len(runs)} runs, {len(ues)} UE rows -> {out}")
    print("files:", ", ".join(sorted(p.name for p in out.iterdir())), "" if png else "(matplotlib missing: SVG only)")
    print((out / "table1.md").read_text(encoding="utf8"))


if __name__ == "__main__":
    main()
