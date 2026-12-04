#!/usr/bin/env python3
"""Analyse the raw data of run_matrix.py: CSVs, table 1 (final target rate with Wilson CI), table 2 (L3 secondary metrics and
cost with bootstrap CI), and a bar chart (PNG when matplotlib is available, always an SVG).

Run it with the backend's Python (it imports the backend's window_metrics so the final window is judged by the same code as
the round verdict):

    ~/.venvs/5gcityverse-onprem/bin/python scripts/experiments/analyze.py docs/experiments/<dir> [--secondary-load L3]

Writes into <dir>/analysis/: runs.csv, ues.csv, table1.md/.csv, table2.md/.csv, figure_attainment.svg (+ .png).
"""
import argparse
import csv
import json
import math
import random
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))

POLICY_ORDER = ["hold", "rule", "ai"]
POLICY_NAMES = {"hold": "P0 不動作", "rule": "P1 規則", "ai": "P2 AI"}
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
    return max(0.0, centre - half), min(1.0, centre + half)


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
        return json.loads(Path(path).read_text(encoding="utf8"))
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
    from backend.onprem.domain.scenarios.round_verdict import window_metrics
    inside = [r for r in rows if start <= r["sampledAt"] <= end]
    found = {m["key"]: m for m in window_metrics(inside, targets)} if inside else {}
    return inside, found


def ue_rows(run_dir, meta):
    """One dict per UE of the run: final-window values and whether every target is met."""
    samples = read_jsonl(Path(run_dir) / "samples.jsonl")
    window = meta.get("finalWindow") or {}
    result = []
    for demand in meta.get("demands") or []:
        rows = sorted((r for r in samples if r["demandId"] == demand["demandId"]), key=lambda r: r["sequence"])
        inside, found = final_window_metrics(rows, targets_for(demand), window.get("start", 0), window.get("end", 0))
        row = dict(run=meta["key"], load=meta["load"], policy=meta["policy"], rep=meta["rep"], ueId=demand["ueId"],
                   quality=demand["qualityLevel"], sendMbps=demand["traffic"]["loadParameters"]["targetSendRateBps"] / 1e6,
                   samplesInWindow=len(inside))
        for key in KEYS:
            row[key] = (found.get(key) or {}).get("value")
            row[key + "_met"] = (found.get(key) or {}).get("met")
        row["rate_mbps"] = None if row["rate"] is None else row["rate"] / 1e6
        row["loss_pct"] = None if row["loss"] is None else row["loss"] * 100
        row["all_met"] = all(row[key + "_met"] is True for key in KEYS)
        result.append(row)
    return result


def decision_rows(run_dir):
    """Decisions of the run (observation-view decisions, newest data) as dicts."""
    return (read_json(Path(run_dir) / "decisions.json", {}) or {}).get("decisions") or []


def action_cost(run_dir, meta):
    """Actions of the run: count, first action time since submit, UE disconnect seconds, sample gaps, outcomes."""
    decisions = decision_rows(run_dir)
    ai_events = read_json(Path(run_dir) / "ai_events.json", []) or []
    round_events = (read_json(Path(run_dir) / "round_events.json", {}) or {}).get("events") or []
    samples = read_jsonl(Path(run_dir) / "samples.jsonl")
    acted = [d for d in decisions if d.get("action") not in (None, "hold") and d.get("outcome") != "failed"]
    outcomes = {}
    for d in acted:
        outcomes[d.get("outcome") or "unknown"] = outcomes.get(d.get("outcome") or "unknown", 0) + 1
    applying = {}
    for event in ai_events:
        if event.get("status") == "applying":
            applying[event.get("id", "").split(":")[0]] = event
    disconnect, gaps = [], []
    for event in ai_events:
        choice = event.get("inputSummary") or {}
        if event.get("status") != "applying" or choice.get("kind") != "reattach_ue":
            continue
        at = _epoch(event.get("at") or event.get("timestamp"))
        ue = next((r["ueId"] for r in samples if r["demandId"] == choice.get("demandId")), None)
        if at is None:
            continue
        # disconnect: the UE's AMF deregistration after the action started until its PDU session is established again
        journal = [(e["at"] / 1000, e["kind"], str(e.get("text", "")).split(" ")[0]) for e in round_events if e.get("at")]
        down = next((t for t, kind, who in journal if kind == "net.ue.deregistered" and who == ue and t >= at), None)
        up = next((t for t, kind, who in journal if kind == "net.ue.pdu_established" and who == ue and down is not None and t > down), None)
        if down is not None and up is not None:
            disconnect.append(round(up - down, 1))
        mine_samples = sorted((r["sampledAt"] for r in samples if r["demandId"] == choice.get("demandId")))
        before = [t for t in mine_samples if t <= at]
        after = [t for t in mine_samples if t > at]
        if before and after:
            gaps.append(round(after[0] - before[-1], 1))
    submitted = meta.get("submittedAt")
    first = min((_epoch(d.get("at")) for d in acted if _epoch(d.get("at"))), default=None)
    skip = {}
    for d in decisions:
        if d.get("skipReason"):
            skip[d["skipReason"]] = skip.get(d["skipReason"], 0) + 1
    return dict(actions=len(acted), firstActionS=None if first is None or submitted is None else round(first - submitted, 1),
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


def load_runs(root):
    runs, ues = [], []
    for done in sorted((Path(root) / "runs").glob("*/done.json")):
        meta = read_json(done)
        if not meta or not meta.get("finalWindow"):
            continue
        run_dir = done.parent
        rows = ue_rows(run_dir, meta)
        cost = action_cost(run_dir, meta)
        host = host_stats(run_dir)
        met = sum(1 for r in rows if r["all_met"])
        runs.append(dict(run=meta["key"], load=meta["load"], policy=meta["policy"], rep=meta["rep"], roundId=meta.get("roundId"),
                         ok=meta.get("ok"), ues=len(rows), ues_met=met, attainment=met / len(rows) if rows else None,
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
    """{(load, policy): (k, n, low, high)} pooled over every UE of every run."""
    cells = {}
    for load in loads:
        for policy in POLICY_ORDER:
            rows = [r for r in ues if r["load"] == load and r["policy"] == policy]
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
    lines.append("每格為各次實驗的 UE 合計(達標 UE / UE 數)與 Wilson 95% 信賴區間;達標 = 最後窗口內速率、掉包、RTT p95 全部達標。")
    (out / "table1.md").write_text("\n".join(lines) + "\n", encoding="utf8")
    write_csv(out / "table1.csv", csv_rows, ["load", "policy", "met", "ues", "rate", "wilson_low", "wilson_high"])


def write_table2(out, runs, ues, load):
    lines = [f"表 2:{load} 次要指標與代價(中位數 [bootstrap 95% CI];速率/掉包/RTT 為各 UE 最後窗口值)", "",
             "| 策略 | 次數 | UE 速率 Mbps | UE 掉包 % | UE RTT p95 ms | 動作次數/次 | 斷線秒 | 樣本空窗秒 | 判定分布 | 最高 PSI |", "|---|---|---|---|---|---|---|---|---|---|"]
    csv_rows = []
    for policy in POLICY_ORDER:
        mine = [r for r in runs if r["load"] == load and r["policy"] == policy]
        rows = [r for r in ues if r["load"] == load and r["policy"] == policy]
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
        lines.append(f"| {POLICY_NAMES[policy]} | {len(mine)} | {fmt(rate, 2)} | {fmt(loss, 2)} | {fmt(rtt, 0)} | {fmt(acts)} | {fmt(down)} | {fmt(gap)} | {dist} | "
                     f"{'-' if psi_max is None else f'{psi_max:.0f}'}{f' ({flagged} 次 > {PSI_HIGH:.0f})' if flagged else ''} |")
        csv_rows.append(dict(load=load, policy=policy, runs=len(mine), rate_mbps=rate[0], rate_low=rate[1], rate_high=rate[2],
                             loss_pct=loss[0], loss_low=loss[1], loss_high=loss[2], rtt_p95_ms=rtt[0], rtt_low=rtt[1], rtt_high=rtt[2],
                             actions_median=acts[0], disconnect_s_median=down[0], gap_s_median=gap[0], outcomes=outcomes, psi_max=psi_max))
    (out / "table2.md").write_text("\n".join(lines) + "\n", encoding="utf8")
    write_csv(out / "table2.csv", csv_rows)


def svg_chart(cells, loads):
    colors = {"hold": "#8c8c8c", "rule": "#3b78c3", "ai": "#d9822b"}
    width, height, left, top, bottom = 640, 360, 60, 30, 60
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
    width = 0.25
    for pi, policy in enumerate(POLICY_ORDER):
        xs, ys, errs = [], [], [[], []]
        for gi, load in enumerate(loads):
            if (load, policy) in cells:
                k, n, lo, hi = cells[(load, policy)]
                xs.append(gi + (pi - 1) * width)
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
    parser.add_argument("root", help="experiment directory written by run_matrix.py")
    parser.add_argument("--secondary-load", default="L3")
    args = parser.parse_args()
    root = Path(args.root)
    runs, ues = load_runs(root)
    if not runs:
        sys.exit("no finished runs with a final window under " + str(root))
    out = root / "analysis"
    out.mkdir(exist_ok=True)
    loads = sorted({r["load"] for r in runs})
    write_csv(out / "runs.csv", runs, ["run", "load", "policy", "rep", "roundId", "ok", "ues", "ues_met", "attainment", "actions", "firstActionS",
                                       "disconnectS", "gapS", "outcomes", "skipReasons", "decisionPolicies", "psiMedian", "psiMax", "loadMax",
                                       "psiHigh", "psiWaitS", "aiWaitS", "cleanedS", "durationS"])
    write_csv(out / "ues.csv", ues, ["run", "load", "policy", "rep", "ueId", "quality", "sendMbps", "samplesInWindow", "rate_mbps", "rate_met",
                                     "loss_pct", "loss_met", "rtt_p95", "rtt_p95_met", "all_met"])
    cells = table1(ues, loads)
    write_table1(out, cells, loads)
    write_table2(out, runs, ues, args.secondary_load)
    png = write_figure(out, cells, loads)
    print(f"{len(runs)} runs, {len(ues)} UE rows -> {out}")
    print("files:", ", ".join(sorted(p.name for p in out.iterdir())), "" if png else "(matplotlib missing: SVG only)")
    print((out / "table1.md").read_text(encoding="utf8"))


if __name__ == "__main__":
    main()
