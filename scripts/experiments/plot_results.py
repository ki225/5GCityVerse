#!/usr/bin/env python3
"""Write an SVG for the common receiver-trial cohort. python scripts/experiments/plot_results.py comparison.json chart.svg"""
import argparse
import json
from pathlib import Path
from xml.etree import ElementTree as ET

LABELS = {"A": "Rules", "B": "Single agent", "C": "Parallel domains", "D": "Full review", "E": "Conflict-driven"}


def chart(report, stratum="overall"):
    if report.get("kind") != "paired_receiver_scores" or report.get("source") not in ("measured", "synthetic"):
        raise ValueError("Use a comparison of graded receiver trials")
    rows = [r for r in report["commonCohort"] if r["stratum"] == stratum]
    root = ET.Element("svg", xmlns="http://www.w3.org/2000/svg", viewBox="0 0 1240 620", width="1240", height="620",
                      role="img", **{"aria-labelledby": "chart-title chart-description"})
    title = "Network service trial outcomes"
    ET.SubElement(root, "title", id="chart-title").text = title
    synthetic = report["source"] == "synthetic"
    provenance = "SYNTHETIC FIXTURE  /  NO NETWORK CLAIM" if synthetic else "RECEIVER MEASUREMENTS"
    ET.SubElement(root, "desc", id="chart-description").text = (
        f"{provenance}. {stratum}. Mean cost, p95 decision time and sustained success on the same matched trials.")
    text_style = {"font-family": "Inter, system-ui, sans-serif"}

    def text(x, y, value, size=16, color="#152b41", weight=500, anchor="start"):
        ET.SubElement(root, "text", x=str(x), y=str(y), fill=color, **text_style,
                      **{"font-size": str(size), "font-weight": str(weight), "text-anchor": anchor}).text = str(value)

    def box(x, y, width, height, color, radius=0):
        ET.SubElement(root, "rect", x=str(x), y=str(y), width=f"{width:.2f}", height=str(height), fill=color, rx=str(radius))

    box(0, 0, 1240, 620, "#f5f8fb")
    text(42, 43, provenance, 14, "#9a460d" if synthetic else "#046751", 750)
    text(1198, 43, stratum.upper().replace("_", " "), 14, "#51647a", 700, "end")
    text(42, 90, title, 34, weight=750)
    if not rows:
        text(42, 170, "No complete matched cohort for these groups and this stratum.", 21)
        return ET.tostring(root, encoding="unicode")
    text(42, 122, f"{rows[0]['n']} matched trials per arm, including holds, timeouts and missing measurements.", 17, "#435870")
    columns = [
        ("meanCostUsd", "Mean cost", "USD per trial", "#4d60ae", lambda v: f"${v:.5g}"),
        ("p95Seconds", "Decision p95", "seconds", "#217490", lambda v: f"{v:.4g} s"),
        ("successRate", "Sustained success", "all required targets", "#007b62", lambda v: f"{v:.1%}"),
    ]
    text(42, 170, "Decision process", 19, weight=700)
    text(42, 194, "holds / trials", 14, "#51647a")
    for index, row in enumerate(rows):
        y = 213 + 60 * index
        box(30, y, 1180, 55, "#ffffff", 8)
        text(46, y + 33, row["policy"], 19, "#476179", 750)
        text(80, y + 24, LABELS[row["policy"]], 17, weight=650)
        holds = row["noChangeRuns"] if row["noChangeRuns"] is not None else "?"
        text(80, y + 44, f"{holds} / {row['n']}", 14, "#526a81")
    for col, (metric, label, unit, color, fmt) in enumerate(columns):
        x = 282 + col * 307
        maximum = 1 if metric == "successRate" else max((r[metric] or 0 for r in rows), default=0)
        text(x, 170, label, 19, weight=700)
        text(x, 194, unit, 14, "#51647a")
        for index, row in enumerate(rows):
            y, value = 241 + index * 60, row[metric]
            if value is not None:
                box(x, y - 7, 191, 14, "#e6edf3", 5)
                box(x, y - 7, 191 * value / (maximum or 1), 14, color, 5)
            text(x + 280, y + 6, fmt(value) if value is not None else "N/A", 16, color, 700, "end")
    main = next((c for c in report["comparisons"] if c["stratum"] == stratum
                 and c["baseline"] == "B" and c["candidate"] == "E"), None)
    if main and main["pairs"] == rows[0]["n"]:
        bounds = main["bootstrap95"]
        interval = f"{100 * bounds[0]:+.1f} to {100 * bounds[1]:+.1f} pp" if bounds else "unavailable for one pair"
        text(42, 551, f"E − B   {100 * main['successDelta']:+.1f} percentage points     ·     95% paired interval {interval}"
                      f"     ·     {main['pairs']} available B/E pairs", 17, weight=650)
    text(42, 588, "Each column uses its own scale. N/A indicates incomplete cost or latency records.", 15, "#526a81")
    return ET.tostring(root, encoding="unicode")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("comparison", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--stratum", default="overall")
    args = parser.parse_args()
    args.output.write_text(chart(json.loads(args.comparison.read_text(encoding="utf8")), args.stratum), encoding="utf8")
