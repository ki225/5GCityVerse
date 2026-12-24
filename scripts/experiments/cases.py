#!/usr/bin/env python3
"""Generate labelled, synthetic RoundViews with the deployed candidate builder and constraints.

python scripts/experiments/cases.py --seeds 7 19 --output snapshots.json
These are inputs, not counterfactual post-action observations.
"""
import argparse
from dataclasses import asdict
import json
from pathlib import Path
import random
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from backend.onprem.agents.tools.round_tools import RoundView
from backend.onprem.domain.intents.quality_targets import QUALITY_THRESHOLDS, quality_targets, target_met
from backend.onprem.orchestration.managed_rounds.action_candidates import build_candidates
from backend.onprem.orchestration.managed_rounds.constraints import constrain
from scripts.experiments.paired import digest

STRATA = {
    "cell-pressure": ("ran", "offered load exceeds serving cell capacity"),
    "session-policing": ("core", "QER policing with spare radio and UPF capacity"),
    "protected-path": ("cross", "shared radio congestion and QER policing, protected UE on the lighter destination"),
    "protected-upf": ("cross", "both alternatives share a protected UPF"),
    "aggregate-gap": ("shared_capacity", "two individually feasible uplink targets exceed one cell budget"),
    "all-met": ("healthy", "all measured targets met"),
    "missing-radio": ("missing_data", "serving cell measurement unavailable"),
    "receipt-mismatch": ("readback", "radio acceptance disagrees with current serving cell"),
    "worse-rtt": ("ran", "lighter cell but worse RTT, no current congestion"),
}


def demand(ue, cell, upf, offered, received, rtt=40, priority="normal", policed=0):
    targets = quality_targets(QUALITY_THRESHOLDS["高品質"], 10000, offered)
    metrics = [dict(key=k, value=v, target=t["threshold"], met=target_met(t, v), sampleCount=5, windowFrom=-8, windowTo=0)
               for k, v, t in zip(("rate", "rtt_p95", "loss"), (received, rtt, 0.0), targets)]
    failed = [m["key"] for m in metrics if not m["met"]]
    return dict(ueId=ue, priority=priority, serviceId="embb", trafficStarted=True, state="running",
                actualGnbId=cell, upfId=upf, pduSessionId=1, pduEstablished=True, direction="UL", offeredBps=offered,
                minimumAmbrKbps=offered * 5 // 4000, upfUsage=dict(policedPercent=policed),
                qualityTargets=targets, sampledAtByMetric={m["key"]: 0 for m in metrics},
                windowQos=dict(stale=False, metrics=metrics), roundVerdict=dict(state="not_met" if failed else "met",
                                                                             failedMetrics=failed, pending=None))


def case(name, seed):
    stratum, cause = STRATA[name]
    rng = random.Random(f"{seed}:{name}")
    cross = stratum == "cross"
    offered = {"core": 400, "shared_capacity": 80, "healthy": 70}.get(stratum, 70 if name == "worse-rtt" else 120)
    received = offered if name in ("worse-rtt", "all-met") else rng.randint(40, 60)
    primary = demand("ue-a", "g0", "home", offered * 10**6, received * 10**6,
                     rtt=165 if name == "worse-rtt" or cross else 40, policed=8 if cross or stratum == "core" else 0)
    demands = {"a": primary}
    if cross:
        demands["b"] = demand("ue-b", "g1", "home" if name == "protected-upf" else "edge", 40_000_000,
                              40_000_000, priority="high")
    elif stratum == "shared_capacity":
        demands["b"] = demand("ue-b", "g0", "home", 80_000_000, 40_000_000)
    cells = {}
    for cell, capacity in (("g0", 1200 if stratum == "core" else 100), ("g1", 400), ("g2", 200)):
        members = [k for k, d in demands.items() if d["actualGnbId"] == cell]
        utilization = sum(demands[k]["offeredBps"] for k in members) / (capacity * 1e6)
        measured = sum(demands[k]["windowQos"]["metrics"][0]["value"] for k in members) / (capacity * 1e6)
        cells[cell] = dict(gnbId=cell, capacityMbps=capacity, demandIds=members, utilization=utilization,
                           measuredUtilization=None if cell == "g0" and name == "missing-radio" else measured,
                           overCapacity=utilization > 1, bottleneck="congested" if utilization > 1 else "not_congested")
    history = []
    if name == "receipt-mismatch":
        history.append(dict(choice=dict(kind="reattach_ue", demandId="a", gnb="g1"), outcome="unverified",
                            readback=dict(acceptedGnbId="g1", actualGnbId="g0")))
    current = "g1" if name == "receipt-mismatch" else "g0"
    options = [dict(gnbId=current, current=True, eligible=True, utilization=cells[current]["utilization"],
                    bottleneck=cells[current]["bottleneck"], modelRttMs=117.42)]
    if stratum in ("ran", "cross", "missing_data", "readback"):
        for target in (["g1", "g2"] if cross else ["g2"]):
            load = cells[target]
            options.append(dict(gnbId=target, eligible=True, modelRttMs=118.65 if name == "worse-rtt" else 70,
                                utilizationIfMoved=load["utilization"] + offered / load["capacityMbps"]))
    primary["accessOptions"] = dict(currentGnbId=current, options=options)
    upfs = {u: dict(capacityMbps=1200, utilization=sum(d["offeredBps"] for d in demands.values()
                                                      if d["upfId"] == u) / 1.2e9) for u in ("home", "edge")}
    pool, excluded = build_candidates(demands, ["reattach_ue", "update_qos"], history, cells)
    pool, blocked, bounds = constrain(demands, cells, history, pool)
    view = RoundView(round_id=f"{name}-{seed}", captured_at=0, demands=demands, gnb_load=cells, candidates=pool,
                     upf_load=upfs, excluded=excluded + blocked, history=history, notes={"rateBounds": bounds},
                     core=dict(available=True))
    snapshot = asdict(view)
    return dict(load=name, seed=seed, stratum=stratum, knownCause=cause, view=snapshot, snapshotHash=digest(snapshot))


def manifest(seeds):
    if not seeds or len(set(seeds)) != len(seeds):
        raise ValueError("Distinct workload seeds required")
    return dict(experimentVersion="cityverse-offline-v1", source="synthetic",
                observationPlan=dict(windowS=60, windows=3, consecutive=2),
                cases=[case(name, seed) for seed in seeds for name in STRATA])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seeds", type=int, nargs="+", default=[7])
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    text = json.dumps(manifest(args.seeds), ensure_ascii=False, indent=2)
    if args.output:
        args.output.write_text(text + "\n", encoding="utf8")
    else:
        print(text)
