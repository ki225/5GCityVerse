#!/usr/bin/env python3
"""Run a paired, decision-only replay. No deployment or execution. Default transport is a local mock.

python scripts/experiments/evaluate.py snapshots.json --output results.json
Only --managed-model sends approved snapshot fields to the configured provider.
"""
import argparse
import asyncio
from copy import deepcopy
import json
from pathlib import Path
import random
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from backend.onprem.agents.model.model_client import OpenAIClient, OpenAIError
from backend.onprem.agents.tools.round_tools import RoundView
from backend.onprem.core import agent_gateway
from backend.onprem.orchestration.managed_rounds.negotiation import HOLD_ID, NegotiationFailed, PROTOCOL
from scripts.experiments.mock_model import mock_client
from scripts.experiments.offline_agents import Session
from scripts.experiments.paired import digest, matched

GROUPS = ("A", "B", "C", "D", "E")


def thaw(snapshot):
    """Preserve time since sampling, including stale samples, with each arm starting its own deadline."""
    data = deepcopy(snapshot)
    now = time.time()
    offset = now - data["captured_at"]
    for row in data["demands"].values():
        for key, stamp in (row.get("sampledAtByMetric") or {}).items():
            if stamp is not None:
                row["sampledAtByMetric"][key] = stamp + offset
    data["captured_at"] = now
    return RoundView(**data)


async def decide(group, snapshot, client, limits):
    view = thaw(snapshot)
    started = time.monotonic()
    trace, error, chosen = [], None, HOLD_ID
    try:
        with agent_gateway.recording(trace.append):
            async with asyncio.timeout(limits["seconds"]) as deadline:
                session = Session(view, client, limits, deadline)
                chosen = await session.decide(group)
    except NegotiationFailed as exc:
        error = exc.code
    except TimeoutError:
        error = "timeout"
    except (OpenAIError, agent_gateway.GatewayUnavailable) as exc:
        error = type(exc).__name__
    elapsed = time.monotonic() - started
    record = session.record
    failed = [r["error"] for r in record["messages"] if r.get("error")]
    calls = [r for r in trace if r["event"] == "call.finished"]
    return dict(candidateId=chosen, decisionSeconds=elapsed, error=error, agentErrors=failed,
                modelCalls=sum(a["requests"] for a in session.attempts), attempts=session.attempts,
                budget=record["budget"], gateway=dict(received=sum(r["event"] == "call.received" for r in trace),
                finished=len(calls), denied=sum(c["outcome"] == "denied" for c in calls),
                cacheHits=sum(c["outcome"] == "cache_hit" for c in calls)),
                **{k: record[k] for k in ("firstDraft", "proposals", "reviews", "revisions", "ruleExclusions",
                                           "reviewers", "arbitration", "abstained") if k in record})


async def evaluate(manifest, groups, repeats, limits, managed=False):
    if not groups or len(set(groups)) != len(groups) or any(g not in GROUPS for g in groups):
        raise ValueError("Choose distinct A-E groups")
    if repeats < 1 or any(type(v) is not int or v < 1 for v in limits.values()):
        raise ValueError("Budgets and repeats must be positive integers")
    version = manifest.get("experimentVersion")
    if not isinstance(version, str) or not version.strip() or not manifest["cases"]:
        raise ValueError("A versioned workload manifest is required")
    client = OpenAIClient.from_env() if managed and any(g != "A" for g in groups) else mock_client()
    settings = dict(model=client.model if managed else "mock", reasoning=client.reasoning_effort, limits=limits,
                    outputLimit=client.max_output_tokens, protocol=PROTOCOL, mode="managed" if managed else "mock")
    rows = []
    for case in manifest["cases"]:
        load, seed, snapshot = case["load"], case["seed"], case["view"]
        if type(seed) is not int or not isinstance(load, str) or not load.strip():
            raise ValueError("Every case needs a name and integer workload seed")
        ids = [c["id"] for c in snapshot["candidates"]]
        if HOLD_ID not in ids or len(set(ids)) != len(ids):
            raise ValueError(f"{load}: distinct candidate IDs including hold are required")
        for c in snapshot["candidates"]:
            if c["kind"] == "deploy_gnb" and (not isinstance(c.get("expected"), dict)
                                              or not c["expected"].get("relievesOverloaded")):
                raise ValueError(f"{load}: deploy_gnb lacks expected.relievesOverloaded")
        workload = digest([snapshot, settings, case["stratum"], manifest.get("source")])
        for rep in range(1, repeats + 1):
            order = list(groups)
            random.Random(f"{load}:{seed}:{rep}").shuffle(order)
            for group in order:
                run = f"{load}:{seed}:{rep}:{group}"
                result = await decide(group, snapshot, client, limits)
                rows.append(dict(run=run, policy=group, load=load, stratum=case["stratum"], experimentVersion=version,
                                 knownCause=case.get("knownCause"),
                                 seed=seed, rep=rep, workload=workload, executed=False, **result))
    pairs = matched(rows, GROUPS)
    return dict(settings=settings, experimentVersion=version, kind="decision_replay", comparable=bool(pairs), runs=rows,
                workloadSource=manifest.get("source", "unspecified"), syntheticResponses=not managed,
                pairs=[dict(baseline=a["run"], candidate=b["run"]) for a, b in pairs])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--groups", nargs="+", choices=GROUPS, default=GROUPS)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--managed-model", action="store_true", help="Opt in to real provider requests on the supplied snapshots")
    for flag, default in (("tokens", 64000), ("calls", 8), ("rounds", 4), ("seconds", 300)):
        parser.add_argument("--" + flag, type=int, default=default)
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_text(encoding="utf8"))
    limits = {k: getattr(args, k) for k in ("tokens", "calls", "rounds", "seconds")}
    report = asyncio.run(evaluate(manifest, args.groups, args.repeats, limits, args.managed_model))
    text = json.dumps(report, indent=2, ensure_ascii=False, allow_nan=False)
    if args.output:
        args.output.write_text(text + "\n", encoding="utf8")
    else:
        print(text)


if __name__ == "__main__":
    main()
