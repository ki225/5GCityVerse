#!/usr/bin/env python3
"""Run the negotiate experiment matrix against a running backend (standard library only).

Per run: wait until the host is quiet (PSI cpu some avg10 below a threshold) and the system is EDITING with no round,
create the draft (fixed UE positions and rates), submit it with decisionPolicy, wait for the automatic AI rounds to finish,
observe a final window, end the round exactly once, wait for the cleanup, idle. Raw data of each run goes to
<out>/runs/<runKey>/. A finished run (done.json) is skipped when the script is started again with the same --out.

    python3 scripts/experiments/run_matrix.py --config scripts/experiments/matrix.example.json
    python3 scripts/experiments/run_matrix.py --config ... --out docs/experiments/20261205-2100   # resume
    python3 scripts/experiments/run_matrix.py --config ... --only L3-negotiate-r1 --dry-run         # print the plan
    python3 scripts/experiments/run_matrix.py --config scripts/experiments/matrix.example.json --dry-run \
        --stages L1 L2 L1 --ue-counts 2 3 --repeats 5

The backend runs negotiate only. Deterministic baselines are compared offline.
Stages use independent rounds (including cleanup). A block repeats the same ordered loads for one policy and UE count.
"""
import argparse
import json
import random
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCHEMA = "cityverse.scenario-demands/v1"
POLICIES = ("negotiate",)  # what the backend accepts for a new round
RECORDED_POLICIES = ("hold", "rule", "greedy", "proactive", "ai", "negotiate", "hybrid")  # saved runs, in report order


def log(*parts):
    print(time.strftime("%H:%M:%S"), *parts, flush=True)


class Api:
    def __init__(self, base):
        self.base = base.rstrip("/")

    def call(self, path, body=None, headers=None, timeout=60):
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(self.base + path, data=data, headers={"Content-Type": "application/json", **(headers or {})},
                                         method="POST" if body is not None else "GET")
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return json.loads(response.read().decode("utf8"))
        except urllib.error.HTTPError as error:
            return {"_http": error.code, "_body": error.read().decode("utf8", "replace")[:2000]}

    def state(self):
        return self.call("/api/system/state", timeout=20)


# ---------------------------------------------------------------------------------------------------- host metrics
def read_proc(path):
    try:
        return Path(path).read_text()
    except OSError:
        pass
    try:  # started from Windows: read through WSL
        return subprocess.run(["wsl", "-d", "Ubuntu", "--", "cat", path], capture_output=True, text=True, timeout=20).stdout
    except (OSError, subprocess.SubprocessError):
        return ""


def psi_avg10():
    for line in read_proc("/proc/pressure/cpu").splitlines():
        if line.startswith("some"):
            return float(dict(f.split("=") for f in line.split()[1:])["avg10"])
    return None


class HostMonitor(threading.Thread):
    """Samples PSI and load average every `period` seconds into <dir>/host.jsonl until stopped."""

    def __init__(self, path, period=10):
        super().__init__(daemon=True)
        self.path, self.period, self.halt = path, period, threading.Event()

    def run(self):
        with open(self.path, "a", buffering=1) as out:
            while not self.halt.is_set():
                load = read_proc("/proc/loadavg").split()
                out.write(json.dumps({"t": time.time(), "psiAvg10": psi_avg10(), "load1": float(load[0]) if load else None}) + "\n")
                self.halt.wait(self.period)


# ---------------------------------------------------------------------------------------------------- one run
def build_demands(load):
    demands = []
    for index, ue in enumerate(load["ues"], start=1):
        x, y = ue["x"], ue["y"]
        demands.append({"demandId": f"demand-{index}", "ueId": ue["ueId"], "serviceId": "embb", "qualityLevel": ue["quality"],
                        "continuityRequirement": ue.get("continuityRequirement", "僅觀測連線狀態"),
                        **{k: ue[k] for k in ("priority", "useCase", "servingGnbId") if k in ue},
                        "traffic": {"profileId": ue.get("profileId", load.get("profileId", "ue-udp-ul-1200k-5s-v1")),
                                    "loadParameters": {"targetSendRateBps": ue["rateBps"]}},
                        "position": {"x": x, "y": y}})
    return demands


def wait_ready(api, config, run_dir):
    """Quiet host and EDITING / roundId=null; returns what was waited for (also recorded in meta)."""
    wait = config["wait"]
    started, info = time.time(), {"psiWaitTimedOut": False, "stateWaitTimedOut": False}
    while True:
        psi = psi_avg10()
        if psi is not None and psi < wait["psiBelow"]:
            break
        if time.time() - started > wait["psiTimeoutS"]:
            info["psiWaitTimedOut"] = True
            break
        time.sleep(5)
    info["psiWaitS"], info["psiAtStart"] = round(time.time() - started, 1), psi
    started = time.time()
    while True:
        scenario = api.state().get("scenario", {})
        if scenario.get("state") == "EDITING" and not scenario.get("roundId"):
            return info
        if time.time() - started > wait["stateTimeoutS"]:
            info["stateWaitTimedOut"] = True
            return info
        time.sleep(5)


def create_and_submit(api, config, load, policy, meta):
    city = config["cityId"]
    catalog = api.call(f"/api/scenarios/demand-catalog?cityId={city}")
    ref = catalog["cityDefinitionRef"]
    request_id = str(uuid.uuid4())
    demands = build_demands(load)
    created = api.call("/api/scenarios/create-draft", {"cityId": city, "schemaVersion": SCHEMA, "requestId": request_id,
                                                       "cityDefinitionRef": ref, "serviceDemands": demands},
                       {"Idempotency-Key": request_id})
    if "scenarioRunId" not in created:
        raise RuntimeError(f"create-draft failed: {created}")
    run, revision = created["scenarioRunId"], created["revision"]
    base = {"cityId": city, "runId": run, "schemaVersion": SCHEMA, "expectedRevision": revision}
    frozen = api.call("/api/scenarios/freeze", base)
    if "scenarioDemandRef" not in frozen:
        raise RuntimeError(f"freeze failed: {frozen}")
    intent = {"schemaVersion": "cityverse.city-demand/v1", "requestId": "cd-" + run[:20], "cityDefinitionRef": frozen["cityDefinitionRef"],
              "scenarioDemandRef": frozen["scenarioDemandRef"]}
    admitted = api.call("/api/intents/submit", intent, {"Idempotency-Key": "cd-" + run[:20]})
    if admitted.get("_http"):
        raise RuntimeError(f"intent admission failed: {admitted}")
    meta["draft"] = api.call(f"/api/scenarios/draft?cityId={city}&runId={run}")
    state = api.state()
    submitted_at = time.time()
    started = api.call("/api/scenarios/submit", dict(base, expectedStateRevision=state["stateRevision"], mode="replace", decisionPolicy=policy),
                       timeout=300)
    if started.get("_http"):
        raise RuntimeError(f"submit failed: {started}")
    meta.update(roundId=run, submittedAt=submitted_at, submitResponseS=round(time.time() - submitted_at, 1), demands=demands,
                cityDefinitionRef=frozen["cityDefinitionRef"], finalWindowS=config["finalWindowS"])
    return run


class Collector:
    """Merges the raw receiver samples of the current round (the snapshot keeps only the newest 200) by sequence."""

    def __init__(self, api, round_id=None):
        self.api, self.samples, self.last = api, {}, None
        self.round_id = round_id

    def poll(self):
        snapshot = self.api.call("/api/scenarios/current", timeout=60)
        if snapshot.get("_http"):
            return None
        if self.round_id is None:
            self.round_id = snapshot.get("roundId")
        if snapshot.get("roundId") != self.round_id:
            return None
        for row in snapshot.get("recentIntervals") or []:
            self.samples[row["sequence"]] = row
        self.last = snapshot
        return snapshot


def wait_ai_done(api, collector, run, config, state_log):
    """Until the AI loop is over (edit window open with the round running) or the timeout; returns (ended, seconds)."""
    started = time.time()
    while time.time() - started < config["wait"]["aiTimeoutS"]:
        state = api.state()
        scenario = state.get("scenario", {})
        state_log.write(json.dumps({"t": time.time(), "scenario": scenario, "ai": state.get("ai"), "editWindow": state.get("editWindow")}) + "\n")
        collector.poll()
        if scenario.get("roundId") == run and scenario.get("stage") == "running" and state.get("editWindow") == "open":
            return True, round(time.time() - started, 1)
        if scenario.get("state") in ("FAILED", "ERROR") or (scenario.get("roundId") not in (run, None)):
            return False, round(time.time() - started, 1)
        time.sleep(config["wait"]["pollS"])
    return False, round(time.time() - started, 1)


def event_pages(api, run, *, journal):
    if journal:
        endpoint, cursor_param, cursor_key, sequence, limit = "round-events", "afterSeq", "nextSeq", "seq", 5000
    else:
        endpoint, cursor_param, cursor_key, sequence, limit = "events", "after", "nextCursor", "sequence", 100
    items, cursor = [], 0
    for _ in range(200):
        page = api.call(f"/api/scenarios/{endpoint}?roundId={run}&{cursor_param}={cursor}&limit={limit}", timeout=60)
        rows = page.get("events") if isinstance(page, dict) else None
        if (not isinstance(rows, list) or page.get("roundId") != run or page.get("gap") or len(rows) > limit
                or type(page.get("hasMore")) is not bool or (page["hasMore"] and not rows)):
            raise RuntimeError(f"invalid {endpoint} page for {run} at cursor {cursor}")
        for row in rows:
            value = row.get(sequence) if isinstance(row, dict) else None
            if type(value) is not int or value <= cursor:
                raise RuntimeError(f"invalid {endpoint} sequence after {cursor}")
            cursor = value
        if type(page.get(cursor_key)) is not int or page[cursor_key] != cursor:
            raise RuntimeError(f"invalid {endpoint} cursor after {cursor}")
        items.extend(rows)
        if not page["hasMore"]:
            return dict(page, events=items)
    raise RuntimeError(f"{endpoint} exceeded 200 pages")


def save_round_data(api, collector, run, run_dir):
    collector.poll()
    (run_dir / "samples.jsonl").write_text("".join(json.dumps(row) + "\n" for _, row in sorted(collector.samples.items())))
    events = event_pages(api, run, journal=True)
    (run_dir / "round_events.json").write_text(json.dumps(events, ensure_ascii=False), encoding="utf8")
    ai_events = event_pages(api, run, journal=False)["events"]
    (run_dir / "ai_events.json").write_text(json.dumps(ai_events, ensure_ascii=False), encoding="utf8")
    view = api.call(f"/api/scenarios/observation-view?roundId={run}&after=0&limit=1&view=current")
    observation = view.get("observability") or {}
    if observation.get("roundId") != run or not observation.get("verdict"):
        raise RuntimeError(f"missing or mismatched round verdict for {run}")
    decisions = observation.get("decisions") or []
    choices = {e["actionId"]: e["inputSummary"] for e in ai_events if e.get("actionId") and e.get("inputSummary")}
    for decision in decisions:
        decision["choice"] = choices.get(decision["id"])
        if decision.get("applied") is not True and decision.get("evidence") is not None:
            continue
        try:
            detail = api.call(f"/api/scenarios/action-evidence?roundId={run}&actionId={decision['id']}")
            row = next((row for row in detail.get("toolEvidence", []) if row.get("id") == decision["id"]), {})
            if not decision.get("evidence") and row.get("evidence"):
                e = row["evidence"]
                decision["evidence"] = dict(negotiationOutcome=e.get("negotiationOutcome"), validationError=e.get("validationError"),
                                            negotiation={"totals": (e.get("negotiation") or {}).get("totals")})
            receipt = row.get("readback")
            if receipt:
                decision["readback"] = {k: receipt[k] for k in ("ueId", "demandId", "upf", "pduSessionId", "component",
                                                              "beforeAmbrKbps", "afterAmbrKbps") if k in receipt}
                for side in ("before", "after"):
                    if isinstance(receipt.get(side), dict):
                        decision["readback"][side] = {k: receipt[side].get(k) for k in ("actualGnbId", "applicationSite", "replicas")}
        except Exception as error:
            log("missing readback", decision["id"], type(error).__name__)
    saved = {k: observation.get(k) for k in ("roundId", "decisions", "changes", "verdict")}
    saved["city"] = {"policy": (observation.get("city") or {}).get("policy")}
    (run_dir / "decisions.json").write_text(json.dumps(saved, ensure_ascii=False), encoding="utf8")
    # The funnel the API computes from the whole aiDecisions (decisions.json above keeps only the newest decisions' evidence).
    try:
        current = api.call("/api/scenarios/current", timeout=60)
        funnel = current.get("decisionFunnel") if current.get("roundId") == run else None
        funnel = funnel or (collector.last or {}).get("decisionFunnel")
        if funnel:
            (run_dir / "decision_funnel.json").write_text(json.dumps(funnel, ensure_ascii=False), encoding="utf8")
    except Exception as error:  # the funnel is an extra: a failure here must not stop the run
        print(f"warning: decision_funnel.json not saved: {error}", file=sys.stderr)
    if collector.last:
        snapshot = {k: v for k, v in collector.last.items() if k not in ("recentIntervals", "perUe", "progressEvents")}
        (run_dir / "snapshot.json").write_text(json.dumps(snapshot, ensure_ascii=False), encoding="utf8")
        (run_dir / "progress_events.json").write_text(json.dumps(collector.last.get("progressEvents") or [], ensure_ascii=False), encoding="utf8")


def end_once(api, run, config):
    """Send the end request one time (never retried), then wait for EDITING / roundId=null. Returns timings."""
    sent = time.time()
    result = {"endSentAt": sent, "endResponse": None}
    try:
        reply = api.call("/api/scenarios/end", {"roundId": run}, {"Idempotency-Key": str(uuid.uuid4())}, timeout=config["wait"]["endTimeoutS"])
        result["endResponse"] = {k: reply.get(k) for k in ("stage", "cleanupStatus", "_http", "_body")}
    except Exception as error:  # a client-side timeout does not cancel the round's cleanup; keep waiting for the state
        result["endResponse"] = {"clientError": type(error).__name__}
    result["endResponseS"] = round(time.time() - sent, 1)
    while time.time() - sent < config["wait"]["endTimeoutS"]:
        scenario = api.state().get("scenario", {})
        if scenario.get("state") == "EDITING" and not scenario.get("roundId"):
            result["cleanedS"] = round(time.time() - sent, 1)
            return result
        time.sleep(3)
    result["cleanedS"] = None
    return result


def execute_run(api, config, key, load_name, policy, rep, out):
    run_dir = out / "runs" / key
    run_dir.mkdir(parents=True, exist_ok=True)
    monitor = HostMonitor(run_dir / "host.jsonl")
    meta = {"key": key, "load": load_name, "policy": policy, "rep": rep, "startedAt": time.time(), "ok": False}
    # Matrix seed only shuffles execution order. Record declared workload provenance separately.
    meta.update({k: config[k] for k in ("experimentVersion", "workloadSeed", "modelVersion", "stage") if k in config})
    monitor.start()
    try:
        meta.update(wait_ready(api, config, run_dir))
        if meta.get("stateWaitTimedOut"):
            raise RuntimeError("timed out waiting for EDITING with no active round")
        run = create_and_submit(api, config, config["loads"][load_name], policy, meta)
        try:
            log(key, "submitted", run)
            collector = Collector(api, run)
            with open(run_dir / "state.jsonl", "a", buffering=1) as state_log:
                ended, seconds = wait_ai_done(api, collector, run, config, state_log)
                meta.update(aiFinished=ended, aiWaitS=seconds, aiDoneAt=time.time())
                log(key, "AI loop", "finished" if ended else "NOT finished", f"after {seconds}s; final window {config['finalWindowS']}s")
                deadline = time.time() + config["finalWindowS"]
                while time.time() < deadline:
                    collector.poll()
                    time.sleep(config["wait"]["pollS"])
                meta["finalWindow"] = {"start": deadline - config["finalWindowS"], "end": time.time()}
            save_round_data(api, collector, run, run_dir)
        finally:
            meta.update(end_once(api, run, config))
        meta["ok"] = bool(ended) and meta.get("cleanedS") is not None
    except Exception as error:  # keep the partial data, mark the run, let the matrix go on only if the system is usable
        meta["error"] = f"{type(error).__name__}: {error}"
        log(key, "ERROR", meta["error"])
    finally:
        monitor.halt.set()
        monitor.join(timeout=15)
    log(key, "idle", config["wait"]["idleS"], "s")
    time.sleep(config["wait"]["idleS"])
    meta["finishedAt"] = time.time()
    meta["durationS"] = round(meta["finishedAt"] - meta["startedAt"], 1)
    (run_dir / "done.json").write_text(json.dumps(meta, ensure_ascii=False, indent=1), encoding="utf8")
    return meta


def plan(config):
    """Randomised order, fixed by the seed: [(key, load, policy, rep)]."""
    runs = [(f"{load}-{policy}-r{rep}", load, policy, rep)
            for cell in config["cells"] for load in [cell["load"]] for policy in cell["policies"]
            for rep in range(1, cell.get("repeats", config["repeats"]) + 1)]
    if len({r[0] for r in runs}) != len(runs):
        raise ValueError("duplicate run key in matrix")
    rng = random.Random(config["seed"])
    if config.get("stages"):
        blocks = {}
        for row in runs:
            _, load, policy, rep = row
            blocks.setdefault((config["loads"][load].get("ueCount"), policy, rep), []).append(row)
        order = list(blocks.values())
        rng.shuffle(order)
        return [r for block in order for r in block]
    rng.shuffle(runs)
    return runs


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", required=True)
    parser.add_argument("--out", help="output directory (default docs/experiments/<date-time>); an existing one is resumed")
    parser.add_argument("--only", nargs="+", help="run only these keys, e.g. L3-negotiate-r1 (the order of the plan is kept)")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--policies", nargs="+", choices=POLICIES)
    parser.add_argument("--repeats", type=int)
    parser.add_argument("--stages", nargs="+", help="ordered load names, each in a fresh round")
    parser.add_argument("--ue-counts", nargs="+", type=int, help="use the first N configured UEs of each stage")
    args = parser.parse_args()
    config = json.loads(Path(args.config).read_text(encoding="utf-8-sig"))
    if args.repeats is not None and args.repeats < 1:
        parser.error("--repeats must be positive")
    if args.stages or args.ue_counts:
        by_load = {cell["load"]: cell for cell in config["cells"]}
        config["cells"] = []
        config["stages"] = args.stages
        for step, load in enumerate(args.stages or by_load, 1):
            if load not in by_load:
                parser.error(f"unknown load {load}")
            template = config["loads"][load]
            for n in args.ue_counts or [len(template["ues"])]:
                if not 1 <= n <= len(template["ues"]):
                    parser.error(f"{load} has {len(template['ues'])} UEs, cannot select {n}")
                name = f"S{step}-{load}-{n}ue"
                config["loads"][name] = dict(template, ues=template["ues"][:n], ueCount=n if args.ue_counts else None)
                config["cells"].append(dict(by_load[load], load=name))
    for cell in config["cells"]:
        if args.policies:
            cell["policies"] = args.policies
        if args.repeats:
            cell["repeats"] = args.repeats
        if not cell["policies"] or set(cell["policies"]) - set(POLICIES):
            parser.error(f"invalid policies for {cell['load']}: only {', '.join(POLICIES)} can run")
    if args.stages and len({(tuple(c["policies"]), c.get("repeats", config["repeats"])) for c in config["cells"]}) != 1:
        parser.error("stages require common policies and repeats, set --policies and --repeats")
    out = Path(args.out) if args.out else REPO / "docs" / "experiments" / datetime.now().strftime("%Y%m%d-%H%M")
    runs = plan(config)
    if args.only:
        unknown = set(args.only) - {r[0] for r in runs}
        if unknown:
            parser.error("unknown run keys: " + ", ".join(sorted(unknown)))
        runs = [r for r in runs if r[0] in args.only]
    log("plan", f"{len(runs)} runs ->", out)
    for item in runs:
        print("  ", item[0])
    if args.dry_run:
        return
    previous = out / "matrix.json"
    if previous.exists() and json.loads(previous.read_text(encoding="utf8")) != config:
        parser.error("matrix differs from existing output, choose another --out")
    out.mkdir(parents=True, exist_ok=True)
    (out / "matrix.json").write_text(json.dumps(config, ensure_ascii=False, indent=1), encoding="utf8")
    (out / "order.json").write_text(json.dumps([r[0] for r in runs]))
    api = Api(config["backend"])
    for index, (key, load, policy, rep) in enumerate(runs, start=1):
        if (out / "runs" / key / "done.json").exists():
            log(key, "already done, skipped")
            continue
        log(f"[{index}/{len(runs)}]", key)
        meta = execute_run(api, config, key, load, policy, rep, out)
        log(key, "done", f"ok={meta['ok']} duration={meta['durationS']}s")
        if not meta["ok"] and meta.get("stateWaitTimedOut"):
            log("system is not usable, stopping the matrix")
            sys.exit(2)


if __name__ == "__main__":
    main()
