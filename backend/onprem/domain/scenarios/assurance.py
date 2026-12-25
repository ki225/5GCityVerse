import math
import time

from backend.onprem.core.time_codec import COMMISSION_MAX_AGE_SECONDS, COMMISSION_WINDOW, seconds
from backend.onprem.domain.intents.quality_targets import is_loss_target, is_rate_target, is_rtt_target, target_met
from backend.onprem.domain.scenarios.decision_results import echo_matches, metric

WINDOWS = 3


def _number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def _window(sample, row, now):
    interval = sample.get("receiverWindow") or sample.get("receiverInterval")
    if not isinstance(interval, dict):
        return None, "evidence_malformed"
    start, end = interval.get("start"), interval.get("end")
    closed = (interval.get("closedAt") if sample.get("direction") == "ul"
              else seconds(sample.get("sampledAt"), measurement=True))
    started = sample.get("jobStartedAt")
    if not (_number(start) and _number(end) and _number(closed) and end > start and type(sample.get("sequence")) is int):
        return None, "evidence_malformed"
    if (not row.get("jobId") or sample.get("nativeJobId") != row["jobId"]
            or sample.get("direction") != row.get("direction", sample.get("direction"))
            or started != row.get("jobStartedAt", started) or (_number(started) and closed < started)):
        return None, "wrong_job"
    if sample.get("pduSessionId") is not None and sample["pduSessionId"] != row.get("pduSessionId"):
        return None, "session_changed"
    if end - start < 0.9:
        return None, "evidence_partial"
    if closed > now and not COMMISSION_WINDOW.contains_age(now - closed):
        return None, "evidence_malformed"
    probe = sample.get("applicationProbe")
    probe = probe if isinstance(probe, dict) else {}
    opened, ended = probe.get("windowStart"), probe.get("windowEnd")
    if not (_number(opened) and _number(ended) and ended > opened and _number(probe.get("sent")) and probe["sent"] > 0
            and (not _number(started) or opened >= started)
            and abs(closed - ended) <= 5 and echo_matches(sample, probe)
            and COMMISSION_WINDOW.contains_age(now - ended)):
        probe = {}
    return dict(sample=dict(sample, applicationProbe=probe), start=start, end=end, closed=closed,
                probe=probe, job=(sample["nativeJobId"], started)), None


def _break(newer, older):
    if newer["job"] != older["job"]:
        return "job_changed"
    if (newer["start"] < older["end"] - 0.001 or newer["closed"] <= older["closed"]
            or (newer["probe"] and older["probe"]
                and newer["probe"]["windowStart"] < older["probe"]["windowEnd"])):
        return "window_overlap"
    if newer["closed"] - older["closed"] > COMMISSION_MAX_AGE_SECONDS:
        return "observation_gap"


def _judge(window, targets):
    values = []
    for target in targets:
        value = metric(target, window["sample"])
        if is_rate_target(target) and abs(window["end"] - window["start"] - target["windowMs"] / 1000) > .05:
            value = None
        valid = _number(value) and (not is_loss_target(target) or value <= 1)
        if is_rtt_target(target) and window["probe"].get("received") == 0:
            valid = False
        values.append(dict(targetId=target["targetId"], metric=target["metric"], threshold=target["threshold"],
                           comparator=target["comparator"], unit=target["unit"], statistic=target["statistic"],
                           value=value if valid else None,
                           met=target_met(target, value) if valid else None))
    met = [v["met"] for v in values]
    return "violated" if False in met else "met" if all(met) else "unknown", values


def _demand(row, targets, samples, stage, now):
    result = dict(status="unknown", reasons=[], consecutiveBreaches=0, evidence=None)

    def give(status, reason):
        return dict(result, status=status, reasons=[reason])

    if not targets:
        return give("unknown", "no_targets")
    if stage in ("queued", "starting") and not samples:
        return give("pending", "awaiting_service")
    if stage not in ("starting", "running"):
        return give("unknown", "round_not_running")
    if row is None or row.get("state") != "traffic-active" or row.get("trafficStopped"):
        return give("unknown", "service_not_active")
    if row.get("measurementError"):
        return give("unknown", "measurement_error")
    if not samples:
        return give("unknown", "evidence_missing")
    newer = None
    for sample in sorted(samples, key=lambda s: s.get("sequence") if type(s.get("sequence")) is int else math.inf,
                         reverse=True)[:WINDOWS]:
        window, reason = _window(sample, row, now)
        if reason == "wrong_job" and newer:
            reason = "job_changed"
        elif window and newer:
            reason = _break(newer, window)
        elif window and not COMMISSION_WINDOW.contains_age(now - window["closed"]):
            reason = "evidence_stale"
        if reason:
            result["reasons"].append(reason)
            break
        status, values = _judge(window, targets)
        if newer is None:
            result.update(status=status, evidence=dict(
                sequence=sample["sequence"], observedAt=window["closed"],
                ageSeconds=round(max(0, now - window["closed"]), 3), values=values))
            if status != "met":
                result["reasons"].append("target_missed" if status == "violated" else "metric_unavailable")
            breaching = True
        breaching = breaching and status == "violated"
        result["consecutiveBreaches"] += breaching
        newer = window
    return result


def assurance(snapshot, quality_targets, *, now=None):
    now = time.time() if now is None else now
    if not math.isfinite(now):
        raise ValueError("now must be finite")
    rows = {r["demandId"]: r for r in (snapshot.get("startupReceipt") or {}).get("demands", ())}
    samples = {}
    for sample in snapshot.get("recentIntervals", ()):
        samples.setdefault(sample.get("demandId"), []).append(sample)
    demands = {key: _demand(rows.get(key), quality_targets.get(key), samples.get(key, []), snapshot.get("stage"), now)
               for key in {**rows, **quality_targets}}
    found = {d["status"] for d in demands.values()}
    return dict(
        status=next((s for s in ("violated", "unknown", "pending") if s in found), "met" if found else "unknown"),
        needsRenegotiation=any(d["consecutiveBreaches"] >= WINDOWS for d in demands.values()),
        demands=demands)
