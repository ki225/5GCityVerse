import math
import time

from backend.onprem.core.time_codec import COMMISSION_MAX_AGE_SECONDS, COMMISSION_WINDOW, seconds
from backend.onprem.domain.evidence.measurements import receiver_time
from backend.onprem.domain.intents.quality_targets import is_loss_target, is_rate_target, is_rtt_target, target_met
from backend.onprem.domain.scenarios.decision_results import ECHO_WINDOW_MISMATCH, echo_matches, metric
from backend.onprem.domain.scenarios.diagnosis import diagnose

WINDOWS = 3


def _number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def _window(sample, row, now, historical=False):
    interval = sample.get("receiverWindow") or sample.get("receiverInterval")
    if not isinstance(interval, dict):
        return None, "evidence_malformed"
    start, end = interval.get("start"), interval.get("end")
    closed = receiver_time(sample)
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
            and (historical or COMMISSION_WINDOW.contains_age(now - ended))):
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
        values.append(dict(targetId=target["targetId"], direction=target.get("direction"), metric=target["metric"], threshold=target["threshold"],
                           comparator=target["comparator"], unit=target["unit"], statistic=target["statistic"],
                           value=value if valid else None,
                           met=target_met(target, value) if valid else None))
    met = [v["met"] for v in values]
    return "violated" if False in met else "met" if all(met) else "unknown", values


def _trailing(series, met):
    return next((i for i, value in enumerate(series) if value is not met), len(series))


def _incident(series):
    opened, bad, good = False, 0, 0
    for met in reversed(series):
        bad = bad + 1 if met is False else 0
        good = good + 1 if met is True else 0
        if bad >= WINDOWS:
            opened = True
        elif good >= WINDOWS:
            opened = False
    if opened:
        return "recovering" if good else "open"
    return "clear" if series and series[0] is not None else "unknown"


def _finish(result, row, targets, history, window):
    outcomes = []
    for index, target in enumerate(targets or ()):
        series = [values[index]["met"] for values in history]
        value = history[0][index]["value"] if history else None
        status = {True: "met", False: "violated", None: "unknown"}[series[0] if series else None]
        reasons = (result["reasons"][:1] if not history else
                   [] if status == "met" else ["target_missed" if status == "violated" else "metric_unavailable"])
        outcomes.append(dict(
            {key: target.get(key) for key in ("targetId", "metric", "statistic", "direction", "unit",
                                              "threshold", "comparator")},
            value=value, status=status, reasons=reasons, incident=_incident(series),
            consecutiveBreaches=_trailing(series, False), consecutiveMet=_trailing(series, True)))
    states = [o["incident"] for o in outcomes]
    result.update(
        targets=outcomes,
        consecutiveBreaches=max((o["consecutiveBreaches"] for o in outcomes), default=0),
        consecutiveMet=min((o["consecutiveMet"] for o in outcomes), default=0),
        incident=dict(
            state=next((s for s in ("open", "recovering", "unknown") if s in states),
                       "clear" if states else "unknown"),
            targetIds=[o["targetId"] for o in outcomes if o["incident"] in ("open", "recovering")],
            openAfter=WINDOWS, closeAfter=WINDOWS),
        diagnosis=diagnose(row, window, targets, outcomes, result["reasons"])
        if targets and result["status"] != "pending" else [])
    return result


def _demand(row, targets, samples, stage, now, *, baseline=False):
    result = dict(status="unknown", reasons=[], evidence=None)
    history, latest = [], None

    def give(status, reason):
        return _finish(dict(result, status=status, reasons=[reason]), row, targets, history, latest)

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
    for index, sample in enumerate(sorted(
            samples, key=lambda s: s.get("sequence") if type(s.get("sequence")) is int else math.inf, reverse=True)):
        window, reason = _window(sample, row, now, historical=newer is not None)
        if reason == "wrong_job" and newer:
            reason = "job_changed"
        elif window and newer:
            reason = _break(newer, window)
        elif window and not COMMISSION_WINDOW.contains_age(now - window["closed"]):
            reason = "evidence_stale"
        if reason:
            if index < WINDOWS:
                result["reasons"].append(reason)
            break
        # Only the pre-action baseline may use an earlier complete pair from this same live job.
        # Never combine different windows or carry a missing probe through a run of breaches.
        if baseline and newer is None and sample.get("applicationProbe") == {"error": ECHO_WINDOW_MISMATCH}:
            continue
        status, values = _judge(window, targets)
        history.append(values)
        if newer is None:
            latest = window
            result.update(status=status, evidence=dict(
                sequence=sample["sequence"], observedAt=window["closed"],
                ageSeconds=round(max(0, now - window["closed"]), 3), values=values))
            if status != "met":
                result["reasons"].append("target_missed" if status == "violated" else "metric_unavailable")
        newer = window
    if latest is None and baseline and not result["reasons"]:
        return give("unknown", "metric_unavailable")
    return _finish(result, row, targets, history, latest)


def assurance(snapshot, quality_targets, *, now=None, baseline=False):
    now = time.time() if now is None else now
    if not math.isfinite(now):
        raise ValueError("now must be finite")
    rows = {r["demandId"]: r for r in (snapshot.get("startupReceipt") or {}).get("demands", ())}
    samples = {}
    for sample in snapshot.get("recentIntervals", ()):
        samples.setdefault(sample.get("demandId"), []).append(sample)
    demands = {key: _demand(rows.get(key), quality_targets.get(key), samples.get(key, []), snapshot.get("stage"), now,
                            baseline=baseline)
               for key in {**rows, **quality_targets}}
    found = {d["status"] for d in demands.values()}
    return dict(
        status=next((s for s in ("violated", "unknown", "pending") if s in found), "met" if found else "unknown"),
        needsRenegotiation=any(d["consecutiveBreaches"] >= WINDOWS for d in demands.values()),
        demands=demands)
