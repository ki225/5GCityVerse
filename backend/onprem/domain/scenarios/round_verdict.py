"""Per-demand and overall target verdict of a round, read from the receiver windows and echo probes it already holds.

This is the single source of the "met / not met / undecided" judgement the result screen shows. It uses the same
target definitions and the same metric extraction as the AI decision comparisons (decision_results.metric): rate from
the receiver window, RTT p95 and loss ratio from the echo probe. A demand with no usable evidence is undecided; it is
never judged from an estimate.
"""

from backend.onprem.domain.intents.quality_targets import is_loss_target, is_rate_target, is_rtt_target, target_met
from backend.onprem.domain.scenarios.decision_results import metric

# A demand whose newest receiver window is older than this, relative to the newest window of the round, stopped measuring.
STALE_SECONDS = 30
# Each UE probes about every 12 s, on its own timer, and a probe rides on the next receiver sample, so the newest sample
# often carries none. Five probes span about 48 s, plus up to one probe interval and one sample of lag to the newest sample.
PROBE_SECONDS = 90
# Same rule as the RTT p95 of a sample: fewer echoes than this have no percentile.
MIN_ECHOES = 20
# A demand is judged on its last this-many samples of each source (receiver windows for rate, usable echo probes for
# RTT / loss), all within the round snapshot and within PROBE_SECONDS of the newest one.
WINDOW_SAMPLES = 5
METRIC_KEYS = {"app_received_bps": "rate", "app_rtt_ms": "rtt_p95", "app_probe_loss_ratio": "loss"}


def _probe_usable(row):
    probe = row.get("applicationProbe") or {}
    return probe.get("received", 0) >= MIN_ECHOES and (probe.get("rttMs") or {}).get("p95") is not None


def _median(values):
    ordered = sorted(values)
    mid = len(ordered) // 2
    return ordered[mid] if len(ordered) % 2 else (ordered[mid - 1] + ordered[mid]) / 2


def _aggregate(target, rows):
    """One value for a target from the window's samples, or None when no sample carries the metric.

    Chosen per meaning: RTT p95 is the median of the per-sample p95 (a single spike cannot move it, a sustained rise does);
    loss is total lost over total sent when the probes expose the counts (the true ratio of the window), else the mean of
    the ratios; rate is the median of the windows' received rate.
    """
    if is_rtt_target(target) or is_rate_target(target):
        values = [v for v in (metric(target, r) for r in rows) if v is not None]
        return _median(values) if values else None
    probes = [r["applicationProbe"] for r in rows]
    if probes and all(type(p.get("sent")) is int and type(p.get("lost")) is int and p["sent"] > 0 for p in probes):
        return sum(p["lost"] for p in probes) / sum(p["sent"] for p in probes)
    values = [v for v in (metric(target, r) for r in rows) if v is not None]
    return sum(values) / len(values) if values else None


def is_stale(rows, newest):
    """True when the demand's newest sample is older than STALE_SECONDS relative to the round's newest sample."""
    return newest - rows[-1]["sampledAt"] > STALE_SECONDS


def window_samples(rows):
    """(rate rows, probe rows) of one demand's window; rows are the demand's samples, oldest first, non-empty."""
    last = rows[-1]
    rate_rows = [r for r in rows[-WINDOW_SAMPLES:] if r.get("direction") == "ul"]
    probe_rows = [r for r in rows if _probe_usable(r) and last["sampledAt"] - r["sampledAt"] <= PROBE_SECONDS][-WINDOW_SAMPLES:]
    return rate_rows, probe_rows


def _loss_samples(rows):
    """Probe rows for the loss window: every probe that sent echoes, however few came back. Requiring MIN_ECHOES here (as
    RTT p95 must) would drop exactly the heavily lossy probes and understate the window's loss."""
    last = rows[-1]
    return [r for r in rows if (_probe_usable(r) or ((r.get("applicationProbe") or {}).get("sent") or 0) > 0)
            and last["sampledAt"] - r["sampledAt"] <= PROBE_SECONDS][-WINDOW_SAMPLES:]


def window_metrics(rows, targets):
    """Windowed value of each target for one demand: the single implementation shared by the verdict, the AI input and
    the decision effect check.

    rows are the demand's samples, oldest first (the caller bounds them, e.g. up to the decision time). Each result is
    dict(metric, key, target, value, met, sampleCount, windowFrom, windowTo); value is None (sampleCount 0) when no
    sample carries the metric. Staleness is not judged here (see is_stale).
    """
    if not rows:
        rate_rows = probe_rows = loss_rows = []
    else:
        rate_rows, probe_rows = window_samples(rows)
        loss_rows = _loss_samples(rows)
    results = []
    for target in targets:
        window = rate_rows if is_rate_target(target) else loss_rows if is_loss_target(target) else probe_rows
        value = _aggregate(target, window)
        results.append(dict(metric=target["metric"], key=METRIC_KEYS.get(target["metric"]), target=target["threshold"],
                            value=value, met=None if value is None else target_met(target, value),
                            sampleCount=len(window) if value is not None else 0,
                            windowFrom=window[0]["observedAt"] if window else None,
                            windowTo=window[-1]["observedAt"] if window else None))
    return results


def demand_verdict(rows, targets, newest):
    """(verdict, reason, observedAt, metric results, failed metric keys) of one demand from its windows (oldest first).

    Judged on the last WINDOW_SAMPLES samples of each source, not the newest one. No usable sample of a metric keeps the
    existing undecided reasons (no_rate / no_echo_probe); a single usable sample is still judged, as a window of one.
    """
    if not targets:
        return "undecided", "no_targets", None, [], []
    if not rows:
        return "undecided", "no_measurement", None, [], []
    last = rows[-1]
    if is_stale(rows, newest):
        return "undecided", "stale_measurement", last["observedAt"], [], []
    results = window_metrics(rows, targets)
    failed = [r["key"] for r in results if r["met"] is False]
    if failed:
        return "not_met", "targets_missed", last["observedAt"], results, failed
    if any(r["met"] is None for r in results):
        missing = any(r["value"] is None and r["metric"] != "app_received_bps" for r in results)
        return "undecided", "no_echo_probe" if missing else "no_rate", last["observedAt"], results, []
    return "met", None, last["observedAt"], results, []


def round_verdict(snapshot, quality_targets):
    """{overall, counts, perUe} for a round snapshot; quality_targets maps demandId to its target list."""
    intervals = snapshot.get("recentIntervals") or []
    newest = max((i["sampledAt"] for i in intervals), default=0)
    by_demand = {}
    for row in sorted(intervals, key=lambda i: i["sequence"]):
        by_demand.setdefault(row["demandId"], []).append(row)
    per_ue = []
    for demand in (snapshot.get("startupReceipt") or {}).get("demands", []):
        verdict, reason, observed_at, results, failed = demand_verdict(
            by_demand.get(demand["demandId"], []), quality_targets.get(demand["demandId"], []), newest)
        per_ue.append(dict(demandId=demand["demandId"], ueId=demand["ueId"], verdict=verdict, reason=reason,
                           observedAt=observed_at, failedMetrics=failed, metrics=results))
    counts = {k: sum(1 for p in per_ue if p["verdict"] == k) for k in ("met", "not_met", "undecided")}
    overall = ("not_met" if counts["not_met"] else "undecided" if counts["undecided"] or not per_ue else "met")
    return dict(schemaVersion="cityverse.round-verdict/v1", overall=overall, counts=counts, perUe=per_ue)
