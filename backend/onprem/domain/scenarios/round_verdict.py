"""Per-demand and overall target verdict of a round, read from the receiver windows and echo probes it already holds.

This is the single source of the "met / not met / undecided" judgement the result screen shows. It uses the same
target definitions and the same metric extraction as the AI decision comparisons (decision_results.metric): rate from
the receiver window, RTT p95 and loss ratio from the echo probe. A demand with no usable evidence is undecided; it is
never judged from an estimate.
"""

import time
from itertools import islice

from backend.onprem.domain.intents.quality_targets import is_loss_target, is_rate_target, is_rtt_target, rate_direction, target_met
from backend.onprem.domain.scenarios.decision_results import (
    MIN_SIDE_SAMPLES, loss_counts, loss_ratio, metric, probe_p95, sent_echoes, started_since, valid_reading,
)
from backend.onprem.domain.scenarios.decision_verification import receiver_matches

# A demand whose newest receiver window is older than this, relative to the observation clock, stopped measuring.
STALE_SECONDS = 30
# Each UE probes about every 12 s, on its own timer, and a probe rides on the next receiver sample, so the newest sample
# often carries none. Five probes span about 48 s, plus up to one probe interval and one sample of lag to the newest sample.
PROBE_SECONDS = 90
# Same rule as the RTT p95 of a sample: fewer echoes than this have no percentile.
MIN_ECHOES = 20
# A demand is judged on its last this-many samples of each source (receiver windows for rate, usable echo probes for
# RTT / loss), all within the round snapshot and within PROBE_SECONDS of the newest one.
WINDOW_SAMPLES = 5
# Confirmation, on top of the dead band: a demand's met / not_met verdict changes only after this many consecutive
# evaluations (one per sample) agree on the new value, so a single crossing of the band does not flip the verdict.
CONFIRM_EVALUATIONS = 2
# The stateless walk looks at the last this-many sample positions of a demand (bounds the cost of a long round).
# The walk's first evaluation has no previous state and uses the plain threshold, so a longer walk keeps that seed far from
# the newest sample; older history than this can still re-seed (a sample hovering exactly at the threshold then).
HYSTERESIS_POSITIONS = 120
# Dead band: a metric's met / not_met state (see _banded_met) changes only once the windowed value is past its threshold
# by this fraction: lte above threshold * 1.1 / below threshold * 0.9, gte below threshold * 0.9 / above threshold * 1.1.
# One ratio for all metrics: the rate threshold is a fraction of the send rate and rates observed in a run (1.185-1.196 Mbps
# against a 1.0 Mbps target) sit well above the band, so 10 % is wide enough for RTT / loss noise and narrow enough for rate.
DEADBAND_RATIO = 0.10
# With at least this many probes in the loss window, the probe with the highest loss ratio is excluded (see _aggregate).
LOSS_TRIM_MIN_PROBES = 4
# Before the AI is asked to decide, every UE whose traffic runs needs this many throughput samples in the observation window
# (since the last action that touched it): 6 at the ~5 s cadence (5 s sleep plus the read, 6-9 s in practice) is about 30-50 s of
# traffic, longer than the 5-sample window the model is shown (WINDOW_SAMPLES), so the window is full and the first
# sample's ramp-up does not dominate. The same UE also needs MIN_DECISION_PROBES echo results; each UE probes every
# ECHO_INTERVAL (12 s), so that takes about 36 s, and it is the count the before side of the comparison needs
# (decision_results.MIN_BEFORE_SAMPLES), so a decision is never made on a window that would be incomparable afterwards.
MIN_DECISION_RATE_SAMPLES = 6
MIN_DECISION_PROBES = MIN_SIDE_SAMPLES
METRIC_KEYS = {"app_received_bps": "rate", "app_rtt_ms": "rtt_p95", "app_probe_loss_ratio": "loss"}


def _recent(row, newest, closed):
    # A fresh poll can carry an old receiver interval or cached echo.
    return newest - row["sampledAt"] <= PROBE_SECONDS and (
        closed is None or (valid_reading(closed) and newest - closed <= PROBE_SECONDS))


def _rate_usable(row, newest):
    receiver = row.get("receiverInterval") or {}
    return valid_reading(receiver.get("bits_per_second")) and _recent(row, newest, receiver.get("closedAt"))


def _probe_usable(row):
    probe = row.get("applicationProbe") or {}
    received = probe.get("received")
    return type(received) is int and received >= MIN_ECHOES and valid_reading(probe_p95(probe))


def _median(values):
    ordered = sorted(values)
    mid = len(ordered) // 2
    return ordered[mid] if len(ordered) % 2 else (ordered[mid - 1] + ordered[mid]) / 2


def _aggregate(target, rows):
    """One value for a target from the window's samples, or None when no sample carries the metric.

    Chosen per meaning: RTT p95 is the median of the per-sample p95 (a single spike cannot move it, a sustained rise does);
    loss is total lost over total sent when the probes expose the counts, but with LOSS_TRIM_MIN_PROBES or more probes
    the single probe with the highest loss ratio is left out first (one burst cannot flip the window, sustained loss in
    several probes still shows), else the mean of the ratios; rate is the median of the windows' received rate.
    """
    if is_rtt_target(target) or is_rate_target(target):
        values = [v for v in (metric(target, r) for r in rows) if v is not None]
        return _median(values) if values else None
    if not rows or not is_loss_target(target):
        return None
    probes = [r["applicationProbe"] for r in rows]
    if len(probes) >= LOSS_TRIM_MIN_PROBES:
        probes = sorted(probes, key=loss_ratio)[:-1]
    counts = [loss_counts(p) for p in probes]
    if all(counts):
        return sum(lost for lost, _ in counts) / sum(sent for _, sent in counts)
    return sum(loss_ratio(p) for p in probes) / len(probes)


# Fewer per-sample values than this say nothing about scatter: noise is 0 and only the relative threshold applies.
NOISE_MIN_SAMPLES = 3


def _noise(target, rows):
    """The window's own scatter, used by decision_results to tell a real change from it (0 = no scatter estimate).

    RTT p95: median absolute deviation (MAD) of the per-sample values, so one outlier sample cannot raise it the way a
    half-range would. Loss: half the range of the per-probe ratios after leaving out the worst probe, the same exclusion
    _aggregate applies to the loss value. Rate: half the range. Fewer than NOISE_MIN_SAMPLES values: 0 (rate: 2)."""
    values = [v for v in (metric(target, r) for r in rows) if v is not None]
    if is_rtt_target(target):
        if len(values) < NOISE_MIN_SAMPLES:
            return 0.0
        center = _median(values)
        return _median([abs(v - center) for v in values])
    if is_loss_target(target):
        if len(values) >= LOSS_TRIM_MIN_PROBES:
            values = sorted(values)[:-1]
        if len(values) < NOISE_MIN_SAMPLES:
            return 0.0
    return (max(values) - min(values)) / 2 if len(values) >= 2 else 0.0


def observation_time(snapshot):
    """Live receivers can all stall together. Replays and completed rounds keep their own clock."""
    if snapshot.get("directExecution") and snapshot.get("stage") == "running":
        return time.time()
    return max((r["sampledAt"] for r in snapshot.get("recentIntervals") or []), default=0)


def is_stale(rows, newest):
    """True when the demand's newest sample is older than STALE_SECONDS relative to the observation clock."""
    return newest - rows[-1]["sampledAt"] > STALE_SECONDS


def _distinct(rows, source):
    """Repeated polls of a cached receiver interval or echo are still one observation."""
    seen = set()
    for row in rows:
        value = row.get(source) or {}
        end = value.get("closedAt") if source == "receiverInterval" else value.get("windowEnd") or value.get("windowStart")
        if source == "receiverInterval" and end is None and row.get("sequence") is None:
            end = row.get("windowOpenedAt", row.get("sampledAt"))
        if valid_reading(end):
            if end in seen:
                continue
            seen.add(end)
        yield row


def _recent_probes(rows, usable):
    """Take the newest usable probes, retaining chronological order for tied values."""
    newest = rows[-1]["sampledAt"]
    probes = (r for r in reversed(rows) if r.get("applicationProbe")
              and _recent(r, newest, r["applicationProbe"].get("windowEnd")) and usable(r))
    return list(islice(_distinct(probes, "applicationProbe"), WINDOW_SAMPLES))[::-1]


def window_samples(rows):
    """(rate rows, probe rows) of one demand's window; rows are the demand's samples, oldest first, non-empty."""
    newest = rows[-1]["sampledAt"]
    rate_rows = [r for r in rows[-WINDOW_SAMPLES:] if rate_direction(r.get("direction"))
                 and _rate_usable(r, newest)]
    return list(_distinct(rate_rows, "receiverInterval")), _recent_probes(rows, _probe_usable)


def loss_samples(rows):
    """Probe rows for the loss window: every probe that sent echoes, however few came back. Requiring MIN_ECHOES here (as
    RTT p95 must) would drop exactly the heavily lossy probes and understate the window's loss."""
    return _recent_probes(rows, lambda r: loss_ratio(r["applicationProbe"]) is not None)


def window_metrics(rows, targets, *, used_sequences=None, details=True):
    """Windowed value of each target for one demand: the single implementation shared by the verdict, the AI input and
    the decision effect check.

    rows are the demand's samples, oldest first (the caller bounds them, e.g. up to the decision time). Each result is
    dict(metric, key, target, value, noise, met, sampleCount, windowFrom, windowTo); value is None (sampleCount 0) when no
    sample carries the metric. Staleness is not judged here (see is_stale).
    Historical confirmation needs only the metric identity and value, without dispersion or display fields.
    """
    if not rows:
        rate_rows = probe_rows = loss_rows = []
    else:
        rate_rows, probe_rows = window_samples(rows)
        loss_rows = loss_samples(rows)
    results = []
    for target in targets:
        if is_rate_target(target):
            window = [r for r in rate_rows if rate_direction(r["direction"]) == target["direction"]]
        else:
            window = loss_rows if is_loss_target(target) else probe_rows
        value = _aggregate(target, window)
        if used_sequences is not None:
            used_sequences.update(row["sequence"] for row in window)
        if not details:
            results.append(dict(metric=target["metric"], key=METRIC_KEYS.get(target["metric"]), value=value))
            continue
        results.append(dict(metric=target["metric"], key=METRIC_KEYS.get(target["metric"]), target=target["threshold"],
                            value=value, noise=_noise(target, window), met=None if value is None else target_met(target, value),
                            sampleCount=len(window) if value is not None else 0,
                            windowFrom=window[0]["observedAt"] if window else None,
                            windowTo=window[-1]["observedAt"] if window else None))
    return results


def _banded_met(target, value, previous):
    """Met (True) / not met (False) of one windowed value, with a dead band around the threshold.

    With no previous state the plain threshold decides. A met metric turns not met only when the value is worse than the
    threshold by more than DEADBAND_RATIO (lte: above threshold * (1 + m); gte: below threshold * (1 - m)); a not-met one
    turns met only when it is better by more than the margin. Inside the band the previous state is kept."""
    if previous is None or not valid_reading(value):
        return target_met(target, value)
    threshold = target["threshold"]
    if target["comparator"] == "gte":
        return value >= threshold * (1 - DEADBAND_RATIO) if previous else value > threshold * (1 + DEADBAND_RATIO)
    return value <= threshold * (1 + DEADBAND_RATIO) if previous else value < threshold * (1 - DEADBAND_RATIO)


def _raw_verdict(rows, targets, previous=None):
    """(verdict, reason, results, failed keys, banded states) of the window ending at rows[-1], without staleness or
    confirmation. previous maps a metric key to its banded state at the earlier evaluation (None: plain threshold)."""
    results = window_metrics(rows, targets, details=previous is None)
    previous = previous or {}
    states = {}
    for target, r in zip(targets, results):
        if r["value"] is not None:
            states[r["key"]] = _banded_met(target, r["value"], previous.get(r["key"]))
    failed = [r["key"] for r in results if states.get(r["key"]) is False]
    if failed:
        return "not_met", "targets_missed", results, failed, states
    if any(r["value"] is None for r in results):
        missing = any(r["value"] is None and r["metric"] != "app_received_bps" for r in results)
        return "undecided", "no_echo_probe" if missing else "no_rate", results, [], states
    return "met", None, results, [], states


def _window_rows(rows, end):
    """rows[:end] cut to what the window of its newest sample can use (PROBE_SECONDS back),
    so a long walk does not rescan the whole history at every position."""
    start = end - 1
    while start > 0 and rows[end - 1]["sampledAt"] - rows[start - 1]["sampledAt"] <= PROBE_SECONDS:
        start -= 1
    return rows[start:end]


def _stable_verdict(rows, targets):
    """(stable verdict, failed keys of the evaluation that last agreed with it, pending raw verdict or None, banded
    metric states of the newest evaluation).

    Walks the last HYSTERESIS_POSITIONS sample positions oldest first and evaluates the raw window ending at each. Each
    metric carries its banded state from one position to the next (see _banded_met). Only decisive evaluations (met /
    not_met) take part in the confirmation: the stable verdict starts at the first decisive one and flips only when
    CONFIRM_EVALUATIONS consecutive decisive evaluations all differ from it. While it holds, failed keys follow the
    newest evaluation that agreed with it (so a stable not_met keeps naming the missed targets, a stable met has none).
    pending is the newest raw verdict when it differs from the stable one but is not yet confirmed.
    """
    stable = failed = pending = None
    differing = 0
    states = {}
    for end in range(max(1, len(rows) - HYSTERESIS_POSITIONS + 1), len(rows) + 1):
        window = _window_rows(rows, end)
        if len(window) == 1:  # No earlier evidence survived the gap.
            stable, states = None, {}
        verdict, _, _, raw_failed, new_states = _raw_verdict(window, targets, states)
        states = {**states, **new_states}
        if verdict == "undecided":
            continue
        if stable is None or verdict == stable:
            stable, failed, differing = verdict, raw_failed, 0
        else:
            differing += 1
            if differing >= CONFIRM_EVALUATIONS:
                stable, failed, differing = verdict, raw_failed, 0
        pending = verdict if verdict != stable else None
    return stable, failed, pending, states, differing


def demand_verdict(rows, targets, newest, *, progress=None):
    """(verdict, reason, observedAt, metric results, failed metric keys, pending) of one demand (rows oldest first).

    Judged on the last WINDOW_SAMPLES samples of each source, not the newest one. No usable sample of a metric keeps the
    existing undecided reasons (no_rate / no_echo_probe); a single usable sample is still judged, as a window of one.
    Staleness and an undecided newest window are reported at once. Otherwise met / not_met has a dead band per metric and
    confirmation (see _stable_verdict): metrics are always those of the newest window, each with its plain-threshold
    met flag and its banded state; failed keys come from the evaluation behind the stable verdict, so while a flip is
    pending they can disagree with the metrics' own flags. pending is the raw verdict awaiting confirmation, else None.
    """
    if not targets:
        return "undecided", "no_targets", None, [], [], None
    if not rows:
        return "undecided", "no_measurement", None, [], [], None
    last = rows[-1]
    if is_stale(rows, newest):
        return "undecided", "stale_measurement", last["observedAt"], [], [], None
    raw, reason, results, _, _ = _raw_verdict(rows, targets)
    if raw == "undecided":
        return raw, reason, last["observedAt"], results, [], None
    stable, failed, pending, states, differing = _stable_verdict(rows, targets)
    if progress is not None:
        progress.update(required=CONFIRM_EVALUATIONS, remaining=CONFIRM_EVALUATIONS - differing if pending else 0)
    results = [dict(r, state=states.get(r["key"])) for r in results]
    return (stable, "targets_missed" if stable == "not_met" else None, last["observedAt"], results,
            failed if stable == "not_met" else [], pending)


def demand_samples(snapshot):
    """Use the same receiver identity for the baseline, the decision gate and the live verdict."""
    active = {d["demandId"]: d for d in (snapshot.get("startupReceipt") or {}).get("demands") or []}
    by_demand = {}
    # Stable sorting preserves the input order of unnumbered receiver histories.
    for row in sorted(snapshot.get("recentIntervals") or [], key=lambda i: i.get("sequence") or 0):
        demand = row["demandId"]
        if receiver_matches(row, active.get(demand, {})):
            by_demand.setdefault(demand, []).append(row)
    return by_demand


def round_verdict(snapshot, quality_targets):
    """{overall, counts, perUe} for a round snapshot; quality_targets maps demandId to its target list."""
    newest = observation_time(snapshot)
    by_demand = demand_samples(snapshot)
    per_ue = []
    for demand in (snapshot.get("startupReceipt") or {}).get("demands", []):
        progress = {}
        verdict, reason, observed_at, results, failed, pending = demand_verdict(
            by_demand.get(demand["demandId"], []), quality_targets.get(demand["demandId"], []), newest, progress=progress)
        met = [r["met"] for r in results]
        latest = "not_met" if False in met else "met" if met and all(met) else "undecided"
        per_ue.append(dict(demandId=demand["demandId"], ueId=demand["ueId"], serviceId=demand.get("serviceId"),
                           verdict=verdict, reason=reason,
                           observedAt=observed_at, failedMetrics=failed, metrics=results, pending=pending,
                           latest=latest, confirmation=progress or None))
    counts = {k: sum(1 for p in per_ue if p["verdict"] == k) for k in ("met", "not_met", "undecided")}
    overall = ("not_met" if counts["not_met"] else "undecided" if counts["undecided"] or not per_ue else "met")
    return dict(schemaVersion="cityverse.round-verdict/v1", overall=overall, counts=counts, perUe=per_ue)


def sample_shortfalls(snapshot, demand_ids):
    """{demandId: {rate, probes, since}} of the demands whose observation window is too thin to decide on; {} when none is.

    The window of a demand starts at the appliedAt of the newest applied decision that targeted it (samples before that
    describe the old placement), else at the round's start. A throughput sample is a receiver interval; an echo result
    counts when it sent echoes (as the loss window does), and only if its probe started inside the window."""
    by_demand = demand_samples(snapshot)
    short = {}
    now = observation_time(snapshot)
    directions = {d["demandId"]: rate_direction(d.get("direction"))
                  for d in (snapshot.get("startupReceipt") or {}).get("demands") or []}
    for demand in demand_ids:
        since = max((d.get("appliedAt") or 0 for d in snapshot.get("aiDecisions") or ()
                     if d.get("applied") and demand in (d.get("targets") or {})), default=0)
        rows = [r for r in by_demand.get(demand, []) if now - r.get("sampledAt", now) <= PROBE_SECONDS]
        if rows and now - rows[-1].get("sampledAt", now) > STALE_SECONDS:
            rows = []
        direction = directions.get(demand)
        rate = sum(1 for r in _distinct(rows, "receiverInterval") if started_since(r.get("windowOpenedAt", 0), since) and _rate_usable(r, now)
                   and (not direction or rate_direction(r.get("direction")) == direction))
        probes = sum(1 for r in _distinct(rows, "applicationProbe") if (probe := r.get("applicationProbe")) and sent_echoes(probe)
                     and started_since(probe.get("windowStart", 0), since) and _recent(r, now, probe.get("windowEnd")))
        if rate < MIN_DECISION_RATE_SAMPLES or probes < MIN_DECISION_PROBES:
            short[demand] = dict(rate=rate, probes=probes, since=since)
    return short
