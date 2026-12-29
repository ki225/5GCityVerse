"""Evaluate service targets over recent receiver windows."""

import time
from itertools import islice

from backend.onprem.core.decision_settings import NOISE_MIN_SAMPLES, WINDOW_SAMPLES
from backend.onprem.domain.intents.quality_targets import is_loss_target, is_rate_target, is_rtt_target, rate_direction, target_met
from backend.onprem.domain.scenarios.decision_results import (
    MIN_SIDE_SAMPLES, loss_counts, loss_ratio, metric, probe_p95, sent_echoes, started_since, valid_reading,
)
from backend.onprem.domain.scenarios.decision_verification import receiver_matches

STALE_SECONDS = 30
PROBE_SECONDS = 90
MIN_ECHOES = 20
CONFIRM_EVALUATIONS = 2
HYSTERESIS_POSITIONS = 120
DEADBAND_RATIO = 0.10
LOSS_TRIM_MIN_PROBES = 4
MIN_DECISION_RATE_SAMPLES = 6
MIN_DECISION_PROBES = MIN_SIDE_SAMPLES
METRIC_KEYS = {"app_received_bps": "rate", "app_rtt_ms": "rtt_p95", "app_probe_loss_ratio": "loss"}


def _recent(row, newest, closed):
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


def _window_values(target, rows):
    # The rolling verdict uses individual receiver intervals, already filtered by direction.
    # A post-action comparison instead requires the full window in decision_results.metric.
    if is_rate_target(target):
        return [r["receiverInterval"]["bits_per_second"] for r in rows]
    return [v for v in (metric(target, r) for r in rows) if v is not None]


def _aggregate(target, rows):
    if is_rtt_target(target) or is_rate_target(target):
        values = _window_values(target, rows)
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


def _noise(target, rows):
    values = _window_values(target, rows)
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
    if snapshot.get("directExecution") and snapshot.get("stage") == "running":
        return time.time()
    return max((r["sampledAt"] for r in snapshot.get("recentIntervals") or []), default=0)


def is_stale(rows, newest):
    return newest - rows[-1]["sampledAt"] > STALE_SECONDS


def _distinct(rows, source):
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
    newest = rows[-1]["sampledAt"]
    probes = (r for r in reversed(rows) if r.get("applicationProbe")
              and _recent(r, newest, r["applicationProbe"].get("windowEnd")) and usable(r))
    return list(islice(_distinct(probes, "applicationProbe"), WINDOW_SAMPLES))[::-1]


def window_samples(rows):
    newest = rows[-1]["sampledAt"]
    rate_rows = []
    for row in rows[-WINDOW_SAMPLES:]:
        if row.get("direction") == "bidirectional":
            # The downlink has its own UE receiver. Do not reuse the uplink rate.
            rate_rows.append(dict(row, direction="ul"))
            if leg := row.get("downlink"):
                rate_rows.append(dict(leg, direction="dl", sequence=row.get("sequence"),
                                      sampledAt=row["sampledAt"], observedAt=row["observedAt"]))
        elif rate_direction(row.get("direction")):
            rate_rows.append(row)
    return [r for r in rate_rows if _rate_usable(r, newest)], _recent_probes(rows, _probe_usable)


def loss_samples(rows):
    return _recent_probes(rows, lambda r: loss_ratio(r["applicationProbe"]) is not None)


def window_metrics(rows, targets, *, used_sequences=None, details=True):
    if not rows:
        rate_rows = probe_rows = loss_rows = []
    else:
        rate_rows, probe_rows = window_samples(rows)
        loss_rows = loss_samples(rows)
    results = []
    both_rates = sum(is_rate_target(t) for t in targets) > 1
    for target in targets:
        key = METRIC_KEYS.get(target["metric"])
        if is_rate_target(target):
            matching = (r for r in rate_rows if rate_direction(r["direction"]) == target["direction"])
            window = list(_distinct(matching, "receiverInterval"))
            if both_rates:
                key = "rate_" + target["direction"].lower()
        else:
            window = loss_rows if is_loss_target(target) else probe_rows
        value = _aggregate(target, window)
        if used_sequences is not None:
            used_sequences.update(row["sequence"] for row in window)
        if not details:
            results.append(dict(metric=target["metric"], key=key, value=value))
            continue
        results.append(dict(metric=target["metric"], key=key, targetId=target.get("targetId"), target=target["threshold"],
                            value=value, noise=_noise(target, window), met=None if value is None else target_met(target, value),
                            sampleCount=len(window) if value is not None else 0,
                            windowFrom=window[0]["observedAt"] if window else None,
                            windowTo=window[-1]["observedAt"] if window else None))
    return results


def _banded_met(target, value, previous):
    if previous is None or not valid_reading(value):
        return target_met(target, value)
    threshold = target["threshold"]
    if target["comparator"] == "gte":
        return value >= threshold * (1 - DEADBAND_RATIO) if previous else value > threshold * (1 + DEADBAND_RATIO)
    return value <= threshold * (1 + DEADBAND_RATIO) if previous else value < threshold * (1 - DEADBAND_RATIO)


def _raw_verdict(rows, targets, previous=None):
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
    start = end - 1
    while start > 0 and rows[end - 1]["sampledAt"] - rows[start - 1]["sampledAt"] <= PROBE_SECONDS:
        start -= 1
    return rows[start:end]


def _stable_verdict(rows, targets):
    stable = failed = pending = None
    differing = 0
    states = {}
    for end in range(max(1, len(rows) - HYSTERESIS_POSITIONS + 1), len(rows) + 1):
        window = _window_rows(rows, end)
        if len(window) == 1:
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
    active = {d["demandId"]: d for d in (snapshot.get("startupReceipt") or {}).get("demands") or []}
    by_demand = {}
    for row in sorted(snapshot.get("recentIntervals") or [], key=lambda i: i.get("sequence") or 0):
        demand = row["demandId"]
        if receiver_matches(row, active.get(demand, {})):
            by_demand.setdefault(demand, []).append(row)
    return by_demand


def round_verdict(snapshot, quality_targets):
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
