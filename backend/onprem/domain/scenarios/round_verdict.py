"""Per-demand and overall target verdict of a round, read from the receiver windows and echo probes it already holds.

This is the single source of the "met / not met / undecided" judgement the result screen shows. It uses the same
target definitions and the same metric extraction as the AI decision comparisons (decision_results.metric): rate from
the receiver window, RTT p95 and loss ratio from the echo probe. A demand with no usable evidence is undecided; it is
never judged from an estimate.
"""

from backend.onprem.domain.intents.quality_targets import is_rate_target, target_met
from backend.onprem.domain.scenarios.decision_results import metric

# A demand whose newest receiver window is older than this, relative to the newest window of the round, stopped measuring.
STALE_SECONDS = 30
# The echo probe runs on some receiver windows only; one this close to the newest window still describes it.
PROBE_SECONDS = 60
# Same rule as the RTT p95 of a sample: fewer echoes than this have no percentile.
MIN_ECHOES = 20


def _probe_usable(row):
    probe = row.get("applicationProbe") or {}
    return probe.get("received", 0) >= MIN_ECHOES and (probe.get("rttMs") or {}).get("p95") is not None


def demand_verdict(rows, targets, newest):
    """Verdict of one demand from its receiver windows (oldest first) and quality targets."""
    if not targets:
        return "undecided", "no_targets", None, []
    if not rows:
        return "undecided", "no_measurement", None, []
    last = rows[-1]
    if newest - last["sampledAt"] > STALE_SECONDS:
        return "undecided", "stale_measurement", last["observedAt"], []
    probe = next((r for r in reversed(rows) if _probe_usable(r) and last["sampledAt"] - r["sampledAt"] <= PROBE_SECONDS), None)
    results = []
    for target in targets:
        value = metric(target, last if is_rate_target(target) else probe or {})
        results.append(dict(metric=target["metric"], target=target["threshold"], value=value,
                            met=None if value is None else target_met(target, value)))
    if any(r["met"] is False for r in results):
        return "not_met", None, last["observedAt"], results
    if any(r["met"] is None for r in results):
        missing = any(r["value"] is None and r["metric"] != "app_received_bps" for r in results)
        return "undecided", "no_echo_probe" if missing else "no_rate", last["observedAt"], results
    return "met", None, last["observedAt"], results


def round_verdict(snapshot, quality_targets):
    """{overall, counts, perUe} for a round snapshot; quality_targets maps demandId to its target list."""
    intervals = snapshot.get("recentIntervals") or []
    newest = max((i["sampledAt"] for i in intervals), default=0)
    by_demand = {}
    for row in sorted(intervals, key=lambda i: i["sequence"]):
        by_demand.setdefault(row["demandId"], []).append(row)
    per_ue = []
    for demand in (snapshot.get("startupReceipt") or {}).get("demands", []):
        verdict, reason, observed_at, results = demand_verdict(
            by_demand.get(demand["demandId"], []), quality_targets.get(demand["demandId"], []), newest)
        per_ue.append(dict(demandId=demand["demandId"], ueId=demand["ueId"], verdict=verdict, reason=reason,
                           observedAt=observed_at, metrics=results))
    counts = {k: sum(1 for p in per_ue if p["verdict"] == k) for k in ("met", "not_met", "undecided")}
    overall = ("not_met" if counts["not_met"] else "undecided" if counts["undecided"] or not per_ue else "met")
    return dict(schemaVersion="cityverse.round-verdict/v1", overall=overall, counts=counts, perUe=per_ue)
