"""Matched receiver evidence across all active UEs. This never changes the action's own target verdict."""

from math import isfinite

from backend.onprem.domain.city.priority import rank
from backend.onprem.domain.intents.quality_targets import RATE_METRIC


def violation_windows(rows, targets):
    """Observed post-action breaches only. Never charge the gaps between probes as downtime."""
    from backend.onprem.domain.scenarios.round_verdict import window_metrics

    windows = []
    for row in rows:
        for m in window_metrics([row], targets):
            if m["met"] is None:
                continue
            if m["metric"] == RATE_METRIC:
                start, end = row.get("windowOpenedAt"), (row.get("receiverInterval") or {}).get("closedAt")
            else:
                probe = row.get("applicationProbe") or {}
                start, end = probe.get("windowStart"), probe.get("windowEnd")
            if start is not None and end is not None and end > start:
                windows.append((start, end, not m["met"]))
    return windows


def _seconds(windows):
    if not windows:
        return None
    seconds = last = 0
    for start, end, missed in sorted(windows):
        if missed:
            seconds += max(0, end - max(last, start))
            last = max(last, end)
    return round(seconds, 6)


def _score(metrics, side):
    # Each UE gets one vote. Its least satisfied target across all services limits its score.
    scores = []
    for m in metrics:
        value, target = m[side], m["target"]
        if value is None or not isfinite(value) or value < 0:
            return None
        if m["metric"] == RATE_METRIC:
            scores.append(min(1, value / target) if target else 1)
        else:
            scores.append(min(1, target / value) if value else 1)
    return min(scores, default=None)


def _summary(rows, side):
    values = [r[side] for r in rows]
    weight = sum(r["weight"] for r in rows)
    squares = sum(v * v for v in values)
    weakest = min(rows, key=lambda r: r[side])
    return dict(mean=sum(values) / len(rows), worst=weakest[side], worstUe=weakest["ueId"],
                weighted=sum(r[side] * r["weight"] for r in rows) / weight,
                weightedFulfilment=sum(r["weight"] for r in rows if r[side] == 1) / weight,
                violations=sum(v < 1 for v in values),
                jain=sum(values) ** 2 / (len(rows) * squares) if squares else None)


def _signals(decision, key, member):
    """Decision-time readings can corroborate a bottleneck, never prove what caused a later change."""
    core = decision.get("coreObservations") or {}
    usage = (decision.get("upfUsage") or {}).get(key) or {}
    cell = (decision.get("gnbLoad") or {}).get(member.get("gnbId")) or {}
    upf = next((u for u in core.get("upfs") or [] if u.get("upfId") and u["upfId"] == member.get("upfId")), {})

    def tc(row):
        return {k: v.get("bottleneck") for k, v in ((row.get("tcMeasured") or {}).get("directions") or {}).items()}

    radio, core_tc = tc(cell), tc(upf)
    indications = [name for name, readings in (("gnb_tc", radio), ("upf_tc", core_tc))
                   if "congested" in readings.values()]
    if (usage.get("policedPercent") or 0) > 0:
        indications.append("qer_drops")
    return dict(demandId=key, gnbId=member.get("gnbId"), upfId=member.get("upfId"), gnbTc=radio, upfTc=core_tc,
                indications=indications, attribution="possible" if indications else "unknown",
                policedPercent=usage.get("policedPercent"), lastReportAgeSeconds=usage.get("lastReportAgeSeconds"))


def decision_impact(decision):
    scope = decision["impactScope"]
    choice = decision.get("choice") or {}
    beneficiaries = choice.get("protects") or decision["targets"]
    comparisons = {**decision.get("peerComparisons", {}), **decision.get("comparisons", {})}
    grouped = {}
    for key, member in scope.items():
        grouped.setdefault(member["ueId"], []).append(key)
    rows = []
    for ue, keys in sorted(grouped.items()):
        metrics = [m for k in keys for m in comparisons.get(k, {}).get("metrics", [])]
        missing = [k for k in keys if not comparisons.get(k, {}).get("metrics")]
        before = _score(metrics, "before") if not missing else None
        after = _score(metrics, "after") if not missing else None
        incomplete = [k for k in keys if k in missing or any(m["before"] is None or m["after"] is None
                                                          for m in comparisons[k]["metrics"])]
        windows = [w for k in keys for w in decision.get("violationWindows", {}).get(k, [])]
        changed = [m["deltaDeficit"] for m in metrics if m.get("significant") and m.get("deltaDeficit")]
        rows.append(dict(ueId=ue, weight=max(rank(scope[k].get("priority")) for k in keys),
                         before=before, after=after, beneficiary=any(k in beneficiaries for k in keys),
                         affected=bool(changed), harmed=any(delta < 0 for delta in changed),
                         missingDemands=incomplete, violationSeconds=_seconds(windows),
                         missedAfter=sorted({m["metric"] for m in metrics if m["metAfter"] is False}),
                         priorSignals=[_signals(decision, k, scope[k]) for k in keys]))
    paired = [r for r in rows if r["before"] is not None and r["after"] is not None]
    complete = len(paired) == len(rows)
    before = _summary(rows, "before") if complete else None
    after = _summary(rows, "after") if complete else None
    seconds = [r["violationSeconds"] for r in rows if r["violationSeconds"] is not None]
    host = (decision.get("coreObservations") or {}).get("host") or {}
    return dict(status="complete" if complete else "insufficient", coverage=len(paired) / len(rows),
                compared=len(paired), total=len(rows), before=before, after=after,
                utilityDelta=after["weighted"] - before["weighted"] if complete else None,
                violationUeSeconds=sum(seconds) if seconds else None, affectedUeCount=sum(r["affected"] for r in rows),
                collateralUes=[r["ueId"] for r in rows if not r["beneficiary"] and r["harmed"]],
                newViolations=[r["ueId"] for r in paired if r["before"] == 1 and r["after"] < 1],
                priorCpuPressurePercent=host.get("cpuPressurePercent"), perUe=rows)
