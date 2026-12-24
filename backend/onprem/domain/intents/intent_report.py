"""Project receiver fulfilment separately from the intent handling lifecycle (TS 28.312 sections 4.7 and 6.2)."""

from backend.onprem.domain.intents.quality_targets import target_met
from backend.onprem.domain.scenarios.decision_results import MIN_SIDE_SAMPLES, valid_reading


def _target(identifier, target, reading):
    count = reading.get("sampleCount", 0)
    value = reading.get("value")
    reason = None
    if not target:
        reason = "missing_target_definition"
    elif not valid_reading(value):
        reason = "no_measurement"
    elif type(count) is not int or count < MIN_SIDE_SAMPLES:
        reason = "insufficient_samples"
    elif not reading.get("windowFrom") or not reading.get("windowTo"):
        reason = "missing_evidence_window"
    elif not target_met(target, value):
        reason = "target_missed"
    result = {k: target.get(k) for k in ("metric", "comparator", "threshold", "unit", "statistic", "direction",
                                         "measurementDefinitionRef", "windowMs")}
    state = "not_met" if reason == "target_missed" else "undecided" if reason else "met"
    return dict(result, targetId=identifier, measurementState=state, reasonCode=reason,
                evidence=dict(value=value, sampleCount=count, minimumSamples=MIN_SIDE_SAMPLES,
                              windowFrom=reading.get("windowFrom"), windowTo=reading.get("windowTo")))


def child_report(key, child, targets, row):
    """Only the pinned expectation and fresh evidence for this UE can satisfy a child."""
    reasons = []
    if not row or child.get("ueId") != row.get("ueId") or child.get("serviceId") != row.get("serviceId"):
        reasons.append("receiver_mismatch" if row else "no_measurement")
        row = {}
    if row.get("reason"):
        reasons.append(row["reason"])
    if row.get("pending"):
        reasons.append("awaiting_confirmation")
    definitions = {t["targetId"]: t for t in targets if t.get("targetId")}
    metrics = {m["metric"]: m for m in row.get("metrics", ())}
    results = []
    for identifier in child.get("targetIds", ()):
        definition = definitions.get(identifier, {})
        target = _target(identifier, definition, metrics.get(definition.get("metric"), {}))
        if target["reasonCode"]:
            reasons.append(target["reasonCode"])
        results.append(target)
    if not results:
        reasons.append("no_targets")
    states = [r["measurementState"] for r in results]
    state = "undecided"
    if "not_met" in states and row.get("verdict") == "not_met" and not row.get("pending"):
        state = "not_met"
    elif not reasons and row.get("verdict") == "met":
        state = "met"
    elif not reasons:
        reasons.append("awaiting_confirmation")
    return dict(child, demandId=key, measurementState=state, observedAt=row.get("observedAt"),
                fulfilmentStatus="FULFILLED" if state == "met" else "NOT_FULFILLED",
                reasonCodes=list(dict.fromkeys(reasons)), targets=results)


def observe(snapshot, demand, targets, reading, sample, now):
    """Reuse the journal's per-demand evaluation. Arm one recovery only after every pinned child was met together."""
    from backend.onprem.domain.scenarios.round_verdict import STALE_SECONDS

    contract = snapshot.get("intentContract") or {}
    children = contract.get("children") or {}
    if snapshot.get("stage") != "running" or demand not in children or snapshot.get("intentRecovery"):
        return
    monitor = snapshot.setdefault("intentMonitoring", {"readings": {}})
    report = child_report(demand, children[demand], targets, reading)
    observations = monitor["readings"]
    observations[demand] = dict(state=report["measurementState"], sampledAt=sample["sampledAt"],
                                jobStartedAt=sample.get("jobStartedAt"))
    active = {r["demandId"]: r for r in snapshot["startupReceipt"]["demands"]}
    monitor["allMet"] = (active.keys() == observations.keys() == children.keys()
                         and all(r["state"] == "met" and 0 <= now - r["sampledAt"] <= STALE_SECONDS
                                 and r["jobStartedAt"] == active[k].get("jobStartedAt")
                                 for k, r in observations.items()))
    if monitor["allMet"]:
        monitor.setdefault("fulfilledAt", sample["observedAt"])
    elif (monitor.get("fulfilledAt") and report["measurementState"] == "not_met"
          and 0 <= now - sample["sampledAt"] <= STALE_SECONDS):
        recovery = dict(status="pending", intentId=contract["intentId"], demandId=demand,
                        targetIds=[t["targetId"] for t in report["targets"] if t["measurementState"] == "not_met"],
                        fulfilledAt=monitor["fulfilledAt"], degradedAt=sample["observedAt"], sequence=sample["sequence"])
        if snapshot.get("humanHandoff"):
            recovery.update(status="blocked", reasonCode="human_handoff")
        snapshot["intentRecovery"] = recovery


def still_degraded(recovery, contract, targets, verdict):
    """A recovery cannot be repurposed for another UE, revision or a newly failing metric."""
    key = recovery["demandId"]
    child = (contract or {}).get("children", {}).get(key)
    if not child or contract["intentId"] != recovery["intentId"]:
        return False
    row = next((r for r in verdict["perUe"] if r["demandId"] == key), None)
    report = child_report(key, child, targets.get(key, []), row)
    return report["measurementState"] == "not_met" and any(
        t["measurementState"] == "not_met" and t["targetId"] in recovery["targetIds"] for t in report["targets"])


def project(stage, verdict=None, *, contract=None, observed_at=None, quality_targets=None, handoff=None, recovery=None, control=None):
    """A completed operation, an incomplete set of demands, or no measurement cannot establish fulfilment."""
    readings = (verdict or {}).get("perUe", [])
    observed = {r["demandId"]: r for r in readings}
    expected = (contract or {}).get("children", {})
    overall = (verdict or {}).get("overall", "undecided")
    children = {key: child_report(key, child, (quality_targets or {}).get(key, []), observed.get(key))
                for key, child in expected.items()}
    reasons = [code for child in children.values() for code in child["reasonCodes"]]
    if not observed or len(observed) != len(readings) or (contract and (not expected or expected.keys() != observed.keys())):
        overall = "undecided"
        reasons.append("incomplete_scope" if observed else "no_measurement")
    elif children:
        states = [child["measurementState"] for child in children.values()]
        overall = "not_met" if "not_met" in states else "undecided" if "undecided" in states else "met"
    if stage in ("completed", "failed", "released", "cancelled", "cleaning"):
        lifecycle = "TERMINATED"
    elif stage in ("suspended", "blocked") or handoff or (control or {}).get("paused"):
        lifecycle = "SUSPENDED"
    elif stage == "running":
        lifecycle = {"met": "FULFILLED", "not_met": "DEGRADED"}.get(overall, "FULFILLING")
    elif stage in ("starting", "needs_definition"):
        lifecycle = "EVALUATING"
    else:
        lifecycle = "RECEIVED"
    if handoff:
        reasons.append(handoff["reasonCode"])
    if (control or {}).get("paused"):
        reasons.append("operator_pause")
    if lifecycle != "FULFILLED" and not reasons:
        reasons.append("targets_missed" if overall == "not_met" else "not_evaluated" if stage == "running" else "not_running")
    report = dict(fulfilmentStatus="FULFILLED" if lifecycle == "FULFILLED" else "NOT_FULFILLED",
                  measurementState=overall, scope="receiver_quality", observedAt=observed_at,
                  reasonCodes=list(dict.fromkeys(reasons)), children=children)
    if contract:
        report.update(intentId=contract["intentId"], contractIntentId=contract["intentId"],
                      scenarioDemandRef=contract.get("scenarioDemandRef"))
    if recovery:
        report["recovery"] = recovery
    return dict(intentLifecycleState=lifecycle, intentReport=report)
