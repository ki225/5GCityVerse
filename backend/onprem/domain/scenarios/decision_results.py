"""Compare receiver metrics before and after an action."""

from datetime import datetime
import json
import logging
from math import inf

from backend.onprem.core.decision_settings import CHANGE_RATIO, MEASURE_DEADLINE_SECONDS, MIN_SIDE_SAMPLES
from backend.onprem.domain.scenarios.decision_impact import decision_impact, violation_windows
from backend.onprem.domain.scenarios.decision_recovery import handoff
from backend.onprem.domain.scenarios.decision_verification import (
    data_plane_effect, peer_regressions, receiver_matches, verification as verify_change,
)
from backend.onprem.domain.intents.discussion_readmodel import empty_discussion
from backend.onprem.domain.intents.quality_targets import (
    is_loss_target,
    is_rate_target,
    is_rtt_target,
    rate_direction,
    target_met,
)


MIN_AFTER_RATE_SAMPLES = MIN_SIDE_SAMPLES
MIN_AFTER_PROBES = MIN_SIDE_SAMPLES
MIN_BEFORE_SAMPLES = MIN_SIDE_SAMPLES


def significant(before, after, noise=0, met_before=None, met_after=None):
    """Check for a target crossing or a change above noise and threshold."""
    if before is None or after is None:
        return False
    if met_before is not None and met_after is not None and met_before != met_after:
        return True
    delta = abs(after - before)
    return delta > abs(before) * CHANGE_RATIO and delta > (noise or 0)


def direction(m):
    """Classify one metric change."""
    delta = m.get("deltaDeficit")
    if delta is None:
        return None
    if delta > 0 and m.get("significant"):
        return "better"
    if delta < 0:
        if m.get("significant"):
            return "worse"
        before, after = m.get("before"), m.get("after")
        if m.get("metAfter") is False and before is not None and after is not None and abs(after - before) >= abs(before) * CHANGE_RATIO / 2:
            return "worse"
    return None


def judge(metrics):
    """Combine metric changes into a decision outcome."""
    kinds = [direction(m) for m in metrics]
    if "worse" in kinds:
        return False, "mixed" if "better" in kinds else "no-improvement"
    if not metrics or any(m.get("deltaDeficit") is None for m in metrics):
        return None, "incomparable"
    return ("better" in kinds), ("improved" if "better" in kinds else "no-improvement")


def sent_echoes(probe):
    sent = probe.get("sent")
    return type(sent) is int and sent > 0


def loss_counts(probe):
    """Count probes sent and received on time."""
    sent, lost, received = probe.get("sent"), probe.get("lost"), probe.get("received")
    if sent_echoes(probe):
        if lost is None and type(received) is int:
            lost = sent - received
        if type(lost) is int and 0 <= lost <= sent:
            return lost, sent


def loss_ratio(probe):
    if "sent" in probe:
        if not sent_echoes(probe):
            return None
        if "lost" in probe or "received" in probe:
            counts = loss_counts(probe)
            return counts[0] / counts[1] if counts else None
    ratio = probe.get("lossRatio")
    if type(ratio) in (int, float) and 0 <= ratio <= 1:
        return ratio


def valid_reading(value):
    return type(value) in (int, float) and 0 <= value < inf


def started_since(start, since):
    return valid_reading(start) and start >= since


def probe_p95(probe):
    rtt = probe.get("rttMs")
    return rtt.get("p95") if isinstance(rtt, dict) else None


def metric(target, report):
    echo = report.get("applicationProbe") or {}
    if is_rate_target(target) and rate_direction(report.get("direction")) == target["direction"]:
        return (report.get("receiverInterval") or {}).get("bits_per_second")
    if is_rtt_target(target):
        return probe_p95(echo)
    if is_loss_target(target):
        return loss_ratio(echo)


def record_event(snapshot, item, stamp):
    run = snapshot["roundId"]
    decisions = snapshot.setdefault("aiDecisions", [])
    key, phase, fields = item
    if phase == "deciding":
        if fields.get("trigger") == "automatic":
            snapshot["automaticDecisions"] = snapshot.get("automaticDecisions", 0) + 1
            recovery = snapshot.get("intentRecovery") or {}
            if recovery.get("status") == "pending":
                recovery.update(status="running", decisionId=key, startedAt=stamp)
                fields["recoveryFor"] = recovery["intentId"]
        cycle = snapshot.get("decisionCount", 0)
        snapshot["decisionCount"] = cycle + 1
        decisions.append(
            dict(
                id=key,
                cycle=cycle,
                at=stamp,
                reason=None,
                action=None,
                applied=None,
                improved=None,
                afterSampleIds=[],
                beforeSampleIds=[],
            )
        )
        del decisions[:-1000]
    d = next(row for row in reversed(decisions) if row["id"] == key)
    d.update(fields, phase=phase)
    if d.get("action") and d["action"] != "hold":
        if d.get("measurementState") in ("awaiting_interval", "round_ended"):
            d.update(verificationState="pending", pendingDemandIds=pending_demands(d))
        d["verification"] = verify_change(d)
    timings = d.get("phaseTimings")
    measurement = d.get("measurementState")
    finished = phase in ("completed", "measured", "failed", "cancelled") or (
        phase == "applied" and measurement in ("round_ended", "receiver_stopped", "no_active_demand")
    )
    if timings is not None and phase in ("applied", "measured") and measurement in (
        "awaiting_interval", "measured", "round_ended"
    ):
        timing = dict(startedAt=d["appliedAt"])
        if finished:
            end = datetime.fromisoformat(stamp).timestamp()
            timing.update(endedAt=end, seconds=round(max(0, end - d["appliedAt"]), 3))
        timings = dict(timings, measure=timing)
        fields["phaseTimings"] = d["phaseTimings"] = timings
    if finished:
        if incident := handoff(d, stamp):
            d["humanHandoff"] = fields["humanHandoff"] = incident
            snapshot.setdefault("humanHandoff", incident)
        recovery = snapshot.get("intentRecovery") or {}
        if recovery.get("decisionId") == key:
            recovery.update(status=phase, outcome=d.get("outcome"), endedAt=stamp)
            if d.get("skipReason"):
                recovery["reasonCode"] = d["skipReason"]
        elif snapshot.get("humanHandoff") and recovery.get("status") == "pending":
            recovery.update(status="blocked", reasonCode="human_handoff")
        if d.get("impactScope") and (phase == "measured" or measurement == "round_ended"):
            impact = d["impact"] = decision_impact(d)
            fields["impact"] = {k: v for k, v in impact.items() if k != "perUe"}
        d["endedAt"] = stamp
        if measurement in ("measured", "round_ended", "receiver_stopped", "no_active_demand") and d.get("traceparent"):
            from backend.onprem.core.agent_telemetry import verification
            verification(d)
        logging.getLogger("uvicorn.error.scenario_ai").info(
            "scenario_decision_timing round=%s cycle=%s id=%s startedAt=%s endedAt=%s outcome=%s "
            "action=%s timeoutSource=%s operationStep=%s phases=%s settings=%s",
            run, d["cycle"], key, d["at"], stamp, d.get("outcome"), d.get("action"),
            d.get("timeoutSource"), d.get("operationStep"), json.dumps(timings), json.dumps(d.get("timingSettings")),
        )
    event = dict(
        id=f"{run}:{snapshot['sequence']}",
        sequence=snapshot["sequence"],
        at=stamp,
        timestamp=stamp,
        cycle=d["cycle"],
        phase=phase,
        callId=key,
        actionId=key,
        tool=d.get("action") or "discussion",
        source="ai",
        role="executor"
        if phase in ("applying", "applied")
        else "validator"
        if phase == "measured"
        else "planner",
        startedAt=d["at"],
        endedAt=stamp if finished else None,
        inputSummary=d.get("choice"),
        status=phase,
        message=(d.get("humanHandoff") or {}).get("reason") or d.get("error") or d.get("reason") or phase,
        outputSummary={k: fields[k] for k in ("action", "outcome", "applied", "improved", "skipReason", "errorCode",
                                             "measurementState", "negotiationOutcome", "decisionPolicy", "impact", "humanHandoff") if k in fields},
    )
    snapshot.setdefault("aiEvents", []).append(event)


def _after_rows(snapshot, decision, demand, sample):
    """Select samples recorded after the action."""
    rows = {r["sequence"]: r for r in snapshot.get("recentIntervals", ())
            if r["demandId"] == demand and all(r.get(k) == sample.get(k)
                                               for k in ("ueId", "serviceId", "nativeJobId", "jobStartedAt", "direction"))}
    rows[sample["sequence"]] = sample
    applied = decision["appliedAt"]
    result = []
    for _, row in sorted(rows.items()):
        opened = row.get("windowOpenedAt", 0)
        closed = (row.get("receiverInterval") or {}).get("closedAt")
        if (not started_since(opened, applied) or not started_since(row.get("sampledAt"), applied)
                or (closed is not None and not started_since(closed, opened))):
            continue
        if not started_since((row.get("applicationProbe") or {}).get("windowStart", 0), applied):
            row = dict(row, applicationProbe=None)
        result.append(row)
    return result


def measure_deadline(decision):
    interval = (decision.get("timingSettings") or {}).get("intervalSeconds") or 0
    return max(MEASURE_DEADLINE_SECONDS, MIN_SIDE_SAMPLES * interval)


def pending_demands(d):
    rows = {**d.get("comparisons", {}), **d.get("peerComparisons", {})}
    return sorted(key for key in d.get("impactScope") or d.get("targets") or {}
                  if not rows.get(key, {}).get("metrics")
                  or any(m.get("before") is None or m.get("after") is None for m in rows[key]["metrics"]))


def _finish_measurement(snapshot, d, stamp):
    comparisons = d.get("comparisons", {})
    fields = dict(measurementState="measured", measuredAt=stamp, comparisons=comparisons,
                  dataPlaneEffective=data_plane_effect(d, comparisons))
    if comparisons and comparisons.keys() == d["targets"].keys():
        metrics = [m for r in comparisons.values() for m in r["metrics"]]
        improved, outcome = judge(metrics)
        met = [m["metAfter"] for m in metrics]
        fields.update(improved=improved, outcome=outcome,
                      fulfilment="not_met" if False in met else "met" if met and all(met) else "unknown")
    else:
        fields.update(improved=None, outcome="incomparable", fulfilment="unknown",
                      measurementTimedOut=True, incomparableReason="measurement-timeout")
    fields.update(targetOutcome=fields["outcome"], peerRegressions=peer_regressions(d))
    missing = pending_demands(d)
    fields.update(verificationState="pending" if missing else "complete", pendingDemandIds=missing)
    if missing:
        timeout = any(key not in comparisons and key not in d.get("peerComparisons", {}) for key in missing)
        fields.update(measurementTimedOut=timeout,
                      incomparableReason="measurement-timeout" if timeout else "insufficient-samples")
        if fields["fulfilment"] != "not_met":
            fields["fulfilment"] = "unknown"
        if fields["improved"] is not False:
            fields.update(improved=None, outcome="incomparable")
    if fields["peerRegressions"]:
        fields.update(improved=False, outcome="mixed" if fields["improved"] else "no-improvement",
                      fulfilment="not_met")
    snapshot["sequence"] += 1
    record_event(snapshot, (d["id"], "measured", fields), stamp)


def close_timed_out(snapshot, stamp):
    """Close decisions past the measurement deadline."""
    now = datetime.fromisoformat(stamp).timestamp()
    for d in snapshot.get("aiDecisions", ()):
        if d.get("phase") != "applied" or d.get("measurementState") != "awaiting_interval":
            continue
        if now - d.get("appliedAt", now) < measure_deadline(d):
            continue
        _finish_measurement(snapshot, d, stamp)


def measure(snapshot, sample, stamp):
    from backend.onprem.domain.scenarios.round_verdict import loss_samples, window_metrics

    demand = sample["demandId"]
    close_timed_out(snapshot, stamp)
    for d in reversed(snapshot.get("aiDecisions", ())):
        scope = d.get("impactScope") or {}
        peer = demand not in d.get("targets", {})
        if d.get("action") == "hold" or (peer and demand not in scope):
            continue
        bucket = "peerComparisons" if peer else "comparisons"
        if (
            d["phase"] != "applied"
            or d.get("measurementState") in ("receiver_stopped", "round_ended")
            or demand in d.get(bucket, {})
        ):
            break
        if not started_since(sample.get("windowOpenedAt", 0), d["appliedAt"]):
            break
        targets = scope[demand]["targets"] if peer else d["targets"][demand]
        before = d["baseline"].get(demand) or {}
        active = next((r for r in (snapshot.get("startupReceipt") or {}).get("demands", ())
                       if r["demandId"] == demand), {})
        if not receiver_matches(sample, scope.get(demand) or {"ueId": before.get("ueId")}) or not receiver_matches(sample, active):
            break
        before_window = {m["metric"]: m for m in before.get("windowQos") or () if m.get("metric")}
        before_count = {}
        for key, row in before_window.items():
            count = row.get("sampleCount")
            before_count[key] = count if type(count) is int and count > 0 else 0
        after_rows = _after_rows(snapshot, d, demand, sample)
        used = set()
        after_window = {m["metric"]: m for m in window_metrics(after_rows, targets, used_sequences=used)}
        probes = [r["applicationProbe"] for r in loss_samples(after_rows)] if after_rows else []
        lost_all = (
            len(probes) >= MIN_AFTER_PROBES
            and all(sent_echoes(p) and p.get("received") == 0 and loss_ratio(p) == 1 for p in probes)
        )
        comparison = []
        for target in targets:
            baseline = before_window.get(target["metric"], {})
            old = baseline.get("value")
            noise = baseline.get("noise") or 0
            thin = before_count.get(target["metric"], 0) < MIN_BEFORE_SAMPLES
            if thin or not valid_reading(old) or not valid_reading(noise):
                old, noise = None, 0
            found = after_window.get(target["metric"], {})
            need = MIN_AFTER_RATE_SAMPLES if is_rate_target(target) else MIN_AFTER_PROBES
            new = found.get("value") if found.get("sampleCount", 0) >= need else None
            if new is None and lost_all and is_loss_target(target):
                new = 1.0

            def deficit(value):
                return max(0, (target["threshold"] - value) * (1 if target["comparator"] == "gte" else -1))

            delta_deficit = deficit(old) - deficit(new) if old is not None and new is not None else None
            met_before = target_met(target, old) if old is not None else None
            met_after = target_met(target, new) if new is not None else None
            comparison.append(
                dict(
                    metric=target["metric"],
                    targetId=target.get("targetId"),
                    direction=target.get("direction"),
                    comparator=target["comparator"],
                    unit=target.get("unit"),
                    statistic=target.get("statistic"),
                    windowFrom=found.get("windowFrom"),
                    windowTo=found.get("windowTo"),
                    beforeWindowFrom=baseline.get("windowFrom"),
                    beforeWindowTo=baseline.get("windowTo"),
                    noise=noise,
                    significant=significant(old, new, noise, met_before, met_after),
                    target=target["threshold"],
                    before=old,
                    after=new,
                    metBefore=met_before,
                    metAfter=met_after,
                    deltaDeficit=delta_deficit,
                )
            )
        if any(m["after"] is None and not (m["metric"] == "app_rtt_ms" and lost_all) for m in comparison):
            d.update(verificationState="pending", pendingDemandIds=pending_demands(d))
            break
        if scope:
            d.setdefault("violationWindows", {})[demand] = violation_windows(after_rows, targets)
        d.setdefault(bucket, {})[demand] = dict(
            ue=sample["ueId"],
            sampleIds=[f"{snapshot['roundId']}:{n}" for n in sorted(used)],
            metrics=comparison,
            afterSampleCount={k: v["sampleCount"] for k, v in after_window.items()},
            beforeSampleCount=before_count,
            sameJob=bool(
                before.get("nativeJobId")
                and before["nativeJobId"] == sample.get("nativeJobId")
                and before.get("jobStartedAt") == sample.get("jobStartedAt")
            ),
        )
        d["afterSampleIds"].extend(
            f"{snapshot['roundId']}:{n}" for n in sorted(used) if f"{snapshot['roundId']}:{n}" not in d["afterSampleIds"]
        )
        measured = d.get("comparisons", {}).keys() | d.get("peerComparisons", {}).keys()
        if measured == (scope or d["targets"]).keys():
            _finish_measurement(snapshot, d, stamp)
        else:
            d.update(verificationState="pending", pendingDemandIds=pending_demands(d))
        break


def discussion(snapshot):
    run = snapshot["roundId"]
    view = empty_discussion(run)
    decisions = snapshot.get("aiDecisions")
    if not decisions:
        return view
    d = decisions[-1]
    phase = d["phase"]
    view.update(
        decisionRoundId=d["id"],
        attempt=d["cycle"] + 1,
        phase=phase,
        discussionState="completed"
        if d.get("choice")
        else "running"
        if phase in ("deciding", "discussed")
        else "not_started",
        reasonCodes=[d["errorCode"]] if d.get("errorCode") else [],
        modelProvenance=d.get("provenance", []),
    )
    if incident := snapshot.get("humanHandoff"):
        view["reasonCodes"].append(incident["reasonCode"])
    for role, assessment in d.get("discussion", {}).items():
        view["messages"].append(
            dict(
                messageId=d["id"] + "-" + role,
                senderRole=role,
                phase="discussion",
                roundId=run,
                assessment=assessment["assessment"],
                findings=[],
                objections=[],
                responses=[],
                reasonCodes=[],
                requestedEvidenceRefs=[],
            )
        )
    kind = d.get("action")
    if not kind:
        return view
    view.update(
        decisionState="feasible",
        candidates=[
            dict(
                proposalId=d["id"],
                actionCount=int(kind != "hold"),
                actionKinds=[] if kind == "hold" else [kind],
            )
        ],
    )
    if kind == "hold":
        view["placementOutcome"] = "no-op"
        return view
    state = {
        "applying": "in-flight",
        "applied": "succeeded",
        "measured": "succeeded",
        "failed": "failed",
        "cancelled": "unknown",
    }.get(phase, "pending")
    view.update(
        executionAllowed=True,
        managedPlan=dict(proposalId=d["id"], operationId=d["id"]),
        executionState={"in-flight": "applying", "pending": "prepared"}.get(state, state),
        operations=[dict(operationId=d["id"], state=state)],
        operationApplied=d["applied"],
        observedFulfilment=d.get("fulfilment", "not_measured"),
    )
    if kind == "update_qos" and d.get("applied"):
        q = d["readback"]
        comparison = None
        demand = d["choice"]["demandId"]
        rows = d.get("comparisons", {}).get(demand, {}).get("metrics", [])
        rate = next((m for m in rows if m["metric"] == "app_received_bps"), None)
        baseline = d["baseline"].get(demand) or {}
        if (
            d.get("comparisons", {}).get(demand, {}).get("sameJob")
            and rate
            and rate["before"] is not None
            and rate["after"] is not None
            and baseline.get("observedAt")
        ):
            comparison = dict(
                basis="same_native_job",
                observationId=d["afterSampleIds"][0],
                observedAt=datetime.fromisoformat(d["measuredAt"]).timestamp(),
                baselineClosedAt=datetime.fromisoformat(baseline["observedAt"]).timestamp(),
                rates=[dict(metric="ul_throughput", beforeBps=rate["before"], afterBps=rate["after"])],
            )
        view["qosReadbacks"] = [dict(q, operationId=d["id"], receiverComparison=comparison)]
    view["perUeProgress"] = []
    for result in d.get("comparisons", {}).values():
        for m in result["metrics"]:
            if m["metric"] != "app_received_bps":
                continue
            delta = m["after"] - m["before"] if m["before"] is not None and m["after"] is not None else None
            view["perUeProgress"].append(
                dict(
                    ueRef=result["ue"],
                    beforeBps=m["before"],
                    afterBps=m["after"],
                    targetBps=m["target"],
                    metBefore=m["metBefore"],
                    metAfter=m["metAfter"],
                    deltaBps=delta,
                    status="incomparable"
                    if delta is None
                    else "unchanged"
                    if not significant(m["before"], m["after"], m.get("noise"), m["metBefore"], m["metAfter"])
                    else "improved"
                    if delta > 0
                    else "worse",
                )
            )
    return view
