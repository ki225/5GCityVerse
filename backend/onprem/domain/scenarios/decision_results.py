"""Compare receiver metrics before and after an action."""

from datetime import datetime
import json
import logging
from math import inf

from backend.onprem.core.decision_settings import CHANGE_RATIO, MEASURE_DEADLINE_SECONDS, MIN_SIDE_SAMPLES
from backend.onprem.domain.scenarios.decision_impact import decision_impact
from backend.onprem.domain.scenarios.decision_recovery import handoff
from backend.onprem.domain.scenarios.decision_verification import (
    data_plane_effect, peer_regressions, verification as verify_change,
)
from backend.onprem.domain.intents.discussion_readmodel import empty_discussion
from backend.onprem.core.time_codec import COMMISSION_WINDOW, seconds
from backend.onprem.domain.evidence.measurements import receiver_time
from backend.onprem.domain.intents.quality_targets import (
    is_loss_target,
    is_rate_target,
    is_rtt_target,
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
    if is_rate_target(target):
        direction = target["direction"].lower()
        if report.get("direction") == "bidirectional":
            if direction == "dl":
                report = report.get("downlink") or {}
        elif report.get("direction") != direction:
            return None
        if target.get("windowMs") == 5000:
            window = report.get("receiverWindow") or {}
            if abs(window.get("seconds", 0) - 5) <= .05:
                return window.get("bits_per_second")
            return None
        return (report.get("receiverInterval") or {}).get("bits_per_second")
    if is_rtt_target(target):
        return probe_p95(echo)
    if is_loss_target(target):
        return loss_ratio(echo)


ECHO_WINDOW_MISMATCH = "Echo and receiver windows do not match"


def echo_matches(report, probe):
    if report.get("direction") == "bidirectional" and not echo_matches(report.get("downlink") or {}, probe):
        return False
    interval = report.get("receiverWindow") or report.get("receiverInterval") or {}
    try:
        closed = interval["closedAt"]
        length = interval.get("seconds") or interval["end"] - interval["start"]
        opened, ended = probe["windowStart"], probe["windowEnd"]
        return (opened < ended and abs(closed - ended) <= 1 and abs(closed - length - opened) <= 1
                and min(closed, ended) > max(closed - length, opened))
    except (KeyError, TypeError):
        return False


def comparisons(d):
    """Before/after rows a decision may be credited with; none once verification was cut off."""
    if (d.get("impact") or {}).get("reason") in ("interrupted", "measurement_timeout"):
        return {}
    return d.get("comparisons") or {}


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
    if fields.get("rollbackPending"):
        # Decided in the storage transaction, so no sample can land between this check and the freeze.
        kept = d.get("impact")
        if kept and not kept["rollbackRequired"]:
            return
        phase = d["phase"]
        if kept:  # A measurement that completed first stands.
            fields = dict(rollbackPending=True)
        else:
            d.pop("fulfilment", None)
            fields = dict(fields, measurementState="incomplete", comparisons={}, afterSampleIds=[], improved=None)
    if phase == "applied" and fields.get("applied"):
        for prior in decisions:
            if prior is d or prior.get("measurementState") != "awaiting_interval":
                continue
            unresolved = set(prior.get("targets", {})) - set(prior.get("comparisons", {}))
            if unresolved.intersection(d.get("targets", {})):
                prior.update(measurementState="superseded", supersededBy=key, endedAt=stamp)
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
        "awaiting_interval", "measured", "round_ended", "incomplete"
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
        message=d.get("error") or d.get("reason") or phase,
        outputSummary={k: fields[k] for k in ("action", "outcome", "applied", "improved", "skipReason", "errorCode",
                                             "measurementState", "negotiationOutcome", "decisionPolicy", "impact", "humanHandoff") if k in fields},
    )
    snapshot.setdefault("aiEvents", []).append(event)


def _scale_option(d):
    readback = d.get("readback") or {}
    options = ((d.get("nfDeployment") or {}).get("options") or {}).get(readback.get("deployment"), ())
    return next((o for o in options if o.get("replicas") == readback.get("readyReplicas")), {})


def idle_upf_retired(d):
    """Retiring a UPF slot that moved no UE cannot be what changed anyone's QoS; only its cost counts."""
    readback = d.get("readback") or {}
    return (_scale_option(d).get("nfType") == "UPF" and readback.get("readyReplicas") == 0
            and not readback.get("previousUpfs"))


def nf_impact(d, results):
    readback = d.get("readback") or {}
    costs = d.get("nfDeployment") or {}
    before_cost = readback.get("totalCostBefore", costs.get("totalCost"))
    option = _scale_option(d)
    after_cost = readback["totalCostAfter"] if "totalCostAfter" in readback else option.get("totalCost")
    metrics = [m for r in results for m in r["metrics"]]
    # A path trial can only take QoS credit from a demand whose UE really moved and newly meets its targets.
    moved = readback.get("previousUpfs") or {}
    path_proven = not option.get("projectedPaths") or any(
        r["ue"] in moved and r["metrics"] and not all(m["metBefore"] for m in r["metrics"])
        and all(m["metAfter"] for m in r["metrics"]) for r in results)
    idle_retired = idle_upf_retired(d)

    def ratio(key):
        if not metrics or any(m[key] is None for m in metrics) or any(not r["metrics"] for r in results):
            return None
        return sum(all(m[key] for m in r["metrics"]) for r in results) / len(results)

    before, after = ratio("metBefore"), ratio("metAfter")
    rollback = True
    if before is None or after is None or not all(r.get("comparable", r["sameJob"]) for r in results):
        reason = "incomparable"
    elif any(m["deltaDeficit"] < 0 for m in metrics):
        reason = "qos_regression"
    elif after > before and path_proven and not idle_retired:
        rollback, reason = False, "qos_improved"
    elif before_cost is not None and after_cost is not None and after_cost < before_cost:
        rollback, reason = False, "cost_reduced"
    else:
        reason = "no_benefit"
    return dict(beforeCost=before_cost, afterCost=after_cost, beforeMetRatio=before,
                afterMetRatio=after, rollbackRequired=rollback, reason=reason)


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
    demand = sample["demandId"]
    close_timed_out(snapshot, stamp)
    for d in reversed(snapshot.get("aiDecisions", ())):
        if d.get("action") == "hold" or demand not in d.get("targets", {}):
            continue
        if (
            d["phase"] != "applied"
            or d.get("measurementState") in ("receiver_stopped", "round_ended", "incomplete")
            or demand in d.get("comparisons", {})
        ):
            break
        if not started_since(sample.get("windowOpenedAt", 0), d["appliedAt"]):
            break
        targets = d["targets"][demand]
        closed, now = receiver_time(sample), seconds(stamp, measurement=True)
        if closed is None or now is None or not COMMISSION_WINDOW.contains_age(now - closed):
            break
        if sample.get("direction") == "bidirectional" and (sample.get("downlink") or {}).get("windowOpenedAt", 0) < d["appliedAt"]:
            break
        windows = [leg.get("receiverWindow") for leg in (sample, sample.get("downlink") or {})]
        if (any(is_rate_target(t) and t.get("windowMs") == 5000 for t in targets)
                and any(w and w["closedAt"] - w["seconds"] < d["appliedAt"] for w in windows)):
            break
        probe = sample.get("applicationProbe") or {}
        if (any(is_rtt_target(t) or is_loss_target(t) for t in targets)
                and (probe.get("windowStart", 0) < d["appliedAt"] or not echo_matches(sample, probe))):
            break
        before = d["baseline"].get(demand, {})
        before_matches = echo_matches(before, before.get("applicationProbe") or {})
        nf = "nfDeployment" in d
        same_job = bool(
            before.get("nativeJobId")
            and before["nativeJobId"] == sample.get("nativeJobId")
            and before.get("jobStartedAt") == sample.get("jobStartedAt")
        )
        readback = d.get("readback") or {}
        comparable = same_job
        if nf and sample["ueId"] in (readback.get("previousUpfs") or {}):
            replacement = (readback.get("replacementJobs") or {}).get(demand)
            comparable = bool(before.get("nativeJobId") and replacement and not same_job
                              and sample.get("nativeJobId") == replacement)
        if nf and sample.get("direction") == "bidirectional":
            comparable = comparable and all(
                (leg.get("downlink") or {}).get("nativeJobId") == str(leg.get("nativeJobId")) + "-dl"
                for leg in (before, sample))
        wrong_job = nf and not comparable
        comparison = []
        for target in targets:
            old, new = metric(target, before), None if wrong_job else metric(target, sample)
            if (is_rtt_target(target) or is_loss_target(target)) and not before_matches:
                old = None

            def deficit(value):
                return max(0, (target["threshold"] - value) * (1 if target["comparator"] == "gte" else -1))

            delta_deficit = deficit(old) - deficit(new) if old is not None and new is not None else None
            met_before = target_met(target, old) if old is not None else None
            met_after = target_met(target, new) if new is not None else None
            comparison.append(
                dict(
                    metric=target["metric"], direction=target.get("direction"),
                    target=target["threshold"],
                    before=old,
                    after=new,
                    metBefore=met_before,
                    metAfter=met_after,
                    deltaDeficit=delta_deficit,
                    significant=significant(old, new, met_before=met_before, met_after=met_after),
                )
            )
        lost_all = probe.get("sent", 0) > 0 and probe.get("received") == 0 and probe.get("lossRatio") == 1
        if not wrong_job and any(
                m["after"] is None and not (m["metric"] == "app_rtt_ms" and lost_all) for m in comparison):
            break
        d.setdefault("comparisons", {})[demand] = dict(ue=sample["ueId"], metrics=comparison, sameJob=same_job,
                                                       comparable=comparable)
        d["afterSampleIds"].append(f"{snapshot['roundId']}:{sample['sequence']}")
        if set(d["comparisons"]) == set(d["targets"]):
            metrics = [m for r in d["comparisons"].values() for m in r["metrics"]]
            changes = [m["deltaDeficit"] for m in metrics]
            improved = None
            if any(v is not None and v < 0 for v in changes):
                improved = False
            elif changes and None not in changes:
                improved = any(v > 0 for v in changes)
            met = [m["metAfter"] for m in metrics]
            extra = {}
            if nf:
                impact = extra["impact"] = nf_impact(d, d["comparisons"].values())
                improved = None if impact["reason"] == "incomparable" else not impact["rollbackRequired"]
            snapshot["sequence"] += 1
            record_event(
                snapshot,
                (
                    d["id"],
                    "measured",
                    dict(
                        improved=improved,
                        measurementState="measured",
                        fulfilment="not_met" if False in met else "met" if met and all(met) else "unknown",
                        outcome="improved"
                        if improved
                        else "no-improvement"
                        if improved is False
                        else "incomparable",
                        measuredAt=stamp,
                        comparisons=d["comparisons"],
                        verificationState="complete" if all(v is not None for v in changes) else "pending",
                        pendingDemandIds=pending_demands(d),
                        dataPlaneEffective=data_plane_effect(d, d["comparisons"]),
                        peerRegressions=peer_regressions(d),
                        **extra,
                    ),
                ),
                stamp,
            )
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
        if d.get("needsRenegotiation"):
            view.update(decisionState="infeasible", predictedServiceFeasibility="infeasible",
                        reasonCodes=["service_negotiation_required"])
        return view
    if not d.get("agentId") and phase not in ("applying", "applied", "measured") and not d.get("baseline"):
        if phase == "awaiting_approval":
            view["pauseReason"] = "approval.pending"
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
    if kind == "scale_nf" and d.get("impact"):
        rollback = (d.get("rollback") or {}).get("status")
        view["nfImpact"] = dict(d["impact"], rollback=rollback, deployment=d["readback"]["deployment"])
        if rollback == "failed":
            view.update(executionState="failed", attentionRequired=True, observedFulfilment="unknown")
            view["operations"][0]["state"] = "failed"
    if kind == "update_qos" and d.get("applied"):
        q = d["readback"]
        comparison = None
        demand = d["choice"]["demandId"]
        rows = comparisons(d).get(demand, {}).get("metrics", [])
        rates = [dict(metric="dl_throughput" if m.get("direction") == "DL" else "ul_throughput",
                      beforeBps=m["before"], afterBps=m["after"]) for m in rows
                 if m["metric"] == "app_received_bps" and m["before"] is not None and m["after"] is not None]
        baseline = d["baseline"].get(demand) or {}
        if (
            comparisons(d).get(demand, {}).get("sameJob")
            and rates
            and baseline.get("observedAt")
        ):
            comparison = dict(
                basis="same_native_job",
                observationId=d["afterSampleIds"][0],
                observedAt=datetime.fromisoformat(d["measuredAt"]).timestamp(),
                baselineClosedAt=datetime.fromisoformat(baseline["observedAt"]).timestamp(),
                rates=rates,
            )
        view["qosReadbacks"] = [dict(q, operationId=d["id"], receiverComparison=comparison)]
    view["perUeProgress"] = []
    for result in comparisons(d).values():
        for m in result["metrics"]:
            if m["metric"] != "app_received_bps":
                continue
            delta = m["after"] - m["before"] if m["before"] is not None and m["after"] is not None else None
            view["perUeProgress"].append(
                dict(
                    ueRef=result["ue"], direction=m.get("direction") or "UL",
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
