"""Direct decision history, per-demand target comparisons and public discussion projection."""

from datetime import datetime
import json
import logging

from backend.onprem.domain.intents.discussion_readmodel import empty_discussion
from backend.onprem.core.time_codec import COMMISSION_WINDOW, seconds
from backend.onprem.domain.evidence.measurements import receiver_time
from backend.onprem.domain.intents.quality_targets import (
    is_loss_target,
    is_rate_target,
    is_rtt_target,
    target_met,
)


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
        return (echo.get("rttMs") or {}).get("p95")
    if is_loss_target(target):
        return echo.get("lossRatio")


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
        d["endedAt"] = stamp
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
        outputSummary={k: v for k, v in fields.items() if k not in ("baseline", "targets", "taskPlan")},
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


def measure(snapshot, sample, stamp):
    demand = sample["demandId"]
    for d in reversed(snapshot.get("aiDecisions", ())):
        if d.get("action") == "hold" or demand not in d.get("targets", {}):
            continue
        if (
            d["phase"] != "applied"
            or d.get("measurementState") in ("receiver_stopped", "round_ended", "incomplete")
            or demand in d.get("comparisons", {})
        ):
            break
        # A buffered receiver report can close before the command readback.
        if sample.get("windowOpenedAt", 0) < d["appliedAt"]:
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

            comparison.append(
                dict(
                    metric=target["metric"], direction=target.get("direction"),
                    target=target["threshold"],
                    before=old,
                    after=new,
                    metBefore=target_met(target, old) if old is not None else None,
                    metAfter=target_met(target, new) if new is not None else None,
                    deltaDeficit=deficit(old) - deficit(new) if old is not None and new is not None else None,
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
                    else "improved"
                    if delta > 0
                    else "worse"
                    if delta < 0
                    else "unchanged",
                )
            )
    return view
