"""Measured before/after report of one versioned management-goal round.

The round stores baseline, final and retained window counts. Decisions and live status are projected on read.
"""
from copy import deepcopy
import re
import time

from backend.onprem.core.time_codec import COMMISSION_MAX_AGE_SECONDS
from backend.onprem.domain.intents.quality_targets import LOSS_METRIC, RATE_METRIC, RTT_METRIC
from backend.onprem.domain.scenarios.assurance import WINDOWS, _judge, _window, assurance
from backend.onprem.domain.scenarios.decision_results import comparisons

_DECISIONS = 20


def new_report(run, revision, intent_id=None, goals=None):
    report = dict(intentId=intent_id, roundId=run, revision=revision, baseline=None, final=None)
    if goals and "qosPolicy" in goals:
        # PCC rule / Session-AMBR trial state (TS 23.503 §6.3.1, §6.4); "pending" claims nothing applied.
        report["qosPolicy"] = dict(status="pending", requested=deepcopy(goals["qosPolicy"]))
    elif goals and goals.get("allowScaling") is False:
        report["observeOnly"] = True  # Private: allows a partial violated baseline; project() drops it.
    if goals and goals.get("allowStartupUpf") is True:
        report["startupUpfRequested"] = goals.get("initialUpfSelection")  # Private: opt-in; project() drops it.
    return report


def _assurance(snapshot, now, *, baseline=False):
    targets = {row["demandId"]: row.get("observationTargets") or []
               for row in snapshot["startupReceipt"]["demands"]}
    return assurance(snapshot, targets, now=now, baseline=baseline)


def record_baseline(snapshot, now):
    report = snapshot.get("managementReport")
    if (not report or report["baseline"] or snapshot["stage"] != "running"
            or any("baseline" in d for d in snapshot.get("aiDecisions", ()))):
        return
    policy = report.get("qosPolicy")
    result = _assurance(snapshot, now, baseline=not policy)
    if result["demands"] and all(d.get("targets") and all(t["status"] != "unknown" for t in d["targets"])
                                 for d in result["demands"].values()):
        report["baseline"] = result
    elif report.get("observeOnly") or ((policy or {}).get("requested") or {}).get("trigger") == "onContention":
        # Local heuristic: heavy congestion can starve the echo probe. Judge only the newest
        # windows (no earlier-pair fallback); missing RTT/loss stays unknown.
        result = _assurance(snapshot, now)
        if result["status"] == "violated" and all(map(_sustained_miss, result["demands"].values())):
            report["baseline"] = result


def _sustained_miss(demand):
    """Fully measured, or only RTT/loss missing while a rate target missed WINDOWS contiguous windows."""
    targets = demand.get("targets")
    if not demand.get("evidence") or not targets:
        return False
    missing = {t["metric"] for t in targets if t["status"] == "unknown"}
    return not missing or missing <= {RTT_METRIC, LOSS_METRIC} and any(
        t["metric"] == RATE_METRIC and t["status"] == "violated" and t["consecutiveBreaches"] >= WINDOWS
        for t in targets)


_OUTCOMES = ("unprobed", "unknown", "met", "violated")  # Ascending precedence for one repeated window.


def _window_outcomes(snapshot, now):
    """Local reporting: per-demand verdicts of the retained intervals only, never the whole round.

    recentIntervals is bounded and shared by all demands, so zero counts mean no retained evidence.
    "unprobed": no echo probe was run and only RTT/loss is undecided; a failed probe is "unknown".
    """
    rows = {row["demandId"]: row for row in snapshot["startupReceipt"]["demands"]}
    found = {demand: {} for demand in rows}
    for sample in snapshot.get("recentIntervals", ()):
        row = rows.get(sample.get("demandId"))
        if row is None:
            continue
        targets = row.get("observationTargets")
        window, _ = _window(sample, row, now, historical=True)
        status, values = _judge(window, targets) if window and targets else ("unknown", [])
        if (status == "unknown" and values and sample.get("applicationProbe", False) is None
                and all(v["met"] is not None or v["metric"] in (RTT_METRIC, LOSS_METRIC) for v in values)):
            status = "unprobed"
        interval = sample.get("receiverWindow") or sample.get("receiverInterval")
        key = repr((sample.get("nativeJobId"), sample.get("jobStartedAt"), interval.get("start"), interval.get("end"))
                   if isinstance(interval, dict) else sample.get("sequence"))
        windows = found[row["demandId"]]
        windows[key] = max(windows.get(key, status), status, key=_OUTCOMES.index)
    return [dict(demandId=demand, **{name: list(windows.values()).count(name) for name in _OUTCOMES})
            for demand, windows in found.items()]


def freeze_final(snapshot, stage, now):
    report = snapshot.get("managementReport")
    if not report or report["final"] or stage not in ("cleaning", "completed", "failed"):
        return
    # Computed once, from what was retained at the cut-off; an interrupted trial does not erase this history.
    report["windowOutcomes"] = _window_outcomes(snapshot, now)
    policy = report.get("qosPolicy") or {}
    observed = ("observation", "protectedObservation") if "protectedDemandId" in (
        policy.get("requested") or {}) else ("observation",)
    # A started second cap (TS 29.514 §4.2.3.2) supersedes the first cap's observations.
    replan = policy.get("replan") or {}
    latest = replan if replan.get("status") not in (None, "skipped") else policy
    # Local proof of "never attempted": the coordinator persists 'selection' before any PCC checkpoint
    # or N5 write (TS 29.514 §4.2.2), and end() awaits its tasks before this freeze. So a bare
    # onContention record has nothing in flight and fresh windows still describe the unshaped service.
    untried = (set(policy) == {"status", "requested"} and policy["status"] == "pending"
               and policy["requested"].get("trigger") == "onContention" and not snapshot.get("aiDecisions"))
    if (policy.get("status") not in (None, "skipped") and not untried
            and not all((latest.get(key) or {}).get("evidence") for key in observed)):
        # Local reporting: an interrupted trial cannot reuse a pre-policy
        # success. Its original baseline and raw samples remain available.
        snapshot = dict(snapshot, recentIntervals=[])
    report["final"] = _assurance(
        snapshot if snapshot["stage"] == "running" else dict(snapshot, stage=stage), now)


def unsafe_stop(decisions):
    found = None
    for row in decisions:
        diagnostic = row.get("diagnostic") or {}
        compensation = diagnostic.get("status") if diagnostic.get("deployment") else None
        if (row.get("outcome") == "rollback_failed" or (row.get("rollback") or {}).get("status") == "failed"
                or compensation == "failure" or diagnostic.get("routesRestored") is False):
            return "rollback_failed"
        if compensation == "unknown" or row.get("cancelledPhase") == "applying":
            found = "apply_ambiguous"
    return found


def _present(fields):
    return {key: value for key, value in fields.items() if value is not None}


def _change(row):
    choice, receipt = row.get("choice") or {}, row.get("readback") or {}
    name, count = choice.get("deployment"), choice.get("replicas")
    if (choice.get("kind") != "scale_nf" or not name
            or (receipt.get("deployment"), receipt.get("readyReplicas")) != (name, count)):
        return None
    options = ((row.get("nfDeployment") or {}).get("options") or {}).get(name, ())
    option = next((o for o in options if o.get("replicas") == count), {})
    return _present(dict(
        deployment=name, nfType=option.get("nfType"), siteId=option.get("siteId"),
        previousReplicas=receipt.get("previousReplicas"), replicas=count,
        estimatedCostDelta=option.get("deltaCost"),
        costBefore=receipt.get("totalCostBefore"), costAfter=receipt.get("totalCostAfter")))


def _source(row):
    """Who chose the recorded action; absent when the record cannot show it."""
    if row.get("decisionSource") in ("model", "guard"):
        return row["decisionSource"]
    provenance = row.get("provenance")
    if not row.get("action") or not isinstance(provenance, list):
        return None
    if not provenance:
        return "guard" if row["action"] == "hold" else None  # No model was asked.
    if not any(_map(p).get("phase") == "decision" for p in provenance):
        return None
    # An older guard override kept the model's provenance, so an unflagged hold cannot be attributed.
    return "unflagged" if row["action"] == "hold" else "model"


def _map(value):
    return value if isinstance(value, dict) else {}


def _measured(row):
    keys = ("metric", "direction", "target", "before", "after", "metBefore", "metAfter")
    found = []
    for demand, result in _map(comparisons(row)).items():
        metrics = _map(result).get("metrics")
        if isinstance(metrics, list):
            found.append(dict(demandId=demand, comparable=result.get("comparable") is True,
                              metrics=[{key: _map(metric).get(key) for key in keys} for metric in metrics]))
    return found or None


def _previous_upfs(moved, change):
    """Workload names only, and only when the destination replica readback confirmed the change."""
    if not change:
        return None
    return {ue: name for ue, name in moved.items()
            if isinstance(name, str) and re.fullmatch(r"[a-z0-9]([a-z0-9-]{0,251}[a-z0-9])?", name)} or None


_ROLES = ("capacity_deployment", "qos_policy", "session_continuity")
_PHASES = ("discussion", "decision", "execution", "measure", "measurement")
_DELEGATION_STATES = ("sent", "accepted", "completed", "rejected", "escalated", "cancelled")


def _code(value):
    return value if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value) else None


def _steps(row):
    """Only the structured verdict and its public reason, never prompts or internal messages."""
    timings, discussion = _map(row.get("phaseTimings")), _map(row.get("discussion"))
    seconds = {name: _amount(_map(timings.get(name)).get("seconds")) for name in _PHASES}
    roles = []
    for role in _ROLES:
        review = _map(discussion.get(role))
        if review.get("assessment") in ("feasible", "infeasible", "unknown"):
            reason = review.get("reason")
            roles.append(_present(dict(role=role, assessment=review["assessment"],
                                       reason=reason[:500] if isinstance(reason, str) else None)))
    sent = _map(row.get("delegation"))
    delegation = dict(agent=_code(sent.get("recipient")), action=_code(sent.get("action")), state=sent.get("state"))
    choice, receipt = _map(row.get("choice")), _map(row.get("readback"))
    name, count = _code(choice.get("deployment")), choice.get("replicas")
    command = None
    if choice.get("kind") == "scale_nf" and name and type(count) is int:
        ready = receipt.get("readyReplicas") if receipt.get("deployment") == name else None
        command = _present(dict(kind="scale_nf", deployment=name, replicas=count,
                                readyReplicas=ready if type(ready) is int else None))
    return dict(
        phaseSeconds={name: value for name, value in seconds.items() if value is not None} or None,
        roles=roles or None,
        delegation=delegation if all(delegation.values()) and delegation["state"] in _DELEGATION_STATES else None,
        command=command)


def _decision(row):
    impact, diagnostic = row.get("impact") or {}, row.get("diagnostic") or {}
    moved = _map(_map(row.get("readback")).get("previousUpfs"))
    change = _change(row)
    undone = _map(_map(row.get("rollback")).get("readback"))
    failed = _map(_map(row.get("rollback")).get("diagnostic"))
    return _present(dict(
        **_steps(row),
        rollbackFailure=_present({k: failed.get(k) for k in ("step", "category", "routesRestored", "retried")})
        if failed.get("step") else None,
        source=_source(row), manualApproval=True if row.get("approval") else None, measured=_measured(row),
        movedUes=sorted(moved) or None, previousUpfs=_previous_upfs(moved, change),
        rollbackPending=True if row.get("rollbackPending") and not row.get("rollback") else None, rollbackReplicas=undone.get("readyReplicas"),
        rollbackRetried=True if undone.get("retried") is True else None,
        id=row["id"], phase=row["phase"], action=row.get("action"), reason=row.get("reason"),
        outcome=row.get("outcome"), rollback=(row.get("rollback") or {}).get("status"),
        errorCode=row.get("errorCode"), failedPhase=row.get("failedPhase") or row.get("cancelledPhase"),
        # A guard hold wrote nothing, so it has no failure handling to report.
        compensation=("failure" if diagnostic.get("routesRestored") is False else diagnostic.get("status"))
        if diagnostic.get("deployment") and row.get("decisionSource") != "guard" else None,
        demandIds=sorted(row.get("targets") or ()) or None, change=change,
        delayAttribution=row.get("delayAttribution") or None,
        impact=_present({k: impact.get(k) for k in ("beforeMetRatio", "afterMetRatio", "reason")}) or None,
        taskPlan=row.get("taskPlan")))


def _cleanup(snapshot):
    """Where round cleanup stands, so a missing NF restore record is not read as final too early."""
    stage, status = snapshot["stage"], snapshot.get("cleanupStatus")
    if stage == "cleaning" or stage == "failed" and status in ("pending", "blocked"):
        return "blocked" if status == "blocked" else "pending"
    return "ended" if stage in ("completed", "failed") else None


_HOLD_REASONS = ("single_path", "insufficient_evidence", "interrupted", "timeout", "unavailable")


def _amount(value):
    # Local bound: only finite, non-negative numbers leave the record.
    return value if type(value) in (int, float) and 0 <= value <= 10 ** 15 else None


def _legs(value):
    if not isinstance(value, (list, tuple)) or len(value) != 2:
        return None
    return dict(ul=_amount(value[0]), dl=_amount(value[1]))


def _applied(record):
    """Local policy: the ready replica readback of the chosen UPF and the SMF's readiness proof, both.

    TS 29.244 §6.2.6: PFCP sessions need an established association; that proof alone is not enough.
    """
    receipt = _map(record.get("readback"))
    proof = _map(receipt.get("upfReadiness"))
    name = _map(record.get("choice")).get("deployment")
    return bool(name and receipt.get("deployment") == name and receipt.get("readyReplicas") == 1
                and all(proof.get(key) is True for key in (
                    "complete", "registered", "pfcp_associated", "accepting", "services_complete")))


def startup_proven(plan):
    """Local policy: the pre-start UPF change is proven applied, absent or undone; no action is proven too."""
    if not _map(plan):
        return False
    if "startup" not in plan:
        return "startupTarget" not in plan
    record = _map(plan["startup"])
    status = record.get("status")
    if status == "applied":
        return _applied(record) and plan.get("startupTarget", record["choice"]["deployment"]) == record["choice"]["deployment"]
    return status == "skipped" or status == "failed" and _map(record.get("diagnostic")).get("status") == "success"


def _startup(plan, requested, snapshot, placed):
    """Allow-listed view of the pre-start UPF change; anything unproven reads as unknown."""
    record = _map(plan.get("startup"))
    if not requested and not record:
        return None
    reason, evidence = plan.get("reason"), _map(plan.get("startupEvidence"))
    summary = dict(
        strategy="fixed" if (requested or reason) == "fixed" else "model",
        projectedBps=_legs(evidence.get("estimatedEgressBps")), limitBps=_legs(evidence.get("egressCeilingBps")))
    if not record:
        held = "model_hold" if reason == "model" and plan.get("strategy") == "preferred" else "not_activated"
        return _present(dict(summary, status="not_activated", reason=reason if reason in _HOLD_REASONS else held))
    status, receipt = record.get("status"), _map(record.get("readback"))
    if status == "applied":
        if not _applied(record):
            status = "unknown"
    elif status == "failed":
        if _map(record.get("diagnostic")).get("status") != "success":
            status = "unknown"
    elif status == "pending":
        if snapshot["stage"] not in ("queued", "starting"):
            status = "unknown"
    elif status != "skipped":
        status = "unknown"
    name = _map(record.get("choice")).get("deployment")
    if status == "applied":
        summary.update(assigned=placed.get(name, {}).get("count", 0),
                       costBefore=_amount(receipt.get("totalCostBefore")),
                       costAfter=_amount(receipt.get("totalCostAfter")))
    # "skipped" wrote nothing and "failed" was already undone in place, so neither owes a restore.
    if status not in ("skipped", "failed") and _cleanup(snapshot):
        restored = next((row.get("status") for row in snapshot.get("nfRestore") or ()
                         if name and row.get("deployment") == name), None)
        summary["cleanup"] = restored if restored in ("restored", "blocked") else "unknown"
    return _present(dict(summary, status=status))


_N4_HEALTH = ("associated", "suspect", "association_lost", "recovering")


def upf_health(name, view, bound_since, previous):
    """One serving UPF from the cached SMF view; the SMF's association status, not heartbeat counts.

    TS 29.244 §6.2.2 (Heartbeat), §6.2.6 (PFCP Association Setup). Local policy: a read that is not
    fresh and complete, or predates the current session binding, is unknown; an observed loss is kept.
    """
    at = view.get("observedAt")
    seen = (view.get("status") == "observed" and not view.get("reason") and view.get("freshness") == "fresh"
            and type(at) in (int, float) and at >= bound_since)
    status = view.get("n4Health") if seen and view.get("n4Health") in _N4_HEALTH else "unknown"
    samples = view.get("n4Samples")
    return dict(upf=name, source="native-smf", observedAt=at, status=status,
                samples=samples if seen and type(samples) is int else 0,
                sessionCount=view.get("sessionCount") if seen else None,
                accepting=view.get("accepting") if seen else None,
                lossObserved=status == "association_lost" or bool(previous and previous["lossObserved"]))


def initial_placement(snapshot):
    """Local reporting: completed initial bindings per UE; multiple demands can share a PDU session."""
    rows = snapshot.get("startupReceipt", {}).get("demands", ())
    # Only rerouting sets sessionOperationId; a moved UE's current UPF is not its initial one.
    moved = {row["ueId"] for row in rows if row.get("sessionOperationId")}
    bound, offered = {}, {}
    for row in rows:
        # Cleanup clears pduEstablished when it releases a session; the completed step keeps the history.
        if row.get("ueId") not in moved and row.get("pduSessionId") and row.get("upfId") and (
                row.get("pduEstablished") or "session-active" in row.get("completedSteps", ())):
            key = row["ueId"], row["pduSessionId"]
            name = row["upfId"]
            # A later demand can reuse a session created for the first one in this run.
            if key not in bound or row.get("reusedPdu") is False:
                bound[key] = name, row.get("reusedPdu")
            rates = offered.setdefault(key, dict(ul=0, dl=0))
            if row.get("direction") not in ("ul", "dl", "bidirectional") or row.get("offeredBps") is None:
                rates.clear()
            for leg in rates:
                if row["direction"] in (leg, "bidirectional"):
                    rates[leg] += row["offeredBps"]
    placed = {}
    for key, (name, reused) in bound.items():
        if reused is False:
            item = placed.setdefault(name, dict(upf=name, count=0, ul=0, dl=0))
            item["count"] += 1
            if not offered[key]:
                item["ul"] = item["dl"] = None
            elif item["ul"] is not None:
                for leg, bps in offered[key].items():
                    item[leg] += bps
    return dict(reused=sum(reused is True for _, reused in bound.values()), placed=placed)


def project(snapshot, *, now=None):
    if not snapshot or "managementReport" not in snapshot:
        return snapshot
    report, stage = dict(snapshot["managementReport"]), snapshot["stage"]
    if report.pop("observeOnly", None) and not snapshot.get("initialUpfPlan"):
        report["mode"] = "observe_only"
    requested = report.pop("startupUpfRequested", None)
    frozen = report.pop("initialPlacement", None)  # Private: frozen at the running transition.
    if plan := snapshot.get("initialUpfPlan"):
        initial = frozen or initial_placement(snapshot)
        placed = initial["placed"]
        loads = _map(plan.get("pathLoads"))
        ceilings = {name: dict(ceilingBps=[_amount(v) for v in values]) for name in placed
                    if isinstance(values := _map(loads.get(name)).get("ceilingBps"), list)}
        # Allow-list: the durable plan also holds cleanup proof (UID, grant, diagnostics) that never leaves.
        report["initialUpf"] = _present(dict(
            strategy=plan.get("strategy"), reason=plan.get("reason"),
            reused=initial["reused"],
            assignments=[placed[name] for name in sorted(placed)], pathLoads=ceilings or None,
            startup=_startup(plan, requested, snapshot, placed)))
    rows = (snapshot.get("startupReceipt") or {}).get("demands") or ()
    if policy := report.get("qosPolicy"):
        wanted = (policy.get("requested") or {}).get("targetDemandId")
        capped = [r for r in rows if r.get("demandId") == wanted] if wanted else rows
        if len(capped) == 1:
            report = dict(report, qosPolicy=dict(policy, direction=capped[0].get("direction")))
    if health := snapshot.get("upfHealth"):
        # Live rounds never show an old read as current; an ended round keeps what was measured then.
        oldest = (time.time() if now is None else now) - COMMISSION_MAX_AGE_SECONDS
        report["upfHealth"] = [
            dict(row, status="unknown", sessionCount=None, accepting=None)
            if stage in ("starting", "running") and (row["observedAt"] is None or row["observedAt"] < oldest)
            else dict(row) for row in health]
    current = report["final"]
    if current is None and stage == "running":
        current = _assurance(snapshot, time.time() if now is None else now)
    decisions = snapshot.get("aiDecisions", [])
    return dict(snapshot, managementReport=dict(
        report, **_present(dict(nfRestore=snapshot.get("nfRestore"), cleanup=_cleanup(snapshot))),
        stopReason=snapshot.get("managementStop")
        or (unsafe_stop(decisions) if stage in ("cleaning", "completed", "failed") else None),
        decisions=[_decision(row) for row in decisions[-_DECISIONS:]],
        status=current["status"] if current else "pending" if stage in ("queued", "starting") else "unknown",
        needsRenegotiation=bool(current and current["needsRenegotiation"]
                                or decisions and decisions[-1].get("needsRenegotiation"))))
