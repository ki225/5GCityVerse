"""Measured before/after report of one versioned management-goal round.

The round stores only ``baseline`` and ``final``; decisions and live status are projected on read.
"""
from copy import deepcopy
import time

from backend.onprem.domain.scenarios.assurance import assurance

_DECISIONS = 20


def new_report(run, revision, intent_id=None, goals=None):
    report = dict(intentId=intent_id, roundId=run, revision=revision, baseline=None, final=None)
    if goals and "sessionAmbrKbps" in goals:
        # SMF/QER readback state of the cap (TS 23.501 §5.7.2.6), separate from the KPI verdict.
        report["sessionAmbr"] = dict(status="pending", requested=dict(goals["sessionAmbrKbps"]))
    if goals and "qosPolicy" in goals:
        # PCC rule / Session-AMBR trial state (TS 23.503 §6.3.1, §6.4); "pending" claims nothing applied.
        report["qosPolicy"] = dict(status="pending", requested=deepcopy(goals["qosPolicy"]))
    return report


def _assurance(snapshot, now):
    targets = {row["demandId"]: row.get("observationTargets") or []
               for row in snapshot["startupReceipt"]["demands"]}
    return assurance(snapshot, targets, now=now)


def record_baseline(snapshot, now):
    report = snapshot.get("managementReport")
    if (not report or report["baseline"] or snapshot["stage"] != "running"
            or any("baseline" in d for d in snapshot.get("aiDecisions", ()))):
        return
    result = _assurance(snapshot, now)
    if result["demands"] and all(d.get("targets") and all(t["status"] != "unknown" for t in d["targets"])
                                 for d in result["demands"].values()):
        report["baseline"] = result


def freeze_final(snapshot, stage, now):
    report = snapshot.get("managementReport")
    if not report or report["final"] or stage not in ("cleaning", "completed", "failed"):
        return
    policy = report.get("qosPolicy") or {}
    if (policy.get("status") not in (None, "skipped")
            and not (policy.get("observation") or {}).get("evidence")):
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
                or compensation == "failure"):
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


def _decision(row):
    impact, diagnostic = row.get("impact") or {}, row.get("diagnostic") or {}
    return _present(dict(
        id=row["id"], phase=row["phase"], action=row.get("action"), reason=row.get("reason"),
        outcome=row.get("outcome"), rollback=(row.get("rollback") or {}).get("status"),
        errorCode=row.get("errorCode"), failedPhase=row.get("failedPhase") or row.get("cancelledPhase"),
        compensation=diagnostic.get("status") if diagnostic.get("deployment") else None,
        demandIds=sorted(row.get("targets") or ()) or None, change=_change(row),
        impact=_present({k: impact.get(k) for k in ("beforeMetRatio", "afterMetRatio", "reason")}) or None,
        taskPlan=row.get("taskPlan")))


def project(snapshot, *, now=None):
    if not snapshot or "managementReport" not in snapshot:
        return snapshot
    report, stage = snapshot["managementReport"], snapshot["stage"]
    rows = (snapshot.get("startupReceipt") or {}).get("demands") or ()
    if report.get("qosPolicy") and len(rows) == 1:
        report = dict(report, qosPolicy=dict(report["qosPolicy"], direction=rows[0].get("direction")))
    current = report["final"]
    if current is None and stage == "running":
        current = _assurance(snapshot, time.time() if now is None else now)
    decisions = snapshot.get("aiDecisions", [])
    return dict(snapshot, managementReport=dict(
        report, stopReason=snapshot.get("managementStop")
        or (unsafe_stop(decisions) if stage in ("cleaning", "completed", "failed") else None),
        decisions=[_decision(row) for row in decisions[-_DECISIONS:]],
        status=current["status"] if current else "pending" if stage in ("queued", "starting") else "unknown",
        needsRenegotiation=bool(current and current["needsRenegotiation"]
                                or decisions and decisions[-1].get("needsRenegotiation"))))
