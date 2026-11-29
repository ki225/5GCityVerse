"""Per-demand startup evidence and population-conserving, workload-only AI entry."""
from typing import Literal

from .definitions import Issue, Position, Value
from .evidence import Evidence
from .scenario import ServiceDemand
from backend.onprem.domain.city.startup import fact_issues, session_issues, snapshot_identity_issues, ue_issues


class DemandStartupStatus(Value):
    demand: ServiceDemand
    status: Literal["success", "failed", "pending", "unknown"]
    stage: str | None
    reason: str
    traffic_active: bool
    evidence_refs: tuple[str, ...]
    issues: tuple[Issue, ...]
    observation_evidence: Evidence | None
    workload_evidence: tuple[Evidence, ...]


class UeStartupStatus(Value):
    ue_id: str
    status: Literal["success", "failed", "pending", "unknown"]
    demands: tuple[DemandStartupStatus, ...]
    traffic_active: bool
    requested_position: Position
    position_source: str = "scenario-definition"


class StartupSummary(Value):
    scenario_run_id: str
    scenario_revision: str
    scenario_digest: str
    config_revision: str
    snapshot_revision: str
    expected_ue_count: int
    success_ue_count: int
    failed_ue_count: int
    pending_ue_count: int
    unknown_ue_count: int
    traffic_active_ue_count: int
    status: Literal["complete", "partial", "failed", "pending", "unknown", "no-ues"]
    ues: tuple[UeStartupStatus, ...]
    unmet_demands: tuple[ServiceDemand, ...]
    ai_adjustment_eligible: bool
    gate_reason: str
    issues: tuple[Issue, ...]
    retry_requires_user: bool


def _demand_status(city, validated, demand, snapshot, census, now, common, application):
    scenario = validated.scenario
    issues, refs = list(common), []
    observations = [o for o in census.demands if o.demand_id == demand.demand_id] if census else []
    observation = observations[0] if len(observations) == 1 else None
    if observation is None:
        issues.append(Issue("evidence-unavailable", demand.demand_id, "unique demand startup observation missing"))
    else:
        issues.extend(fact_issues(observation, snapshot, f"startup:{scenario.scenario_run_id}:{demand.demand_id}", now))
        refs.extend(observation.evidence.evidence_refs)
        if (observation.scenario_run_id != scenario.scenario_run_id or observation.scenario_revision != scenario.scenario_revision
                or observation.ue_id != demand.ue_id or not observation.stage.strip() or not observation.reason.strip()):
            issues.append(Issue("evidence-conflict", demand.demand_id, "startup identity/revision/stage/reason mismatch"))
        if observation.status == "success":
            ue, problems = ue_issues(demand.ue_id, snapshot, now)
            issues.extend(problems)
            sessions = [s for s in snapshot.sessions or () if s.key == observation.session_key]
            if len(sessions) != 1 or sessions[0].service_id != demand.service_id or observation.path_verified is not True:
                issues.append(Issue("evidence-unavailable", demand.demand_id, "success requires current service session and UE path proof"))
            else:
                issues.extend(session_issues(city, snapshot, sessions[0], ue, now))
    status = observation.status if observation is not None and not issues else "unknown"
    traffic_active = False
    workload_evidence = []
    for run in application.traffic_runs or ():
        if run.demand_id != demand.demand_id:
            continue
        # The application query is the sole formal-workload authority. Thin legacy
        # StartupCensus.workloads are retained as input diagnostics, never trusted
        # to override missing server/backend/user-plane/ownership proof.
        verdicts = [v for v in application.verdicts if v.object_ref == run.run_id]
        qualified = any(v.workload_active_proven for v in verdicts)
        for verdict in verdicts:
            issues.extend(verdict.issues)
        if (status == "success" and qualified and run.ue_id == demand.ue_id
                and run.scenario_run_id == scenario.scenario_run_id
                and run.scenario_revision == scenario.scenario_revision
                and run.session_key == observation.session_key):
            traffic_active = True
            refs.extend(run.evidence.evidence_refs)
            for measurement in run.measurements or ():
                refs.extend(measurement.evidence.evidence_refs)
        workload_evidence.extend(m.evidence for m in run.measurements or ())
    if not traffic_active and status == "success":
        issues.append(Issue("evidence-unavailable", demand.demand_id,
                            "formal application workload not qualified; inspect application runtime evidence"))
    return DemandStartupStatus(demand, status, observation.stage if observation else None,
                               observation.reason if observation else "observation-missing", traffic_active,
                               tuple(dict.fromkeys(refs)), tuple(issues), observation.evidence if observation else None,
                               tuple(workload_evidence))


def read_scenario_startup(city, validated, snapshot, now, application):
    scenario = validated.scenario
    common = snapshot_identity_issues(city, snapshot, now)
    matches = [c for c in snapshot.startup_censuses or () if c.scenario_run_id == scenario.scenario_run_id]
    census = matches[0] if len(matches) == 1 else None
    if census is None:
        common.append(Issue("evidence-unavailable", scenario.scenario_run_id, "unique pinned startup census missing"))
    else:
        common.extend(fact_issues(census, snapshot, "startup:" + scenario.scenario_run_id, now))
        if census.scenario_revision != scenario.scenario_revision or census.scenario_digest != validated.scenario_digest:
            common.append(Issue("revision-conflict", scenario.scenario_run_id, "startup census scenario pin mismatch"))
        demand_ids = {d.demand_id for d in scenario.demands}
        if any(o.demand_id not in demand_ids for o in census.demands + census.workloads):
            common.append(Issue("evidence-conflict", scenario.scenario_run_id, "census contains demand outside original population"))
    rows = tuple(_demand_status(city, validated, d, snapshot, census, now, common, application) for d in scenario.demands)
    ues = []
    for participant in scenario.participants:
        demands = tuple(d for d in rows if d.demand.ue_id == participant.ue_id)
        states = {d.status for d in demands}
        # A UE succeeds only when ALL demands succeed. Unresolved work prevents a
        # terminal population failure; per-demand failures remain in the unmet list.
        state = ("unknown" if "unknown" in states else "pending" if "pending" in states else
                 "failed" if "failed" in states else "success")
        ues.append(UeStartupStatus(participant.ue_id, state, demands, any(d.traffic_active for d in demands),
                                  participant.position))
    counts = {state: sum(u.status == state for u in ues) for state in ("success", "failed", "pending", "unknown")}
    active = sum(u.traffic_active for u in ues)
    total = len(scenario.participants)
    if not total:
        status, reason = "no-ues", "no-ues"
    elif active:
        status = "complete" if all(r.status == "success" and r.traffic_active for r in rows) else "partial"
        reason = "formal-workload-observed"
    elif counts["failed"] == total:
        status, reason = "failed", "all-ues-failed-wait-for-user"
    elif counts["success"] == total:
        status, reason = ("pending" if application.status == "known" else "unknown"), "formal-workload-not-observed"
    else:
        status = "unknown" if counts["unknown"] else "pending" if not counts["failed"] else "partial"
        reason = "formal-workload-not-observed"
    return StartupSummary(scenario.scenario_run_id, scenario.scenario_revision, validated.scenario_digest,
        city.config_revision, snapshot.snapshot_revision, total, counts["success"], counts["failed"],
        counts["pending"], counts["unknown"], active, status, tuple(ues),
        tuple(r.demand for r in rows if r.status != "success" or not r.traffic_active), bool(active), reason,
        tuple(dict.fromkeys(common + list(application.issues))),
        bool(total and counts["failed"] == total and not active))
