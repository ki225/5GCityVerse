"""Plan serving gNB assignments and qualify startup attempts against observed evidence."""
from datetime import datetime

from .definitions import Issue
from .evidence import evidence_problem
from backend.onprem.domain.city.validation import gnb_identity_issues, nf_identity_issues
from backend.onprem.core.struct_digest import digest


def fact_issues(fact, snapshot, scope: str, now: datetime) -> list[Issue]:
    problem = evidence_problem(fact.evidence, snapshot.snapshot_revision, scope, now,
                               allow_city=snapshot.scope == "city" and snapshot.evidence.completeness == "complete")
    return [Issue("evidence-unavailable", scope, problem, fact.evidence.evidence_refs)] if problem else []


def snapshot_identity_issues(city, snapshot, now):
    issues = fact_issues(snapshot, snapshot, "city", now)
    if (snapshot.city_id != city.definition.city_id or snapshot.config_revision != city.config_revision
            or snapshot.scope != "city"):
        issues.append(Issue("revision-conflict", "$.snapshot", "city/config/scope mismatch"))
    return issues


def serviceability_issues(instance, snapshot, now, scope):
    """Draining/closed/exhausted do not alone invalidate an existing session."""
    issues = fact_issues(instance, snapshot, scope, now)
    for axis, expected in (("deployment", "running"), ("readiness", "ready"), ("health", "healthy")):
        actual = getattr(instance.state, axis)
        if actual != expected:
            issues.append(Issue("evidence-unavailable" if actual == "unknown" else "not-service-ready",
                                scope, f"{axis}={actual}"))
    return issues


def ue_issues(ue_id, snapshot, now):
    matches = [u for u in snapshot.ues or () if u.ue_id == ue_id]
    if len(matches) != 1:
        return None, [Issue("evidence-unavailable", ue_id, "unique current UE observation required")]
    ue = matches[0]
    issues = fact_issues(ue, snapshot, "ue:" + ue_id, now)
    if ue.registration != "registered" or not ue.serving_gnb_instance_id:
        issues.append(Issue("evidence-unavailable" if ue.registration == "unknown" else "not-registered",
                            ue_id, "current registration and serving association required; no hidden registration"))
    return ue, issues


def session_issues(city, snapshot, session, ue, now):
    key = session.key
    issues = fact_issues(session, snapshot, f"session:{key.ue_id}:{key.pdu_session_id}:{key.generation}", now)
    if not key.generation.strip() or not 1 <= key.pdu_session_id <= 255:
        issues.append(Issue("evidence-conflict", key.ue_id, "invalid session identity/generation"))
    if session.state != "active":
        issues.append(Issue("evidence-unavailable" if session.state == "unknown" else "not-service-ready",
                            key.ue_id, "session is not confirmed active"))
    if ue is None or ue.ue_id != key.ue_id or ue.serving_gnb_instance_id != session.serving_gnb_instance_id:
        issues.append(Issue("evidence-conflict", key.ue_id, "registration/session serving association mismatch"))
    services = city.profile(city.definition.service_catalog_ref, "services").services
    expected = next((s for s in services if s.id == session.service_id), None)
    if expected is None or (session.sst, (session.sd or "").upper(), session.dnn) != (
            expected.sst, (expected.sd or "").upper(), expected.dnn):
        issues.append(Issue("evidence-conflict", key.ue_id, "session slice/DNN differs from configured service"))
    gnbs = [g for g in snapshot.gnb_instances or () if g.instance_id == session.serving_gnb_instance_id]
    if len(gnbs) != 1:
        issues.append(Issue("evidence-unavailable", key.ue_id, "unique serving gNB required"))
    else:
        gnb = gnbs[0]
        issues.extend(gnb_identity_issues(gnb, snapshot.gnb_instances, city.definition.deployment.host_ref,
                                         {f.id for f in city.definition.facilities if f.kind == "gnb"}))
        issues.extend(serviceability_issues(gnb, snapshot, now, "gnb:" + gnb.instance_id))
    refs = [(session.smf_instance_id, session.smf_incarnation, "SMF")]
    refs.extend((h.instance_id, h.incarnation, "UPF") for h in session.upf_path)
    if not session.upf_path or any(not h.role.strip() or not h.ingress_interface.strip()
                                   or not h.egress_interface.strip() for h in session.upf_path):
        issues.append(Issue("evidence-conflict", key.ue_id, "explicit nonempty UPF path required"))
    for instance_id, incarnation, kind in refs:
        matches = [n for n in snapshot.nf_instances or () if n.instance_id == instance_id]
        if len(matches) != 1 or matches[0].nf_type != kind or matches[0].incarnation != incarnation:
            issues.append(Issue("evidence-conflict", instance_id, "unresolved NF or old incarnation"))
            continue
        nf = matches[0]
        issues.extend(nf_identity_issues(nf, snapshot.nf_instances, city.definition.deployment.host_ref,
                                        {f.id for f in city.definition.facilities if f.kind != "gnb"}))
        issues.extend(serviceability_issues(nf, snapshot, now, "nf:" + nf.instance_id))
    return issues


def qualification_issues(scenario, demand, session, snapshot, now):
    matches = [q for q in snapshot.reuse_qualifications or ()
               if q.scenario_run_id == scenario.scenario_run_id and q.demand_id == demand.demand_id
               and q.session_key == session.key]
    if len(matches) != 1:
        return [Issue("evidence-unavailable", demand.demand_id, "unique demand-specific reuse qualification required")]
    q = matches[0]
    issues = fact_issues(q, snapshot, f"reuse:{scenario.scenario_run_id}:{demand.demand_id}", now)
    if (q.scenario_revision != scenario.scenario_revision or q.binding_digest != digest(session)
            or q.demand_digest != digest(demand)):
        issues.append(Issue("revision-conflict", demand.demand_id, "reuse qualification has old demand/binding revision"))
    for name in ("compatible", "service_available"):
        if getattr(q, name) is not True:
            issues.append(Issue("evidence-unavailable" if getattr(q, name) is None else "capability-mismatch",
                                demand.demand_id, "reuse " + name + " not proven"))
    return issues

from decimal import Decimal, localcontext
from fractions import Fraction
from typing import Literal

from .candidates import CandidateQuery, CandidateVerdict, ServingCandidate, query_nf_candidates, _state_issues, _verdict
from .capacity import read_capacity
from backend.onprem.domain.city.definitions import Position, Resources, Value
from backend.onprem.domain.city.definitions import SessionKey
from .observations import SessionObservation
from .validation import ProfilePin


class Distance(Value):
    """Ordering is exact over binary64 input values; decimal metres is display only."""
    from_position: Position
    to_position: Position
    metres: str
    squared_numerator: str
    squared_denominator: str


def distance(left, right):
    squared = sum((Fraction(a) - Fraction(b)) ** 2 for a, b in ((left.x, right.x), (left.y, right.y)))
    with localcontext() as context:
        context.prec = 40
        metres = str((Decimal(squared.numerator) / Decimal(squared.denominator)).sqrt())
    return squared, Distance(left, right, metres, str(squared.numerator), str(squared.denominator))


class ReuseAssessment(Value):
    session_key: SessionKey
    verdict: CandidateVerdict


class GnbProposal(Value):
    gnb_id: str
    instance_id: str
    incarnation: str
    distance: Distance | None
    verdict: CandidateVerdict
    upf_candidates: tuple[ServingCandidate, ...]


class ConnectionAttemptProposal(Value):
    proposal_index: int
    gnb_id: str
    gnb_instance_id: str
    gnb_incarnation: str
    upf_instance_id: str
    upf_incarnation: str
    gnb_distance: Distance
    upf_distance: Distance
    requires_access_transition: bool
    transition_mechanism_ref: str | None
    timeout_ms: int
    snapshot_revision: str
    preconditions: tuple[str, ...]


class DemandStartupPlan(Value):
    demand_id: str
    ue_id: str
    branch: Literal["reuse", "greedy", "unknown", "blocked"]
    status: Literal["planned", "unknown", "blocked"]
    reused_session_key: SessionKey | None
    reused_binding: SessionObservation | None
    reuse_assessments: tuple[ReuseAssessment, ...]
    gnb_candidates: tuple[GnbProposal, ...]
    attempts: tuple[ConnectionAttemptProposal, ...]
    issues: tuple[Issue, ...]


class StartupPlan(Value):
    scenario_run_id: str
    scenario_revision: str
    scenario_digest: str
    config_revision: str
    snapshot_revision: str
    status: Literal["planned", "partial", "blocked", "no-ues"]
    demands: tuple[DemandStartupPlan, ...]
    profile_pins: tuple[ProfilePin, ...]
    issues: tuple[Issue, ...]
    executed: bool = False
    ai_adjustment_eligible: bool = False
    distance_order: str = "exact-binary64-squared-distance; ties=Unicode-codepoint-stable-ID"
    position_source: str = "scenario-definition; never overwrites observed binding"


def _transition(ue, gnb, snapshot, now):
    if ue.serving_gnb_instance_id == gnb.instance_id:
        return [], None
    current = [g for g in snapshot.gnb_instances or () if g.instance_id == ue.serving_gnb_instance_id]
    matches = [t for t in snapshot.access_transitions or () if t.ue_id == ue.ue_id
               and t.from_gnb_instance_id == ue.serving_gnb_instance_id and t.to_gnb_instance_id == gnb.instance_id]
    if len(matches) != 1 or len(current) != 1:
        return [Issue("unsupported-transition", gnb.instance_id, "explicit real access transition capability required")], None
    proof = matches[0]
    issues = fact_issues(proof, snapshot, f"transition:{ue.ue_id}:{current[0].instance_id}:{gnb.instance_id}", now)
    issues.extend(serviceability_issues(current[0], snapshot, now, "gnb:" + current[0].instance_id))
    if (proof.supported is not True or proof.preserves_sessions is not True or not proof.mechanism_ref
            or proof.from_incarnation != current[0].incarnation or proof.to_incarnation != gnb.incarnation):
        issues.append(Issue("unsupported-transition", gnb.instance_id,
                            "transition must preserve registration/sessions and match current incarnations"))
    return issues, proof.mechanism_ref


def _greedy(city, validated, demand, ue, snapshot, profiles, now, existing, assessments, capacity, reserved=None):
    scenario = validated.scenario
    _, policy = profiles.resolve(scenario.startup_policy_ref, "startup")
    _, admission = profiles.resolve(policy.admission_profile_ref, "admission")
    participant = next(p for p in scenario.participants if p.ue_id == demand.ue_id)
    position = participant.position
    if city.definition.bootstrap.access_mode == "fixed-logical-association" and participant.layout_position is not None:
        position = participant.layout_position
    facilities = {f.id: f for f in city.definition.facilities}
    service = next(s for s in city.profile(city.definition.service_catalog_ref, "services").services
                   if s.id == demand.service_id)
    rules = [r for r in admission.nf_rules if r.nf_type == "UPF"]
    rule = rules[0] if len(rules) == 1 else None
    candidates, ordered, problems = [], [], []
    if snapshot.gnb_instances is None:
        problems.append(Issue("evidence-unavailable", demand.demand_id, "gNB census missing"))
    for gnb in snapshot.gnb_instances or ():
        issues = fact_issues(gnb, snapshot, "gnb:" + gnb.instance_id, now)
        issues.extend(gnb_identity_issues(gnb, snapshot.gnb_instances, city.definition.deployment.host_ref,
                                         {f.id for f in city.definition.facilities if f.kind == "gnb"}))
        if sum(g.instance_id == gnb.instance_id or g.gnb_id == gnb.gnb_id for g in snapshot.gnb_instances) != 1:
            issues.append(Issue("evidence-conflict", gnb.instance_id, "ambiguous gNB logical/definition identity"))
        issues.extend(_state_issues(gnb.state, gnb.instance_id, rule,
                                   existing_peer=ue.serving_gnb_instance_id == gnb.instance_id))
        access = [a for a in snapshot.access_qualifications or () if a.ue_id == demand.ue_id and a.gnb_instance_id == gnb.instance_id]
        if len(access) != 1:
            issues.append(Issue("evidence-unavailable", gnb.instance_id, "unique UE/access/capacity/connectivity qualification required"))
        else:
            proof = access[0]
            issues.extend(fact_issues(proof, snapshot, f"access:{demand.ue_id}:{gnb.instance_id}", now))
            if proof.gnb_incarnation != gnb.incarnation:
                issues.append(Issue("revision-conflict", gnb.instance_id, "access qualification incarnation mismatch"))
            if proof.allowed is not True or demand.service_id not in proof.service_ids:
                issues.append(Issue("evidence-unavailable" if proof.allowed is None else "access-denied",
                                    gnb.instance_id, "access not qualified for UE/service"))
        facility = facilities.get(gnb.gnb_id)
        rank, measured = distance(position, facility.position) if facility else (None, None)
        verdict = _verdict(issues, list(gnb.evidence.evidence_refs))
        upfs = ()
        if not issues:
            query = CandidateQuery("UPF", demand.service_id, Resources(0, 0), demand.required_capabilities,
                                   policy.admission_profile_ref, 1, gnb.instance_id, policy.smf_instance_id, service.dnn)
            result = query_nf_candidates(city, snapshot, query, capacity, admission, validated.admission_policy_pin, now)
            upfs = result.serving
            transition_issues, mechanism = _transition(ue, gnb, snapshot, now)
            # Candidate selection can still be inspected when execution capability is absent.
            for upf in upfs:
                if upf.verdict.status != "eligible":
                    continue
                upf_rank, upf_distance = distance(facility.position, facilities[upf.site_id].position)
                ordered.append((rank, gnb.gnb_id, upf_rank, upf.instance_id, gnb, upf, measured,
                                upf_distance, transition_issues, mechanism))
        candidates.append(GnbProposal(gnb.gnb_id, gnb.instance_id, gnb.incarnation, measured, verdict, upfs))
    ordered.sort(key=lambda item: item[:4])
    attempts = []
    # An extant same-service session is not silently released/rebuilt, even if incompatible.
    if existing:
        problems.append(Issue("unsupported-transition", demand.demand_id,
                              "existing same-service session needs explicit transition/recovery; no rebuild authorization"))
    reserved = {} if reserved is None else reserved
    headroom = {c.instance_id: c.available_sessions for c in snapshot.nf_capabilities or ()}
    for _, _, _, _, gnb, upf, measured, upf_distance, transition_issues, mechanism in ordered:
        problems.extend(transition_issues)
        if transition_issues or existing:
            continue
        # One capture plans every demand: session headroom taken by an earlier
        # demand of this same plan is no longer available to a later one.
        left = headroom.get(upf.instance_id)
        if type(left) is int and left - reserved.get(upf.instance_id, 0) < 1:
            problems.append(Issue("capacity-exceeded", upf.instance_id,
                                  "session headroom already planned for earlier demands in this startup"))
            continue
        attempts.append(ConnectionAttemptProposal(len(attempts) + 1, gnb.gnb_id, gnb.instance_id, gnb.incarnation,
            upf.instance_id, upf.incarnation, measured, upf_distance,
            ue.serving_gnb_instance_id != gnb.instance_id, mechanism, policy.attempt_timeout_ms,
            snapshot.snapshot_revision, ("revalidate snapshot, identity, eligibility and atomic capacity before each attempt",
            "repeat reuse-first against current session census before creating a PDU; coexisting demands may share a session",
            "reconcile unknown previous result before retry", "preserve every extant registration/session",
            "prepare run-exclusive central application and verify new UE path before workload")))
        if len(attempts) == policy.max_attempts_per_demand:
            break
    if not attempts:
        problems.append(Issue("no-serving-candidate", demand.demand_id, "no executable candidate proposal; no NF/RAN provisioning"))
    else:
        reserved[attempts[0].upf_instance_id] = reserved.get(attempts[0].upf_instance_id, 0) + 1
    return DemandStartupPlan(demand.demand_id, demand.ue_id, "greedy", "planned" if attempts else "blocked",
                             None, None, tuple(assessments), tuple(sorted(candidates, key=lambda c: (c.gnb_id, c.instance_id))),
                             tuple(attempts), tuple(problems))


def plan_scenario_startup(city, validated, snapshot, profiles, now):
    scenario, plans = validated.scenario, []
    global_issues = snapshot_identity_issues(city, snapshot, now)
    accounting = accounting_pin = None
    if snapshot.resource_census is not None:
        try:
            record, accounting = profiles.resolve(snapshot.resource_census.accounting_policy_ref, 'admission')
            accounting_pin = ProfilePin(record.ref, record.version, record.digest, record.kind)
        except (LookupError, ValueError):
            pass
    capacity = read_capacity(city, snapshot, now, accounting, accounting_pin)
    service_catalog = {s.id: s for s in city.profile(city.definition.service_catalog_ref, "services").services}
    reserved = {}
    for demand in scenario.demands:
        ue, issues = ue_issues(demand.ue_id, snapshot, now)
        issues = list(global_issues) + issues
        absence_issues = []
        if snapshot.sessions is None:
            absence_issues.append(Issue("evidence-unavailable", demand.demand_id, "session census missing; absence unproven"))
        sessions = [s for s in snapshot.sessions or () if s.key.ue_id == demand.ue_id]
        if len({s.key for s in sessions}) != len(sessions):
            issues.append(Issue("evidence-conflict", demand.demand_id, "duplicate session identity"))
        # Unknown service identity cannot be silently ignored as a different service.
        for session in sessions:
            absence_issues.extend(fact_issues(session, snapshot,
                f"session:{session.key.ue_id}:{session.key.pdu_session_id}:{session.key.generation}", now))
            service = service_catalog.get(session.service_id)
            if service is None:
                absence_issues.append(Issue("unresolved-reference", demand.demand_id,
                    "existing session service is not resolvable; reconcile before proving absence"))
            elif (session.sst, (session.sd or "").upper(), session.dnn) != (
                    service.sst, (service.sd or "").upper(), service.dnn):
                absence_issues.append(Issue("evidence-conflict", demand.demand_id,
                    "existing session service and observed slice/DNN disagree; reconcile before proving absence"))
            if (not session.key.generation.strip() or not 1 <= session.key.pdu_session_id <= 255
                    or not session.smf_instance_id.strip() or not session.smf_incarnation.strip()
                    or not session.serving_gnb_instance_id.strip() or not session.upf_path):
                absence_issues.append(Issue("evidence-conflict", demand.demand_id,
                    "existing session identity/binding incomplete; cannot prove service absence"))
            # Different service labels are safe to exclude only after their
            # current binding identities/incarnations are internally consistent.
            # Liveness of a confirmed different service is not new-demand admission.
            absence_issues.extend(p for p in session_issues(city, snapshot, session, ue, now)
                                  if p.code in ("evidence-conflict", "revision-conflict"))
        assessments, reusable, unknown = [], [], []
        existing = [s for s in sessions if s.service_id == demand.service_id]
        for session in existing:
            problems = session_issues(city, snapshot, session, ue, now)
            problems.extend(qualification_issues(scenario, demand, session, snapshot, now))
            verdict = _verdict(problems, list(session.evidence.evidence_refs))
            assessments.append(ReuseAssessment(session.key, verdict))
            if not problems:
                reusable.append(session)
            if verdict.status == "unknown":
                unknown.extend(problems)
        if issues:
            plans.append(DemandStartupPlan(demand.demand_id, demand.ue_id, "unknown", "unknown", None, None,
                                          tuple(assessments), (), (), tuple(issues)))
        elif reusable:
            # Multiple equivalent existing sessions are not optimized: deterministic identity choice.
            chosen = min(reusable, key=lambda s: (s.key.pdu_session_id, s.key.generation))
            plans.append(DemandStartupPlan(demand.demand_id, demand.ue_id, "reuse", "planned", chosen.key,
                                          chosen, tuple(assessments), (), (), ()))
        elif unknown or absence_issues:
            plans.append(DemandStartupPlan(demand.demand_id, demand.ue_id, "unknown", "unknown", None, None,
                                          tuple(assessments), (), (), tuple(unknown + absence_issues)))
        else:
            plans.append(_greedy(city, validated, demand, ue, snapshot, profiles, now, existing, assessments, capacity, reserved))
    status = "no-ues" if not scenario.participants else "planned" if all(p.status == "planned" for p in plans) else (
        "partial" if any(p.status == "planned" for p in plans) else "blocked")
    pins = validated.application_pins + (validated.startup_policy_pin, validated.admission_policy_pin)
    if accounting_pin is not None and accounting_pin not in pins:
        pins += (accounting_pin,)
    return StartupPlan(scenario.scenario_run_id, scenario.scenario_revision, validated.scenario_digest,
                       city.config_revision, snapshot.snapshot_revision, status, tuple(plans),
                       pins, tuple(global_issues))

from collections import Counter



def deployed_gnb_cells(compiled):
    """Compiled deployed cells: bootstrap.selectedGnbId first, then additionalGnbIds."""
    bootstrap = compiled['bootstrap']
    cells = {row['id']: row for row in compiled['city']['gnbs']}
    order = [bootstrap['selectedGnbId'], *bootstrap.get('additionalGnbIds', ())]
    if len(set(order)) != len(order) or any(i not in cells or 'networkIndex' not in cells[i] for i in order):
        raise ValueError('compiled deployed gNB set is inconsistent')
    return [cells[i] for i in order]


def assign_bootstrap_gnbs(definition, identity, compiled):
    """Return {ue_id: gnb_id} for every identity in the roster."""
    deployed = deployed_gnb_cells(compiled)
    selected = definition.bootstrap.gnb_id
    if deployed[0]['id'] != selected:
        raise ValueError('compiled bootstrap gNB differs from the city definition')
    if definition.bootstrap.access_mode == 'fixed-logical-association':
        return {ue.ue_id: selected for ue in identity.identities}
    if definition.bootstrap.access_mode != 'nearest-deployed-gnb':
        raise ValueError('unsupported bootstrap access mode')
    candidates = [(row['id'], Position(*row['position'])) for row in deployed]
    result = {}
    for ue in identity.identities:
        if ue.bootstrap_position is None:
            raise ValueError('nearest-deployed-gnb requires bootstrapPosition for ' + ue.ue_id)
        result[ue.ue_id] = min(candidates, key=lambda c: (distance(ue.bootstrap_position, c[1])[0], c[0]))[0]
    return result


def commission_serving_gnb(commission, ue_id):
    """Compiled cell (id/workload/...) the given commissioned UE registers through."""
    city = commission.city
    identity = city.profile(city.definition.ues.identity_profile_ref, 'identity')
    gnb_id = assign_bootstrap_gnbs(city.definition, identity, commission.compiled)[ue_id]
    return next(row for row in commission.compiled['city']['gnbs'] if row['id'] == gnb_id)


def assignment_summary(assignment):
    return dict(sorted(Counter(assignment.values()).items()))
