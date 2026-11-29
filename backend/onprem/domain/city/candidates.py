"""Qualification only: potential placements are never confused with serving NFs."""
from datetime import datetime
from typing import Literal

from .capacity import CapacityReport
from .definitions import Issue, Resources, Value
from .evidence import evidence_problem
from .observations import CitySnapshot
from .profiles import AdmissionProfile, NfAdmissionRule
from .validation import ProfilePin, ValidatedCity
from backend.onprem.domain.city.validation import gnb_identity_issues, nf_identity_issues


class CandidateQuery(Value):
    nf_type: str
    service_id: str | None
    resources: Resources
    required_capabilities: tuple[str, ...]
    policy_ref: str
    session_demand: int
    access_gnb_instance_id: str | None
    smf_instance_id: str | None
    data_network_id: str | None


class CandidateVerdict(Value):
    status: Literal["eligible", "excluded", "unknown", "blocked"]
    reasons: tuple[Issue, ...]
    evidence_refs: tuple[str, ...]


class PlacementCandidate(Value):
    site_id: str
    nf_type: str
    requested_resources: Resources
    verdict: CandidateVerdict


class ServingCandidate(Value):
    instance_id: str
    incarnation: str
    site_id: str
    verdict: CandidateVerdict


class CandidateResult(Value):
    policy_pin: ProfilePin | None
    evaluated_at: datetime
    placements: tuple[PlacementCandidate, ...]
    serving: tuple[ServingCandidate, ...]
    eligible_placement_sites: tuple[str, ...]
    eligible_serving_instances: tuple[str, ...]
    research_status: Literal["multi-candidate-available", "single-candidate-degenerate", "no-serving-candidate"]
    issues: tuple[Issue, ...]
    shared_pod_groups: tuple[tuple[str, ...], ...] = ()


def _verdict(issues: list[Issue], refs: list[str]) -> CandidateVerdict:
    if not issues:
        status = "eligible"
    elif any(i.code in ("evidence-unavailable", "evidence-stale", "evidence-conflict", "revision-conflict") for i in issues):
        status = "unknown"
    elif any(i.code in ("provisioning-prerequisite-missing", "unsupported-policy", "unsupported-accounting", "context-missing") for i in issues):
        status = "blocked"
    else:
        status = "excluded"
    return CandidateVerdict(status, tuple(issues), tuple(dict.fromkeys(refs)))


def _fact_issue(fact, snapshot: CitySnapshot, scope: str, now: datetime) -> Issue | None:
    problem = evidence_problem(fact.evidence, snapshot.snapshot_revision, scope, now,
                               allow_city=snapshot.scope == "city" and snapshot.evidence.completeness == "complete")
    return Issue("evidence-stale" if problem and problem.startswith("stale") else "evidence-unavailable",
                 scope, problem, fact.evidence.evidence_refs) if problem else None


def query_nf_candidates(city: ValidatedCity, snapshot: CitySnapshot, query: CandidateQuery,
                        capacity: CapacityReport, policy: AdmissionProfile | None,
                        pin: ProfilePin | None, now: datetime) -> CandidateResult:
    definition = city.definition
    common = list(capacity.issues)
    if not query.nf_type.strip() or query.session_demand <= 0 or min(query.resources.cpu_millicores, query.resources.memory_bytes) < 0:
        common.append(Issue("invalid-definition", "$.query", "nonempty NF type, positive demand and nonnegative resources required"))
    if any(not tag.strip() for tag in query.required_capabilities) or len(set(query.required_capabilities)) != len(query.required_capabilities):
        common.append(Issue("invalid-definition", "$.requiredCapabilities", "capability tags must be nonempty and unique"))
    services = city.profile(definition.service_catalog_ref, "services")
    if query.service_id is not None and query.service_id not in {s.id for s in services.services}:
        common.append(Issue("unauthorized-service", "$.serviceId", "service outside configured catalog"))
    rules = [rule for rule in policy.nf_rules if rule.nf_type == query.nf_type] if policy else []
    rule = rules[0] if len(rules) == 1 else None
    if rule is None:
        common.append(Issue("unsupported-policy", "$.policyRef", "exactly one explicit rule for requested NF type required"))
    elif (len(set(rule.required_interfaces)) != len(rule.required_interfaces)
          or not set(rule.required_interfaces) <= {"N3", "N4", "N6"}):
        common.append(Issue("unsupported-policy", "$.policyRef", "duplicate or unsupported connectivity rule"))
    if query.nf_type == "UPF":
        if not query.service_id or not query.access_gnb_instance_id or not query.smf_instance_id or not query.data_network_id:
            common.append(Issue("context-missing", "$.query", "UPF requires service, gNB, SMF and target data-network context"))
        if rule and (not rule.require_pfcp or not {"N3", "N4", "N6"} <= set(rule.required_interfaces)):
            common.append(Issue("unsupported-policy", "$.policyRef", "UPF qualification cannot disable PFCP/N3/N4/N6 checks"))
        service = next((s for s in services.services if s.id == query.service_id), None)
        if service is not None and query.data_network_id != service.dnn:
            common.append(Issue("capability-mismatch", "$.dataNetworkId", "target data network must match configured service DNN"))
    if query.access_gnb_instance_id:
        gnbs = [g for g in snapshot.gnb_instances or () if g.instance_id == query.access_gnb_instance_id]
        if len(gnbs) != 1:
            common.append(Issue("evidence-unavailable", "$.accessGnbInstanceId", "requested gNB is not uniquely observed"))
        else:
            gnb = gnbs[0]
            issue = _fact_issue(gnb, snapshot, "gnb:" + gnb.instance_id, now)
            if issue:
                common.append(issue)
            common.extend(gnb_identity_issues(gnb, snapshot.gnb_instances or (), definition.deployment.host_ref,
                                              {f.id for f in definition.facilities if f.kind == "gnb"}))
            common.extend(_state_issues(gnb.state, "gnb:" + gnb.instance_id, rule, existing_peer=True))
    smf = next((nf for nf in snapshot.nf_instances or () if nf.instance_id == query.smf_instance_id), None)
    if query.smf_instance_id:
        if smf is None or smf.nf_type != "SMF":
            common.append(Issue("evidence-unavailable", "$.smfInstanceId", "requested SMF not observed"))
        else:
            common.extend(nf_identity_issues(smf, snapshot.nf_instances or (), definition.deployment.host_ref,
                                             {f.id for f in definition.facilities if f.kind != "gnb"}))
            issue = _fact_issue(smf, snapshot, "nf:" + smf.instance_id, now)
            if issue:
                common.append(issue)
            common.extend(_state_issues(smf.state, "nf:" + smf.instance_id, rule, existing_peer=True))
    # A complete census is required to enforce type limits including pending 0->1
    # deployments. Resource census itself supplies allocated/pending counts once.
    nf_ids = [nf.instance_id for nf in snapshot.nf_instances or ()]
    if snapshot.nf_instances is None or len(set(nf_ids)) != len(nf_ids):
        common.append(Issue("evidence-conflict", "$.nfInstances", "missing or duplicate NF census"))
    balances = {s.site_id: s.balance for s in capacity.sites}
    placements = []
    for site in definition.facilities:
        if site.kind == "gnb":
            continue
        issues, refs = list(common), list(snapshot.evidence.evidence_refs)
        allowed = city.profile(site.allowed_nf_profile_ref, "nf")
        limits = {limit.nf_type: limit.max_instances for limit in allowed.limits}
        if query.nf_type not in limits:
            issues.append(Issue("capability-mismatch", site.id, "site does not allow requested NF type"))
        elif snapshot.resource_census is not None:
            count = sum(a.category == "nf" and a.nf_type == query.nf_type and a.site_ref == site.id
                        for a in snapshot.resource_census.accounts)
            if count >= limits[query.nf_type]:
                issues.append(Issue("capacity-exceeded", site.id, "NF instance limit includes allocated and pending instances"))
        balance = balances.get(site.id)
        if balance is None or capacity.host is None:
            issues.append(Issue("evidence-unavailable", site.id, "host/site headroom unknown"))
        elif (not query.resources.fits(balance.remaining) or not query.resources.fits(capacity.host.remaining)):
            issues.append(Issue("capacity-exceeded", site.id, "new instance exceeds host or site cap"))
        qualifications = [p for p in snapshot.provisioning or () if p.site_id == site.id and p.nf_type == query.nf_type]
        if len(qualifications) != 1:
            issues.append(Issue("provisioning-prerequisite-missing", site.id, "unique provisioning capability proof required"))
        else:
            proof = qualifications[0]
            refs.extend(proof.evidence.evidence_refs)
            issue = _fact_issue(proof, snapshot, f"provisioning:{site.id}:{query.nf_type}", now)
            if issue:
                issues.append(issue)
            if not proof.image_ref or not proof.address_pool_ref or proof.native_identity_available is not True:
                issues.append(Issue("provisioning-prerequisite-missing", site.id, "image/address/unique native identity prerequisites missing"))
            if (query.service_id and query.service_id not in proof.service_ids) or not set(query.required_capabilities) <= set(proof.capability_tags):
                issues.append(Issue("capability-mismatch", site.id, "provisionable NF lacks requested service/capability"))
        _connectivity(issues, refs, snapshot, query, rule, "site:" + site.id, now)
        placements.append(PlacementCandidate(site.id, query.nf_type, query.resources, _verdict(issues, refs)))
    serving = []
    for nf in snapshot.nf_instances or ():
        if nf.nf_type != query.nf_type:
            continue
        issues, refs = list(common), list(nf.evidence.evidence_refs)
        issue = _fact_issue(nf, snapshot, "nf:" + nf.instance_id, now)
        if issue:
            issues.append(issue)
        issues.extend(nf_identity_issues(nf, snapshot.nf_instances or (), definition.deployment.host_ref, set(balances)))
        issues.extend(_state_issues(nf.state, nf.instance_id, rule))
        capabilities = [c for c in snapshot.nf_capabilities or () if c.instance_id == nf.instance_id]
        if len(capabilities) != 1:
            issues.append(Issue("evidence-unavailable", nf.instance_id, "unique fresh NF capability/capacity proof required"))
        else:
            capability = capabilities[0]
            refs.extend(capability.evidence.evidence_refs)
            issue = _fact_issue(capability, snapshot, "capability:" + nf.instance_id, now)
            if issue:
                issues.append(issue)
            if capability.incarnation != nf.incarnation:
                issues.append(Issue("revision-conflict", nf.instance_id, "capability from old NF incarnation"))
            if (query.service_id and query.service_id not in capability.service_ids) or not set(query.required_capabilities) <= set(capability.capability_tags):
                issues.append(Issue("capability-mismatch", nf.instance_id, "requested service/capability unsupported"))
            if capability.available_sessions is None:
                issues.append(Issue("evidence-unavailable", nf.instance_id, "session headroom unknown"))
            elif capability.available_sessions < 0:
                issues.append(Issue("evidence-conflict", nf.instance_id, "negative session headroom"))
            elif capability.available_sessions < query.session_demand:
                issues.append(Issue("capacity-exceeded", nf.instance_id, "insufficient session headroom"))
        if capacity.host and (capacity.host.exceeded or (balances.get(nf.site_ref) and balances[nf.site_ref].exceeded)):
            issues.append(Issue("capacity-exceeded", nf.instance_id, "host/site committed resources exceed cap"))
        if rule and rule.require_pfcp:
            proofs = [p for p in snapshot.pfcp_associations or () if p.upf_instance_id == nf.instance_id
                      and p.smf_instance_id == query.smf_instance_id]
            if len(proofs) != 1:
                issues.append(Issue("evidence-unavailable", nf.instance_id, "unique PFCP association to selected SMF required"))
            else:
                proof = proofs[0]
                refs.extend(proof.evidence.evidence_refs)
                issue = _fact_issue(proof, snapshot, f"pfcp:{nf.instance_id}:{query.smf_instance_id}", now)
                if issue:
                    issues.append(issue)
                if proof.upf_incarnation != nf.incarnation or smf is None or proof.smf_incarnation != smf.incarnation:
                    issues.append(Issue("revision-conflict", nf.instance_id, "PFCP incarnation mismatch"))
                if proof.associated is None:
                    issues.append(Issue("evidence-unavailable", nf.instance_id, "PFCP association unknown"))
                elif not proof.associated:
                    issues.append(Issue("capability-mismatch", nf.instance_id, "PFCP not associated"))
        _connectivity(issues, refs, snapshot, query, rule, "nf:" + nf.instance_id, now)
        serving.append(ServingCandidate(nf.instance_id, nf.incarnation, nf.site_ref, _verdict(issues, refs)))
    eligible = tuple(c.instance_id for c in serving if c.verdict.status == "eligible")
    pod_consumers: dict[str, list[str]] = {}
    for nf in snapshot.nf_instances or ():
        if nf.instance_id in eligible:
            for pod_uid in nf.pod_uids:
                pod_consumers.setdefault(pod_uid, []).append(nf.instance_id)
    shared_groups = tuple(sorted({tuple(sorted(ids)) for ids in pod_consumers.values() if len(ids) > 1}))
    return CandidateResult(pin, now, tuple(placements), tuple(serving),
                           tuple(c.site_id for c in placements if c.verdict.status == "eligible"), eligible,
                           "multi-candidate-available" if len(eligible) > 1 else "single-candidate-degenerate" if eligible else "no-serving-candidate",
                           tuple(common), shared_groups)


def _state_issues(state, object_ref: str, rule: NfAdmissionRule | None, *, existing_peer=False) -> list[Issue]:
    issues = []
    expected = {"deployment": "running", "readiness": "ready", "health": "healthy", "admission": "accepting"}
    for axis, value in expected.items():
        actual = getattr(state, axis)
        # A commissioned SMF/PFCP peer and the current verified gNB access are
        # not new UPF allocation targets. Their unknown global admission/capacity
        # is not a fabricated session ceiling. Explicit closure still blocks;
        # startup independently requires exact UE access (never a new handoff).
        if existing_peer and axis == 'admission' and actual == 'unknown':
            continue
        if actual != value:
            issues.append(Issue("evidence-unavailable" if actual == "unknown" else "not-service-ready",
                                object_ref, f"{axis}={actual}"))
    if state.capacity == "unknown" and not existing_peer:
        issues.append(Issue("evidence-unavailable", object_ref, "capacity unknown"))
    elif state.capacity == "exhausted" or (state.capacity == "near-limit" and (rule is None or not rule.allow_near_limit)):
        issues.append(Issue("capacity-exceeded", object_ref, "capacity pressure rejected by explicit policy"))
    return issues


def _connectivity(issues: list[Issue], refs: list[str], snapshot: CitySnapshot, query: CandidateQuery,
                  rule: NfAdmissionRule | None, target: str, now: datetime) -> None:
    if rule is None:
        return
    endpoints = {"N3": ("gnb:" + (query.access_gnb_instance_id or ""), target),
                 "N4": ("nf:" + (query.smf_instance_id or ""), target),
                 "N6": (target, "dn:" + (query.data_network_id or ""))}
    for interface in rule.required_interfaces:
        if interface not in endpoints:
            continue
        source, destination = endpoints[interface]
        facts = [f for f in snapshot.connectivity or ()
                 if f.from_ref == source and f.to_ref == destination and f.interface == interface]
        if len(facts) != 1:
            issues.append(Issue("evidence-unavailable", target, f"unique directional {interface} reachability required"))
            continue
        fact = facts[0]
        refs.extend(fact.evidence.evidence_refs)
        issue = _fact_issue(fact, snapshot, f"link:{source}:{destination}:{interface}", now)
        if issue:
            issues.append(issue)
        if fact.reachable is None:
            issues.append(Issue("evidence-unavailable", target, interface + " reachability unknown"))
        elif not fact.reachable:
            issues.append(Issue("path-unreachable", target, interface + " path unreachable"))
