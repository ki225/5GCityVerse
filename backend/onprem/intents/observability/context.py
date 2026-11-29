"""Assemble the intent observation context and its profile-specific measurement requirements."""
from backend.onprem.core.time_codec import iso_datetime
from collections import Counter, defaultdict
from copy import deepcopy
from datetime import datetime
import json
from typing import Mapping

import msgspec

from backend.onprem.domain.city.observations import CitySnapshot, snapshot_issues
from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.city.scenario import ScenarioDefinition
from backend.onprem.domain.city.startup_summary import StartupSummary
from backend.onprem.domain.city.validation import ValidatedCity
from backend.onprem.intents.observability.placement_view import placement_options, ue_distances


SCHEMA = "cityverse.city-decision-context/v1"


def _json(value):
    return msgspec.json.decode(msgspec.json.encode(value))


def _session_id(key):
    return f"session:{key.ue_id}:{key.pdu_session_id}:{key.generation}"


def _validity(evidence, snapshot, now):
    if evidence is None:
        return "missing"
    if evidence.revision != snapshot.snapshot_revision:
        return "conflicting"
    status = evidence.freshness(now)
    if status == "fresh" and evidence.completeness != "complete":
        return "partial"
    return status


def _unique(values, key):
    grouped = defaultdict(list)
    for value in values or ():
        grouped[key(value)].append(value)
    # Retain one entity per stable ID; flag conflicting duplicates separately.
    return {identity: rows[0] for identity, rows in grouped.items()}, {
        identity for identity, rows in grouped.items() if any(row != rows[0] for row in rows[1:])}


def _public_facts(value):
    """The model needs stable IDs; native identities/collector payloads stay private."""
    if isinstance(value, dict):
        return {key: _public_facts(item) for key, item in value.items()
                if key not in {"nativeIdentity", "credentialRef", "payloadJson", "imageRef",
                               "serverImageRef", "clientImageRef"}}
    if isinstance(value, list):
        return [_public_facts(item) for item in value]
    return value


def _city_definition(city, scenario):
    definition = city.definition
    roster = city.profile(definition.ues.identity_profile_ref, "identity")
    locations = {row.ue_id: row.position for row in scenario.participants}
    facilities = []
    for facility in definition.facilities:
        row = _json(facility)
        row["hostRef"] = definition.deployment.host_ref
        if facility.kind != "gnb":
            row["resourceCap"] = _json(city.profile(facility.capacity_profile_ref, "capacity").cap)
            row["allowedNfLimits"] = _json(city.profile(facility.allowed_nf_profile_ref, "nf").limits)
        facilities.append(row)
    return {"cityId": definition.city_id, "coordinates": _json(definition.coordinates),
        "ueRoster": [{"ueId": ue.ue_id, "serviceIds": list(ue.service_ids),
            "scenarioPosition": _json(locations.get(ue.ue_id)),
            "positionSource": "scenario-definition" if ue.ue_id in locations else None}
            for ue in roster.identities],
        "facilities": facilities,
        "hosts": [{"hostId": definition.deployment.host_ref}],
        "connectivity": _json(city.profile(definition.connectivity_profile_ref, "connectivity")),
        "profilePins": _json(city.profile_pins)}


def _target_evaluation(target, metrics, *, bindings=(), protocol=None):
    matches = [row for row in metrics if row.get("name") == target.get("metric")
        and row.get("unit") == target.get("unit")
        and row.get("direction") == target.get("direction")
        and row.get("statistic") == target.get("statistic")
        and row.get("measurementDefinitionRef") == target.get("measurementDefinitionRef")]
    usable = []
    for row in matches:
        if (row.get("status") != "valid" or row.get("value") is None
                or row.get("protocol") and row.get("protocol") != str(protocol or '').lower()
                or row.get("sampleCount") == 0):
            continue
        try:
            start = iso_datetime(row["windowStart"])
            end = iso_datetime(row["windowEnd"])
            duration = (end-start).total_seconds()*1000
            if (duration >= target["windowMs"] and row.get("coverage", 1) >= target.get("coverage", 1)):
                usable.append(row)
        except (KeyError, ValueError, TypeError):
            continue
    answer = {"target": deepcopy(target), "status": "not_evaluated",
              "reasonCodes": ["matching_measurement_unavailable"], "metrics": matches}
    required = set(bindings)
    if required and (len(usable) > 1 or len(required) > 1):
        # The unit of evaluation is a bound service flow. A known failure must
        # survive other missing flows; percentiles are never summed or averaged.
        outcomes = []
        for flow in sorted(required or {row.get('flowId') for row in usable}):
            rows = [row for row in usable if row.get('flowId') == flow]
            outcome = _target_evaluation(target, rows, protocol=protocol)
            outcomes.append(dict(flowId=flow, status=outcome['status'], reasonCodes=outcome['reasonCodes']))
        statuses = {row['status'] for row in outcomes}
        answer.update(status='violated' if 'violated' in statuses else
            'satisfied' if statuses == {'satisfied'} else 'not_evaluated', bindingEvaluations=outcomes)
        answer['reasonCodes'] = [] if answer['status'] != 'not_evaluated' else ['binding_measurement_incomplete']
    elif len(usable) == 1 and target.get("comparator") in {"gte", "lte"}:
        value, threshold = usable[0]["value"], target.get("threshold")
        if isinstance(value, (float, int)) and isinstance(threshold, (float, int)):
            passed = value >= threshold if target["comparator"] == "gte" else value <= threshold
            answer.update(status="satisfied" if passed else "violated", reasonCodes=[])
    elif len(usable) > 1:
        # Each observed window is checked independently; this is an all-window
        # contract, not arithmetic aggregation of p95/p50 values.
        ordered = sorted(usable, key=lambda row: (row['windowStart'], row['windowEnd']))
        nonoverlapping = all(left['windowEnd'] <= right['windowStart']
            for left, right in zip(ordered, ordered[1:]))
        if nonoverlapping:
            outcomes = [_target_evaluation(target, [row], protocol=protocol) for row in ordered]
            statuses = {row['status'] for row in outcomes}
            answer.update(status='violated' if 'violated' in statuses else
                'satisfied' if statuses == {'satisfied'} else 'not_evaluated',
                reasonCodes=[], windowEvaluations=[dict(metricId=row['metricId'], status=outcome['status'])
                    for row, outcome in zip(ordered, outcomes)])
        else:
            answer['reasonCodes'] = ['overlapping_or_conflicting_measurements']
    return answer


def _continuity_evaluation(resolved, demand, scenario, snapshot, now, snapshots, events, previous_context):
    profile = resolved.get('resolvedContinuityProfile') or {}
    if not profile:
        return dict(status='not_evaluated', reasonCodes=['continuity_profile_not_resolved'])
    if profile.get('mode') == 'observe-only':
        from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
        if (resolved.get('continuityRequirement') != OBSERVE_CONTINUITY
                or profile.get('measurementDefinitionRef') != 'cityverse.continuity-observation/v1'):
            return dict(status='unknown',reasonCodes=['continuity_observation_profile_mismatch'])
        # Retain actually observed identity/connection facts, including unknown
        # and stale evidence. A current snapshot cannot prove interval retention.
        ues = None if snapshot.ues is None else tuple(u for u in snapshot.ues if u.ue_id == demand.ue_id)
        sessions = None if snapshot.sessions is None else tuple(s for s in snapshot.sessions
            if s.key.ue_id == demand.ue_id and s.service_id == demand.service_id)
        keys = {s.key for s in sessions or ()}
        flows = None if snapshot.flows is None or sessions is None else tuple(
            f for f in snapshot.flows if f.session_key in keys)
        return dict(status='not_evaluated',mode='observe-only',preservationAssessed=False,
            reasonCodes=['continuity_observation_only_no_preservation_assessment'],
            measurementDefinitionRef=profile['measurementDefinitionRef'],
            snapshotRevision=snapshot.snapshot_revision,observedAt=_json(snapshot.evidence.observed_at),
            snapshotValidity=_validity(snapshot.evidence,snapshot,now),
            evidenceRefs=list(snapshot.evidence.evidence_refs),
            observedFacts=_public_facts(_json(dict(ues=ues,sessions=sessions,flows=flows))))
    from datetime import timedelta
    from .assurance import build_continuity_assurance
    from .metrics import project_city_metrics
    end = snapshot.evidence.observed_at
    start = end - timedelta(milliseconds=profile['windowMs'])
    prior = (previous_context or {}).get('identityAndVersion', {})
    if ((prior.get('cityId'), prior.get('configRevision'), prior.get('scenarioRunId'), prior.get('scenarioRevision'))
            == (snapshot.city_id, snapshot.config_revision, scenario.scenario_run_id, scenario.scenario_revision)):
        start = min(start, iso_datetime(prior['observedAt']))
    cuts = {item.snapshot_revision: item for item in (*snapshots, snapshot)}
    packet_intervals = {tuple(row.get('evidenceRefs', ())): row for item in cuts.values()
        for row in project_city_metrics(snapshot=item, now=now).get('packetIntervals', ())}
    sampler_receipts = {digest(row): row for item in cuts.values()
        for row in project_city_metrics(snapshot=item, now=now).get('samplerReceipts', ())}
    result = build_continuity_assurance(snapshots=tuple(cuts.values()),
        scenario_run_id=scenario.scenario_run_id, demand_id=demand.demand_id,
        ue_id=demand.ue_id, service_id=demand.service_id,
        window_start=start, window_end=end, now=now, events=events, packet_intervals=tuple(packet_intervals.values()),
        sampler_receipts=tuple(sampler_receipts.values()),
        maximum_outage_ms=profile['maxOutageMs'], maximum_loss_ratio=profile['maxPacketLossRatio'])
    result['measurementDefinitionRef'] = 'cityverse.strict-continuity/v1'
    result['requiredMeasurementDefinitionRef'] = profile.get('measurementDefinitionRef')
    if profile.get('measurementDefinitionRef') != result['measurementDefinitionRef']:
        result['reasonCodes'] = sorted(set(result['reasonCodes']) | {'continuity_measurement_definition_not_supported'})
        if result['status'] != 'violated':
            result['status'] = 'unknown'
    return result


def assemble_city_decision_context(*, city: ValidatedCity, scenario: ScenarioDefinition,
        startup: StartupSummary, snapshot: CitySnapshot, decision_round_id: str,
        now: datetime, canonical_intent: Mapping | None = None,
        orchestration_state: Mapping | None = None, frames=(), assurance_snapshots=(),
        continuity_events=(), capacity_profiles=(), capacity_requirements=(), previous_context=None) -> dict:
    """Return a JSON-safe immutable-source projection; no I/O or new defaults.

    The caller supplies the exact frozen canonical intent when available. Decisions
    remain supported without it; unresolved quality targets are explicit.
    """
    from .metrics import project_city_metrics

    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("decision context requires a timezone-aware clock")
    if not decision_round_id:
        raise ValueError("decision round identity is required")
    canonical = deepcopy(dict(canonical_intent or {}))
    issues = [_json(issue) for issue in snapshot_issues(snapshot, now)]
    identities_match = (snapshot.city_id == city.definition.city_id
        and snapshot.config_revision == city.config_revision == scenario.config_revision
        and startup.config_revision == city.config_revision
        and startup.snapshot_revision == snapshot.snapshot_revision
        and startup.scenario_run_id == scenario.scenario_run_id
        and startup.scenario_revision == scenario.scenario_revision)
    if not identities_match:
        issues.append({"code": "revision-conflict", "fieldPath": "$.identityAndVersion",
            "reason": "city, scenario, startup and snapshot identities differ", "evidenceRefs": []})
    canonical_matches = (not canonical or (
        canonical.get("cityDefinitionRef") == {"cityId": city.definition.city_id, "revision": city.config_revision}
        and canonical.get("scenarioDemandRef") == {"scenarioRunId": scenario.scenario_run_id,
                                                  "revision": scenario.scenario_revision}))
    if not canonical_matches:
        issues.append({"code": "revision-conflict", "fieldPath": "$.cityIntent",
            "reason": "frozen intent references another city/scenario", "evidenceRefs": []})
    definition = _city_definition(city, scenario)
    nf, nf_conflicts = _unique(snapshot.nf_instances, lambda row: row.instance_id)
    ue, ue_conflicts = _unique(snapshot.ues, lambda row: row.ue_id)
    sessions, session_conflicts = _unique(snapshot.sessions, lambda row: _session_id(row.key))
    flows, flow_conflicts = _unique(snapshot.flows, lambda row: row.flow_id)
    census = snapshot.application_census
    runs, run_conflicts = _unique(census.traffic_runs if census else (), lambda row: row.run_id)
    startup_rows = {row.demand.demand_id: row for group in startup.ues for row in group.demands}
    original = list(scenario.demands)
    source_demands = {row["demandId"]: row for row in canonical.get("serviceDemands", [])}
    if canonical and (set(source_demands) != {row.demand_id for row in original}
            or any(source_demands.get(row.demand_id, {}).get("ueId") != row.ue_id
                or source_demands.get(row.demand_id, {}).get("serviceId") != row.service_id for row in original)):
        canonical_matches = False
        issues.append({"code": "revision-conflict", "fieldPath": "$.cityIntent.serviceDemands",
            "reason": "frozen and city demand populations differ", "evidenceRefs": []})
    metrics_projection = _json(project_city_metrics(snapshot=snapshot, now=now, frames=frames))
    metrics = metrics_projection["metrics"]
    issues.extend(metrics_projection.get("issues", []))
    realization, evaluations, service_metrics = [], [], []
    fresh_snapshot = _validity(snapshot.evidence, snapshot, now) == "fresh" and identities_match
    for demand in original:
        status = startup_rows.get(demand.demand_id)
        observed_ue = ue.get(demand.ue_id)
        ue_usable = (fresh_snapshot and observed_ue is not None and demand.ue_id not in ue_conflicts
                     and _validity(observed_ue.evidence, snapshot, now) == "fresh")
        candidate_sessions = [session for ref, session in sessions.items()
            if session.key.ue_id == demand.ue_id and session.service_id == demand.service_id
            and ref not in session_conflicts and fresh_snapshot
            and _validity(session.evidence, snapshot, now) == "fresh"
            and _session_relationships_valid(session, nf, nf_conflicts, snapshot, now)]
        matching_runs = [run for ref, run in runs.items() if ref not in run_conflicts
            and run.demand_id == demand.demand_id and run.ue_id == demand.ue_id
            and run.service_id == demand.service_id and run.scenario_run_id == scenario.scenario_run_id
            and run.scenario_revision == scenario.scenario_revision and fresh_snapshot
            and _validity(run.evidence, snapshot, now) == "fresh"]
        explicit_keys = {run.session_key for run in matching_runs}
        startup_censuses = [item for item in snapshot.startup_censuses or ()
            if item.scenario_run_id == scenario.scenario_run_id
            and item.scenario_revision == scenario.scenario_revision
            and item.scenario_digest == startup.scenario_digest
            and _validity(item.evidence, snapshot, now) == "fresh"]
        explicit_keys.update(observation.session_key for item in startup_censuses
            for observation in item.demands if observation.demand_id == demand.demand_id
            and observation.ue_id == demand.ue_id and observation.session_key is not None
            and _validity(observation.evidence, snapshot, now) == "fresh")
        matching_sessions = [session for session in candidate_sessions if session.key in explicit_keys]
        # A UE/service match alone is only a candidate, not a demand binding.
        bound_runs = [run for run in matching_runs if run.flow_id in flows
            and run.flow_id not in flow_conflicts
            and run.session_key in {session.key for session in matching_sessions}
            and flows[run.flow_id].session_key == run.session_key
            and flows[run.flow_id].scenario_run_id == scenario.scenario_run_id
            and flows[run.flow_id].connection_epoch == run.connection_epoch
            and flows[run.flow_id].endpoint_id == run.endpoint_id
            and flows[run.flow_id].endpoint_revision == run.endpoint_revision
            and flows[run.flow_id].application_instance_id == run.application_instance_id
            and _validity(flows[run.flow_id].evidence, snapshot, now) == "fresh"]
        bound_flows = [flows[run.flow_id] for run in bound_runs]
        refs = sorted({_session_id(session.key) for session in matching_sessions})
        valid_status = (status is not None and fresh_snapshot
            and _validity(status.observation_evidence, snapshot, now) == "fresh")
        traffic_current = (valid_status and bool(status.workload_evidence)
            and all(_validity(evidence, snapshot, now) == "fresh" for evidence in status.workload_evidence))
        row = {"demandId": demand.demand_id, "ueId": demand.ue_id,
            "startupStatus": status.status if valid_status else "unknown",
            "stage": status.stage if valid_status else None,
            "reason": status.reason if valid_status else "startup_observation_unavailable",
            "trafficActive": status.traffic_active if traffic_current else False if valid_status and not status.traffic_active else None,
            "registration": observed_ue.registration if ue_usable else "unknown",
            "servingGnbInstanceId": observed_ue.serving_gnb_instance_id if ue_usable else None,
            "sessionRefs": refs if snapshot.sessions is not None and fresh_snapshot else None,
            "candidateSessionRefs": sorted(_session_id(session.key) for session in candidate_sessions),
            "bindingStatus": "bound" if refs else "unknown",
            "flowRefs": sorted({flow.flow_id for flow in bound_flows}) if snapshot.flows is not None and fresh_snapshot else None,
            "applicationRunRefs": sorted({run.run_id for run in matching_runs}) if census is not None and census.traffic_runs is not None and fresh_snapshot else None,
            "applicationEndpointRefs": sorted({run.endpoint_id for run in matching_runs}),
            "controlNfRefs": sorted({session.smf_instance_id for session in matching_sessions}),
            "upfPaths": [{"sessionRef": _session_id(session.key), "hops": _json(session.upf_path)}
                         for session in matching_sessions],
            "evidenceRefs": sorted(set(status.evidence_refs if valid_status else ()) |
                {ref for session in matching_sessions for ref in session.evidence.evidence_refs}),
            "issues": _json(status.issues) if valid_status else []}
        realization.append(row)
        demand_metrics = [metric for metric in metrics if metric.get("demandId") == demand.demand_id
                          and metric.get("flowId") in (None, *(row["flowRefs"] or []))]
        resolved = source_demands.get(demand.demand_id, {}) if canonical_matches else {}
        targets = (resolved.get("resolvedQualityProfile") or {}).get("targets", [])
        evaluation_metrics = [metric for metric in demand_metrics if fresh_snapshot and
            any(run.flow_id == metric.get("flowId")
                and metric.get("incarnation") == run.connection_epoch
                and metric.get("sessionRef") == digest(run.session_key)
                for run in bound_runs)]
        service_metrics.extend(evaluation_metrics)
        target_results = [_target_evaluation(target, evaluation_metrics,
            bindings={run.flow_id for run in bound_runs},
            protocol=(resolved.get('resolvedTraffic') or {}).get('protocol')) for target in targets]
        statuses = {result["status"] for result in target_results}
        quality = ("needs_definition" if not targets else "violated" if "violated" in statuses
                   else "satisfied" if statuses == {"satisfied"} else "not_evaluated")
        continuity = _continuity_evaluation(resolved, demand, scenario, snapshot, now,
            assurance_snapshots, continuity_events, previous_context)
        evaluations.append({"demandId": demand.demand_id, "qualityStatus": quality,
            "targetEvaluations": target_results, "metrics": demand_metrics,
            "continuityStatus": continuity['status'], "continuityReasonCodes": continuity['reasonCodes'],
            "continuityEvaluation": continuity,
            "requiredEvidence": required_measurements(resolved, target_evaluations=target_results, continuity=continuity),
            "reasonCodes": ["quality_profile_not_resolved"] if not targets else [],
            "coverage": {"definedTargets": len(targets),
                         "evaluatedTargets": sum(result["status"] in {"satisfied", "violated"} for result in target_results)}})
    identity = {"cityId": city.definition.city_id, "configRevision": city.config_revision,
        "scenarioRunId": scenario.scenario_run_id, "scenarioRevision": scenario.scenario_revision,
        "scenarioDigest": startup.scenario_digest, "decisionRoundId": decision_round_id,
        "snapshotRevision": snapshot.snapshot_revision, "observedAt": _json(snapshot.evidence.observed_at),
        "validUntil": _json(snapshot.evidence.valid_until), "intentId": canonical.get("intentId"),
        "intentRevision": canonical.get("revision", canonical.get("scenarioDemandRef", {}).get("revision"))}
    observed = _public_facts(_json(snapshot))
    for field, values in (("nfInstances", nf.values()), ("ues", ue.values()),
                          ("sessions", sessions.values()), ("flows", flows.values())):
        observed[field] = _public_facts(_json(tuple(values))) if getattr(snapshot, {
            "nfInstances": "nf_instances", "ues": "ues", "sessions": "sessions", "flows": "flows"}[field]) is not None else None
    observed["metrics"] = metrics
    # Join a commissioned target to its observed workload without disclosing native identities.
    for row in observed["nfInstances"] or ():
        instance = nf[row["instanceId"]]
        if instance.nf_type == "UPF" and instance.native_identity:
            row["nativeTargetRefDigest"] = digest(instance.native_identity)
    observed["serviceRealizations"] = realization
    observed["serviceEvaluations"] = evaluations
    provenance = {"identityAndVersion": identity, "computedAt": _json(now),
        "windowStart": _json(snapshot.evidence.observed_at), "windowEnd": None,
        "coverage": {"demandDenominator": len(original), "realizationRows": len(realization),
            "observedUeDenominator": len(definition["ueRoster"]), "observedUes": len(ue),
            "snapshotCompleteness": snapshot.evidence.completeness,
            "snapshotFreshness": _validity(snapshot.evidence, snapshot, now)},
        "sourceCoverage": metrics_projection.get("sourceCoverage", []),
        "aggregationDefinition": "unique stable entity IDs; all original demands; missing values remain null",
        "detailRefs": {"demands": "$.cityIntent.serviceDemands", "entities": "$.observedCityState"}}
    views = _derived_views(city, scenario, snapshot, definition, realization, evaluations, nf, sessions, flows,
        provenance, metrics, now, service_metrics, nf_conflicts, session_conflicts, flow_conflicts)
    from .assurance import project_capacity_evidence
    views['capacityEvidence'] = project_capacity_evidence(capacity_profiles, capacity_requirements, now=now)
    views['capacityRequirements'] = [dict(required=deepcopy(requirement),
        status='supported' if any(match.get('targetId') == requirement.get('target_id')
            and match.get('status') == 'supported' for profile in views['capacityEvidence']
            for match in profile['matches']) else 'unknown') for requirement in capacity_requirements]
    observed["factValidity"] = {field: {str(key): _validity(value.evidence, snapshot, now)
        if key not in conflicts else "conflicting" for key, value in values.items()}
        for field, values, conflicts in (("nfInstances", nf, nf_conflicts), ("ues", ue, ue_conflicts),
            ("sessions", sessions, session_conflicts), ("flows", flows, flow_conflicts))}
    result = {"schemaVersion": SCHEMA, "identityAndVersion": identity,
        "cityDefinition": definition,
        "cityIntent": {**_public_facts(canonical), "originalScenarioDemands": _json(scenario.demands),
            "serviceDemands": _public_facts(canonical.get("serviceDemands", _json(scenario.demands))),
            "qualityObjectives": [{"demandId": row["demandId"],
                "profile": deepcopy(source_demands.get(row["demandId"], {}).get("resolvedQualityProfile"))}
                for row in realization], "sourceIdentityConsistent": canonical_matches,
            "hardConstraints": deepcopy(canonical.get("hardConstraints", {}))},
        "observedCityState": observed,
        "actionCapabilities": {"allowedActions": deepcopy(canonical.get("allowedActions", [])),
            "nfCapabilities": _json(snapshot.nf_capabilities), "provisioning": _public_facts(_json(snapshot.provisioning)),
            "pfcpAssociations": _json(snapshot.pfcp_associations),
            "note": "read-only evidence; NF readiness and provisioning do not authorize an action"},
        "derivedViews": views, "orchestrationState": _json(dict(orchestration_state or {})),
        "dataQuality": {"identitiesConsistent": identities_match and canonical_matches,
            "issues": issues, "provenance": provenance,
            "completeCensus": {name: getattr(snapshot, name) is not None and fresh_snapshot
                and all(_validity(item.evidence, snapshot, now) == "fresh" for item in getattr(snapshot, name) or ())
                and not any(issue.get("fieldPath") in {"$."+name, "$."+{"nf_instances":"nfInstances", "gnb_instances":"gnbInstances"}.get(name,name)}
                    and issue.get("code") in {"evidence-conflict", "revision-conflict"} for issue in issues)
                for name in ("ues", "nf_instances", "gnb_instances", "sessions", "flows")}}}
    result['derivedViews']['beforeAfterComparison'] = compare_service_measurements(previous_context, result)
    return _json(result)


def _derived_views(city, scenario, snapshot, definition, realization, evaluations, nf, sessions, flows,
        provenance, metrics, now, service_metrics, nf_conflicts, session_conflicts, flow_conflicts):
    demands = {row.demand_id: row for row in scenario.demands}
    realized = {row["demandId"]: row for row in realization}
    evaluated = {row["demandId"]: row for row in evaluations}
    all_ues = {row["ueId"] for row in definition["ueRoster"]}
    participating = {row.ue_id for row in scenario.participants}
    startup_counts = Counter(row["startupStatus"] for row in realization)
    quality_counts = Counter(row["qualityStatus"] for row in evaluations)
    continuity_counts = Counter(row['continuityStatus'] for row in evaluations)
    ue_states = {}
    for ue_id in sorted(all_ues):
        states = {row["startupStatus"] for row in realization if row["ueId"] == ue_id}
        ue_states[ue_id] = ("no-demand" if not states else next((state for state in
            ("unknown", "pending", "failed") if state in states), "success"))
    city_view = {"provenance": provenance, "rosterUeCount": len(all_ues),
        "participatingUeCount": len(participating), "demandCount": len(demands),
        "trafficActiveUeCount": len({row["ueId"] for row in realization if row["trafficActive"] is True}),
        "startupCounts": {state: startup_counts[state] for state in ("success", "failed", "pending", "unknown")},
        "qualityCounts": {state: quality_counts[state] for state in
            ("satisfied", "violated", "not_evaluated", "needs_definition")},
        "continuityCounts": {state: continuity_counts[state] for state in
            ('satisfied', 'violated', 'unknown', 'not_evaluated')},
        "ueStartupStates": ue_states,
        "ueAggregationRule": "all demands must succeed; unknown > pending > failed > success; no demand separate",
        "unmetDemandIds": sorted(row["demandId"] for row in realization
            if row["startupStatus"] != "success" or row["trafficActive"] is not True
            or evaluated[row["demandId"]]["qualityStatus"] != "satisfied"
            or evaluated[row['demandId']]['continuityStatus'] != 'satisfied')}
    # Sites are deployment coordinates, not inferred geographic catchments.
    groups = defaultdict(list)
    locations = {row.ue_id: row.position for row in scenario.participants}
    for demand in scenario.demands:
        position = locations.get(demand.ue_id)
        region = "location:"+json.dumps([position.x,position.y],separators=(",",":")) if position is not None else "unknown-location"
        groups[(region, demand.service_id)].append(demand)
    regions = []
    for (region, service), rows in sorted(groups.items()):
        regions.append({"regionRef": region, "serviceId": service, "demandIds": [row.demand_id for row in rows],
            "ueIds": sorted({row.ue_id for row in rows}), "expectedBps": sum(row.traffic_bps for row in rows),
            "sentBps": _sum_rates(service_metrics, {row.demand_id for row in rows}, "sent"),
            "receivedBps": _sum_rates(service_metrics, {row.demand_id for row in rows}, "received"),
            "violatedDemandIds": [row.demand_id for row in rows if evaluated[row.demand_id]["qualityStatus"] == "violated"],
            "continuityViolatedDemandIds": [row.demand_id for row in rows
                if evaluated[row.demand_id]['continuityStatus'] == 'violated'],
            "unmetDemandIds": [row.demand_id for row in rows if row.demand_id in city_view["unmetDemandIds"]]})
    resource_demands = defaultdict(set)
    resource_sessions = defaultdict(set)
    resource_flows = defaultdict(set)
    # Carrying resources include existing services outside this scenario's
    # participating demands, so later plans can account for their impact.
    if _validity(snapshot.evidence, snapshot, now) == "fresh":
        for ref, session in sessions.items():
            if (ref in session_conflicts or _validity(session.evidence,snapshot,now) != "fresh"
                    or not _session_relationships_valid(session,nf,nf_conflicts,snapshot,now)):
                continue
            for resource in {session.smf_instance_id, *(hop.instance_id for hop in session.upf_path)}:
                resource_sessions[resource].add(ref)
                resource_flows[resource].update(flow.flow_id for flow in flows.values() if flow.flow_id not in flow_conflicts
                    if flow.session_key == session.key and _validity(flow.evidence,snapshot,now) == "fresh")
    for demand_id, row in realized.items():
        for ref in row["sessionRefs"] or []:
            session = sessions.get(ref)
            if session:
                for resource in {session.smf_instance_id, *(hop.instance_id for hop in session.upf_path)}:
                    resource_demands[resource].add(demand_id)
                    resource_sessions[resource].add(ref)
                    resource_flows[resource].update(row["flowRefs"] or [])
    nf_rows = [{"instanceId": ref, "siteRef": item.site_ref, "hostRef": item.host_ref,
        "nfType": item.nf_type, "state": _json(item.state), "resources": _json(item.resources),
        "demandIds": sorted(resource_demands[ref]), "sessionRefs": sorted(resource_sessions[ref]),
        "flowRefs": sorted(resource_flows[ref]),
        "validity": _validity(item.evidence, snapshot, now),
        "cpuUsage": _resource_metric(metrics, ref, "cpu"),
        "memoryUsage": _resource_metric(metrics, ref, "memory")}
        for ref, item in sorted(nf.items())]
    valid_census = (snapshot.resource_census is not None
        and _validity(snapshot.evidence, snapshot, now) == "fresh"
        and _validity(snapshot.resource_census.evidence, snapshot, now) == "fresh"
        and snapshot.resource_census.admitted_config_revision == city.config_revision)
    accounts, conflicts = _unique(snapshot.resource_census.accounts if snapshot.resource_census else (),
        lambda row: row.subject_ref or row.owner_id)
    sites = []
    for facility in city.definition.facilities:
        if facility.kind == "gnb":
            continue
        current = [row for row in nf_rows if row["siteRef"] == facility.id]
        site_accounts = [row for key, row in accounts.items() if row.site_ref == facility.id and key not in conflicts
            and _validity(row.evidence, snapshot, now) == "fresh"]
        site_accounts_valid = valid_census and not conflicts and all(
            _validity(row.evidence, snapshot, now) == "fresh" for row in accounts.values())
        nf_census_valid = (snapshot.nf_instances is not None
            and _validity(snapshot.evidence, snapshot, now) == "fresh"
            and len(nf) == len(snapshot.nf_instances)
            and all(_validity(row.evidence, snapshot, now) == "fresh" for row in nf.values()))
        sites.append({"siteId": facility.id, "hostRef": city.definition.deployment.host_ref,
            "nfInstanceIds": [row["instanceId"] for row in current],
            "deploymentStatus": "unknown" if not nf_census_valid else "observed" if current else "not-deployed",
            "resourceCap": _json(city.profile(facility.capacity_profile_ref, "capacity").cap),
            "accountedResources": {"cpuMillicores": sum(row.resources.cpu_millicores for row in site_accounts),
                "memoryBytes": sum(row.resources.memory_bytes for row in site_accounts)} if site_accounts_valid else None,
            "demandIds": sorted({demand for row in current for demand in row["demandIds"]})})
    host = snapshot.host
    available = None
    if (host and _validity(host.evidence, snapshot, now) == "fresh"
            and _validity(snapshot.evidence, snapshot, now) == "fresh"
            and all(value is not None for value in (host.allocatable, host.allocated, host.pending, host.system_reserve))):
        available = {"cpuMillicores": host.allocatable.cpu_millicores-host.allocated.cpu_millicores-host.pending.cpu_millicores-host.system_reserve.cpu_millicores,
            "memoryBytes": host.allocatable.memory_bytes-host.allocated.memory_bytes-host.pending.memory_bytes-host.system_reserve.memory_bytes}
    gnb_census_valid = (snapshot.gnb_instances is not None
        and _validity(snapshot.evidence, snapshot, now) == "fresh"
        and all(_validity(row.evidence, snapshot, now) == "fresh" for row in snapshot.gnb_instances))
    gnb_by_id = {row.gnb_id: row for row in snapshot.gnb_instances or ()}
    gnb_status = {facility["id"]: "unknown" if not gnb_census_valid else "deployed"
        if facility["id"] in gnb_by_id and gnb_by_id[facility["id"]].state.deployment != "not-deployed"
        else "not-deployed" for facility in definition["facilities"] if facility["kind"] == "gnb"}
    gnb_ids = {row.instance_id: row.gnb_id for row in snapshot.gnb_instances or ()}
    serving = {row.ue_id: gnb_ids.get(row.serving_gnb_instance_id) for row in snapshot.ues or ()
        if row.serving_gnb_instance_id is None or row.serving_gnb_instance_id in gnb_ids}
    problems = []
    for row in realization:
        demand_id = row["demandId"]
        quality = evaluated[demand_id]
        if (row["startupStatus"] != "success" or row["trafficActive"] is not True
                or quality["qualityStatus"] != "satisfied" or quality['continuityStatus'] != 'satisfied'):
            refs = {resource for resource, ids in resource_demands.items() if demand_id in ids}
            affected = sorted({demand for resource in refs for demand in resource_demands[resource]})
            problems.append({"demandId": demand_id, "ueId": row["ueId"],
                "symptoms": {"startupStatus": row["startupStatus"], "qualityStatus": quality["qualityStatus"],
                    'continuityStatus': quality['continuityStatus']},
                "resourceRefs": sorted(refs), "potentiallyAffectedDemandIds": affected,
                "potentiallyAffectedSessionRefs": sorted({ref for resource in refs for ref in resource_sessions[resource]}),
                "potentiallyAffectedUeIds": sorted({sessions[ref].key.ue_id for resource in refs
                    for ref in resource_sessions[resource] if ref in sessions}),
                "causeHypotheses": [], "confirmedBottlenecks": [], "evidenceRefs": row["evidenceRefs"],
                "unknowns": quality["reasonCodes"]+quality["continuityReasonCodes"]})
    return {"cityDemandAndSatisfaction": city_view,
        "regionServiceDemand": {"provenance": provenance, "rows": regions,
            "definition": "exact scenario location groups; no site catchment or serving-location inference",
            "siteIds": [row["siteId"] for row in sites]},
        "resourceCarrying": {"provenance": provenance, "nfs": nf_rows, "sites": sites,
            "hosts": [{"hostId": city.definition.deployment.host_ref, "availableResources": available,
                "observed": _json(host), "sharedSiteIds": [row["siteId"] for row in sites]}],
            "accountCount": len(accounts), "conflictingAccountRefs": sorted(conflicts),
            "accountingRule": "one physical host; site caps are ceilings, not extra allocatable capacity; subject deduplicated"},
        "problemsAndImpact": {"provenance": provenance, "rows": problems},
        # Siblings of resourceCarrying: placement facts are not resource accounting.
        "placementOptions": {"provenance": provenance, **placement_options(
            definition["facilities"], sites, gnb_status,
            serving if snapshot.ues is not None else None)},
        "ueDistances": {"provenance": provenance, **ue_distances(
            definition["ueRoster"], participating, definition["facilities"], gnb_status, serving)}}


def _sum_rates(metrics, demand_ids, semantic):
    rows = [row for row in metrics if row.get("demandId") in demand_ids
        and row.get("unit") == "bps" and row.get("status") == "valid"
        and row.get("name") == {"sent":"app_offered_bps", "received":"app_received_bps"}[semantic]
        and row.get("value") is not None]
    observed = {row.get("demandId") for row in rows}
    if observed != demand_ids:
        return None
    unique = {}
    compared = ("value", "windowStart", "windowEnd", "unit", "statistic",
                "measurementDefinitionRef", "sessionRef", "incarnation")
    for row in rows:
        key = (row.get("flowId") or row["metricId"], row.get("direction"))
        previous = unique.get(key)
        if previous is not None and any(previous.get(field) != row.get(field) for field in compared):
            return None
        unique[key] = row
    windows = {(row.get("windowStart"),row.get("windowEnd")) for row in unique.values()}
    if len(windows) != 1 or any(start is None or end is None for start,end in windows):
        return None
    return sum(row["value"] for row in unique.values())


def _resource_metric(metrics, instance_id, semantic):
    rows = [row for row in metrics if row.get("subjectRef") == "nf:"+instance_id
        and semantic in row.get("name", "") and row.get("status") == "valid"]
    return rows if rows else None


def _session_relationships_valid(session, nf, conflicts, snapshot, now):
    smf = nf.get(session.smf_instance_id)
    if (smf is None or smf.nf_type != "SMF" or smf.instance_id in conflicts
            or smf.incarnation != session.smf_incarnation
            or _validity(smf.evidence, snapshot, now) != "fresh"):
        return False
    if not session.upf_path:
        return False
    for hop in session.upf_path:
        upf = nf.get(hop.instance_id)
        if (upf is None or upf.nf_type != "UPF" or upf.instance_id in conflicts
                or upf.incarnation != hop.incarnation
                or _validity(upf.evidence, snapshot, now) != "fresh"):
            return False
    return True

from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY


MEASUREMENT_DEFINITIONS = {
    "cityverse.continuity-observation/v1": {"source": "native-population+session+application",
        "meaning": "current registration, PDU, UE IP and application connection observations only; no preservation or HA assessment"},
    "app-rate-v1": {"source": "native-iperf3", "metrics": ["app_offered_bps", "app_received_bps"],
        "unit": "bps", "statistics": ["mean"], "directions": ["UL", "DL"],
        "meaning": "application bytes per measured interval; sender and receiver retained separately"},
    "udp-application-echo-roundtrip-v1": {"source": "native-udp-application-echo",
        "metrics": ["app_rtt_ms", "app_probe_loss_ratio"], "protocol": "udp",
        "directions": ["round-trip"], "meaning": "same application endpoint UDP request/echo; sequence cohort and receive deadline",
        "latencyStatistics": ["mean", "min", "p50", "p95", "p99", "max"],
        "lossStatistic": "ratio", "lossUnit": "ratio", "latencyUnit": "ms"},
    "udp-application-echo-forward-closed-cohort-v1": {"source": "native-udp-application-echo",
        "metrics": ["app_probe_forward_loss_ratio"], "protocol": "udp", "unit": "ratio",
        "statistics": ["ratio"], "directions": ["UL"],
        "meaning": "request sequence cohort received at the application before explicit receiver close; echo reply loss is separate"},
    "cityverse.strict-continuity/v1": {"source": "native-population+session+application+closed-probe-cohort",
        "meaning": "unchanged registration protocol incarnation/revision, PDU identity, UE IP and application connection; protected window closed packet cohorts and outage uncertainty bounds",
        "outageDefinitionRef": "closed-forward-probe-consecutive-loss-span-bounds/v1",
        "units": {"outage": "ms", "packetLoss": "ratio"}},
}


def required_measurements(demand, *, target_evaluations=(), continuity=None):
    """Keep all target obligations, including unsupported or unavailable ones."""
    rows = []
    targets = (demand.get("resolvedQualityProfile") or {}).get("targets", ())
    outcomes = {row["target"].get("targetId"): row for row in target_evaluations}
    for target in targets:
        outcome = outcomes.get(target.get("targetId"), {})
        definition = MEASUREMENT_DEFINITIONS.get(target.get("measurementDefinitionRef"))
        rows.append({"kind": "quality-target", "targetId": target.get("targetId"),
            "measurementDefinitionRef": target.get("measurementDefinitionRef"),
            "definition": deepcopy(definition), "required": deepcopy(target),
            "status": outcome.get("status", "not_evaluated"),
            "reasonCodes": deepcopy(outcome.get("reasonCodes", ["measurement_unavailable"])),
            "evidenceRefs": sorted({ref for metric in outcome.get("metrics", ())
                for ref in metric.get("evidenceRefs", ())})})
    profile = demand.get("resolvedContinuityProfile")
    if profile:
        assurance = continuity or {}
        observation_only = (demand.get('continuityRequirement') == OBSERVE_CONTINUITY
                            and profile.get('mode') == 'observe-only')
        rows.append({"kind": "continuity-observation" if observation_only else "strict-continuity",
            "measurementDefinitionRef": profile.get("measurementDefinitionRef"),
            "definition": deepcopy(MEASUREMENT_DEFINITIONS.get(profile.get('measurementDefinitionRef'))),
            "required": deepcopy(profile), "status": 'not_evaluated' if observation_only else assurance.get("status", "not_evaluated"),
            "reasonCodes": (['continuity_observation_only_no_preservation_assessment'] if observation_only
                else deepcopy(assurance.get("reasonCodes", ["continuity_window_unavailable"]))),
            "evidenceRefs": deepcopy(assurance.get("evidenceRefs", [])),
            **({'preservationAssessed':False} if observation_only else {})})
    return rows


def compare_service_measurements(previous, current):
    """Compare like-for-like service results; never subtract unrelated percentiles."""
    if not previous:
        return []
    previous_demands = {row['demandId']: row for row in previous.get('cityIntent', {}).get('serviceDemands', ())}
    current_demands = {row['demandId']: row for row in current.get('cityIntent', {}).get('serviceDemands', ())}
    before = {row['demandId']: row for row in previous.get('observedCityState', {}).get('serviceEvaluations', ())}
    output = []
    for row in current.get('observedCityState', {}).get('serviceEvaluations', ()):
        prior = before.get(row['demandId'], {})
        old_targets = {item['target']['targetId']: item for item in prior.get('targetEvaluations', ())}
        for outcome in row['targetEvaluations']:
            target = outcome['target']
            old = old_targets.get(target['targetId'], {})
            a, b = old.get('metrics', ()), outcome['metrics']
            comparable = (previous_demands.get(row['demandId']) == current_demands.get(row['demandId'])
                and old.get('target') == target and len(a) == len(b) == 1
                and all(metric.get('status') == 'valid' and metric.get('value') is not None for metric in (*a, *b)))
            if comparable:
                fields = ('flowId', 'sessionRef', 'incarnation', 'direction', 'statistic', 'unit',
                    'measurementDefinitionRef', 'protocol', 'coverage')
                comparable = all(a[0].get(field) == b[0].get(field) for field in fields)
                try:
                    window = lambda metric: tuple(iso_datetime(metric[key])
                        for key in ('windowStart', 'windowEnd'))
                    first, second = window(a[0]), window(b[0])
                    comparable = comparable and first[1]-first[0] == second[1]-second[0] and second[0] >= first[1]
                except (KeyError, TypeError, ValueError):
                    comparable = False
            output.append(dict(demandId=row['demandId'], targetId=target['targetId'],
                status='comparable' if comparable else 'not_comparable',
                reasonCodes=[] if comparable else ['measurement_definition_cohort_or_window_changed'],
                beforeMetricIds=[metric['metricId'] for metric in a],
                afterMetricIds=[metric['metricId'] for metric in b],
                delta=b[0]['value']-a[0]['value'] if comparable else None))
    return output
