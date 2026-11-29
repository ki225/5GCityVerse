"""Read application runtime evidence and validate its profiles, placements and endpoints."""
import ipaddress
import re

from .definitions import Issue
from backend.onprem.domain.city.startup import fact_issues
from .validation import ProfilePin


def resolved_pin(catalog, pin, kind):
    try:
        record, value = catalog.resolve(pin.ref, kind)
    except (LookupError, ValueError) as exc:
        return None, [Issue("unresolved-reference", pin.ref, str(exc))]
    if pin != ProfilePin(record.ref, record.version, record.digest, record.kind):
        return None, [Issue("revision-conflict", pin.ref, "exact profile version/digest/kind mismatch")]
    return value, []


def port_issues(ports, object_ref):
    if not ports:
        return [Issue("provisioning-prerequisite-missing", object_ref, "explicit nonempty port/protocol set required")]
    issues = []
    if (len({p.name for p in ports}) != len(ports) or len({(p.protocol, p.port) for p in ports}) != len(ports)
            or any(not p.name.strip() or not 1 <= p.port <= 65535 for p in ports)):
        issues.append(Issue("invalid-definition", object_ref, "duplicate or invalid port name/protocol/number"))
    return issues


def profile_issues(profile, catalog, ref):
    issues, pins = [], []
    if (not re.fullmatch(r"\S+@sha256:[0-9a-fA-F]{64}", profile.server_image_ref)
            or not re.fullmatch(r"\S+@sha256:[0-9a-fA-F]{64}", profile.client_image_ref)
            or not profile.tool_version.strip()):
        issues.append(Issue("invalid-definition", ref, "explicit digest-pinned images and tool version required"))
    if (profile.max_concurrent_flows_per_instance <= 0 or profile.resources.cpu_millicores < 0
            or profile.resources.memory_bytes < 0 or not profile.service_ids
            or len(set(profile.service_ids)) != len(profile.service_ids)):
        issues.append(Issue("invalid-definition", ref, "invalid resource/concurrency/service profile"))
    issues.extend(port_issues(profile.ports, ref))
    if profile.placement != "central-only" or not profile.execution_policy_ref:
        issues.append(Issue("provisioning-prerequisite-missing", ref, "explicit central placement and execution policy required"))
        return issues, pins
    try:
        record, policy = catalog.resolve(profile.execution_policy_ref, "application-execution")
    except (LookupError, ValueError) as exc:
        issues.append(Issue("unresolved-reference", ref, str(exc)))
        return issues, pins
    pins.append(ProfilePin(record.ref, record.version, record.digest, record.kind))
    if (any(p.max_attempts <= 0 or p.timeout_ms <= 0 for p in (policy.probe, policy.startup_retry))
            or not 0 < policy.drain.timeout_ms <= 30000 or not policy.require_ue_user_plane_probe or not policy.require_return_path
            or not policy.require_stop_proof or not policy.require_saved_results_before_cleanup
            or not policy.require_empty_consumer_census):
        issues.append(Issue("invalid-definition", ref, "positive bounded execution parameters and UE/return path checks required"))
    retention = policy.retention
    if retention.mode != "manual-removal":
        issues.append(Issue("unsupported-policy", ref, "approved lifecycle retains results without automatic expiry"))
    if (not retention.results_store_ref.strip() or not retention.require_content_digest
            or retention.mode == "ttl" and (retention.ttl_seconds is None or retention.ttl_seconds <= 0)
            or retention.mode == "manual-removal" and retention.ttl_seconds is not None):
        issues.append(Issue("invalid-definition", ref, "explicit consistent result preservation/retention policy required"))
    return issues, pins


def instance_issues(instance, city, snapshot, catalog, now):
    issues = fact_issues(instance, snapshot, "application:" + instance.instance_id, now)
    pins = [instance.profile_pin]
    profile, problems = resolved_pin(catalog, instance.profile_pin, "application")
    issues.extend(problems)
    if profile:
        problems, execution_pins = profile_issues(profile, catalog, instance.profile_pin.ref)
        issues.extend(problems)
        pins.extend(execution_pins)
        if instance.server_image_ref != profile.server_image_ref or instance.tool_version != profile.tool_version:
            issues.append(Issue("revision-conflict", instance.instance_id, "observed server image/tool version differs or is unknown"))
    catalog_refs = city.profile(city.definition.application_services.profile_catalog_ref, "applications").profile_ids
    if instance.profile_pin.ref not in catalog_refs:
        issues.append(Issue("unauthorized-service", instance.instance_id, "application profile outside configured catalog"))
    if any(not s.strip() for s in (instance.instance_id, instance.incarnation, instance.owner_scenario_run_id)):
        issues.append(Issue("evidence-conflict", instance.instance_id, "application identity/incarnation/owner run incomplete"))
    if instance.site_ref != city.definition.bootstrap.central_site_id or instance.host_ref != city.definition.deployment.host_ref:
        issues.append(Issue("capability-mismatch", instance.instance_id, "current adapter requires explicit central/shared-host placement"))
    if instance.management == "managed" and (not instance.owner_ref or not instance.owner_ref.strip() or not instance.pod_uids):
        issues.append(Issue("evidence-unavailable", instance.instance_id, "managed instance needs owner and native Pod evidence"))
    if len(set(instance.pod_uids)) != len(instance.pod_uids) or any(not p.strip() for p in instance.pod_uids):
        issues.append(Issue("evidence-conflict", instance.instance_id, "invalid/duplicate native Pod identities"))
    if instance.resources is None or min(instance.resources.cpu_millicores, instance.resources.memory_bytes) < 0:
        issues.append(Issue("evidence-unavailable", instance.instance_id, "application resource amounts unknown/invalid"))
    elif profile and instance.resources != profile.resources:
        issues.append(Issue("revision-conflict", instance.instance_id, "observed resources differ from pinned profile"))
    if instance.readiness != "ready" or instance.health != "healthy":
        issues.append(Issue("evidence-unavailable" if "unknown" in (instance.readiness, instance.health) else "not-service-ready",
                            instance.instance_id, "application readiness/health not confirmed"))
    if instance.available_flows is None or instance.available_flows < 0:
        issues.append(Issue("evidence-unavailable", instance.instance_id, "application flow headroom unknown/invalid"))
    elif profile and instance.available_flows > profile.max_concurrent_flows_per_instance:
        issues.append(Issue("evidence-conflict", instance.instance_id, "flow headroom exceeds pinned concurrency"))
    if instance.consumers is None:
        issues.append(Issue("evidence-unavailable", instance.instance_id, "consumer census unknown"))
    else:
        if len({c.run_id for c in instance.consumers}) != len(instance.consumers):
            issues.append(Issue("evidence-conflict", instance.instance_id, "duplicate consumer identity"))
        for consumer in instance.consumers:
            issues.extend(fact_issues(consumer, snapshot, f"consumer:{instance.instance_id}:{consumer.run_id}", now))
            if consumer.scenario_run_id != instance.owner_scenario_run_id:
                issues.append(Issue("ownership-conflict", instance.instance_id, "cross-scenario consumer is forbidden, including stopped consumers"))
            if consumer.state == "unknown":
                issues.append(Issue("evidence-unavailable", instance.instance_id, "consumer state unknown"))
        active = sum(c.state in ("active", "in-flight") for c in instance.consumers)
        if profile and (active > profile.max_concurrent_flows_per_instance or instance.available_flows is not None
                        and active + instance.available_flows > profile.max_concurrent_flows_per_instance):
            issues.append(Issue("capacity-exceeded", instance.instance_id, "consumer reservations/headroom exceed application concurrency"))
    accounts = [a for a in snapshot.resource_census.accounts if a.instance_id == instance.instance_id] if snapshot.resource_census else []
    if len(accounts) != 1:
        issues.append(Issue("evidence-unavailable", instance.instance_id, "unique shared-ledger application allocation required"))
    else:
        account = accounts[0]
        if (account.category != "application" or account.nf_type is not None or account.state != "allocated"
                or account.owner_id != instance.accounting_owner_id or account.resources != instance.resources
                or account.site_ref != instance.site_ref or account.host_ref != instance.host_ref):
            issues.append(Issue("evidence-conflict", instance.instance_id, "application accounting category/owner/placement/amount mismatch"))
    return issues, profile, pins


def _ip(value):
    try:
        ipaddress.ip_address(value)
        return True
    except ValueError:
        return False


def _fqdn(value):
    if not value or len(value) > 253:
        return False
    labels = (value[:-1] if value.endswith(".") else value).split(".")
    return all(re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", label) for label in labels)


def endpoint_issues(endpoint, instances, profiles_by_id, snapshot, now):
    issues = fact_issues(endpoint, snapshot, "endpoint:" + endpoint.endpoint_id, now)
    matches = [a for a in instances if a.instance_id == endpoint.application_instance_id]
    instance = matches[0] if len(matches) == 1 else None
    if instance is None or instance.incarnation != endpoint.application_incarnation:
        issues.append(Issue("revision-conflict", endpoint.endpoint_id, "endpoint references absent or old application incarnation"))
    if not endpoint.endpoint_id.strip() or not endpoint.endpoint_revision.strip():
        issues.append(Issue("evidence-conflict", endpoint.endpoint_id, "endpoint identity/revision missing"))
    if (endpoint.entry_kind == "ip" and not _ip(endpoint.entry_address) or endpoint.entry_kind == "fqdn"
            and not _fqdn(endpoint.entry_address)):
        issues.append(Issue("evidence-conflict", endpoint.endpoint_id, "invalid entry IP/FQDN"))
    issues.extend(port_issues(endpoint.ports, endpoint.endpoint_id))
    profile = profiles_by_id.get(endpoint.application_instance_id)
    if profile and (profile.ports is None or not set(endpoint.ports) <= set(profile.ports)):
        issues.append(Issue("capability-mismatch", endpoint.endpoint_id, "endpoint ports differ from pinned application profile"))
    if not endpoint.resolved_addresses or endpoint.resolution_evidence is None:
        issues.append(Issue("evidence-unavailable", endpoint.endpoint_id, "resolved addresses and resolution evidence required"))
    else:
        from .evidence import evidence_problem
        problem = evidence_problem(endpoint.resolution_evidence, snapshot.snapshot_revision,
                                   "resolution:" + endpoint.endpoint_id, now)
        if problem or any(not _ip(address) for address in endpoint.resolved_addresses):
            issues.append(Issue("evidence-unavailable", endpoint.endpoint_id, problem or "invalid resolved IP"))
        if endpoint.entry_kind == "ip" and endpoint.entry_address not in endpoint.resolved_addresses:
            issues.append(Issue("evidence-conflict", endpoint.endpoint_id, "entry IP and resolution disagree"))
    if endpoint.reachable is not True:
        issues.append(Issue("evidence-unavailable" if endpoint.reachable is None else "path-unreachable",
                            endpoint.endpoint_id, "endpoint reachability unproven; not a UE path proof"))
    if endpoint.backends is None:
        issues.append(Issue("evidence-unavailable", endpoint.endpoint_id, "actual backend census unknown; entry not substituted"))
    elif not endpoint.backends:
        issues.append(Issue("not-service-ready", endpoint.endpoint_id, "no observed backend"))
    else:
        if len({b.backend_id for b in endpoint.backends}) != len(endpoint.backends):
            issues.append(Issue("evidence-conflict", endpoint.endpoint_id, "duplicate backend identity"))
        for backend in endpoint.backends:
            issues.extend(fact_issues(backend, snapshot, f"backend:{endpoint.endpoint_id}:{backend.backend_id}", now))
            if (not backend.backend_id.strip() or not _ip(backend.address)
                    or backend.application_instance_id != endpoint.application_instance_id
                    or backend.application_incarnation != endpoint.application_incarnation):
                issues.append(Issue("revision-conflict", endpoint.endpoint_id, "backend identity/address/application incarnation mismatch"))
            issues.extend(port_issues(backend.ports, backend.backend_id))
            if profile and (profile.ports is None or not set(backend.ports) <= set(profile.ports)):
                issues.append(Issue("capability-mismatch", endpoint.endpoint_id, "backend ports differ from application profile"))
    return issues

from backend.onprem.core.struct_digest import digest
from .scenario import validate_scenario_references
from backend.onprem.domain.city.startup import session_issues, ue_issues


def traffic_issues(run, city, snapshot, catalog, scenarios, instance, endpoint, now):
    issues = fact_issues(run, snapshot, "traffic:" + run.run_id, now)
    if any(not value.strip() for value in (run.run_id, run.scenario_run_id, run.scenario_revision, run.demand_id,
            run.ue_id, run.service_id, run.dnn, run.flow_id, run.application_instance_id,
            run.application_incarnation, run.endpoint_id, run.endpoint_revision, run.connection_epoch, run.port_name)):
        issues.append(Issue("evidence-conflict", run.run_id, "traffic identity/revision fields cannot be empty"))
    profile, problems = resolved_pin(catalog, run.traffic_profile_pin, "traffic")
    issues.extend(problems)
    if profile and (profile.offered_bps < 0 or profile.parallel_flows <= 0 or profile.measurement_window_ms <= 0
                    or profile.purpose != run.purpose):
        issues.append(Issue("invalid-definition", run.run_id, "invalid or inconsistent traffic profile"))
    if instance is None or (instance.incarnation != run.application_incarnation
            or instance.owner_scenario_run_id != run.scenario_run_id):
        issues.append(Issue("ownership-conflict", run.run_id, "traffic application owner/incarnation mismatch"))
    if instance:
        app_profile, problems = resolved_pin(catalog, instance.profile_pin, "application")
        issues.extend(problems)
        if app_profile and (run.client_image_ref != app_profile.client_image_ref
                            or run.client_tool_version != app_profile.tool_version):
            issues.append(Issue("revision-conflict", run.run_id, "observed client image/tool version differs or is unknown"))
    if endpoint is None or (endpoint.endpoint_revision != run.endpoint_revision
            or endpoint.application_instance_id != run.application_instance_id
            or endpoint.application_incarnation != run.application_incarnation):
        issues.append(Issue("revision-conflict", run.run_id, "traffic endpoint revision/application mismatch"))
    if instance and instance.consumers is not None:
        consumers = [c for c in instance.consumers if c.run_id == run.run_id]
        if len(consumers) != 1 or consumers[0].scenario_run_id != run.scenario_run_id:
            issues.append(Issue("ownership-conflict", run.run_id, "exact instance consumer ownership missing"))
        elif ((run.state == "running" and consumers[0].state != "active")
              or (run.state == "pending" and consumers[0].state != "in-flight")
              or (run.state in ("completed", "failed") and consumers[0].state != "stopped")):
            issues.append(Issue("evidence-conflict", run.run_id, "traffic state and consumer state disagree"))
    matching = [s for s in scenarios if s.scenario_run_id == run.scenario_run_id and s.config_revision == city.config_revision]
    checked = validate_scenario_references(city, matching[0], catalog) if len(matching) == 1 else None
    if checked is None or not checked.valid or matching[0].scenario_revision != run.scenario_revision:
        issues.append(Issue("revision-conflict", run.run_id, "exact validated scenario/revision missing"))
    else:
        demands = [d for d in checked.normalized.scenario.demands if d.demand_id == run.demand_id]
        if (len(demands) != 1 or demands[0].ue_id != run.ue_id or demands[0].service_id != run.service_id
                or instance is not None and demands[0].application_profile_ref != instance.profile_pin.ref):
            issues.append(Issue("capability-mismatch", run.run_id, "traffic not bound to original UE/service/application demand"))
    sessions = [s for s in snapshot.sessions or () if s.key == run.session_key]
    session = sessions[0] if len(sessions) == 1 else None
    ue, problems = ue_issues(run.ue_id, snapshot, now)
    issues.extend(problems)
    if session is None or run.session_key.ue_id != run.ue_id:
        issues.append(Issue("evidence-unavailable", run.run_id, "exact UE/PDU generation unavailable"))
    else:
        issues.extend(session_issues(city, snapshot, session, ue, now))
        if (session.service_id, session.sst, (session.sd or "").upper(), session.dnn) != (
                run.service_id, run.sst, (run.sd or "").upper(), run.dnn):
            issues.append(Issue("capability-mismatch", run.run_id, "traffic slice/DNN differs from actual session"))
    flows = [f for f in snapshot.flows or () if f.flow_id == run.flow_id]
    if len(flows) != 1:
        issues.append(Issue("evidence-unavailable", run.run_id, "unique observed flow binding unavailable"))
    else:
        flow = flows[0]
        issues.extend(fact_issues(flow, snapshot, "flow:" + flow.flow_id, now))
        if (flow.session_key != run.session_key or flow.scenario_run_id != run.scenario_run_id
                or flow.application_instance_id != run.application_instance_id or flow.endpoint_id != run.endpoint_id
                or flow.endpoint_revision != run.endpoint_revision or flow.connection_epoch != run.connection_epoch):
            issues.append(Issue("revision-conflict", run.run_id, "flow/session/endpoint/connection epoch mismatch"))
    backend = None
    if endpoint:
        backends = [b for b in endpoint.backends or () if b.backend_id == run.observed_backend_id]
        backend = backends[0] if len(backends) == 1 else None
        ports = [p for p in endpoint.ports if p.name == run.port_name]
        if (len(ports) != 1 or profile is None or ports[0].protocol != profile.protocol
                or ports[0].purpose != run.purpose or ports[0].direction != profile.direction):
            issues.append(Issue("capability-mismatch", run.run_id, "traffic protocol/purpose/direction not authorized on endpoint port"))
        if backend and (not any(p.name == run.port_name for p in backend.ports)):
            issues.append(Issue("capability-mismatch", run.run_id, "selected backend does not expose requested port"))
    if backend is None:
        issues.append(Issue("evidence-unavailable", run.run_id, "actual selected backend unknown; no entry-as-backend inference"))
    proof = run.path_proof
    if proof is None:
        issues.append(Issue("evidence-unavailable", run.run_id, "UE data-plane and return path proof missing"))
    else:
        issues.extend(fact_issues(proof, snapshot, "application-path:" + run.run_id, now))
        if (session is None or proof.session_binding_digest != digest(session) or proof.flow_id != run.flow_id
                or proof.endpoint_revision != run.endpoint_revision or proof.connection_epoch != run.connection_epoch
                or proof.backend_id != run.observed_backend_id or not proof.ue_data_interface.strip()
                or proof.via_user_plane is not True or proof.return_path_verified is not True):
            issues.append(Issue("evidence-conflict", run.run_id, "path proof does not establish this UE/PDU/backend/epoch round trip"))
    measurements = run.measurements
    if measurements is None or len(measurements) != 2 or {m.side for m in measurements} != {"ue", "server"}:
        issues.append(Issue("evidence-unavailable", run.run_id, "exactly one UE and one server measurement required"))
    else:
        for measurement in measurements:
            issues.extend(fact_issues(measurement, snapshot, f"measurement:{run.run_id}:{measurement.side}", now))
            if (measurement.session_key != run.session_key or measurement.endpoint_revision != run.endpoint_revision
                    or measurement.connection_epoch != run.connection_epoch or measurement.backend_id != run.observed_backend_id
                    or measurement.purpose != run.purpose or measurement.bytes_observed is None
                    or measurement.bytes_observed <= 0):
                issues.append(Issue("evidence-unavailable", run.run_id, "positive observed bytes and exact dual-end session/backend/epoch required"))
    return issues, profile

from typing import Literal

from backend.onprem.domain.city.observations import (
    ApplicationInstance,
    ApplicationEndpoint,
    ApplicationTrafficRun,
)
from .capacity import read_capacity
from backend.onprem.domain.city.definitions import Value
from .evidence import Evidence
from backend.onprem.domain.city.startup import snapshot_identity_issues


class ApplicationVerdict(Value):
    object_ref: str
    status: Literal["qualified", "blocked"]
    issues: tuple[Issue, ...]
    workload_active_proven: bool = False


class ApplicationRuntime(Value):
    status: Literal["known", "partial", "unknown"]
    scope: str
    instances: tuple[ApplicationInstance, ...] | None
    endpoints: tuple[ApplicationEndpoint, ...] | None
    traffic_runs: tuple[ApplicationTrafficRun, ...] | None
    verdicts: tuple[ApplicationVerdict, ...]
    profile_pins: tuple[ProfilePin, ...]
    census_evidence: Evidence | None
    absence_proven: bool
    issues: tuple[Issue, ...]
    cleanup_evaluated: bool = False


def read_application_runtime(city, snapshot, catalog, scenarios, now, *, scenario_run_id=None, endpoint_id=None):
    scope = "scenario:" + scenario_run_id if scenario_run_id is not None else "endpoint:" + endpoint_id
    common = snapshot_identity_issues(city, snapshot, now)
    census = snapshot.application_census
    if census is None:
        common.append(Issue("evidence-unavailable", "$.applicationCensus", "application census missing; absence unproven"))
        return ApplicationRuntime("unknown", scope, None, None, None, (), (), None, False, tuple(common))
    common.extend(fact_issues(census, snapshot, "applications:" + city.definition.city_id, now))
    for name, values, key in (("instances", census.instances, lambda a: a.instance_id),
                              ("endpoints", census.endpoints, lambda e: e.endpoint_id),
                              ("trafficRuns", census.traffic_runs, lambda r: r.run_id)):
        if values is None:
            common.append(Issue("evidence-unavailable", "$.applicationCensus." + name, "census unknown; not an empty set"))
        elif len({key(v) for v in values}) != len(values):
            common.append(Issue("evidence-conflict", "$.applicationCensus." + name, "duplicate logical identity"))
    instances, endpoints, runs = census.instances or (), census.endpoints or (), census.traffic_runs or ()
    # Reuse the existing host/site ledger. No second application capacity pool.
    if instances or runs:
        resource_census = snapshot.resource_census
        try:
            record, admission = catalog.resolve(resource_census.accounting_policy_ref, "admission") if resource_census else (None, None)
        except (LookupError, ValueError):
            record, admission = None, None
        pin = ProfilePin(record.ref, record.version, record.digest, record.kind) if record else None
        capacity = read_capacity(city, snapshot, now, admission, pin)
        common.extend(capacity.issues)
        if capacity.host and (capacity.host.exceeded or any(s.balance and s.balance.exceeded for s in capacity.sites)):
            common.append(Issue("capacity-exceeded", "$.applicationCensus", "shared host/site committed capacity exceeded"))
    nf_ids = {n.instance_id for n in snapshot.nf_instances or ()}
    app_ids = {a.instance_id for a in instances}
    if nf_ids & app_ids:
        common.append(Issue("evidence-conflict", "$.applicationCensus", "application instance aliases an NF identity"))
    accounts = snapshot.resource_census.accounts if snapshot.resource_census else ()
    if census.instances is not None:
        for account in accounts:
            if account.category == "application" and account.state == "allocated" and account.instance_id not in app_ids:
                common.append(Issue("evidence-conflict", "$.resourceCensus", "allocated application absent from application census"))
    # Shared app/NF Pods are legal only with unique, explicit container allocation
    # subjects. A second owner/category cannot double charge a whole Pod.
    pod_consumers = {}
    for obj in tuple(snapshot.nf_instances or ()) + instances:
        for pod_uid in obj.pod_uids:
            pod_consumers.setdefault(pod_uid, []).append(obj)
    for pod_uid, consumers in pod_consumers.items():
        if len(consumers) > 1:
            for obj in consumers:
                matched = [a for a in accounts if a.instance_id == obj.instance_id]
                prefix = "container:" + pod_uid + ":"
                if (len(matched) != 1 or len(obj.pod_uids) != 1 or not matched[0].subject_ref
                        or not matched[0].subject_ref.startswith(prefix) or not matched[0].subject_ref[len(prefix):].strip()):
                    common.append(Issue("unsupported-accounting", obj.instance_id, "shared app/NF Pod needs distinct container accounting subjects"))
    by_app, by_endpoint, profiles, pins = {}, {}, {}, []
    for instance in instances:
        issues, profile, profile_pins = instance_issues(instance, city, snapshot, catalog, now)
        if profile:
            profiles[instance.instance_id] = profile
        pins.extend(profile_pins)
        parallel = 0
        for consumer in instance.consumers or ():
            matches = [r for r in runs if r.run_id == consumer.run_id and r.application_instance_id == instance.instance_id]
            if len(matches) != 1 or matches[0].scenario_run_id != consumer.scenario_run_id:
                issues.append(Issue("ownership-conflict", instance.instance_id, "consumer run missing/foreign in complete census"))
                continue
            traffic, problems = resolved_pin(catalog, matches[0].traffic_profile_pin, "traffic")
            if consumer.state in ("active", "in-flight"):
                issues.extend(problems)
                if traffic:
                    parallel += traffic.parallel_flows
        if profile and (parallel > profile.max_concurrent_flows_per_instance
                        or instance.available_flows is not None and parallel + instance.available_flows > profile.max_concurrent_flows_per_instance):
            issues.append(Issue("capacity-exceeded", instance.instance_id, "parallel flow reservations exceed pinned concurrency/headroom"))
        by_app[instance.instance_id] = issues
    for endpoint in endpoints:
        by_endpoint[endpoint.endpoint_id] = (endpoint_issues(endpoint, instances, profiles, snapshot, now)
                                             + by_app.get(endpoint.application_instance_id, []))
    by_run = {}
    for run in runs:
        apps = [a for a in instances if a.instance_id == run.application_instance_id]
        eps = [e for e in endpoints if e.endpoint_id == run.endpoint_id]
        issues, _ = traffic_issues(run, city, snapshot, catalog, scenarios,
                                   apps[0] if len(apps) == 1 else None, eps[0] if len(eps) == 1 else None, now)
        by_run[run.run_id] = issues + by_app.get(run.application_instance_id, []) + by_endpoint.get(run.endpoint_id, [])
        pins.append(run.traffic_profile_pin)
    if scenario_run_id is not None:
        selected_apps = {a.instance_id for a in instances if a.owner_scenario_run_id == scenario_run_id
                         or any(c.scenario_run_id == scenario_run_id for c in a.consumers or ())}
        selected_endpoints = {e.endpoint_id for e in endpoints if e.application_instance_id in selected_apps}
        selected_runs = {r.run_id for r in runs if r.scenario_run_id == scenario_run_id}
    else:
        selected_endpoints = {endpoint_id}
        selected_apps = {e.application_instance_id for e in endpoints if e.endpoint_id == endpoint_id}
        selected_runs = {r.run_id for r in runs if r.endpoint_id == endpoint_id}
    # Validate the whole census before narrowing: cross-scenario sharing and orphan
    # accounts remain visible, even if the offending object is outside query scope.
    all_issues = list(dict.fromkeys(common + [i for rows in (by_app, by_endpoint, by_run)
                                             for issues in rows.values() for i in issues]))
    verdicts = [ApplicationVerdict(a.instance_id, "blocked" if common + by_app[a.instance_id] else "qualified",
                tuple(common + by_app[a.instance_id])) for a in instances if a.instance_id in selected_apps]
    verdicts += [ApplicationVerdict(e.endpoint_id, "blocked" if common + by_endpoint[e.endpoint_id] else "qualified",
                tuple(common + by_endpoint[e.endpoint_id])) for e in endpoints if e.endpoint_id in selected_endpoints]
    verdicts += [ApplicationVerdict(r.run_id, "blocked" if common + by_run[r.run_id] else "qualified",
                tuple(common + by_run[r.run_id]), not common and not by_run[r.run_id] and r.purpose == "workload"
                and r.state == "running") for r in runs if r.run_id in selected_runs]
    selected_instances = tuple(a for a in instances if a.instance_id in selected_apps) if census.instances is not None else None
    selected_eps = tuple(e for e in endpoints if e.endpoint_id in selected_endpoints) if census.endpoints is not None else None
    selected_traffic = tuple(r for r in runs if r.run_id in selected_runs) if census.traffic_runs is not None else None
    absent = not all_issues and not selected_instances and not selected_eps and not selected_traffic
    status = "known" if not all_issues else "partial" if instances or endpoints or runs else "unknown"
    return ApplicationRuntime(status, scope, selected_instances, selected_eps, selected_traffic, tuple(verdicts),
                              tuple(sorted(set(pins), key=lambda p: (p.kind, p.ref))), census.evidence, absent, tuple(all_issues))
