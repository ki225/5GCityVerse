"""Define the immutable application and infrastructure observations in a city snapshot."""
from typing import Literal

from backend.onprem.domain.city.profiles import ApplicationPort
from .definitions import Resources, Value
from .evidence import Evidence
from backend.onprem.domain.city.definitions import SessionKey
from .validation import ProfilePin


class ApplicationConsumer(Value):
    run_id: str
    scenario_run_id: str
    state: Literal["active", "in-flight", "stopped", "unknown"]
    evidence: Evidence


class ApplicationInstance(Value):
    instance_id: str
    profile_pin: ProfilePin
    server_image_ref: str | None
    tool_version: str | None
    management: Literal["managed", "referenced"]
    owner_ref: str | None
    owner_scenario_run_id: str
    site_ref: str | None
    host_ref: str | None
    incarnation: str
    pod_uids: tuple[str, ...]
    accounting_owner_id: str | None
    resources: Resources | None
    readiness: Literal["ready", "not-ready", "unknown"]
    health: Literal["healthy", "unhealthy", "unknown"]
    admission: Literal["accepting", "draining", "closed", "unknown"]
    available_flows: int | None
    consumers: tuple[ApplicationConsumer, ...] | None
    evidence: Evidence


class EndpointBackend(Value):
    backend_id: str
    application_instance_id: str
    application_incarnation: str
    address: str
    ports: tuple[ApplicationPort, ...]
    evidence: Evidence


class ApplicationEndpoint(Value):
    endpoint_id: str
    endpoint_revision: str
    application_instance_id: str
    application_incarnation: str
    entry_kind: Literal["ip", "fqdn"]
    entry_address: str
    service_ref: str | None
    ports: tuple[ApplicationPort, ...]
    resolved_addresses: tuple[str, ...] | None
    resolution_evidence: Evidence | None
    backends: tuple[EndpointBackend, ...] | None
    reachable: bool | None
    evidence: Evidence


class ApplicationPathProof(Value):
    session_binding_digest: str
    flow_id: str
    endpoint_revision: str
    connection_epoch: str
    backend_id: str
    ue_data_interface: str
    via_user_plane: bool | None
    return_path_verified: bool | None
    evidence: Evidence


class TrafficMeasurement(Value):
    side: Literal["ue", "server"]
    purpose: Literal["workload", "probe", "estimated", "signalling"]
    session_key: SessionKey
    endpoint_revision: str
    connection_epoch: str
    backend_id: str
    bytes_observed: int | None
    evidence: Evidence


class ApplicationTrafficRun(Value):
    run_id: str
    scenario_run_id: str
    scenario_revision: str
    demand_id: str
    ue_id: str
    session_key: SessionKey
    service_id: str
    sst: int
    sd: str | None
    dnn: str
    flow_id: str
    application_instance_id: str
    application_incarnation: str
    endpoint_id: str
    endpoint_revision: str
    connection_epoch: str
    observed_backend_id: str | None
    port_name: str
    traffic_profile_pin: ProfilePin
    client_image_ref: str | None
    client_tool_version: str | None
    purpose: Literal["workload", "probe"]
    state: Literal["pending", "running", "completed", "stopping", "failed", "unknown"]
    path_proof: ApplicationPathProof | None
    measurements: tuple[TrafficMeasurement, ...] | None
    evidence: Evidence


class ApplicationCensus(Value):
    instances: tuple[ApplicationInstance, ...] | None
    endpoints: tuple[ApplicationEndpoint, ...] | None
    traffic_runs: tuple[ApplicationTrafficRun, ...] | None
    evidence: Evidence

import re

from backend.onprem.domain.city.definitions import Issue


def authority_revision(value: str) -> int:
    """Canonical wire decimal only; never interpret a city snapshot revision.

    The wire uses a string to preserve integer precision across JSON clients.
    The existing SQLite authority port retains its strict int contract.
    """
    if type(value) is not str or re.fullmatch(r"0|[1-9][0-9]{0,18}", value) is None:
        raise ValueError("canonical decimal authority revision string required")
    revision = int(value)
    if revision > 2**63 - 1:
        raise ValueError("authority revision exceeds SQLite integer range")
    return revision


class LifecycleAuthorityPin(Value):
    city_id: str
    config_revision: str
    config_digest: str
    snapshot_revision: str
    scenario_run_id: str
    authority_revision: str
    receipt_ref: str
    receipt_digest: str
    evidence: Evidence


class ScenarioLifecycleRead(Value):
    status: Literal["known", "unknown"]
    scenario_run_id: str
    authority_revision: str
    receipt_ref: str
    receipt_digest: str
    receipt: object
    evidence: Evidence
    receipt_is_current: bool
    user_action_eligible: bool | None
    # A historical gate is a control fact, never execution authorization.
    execution_authorized: bool
    executor_availability: Literal["not-observed"]
    issues: tuple[Issue, ...]



class SessionReuseQualification(Value):
    scenario_run_id: str
    scenario_revision: str
    demand_id: str
    session_key: SessionKey
    binding_digest: str
    demand_digest: str
    compatible: bool | None
    service_available: bool | None
    evidence: Evidence


class AccessQualification(Value):
    ue_id: str
    gnb_instance_id: str
    gnb_incarnation: str
    service_ids: tuple[str, ...]
    allowed: bool | None
    evidence: Evidence


class AccessTransitionSupport(Value):
    ue_id: str
    from_gnb_instance_id: str
    to_gnb_instance_id: str
    from_incarnation: str
    to_incarnation: str
    supported: bool | None
    preserves_sessions: bool | None
    mechanism_ref: str | None
    evidence: Evidence


class DemandStartupObservation(Value):
    scenario_run_id: str
    scenario_revision: str
    ue_id: str
    demand_id: str
    status: Literal["success", "failed", "pending", "unknown"]
    stage: str
    reason: str
    session_key: SessionKey | None
    path_verified: bool | None
    evidence: Evidence


class WorkloadObservation(Value):
    scenario_run_id: str
    scenario_revision: str
    ue_id: str
    demand_id: str
    run_id: str
    purpose: Literal["workload", "probe", "estimated", "signalling"]
    active: bool | None
    bytes_observed: int | None
    session_key: SessionKey | None
    path_verified: bool | None
    flow_id: str
    connection_epoch: str
    evidence: Evidence


class StartupCensus(Value):
    scenario_run_id: str
    scenario_revision: str
    scenario_digest: str
    demands: tuple[DemandStartupObservation, ...]
    workloads: tuple[WorkloadObservation, ...]
    evidence: Evidence

from datetime import datetime
import math

from backend.onprem.domain.city.definitions import Position
from backend.onprem.domain.city.candidate_facts import ResourceCensus
from .candidate_facts import (ConnectivityFact, NfCapability, PfcpAssociation,
                              ProvisioningQualification)
from backend.onprem.domain.city.validation import additional_fact_issues


class InstanceState(Value):
    deployment: Literal["not-deployed", "deploying", "running", "terminating", "failed", "unknown"]
    readiness: Literal["ready", "not-ready", "unknown"]
    health: Literal["healthy", "unhealthy", "unknown"]
    admission: Literal["accepting", "draining", "closed", "unknown"]
    capacity: Literal["available", "near-limit", "exhausted", "unknown"]


class NfInstance(Value):
    instance_id: str
    nf_type: str
    definition_ref: str
    site_ref: str
    host_ref: str
    native_identity: str | None
    pod_uids: tuple[str, ...]
    incarnation: str
    resources: Resources | None
    state: InstanceState
    evidence: Evidence


class GnbInstance(Value):
    instance_id: str
    gnb_id: str
    host_ref: str
    native_identity: str | None
    incarnation: str
    state: InstanceState
    evidence: Evidence
    pod_uids: tuple[str, ...] = ()


class NgapAssociation(Value):
    """Observed NGAP SCTP transport, not proof of successful NG Setup."""
    gnb_instance_id: str
    amf_instance_id: str
    gnb_incarnation: str
    amf_incarnation: str
    gnb_pod_uid: str
    amf_pod_uid: str
    gnb_address: str
    amf_address: str
    gnb_port: int
    amf_port: int
    evidence: Evidence
    ng_setup_state: Literal['unknown'] = 'unknown'
    basis: Literal['reciprocal-n2-sctp'] = 'reciprocal-n2-sctp'


class UeObservation(Value):
    ue_id: str
    position: Position | None
    position_source: str | None
    registration: Literal["registered", "deregistered", "unknown"]
    cm_state: Literal["idle", "connected", "unknown"]
    serving_gnb_instance_id: str | None
    evidence: Evidence


class UpfHop(Value):
    instance_id: str
    incarnation: str
    role: str
    ingress_interface: str
    egress_interface: str


class SessionObservation(Value):
    key: SessionKey
    service_id: str
    sst: int
    sd: str | None
    dnn: str
    smf_instance_id: str
    smf_incarnation: str
    serving_gnb_instance_id: str
    upf_path: tuple[UpfHop, ...]
    ue_ip: str | None
    evidence: Evidence
    state: Literal["active", "inactive", "unknown"] = "unknown"


class FlowBinding(Value):
    flow_id: str
    session_key: SessionKey
    scenario_run_id: str
    application_instance_id: str
    endpoint_id: str
    endpoint_revision: str
    connection_epoch: str
    evidence: Evidence


class DelayObservation(Value):
    from_id: str
    to_id: str
    interface: str
    kind: Literal["declared", "applied", "measured"]
    delay_ms: float | None
    evidence: Evidence


class HostObservation(Value):
    host_id: str
    failure_domain: str
    allocatable: Resources | None
    allocated: Resources | None
    pending: Resources | None
    system_reserve: Resources | None
    accounting_policy_ref: str | None
    evidence: Evidence


class CollectionReceipt(Value, omit_defaults=True):
    """A bounded native capture, not an assertion of cross-NF atomicity.

    source_revision belongs to the producer; it must not be replaced by the
    enclosing snapshot revision. Payloads are sanitized provenance, not secrets.
    """
    source: str
    source_revision: str
    scope: str
    observed_at: datetime
    valid_until: datetime | None
    completeness: Literal["complete", "partial", "missing", "conflicting"]
    evidence_refs: tuple[str, ...]
    payload_json: str
    source_cut_digest: str | None = None


def current_receipt_problem(receipt: CollectionReceipt, now: datetime) -> str | None:
    """A digest/None wire record cannot mint the live collector scope."""
    from .evidence import _CURRENT_CAPTURE
    active = _CURRENT_CAPTURE.get()
    if active is None:
        return 'current-capture-required'
    capture, run_identity = active
    capture._assert_live(run_identity=run_identity)
    if (type(receipt) is not CollectionReceipt or receipt.valid_until is not None
            or receipt not in capture.snapshot.collection_receipts
            or receipt.source_cut_digest != capture.source_cut_digest
            or receipt.completeness != 'complete' or not receipt.evidence_refs
            or not receipt.payload_json or receipt.observed_at.tzinfo is None
            or receipt.observed_at > now):
        return 'current-receipt-cut-mismatch'
    return None


class ScenarioDefinitionPin(Value):
    city_id: str
    config_revision: str
    snapshot_revision: str
    scenario_run_id: str
    scenario_revision: str
    scenario_digest: str


class CitySnapshot(Value):
    city_id: str
    config_revision: str
    snapshot_revision: str
    scope: str
    evidence: Evidence
    host: HostObservation | None = None
    nf_instances: tuple[NfInstance, ...] | None = None
    gnb_instances: tuple[GnbInstance, ...] | None = None
    ngap_associations: tuple[NgapAssociation, ...] | None = None
    ues: tuple[UeObservation, ...] | None = None
    sessions: tuple[SessionObservation, ...] | None = None
    flows: tuple[FlowBinding, ...] | None = None
    delays: tuple[DelayObservation, ...] | None = None
    resource_census: ResourceCensus | None = None
    nf_capabilities: tuple[NfCapability, ...] | None = None
    pfcp_associations: tuple[PfcpAssociation, ...] | None = None
    connectivity: tuple[ConnectivityFact, ...] | None = None
    provisioning: tuple[ProvisioningQualification, ...] | None = None
    reuse_qualifications: tuple[SessionReuseQualification, ...] | None = None
    access_qualifications: tuple[AccessQualification, ...] | None = None
    access_transitions: tuple[AccessTransitionSupport, ...] | None = None
    startup_censuses: tuple[StartupCensus, ...] | None = None
    application_census: ApplicationCensus | None = None
    lifecycle_authority_pins: tuple[LifecycleAuthorityPin, ...] | None = None
    scenario_definition_pins: tuple[ScenarioDefinitionPin, ...] | None = None
    collection_receipts: tuple[CollectionReceipt, ...] = ()
    collection_issues: tuple[Issue, ...] = ()


class Response(Value):
    schema_version: str
    city_id: str
    config_revision: str
    snapshot_revision: str
    scope: str
    data: object
    issues: tuple[Issue, ...]


class ServiceBindings(Value):
    ue_id: str
    ue: UeObservation | None
    sessions: tuple[SessionObservation, ...] | None
    flows: tuple[FlowBinding, ...] | None
    absence_proven: bool


def _object_scope(item: object) -> str:
    """Documented exact scopes, in addition to a complete enclosing city census."""
    if isinstance(item, NfInstance):
        return "nf:" + item.instance_id
    if isinstance(item, GnbInstance):
        return "gnb:" + item.instance_id
    if isinstance(item, UeObservation):
        return "ue:" + item.ue_id
    if isinstance(item, SessionObservation):
        key = item.key
        return f"session:{key.ue_id}:{key.pdu_session_id}:{key.generation}"
    if isinstance(item, FlowBinding):
        return "flow:" + item.flow_id
    if isinstance(item, DelayObservation):
        return f"delay:{item.from_id}:{item.to_id}:{item.interface}:{item.kind}"
    raise TypeError("unsupported observation scope")


def _scope_matches(item: object, snapshot: CitySnapshot) -> bool:
    # City-wide evidence is valid only when it actually covers this entire city.
    # An unrelated UE or link scope must never certify this object's facts.
    return (item.evidence.scope == _object_scope(item)
            or (item.evidence.scope == "city" and snapshot.scope == "city"
                and snapshot.evidence.completeness == "complete"))


def snapshot_issues(snapshot: CitySnapshot, now: datetime) -> tuple[Issue, ...]:
    """Invalid relationships block consumers; missing facts stay null, not zero."""
    issues = list(snapshot.collection_issues)
    for receipt in snapshot.collection_receipts:
        proof = Evidence(receipt.source, receipt.observed_at, receipt.valid_until,
                         receipt.source_revision, receipt.scope, receipt.completeness,
                         receipt.evidence_refs)
        current_problem = current_receipt_problem(receipt, now) if receipt.valid_until is None else None
        if ((current_problem is not None if receipt.valid_until is None else proof.freshness(now) != "fresh")
                or receipt.completeness != "complete"):
            issues.append(Issue("evidence-unavailable", "$.collectionReceipts",
                                "native capture incomplete or expired", receipt.evidence_refs))
    freshness = snapshot.evidence.freshness(now)
    if freshness != "fresh" or snapshot.evidence.completeness != "complete":
        issues.append(Issue("evidence-unavailable" if freshness != "stale" else "evidence-stale",
                            "$.evidence", f"{freshness}/{snapshot.evidence.completeness}", snapshot.evidence.evidence_refs))
    if snapshot.evidence.revision != snapshot.snapshot_revision or snapshot.evidence.scope != snapshot.scope:
        issues.append(Issue("revision-conflict", "$.evidence", "snapshot evidence revision/scope mismatch"))
    if snapshot.host is None:
        issues.append(Issue("evidence-unavailable", "$.host", "physical host facts missing"))
    else:
        host = snapshot.host
        if (host.evidence.freshness(now) != "fresh" or host.evidence.completeness != "complete"
                or host.evidence.scope != "host:" + host.host_id
                or host.evidence.revision != snapshot.snapshot_revision or not host.failure_domain):
            issues.append(Issue("evidence-unavailable", "$.host", "fresh scoped host/failure-domain evidence required"))
        if any(v is None for v in (host.allocatable, host.allocated, host.pending, host.system_reserve)):
            issues.append(Issue("evidence-unavailable", "$.host", "capacity accounting incomplete"))
        elif any(v.cpu_millicores < 0 or v.memory_bytes < 0
                 for v in (host.allocatable, host.allocated, host.pending, host.system_reserve)):
            issues.append(Issue("evidence-conflict", "$.host", "negative resource accounting"))
    for field in ("nf_instances", "gnb_instances", "ues", "sessions", "flows"):
        objects = getattr(snapshot, field)
        if objects is None:
            issues.append(Issue("evidence-unavailable", "$." + field, "census not supplied; absence unproven"))
            continue
        keys = []
        for item in objects:
            keys.append(item.key if isinstance(item, SessionObservation) else
                        item.ue_id if isinstance(item, UeObservation) else
                        item.flow_id if isinstance(item, FlowBinding) else item.instance_id)
            status = item.evidence.freshness(now)
            if not _scope_matches(item, snapshot):
                issues.append(Issue("evidence-conflict", "$." + field, "object evidence scope mismatch"))
            if item.evidence.revision != snapshot.snapshot_revision:
                issues.append(Issue("revision-conflict", "$." + field, "object evidence from another snapshot"))
            if status != "fresh" or item.evidence.completeness != "complete":
                issues.append(Issue("evidence-stale" if status == "stale" else "evidence-unavailable",
                                    "$." + field, status + "/" + item.evidence.completeness, item.evidence.evidence_refs))
        if len(set(keys)) != len(keys):
            issues.append(Issue("evidence-conflict", "$." + field, "duplicate stable identity in snapshot"))
    for nf in snapshot.nf_instances or ():
        if any(not value.strip() for value in (nf.instance_id, nf.nf_type, nf.definition_ref,
                                              nf.site_ref, nf.host_ref, nf.incarnation)):
            issues.append(Issue("evidence-conflict", "$.nfInstances", "empty NF identity or placement reference"))
        if nf.resources is not None and (nf.resources.cpu_millicores < 0 or nf.resources.memory_bytes < 0):
            issues.append(Issue("evidence-conflict", "$.nfInstances.resources", "negative NF resource amounts"))
        if len(set(nf.pod_uids)) != len(nf.pod_uids) or any(not uid.strip() for uid in nf.pod_uids):
            issues.append(Issue("evidence-conflict", "$.nfInstances.podUids", "invalid or duplicate Pod incarnation references"))
    for gnb in snapshot.gnb_instances or ():
        if len(set(gnb.pod_uids)) != len(gnb.pod_uids) or any(not uid.strip() for uid in gnb.pod_uids):
            issues.append(Issue("evidence-conflict", "$.gnbInstances.podUids", "invalid or duplicate RAN Pod identities"))
        if any(not value.strip() for value in (gnb.instance_id, gnb.gnb_id, gnb.host_ref, gnb.incarnation)):
            issues.append(Issue("evidence-conflict", "$.gnbInstances", "empty RAN identity/reference"))
    nf_by_id = {n.instance_id: n for n in snapshot.nf_instances or ()}
    gnb_ids = {n.instance_id for n in snapshot.gnb_instances or ()}
    ue_ids = {u.ue_id for u in snapshot.ues or ()}
    sessions = {s.key for s in snapshot.sessions or ()}
    for ue in snapshot.ues or ():
        if not ue.ue_id.strip():
            issues.append(Issue("evidence-conflict", "$.ues", "empty UE identity"))
        if ue.serving_gnb_instance_id is not None and ue.serving_gnb_instance_id not in gnb_ids:
            issues.append(Issue("evidence-conflict", "$.ues", "serving gNB relationship unresolved"))
        if ue.position is not None and (not math.isfinite(ue.position.x) or not math.isfinite(ue.position.y)
                                       or not ue.position_source):
            issues.append(Issue("evidence-conflict", "$.ues", "invalid observed position or missing position source"))
    for session in snapshot.sessions or ():
        smf = nf_by_id.get(session.smf_instance_id)
        valid = (session.key.ue_id in ue_ids and 1 <= session.key.pdu_session_id <= 255
                 and bool(session.key.generation) and session.serving_gnb_instance_id in gnb_ids
                 and smf is not None and smf.nf_type == "SMF" and smf.incarnation == session.smf_incarnation)
        valid = (valid and bool(session.service_id.strip()) and bool(session.dnn.strip())
                 and 0 <= session.sst <= 255
                 and (session.sd is None or re.fullmatch("[0-9A-Fa-f]{6}", session.sd) is not None))
        for hop in session.upf_path:
            upf = nf_by_id.get(hop.instance_id)
            valid = (valid and upf is not None and upf.nf_type == "UPF" and upf.incarnation == hop.incarnation
                     and bool(hop.role.strip()) and bool(hop.ingress_interface.strip()) and bool(hop.egress_interface.strip()))
        if not valid or not session.upf_path:
            issues.append(Issue("evidence-conflict", "$.sessions", "unresolved or mismatched session relationship/incarnation"))
    for flow in snapshot.flows or ():
        if flow.session_key not in sessions or any(not value.strip() for value in (
                flow.flow_id, flow.scenario_run_id, flow.application_instance_id,
                flow.endpoint_id, flow.endpoint_revision, flow.connection_epoch)):
            issues.append(Issue("evidence-conflict", "$.flows", "session generation reference unresolved"))
    if snapshot.host:
        for instance in (snapshot.nf_instances or ()) + (snapshot.gnb_instances or ()):
            if instance.host_ref != snapshot.host.host_id:
                issues.append(Issue("evidence-conflict", "$.instances", "single-host scope mismatch"))
    for delay in snapshot.delays or ():
        if not _scope_matches(delay, snapshot) or any(not value.strip() for value in (
                delay.from_id, delay.to_id, delay.interface)):
            issues.append(Issue("evidence-conflict", "$.delays", "delay evidence scope or endpoint/interface invalid"))
        if (delay.delay_ms is None or not math.isfinite(delay.delay_ms) or delay.delay_ms < 0
                or delay.evidence.freshness(now) != "fresh" or delay.evidence.completeness != "complete"
                or delay.evidence.revision != snapshot.snapshot_revision):
            issues.append(Issue("evidence-unavailable", "$.delays", "missing, invalid or stale delay evidence"))
    return tuple(issues) + additional_fact_issues(snapshot, now)
