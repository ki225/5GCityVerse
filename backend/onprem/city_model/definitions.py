"""Immutable declaration types; none of these objects asserts deployment."""
from typing import Literal

import msgspec


class Value(msgspec.Struct, frozen=True, forbid_unknown_fields=True, rename="camel"):
    """Closed wire contracts with deeply immutable collection fields."""


class Position(Value):
    x: float
    y: float


class Bounds(Value):
    x_min: float
    x_max: float
    y_min: float
    y_max: float


class Coordinates(Value):
    system: Literal["local-cartesian"]
    unit: Literal["m"]
    bounds: Bounds
    display_bounds: Literal["same-as-city-bounds"]


class Deployment(Value):
    mode: Literal["single-host-ubuntu"]
    host_ref: str


class ResourceAllocation(Value):
    mode: Literal["shared-host-with-site-caps"]
    reserve_for_empty_sites: bool
    site_caps_mutable_by_ai: bool


class UePopulation(Value):
    count: int
    identity_profile_ref: str
    registration: Literal["all-on-bootstrap"]
    position_source: Literal["scenario"]
    pdu_session_creation: Literal["on-scenario-demand"]
    application_traffic: Literal["off-until-scenario"]


class Facility(Value):
    id: str
    kind: Literal["central", "distributed", "edge", "gnb"]
    position: Position
    capacity_profile_ref: str | None = None
    allowed_nf_profile_ref: str | None = None


class Bootstrap(Value):
    central_site_id: str
    core_profile_ref: str
    upf_count: Literal[1]
    gnb_id: str
    ran_implementation: Literal["free-ran"]
    # fixed-logical-association: every UE registers on gnb_id.
    # nearest-deployed-gnb: each UE registers on the deployed gNB nearest to its
    # identity bootstrapPosition (city_model.access.assignment).
    access_mode: Literal["fixed-logical-association", "nearest-deployed-gnb"]
    check_virtual_geographic_coverage: bool
    on_partial_failure: Literal["retain-and-resume-incomplete"]


class ScenarioStartup(Value):
    strategy: Literal["reuse-qualified-connection-first"]
    on_no_reusable_connection: Literal["greedy"]
    candidate_scope: Literal["deployed-and-service-ready"]
    distance_metric: Literal["euclidean-2d"]
    gnb_distance_from: Literal["ue"]
    upf_distance_from: Literal["selected-gnb"]
    tie_break: Literal["stable-id"]
    fallback: Literal["next-eligible-candidate"]
    allow_partial_startup: bool
    zero_traffic_startup_failure: Literal["wait-for-user"]
    provision_nf_or_ran: bool
    ai_adjustment: Literal["after-traffic-observed"]


class ScenarioLifecycle(Value):
    end_triggers: tuple[Literal["manual-end", "manual-submit-next-scenario"], ...]
    user_action_gate: Literal["ai-iteration-stopped"]
    automatic_end: bool
    emergency_abort: Literal["manual-before-gate-allowed"]


class ScenarioHandoff(Value):
    network_state: Literal["continue-observed-state"]
    retain_valid_registration: bool
    session_reuse: Literal["revalidate-against-next-demand"]
    application_order: Literal["stop-save-cleanup-then-prepare-next"]
    application_traffic_gap_allowed: bool


class AiIteration(Value):
    max_decision_rounds: Literal[5]
    stop_on_explicit_no_op: bool
    sequencing: Literal["decide-apply-verify-observe"]
    on_execution_failure_or_unknown: Literal["pause-for-manual-retry"]
    retry_consumes_decision_round: bool


class ApplicationServices(Value):
    preparation: Literal["on-scenario-demand"]
    placement: Literal["central-only"]
    instance_sharing: Literal["scenario-run-exclusive"]
    cleanup_on_manual_end: Literal["automatic-after-results-saved"]
    profile_catalog_ref: str


class CityDefinition(Value):
    api_version: Literal["cityverse.example/city-v1-draft"]
    city_id: str
    coordinates: Coordinates
    deployment: Deployment
    resource_allocation: ResourceAllocation
    ues: UePopulation
    service_catalog_ref: str
    scenario_startup: ScenarioStartup
    scenario_lifecycle: ScenarioLifecycle
    scenario_handoff: ScenarioHandoff
    ai_iteration: AiIteration
    application_services: ApplicationServices
    facilities: tuple[Facility, ...]
    connectivity_profile_ref: str
    bootstrap: Bootstrap


class Issue(Value):
    code: str
    field_path: str
    reason: str
    evidence_refs: tuple[str, ...] = ()


class Resources(Value):
    cpu_millicores: int
    memory_bytes: int

    def plus(self, other: "Resources") -> "Resources":
        return Resources(self.cpu_millicores + other.cpu_millicores,
                         self.memory_bytes + other.memory_bytes)

    def times(self, count: int) -> "Resources":
        return Resources(self.cpu_millicores * count, self.memory_bytes * count)

    def fits(self, cap: "Resources") -> bool:
        return self.cpu_millicores <= cap.cpu_millicores and self.memory_bytes <= cap.memory_bytes
