"""Scenario references and requested demands, separate from runtime bindings."""
import math
import re

import msgspec

from .definitions import Issue, Position, Value
from backend.onprem.domain.city.profiles import ProfileCatalog
from backend.onprem.core.struct_digest import digest
from .validation import ProfilePin, ValidatedCity, position_issues


class ScenarioUe(Value, omit_defaults=True):
    ue_id: str
    position: Position
    # A demand override replaces position. Retain the commissioned layout for
    # fixed access assignment, even when the operator chose the very same point.
    layout_position: Position | None = None

    def public_position(self):
        return {"position": {"x": self.position.x, "y": self.position.y},
                "positionSource": "demand" if self.layout_position is not None else "bootstrap"}


class QosDemand(Value):
    max_latency_ms: float | None
    min_throughput_bps: int | None
    five_qi: int | None


class ServiceDemand(Value):
    demand_id: str
    ue_id: str
    service_id: str
    application_profile_ref: str
    required_capabilities: tuple[str, ...]
    traffic_bps: int
    qos: QosDemand


class ScenarioDefinition(Value):
    scenario_run_id: str
    scenario_revision: str
    config_revision: str
    participants: tuple[ScenarioUe, ...]
    demands: tuple[ServiceDemand, ...]
    startup_policy_ref: str


class ValidatedScenario(Value):
    scenario: ScenarioDefinition
    scenario_digest: str
    application_pins: tuple[ProfilePin, ...]
    startup_policy_pin: ProfilePin
    admission_policy_pin: ProfilePin


class ScenarioValidationResult(Value):
    valid: bool
    normalized: ValidatedScenario | None
    errors: tuple[Issue, ...]
    warnings: tuple[Issue, ...] = ()


def validate_scenario_references(city: ValidatedCity, raw: object,
                                  profiles: ProfileCatalog) -> ScenarioValidationResult:
    try:
        scenario = msgspec.convert(msgspec.to_builtins(raw), type=ScenarioDefinition, strict=True)
    except (msgspec.ValidationError, ValueError, TypeError) as exc:
        return ScenarioValidationResult(False, None, (Issue("invalid-definition", "$.scenario", str(exc)),))
    issues = []

    def error(path, reason, code="invalid-definition"):
        issues.append(Issue(code, path, reason))

    if scenario.config_revision != city.config_revision:
        error("$.configRevision", "scenario references another city revision", "revision-conflict")
    if not scenario.scenario_run_id.strip() or not scenario.scenario_revision.strip() or not scenario.startup_policy_ref.strip():
        error("$.scenario", "run/revision and explicit startup policy reference are required")
    roster = city.profile(city.definition.ues.identity_profile_ref, "identity")
    identities = {ue.ue_id: ue for ue in roster.identities}
    participant_ids = [u.ue_id for u in scenario.participants]
    demand_ids = [d.demand_id for d in scenario.demands]
    if len(set(participant_ids)) != len(participant_ids) or any(not value.strip() for value in participant_ids):
        error("$.participants", "UE participants must be nonempty unique roster identities")
    if len(set(demand_ids)) != len(demand_ids) or any(not value.strip() for value in demand_ids):
        error("$.demands", "demand IDs must be nonempty and unique within the scenario")
    for index, participant in enumerate(scenario.participants):
        if participant.ue_id not in identities:
            error(f"$.participants[{index}].ueId", "UE outside configured roster", "unresolved-reference")
        issues.extend(position_issues(participant.position, city.definition, f"$.participants[{index}].position"))
        if participant.layout_position is not None:
            issues.extend(position_issues(participant.layout_position, city.definition, f"$.participants[{index}].layoutPosition"))
    service_ids = {s.id for s in city.profile(city.definition.service_catalog_ref, "services").services}
    app_ids = set(city.profile(city.definition.application_services.profile_catalog_ref, "applications").profile_ids)
    pins = {}
    startup_pin = admission_pin = None
    try:
        record, policy = profiles.resolve(scenario.startup_policy_ref, "startup")
        startup_pin = ProfilePin(record.ref, record.version, record.digest, record.kind)
        if policy.max_attempts_per_demand <= 0 or policy.attempt_timeout_ms <= 0 or not policy.smf_instance_id.strip():
            error("$.startupPolicyRef", "explicit positive attempt limit/timeout and SMF identity required")
        record, _ = profiles.resolve(policy.admission_profile_ref, "admission")
        admission_pin = ProfilePin(record.ref, record.version, record.digest, record.kind)
    except (LookupError, ValueError) as exc:
        error("$.startupPolicyRef", str(exc), "unresolved-reference")
    for index, demand in enumerate(scenario.demands):
        path = f"$.demands[{index}]"
        if demand.ue_id not in participant_ids:
            error(path + ".ueId", "demand UE is not a scenario participant", "unresolved-reference")
        identity = identities.get(demand.ue_id)
        if demand.service_id not in service_ids or identity is None or demand.service_id not in identity.service_ids:
            error(path + ".serviceId", "service not declared or not entitled for this UE", "unauthorized-service")
        if demand.traffic_bps < 0:
            error(path + ".trafficBps", "traffic demand must be nonnegative integer bps")
        qos = demand.qos
        if (qos.max_latency_ms is not None and (not math.isfinite(qos.max_latency_ms) or qos.max_latency_ms < 0)
                or qos.min_throughput_bps is not None and qos.min_throughput_bps < 0
                or qos.five_qi is not None and not 0 <= qos.five_qi <= 255):
            error(path + ".qos", "invalid finite/nonnegative QoS values")
        if (len(set(demand.required_capabilities)) != len(demand.required_capabilities)
                or any(not value.strip() for value in demand.required_capabilities)):
            error(path + ".requiredCapabilities", "capability tags must be nonempty and unique")
        if demand.application_profile_ref not in app_ids:
            error(path + ".applicationProfileRef", "application not in configured catalog", "unresolved-reference")
            continue
        try:
            record, application = profiles.resolve(demand.application_profile_ref, "application")
        except (LookupError, ValueError) as exc:
            error(path + ".applicationProfileRef", str(exc), "unresolved-reference")
            continue
        if (not re.fullmatch(r"\S+@sha256:[0-9a-fA-F]{64}", application.server_image_ref)
                or not re.fullmatch(r"\S+@sha256:[0-9a-fA-F]{64}", application.client_image_ref)
                or not application.tool_version.strip() or application.max_concurrent_flows_per_instance <= 0
                or application.resources.cpu_millicores < 0 or application.resources.memory_bytes < 0):
            error(path + ".applicationProfileRef", "explicit version/images/positive concurrency and resources required")
        if demand.service_id not in application.service_ids:
            error(path + ".applicationProfileRef", "application does not support requested service", "capability-mismatch")
        pins[record.ref] = ProfilePin(record.ref, record.version, record.digest, record.kind)
    if set(participant_ids) != {d.ue_id for d in scenario.demands}:
        error("$.demands", "each participant requires at least one explicit demand; empty success is not inferred")
    if not participant_ids and city.definition.ues.count:
        error("$.participants", "nonempty city scenario needs an explicit participating UE set")
    if issues:
        return ScenarioValidationResult(False, None, tuple(issues))
    app_pins = tuple(sorted(pins.values(), key=lambda p: p.ref))
    return ScenarioValidationResult(True, ValidatedScenario(
        scenario, digest((scenario, app_pins, startup_pin, admission_pin)), app_pins,
        startup_pin, admission_pin), ())
