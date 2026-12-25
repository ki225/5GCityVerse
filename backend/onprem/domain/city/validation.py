"""Validate structural consistency and identity within a city model."""
import math
import re

import msgspec

from .definitions import CityDefinition, Issue, Position, Resources, Value
from backend.onprem.domain.city.profiles import (
    ApplicationCatalog,
    CapacityProfile,
    ConnectivityProfile,
    CoreProfile,
    IdentityProfile,
    NfProfile,
    ProfileCatalog,
    ProfileRecord,
    ServiceCatalog,
)
from backend.onprem.core.struct_digest import digest


class ProfilePin(Value):
    ref: str
    version: str
    digest: str
    kind: str


class ValidatedCity(Value):
    definition: CityDefinition
    config_revision: str
    config_digest: str
    profile_pins: tuple[ProfilePin, ...]
    profiles: tuple[ProfileRecord, ...]

    def profile(self, ref: str, kind: str) -> object:
        return ProfileCatalog(self.profiles).resolve(ref, kind)[1]


class ValidationResult(Value):
    valid: bool
    normalized: ValidatedCity | None
    errors: tuple[Issue, ...]
    warnings: tuple[Issue, ...] = ()


def position_issues(position: Position, city: CityDefinition, field: str) -> tuple[Issue, ...]:
    bounds = city.coordinates.bounds
    if not math.isfinite(position.x) or not math.isfinite(position.y):
        return (Issue("invalid-definition", field, "coordinates must be finite metres"),)
    if not (bounds.x_min <= position.x <= bounds.x_max and bounds.y_min <= position.y <= bounds.y_max):
        return (Issue("invalid-definition", field, "position outside city/display bounds"),)
    return ()


def validate_definition(raw: object, catalog: ProfileCatalog) -> ValidationResult:
    try:
        city = msgspec.convert(msgspec.to_builtins(raw), type=CityDefinition, strict=True)
    except (msgspec.ValidationError, TypeError, ValueError) as exc:
        # msgspec includes an exact JSON field path for malformed nested inputs.
        message = str(exc)
        path = message.split(" - at `", 1)[-1].rstrip("`") if " - at `" in message else "$"
        return ValidationResult(False, None, (Issue("invalid-definition", path, message),))

    issues: list[Issue] = []
    records: dict[str, ProfileRecord] = {}

    def error(path: str, reason: str, code: str = "invalid-definition") -> None:
        issues.append(Issue(code, path, reason))

    def resolve(ref: str | None, kind: str, path: str) -> object | None:
        if not ref or not ref.strip():
            error(path, "an explicit profile reference is required", "unresolved-reference")
            return None
        try:
            record, typed = catalog.resolve(ref, kind)
        except (LookupError, ValueError) as exc:
            error(path, str(exc), "unresolved-reference")
            return None
        records[ref] = record
        _profile_issues(typed, path, error)
        return typed

    if not city.city_id.strip() or not city.deployment.host_ref.strip():
        error("$.cityId", "city ID and physical host reference must be nonempty")
    if city.ues.count < 0:
        error("$.ues.count", "UE count must be a nonnegative integer")
    bounds = city.coordinates.bounds
    if not all(math.isfinite(v) for v in (bounds.x_min, bounds.x_max, bounds.y_min, bounds.y_max)):
        error("$.coordinates.bounds", "bounds must be finite")
    elif bounds.x_min >= bounds.x_max or bounds.y_min >= bounds.y_max:
        error("$.coordinates.bounds", "each minimum must be strictly below its maximum")
    expected_flags = (
        (city.resource_allocation.reserve_for_empty_sites, False, "resourceAllocation.reserveForEmptySites"),
        (city.resource_allocation.site_caps_mutable_by_ai, False, "resourceAllocation.siteCapsMutableByAi"),
        (city.bootstrap.check_virtual_geographic_coverage, False, "bootstrap.checkVirtualGeographicCoverage"),
        (city.scenario_startup.allow_partial_startup, True, "scenarioStartup.allowPartialStartup"),
        (city.scenario_startup.provision_nf_or_ran, False, "scenarioStartup.provisionNfOrRan"),
        (city.scenario_lifecycle.automatic_end, False, "scenarioLifecycle.automaticEnd"),
        (city.scenario_handoff.retain_valid_registration, True, "scenarioHandoff.retainValidRegistration"),
        (city.scenario_handoff.application_traffic_gap_allowed, True, "scenarioHandoff.applicationTrafficGapAllowed"),
        (city.ai_iteration.stop_on_explicit_no_op, True, "aiIteration.stopOnExplicitNoOp"),
        (city.ai_iteration.retry_consumes_decision_round, False, "aiIteration.retryConsumesDecisionRound"),
    )
    for actual, expected, path in expected_flags:
        if actual is not expected:
            error("$." + path, f"City model requires {expected}")
    if set(city.scenario_lifecycle.end_triggers) != {"manual-end", "manual-submit-next-scenario"} or len(city.scenario_lifecycle.end_triggers) != 2:
        error("$.scenarioLifecycle.endTriggers", "exactly the two manual triggers are required")
    ids = [f.id for f in city.facilities]
    if any(not name.strip() for name in ids) or len(set(ids)) != len(ids):
        error("$.facilities", "facility IDs must be nonempty and unique")
    centrals = [f for f in city.facilities if f.kind == "central"]
    if len(centrals) != 1:
        error("$.facilities", "exactly one central is required")
    elif city.bootstrap.central_site_id != centrals[0].id:
        error("$.bootstrap.centralSiteId", "must reference the unique central", "unresolved-reference")
    if not any(f.kind == "gnb" and f.id == city.bootstrap.gnb_id for f in city.facilities):
        error("$.bootstrap.gnbId", "must reference a declared gNB", "unresolved-reference")
    for index, facility in enumerate(city.facilities):
        path = f"$.facilities[{index}]"
        issues.extend(position_issues(facility.position, city, path + ".position"))
        radius = facility.coverage_radius_m
        if radius is not msgspec.UNSET and (facility.kind != "gnb" or not math.isfinite(radius) or radius <= 0):
            error(path + ".coverageRadiusM", "only gNB facilities accept a positive finite coverage radius in metres")
        if facility.kind != "gnb":
            resolve(facility.capacity_profile_ref, "capacity", path + ".capacityProfileRef")
            resolve(facility.allowed_nf_profile_ref, "nf", path + ".allowedNfProfileRef")
        elif facility.capacity_profile_ref or facility.allowed_nf_profile_ref:
            error(path, "gNB facilities are not infra sites; resources belong to the physical host")
    identity = resolve(city.ues.identity_profile_ref, "identity", "$.ues.identityProfileRef")
    services = resolve(city.service_catalog_ref, "services", "$.serviceCatalogRef")
    core = resolve(city.bootstrap.core_profile_ref, "core", "$.bootstrap.coreProfileRef")
    connectivity = resolve(city.connectivity_profile_ref, "connectivity", "$.connectivityProfileRef")
    resolve(city.application_services.profile_catalog_ref, "applications", "$.applicationServices.profileCatalogRef")
    if isinstance(identity, IdentityProfile):
        if len(identity.identities) != city.ues.count:
            error("$.ues.count", "identity profile must contain exactly the declared UE roster")
        if isinstance(services, ServiceCatalog):
            allowed = {s.id for s in services.services}
            for i, ue in enumerate(identity.identities):
                if not set(ue.service_ids) <= allowed:
                    error(f"$.ues.identityProfileRef.identities[{i}].serviceIds", "undeclared service entitlement", "unauthorized-service")
        for i, ue in enumerate(identity.identities):
            field = f"$.ues.identityProfileRef.identities[{i}].bootstrapPosition"
            if ue.bootstrap_position is None:
                if city.bootstrap.access_mode == "nearest-deployed-gnb":
                    error(field, "nearest-deployed-gnb access requires a bootstrap position for every UE")
            else:
                issues.extend(position_issues(ue.bootstrap_position, city, field))
    if isinstance(connectivity, ConnectivityProfile):
        for link in connectivity.links:
            if link.from_id not in ids or link.to_id not in ids:
                error("$.connectivityProfileRef.links", "link endpoints must reference declared facilities", "unresolved-reference")
    if isinstance(core, CoreProfile):
        if not core.approved:
            error("$.bootstrap.coreProfileRef", "core profile must be explicitly approved", "provisioning-prerequisite-missing")
        if isinstance(services, ServiceCatalog) and not {s.id for s in services.services} <= set(core.supported_service_ids):
            error("$.bootstrap.coreProfileRef.supportedServiceIds", "shared UPF must support every declared service", "capability-mismatch")
        if city.ues.count > core.max_registered_ues:
            error("$.ues.count", "total simultaneous registration exceeds core profile capacity", "capacity-exceeded")
        if (len(centrals) == 1 and centrals[0].allowed_nf_profile_ref in records
                and records[centrals[0].allowed_nf_profile_ref].kind == "nf"):
            limits = catalog.resolve(centrals[0].allowed_nf_profile_ref, "nf")[1]
            allowed = {limit.nf_type: limit.max_instances for limit in limits.limits}
            if limits.max_nf_pods is not msgspec.UNSET and sum(
                    c.count for c in core.components if c.kind == "nf") > limits.max_nf_pods:
                error("$.bootstrap.coreProfileRef.components", "central NF pod budget exceeded", "capacity-exceeded")
            for nf_type in {c.nf_type for c in core.components if c.kind == "nf"}:
                count = sum(c.count for c in core.components if c.kind == "nf" and c.nf_type == nf_type)
                if count > allowed.get(nf_type, 0):
                    error("$.bootstrap.coreProfileRef.components", "central NF capability or instance limit exceeded", "capability-mismatch")
            if (centrals[0].capacity_profile_ref in records
                    and records[centrals[0].capacity_profile_ref].kind == "capacity"):
                cap = catalog.resolve(centrals[0].capacity_profile_ref, "capacity")[1]
                needed = Resources(0, 0)
                for component in core.components:
                    needed = needed.plus(component.resources.times(component.count))
                if not needed.fits(cap.cap):
                    error("$.bootstrap.coreProfileRef.components", "central CPU/memory cap exceeded", "capacity-exceeded")
    if issues:
        return ValidationResult(False, None, tuple(issues))
    pinned = tuple(sorted(records.values(), key=lambda r: r.ref))
    pins = tuple(ProfilePin(p.ref, p.version, p.digest, p.kind) for p in pinned)
    config_digest = digest((city, pins))
    return ValidationResult(True, ValidatedCity(city, "sha256:" + config_digest, config_digest, pins, pinned), ())


def _profile_issues(profile: object, path: str, error) -> None:
    def unique(items, label):
        if len(set(items)) != len(items) or any(not item.strip() for item in items):
            error(path + "." + label, "IDs must be unique and nonempty")

    def resources(value: Resources):
        if value.cpu_millicores < 0 or value.memory_bytes < 0:
            error(path, "resource amounts must be nonnegative integer millicores/bytes")

    if isinstance(profile, CapacityProfile):
        resources(profile.cap)
    elif isinstance(profile, NfProfile):
        unique([item.nf_type for item in profile.limits], "limits")
        if profile.max_nf_pods is not msgspec.UNSET and profile.max_nf_pods < 0:
            error(path, "NF pod budget must be nonnegative")
        if any(item.max_instances < 0 for item in profile.limits):
            error(path, "instance limits must be nonnegative")
    elif isinstance(profile, IdentityProfile):
        unique([item.ue_id for item in profile.identities], "identities")
        resources(profile.per_ue_resources)
        if profile.resident_pod is not None:
            try:
                profile.resident_pod.validate(profile.per_ue_resources)
            except ValueError as exc:
                error(path, str(exc))
        for item in profile.identities:
            if not item.credential_ref.strip():
                error(path, "credential reference is required; no inline credentials")
            unique(item.service_ids, "serviceIds")
    elif isinstance(profile, ServiceCatalog):
        unique([item.id for item in profile.services], "services")
        keys = [(s.sst, s.sd, s.dnn) for s in profile.services]
        if len(set(keys)) != len(keys):
            error(path, "duplicate S-NSSAI/DNN combination")
        for item in profile.services:
            if not 0 <= item.sst <= 255 or not item.dnn.strip() or (item.sd is not None and not re.fullmatch("[0-9A-Fa-f]{6}", item.sd)):
                error(path, "invalid S-NSSAI/DNN")
    elif isinstance(profile, CoreProfile):
        try:
            profile.validate_dependencies()
        except ValueError as exc:
            error(path, str(exc))
        unique([item.name for item in profile.components], "components")
        unique(profile.supported_service_ids, "supportedServiceIds")
        resources(profile.ran_resources)
        if profile.max_registered_ues < 0:
            error(path, "registration capacity must be nonnegative")
        nf_types = {item.nf_type for item in profile.components if item.kind == "nf"}
        if not {"AMF", "AUSF", "UDM", "UDR", "NRF", "SMF", "UPF"} <= nf_types:
            error(path, "approved core must explicitly include mandatory registration/session NF chain")
        if sum(c.count for c in profile.components if c.nf_type == "UPF") != 1:
            error(path, "bootstrap requires exactly one shared UPF")
        for item in profile.components:
            resources(item.resources)
            if item.count < 1 or (item.kind == "nf" and not item.nf_type) or (item.kind == "platform" and item.nf_type is not None):
                error(path, "invalid core component kind, NF type or count")
    elif isinstance(profile, ConnectivityProfile):
        keys = [(link.from_id, link.to_id, link.interface) for link in profile.links]
        if len(set(keys)) != len(keys):
            error(path, "duplicate directional connectivity link")
        for link in profile.links:
            if not math.isfinite(link.declared_delay_ms) or link.declared_delay_ms < 0 or not link.interface.strip():
                error(path, "explicit finite nonnegative directional delay/interface required")
    elif isinstance(profile, ApplicationCatalog):
        unique(profile.profile_ids, "profileIds")
