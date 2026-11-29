"""Read pinned operator inputs and map city demands to scenario startup."""
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path

from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.intents.city_resolution import resolve_city_intent


CATALOG_SCHEMA = "cityverse.intent-system-catalog/v1"


def catalog_digest(catalog):
    value = {key: content for key, content in catalog.items() if key != "digest"}
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                    separators=(",", ":"), allow_nan=False).encode("utf-8")).hexdigest()


def _unavailable(code="intent.definition_source_unavailable"):
    raise ApplicationError(503, code, "Approved city and system catalog definitions are unavailable")


def _json_record(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("Duplicate configuration field")
            result[key] = value
        return result

    def constant(_):
        raise ValueError("Nonfinite configuration number")

    return json.loads(raw, object_pairs_hook=pairs, parse_constant=constant)


def project_validated_city(validated, compiled):
    """Project only approved public fields; never copy a native profile dict."""
    city = validated.definition
    if compiled["compiledCity"]["configRevision"] != validated.config_revision:
        raise ValueError("Compiler and validated city revisions differ")
    identity = validated.profile(city.ues.identity_profile_ref, "identity")
    service_catalog = validated.profile(city.service_catalog_ref, "services")
    host_id = city.deployment.host_ref
    sites, gnbs = [], []
    for facility in city.facilities:
        position = {"x": facility.position.x, "y": facility.position.y, "unit": "m"}
        if facility.kind == "gnb":
            gnbs.append({"gnbId": facility.id, "hostId": host_id, "position": position})
            continue
        capacity = validated.profile(facility.capacity_profile_ref, "capacity").cap
        nf_profile = validated.profile(facility.allowed_nf_profile_ref, "nf")
        sites.append({"siteId": facility.id, "hostId": host_id, "kind": facility.kind,
                      "position": position, "allowedNfTypes": sorted(limit.nf_type for limit in nf_profile.limits),
                      "resourceCap": {"cpuMillicores": capacity.cpu_millicores, "memoryBytes": capacity.memory_bytes}})
    envelope = compiled["city"]["hostEnvelope"]
    return {
        "cityDefinitionRef": {"cityId": city.city_id, "revision": validated.config_revision},
        "cityDefinition": {"cityId": city.city_id,
            "coordinates": msgspec.to_builtins(city.coordinates),
            "ueRoster": [{"ueId": ue.ue_id, "serviceIds": list(ue.service_ids),
                          "position": ({"x": ue.bootstrap_position.x, "y": ue.bootstrap_position.y, "unit": "m"}
                                       if ue.bootstrap_position is not None else None)}
                         for ue in identity.identities],
            "sites": sites, "gnbs": gnbs,
            "hosts": [{"hostId": host_id, "capacity": {"cpuMillicores": envelope["cpuMillicores"],
                       "memoryBytes": int(envelope["memoryBytes"])}}]},
        "serviceMappings": {service.id: {"slice": {"sst": service.sst, "sd": service.sd}, "dnn": service.dnn}
                            for service in service_catalog.services},
    }


def read_operator_city_inputs():
    """One existing authority owns the public city and its typed source profiles."""
    from infrastructure.onprem.city_compiler.authority import from_environment
    from infrastructure.onprem.city_compiler.input import load_city
    from backend.onprem.domain.city.profiles import ProfileCatalog, profile_record
    from backend.onprem.domain.city.validation import validate_definition
    compiled, manifest = from_environment()
    definition, records, _runtime = load_city(manifest["cityInput"])
    catalog = ProfileCatalog(tuple(profile_record(r["ref"], r["version"], r["kind"], r["data"]) for r in records))
    result = validate_definition(definition, catalog)
    if not result.valid:
        raise ValueError("Approved city input failed validation")
    return result.normalized, compiled, catalog


def read_operator_city_definition():
    """Revalidate the operator-pinned compiler and load its exact identity input."""
    city, compiled, _ = read_operator_city_inputs()
    return project_validated_city(city, compiled)


def read_operator_intent_catalog():
    path = os.environ.get("CITYVERSE_DEMAND_CATALOG_FILE")
    if not path:
        _unavailable("intent.system_catalog_not_configured")
    if Path(path).stat().st_size > 4 * 1024 * 1024:
        raise ValueError("System catalog exceeds bounded document size")
    raw = Path(path).read_bytes()
    if len(raw) > 4 * 1024 * 1024:
        raise ValueError("System catalog exceeds bounded document size")
    return _json_record(raw.decode("utf-8"))


def read_operator_city_observation(commission):
    """Reuse existing pinned observation/deployment inputs; perform no probes."""
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        configured_observation_sources,
        configured_deployment_sources,
        ObservationSourcesConfiguration,
    )
    configuration = configured_observation_sources(os.environ, commission)
    if configuration is None:
        deployment = configured_deployment_sources(os.environ, commission)
        if deployment is not None:
            configuration = ObservationSourcesConfiguration(**deployment.read()["observationSources"], commission=commission)
    return configuration.read() if configuration is not None else None


def read_operator_application_controller():
    from backend.onprem.orchestration.managed_rounds.intent_setup import configured_application_controller_config
    if not os.environ.get("CITYVERSE_APPLICATION_CONTROLLER_CONFIG_FILE"):
        return None
    return configured_application_controller_config()


class OperatorCityDemandAuthority:
    def __init__(self, *, city_reader=None, catalog_reader=None, commission_reader=None,
                 observation_reader=None, controller_reader=None):
        self.city_reader = city_reader or read_operator_city_definition
        self.catalog_reader = catalog_reader or read_operator_intent_catalog
        self.commission_reader = commission_reader or self._commission
        self.observation_reader = observation_reader or read_operator_city_observation
        self.controller_reader = controller_reader or read_operator_application_controller

    @staticmethod
    def _commission():
        from backend.onprem.runtime.sources.bootstrap_configuration import configured_commission
        return configured_commission(os.environ)

    def city(self, city_id, owner):
        try:
            projection = self.city_reader()
            if projection["cityDefinitionRef"]["cityId"] != city_id:
                raise ApplicationError(404, "intent.city_not_found", "Approved city not found")
            return deepcopy(projection)
        except ApplicationError:
            raise
        except Exception:
            _unavailable()

    def read(self, city_id, owner):
        projection = self.city(city_id, owner)
        try:
            record = self.catalog_reader()
            allowed = {"schemaVersion", "cityDefinitionRef", "catalog", "continuityProfile", "operationProfile", "startup"}
            if (type(record) is not dict or set(record) - allowed
                    or record.get("schemaVersion") != CATALOG_SCHEMA
                    or record.get("cityDefinitionRef") != projection["cityDefinitionRef"]):
                raise ValueError("System catalog is not bound to the exact city definition")
            catalog = record["catalog"]
            if catalog.get("digest") != catalog_digest(catalog):
                raise ValueError("System catalog content digest differs")
            if set(catalog["services"]) != set(projection["serviceMappings"]):
                raise ValueError("Catalog must cover all declared city services")
            for service_id, mapping in projection["serviceMappings"].items():
                service = catalog["services"][service_id]
                if any(service.get(key) != value for key, value in mapping.items()):
                    raise ValueError("Service slice or DNN differs from city authority")
            if "startup" in record:
                import msgspec
                startup = msgspec.convert(record["startup"], type=StartupMapping, strict=True)
                city, _, profiles = read_operator_city_inputs()
                if projection["cityDefinitionRef"] != {"cityId": city.definition.city_id,
                                                       "revision": city.config_revision}:
                    raise ValueError("Startup profiles belong to another city revision")
                validate_catalog_workloads(catalog, startup, profiles, city)
            source = {"owner": owner, "cityDefinitionRef": projection["cityDefinitionRef"],
                      "scenarioDemandRef": {"scenarioRunId": "catalog-validation", "revision": "1"},
                      "cityDefinition": projection["cityDefinition"], "serviceDemands": [],
                      "catalog": deepcopy(catalog), "continuityProfile": deepcopy(record.get("continuityProfile")),
                      "operationProfile": deepcopy(record.get("operationProfile"))}
            request = {"schemaVersion": "cityverse.city-demand/v1", "requestId": "catalog-validation",
                       "cityDefinitionRef": source["cityDefinitionRef"], "scenarioDemandRef": source["scenarioDemandRef"]}
            resolve_city_intent(request, principal=owner, source=source)
            return source
        except ApplicationError:
            raise
        except Exception:
            _unavailable("intent.system_catalog_invalid")

    def prepare_startup(self, source, owner):
        """Resolve private native inputs without publishing file paths/identities.

        Source remains the frozen public demand DTO. Startup configuration stays
        outside that DTO and is durably pinned by the returned private bundle.
        An independent operator scenario template supports the very first run;
        runtime history is intentionally never selected by a latest-row lookup.
        """
        import msgspec
        from backend.onprem.core.struct_digest import digest
        from backend.onprem.domain.city.scenario import ScenarioDefinition
        city_id = source["cityDefinitionRef"]["cityId"]
        if source.get("owner") != owner:
            invalid("draft.startup_owner_conflict", 403)
        try:
            current = self.read(city_id, owner)
            if any(current[key] != source[key] for key in
                   ("cityDefinitionRef", "cityDefinition", "catalog", "continuityProfile", "operationProfile")):
                invalid("draft.startup_source_changed", 409)
            record = self.catalog_reader()
            if "startup" not in record:
                invalid("draft.startup_mapping_not_configured")
            # Fence the two file reads against rotation between public validation
            # and private compilation, using content not only claimed versions.
            if any(record.get(key) != current[key] for key in
                   ("cityDefinitionRef", "catalog", "continuityProfile", "operationProfile")):
                invalid("draft.startup_source_changed", 409)
            mapping = msgspec.convert(record["startup"], type=StartupMapping, strict=True)
            path = Path(mapping.scenario_definition.path)
            if path.stat().st_size > 4 * 1024 * 1024:
                invalid()
            raw = path.read_bytes()
            if len(raw) > 4 * 1024 * 1024:
                invalid()
            template = msgspec.convert(_json_record(raw.decode("utf-8")), type=ScenarioDefinition, strict=True)
            commission = self.commission_reader()
            observation = self.observation_reader(commission) if commission is not None else None
            controller_configuration = self.controller_reader() if commission is not None else None
            return compile_startup(source, owner, commission, mapping, template,
                                   catalog_digest=digest(record), template_digest=hashlib.sha256(raw).hexdigest(),
                                   observation=observation, controller_configuration=controller_configuration)
        except ApplicationError:
            raise
        except Exception:
            invalid()


class FrozenCityDemandSource:
    """The production CityDemandSource port reads only a final frozen revision."""
    def __init__(self, workspace):
        self.workspace = workspace

    def read(self, request, principal):
        return self.workspace.read_source(request, principal)

    def discussion(self, canonical, principal):
        ref = canonical['scenarioDemandRef']
        return self.workspace.repository.discussion_view(canonical['cityDefinitionRef']['cityId'],
            ref['scenarioRunId'], principal, ref['revision'])

from typing import Literal
import math
import re

import msgspec

from backend.onprem.domain.city.definitions import Position, Value
from backend.onprem.domain.city.applications import profile_issues
from backend.onprem.domain.city.profiles import ProfileCatalog
from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.city.profiles import validate_workload_profile
from backend.onprem.domain.city.validation import position_issues
from backend.onprem.domain.city.scenario import (
    ScenarioDefinition, ScenarioUe, ServiceDemand, QosDemand, validate_scenario_references,
)


class FileReference(Value):
    path: str


class QualityQosMapping(Value):
    max_latency_target_id: str | None
    min_throughput_target_id: str | None
    five_qi: int | None


class StartupServiceMapping(Value):
    application_profile_ref: str
    required_capabilities: tuple[str, ...]
    traffic_profile_refs: dict[str, str]
    quality_qos: dict[Literal["基本", "高品質"], QualityQosMapping]
    authorize_pdu_creation: bool


class StartupMapping(Value):
    scenario_definition: FileReference
    services: dict[str, StartupServiceMapping]


TRAFFIC_DIRECTIONS = {"UL": "uplink", "DL": "downlink", "bidirectional": "bidirectional",
                      "uplink": "uplink", "downlink": "downlink"}


def validate_catalog_workloads(catalog, mapping, profiles, city):
    """Do not advertise editable rate ranges the pinned producer cannot execute.

    This validates operator definitions, not user choices. It reuses the pinned
    city profile input and therefore does not require a running native commission.
    """
    app_ids = set(city.profile(city.definition.application_services.profile_catalog_ref, "applications").profile_ids)
    for service_id, service in catalog["services"].items():
        choices = service.get("trafficProfiles") or {}
        if not choices:
            continue
        selected = mapping.services.get(service_id)
        if selected is None or selected.application_profile_ref not in app_ids:
            raise ValueError("Offered service requires one explicit commissioned application mapping")
        _, app = profiles.resolve(selected.application_profile_ref, "application")
        problems, _ = profile_issues(app, profiles, selected.application_profile_ref)
        if problems or service_id not in app.service_ids:
            raise ValueError("Offered service application is incomplete or incompatible")
        for profile_id, choice in choices.items():
            _, traffic = profiles.resolve(selected.traffic_profile_refs.get(profile_id), "traffic")
            validate_workload_profile(traffic, traffic.offered_bps)
            if (choice.get("defaultBps") != traffic.offered_bps
                    or str(choice.get("protocol")).lower() != traffic.protocol.lower()
                    or TRAFFIC_DIRECTIONS.get(choice.get("direction")) != traffic.direction
                    or type(choice.get("supportsTargetSendRate")) is not bool
                    or choice.get("supportsTargetSendRate") is True
                    and (choice.get("minBps") != traffic.offered_bps or choice.get("maxBps") != traffic.offered_bps)):
                raise ValueError("Public workload options must match the exact pinned native traffic profile")


def validate_native_application_sources(document, commission, scenario, controller_configuration):
    """Read-only validation of the executor's existing static application inputs.

    Reuse the controller's pure catalog validation without constructing its
    journal, Kubernetes client or native readback. Runtime observations remain
    the responsibility of scenario admission, not this static compilation step.
    """
    from backend.onprem.runtime.resources.applications import ApplicationLifecycleController
    app = document.get("applications") if type(document) is dict else None
    if app is None:
        invalid("draft.startup_application_sources_not_configured")
    if (document.get("commissionDigest") != commission.digest
            or type(app) is not dict or set(app) != {"applicationJournal", "routeJournal",
                "requestTimeoutSeconds", "maximumAgeSeconds", "templates", "slots", "profileBindings", "managerImage"}):
        invalid("draft.startup_application_configuration_invalid")
    if controller_configuration is None:
        invalid("draft.startup_application_controller_not_configured")
    if (controller_configuration.get("context") != commission.context
            or controller_configuration.get("namespace") != commission.namespace
            or controller_configuration.get("journal") != app["applicationJournal"]
            or controller_configuration.get("binding_registry") != app["routeJournal"]
            or controller_configuration.get("templates") != app["templates"]
            or controller_configuration.get("slots") != app["slots"]):
        invalid("draft.startup_application_controller_conflict")
    try:
        if (any(type(app[key]) is not str or not app[key].strip() for key in ("applicationJournal", "routeJournal"))
                or any(type(app[key]) not in (int, float) or not math.isfinite(app[key]) or app[key] <= 0
                       for key in ("requestTimeoutSeconds", "maximumAgeSeconds"))
                or type(app["managerImage"]) is not str
                or re.fullmatch(r"[^@\s]+@sha256:[0-9a-f]{64}", app["managerImage"]) is None
                or type(app["profileBindings"]) is not dict
                or set(app["slots"]) != set(app["profileBindings"])):
            raise ValueError("Exact application source configuration required")
        ApplicationLifecycleController.validate_catalog(app["templates"], app["slots"])
        # configure_city_application supports exactly one physical host; its
        # dynamic node UID/readiness remains a native observation, not a guess.
        if len({node for slot in app["slots"].values() for node in slot["node_ids"]}) != 1:
            raise ValueError("Single-host application placement required")
        available = set()
        for target, pin in app["profileBindings"].items():
            _, profile = commission.source_profile(pin, "application")
            template = app["templates"][app["slots"][target]["template_id"]]
            server = [c for c in template["pod"]["spec"]["containers"] if c["name"] == template["container"]]
            if len(server) != 1 or server[0]["image"] != profile.server_image_ref:
                raise ValueError("Application template and profile image differ")
            from backend.onprem.runtime.resources.city_deployment_executor import CityDeploymentExecutor
            _, cpu, memory = CityDeploymentExecutor._envelope(template["pod"])
            if (cpu, memory) != (profile.resources.cpu_millicores, profile.resources.memory_bytes):
                raise ValueError("Application template resource envelope differs from typed profile")
            available.add(pin["ref"])
        if {d.application_profile_ref for d in scenario.demands} - available:
            invalid("draft.startup_application_binding_missing")
        # Slots are the commissioned capacity: refuse at submission what could never all start.
        from backend.onprem.domain.scenarios.spatial import check_demands_fit_slots
        check_demands_fit_slots([d.application_profile_ref for d in scenario.demands], app["profileBindings"])
    except ApplicationError:
        raise
    except (ValueError, TypeError, LookupError, AttributeError):
        invalid("draft.startup_application_configuration_invalid")
    return digest(app), digest(controller_configuration)


def invalid(code="draft.startup_mapping_invalid", status=503):
    # No operator file path, native identity, raw exception or credential leaks.
    raise ApplicationError(status, code, "Startup source does not match the selected frozen demand")


def _qos(mapping, quality):
    targets = {target["targetId"]: target for target in quality["targets"]}

    def value(ref, comparator, unit):
        if ref is None:
            return None
        target = targets.get(ref)
        if target is None or target["comparator"] != comparator or target["unit"] != unit:
            invalid()
        return target["threshold"]

    latency = value(mapping.max_latency_target_id, "lte", "ms")
    throughput = value(mapping.min_throughput_target_id, "gte", "bps")
    if throughput is not None and (type(throughput) not in (int, float) or not float(throughput).is_integer()):
        invalid("draft.startup_rate_not_representable", 422)
    return QosDemand(latency, int(throughput) if throughput is not None else None, mapping.five_qi)


def compile_startup(source, owner, commission, mapping, template, *, catalog_digest, template_digest,
                    observation=None, controller_configuration=None):
    """Return a private JSON-safe payload accepted by ScenarioCommands.start.

    No execution, resource reservation, observer call or default selection occurs.
    Callers retain this bundle atomically at freeze and compare it before start.
    """
    request = {"schemaVersion": "cityverse.city-demand/v1", "requestId": "startup-resolution",
               "cityDefinitionRef": source["cityDefinitionRef"], "scenarioDemandRef": source["scenarioDemandRef"]}
    resolved = resolve_city_intent(request, principal=owner, source=source)
    if resolved["resolutionStatus"] != "ready":
        invalid("draft.definition_incomplete", 422)
    if commission is None:
        invalid("draft.startup_commission_not_configured")
    if source["cityDefinitionRef"] != {"cityId": commission.city.definition.city_id,
                                        "revision": commission.city.config_revision}:
        invalid("draft.startup_city_conflict", 409)
    profiles = ProfileCatalog(commission.source_profiles)
    # Read the existing city declaration shape as an operator layout template.
    # Its historical/dummy demands are not a second service-demand authority;
    # an independent first-run template may simply declare demands=[].
    if template.config_revision != commission.city.config_revision:
        invalid("draft.startup_scenario_invalid")
    positions = {item.ue_id: item for item in template.participants}
    roster = commission.city.profile(commission.city.definition.ues.identity_profile_ref, "identity")
    identities = {item.ue_id: item for item in roster.identities}
    if (len(positions) != len(template.participants) or set(positions) - identities.keys()
            or any(position_issues(item.position, commission.city.definition, "$.participants")
                   for item in template.participants)):
        invalid("draft.startup_scenario_invalid")
    demands, traffic_refs, authorized, participants = [], {}, [], {}
    for demand in resolved["serviceDemands"]:
        ue_id, service_id = demand["ueId"], demand["serviceId"]
        override = Position(**demand["position"]) if "position" in demand else None
        if ue_id in positions:
            layout = positions[ue_id].position
        elif override is not None:
            layout = identities[ue_id].bootstrap_position
            if layout is None:
                layout = next(f.position for f in commission.city.definition.facilities
                              if f.id == commission.city.definition.bootstrap.gnb_id)
        else:
            invalid("draft.startup_position_missing", 422)
        service = mapping.services.get(service_id)
        if service is None or demand["qualityLevel"] not in service.quality_qos:
            invalid()
        profile_ref = service.traffic_profile_refs.get(demand["traffic"]["profileId"])
        if not profile_ref:
            invalid()
        _, traffic = profiles.resolve(profile_ref, "traffic")
        rate = demand["resolvedTraffic"]["targetSendRateBps"]
        if type(rate) not in (int, float) or not float(rate).is_integer():
            invalid("draft.startup_rate_not_representable", 422)
        selected = demand["resolvedTraffic"]
        if (traffic.offered_bps != rate or traffic.protocol.lower() != selected["protocol"].lower()
                or traffic.direction != TRAFFIC_DIRECTIONS.get(selected["direction"])):
            invalid("draft.startup_traffic_profile_conflict", 422)
        try:
            validate_workload_profile(traffic, rate)
        except ValueError:
            invalid("draft.startup_traffic_unsupported", 422)
        _, application = profiles.resolve(service.application_profile_ref, "application")
        problems, _ = profile_issues(application, profiles, service.application_profile_ref)
        if problems:
            invalid("draft.startup_application_incomplete")
        qos = _qos(service.quality_qos[demand["qualityLevel"]], demand["resolvedQualityProfile"])
        demands.append(ServiceDemand(demand["demandId"], ue_id, service_id,
                                     service.application_profile_ref, service.required_capabilities, int(rate), qos))
        traffic_refs[demand["demandId"]] = profile_ref
        if service.authorize_pdu_creation:
            authorized.append(demand["demandId"])
        participants[ue_id] = ScenarioUe(ue_id, override, layout) if override is not None else ScenarioUe(ue_id, layout)
    ref = source["scenarioDemandRef"]
    scenario = ScenarioDefinition(ref["scenarioRunId"], ref["revision"], commission.city.config_revision,
                                  tuple(participants[k] for k in sorted(participants)), tuple(demands),
                                  template.startup_policy_ref)
    checked = validate_scenario_references(commission.city, scenario, profiles)
    if not checked.valid:
        invalid("draft.startup_definition_invalid", 422)
    scenario = checked.normalized.scenario
    application_digest, controller_digest = validate_native_application_sources(
        observation, commission, scenario, controller_configuration)
    return {
        "sourceManifest": {"schemaVersion": "cityverse.startup-source-manifest/v1",
                           "commissionDigest": commission.digest, "catalogDigest": catalog_digest,
                           "scenarioTemplateDigest": template_digest, "mappingDigest": digest(mapping),
                           "applicationConfigurationDigest": application_digest,
                           "applicationControllerConfigurationDigest": controller_digest,
                           "sourceDigest": digest(source)},
        "payload": {"cityScenarioDefinition": msgspec.json.decode(msgspec.json.encode(scenario)),
                    "cityScenarioDefinitionDigest": digest(scenario),
                    "trafficProfileRefs": traffic_refs, "pduCreationAuthorizedDemands": authorized},
    }
