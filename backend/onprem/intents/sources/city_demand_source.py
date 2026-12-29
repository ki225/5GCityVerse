"""Read pinned operator inputs and map city demands to scenario startup."""
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path

from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.city.priority import DEFAULT_PRIORITY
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
    """Project only approved public fields; never copy a profile dict."""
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


class OperatorCityDemandAuthority:
    def __init__(self, commission, resources):
        self.commission = commission
        self.resources = resources
        self.projection = project_validated_city(commission.city, commission.compiled) if commission else None
        self.catalog = read_operator_intent_catalog() if os.environ.get("CITYVERSE_DEMAND_CATALOG_FILE") else None

    def city(self, city_id):
        try:
            projection = self.projection
            if projection is None:
                _unavailable()
            if projection["cityDefinitionRef"]["cityId"] != city_id:
                raise ApplicationError(404, "intent.city_not_found", "Approved city not found")
            return deepcopy(projection)
        except ApplicationError:
            raise
        except Exception:
            _unavailable()

    def read(self, city_id):
        projection = self.city(city_id)
        try:
            record = self.catalog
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
                city, profiles = self.commission.city, ProfileCatalog(self.commission.source_profiles)
                if projection["cityDefinitionRef"] != {"cityId": city.definition.city_id,
                                                       "revision": city.config_revision}:
                    raise ValueError("Startup profiles belong to another city revision")
                validate_catalog_workloads(catalog, startup, profiles, city)
            source = {"cityDefinitionRef": projection["cityDefinitionRef"],
                      "scenarioDemandRef": {"scenarioRunId": "catalog-validation", "revision": "1"},
                      "cityDefinition": projection["cityDefinition"], "serviceDemands": [],
                      "catalog": deepcopy(catalog), "continuityProfile": deepcopy(record.get("continuityProfile")),
                      "operationProfile": deepcopy(record.get("operationProfile"))}
            request = {"schemaVersion": "cityverse.city-demand/v1", "requestId": "catalog-validation",
                       "cityDefinitionRef": source["cityDefinitionRef"], "scenarioDemandRef": source["scenarioDemandRef"]}
            resolve_city_intent(request, source=source)
            return source
        except ApplicationError:
            raise
        except Exception:
            _unavailable("intent.system_catalog_invalid")

    def prepare_startup(self, source):
        """Resolve private inputs without publishing file paths/identities.

        Source remains the frozen public demand DTO. Startup configuration stays
        outside that DTO and is durably pinned by the returned private bundle.
        An independent operator scenario template supports the very first run;
        runtime history is intentionally never selected by a latest-row lookup.
        """
        import msgspec
        from backend.onprem.domain.city.scenario import ScenarioDefinition
        try:
            record = self.catalog
            if not record or "startup" not in record:
                invalid("draft.startup_mapping_not_configured")
            mapping = msgspec.convert(record["startup"], type=StartupMapping, strict=True)
            path = Path(mapping.scenario_definition.path)
            if path.stat().st_size > 4 * 1024 * 1024:
                invalid()
            raw = path.read_bytes()
            if len(raw) > 4 * 1024 * 1024:
                invalid()
            template = msgspec.convert(_json_record(raw.decode("utf-8")), type=ScenarioDefinition, strict=True)
            return compile_startup(source, self.commission, mapping, template, self.resources)
        except ApplicationError:
            raise
        except Exception:
            invalid()


class FrozenCityDemandSource:
    """Read the city demand revision named by the client."""
    def __init__(self, workspace):
        self.workspace = workspace

    def read(self, request):
        ref = request['scenarioDemandRef']
        return self.workspace.repository.intent_source(request['cityDefinitionRef']['cityId'],
                                                      ref['scenarioRunId'], ref['revision'])

    def discussion(self, canonical):
        ref = canonical['scenarioDemandRef']
        targets = {d["demandId"]: (d.get("resolvedQualityProfile") or {}).get("targets", [])
                   for d in canonical.get("serviceDemands", [])}
        return self.workspace.repository.discussion_view(canonical['cityDefinitionRef']['cityId'],
            ref['scenarioRunId'], ref['revision'], targets=targets)

    def execution(self, canonical):
        """Latest queued startup (with its server-bound intent) and round snapshot of the demand run."""
        run = canonical['scenarioDemandRef']['scenarioRunId']
        with self.workspace.repository.read() as db:
            queued = db.execute("SELECT state,body FROM scenario_submissions WHERE round_id=? "
                                "ORDER BY ordinal DESC LIMIT 1", (run,)).fetchone()
            saved = db.execute('SELECT snapshot FROM rounds WHERE round_id=?', (run,)).fetchone()
        submission = None
        if queued:
            body = json.loads(queued[1])
            submission = dict(state=queued[0], intentId=body.get('intentId'),
                              revision=body['cityScenarioDefinition']['scenarioRevision'])
        return submission, json.loads(saved[0]) if saved else None

from typing import Literal

import msgspec

from backend.onprem.domain.city.definitions import Position, Value
from backend.onprem.domain.city.applications import profile_issues
from backend.onprem.domain.city.profiles import ProfileCatalog
from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.city.profiles import MAX_TARGET_SEND_BPS, MIN_TARGET_SEND_BPS, validate_workload_profile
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


class StartupMapping(Value):
    scenario_definition: FileReference
    services: dict[str, StartupServiceMapping]


TRAFFIC_DIRECTIONS = {"UL": "uplink", "DL": "downlink", "bidirectional": "bidirectional",
                      "uplink": "uplink", "downlink": "downlink"}


def validate_catalog_workloads(catalog, mapping, profiles, city):
    """Do not advertise editable rate ranges the pinned producer cannot execute.

    This validates operator definitions, not user choices. It reuses the pinned
    city profile input and therefore does not require a running commission.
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
            if traffic.direction == "bidirectional" and app.max_concurrent_flows_per_instance < 2:
                raise ValueError("Bidirectional workload requires application concurrency of at least 2")
            if (choice.get("defaultBps") != traffic.offered_bps
                    or str(choice.get("protocol")).lower() != traffic.protocol.lower()
                    or TRAFFIC_DIRECTIONS.get(choice.get("direction")) != traffic.direction
                    or type(choice.get("supportsTargetSendRate")) is not bool
                    or choice.get("supportsTargetSendRate") is True
                    and (choice.get("minBps") != MIN_TARGET_SEND_BPS or choice.get("maxBps") != MAX_TARGET_SEND_BPS)):
                raise ValueError("Public workload options must match the exact pinned traffic profile")


def validate_application_sources(document, scenario):
    from backend.onprem.domain.scenarios.spatial import check_demands_fit_slots
    check_demands_fit_slots([d.application_profile_ref for d in scenario.demands],
                            document['applications']['profileBindings'])


def invalid(code="draft.startup_mapping_invalid", status=503):
    # No operator file path, identity, raw exception or credential leaks.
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


def compile_startup(source, commission, mapping, template, resources):
    """Return a private JSON-safe payload accepted by ScenarioCommands.start.

    No execution, resource reservation, observer call or default selection occurs.
    Callers retain this bundle atomically at freeze and compare it before start.
    """
    request = {"schemaVersion": "cityverse.city-demand/v1", "requestId": "startup-resolution",
               "cityDefinitionRef": source["cityDefinitionRef"], "scenarioDemandRef": source["scenarioDemandRef"]}
    resolved = resolve_city_intent(request, source=source)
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
    demands, traffic_refs, participants = [], {}, {}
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
        if rate % 1000:
            invalid("draft.startup_rate_not_multiple_of_1000", 422)
        if not MIN_TARGET_SEND_BPS <= rate <= MAX_TARGET_SEND_BPS:
            invalid("draft.startup_rate_out_of_range", 422)
        if (traffic.protocol.lower() != selected["protocol"].lower()
                or traffic.direction != TRAFFIC_DIRECTIONS.get(selected["direction"])):
            invalid("draft.startup_traffic_profile_conflict", 422)
        try:
            validate_workload_profile(traffic, int(rate))
        except ValueError:
            invalid("draft.startup_traffic_unsupported", 422)
        _, application = profiles.resolve(service.application_profile_ref, "application")
        problems, _ = profile_issues(application, profiles, service.application_profile_ref)
        if problems:
            invalid("draft.startup_application_incomplete")
        qos = _qos(service.quality_qos[demand["qualityLevel"]], demand["resolvedQualityProfile"])
        demands.append(ServiceDemand(demand["demandId"], ue_id, service_id,
                                     service.application_profile_ref, service.required_capabilities, int(rate), qos,
                                     demand["continuityRequirement"], priority=demand.get("priority", DEFAULT_PRIORITY)))
        traffic_refs[demand["demandId"]] = profile_ref
        serving = demand.get("servingGnbId")
        participants[ue_id] = (ScenarioUe(ue_id, override, layout, serving) if override is not None
                               else ScenarioUe(ue_id, layout, None, serving))
    ref = source["scenarioDemandRef"]
    scenario = ScenarioDefinition(ref["scenarioRunId"], ref["revision"], commission.city.config_revision,
                                  tuple(participants[k] for k in sorted(participants)), tuple(demands),
                                  template.startup_policy_ref)
    checked = validate_scenario_references(commission.city, scenario, profiles)
    if not checked.valid:
        invalid("draft.startup_definition_invalid", 422)
    scenario = checked.normalized.scenario
    validate_application_sources(resources, scenario)
    return {
        "payload": {"cityScenarioDefinition": msgspec.json.decode(msgspec.json.encode(scenario)),
                    "cityScenarioDefinitionDigest": digest(scenario),
                    "qualityTargets": {d["demandId"]: d["resolvedQualityProfile"]["targets"]
                                       for d in resolved["serviceDemands"]},
                    "demandContext": {d["demandId"]: {k: d[k] for k in ("useCase", "qualityLevel", "continuityRequirement") if k in d}
                                      for d in resolved["serviceDemands"]},
                    "trafficProfileRefs": traffic_refs},
    }
