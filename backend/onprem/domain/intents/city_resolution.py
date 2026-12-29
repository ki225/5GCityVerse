"""Decode and resolve a city demand against the pinned city read model."""
from __future__ import annotations
import json
import math
from typing import Any

from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.city.definitions import bounds, finite_point, position
from backend.onprem.domain.city.priority import DEFAULT_PRIORITY, PRIORITY_LEVELS
from backend.onprem.domain.intents.quality_targets import scale_rate_targets


CITY_DEMAND_SCHEMA_VERSION = "cityverse.city-demand/v1"
MAX_REQUEST_BYTES = 16 * 1024
MAX_DEMANDS_BYTES = 1024 * 1024
MAX_SERVICE_DEMANDS = 1024
MAX_REFERENCE_LENGTH = 256
MAX_SAFE_NUMBER = 2**53 - 1
MAX_JSON_DEPTH = 8
MAX_JSON_NODES = 32_768
QUALITY_LEVELS = ("基本", "高品質")
STRICT_CONTINUITY = "嚴格連線保持"
OBSERVE_CONTINUITY = "僅觀測連線狀態"


class CityDemandValidationError(ValueError):
    """A bounded public diagnostic; input values are never echoed."""

    def __init__(self, code: str, path: str):
        self.code = code
        self.path = path
        super().__init__(f"{code} at {path}")


def _fail(code: str, path: str) -> None:
    raise CityDemandValidationError(code, path)


def _position_objects(rows):
    points = set()
    if type(rows) is list and len(rows) <= MAX_SERVICE_DEMANDS:
        for index, row in enumerate(rows):
            if type(row) is dict and "position" in row:
                if not finite_point(row["position"]):
                    raise ApplicationError(400, "draft.position_invalid", f"Expected finite x and y at serviceDemands[{index}].position")
                points.add(id(row["position"]))
    return points


def _bounded_json(value: Any, max_bytes: int, *, points=(), max_text_length=MAX_REFERENCE_LENGTH) -> None:
    """Reject non-JSON Python values before serializing a bounded shallow tree."""
    remaining = MAX_JSON_NODES

    def visit(item: Any, depth: int, coordinate=False, max_length=MAX_REFERENCE_LENGTH) -> None:
        nonlocal remaining
        remaining -= 1
        if remaining < 0 or depth > MAX_JSON_DEPTH:
            _fail("payload_limit_exceeded", "$")
        kind = type(item)
        if kind is dict:
            if len(item) > MAX_JSON_NODES:
                _fail("payload_limit_exceeded", "$")
            for key, child in item.items():
                if type(key) is not str:
                    _fail("invalid_json_type", "$")
                visit(key, depth + 1)
                # Only the root "text" field is free prose; every identifier keeps the reference bound.
                visit(child, depth + 1, id(item) in points,
                      max_text_length if depth == 0 and key == "text" else MAX_REFERENCE_LENGTH)
        elif kind is list:
            if len(item) > MAX_SERVICE_DEMANDS:
                _fail("collection_limit_exceeded", "$")
            for child in item:
                visit(child, depth + 1)
        elif kind is str:
            if len(item) > max_length:
                _fail("string_limit_exceeded", "$")
            try:
                item.encode("utf-8")
            except UnicodeEncodeError:
                _fail("invalid_unicode", "$")
        elif kind is int:
            if not coordinate and abs(item) > MAX_SAFE_NUMBER:
                _fail("number_out_of_range", "$")
        elif kind is float:
            if not math.isfinite(item) or (not coordinate and abs(item) > MAX_SAFE_NUMBER):
                _fail("invalid_number", "$")
        elif item is not None and kind is not bool:
            _fail("invalid_json_type", "$")

    visit(value, 0)
    encoded = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    if len(encoded.encode("utf-8")) > max_bytes:
        _fail("payload_limit_exceeded", "$")


def decode_city_demand_json(raw: str | bytes, *, workspace_demands=False,
                            max_text_length=MAX_REFERENCE_LENGTH) -> Any:
    """Decode raw JSON before a framework can discard duplicate object keys.

    Call the appropriate shape parser afterwards. Transport must additionally
    bound its body while reading; this function cannot undo an oversized read.
    """
    if type(raw) not in (str, bytes):
        _fail("invalid_json_type", "$")
    if len(raw) > MAX_DEMANDS_BYTES:
        _fail("payload_limit_exceeded", "$")
    try:
        if type(raw) is bytes:
            raw = raw.decode("utf-8")
        if len(raw.encode("utf-8")) > MAX_DEMANDS_BYTES:
            _fail("payload_limit_exceeded", "$")
    except UnicodeError:
        _fail("invalid_unicode", "$")

    duplicates = set()

    def pairs(rows: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in rows:
            if key in result:
                if not workspace_demands:
                    _fail("duplicate_json_key", "$")
                duplicates.add(id(result))
            result[key] = value
        return result

    def integer(text: str) -> int:
        if len(text.lstrip("-")) > 16:
            _fail("number_out_of_range", "$")
        result = int(text)
        if abs(result) > MAX_SAFE_NUMBER:
            _fail("number_out_of_range", "$")
        return result

    def constant(_: str) -> None:
        _fail("invalid_number", "$")

    try:
        value = json.loads(raw, object_pairs_hook=pairs, parse_int=int if workspace_demands else integer,
                           parse_constant=float if workspace_demands else constant)
    except CityDemandValidationError:
        raise
    except (ValueError, RecursionError):
        _fail("invalid_json", "$")
    points = _position_objects(value.get("serviceDemands")) if workspace_demands and type(value) is dict else set()
    if duplicates & points:
        raise ApplicationError(400, "draft.position_invalid", "Demand position requires unique x and y keys")
    if duplicates:
        _fail("duplicate_json_key", "$")
    _bounded_json(value, MAX_DEMANDS_BYTES, points=points, max_text_length=max_text_length)
    return value


def _object(value: Any, required: set[str], optional: set[str], path: str) -> dict:
    if type(value) is not dict:
        _fail("object_required", path)
    if set(value) - required - optional:
        _fail("unknown_field", path)
    if required - set(value):
        _fail("missing_field", path)
    return value


def _reference(value: Any, path: str) -> str:
    if type(value) is not str or not value:
        _fail("reference_required", path)
    # These are opaque identifiers, never URLs, labels or whitespace-normalized text.
    if "://" in value or any(char.isspace() or ord(char) < 32 or 127 <= ord(char) < 160 for char in value):
        _fail("invalid_reference", path)
    return value


def parse_city_demand_request(value: Any) -> dict[str, Any]:
    """Parse the versioned whole-city reference request into a detached DTO."""
    _bounded_json(value, MAX_REQUEST_BYTES)
    obj = _object(value, {"schemaVersion", "requestId", "cityDefinitionRef", "scenarioDemandRef"}, set(), "$")
    if obj["schemaVersion"] != CITY_DEMAND_SCHEMA_VERSION:
        _fail("unsupported_schema_version", "$.schemaVersion")
    city = _object(obj["cityDefinitionRef"], {"cityId", "revision"}, set(), "$.cityDefinitionRef")
    scenario = _object(obj["scenarioDemandRef"], {"scenarioRunId", "revision"}, set(), "$.scenarioDemandRef")
    return {
        "schemaVersion": CITY_DEMAND_SCHEMA_VERSION,
        "requestId": _reference(obj["requestId"], "$.requestId"),
        "cityDefinitionRef": {
            "cityId": _reference(city["cityId"], "$.cityDefinitionRef.cityId"),
            "revision": _reference(city["revision"], "$.cityDefinitionRef.revision"),
        },
        "scenarioDemandRef": {
            "scenarioRunId": _reference(scenario["scenarioRunId"], "$.scenarioDemandRef.scenarioRunId"),
            "revision": _reference(scenario["revision"], "$.scenarioDemandRef.revision"),
        },
    }


def parse_service_demands(value: Any) -> list[dict[str, Any]]:
    """Parse a complete demand array; duplicates are demand IDs, not UE IDs.

    demandId is lifecycle identity metadata, not a sixth user control. An empty
    collection means an explicit empty declaration, not a missing reference;
    the application layer must prove that it is the complete scenario set.
    """
    _bounded_json(value, MAX_DEMANDS_BYTES, points=_position_objects(value))
    if type(value) is not list:
        _fail("array_required", "$")
    result = []
    seen: set[str] = set()
    ue_positions = {}
    serving_by_ue = {}
    for index, row in enumerate(value):
        path = f"$[{index}]"
        obj = _object(row, {"demandId", "ueId", "serviceId", "traffic"}, {"qualityLevel", "continuityRequirement", "position", "servingGnbId", "priority", "useCase"}, path)
        ue_id = _reference(obj["ueId"], f"{path}.ueId")
        serving = _reference(obj["servingGnbId"], f"{path}.servingGnbId") if "servingGnbId" in obj else None
        if serving_by_ue.setdefault(ue_id, serving) != serving:
            raise ApplicationError(400, "draft.serving_gnb_conflict", f"Inconsistent serving gNB for UE at {path}.servingGnbId")
        point = obj.get("position")
        if ue_positions.setdefault(ue_id, point) != point:
            raise ApplicationError(400, "draft.position_conflict", f"Inconsistent positions for UE at {path}.position")
        demand_id = _reference(obj["demandId"], f"{path}.demandId")
        if demand_id in seen:
            _fail("duplicate_demand_id", f"{path}.demandId")
        seen.add(demand_id)
        quality = obj.get("qualityLevel", "基本")
        if type(quality) is not str or quality not in QUALITY_LEVELS:
            _fail("invalid_quality_level", f"{path}.qualityLevel")
        continuity = obj.get("continuityRequirement", STRICT_CONTINUITY)
        if type(continuity) is not str or continuity not in (STRICT_CONTINUITY, OBSERVE_CONTINUITY):
            _fail("invalid_continuity_requirement", f"{path}.continuityRequirement")
        if "useCase" in obj and obj["useCase"] not in ("web", "video", "emergency"):
            _fail("invalid_use_case", f"{path}.useCase")
        priority = obj.get("priority", DEFAULT_PRIORITY)
        if type(priority) is not str or priority not in PRIORITY_LEVELS:
            _fail("invalid_priority", f"{path}.priority")
        traffic = _object(obj["traffic"], {"profileId", "loadParameters"}, set(), f"{path}.traffic")
        parameters = _object(traffic["loadParameters"], set(), {"targetSendRateBps"}, f"{path}.traffic.loadParameters")
        load = {}
        if "targetSendRateBps" in parameters:
            rate = parameters["targetSendRateBps"]
            if type(rate) not in (int, float) or rate <= 0:
                _fail("positive_rate_required", f"{path}.traffic.loadParameters.targetSendRateBps")
            if rate % 1000:
                raise ApplicationError(422, "traffic_rate_not_multiple_of_1000",
                                       "Target send rate must be a multiple of 1000 bps")
            load["targetSendRateBps"] = rate
        result.append({
            "demandId": demand_id,
            "ueId": ue_id,
            **({"position": dict(point)} if point is not None else {}),
            **({"servingGnbId": serving} if serving is not None else {}),
            "serviceId": _reference(obj["serviceId"], f"{path}.serviceId"),
            "traffic": {"profileId": _reference(traffic["profileId"], f"{path}.traffic.profileId"), "loadParameters": load},
            "qualityLevel": quality,
            "continuityRequirement": continuity,
            "priority": priority,
            **({"useCase": obj["useCase"]} if "useCase" in obj else {}),
        })
    return result

from copy import deepcopy
import hashlib


def _error(code: str, path: str) -> None:
    raise CityDemandValidationError(code, path)


def _text(value: Any) -> bool:
    return type(value) is str and bool(value.strip())


def _number(value: Any, *, positive: bool = False) -> bool:
    return type(value) in (int, float) and abs(value) <= MAX_SAFE_NUMBER and math.isfinite(value) and (value > 0 if positive else value >= 0)


# This is a publication schema, not the native city record schema. New metadata
# requires an explicit reviewed DTO extension; it must never silently pass through.
_LIMIT_FIELDS = {
    "decisionDeadlineMs", "modelTimeoutMs", "maxDiscussionRounds", "maxCandidates",
    "maxMessages", "maxPayloadBytes", "maxTokens", "maxToolReads", "maxActions",
}
_TARGET_TEXT = {
    "targetId", "metric", "unit", "comparator", "measurementDefinitionRef",
    "statistic", "direction", "scope", "quantifier",
}
_CONTINUITY_FLAGS = {
    "preserveRegistration", "preservePduSession", "preserveUeIp", "preserveApplicationConnection",
}


def _public_object(value: Any, fields: set[str], path: str) -> None:
    if type(value) is not dict:
        _error("invalid_public_source_type", path)
    if any(type(key) is not str for key in value) or set(value) - fields:
        # Never echo the unknown key, which itself can contain secret material.
        _error("unknown_public_source_field", path)


def _public_scalar(value: Any, kind: str, path: str) -> None:
    # Missing/null profile definitions are retained for needs_definition. Containers
    # are forbidden even in incomplete known fields: no metadata tunnelling.
    if value is None:
        return
    if kind == "text":
        valid = type(value) is str and len(value) <= 256
        if valid:
            try:
                value.encode("utf-8")
            except UnicodeError:
                valid = False
    elif kind == "number":
        valid = type(value) in (int, float) and abs(value) <= MAX_SAFE_NUMBER and math.isfinite(value)
    elif kind == "bool":
        # Wrong scalar types remain incomplete, never executable. Nested objects
        # cannot be published, regardless of the downstream readiness check.
        valid = type(value) in (bool, int) and abs(value) <= MAX_SAFE_NUMBER
    elif kind == "integer":
        valid = type(value) in (int, bool) and abs(value) <= MAX_SAFE_NUMBER
    else:
        valid = False
    if not valid:
        _error("invalid_public_source_type", path)


def _public_fields(value: Any, text: set[str], numbers: set[str], flags: set[str], path: str) -> None:
    _public_object(value, text | numbers | flags, path)
    for key, item in value.items():
        _public_scalar(item, "text" if key in text else "number" if key in numbers else "bool", f"{path}.{key}")


def _public_strings(value: Any, path: str) -> None:
    if type(value) is not list or len(value) > 4096:
        _error("invalid_public_source_type", path)
    for item in value:
        if item is None:
            _error("invalid_public_source_type", path)
        _public_scalar(item, "text", path)


def _public_position(value: Any, path: str) -> None:
    if value is None:
        return
    _public_fields(value, {"unit"}, {"x", "y", "z"}, set(), path)
    if "unit" in value and value["unit"] != "m":
        _error("unsupported_position_unit", path)


def _public_city(city: Any) -> None:
    path = "$.cityDefinition"
    _public_object(city, {"cityId", "coordinates", "ueRoster", "sites", "hosts", "gnbs"}, path)
    coordinates = city.get("coordinates")
    if coordinates is not None:
        _public_object(coordinates, {"system", "unit", "bounds", "displayBounds"}, path + ".coordinates")
        bounds(coordinates)
    if "cityId" in city:
        _public_scalar(city["cityId"], "text", f"{path}.cityId")
    entities = {
        "ueRoster": ({"ueId", "siteId"}, {"serviceIds"}, set()),
        "sites": ({"siteId", "hostId", "kind"}, {"allowedNfTypes"}, {"resourceCap"}),
        "hosts": ({"hostId"}, set(), {"capacity"}),
        "gnbs": ({"gnbId", "siteId", "hostId"}, set(), set()),
    }
    for collection, (text_fields, list_fields, resource_fields) in entities.items():
        if collection not in city:
            continue
        rows = city[collection]
        if type(rows) is not list or len(rows) > 4096:
            _error("invalid_public_source_type", f"{path}.{collection}")
        for index, row in enumerate(rows):
            row_path = f"{path}.{collection}[{index}]"
            _public_object(row, text_fields | list_fields | resource_fields | {"position"}, row_path)
            for key, value in row.items():
                if key in text_fields:
                    _public_scalar(value, "text", f"{row_path}.{key}")
                elif key in list_fields:
                    _public_strings(value, f"{row_path}.{key}")
                elif key in resource_fields:
                    _public_fields(value, set(), {"cpuMillicores", "memoryBytes"}, set(), f"{row_path}.{key}")
                else:
                    _public_position(value, f"{row_path}.position")


def _public_quality(profile: Any, path: str) -> None:
    if profile is None:
        return
    _public_object(profile, {"version", "digest", "targets"}, path)
    for key in ("version", "digest"):
        if key in profile:
            _public_scalar(profile[key], "text", f"{path}.{key}")
    targets = profile.get("targets")
    if targets is None:
        return
    if type(targets) is not list or len(targets) > 128:
        _error("invalid_public_source_type", f"{path}.targets")
    for index, target in enumerate(targets):
        _public_fields(target, _TARGET_TEXT, {"threshold", "windowMs", "coverage"}, set(), f"{path}.targets[{index}]")


def _public_catalog(catalog: Any) -> None:
    if catalog is None:
        return  # The resolver reports catalog_not_pinned.
    path = "$.catalog"
    _public_object(catalog, {"version", "digest", "services"}, path)
    for key in ("version", "digest"):
        if key in catalog:
            _public_scalar(catalog[key], "text", f"{path}.{key}")
    services = catalog.get("services")
    if services is None:
        return
    if type(services) is not dict or len(services) > 4096:
        _error("invalid_public_source_type", f"{path}.services")
    for service_id, service in services.items():
        _public_scalar(service_id, "text", f"{path}.services")
        service_path = f"{path}.services[*]"
        _public_object(service, {"slice", "dnn", "trafficProfiles", "qualityProfiles"}, service_path)
        if "dnn" in service:
            _public_scalar(service["dnn"], "text", f"{service_path}.dnn")
        if service.get("slice") is not None:
            _public_fields(service["slice"], {"sd"}, {"sst"}, set(), f"{service_path}.slice")
        traffic_profiles = service.get("trafficProfiles")
        if traffic_profiles is not None:
            if type(traffic_profiles) is not dict or len(traffic_profiles) > 4096:
                _error("invalid_public_source_type", f"{service_path}.trafficProfiles")
            for profile_id, profile in traffic_profiles.items():
                _public_scalar(profile_id, "text", f"{service_path}.trafficProfiles")
                traffic_path = f"{service_path}.trafficProfiles[*]"
                if type(profile) is dict and "qualityProfiles" in profile:
                    profile = dict(profile)
                    _public_qualities(profile.pop("qualityProfiles"), f"{traffic_path}.qualityProfiles")
                _public_fields(profile, {"protocol", "direction"}, {"minBps", "maxBps", "defaultBps"}, {"supportsTargetSendRate"}, traffic_path)
        _public_qualities(service.get("qualityProfiles"), f"{service_path}.qualityProfiles")


def _public_qualities(quality_profiles: Any, path: str) -> None:
    if quality_profiles is None:
        return
    _public_object(quality_profiles, {"基本", "高品質"}, path)
    for profile in quality_profiles.values():
        _public_quality(profile, f"{path}[*]")


def _validate_public_source(source: dict) -> None:
    _public_object(source, {
        "cityDefinitionRef", "scenarioDemandRef", "cityDefinition",
        "serviceDemands", "catalog", "continuityProfile", "operationProfile", "managementGoals", "automaticOperations",
    }, "$")
    if "automaticOperations" in source and source["automaticOperations"] not in ("scaling", "scaling-with-reconnect", "pcc"):
        _error("invalid_automatic_operations", "$.automaticOperations")
    _public_city(source.get("cityDefinition"))
    _public_catalog(source.get("catalog"))
    continuity = source.get("continuityProfile")
    if continuity is not None:
        if type(continuity) is dict and continuity.get('mode') == 'observe-only':
            # Observation is an explicit, closed contract, not a relaxed strict
            # profile with made-up thresholds or asserted preservation flags.
            _public_fields(continuity, {"version", "digest", "mode", "measurementDefinitionRef"},
                           set(), set(), "$.continuityProfile")
        else:
            _public_fields(continuity, {"version", "digest", "mode", "measurementDefinitionRef"},
                           {"maxOutageMs", "maxPacketLossRatio", "windowMs"}, _CONTINUITY_FLAGS, "$.continuityProfile")
            if continuity.get('mode') not in (None, 'strict'):
                _error('invalid_continuity_mode', '$.continuityProfile.mode')
    operation = source.get("operationProfile")
    if operation is not None:
        _public_object(operation, {"version", "digest", "limits"}, "$.operationProfile")
        for key in ("version", "digest"):
            if key in operation:
                _public_scalar(operation[key], "text", f"$.operationProfile.{key}")
        if operation.get("limits") is not None:
            _public_object(operation["limits"], _LIMIT_FIELDS, "$.operationProfile.limits")
            for key, value in operation["limits"].items():
                _public_scalar(value, "integer", f"$.operationProfile.limits.{key}")


def _pin(profile: Any) -> bool:
    return type(profile) is dict and _text(profile.get("version")) and _text(profile.get("digest"))


def _target_complete(target: Any) -> bool:
    return type(target) is dict and all(_text(target.get(key)) for key in (
        "targetId", "metric", "unit", "measurementDefinitionRef", "statistic", "direction",
    )) and target.get("comparator") in ("lte", "gte") and _number(target.get("threshold")) and _number(target.get("windowMs"), positive=True)


def _quality_complete(profile: Any) -> bool:
    if not _pin(profile) or type(profile.get("targets")) is not list or not profile["targets"]:
        return False
    targets = profile["targets"]
    return all(_target_complete(t) for t in targets) and len({t["targetId"] for t in targets}) == len(targets)


def _quality_at_rate(quality: dict, rate: Any, traffic: dict) -> dict:
    """Pinned quality profile with the rate target made relative to this demand's send rate."""
    reference = traffic.get("defaultBps")
    scaled = deepcopy(quality)
    if _number(reference, positive=True) and _number(rate, positive=True):
        scaled["targets"] = scale_rate_targets(scaled["targets"], rate, reference, traffic.get("direction"))
    return scaled


def _quality_order(basic: dict, high: dict) -> bool:
    # Different target definitions cannot establish ordering by numeric comparison.
    low = {t["targetId"]: t for t in basic["targets"]}
    high_targets = {t["targetId"]: t for t in high["targets"]}
    if set(low) != set(high_targets):
        return False
    for key, left in low.items():
        right = high_targets[key]
        # Scope, quantifier or later measurement metadata cannot silently differ.
        left_definition = {name: value for name, value in left.items() if name != "threshold"}
        right_definition = {name: value for name, value in right.items() if name != "threshold"}
        if left_definition != right_definition:
            return False
        relaxed = right["threshold"] > left["threshold"] if left["comparator"] == "lte" else right["threshold"] < left["threshold"]
        if relaxed:
            _error("high_quality_target_relaxed", "$.catalog")
    return True


def _continuity_complete(profile: Any, requirement=STRICT_CONTINUITY) -> bool:
    if not _pin(profile):
        return False
    if requirement == OBSERVE_CONTINUITY:
        return (profile.get('mode') == 'observe-only'
                and profile.get('measurementDefinitionRef') == 'cityverse.continuity-observation/v1')
    if requirement != STRICT_CONTINUITY or profile.get('mode') not in (None, 'strict'):
        return False
    flags = ("preserveRegistration", "preservePduSession", "preserveUeIp", "preserveApplicationConnection")
    if any(profile.get(key) is not True for key in flags):
        return False
    return _text(profile.get("measurementDefinitionRef")) and _number(profile.get("maxOutageMs")) and _number(profile.get("maxPacketLossRatio")) and profile["maxPacketLossRatio"] <= 1 and _number(profile.get("windowMs"), positive=True)


def _operation_complete(profile: Any) -> bool:
    if not _pin(profile) or type(profile.get("limits")) is not dict:
        return False
    required = ("decisionDeadlineMs", "modelTimeoutMs", "maxDiscussionRounds", "maxCandidates", "maxMessages", "maxPayloadBytes", "maxTokens", "maxToolReads", "maxActions")
    return all(type(profile["limits"].get(key)) is int and 0 < profile["limits"][key] <= MAX_SAFE_NUMBER for key in required)


def supported_continuity_requirements(profile: Any) -> list[str]:
    return [OBSERVE_CONTINUITY] if _continuity_complete(profile, OBSERVE_CONTINUITY) else [STRICT_CONTINUITY]


def _city_roster(city: Any, city_id: str) -> dict[str, set[str]]:
    if type(city) is not dict or city.get("cityId") != city_id:
        _error("city_definition_mismatch", "$.cityDefinition")
    roster = {}
    collections = [("ueRoster", "ueId"), ("sites", "siteId"), ("hosts", "hostId")]
    if "gnbs" in city:
        collections.append(("gnbs", "gnbId"))
    for name, id_key in collections:
        rows = city.get(name)
        if type(rows) is not list:
            _error("incomplete_city_definition", f"$.cityDefinition.{name}")
        seen = set()
        for row in rows:
            if type(row) is not dict or not _text(row.get(id_key)) or row[id_key] in seen:
                _error("invalid_city_identity", f"$.cityDefinition.{name}")
            seen.add(row[id_key])
            if name == "ueRoster":
                services = row.get("serviceIds")
                if type(services) is not list or any(not _text(s) for s in services) or len(set(services)) != len(services):
                    _error("invalid_service_entitlements", "$.cityDefinition.ueRoster")
                roster[row[id_key]] = set(services)
    return roster


def _expectation(demand):
    """Use the actual receiver targets after directional and workload scaling."""
    obj = {k: demand[k] for k in ("demandId", "ueId", "serviceId")}
    quality = demand.get("resolvedQualityProfile") or {}
    return dict(expectationId=demand["demandId"], expectationObject=obj,
                expectationTargets=quality.get("targets", []))


def resolve_city_intent(request: Any, *, source: Any) -> dict[str, Any]:
    """Resolve exact whole-city references without inference or external I/O.

    Source keys: cityDefinitionRef, scenarioDemandRef, cityDefinition,
    serviceDemands, catalog; optional continuityProfile and operationProfile.
    Catalog contains version/digest and services indexed by serviceId, with slice,
    dnn, trafficProfiles, qualityProfiles. Missing approved definitions are kept
    as needs_definition; identity/authorization/mapping conflicts are rejected.
    """
    requested = parse_city_demand_request(request)
    if type(source) is not dict:
        _error("source_not_authorized", "$")
    for key in ("cityDefinitionRef", "scenarioDemandRef"):
        if source.get(key) != requested[key]:
            _error("source_revision_mismatch", f"$.{key}")
    _validate_public_source(source)
    city = source.get("cityDefinition")
    roster = _city_roster(city, requested["cityDefinitionRef"]["cityId"])
    if "serviceDemands" not in source:
        _error("missing_service_demands", "$.serviceDemands")
    demands = parse_service_demands(source["serviceDemands"])
    for index, demand in enumerate(demands):
        if "position" in demand:
            try:
                position(demand["position"], city["coordinates"])
            except ValueError:
                raise ApplicationError(400, "draft.position_out_of_bounds",
                                       f"Position outside city bounds at serviceDemands[{index}].position") from None
    catalog = source.get("catalog")
    if not _pin(catalog) or type(catalog.get("services")) is not dict:
        _error("catalog_not_pinned", "$.catalog")
    missing = []
    resolved = []
    continuity = source.get("continuityProfile")
    operation = source.get("operationProfile")
    continuity_ready = all(_continuity_complete(continuity, demand['continuityRequirement'])
                           for demand in demands) if demands else _continuity_complete(continuity)
    if not continuity_ready:
        missing.append("continuity_measurement_definition_missing")
    if not _operation_complete(operation):
        missing.append("operation_limits_definition_missing")
    for demand in demands:
        ue_id, service_id = demand["ueId"], demand["serviceId"]
        if ue_id not in roster:
            _error("unknown_ue", "$.serviceDemands")
        if service_id not in roster[ue_id]:
            _error("service_not_entitled", "$.serviceDemands")
        service = catalog["services"].get(service_id)
        if type(service) is not dict:
            _error("unknown_service", "$.serviceDemands")
        if not _text(service.get("dnn")) or type(service.get("slice")) is not dict or not service["slice"]:
            missing.append(f"service_mapping_missing:{demand['demandId']}")
        profiles = service.get("trafficProfiles")
        profile_id = demand["traffic"]["profileId"]
        traffic = profiles.get(profile_id) if type(profiles) is dict else None
        if type(traffic) is not dict:
            _error("unknown_traffic_profile", "$.serviceDemands")
        support = traffic.get("supportsTargetSendRate")
        load = demand["traffic"]["loadParameters"]
        selected = load.get("targetSendRateBps")
        if support is False and selected is not None:
            _error("traffic_rate_not_editable", "$.serviceDemands")
        rate = selected if selected is not None else traffic.get("defaultBps")
        traffic_ready = type(support) is bool and all(_text(traffic.get(key)) for key in ("protocol", "direction")) and _number(rate, positive=True)
        if support is True:
            lower, upper = traffic.get("minBps"), traffic.get("maxBps")
            if not _number(lower, positive=True) or not _number(upper, positive=True) or lower > upper:
                traffic_ready = False
            elif _number(rate, positive=True) and not lower <= rate <= upper:
                raise ApplicationError(422, "traffic_rate_out_of_catalog_range",
                                       "Target send rate is outside the catalog range")
        if not traffic_ready:
            missing.append(f"traffic_definition_missing:{demand['demandId']}")
        quality_profiles = traffic.get("qualityProfiles") or service.get("qualityProfiles")
        quality_profiles = quality_profiles if type(quality_profiles) is dict else {}
        quality = quality_profiles.get(demand["qualityLevel"])
        quality_ready = _quality_complete(quality)
        if not quality_ready:
            missing.append(f"quality_definition_missing:{demand['demandId']}")
        basic, high = quality_profiles.get("基本"), quality_profiles.get("高品質")
        if not (_quality_complete(basic) and _quality_complete(high)) or not _quality_order(basic, high):
            missing.append(f"quality_levels_not_comparable:{demand['demandId']}")
        resolved.append({
            **deepcopy(demand),
            "serviceMapping": {"slice": deepcopy(service.get("slice")), "dnn": service.get("dnn")},
            "catalogRef": {"version": catalog["version"], "digest": catalog["digest"]},
            "resolvedTraffic": deepcopy({**{k: v for k, v in traffic.items() if k != "qualityProfiles"},
                                         "targetSendRateBps": rate}) if traffic_ready else None,
            "resolvedQualityProfile": _quality_at_rate(quality, rate, traffic) if quality_ready else None,
            "resolvedContinuityProfile": deepcopy(continuity) if _continuity_complete(
                continuity, demand['continuityRequirement']) else None,
        })
    goals = {}
    if "managementGoals" in source:
        from backend.onprem.domain.intents.management_goals import apply_management_goals
        apply_management_goals(source["managementGoals"], resolved)
        goals = {"managementGoals": deepcopy(source["managementGoals"])}
    # A content identity is not an authorization token and never grants mutation.
    identity = {"request": requested, "source": source}
    try:
        encoded = json.dumps(identity, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError, UnicodeError, RecursionError):
        _error("invalid_source_json", "$")
    canonical_digest = hashlib.sha256(encoded).hexdigest()
    return {
        "schemaVersion": "cityverse.system-intent/v1",
        "intentId": f"city-intent-{canonical_digest}",
        "requestRef": requested["requestId"],
        "cityDefinitionRef": deepcopy(requested["cityDefinitionRef"]),
        "scenarioDemandRef": deepcopy(requested["scenarioDemandRef"]),
        "managementScope": {"kind": "whole-city", "cityId": city["cityId"]},
        "cityDefinition": deepcopy(city),
        "serviceDemands": resolved,
        "intentExpectations": [_expectation(d) for d in resolved],
        **goals,
        "hardConstraints": {
            "allowedNfTypes": ["UPF"], "noPreemption": True,
            "continuityRequirement": (OBSERVE_CONTINUITY if demands and all(
                demand['continuityRequirement'] == OBSERVE_CONTINUITY for demand in demands)
                else STRICT_CONTINUITY),
            # Write safety is not a measured preservation claim. Observing a
            # connection never authorizes reconstruction or deregistration.
            "preserveRegistration": True, "preservePduSession": True,
            "preserveUeIp": True, "preserveApplicationConnection": True,
        },
        "allowedActions": [],
        "operationProfile": deepcopy(operation),
        "resolutionStatus": "needs_definition" if missing else "ready",
        "executable": False,
        "reasonCodes": list(dict.fromkeys(missing)) + ["execution_pipeline_not_commissioned"],
        "canonicalDigest": canonical_digest,
    }
