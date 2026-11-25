"""T08 untrusted demand DTOs, independent of transport and runtime adapters.

Parsing proves shape only, never authority, catalog applicability, completeness,
quality attainment or continuity capability. References must subsequently resolve
to exact authorized versions. An empty loadParameters object is not an executable
default: the trusted traffic catalog must determine whether a rate is required.
Limits below are wire/resource safety bounds, not service quality targets.
"""
from __future__ import annotations

import json
import math
from typing import Any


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


def _bounded_json(value: Any, max_bytes: int) -> None:
    """Reject non-JSON Python values before serializing a bounded shallow tree."""
    remaining = MAX_JSON_NODES

    def visit(item: Any, depth: int) -> None:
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
                visit(child, depth + 1)
        elif kind is list:
            if len(item) > MAX_SERVICE_DEMANDS:
                _fail("collection_limit_exceeded", "$")
            for child in item:
                visit(child, depth + 1)
        elif kind is str:
            if len(item) > MAX_REFERENCE_LENGTH:
                _fail("string_limit_exceeded", "$")
            try:
                item.encode("utf-8")
            except UnicodeEncodeError:
                _fail("invalid_unicode", "$")
        elif kind is int:
            if abs(item) > MAX_SAFE_NUMBER:
                _fail("number_out_of_range", "$")
        elif kind is float:
            if not math.isfinite(item) or abs(item) > MAX_SAFE_NUMBER:
                _fail("invalid_number", "$")
        elif item is not None and kind is not bool:
            _fail("invalid_json_type", "$")

    visit(value, 0)
    encoded = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    if len(encoded.encode("utf-8")) > max_bytes:
        _fail("payload_limit_exceeded", "$")


def decode_city_demand_json(raw: str | bytes) -> Any:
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

    def pairs(rows: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in rows:
            if key in result:
                _fail("duplicate_json_key", "$")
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
        value = json.loads(raw, object_pairs_hook=pairs, parse_int=integer, parse_constant=constant)
    except CityDemandValidationError:
        raise
    except (ValueError, RecursionError):
        _fail("invalid_json", "$")
    _bounded_json(value, MAX_DEMANDS_BYTES)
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
    _bounded_json(value, MAX_DEMANDS_BYTES)
    if type(value) is not list:
        _fail("array_required", "$")
    result = []
    seen: set[str] = set()
    for index, row in enumerate(value):
        path = f"$[{index}]"
        obj = _object(row, {"demandId", "ueId", "serviceId", "traffic"}, {"qualityLevel", "continuityRequirement"}, path)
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
        traffic = _object(obj["traffic"], {"profileId", "loadParameters"}, set(), f"{path}.traffic")
        parameters = _object(traffic["loadParameters"], set(), {"targetSendRateBps"}, f"{path}.traffic.loadParameters")
        load = {}
        if "targetSendRateBps" in parameters:
            rate = parameters["targetSendRateBps"]
            if type(rate) not in (int, float) or rate <= 0:
                _fail("positive_rate_required", f"{path}.traffic.loadParameters.targetSendRateBps")
            load["targetSendRateBps"] = rate
        result.append({
            "demandId": demand_id,
            "ueId": _reference(obj["ueId"], f"{path}.ueId"),
            "serviceId": _reference(obj["serviceId"], f"{path}.serviceId"),
            "traffic": {"profileId": _reference(traffic["profileId"], f"{path}.traffic.profileId"), "loadParameters": load},
            "qualityLevel": quality,
            "continuityRequirement": continuity,
        })
    return result
