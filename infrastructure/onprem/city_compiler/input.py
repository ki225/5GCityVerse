"""Closed file boundary: YAML/JSON documents are data, never executable config."""
import json
import math
from pathlib import Path

import yaml


class UniqueLoader(getattr(yaml, 'CSafeLoader', yaml.SafeLoader)):
    pass


def unique_mapping(loader, node, deep=False):
    result = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if not isinstance(key, str) or key in result:
            raise ValueError("configuration keys must be unique strings")
        result[key] = loader.construct_object(value_node, deep=deep)
    return result


UniqueLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, unique_mapping)


def load(path):
    raw=Path(path).read_text(encoding="utf-8")
    # Commission and source-fence documents are JSON. Avoid repeatedly parsing
    # large JSON manifests through the pure-Python YAML scanner, while retaining
    # duplicate-key rejection and the existing safe YAML data boundary.
    def unique_pairs(pairs):
        result={}
        for key,value in pairs:
            if key in result:raise ValueError('configuration keys must be unique strings')
            result[key]=value
        return result
    def invalid_constant(value):
        raise ValueError('JSON configuration numbers must be finite')
    def finite_float(value):
        number=float(value)
        if not math.isfinite(number):invalid_constant(value)
        return number
    if raw.lstrip().startswith(('{','[')):
        try:
            return json.loads(raw,object_pairs_hook=unique_pairs,parse_constant=invalid_constant,parse_float=finite_float)
        except json.JSONDecodeError:
            pass  # Flow-style YAML remains an explicitly supported data format.
    return yaml.load(raw, Loader=UniqueLoader)


def load_city(path, *, reader=load):
    path = Path(path).resolve(strict=True)
    raw = reader(path)
    required = {"schemaVersion", "definition", "profileFiles", "runtimeProfileFile"}
    if not isinstance(raw, dict) or set(raw) != required:
        raise ValueError("city input requires exactly schemaVersion, definition, profileFiles, runtimeProfileFile")
    if raw["schemaVersion"] != "cityverse.city-input/v1":
        raise ValueError("unsupported city input schema")
    if not isinstance(raw["profileFiles"], list) or not raw["profileFiles"]:
        raise ValueError("profileFiles must explicitly name the operator profile catalog")
    def reference(value):
        if not isinstance(value, str) or not value.strip():
            raise ValueError("profile file reference must be a nonempty path")
        return (path.parent / value).resolve(strict=True)
    profiles = []
    for name in raw["profileFiles"]:
        records = reader(reference(name))
        if not isinstance(records, list):
            raise ValueError("profile file must contain records {ref,version,kind,data}")
        profiles.extend(records)
    return raw["definition"], profiles, reader(reference(raw["runtimeProfileFile"]))


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
