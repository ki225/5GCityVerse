"""Compile one explicit city entrypoint; invalid input emits no Helm values."""
import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
import sys

import msgspec
import yaml

from .compiler import compile_city
from .input import load, load_city


def merge(base, overlay):
    result = deepcopy(base)
    for key, value in overlay.items():
        result[key] = merge(result[key], value) if isinstance(value, dict) and isinstance(result.get(key), dict) else deepcopy(value)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--city", required=True)
    parser.add_argument("--base-values", required=True)
    parser.add_argument("--values", action="append", default=[])
    parser.add_argument("--upf-profile", required=True)
    args = parser.parse_args(argv)
    try:
        if os.environ.get("CITYVERSE_CITY_INPUTS_FILE"):
            from .authority import from_environment
            values, authority = from_environment()
            actual = [str(Path(p).resolve(strict=True)) for p in (args.city, args.base_values, args.upf_profile, *args.values)]
            expected = [authority[k] for k in ("cityInput", "baseValues", "upfProfile")] + authority["overlays"]
            if actual != expected:
                raise ValueError("compiler paths differ from selected city inputs")
            sys.stdout.write(json.dumps(values, indent=2, allow_nan=False) + "\n")
            return 0
        definition, records, runtime = load_city(args.city)
        base = load(args.base_values)
        for path in args.values:
            overlay = load(path)
            if set(overlay.get("city", {})) - {"placement"} or "bootstrap" in overlay or "compiledCity" in overlay:
                raise ValueError("city/bootstrap overrides are retired; edit the metre definition/profile authority")
            base = merge(base, overlay)
        base["bootstrap"]["upf"] = load(args.upf_profile)
        values = compile_city(definition, records, runtime, base)
        # One complete buffered document, only after all validation succeeded.
        # JSON is valid Helm values YAML and quotes x/y keys. Helm's YAML 1.1
        # decoder otherwise coerces an unquoted coordinate key `y` to boolean.
        sys.stdout.write(json.dumps(values, indent=2, allow_nan=False) + "\n")
        return 0
    except (ValueError, TypeError, KeyError, OSError, msgspec.ValidationError, yaml.YAMLError) as exc:
        print(json.dumps({"error": "invalid-city-compilation", "reason": str(exc)}), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
