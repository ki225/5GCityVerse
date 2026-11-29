"""Explicit read-only CLI. Exit 0 valid/planned, 2 invalid/blocked, 3 malformed input."""
import argparse
import json
from pathlib import Path
import sys

import msgspec
import yaml

from backend.onprem.domain.city.profiles import ProfileCatalog, profile_record


def load(path: str) -> object:
    text = Path(path).read_text(encoding="utf-8")
    return json.loads(text) if Path(path).suffix.lower() == ".json" else yaml.safe_load(text)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate a city or scenario definition")
    parser.add_argument("operation", choices=("validate", "validate-scenario"))
    parser.add_argument("--definition", required=True)
    parser.add_argument("--profiles", required=True)
    parser.add_argument("--scenario")
    args = parser.parse_args(argv)
    try:
        records = load(args.profiles) if args.profiles else []
        if not isinstance(records, list):
            raise ValueError("profiles file must contain a list of {ref,version,kind,data} records")
        catalog = ProfileCatalog(tuple(profile_record(p["ref"], p["version"], p["kind"], p["data"]) for p in records))
        from backend.onprem.domain.city.validation import validate_definition
        from backend.onprem.domain.city.scenario import validate_scenario_references
        result = validate_definition(load(args.definition), catalog)
        if args.operation == 'validate-scenario' and result.valid:
            if not args.scenario:
                raise ValueError('--scenario is required')
            result = validate_scenario_references(result.normalized, load(args.scenario), catalog)
        code = 0 if result.valid else 2
        # Do not leak profile payloads or credential reference rosters in public diagnostics.
        output = msgspec.to_builtins(result)
        if isinstance(output, dict) and output.get("normalized"):
            output["normalized"].pop("profiles", None)
        print(json.dumps(output, ensure_ascii=False, allow_nan=False))
        return code
    except (OSError, ValueError, TypeError, KeyError, msgspec.DecodeError, yaml.YAMLError) as exc:
        print(json.dumps({"error": {"code": "invalid-input", "reason": str(exc)}}), file=sys.stderr)
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
