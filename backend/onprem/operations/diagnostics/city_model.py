"""Explicit read-only CLI. Exit 0 valid/planned, 2 invalid/blocked, 3 malformed input."""
import argparse
import json
from pathlib import Path
import sys

import msgspec
import yaml

from backend.onprem.domain.city.observations import CitySnapshot
from backend.onprem.domain.city.profiles import ProfileCatalog, profile_record
from backend.onprem.orchestration.census.city_model import CityModelService


def load(path: str) -> object:
    text = Path(path).read_text(encoding="utf-8")
    return json.loads(text) if Path(path).suffix.lower() == ".json" else yaml.safe_load(text)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="City read-only model; never deploys or probes")
    parser.add_argument("operation", choices=("validate", "plan", "read", "capacity", "candidates",
                                              "validate-scenario", "plan-startup", "read-startup", "read-application", "read-lifecycle"))
    parser.add_argument("--definition")
    parser.add_argument("--profiles")
    parser.add_argument("--snapshot")
    parser.add_argument("--snapshot-revision")
    parser.add_argument("--city-id")
    parser.add_argument("--policy-ref")
    parser.add_argument("--query")
    parser.add_argument("--scenario")
    parser.add_argument("--scenario-run-id")
    parser.add_argument("--endpoint-id")
    parser.add_argument("--scenario-authority-db")
    args = parser.parse_args(argv)
    try:
        records = load(args.profiles) if args.profiles else []
        if not isinstance(records, list):
            raise ValueError("profiles file must contain a list of {ref,version,kind,data} records")
        catalog = ProfileCatalog(tuple(profile_record(p["ref"], p["version"], p["kind"], p["data"]) for p in records))
        snapshots = (msgspec.convert(load(args.snapshot), type=CitySnapshot, strict=True),) if args.snapshot else ()
        scenario = load(args.scenario) if args.scenario else None
        lifecycle_reader = None
        if args.operation == "read-lifecycle" and args.scenario_authority_db:
            from backend.onprem.storage.scenario.lifecycle_reader import ScenarioLifecycleReader
            lifecycle_reader = ScenarioLifecycleReader.open_existing(args.scenario_authority_db)
        service = CityModelService(catalog, snapshots, scenarios=(scenario,) if scenario is not None else (),
                                   lifecycle_reader=lifecycle_reader)
        if args.operation == "read":
            if not args.city_id or not args.snapshot_revision or not args.snapshot:
                raise ValueError("read requires --city-id, --snapshot and --snapshot-revision")
            result = service.read_snapshot(args.city_id, args.snapshot_revision)
            code = 0 if hasattr(result, "issues") and not result.issues else 2
        else:
            if not args.definition or not args.profiles:
                raise ValueError("validate/plan require --definition and --profiles")
            validation = service.validate_definition(load(args.definition))
            result = validation
            code = 0 if validation.valid else 2
            if args.operation == "read-lifecycle" and validation.valid:
                if not args.snapshot_revision or not args.snapshot or not args.scenario_run_id:
                    raise ValueError("read-lifecycle requires --snapshot, --snapshot-revision and --scenario-run-id")
                result = service.read_scenario_lifecycle(validation.normalized, args.snapshot_revision, args.scenario_run_id)
                code = 0 if hasattr(result, "data") and result.data.status == "known" else 2
            elif args.operation == "read-application" and validation.valid:
                if not args.snapshot_revision or not args.snapshot:
                    raise ValueError("read-application requires --snapshot and --snapshot-revision")
                result = service.read_application_runtime(validation.normalized, args.snapshot_revision,
                    scenario_run_id=args.scenario_run_id, endpoint_id=args.endpoint_id)
                code = 0 if hasattr(result, "data") and result.data.status == "known" else 2
            elif args.operation in ("validate-scenario", "plan-startup", "read-startup") and validation.valid:
                if scenario is None:
                    raise ValueError("scenario operations require --scenario")
                if args.operation == "validate-scenario":
                    result = service.validate_scenario_references(validation.normalized, scenario)
                    code = 0 if result.valid else 2
                else:
                    if not args.snapshot_revision or not args.snapshot:
                        raise ValueError("startup operations require --snapshot and --snapshot-revision")
                    result = (service.plan_scenario_startup(validation.normalized, args.snapshot_revision, scenario)
                              if args.operation == "plan-startup" else service.read_scenario_startup(
                                  validation.normalized, args.snapshot_revision, scenario["scenarioRunId"]))
                    code = 0 if hasattr(result, "data") and getattr(result.data, "status", None) in (
                        "planned", "partial", "complete", "no-ues") else 2
            elif args.operation == "plan" and validation.valid:
                result = service.build_bootstrap_plan(validation.normalized, args.snapshot_revision)
                code = 0 if result.status == "planned" else 2
            elif args.operation in ("capacity", "candidates") and validation.valid:
                if not args.snapshot_revision:
                    raise ValueError("capacity/candidates require --snapshot-revision")
                if args.operation == "capacity":
                    if not args.policy_ref:
                        raise ValueError("capacity requires --policy-ref")
                    result = service.read_capacity(validation.normalized, args.snapshot_revision, args.policy_ref)
                    code = 0 if hasattr(result, "data") and result.data.status == "known" else 2
                else:
                    if not args.query:
                        raise ValueError("candidates requires --query")
                    result = service.query_nf_candidates(validation.normalized, args.snapshot_revision, load(args.query))
                    code = 0 if hasattr(result, "data") and (result.data.eligible_serving_instances or result.data.eligible_placement_sites) else 2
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
