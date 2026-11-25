"""Native backend environment for ``scripts/setup.sh --start --native`` (stdlib only).

The backend enables the native runtime, AI action providers and city
infrastructure only when a fixed set of switches and operator files is present.
Without them every native port answers a generic ``not_configured``. This module
sets the fixed switches and checks each operator-supplied value up front, naming
the exact missing item and how to produce it.

Sources of each requirement (current code, not the retired launcher):
- switches: orchestration/bootstrap.py scenario_runtime_enabled,
  configured_round_coordinator, configured_driver; policy/pcf_http.py
- commission/deployment/observation files: orchestration/bootstrap_contract.py
  configured_commission / configured_deployment_sources / configured_observation_sources
- KUBECONFIG: orchestration/bootstrap.py configured_round_coordinator
- city inputs: infrastructure/onprem/city_compiler/authority.py from_environment
- host admission policy and journals: storage/core/host_admission.py host_admission_gate,
  operations/deployment/native_runtime.py stage_source_configuration
- intent configuration: intents/configuration.py, orchestration/intent_setup.py
  (_policy, _managed_policy, configured_resource_providers)
- city infrastructure policy: orchestration/city_infrastructure.py
- policy journal inventory: orchestration/bootstrap.py runtime_policy_clear,
  policy/safety.py policy_inventory_clear
- OpenAI model: backend/onprem/model_client.py ALLOWED_MODEL

Values are never printed; only variable names, paths' problems and fixes.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

EXAMPLE = "infrastructure/onprem/examples/city-20ue"

FIXED = {
    "CITYVERSE_ONPREM_RUNTIME": "kubeadm",
    "CITYVERSE_ONPREM_EVIDENCE_MODE": "native",
    "CITYVERSE_ONPREM_UE_MUTATIONS_ENABLED": "true",
    "CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED": "true",
    "CITYVERSE_ONPREM_RAN_BACKEND": "free-ran-ue",
    "CITYVERSE_ONPREM_PROFILE": "wsl-kubeadm",
}

STAGED = "written by native_runtime --stage-sources; pass --native-environment <dir>/environment.json [note 1]"
STAGED_NOTE = ("[note 1] python -m backend.onprem.operations.deployment.native_runtime --stage-sources "
               "--current-city-inputs <city-inputs.json> --commission-template <commission-template.json> "
               "--deployment-sources-template <deployment-sources.json> --chart-directory infrastructure/onprem "
               "--output-directory <new dir>; city-inputs.json and commission-template.json come from "
               f"`python {EXAMPLE}/generate.py materialize --context <ctx> --output <dir>`")

# Keys that native_runtime --stage-sources writes into environment.json.
STAGED_KEYS = ("CITYVERSE_T01_BOOTSTRAP_COMMISSION_FILE", "CITYVERSE_T01_DEPLOYMENT_SOURCES_FILE",
               "CITYVERSE_T01_OBSERVATION_SOURCES_FILE", "CITYVERSE_CITY_INPUTS_FILE",
               "CITYVERSE_HOST_ADMISSION_POLICY_FILE", "CITYVERSE_ONPREM_UE_STATE_FILE",
               "CITYVERSE_LOCAL_STATE_FILE", "KUBECONFIG")


def _placeholder(document, path="$"):
    """First unfilled template value (strings starting REPLACE_), or None."""
    if isinstance(document, str):
        return path if document.startswith("REPLACE_") else None
    items = document.items() if isinstance(document, dict) else enumerate(document) if isinstance(document, list) else ()
    for key, value in items:
        found = _placeholder(value, f"{path}.{key}" if isinstance(key, str) else f"{path}[{key}]")
        if found:
            return found
    return None


def _json_file(value):
    path = Path(value)
    if not path.is_absolute():
        return None, "must be an absolute path"
    if path.is_symlink() or not path.is_file():
        return None, f"file does not exist: {path}"
    try:
        document = json.loads(path.read_bytes())
    except (OSError, ValueError) as error:
        return None, f"unreadable JSON ({type(error).__name__}): {path}"
    found = _placeholder(document)
    if found:
        return None, f"unfilled template value at {found} in {path}"
    return document, None


def _schema(field, expected):
    def check(value):
        document, problem = _json_file(value)
        if problem:
            return problem
        if not isinstance(document, dict) or document.get(field) != expected:
            return f"{field} must be {expected!r}"
        return None
    return check


def _absolute_file(value):
    path = Path(value)
    if not path.is_absolute():
        return "must be an absolute path"
    if not path.is_file():
        return f"file does not exist: {path}"
    return None


def _writable_path(value):
    path = Path(value)
    if not path.is_absolute():
        return "must be an absolute path"
    if not path.parent.is_dir():
        return f"parent directory does not exist: {path.parent}"
    return None


def _intent_configuration(value):
    document, problem = _json_file(value)
    if problem:
        return problem
    if not isinstance(document, dict) or document.get("schema") != "cityverse.intent-configuration/v1":
        return "schema must be 'cityverse.intent-configuration/v1'"
    missing = []
    qos = document.get("providers", {}).get("qos") if isinstance(document.get("providers"), dict) else None
    if not isinstance(qos, dict) or not qos.get("origin"):
        missing.append("providers.qos.origin (SMF QER controller; city infrastructure needs update_qos)")
    if not isinstance(document.get("budgets"), dict) or not document["budgets"]:
        missing.append("budgets (without it no planner is built)")
    if not isinstance(document.get("targets"), list) or not document["targets"]:
        missing.append("targets")
    authority = document.get("authority")
    for name in ("priority_policy_ids", "degradation_policy_ids", "resource_budget_ids"):
        values = authority.get(name) if isinstance(authority, dict) else None
        if not isinstance(values, list) or len(values) != 1:
            missing.append(f"authority.{name} (exactly one id)")
    iteration = document.get("scenario_ai_iteration")
    keys = {"revision", "decisionTimeoutSeconds", "observationTimeoutSeconds", "actionTimeoutSeconds",
            "verificationTimeoutSeconds", "receiptValiditySeconds", "measurementProtocol", "allowedActions"}
    if not isinstance(iteration, dict) or set(iteration) != keys:
        missing.append("scenario_ai_iteration (exactly: " + ", ".join(sorted(keys)) + ")")
    elif not set(iteration["allowedActions"] or ()) <= {"resize_nf", "update_qos", "scale_nf", "reattach_ue"}:
        missing.append("scenario_ai_iteration.allowedActions must be a subset of resize_nf, update_qos, scale_nf, reattach_ue")
    return "missing " + "; ".join(missing) if missing else None


def _policy_inventory(value):
    document, problem = _json_file(value)
    if problem:
        return problem
    journals = document.get("journals") if isinstance(document, dict) else None
    if document.get("version") != 1 or not isinstance(journals, list) or not journals:
        return "needs {\"version\": 1, \"journals\": [<absolute AF policy journal sqlite paths>]} (non-empty)"
    bad = [j for j in journals if not isinstance(j, str) or not Path(j).is_absolute() or not Path(j).is_file()]
    if bad:
        return f"{len(bad)} journal path(s) are not existing absolute files"
    return None


def _nonempty(value):
    return None if value.strip() else "must not be empty"


def _openai_model(value):
    return None if value == "gpt-5.5" else "backend accepts only OPENAI_MODEL=gpt-5.5 (model_client.py)"


# (name, validator, how to produce it)
REQUIRED = (
    ("KUBECONFIG", _absolute_file,
     "export KUBECONFIG=<absolute kubeconfig shared with the native driver>, e.g. /etc/kubernetes/admin.conf"),
    ("CITYVERSE_T01_BOOTSTRAP_COMMISSION_FILE", _schema("schemaVersion", "cityverse.bootstrap-commission/v1"), STAGED),
    ("CITYVERSE_T01_DEPLOYMENT_SOURCES_FILE", _schema("schemaVersion", "cityverse.deployment-sources/v2"), STAGED),
    ("CITYVERSE_T01_OBSERVATION_SOURCES_FILE", _schema("schemaVersion", "cityverse.observation-sources/v2"), STAGED),
    ("CITYVERSE_CITY_INPUTS_FILE", _schema("schemaVersion", "cityverse.city-inputs/v1"),
     f"`python {EXAMPLE}/generate.py materialize --context <ctx> --output <dir>` writes <dir>/city-inputs.json"),
    ("CITYVERSE_HOST_ADMISSION_POLICY_FILE", _absolute_file, STAGED),
    ("CITYVERSE_ONPREM_UE_STATE_FILE", _writable_path, STAGED + " (journalPaths.runtime-generations)"),
    ("CITYVERSE_LOCAL_STATE_FILE", _writable_path, STAGED),
    ("CITYVERSE_INTENT_CONFIG_FILE", _intent_configuration,
     f"copy {EXAMPLE}/operator/intent-configuration.example.json, fill origins/targets, set the absolute path"),
    ("CITYVERSE_ONPREM_CITY_INFRASTRUCTURE_POLICY_FILE", _schema("schema_version", "cityverse.infrastructure-policy/v2"),
     f"copy {EXAMPLE}/operator/city-infrastructure-policy.example.json, fill live cluster/namespace/target UIDs"),
    ("CITYVERSE_ONPREM_POLICY_JOURNAL_INVENTORY", _policy_inventory,
     f"copy {EXAMPLE}/operator/policy-journal-inventory.example.json, list the AF policy journal files"),
    ("OPENAI_API_KEY", _nonempty, "set OPENAI_API_KEY in the environment or --env-file"),
    ("OPENAI_MODEL", _openai_model, "set OPENAI_MODEL=gpt-5.5 (the launcher defaults it when unset)"),
)


def build_native_environment(env, staged=None):
    """Return (environment, problems). ``env`` is never mutated."""
    result = dict(env)
    problems = []
    result.setdefault("OPENAI_MODEL", "gpt-5.5")
    for key, value in (staged or {}).items():
        if key not in STAGED_KEYS or not isinstance(value, str) or not Path(value).is_absolute():
            problems.append(f"--native-environment: unexpected or non-absolute entry {key}")
            continue
        if key in result and result[key] != value:
            problems.append(f"{key}: set both in the environment and --native-environment with different values;"
                            " remove one")
            continue
        result[key] = value
    for key, value in FIXED.items():
        if key in result and result[key] != value:
            problems.append(f"{key}: native mode requires {value!r}; unset it or set it to {value!r}")
        result[key] = value
    for key, check, fix in REQUIRED:
        value = result.get(key)
        if value is None or value == "":
            problems.append(f"{key}: missing -> {fix}")
            continue
        problem = check(value)
        if problem:
            problems.append(f"{key}: {problem} -> {fix}")
    return result, problems


def deep_problems(environment):
    """Load the commission with the real backend loader; report its exact refusal."""
    try:
        from backend.onprem.orchestration.bootstrap_contract import load_commission
    except ImportError as error:
        return [f"backend import failed ({error.name}); install backend/onprem/requirements.txt"]
    try:
        commission = load_commission(environment["CITYVERSE_T01_BOOTSTRAP_COMMISSION_FILE"])
    except (ValueError, TypeError, KeyError, OSError) as error:
        return [f"CITYVERSE_T01_BOOTSTRAP_COMMISSION_FILE: commission rejected: {error}"]
    problems = []
    identity = commission.city.profile(commission.city.definition.ues.identity_profile_ref, "identity")
    if commission.count and identity.resident_pod is None:
        problems.append("commission identity profile lacks residentPod; configured_driver refuses the native driver")
    return problems


def read_staged(path):
    if path is None:
        return None
    document, problem = _json_file(str(Path(path).resolve()))
    if problem:
        raise ValueError(f"--native-environment: {problem}")
    if not isinstance(document, dict):
        raise ValueError("--native-environment: JSON object required")
    return document


def format_problems(problems):
    lines = ["Native backend is not configured; fix the following before starting:"]
    lines += [f"  - {line}" for line in problems]
    if any("[note 1]" in line for line in problems):
        lines.append(STAGED_NOTE)
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Check (dry-run) the native backend environment")
    parser.add_argument("--env-file", type=Path, help="dotenv file; values are read, never printed")
    parser.add_argument("--native-environment", type=Path,
                        help="environment.json produced by native_runtime --stage-sources")
    parser.add_argument("--deep", action="store_true", help="also load the commission with the backend loader")
    args = parser.parse_args(argv)
    base = {}
    if args.env_file is not None:
        # Same literal dotenv reader as the launcher (Linux only: it imports fcntl).
        from .service_launcher import dotenv
        base.update(dotenv(args.env_file))
    base.update(os.environ)
    try:
        environment, problems = build_native_environment(base, read_staged(args.native_environment))
    except ValueError as error:
        print(str(error), file=sys.stderr)
        return 2
    if not problems and args.deep:
        problems = deep_problems(environment)
    if problems:
        print(format_problems(problems), file=sys.stderr)
        return 2
    print("Native environment complete: " + ", ".join(sorted(FIXED)) + " set; all required files present")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
