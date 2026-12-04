"""Load the launcher environment and validate its configuration files."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

EXAMPLE = "infrastructure/onprem/examples/city-20ue"

FIXED = {
    "CITYVERSE_ONPREM_RUNTIME": "kubeadm",
    "CITYVERSE_ONPREM_UE_MUTATIONS_ENABLED": "true",
    "CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED": "true",
    "CITYVERSE_ONPREM_RAN_BACKEND": "free-ran-ue",
    "CITYVERSE_ONPREM_PROFILE": "wsl-kubeadm",
}

STAGED = "written by commission_city into environment.json"
STAGED_KEYS = ("CITYVERSE_BOOTSTRAP_COMMISSION_FILE", "CITYVERSE_DEPLOYMENT_SOURCES_FILE",
               "CITYVERSE_OBSERVATION_SOURCES_FILE", "CITYVERSE_CITY_INPUTS_FILE",
               "CITYVERSE_ONPREM_UE_STATE_FILE",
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
    iteration = document.get("scenario_ai_iteration")
    if not isinstance(iteration, dict):
        missing.append("scenario_ai_iteration")
    else:
        for field, default, upper in (("maxRounds", 5, 1000), ("intervalSeconds", 30, 86400)):
            value = iteration.get(field, default)
            if type(value) is not int or not 1 <= value <= upper:
                missing.append(f"scenario_ai_iteration.{field} must be an integer from 1 to {upper}")
    return "missing " + "; ".join(missing) if missing else None


def _nonempty(value):
    return None if value.strip() else "must not be empty"


def _openai_model(value):
    return None if value == "gpt-5.5" else "backend accepts only OPENAI_MODEL=gpt-5.5 (model_client.py)"


# (name, validator, how to produce it)
REQUIRED = (
    ("KUBECONFIG", _absolute_file,
     "export KUBECONFIG=<absolute kubeconfig shared with the driver>, e.g. /etc/kubernetes/admin.conf"),
    ("CITYVERSE_BOOTSTRAP_COMMISSION_FILE", _schema("schemaVersion", "cityverse.bootstrap-commission/v1"), STAGED),
    ("CITYVERSE_DEPLOYMENT_SOURCES_FILE", _schema("schemaVersion", "cityverse.deployment-sources/v2"), STAGED),
    ("CITYVERSE_OBSERVATION_SOURCES_FILE", _schema("schemaVersion", "cityverse.observation-sources/v2"), STAGED),
    ("CITYVERSE_CITY_INPUTS_FILE", _schema("schemaVersion", "cityverse.city-inputs/v1"),
     f"`python {EXAMPLE}/generate.py materialize --context <ctx> --output <dir>` writes <dir>/city-inputs.json"),
    ("CITYVERSE_ONPREM_UE_STATE_FILE", _writable_path, STAGED),
    ("CITYVERSE_LOCAL_STATE_FILE", _writable_path, STAGED),
    ("CITYVERSE_INTENT_CONFIG_FILE", _intent_configuration,
     f"copy {EXAMPLE}/operator/intent-configuration.example.json, fill origins/targets, set the absolute path"),
    ("OPENAI_API_KEY", _nonempty, "set OPENAI_API_KEY in the environment or --env-file"),
    ("OPENAI_MODEL", _openai_model, "set OPENAI_MODEL=gpt-5.5 (the launcher defaults it when unset)"),
)


def build_cluster_environment(env, staged=None):
    """Return (environment, problems). ``env`` is never mutated."""
    result = dict(env)
    problems = []
    result.setdefault("OPENAI_MODEL", "gpt-5.5")
    for key, value in (staged or {}).items():
        if key not in STAGED_KEYS or not isinstance(value, str) or not Path(value).is_absolute():
            problems.append(f"--cluster-environment: unexpected or non-absolute entry {key}")
            continue
        if key in result and result[key] != value:
            problems.append(f"{key}: set both in the environment and --cluster-environment with different values;"
                            " remove one")
            continue
        result[key] = value
    for key, value in FIXED.items():
        if key in result and result[key] != value:
            problems.append(f"{key}: mode requires {value!r}; unset it or set it to {value!r}")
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
        from backend.onprem.runtime.sources.bootstrap_configuration import load_commission
    except ImportError as error:
        return [f"backend import failed ({error.name}); install backend/onprem/operations/deployment/requirements.txt"]
    try:
        commission = load_commission(environment["CITYVERSE_BOOTSTRAP_COMMISSION_FILE"])
    except (ValueError, TypeError, KeyError, OSError) as error:
        return [f"CITYVERSE_BOOTSTRAP_COMMISSION_FILE: commission rejected: {error}"]
    problems = []
    identity = commission.city.profile(commission.city.definition.ues.identity_profile_ref, "identity")
    if commission.count and identity.resident_pod is None:
        problems.append("commission identity profile lacks residentPod; configured_driver refuses the driver")
    return problems


def read_staged(path):
    if path is None:
        return None
    document, problem = _json_file(str(Path(path).resolve()))
    if problem:
        raise ValueError(f"--cluster-environment: {problem}")
    if not isinstance(document, dict):
        raise ValueError("--cluster-environment: JSON object required")
    return document


def format_problems(problems):
    lines = ["Backend is not configured; fix the following before starting:"]
    lines += [f"  - {line}" for line in problems]
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Check (dry-run) the backend environment")
    parser.add_argument("--env-file", type=Path, help="dotenv file; values are read, never printed")
    parser.add_argument("--cluster-environment", "--native-environment", dest="cluster_environment", type=Path,
                        help="environment.json produced by commission_city")
    parser.add_argument("--deep", action="store_true", help="also load the commission with the backend loader")
    args = parser.parse_args(argv)
    base = {}
    if args.env_file is not None:
        # Same literal dotenv reader as the launcher (Linux only: it imports fcntl).
        from .service_launcher import dotenv
        base.update(dotenv(args.env_file))
    base.update(os.environ)
    try:
        environment, problems = build_cluster_environment(base, read_staged(args.cluster_environment))
    except ValueError as error:
        print(str(error), file=sys.stderr)
        return 2
    if not problems and args.deep:
        problems = deep_problems(environment)
    if problems:
        print(format_problems(problems), file=sys.stderr)
        return 2
    print("Environment complete: " + ", ".join(sorted(FIXED)) + " set; all required files present")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
