#!/usr/bin/env python3
"""Generate reviewable EKS or Kubernetes Helm values without cluster access."""

import argparse
from copy import deepcopy
import json
from pathlib import Path
import re

try:
    import yaml
except ImportError:
    raise SystemExit("PyYAML is required: python -m pip install PyYAML")

ROOT = Path(__file__).resolve().parents[2]
SLICES = ("embb", "urllc", "mmtc", "v2x")


def normalize_platform(platform):
    if platform in ("k8s", "on-prem"):
        return "onprem"
    if platform not in ("eks", "onprem"):
        raise ValueError(f"Unsupported platform: {platform}")
    return platform


def platform_values(platform, component):
    platform = normalize_platform(platform)
    base = read_values(f"infrastructure/cloud/k8s/base/{component}/values.yaml")
    return merge(base, read_values(f"infrastructure/cloud/k8s/overlays/{platform}/{component}-values.yaml"))


def merge(base, override):
    """Merge mappings recursively; replace lists/scalars and preserve Helm nulls."""
    result = deepcopy(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = merge(result[key], value)
        else:
            result[key] = deepcopy(value)
    return result


def read_values(relative):
    with (ROOT / relative).open(encoding="utf-8") as stream:
        values = yaml.safe_load(stream)
    if not isinstance(values, dict):
        raise ValueError(f"Expected a YAML mapping: {relative}")
    return values


def image_ref(value):
    if not re.fullmatch(r"[a-z0-9][a-z0-9._:/-]*@sha256:[0-9a-f]{64}", value):
        raise argparse.ArgumentTypeError("Expected repository@sha256:<64 lowercase hex digits>")
    repository, digest = value.split("@sha256:")
    if ":" in repository.rsplit("/", 1)[-1]:
        raise argparse.ArgumentTypeError("Use a repository without a tag before @sha256")
    return repository, digest


def build_config(platform, smf_image=None, ueransim_image=None, enable_smf_group_qer=False):
    platform = normalize_platform(platform)
    if enable_smf_group_qer and (platform != "onprem" or not smf_image):
        raise ValueError("SMF group QER opt-in requires onprem and --smf-image")
    if platform == "onprem" and (not smf_image or not ueransim_image):
        raise ValueError("onprem requires --smf-image and --ueransim-image (custom images accessible to your nodes)")

    # Read existing sources, including local edits, rather than duplicating the
    # PLMN, subscriber identities, slice routing and resident traffic settings.
    core = merge(read_values("infrastructure/cloud/k8s/base/free5gc/values.yaml"),
                 read_values("infrastructure/cloud/k8s/base/free5gc/slices/smf-multi-slice-values.yaml"))
    core = merge(core, read_values(f"infrastructure/cloud/k8s/overlays/{platform}/free5gc-values.yaml"))
    core["deployUpf"] = False
    ran = platform_values(platform, "ueransim")
    configs = {}
    for name in SLICES:
        upf = read_values(f"infrastructure/cloud/k8s/base/free5gc/slices/upf-{name}-values.yaml")
        upf = merge(upf, {"upf": {"podSecurityContext": {"sysctls": []}}})
        upf = merge(upf, read_values(f"infrastructure/cloud/k8s/overlays/{platform}/upf-values.yaml"))
        if platform == "onprem":
            # nodeSelector is a string map, not a chart option. Helm preserves
            # null entries here when they are absent from the chart defaults.
            upf["upf"]["nodeSelector"] = {
                key: value for key, value in upf["upf"]["nodeSelector"].items()
                if value is not None
            }
        configs[f"upf-{name}-values.yaml"] = upf

    if platform == "onprem":
        service_files = ["archive/legacy-onprem/k8s/overlays/onprem/services.yaml"]
    else:
        service_files = ["infrastructure/cloud/k8s/overlays/eks/nef-services.yaml",
                         "infrastructure/cloud/k8s/overlays/eks/webui-services.yaml"]

    if smf_image:
        repository, digest = smf_image
        core = merge(core, {"free5gc-smf": {"smf": {
            "image": {"name": repository, "tag": "", "digest": digest},
            "actuator": {"enabled": enable_smf_group_qer, "supiOnly": enable_smf_group_qer,
                         "secretName": "smf-qer-actuator-token"},
        }}})
    if ueransim_image:
        repository, digest = ueransim_image
        for component in ("gnb", "ue"):
            ran[component]["image"].update(name=f"{repository}@sha256", tag=digest)

    configs["free5gc-values.yaml"] = core
    configs["ueransim-values.yaml"] = ran
    services = []
    for relative in service_files:
        services.extend(yaml.safe_load_all((ROOT / relative).read_text(encoding="utf-8")))
    return configs, services


def build_asset(platform, relative, ueransim_image=None):
    """Resolve one shared manifest; never return an unconfigured image marker."""
    platform = normalize_platform(platform)
    base = (ROOT / "infrastructure/cloud/k8s/base").resolve()
    path = (base / relative).resolve()
    if not path.is_relative_to(base) or path.suffix != ".yaml":
        raise ValueError("Asset must be a YAML path within infrastructure/cloud/k8s/base")
    if not any(path.is_relative_to(base / prefix) for prefix in
               ("observability", "scenarios", "ueransim/ue-config")):
        raise ValueError("Asset must be an observability, scenario or UE manifest")
    documents = list(yaml.safe_load_all(path.read_text(encoding="utf-8")))
    settings = read_values(f"infrastructure/cloud/k8s/overlays/{platform}/runtime-values.yaml")

    def resolve(value):
        if isinstance(value, dict):
            result = {key: resolve(item) for key, item in value.items()}
            selector = result.get("nodeSelector")
            if isinstance(selector, dict) and "5gcityverse.io/gtp5g" in selector:
                result["nodeSelector"] = deepcopy(settings["gtp5gNodeSelector"])
            return result
        if isinstance(value, list):
            return [resolve(item) for item in value]
        if value == "5gcityverse/ueransim:configure-before-use":
            if ueransim_image:
                repository, digest = ueransim_image
                return f"{repository}@sha256:{digest}"
            if platform == "onprem":
                raise ValueError("onprem scenario assets require --ueransim-image")
            image = platform_values(platform, "ueransim")["ue"]["image"]
            return f'{image["name"]}:{image["tag"]}'
        return value

    return resolve(documents)


class ReadableDumper(yaml.SafeDumper):
    def ignore_aliases(self, data):
        return True


def represent_string(dumper, value):
    return dumper.represent_scalar("tag:yaml.org,2002:str", value,
                                   style="|" if "\n" in value else None)


ReadableDumper.add_representer(str, represent_string)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--platform", choices=("eks", "onprem", "on-prem", "k8s"), required=True)
    destination = parser.add_mutually_exclusive_group(required=True)
    destination.add_argument("--output", type=Path, help="New output directory; existing paths are never overwritten")
    destination.add_argument("--asset", help="Render one runtime manifest relative to infrastructure/cloud/k8s/base to stdout")
    parser.add_argument("--include-assets", action="store_true", help="Also write resolved scenario, UE and observability assets")
    parser.add_argument("--smf-image", type=image_ref, help="Custom SMF repository@sha256:digest")
    parser.add_argument("--enable-smf-group-qer", action="store_true",
                        help="Opt in to SUPI-only SMF actuator; requires externally provisioned Secret")
    parser.add_argument("--ueransim-image", type=image_ref, help="Custom UERANSIM repository@sha256:digest")
    args = parser.parse_args()
    try:
        args.platform = normalize_platform(args.platform)
        if args.asset:
            if args.include_assets:
                raise ValueError("--include-assets requires --output")
            documents = build_asset(args.platform, args.asset, args.ueransim_image)
            print(yaml.dump_all(documents, Dumper=ReadableDumper, sort_keys=False), end="")
            return
        configs, services = build_config(args.platform, args.smf_image, args.ueransim_image,
                                         args.enable_smf_group_qer)
        # Validate inputs and serialize everything before creating output.
        files = {name: yaml.dump(value, Dumper=ReadableDumper, sort_keys=False)
                 for name, value in configs.items()}
        files["services.yaml"] = yaml.dump_all(services, Dumper=ReadableDumper, sort_keys=False)
        if args.include_assets:
            for prefix in ("observability", "scenarios", "ueransim/ue-config"):
                for path in sorted((ROOT / "infrastructure/cloud/k8s/base" / prefix).rglob("*.yaml")):
                    relative = path.relative_to(ROOT / "infrastructure/cloud/k8s/base").as_posix()
                    files[f"assets/{relative}"] = yaml.dump_all(
                        build_asset(args.platform, relative, args.ueransim_image),
                        Dumper=ReadableDumper, sort_keys=False)
        files["config.json"] = json.dumps({
            "platform": args.platform, "namespace": "free5gc",
            "releases": ["free5gc", "ueransim-city", *[f"upf-{s}" for s in SLICES]],
            "scope": "5G runtime configuration only; AWS application services are not migrated",
            "smf_image_configured": args.smf_image is not None,
            "files": list(files),
        }, indent=2) + "\n"
        args.output.mkdir(parents=True, exist_ok=False)
        for name, content in files.items():
            path = args.output / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8", newline="\n")
    except (ValueError, OSError, yaml.YAMLError) as exc:
        parser.exit(2, f"Configuration generation failed: {exc}\n")
    print(f"Generated {args.platform} configuration: {args.output.resolve()}")
    print("No cluster commands executed. See docs/k8s-eks-configuration.md for prerequisites and use.")


if __name__ == "__main__":
    raise SystemExit("Legacy UERANSIM EKS/on-prem configuration rendering is retired; use infrastructure/onprem/kubeadm/runtime.py for free-ran-ue.")
