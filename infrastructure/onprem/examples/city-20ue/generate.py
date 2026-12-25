"""Generate the N-UE / M-gNB example city, roster and commission templates.

The checked-in files in this directory are produced by ``generate.py write``
with the defaults (20 UEs, 4 gNBs). ``generate.py check`` fails when they drift
from the generator. ``generate.py materialize`` writes the two host documents
that the native tooling only accepts with absolute paths (city input-path
manifest and commission template).

Identity values are the free5GC public test credentials (PLMN 208/93,
K=8baf473f2f8fd09487cccbd7097c6862, OPc=8e27b6af0e692e750f32667a3b14605d,
AMF=8000). They are published test values, not secrets.

SUPIs start at the backend's current native credential adapter base
(``backend.onprem.core.settings.BASE_IMSI`` = 208930100000001). The adapter maps
``(supi - BASE_IMSI) // 250`` to the credential group and rejects any SUPI
below the base, so the free5GC WebConsole default range 208930000000001.. is
rejected by ``compile_commission`` (see README "Known limits").
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.onprem.core.settings import BASE_IMSI, SLICES  # noqa: E402
from backend.onprem.runtime.ue.free_ran import INIT_IMAGE  # noqa: E402
from infrastructure.onprem.city_compiler.input import load  # noqa: E402

CHART = ROOT / "infrastructure" / "onprem"
METRE = CHART / "examples" / "metre-city"

FREE5GC_TEST_KEY = "8baf473f2f8fd09487cccbd7097c6862"
FREE5GC_TEST_OPC = "8e27b6af0e692e750f32667a3b14605d"
FREE5GC_TEST_AMF = "8000"
PLMN = {"mcc": "208", "mnc": "93"}
NETWORK_SCOPE = "cityverse-onprem"
MAPPING_VERSION = "free5gc-test-roster-v1"
SERVICES = ("embb", "urllc", "mmtc", "v2x")
PAIR_IMAGE = "docker.io/cityverse/free-ran-ue@sha256:c673574edba1328ef3664d13aae5224ba6518522d991fac59ac15c7c93a8f3de"
CENTER = (12000, 12000)
GNB_RADIUS_M = 6000
BOUNDS = {"xMin": 0, "xMax": 24000, "yMin": 0, "yMax": 24000}
MIB = 1024 * 1024
# Per-UE resident Pod budget: max(ue+traffic, config) must equal perUeResources
# and max(ue.limit+traffic.limit, config.limit) must equal ue_memory_limit_bytes.
PER_UE = {"cpuMillicores": 50, "memoryBytes": 64 * MIB}
RESIDENT_POD_BUDGET = {
    "ue": {"requests": {"cpuMillicores": 30, "memoryBytes": 40 * MIB}, "memoryLimitBytes": 64 * MIB},
    "traffic": {"requests": {"cpuMillicores": 20, "memoryBytes": 24 * MIB}, "memoryLimitBytes": 64 * MIB},
    "config": {"requests": {"cpuMillicores": 10, "memoryBytes": 16 * MIB}, "memoryLimitBytes": 32 * MIB},
}
UE_MEMORY_LIMIT_BYTES = 128 * MIB
EXECUTION_POLICY = {"ue_memory_limit_bytes": UE_MEMORY_LIMIT_BYTES}
REGISTRATION_TIMEOUTS = {"registrationMilliseconds": 60000, "activationMilliseconds": 30000,
                         "controlMilliseconds": 45000, "stopMilliseconds": 15000}

# Checked-in file name -> generator document key.
FILES = {
    "city.json": "city",
    "profiles.json": "profiles",
    "runtime.json": "runtime",
    "ue-positions.json": "positions",
    "commission/identity-mapping.json": "mapping",
    "commission/registration-profile.json": "registration",
    "commission/credential-groups.json": "groups",
    "commission/commission-template.json": "commission_template",
}


def _load_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def traffic_manager_image():
    """The digest-pinned traffic manager image already pinned in the chart values."""
    import yaml
    values = yaml.safe_load((CHART / "values.yaml").read_text(encoding="utf-8"))
    return values["images"]["traffic"]


def gnb_layout(gnb_count):
    if type(gnb_count) is not int or not 1 <= gnb_count <= 12:
        raise ValueError("gnb_count must be an integer between 1 and 12")
    if gnb_count == 1:
        return [("gnb-1", CENTER[0] - GNB_RADIUS_M // 2, CENTER[1])]
    result = []
    for index in range(gnb_count):
        angle = 2 * math.pi * index / gnb_count
        result.append((f"gnb-{index + 1}", round(CENTER[0] + GNB_RADIUS_M * math.cos(angle)),
                       round(CENTER[1] + GNB_RADIUS_M * math.sin(angle))))
    return result


def supi(index):
    return f"imsi-{BASE_IMSI + index}"


def ue_id(index):
    return f"ue-{index + 1:03d}"


def credential_ref(group):
    return f"free5gc-test-credentials/group-{group}"


def ue_positions(ue_count, gnbs):
    """Round-robin UEs over gNBs, each inside its own gNB's virtual coverage."""
    per_gnb = math.ceil(ue_count / len(gnbs))
    participants, serving = [], {}
    for index in range(ue_count):
        name, gx, gy = gnbs[index % len(gnbs)]
        slot = index // len(gnbs)
        radius = 300 + 200 * (slot % 3)
        angle = 2 * math.pi * slot / per_gnb
        position = {"x": round(gx + radius * math.cos(angle)), "y": round(gy + radius * math.sin(angle))}
        nearest = min(gnbs, key=lambda g: ((g[1] - position["x"]) ** 2 + (g[2] - position["y"]) ** 2, g[0]))
        if nearest[0] != name:
            raise ValueError("gNB layout too dense for the UE coverage radius")
        if not (BOUNDS["xMin"] <= position["x"] <= BOUNDS["xMax"] and BOUNDS["yMin"] <= position["y"] <= BOUNDS["yMax"]):
            raise ValueError("UE position outside city bounds")
        participants.append({"ueId": ue_id(index), "position": position})
        serving[ue_id(index)] = name
    return participants, serving


def build(ue_count=20, gnb_count=4):
    if type(ue_count) is not int or not 1 <= ue_count <= 1000:
        raise ValueError("ue_count must be an integer between 1 and 1000 (native adapter pool)")
    gnbs = gnb_layout(gnb_count)
    metre = _load_json(METRE / "city.json")
    definition = json.loads(json.dumps(metre["definition"]))
    definition["cityId"] = f"city-{ue_count}ue-{gnb_count}gnb-example"
    definition["coordinates"]["bounds"] = dict(BOUNDS)
    definition["ues"]["count"] = ue_count
    definition["ues"]["identityProfileRef"] = "city-roster"
    # The north/south distributed sites and four edge sites have distinct map positions.
    infra = [f for f in definition["facilities"] if f["kind"] != "gnb" and f["id"] != "distributed"]
    site_ids = {f["id"] for f in infra}
    definition["facilities"] = infra + [{"id": name, "kind": "gnb", "position": {"x": x, "y": y}}
                                        for name, x, y in gnbs]
    definition["bootstrap"]["gnbId"] = gnbs[0][0]
    definition["bootstrap"]["accessMode"] = "nearest-deployed-gnb"
    participants, serving = ue_positions(ue_count, gnbs)
    bootstrap_positions = {p["ueId"]: p["position"] for p in participants}
    city = {"schemaVersion": "cityverse.city-input/v1", "definition": definition,
            "profileFiles": ["profiles.json"], "runtimeProfileFile": "runtime.json"}

    managed_profiles = _load_json(CHART / "profiles" / "iperf3-central.json")
    profiles = []
    for record in _load_json(METRE / "profiles.json"):
        record = json.loads(json.dumps(record))
        record["version"] = "city-20ue-example-v1"
        if record["kind"] == "identity":
            record["ref"] = "city-roster"
            record["data"] = {
                "identities": [{"ueId": ue_id(i), "credentialRef": credential_ref(i // 250),
                                "serviceIds": list(SERVICES),
                                "bootstrapPosition": dict(bootstrap_positions[ue_id(i)])} for i in range(ue_count)],
                "perUeResources": dict(PER_UE),
                "residentPod": {"trafficManagerImage": traffic_manager_image(),
                                **json.loads(json.dumps(RESIDENT_POD_BUDGET))},
            }
        elif record["ref"] == "central-capacity":
            record["version"] = "city-20ue-example-v2"
            record["data"]["cap"] = dict(cpuMillicores=3600, memoryBytes=4096 * 1024**2)
        elif record["kind"] == "nf":
            record["version"] = "city-20ue-example-v3"
            record["data"]["maxNfPods"] = {"edge-capabilities": 1, "upf-capabilities": 2,
                                            "core-capabilities": 12}[record["ref"]]
            if record["ref"] == "core-capabilities":
                for limit in record["data"]["limits"]:
                    if limit["nfType"] in ("NRF", "AUSF", "UDM", "UDR", "PCF", "NSSF"):
                        limit["maxInstances"] = 3
                    elif limit["nfType"] == "UPF":
                        limit["maxInstances"] = 4
        elif record["kind"] == "connectivity":
            record["version"] = "city-20ue-example-v2"
            links = []
            for name, _, _ in gnbs:
                for site in infra:
                    delay = {"central": 2.5, "distributed": 1.5, "edge": 0.5}[site["kind"]]
                    for source, target in ((name, site["id"]), (site["id"], name)):
                        links.append({"fromId": source, "toId": target, "interface": "N3",
                                      "reachable": True, "declaredDelayMs": delay})
            record["data"] = {"links": links}
        elif record["kind"] == "core":
            record["data"]["maxRegisteredUes"] = max(100, ue_count)
        elif record["kind"] == "applications":
            record["data"]["profileIds"] = [p["ref"] for p in managed_profiles if p["kind"] == "application"]
        profiles.append(record)
    profiles.extend(managed_profiles)

    runtime = _load_json(METRE / "runtime.json")
    runtime.pop("nativePair", None)
    runtime["version"] = "city-20ue-example-v2"
    if ue_count > 126:
        for service, pool in runtime["servicePools"].items():
            runtime["servicePools"][service] = pool.split("/")[0] + "/18"
    runtime["siteApplications"] = {k: v for k, v in runtime["siteApplications"].items()
                                   if k in site_ids}
    runtime["siteApplications"]["central"]["maxInstances"] = ue_count
    base = runtime["ranTransport"]
    # Additional deployed gNBs: unique workload, N2 index (172.22.2.30+i) and N3 host.
    runtime["gnbTransports"] = {name: {"workload": "gnb-" + name.removeprefix("gnb-"),
                                       "networkIndex": base["networkIndex"] + offset,
                                       "n3Host": base["n3Host"] + offset}
                                for offset, (name, _, _) in enumerate(gnbs) if offset}
    positions = {"schemaVersion": "cityverse.example-ue-positions/v1",
                 "note": "Scenario participant positions (ScenarioUe shape). The city schema has no per-UE "
                         "position; positions are scenario input. Bootstrap registration uses the same position "
                         "copied into the identity profile as bootstrapPosition (accessMode nearest-deployed-gnb).",
                 "participants": participants, "expectedNearestGnb": serving}

    services = {s: SLICES[s] for s in SERVICES}
    mapping = {"version": MAPPING_VERSION, "entries": [
        {"ueId": ue_id(i), "deviceId": "device-" + supi(i), "supi": supi(i),
         "credentialRef": credential_ref(i // 250), "networkScope": NETWORK_SCOPE,
         "credentialGroup": i // 250, "accessServiceId": "embb", "nativeAccessSlice": "embb"}
        for i in range(ue_count)]}
    registration = {"schemaVersion": "cityverse.native-registration-profile/v1",
                    "startupMode": "registration-only-v1", "image": PAIR_IMAGE,
                    "identityMappingVersion": MAPPING_VERSION,
                    "authorizations": [{"supi": supi(i), "services": [
                        {"dnn": "internet", "sst": services[s]["sst"], "sd": services[s]["sd"]} for s in SERVICES]}
                        for i in range(ue_count)],
                    "timeouts": dict(REGISTRATION_TIMEOUTS)}
    runtime["nativePair"] = {
        "adapterVersion": "cityverse.native-pair/registration-v1", "image": PAIR_IMAGE,
        "pduLifecycleMode": "deferred",
        "pduCompletionTimeoutMilliseconds": REGISTRATION_TIMEOUTS["activationMilliseconds"],
        "registrationProfile": registration,
    }
    # Four groups because the native adapter indexes groups[(supi-BASE_IMSI)//250].
    groups = [{"key": FREE5GC_TEST_KEY, "opc": FREE5GC_TEST_OPC} for _ in range(4)]
    commission_template = {
        "registrationProfile": {"path": "registration-profile.json"},
        "identityMapping": {"path": "identity-mapping.json"},
        "execution": {"context": "REPLACE_WITH_KUBE_CONTEXT", "namespace": "free5gc-onprem",
                      "initImage": INIT_IMAGE, "policy": dict(EXECUTION_POLICY)},
    }
    return {"city": city, "profiles": profiles, "runtime": runtime, "positions": positions,
            "mapping": mapping, "registration": registration, "groups": groups,
            "commission_template": commission_template}


def render(document):
    return json.dumps(document, indent=2, ensure_ascii=False) + "\n"


def write(output, documents):
    output = Path(output)
    for name, key in FILES.items():
        target = output / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(render(documents[key]), encoding="utf-8", newline="\n")


def drift(directory, documents):
    directory = Path(directory)
    changed = []
    for name, key in FILES.items():
        target = directory / name
        if not target.is_file() or target.read_text(encoding="utf-8") != render(documents[key]):
            changed.append(name)
    return changed


def materialize(example, output, *, context, namespace="free5gc-onprem", overlays=()):
    """Write absolute-path host documents and pin a selected pair in both profiles."""
    example, output = Path(example).resolve(strict=True), Path(output).resolve()
    if not context or context.startswith("REPLACE"):
        raise ValueError("explicit --context (kubeconfig context name) required")
    overlays = [Path(path).resolve(strict=True) for path in (overlays or [CHART / "value.yaml"])]
    inputs = {"schemaVersion": "cityverse.city-inputs/v1",
              "cityInput": str((example / "city.json").resolve(strict=True)),
              "baseValues": str((CHART / "values.yaml").resolve(strict=True)),
              "upfProfile": str((CHART / "profiles" / "shared-upf.yaml").resolve(strict=True)),
              "overlays": [str(path) for path in overlays]}
    template = _load_json(example / "commission" / "commission-template.json")
    for name in ("registrationProfile", "identityMapping"):
        template[name] = {"path": str((example / "commission" / template[name]["path"]).resolve(strict=True))}
    template["execution"]["context"] = context
    template["execution"]["namespace"] = namespace
    documents = {}
    image = None
    manager = None
    for overlay in overlays:
        images = load(overlay).get("images", {})
        if "traffic" in images:
            manager = images["traffic"]
            if not isinstance(manager, str) or not re.fullmatch(
                    r"docker\.io/cityverse/traffic-manager@sha256:[0-9a-f]{64}", manager):
                raise ValueError("Operational images.traffic must be a digest-pinned traffic manager")
        if "gnb" in images:
            image = images["gnb"]
            if not isinstance(image, str) or not re.fullmatch(r"[^@\s]+@sha256:[0-9a-f]{64}", image):
                raise ValueError("Operational images.gnb must be pinned by digest")
    if image is not None or manager is not None:
        city_path = Path(inputs["cityInput"])
        city = _load_json(city_path)
        runtime = _load_json(city_path.parent / city["runtimeProfileFile"])
        registration = _load_json(template["registrationProfile"]["path"])
        pair = runtime["nativePair"]
        if pair["image"] != registration["image"] or pair["registrationProfile"] != registration:
            raise ValueError("Example registration profiles disagree")
        city["profileFiles"] = [str((city_path.parent / path).resolve(strict=True))
                                for path in city["profileFiles"]]
        city["runtimeProfileFile"] = "runtime.json"
        if image is not None:
            registration["image"] = image
            pair["image"] = image
        pair["registrationProfile"] = registration
        if manager is not None:
            for index, location in enumerate(city["profileFiles"]):
                profiles = _load_json(location)
                changed = False
                for profile in profiles:
                    data = profile["data"]
                    if profile["kind"] == "identity" and "residentPod" in data:
                        data["residentPod"]["trafficManagerImage"] = manager
                        changed = True
                    if profile["kind"] == "application" and data.get("adapter") == "iperf3-traffic-manager":
                        data.update(serverImageRef=manager, clientImageRef=manager)
                        changed = True
                if changed:
                    name = f"commission-profiles-{index}.json"
                    documents[name] = profiles
                    city["profileFiles"][index] = name
        inputs["cityInput"] = str(output / "city.json")
        template["registrationProfile"] = {"path": str(output / "registration-profile.json")}
        documents.update({"city.json": city, "runtime.json": runtime,
                          "registration-profile.json": registration})
    documents.update({"city-inputs.json": inputs, "commission-template.json": template})
    output.mkdir(parents=True, exist_ok=True)
    for name in documents:
        if (output / name).exists() or (output / name).is_symlink():
            raise FileExistsError(output / name)
    written = {}
    for name, value in documents.items():
        target = output / name
        with target.open("x", encoding="utf-8", newline="\n") as stream:
            stream.write(render(value))
        written[name] = str(target)
    return written


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("write", "check"):
        command = sub.add_parser(name)
        command.add_argument("--ues", type=int, default=20)
        command.add_argument("--gnbs", type=int, default=4)
        command.add_argument("--output", type=Path, default=HERE)
    command = sub.add_parser("materialize")
    command.add_argument("--example", type=Path, default=HERE)
    command.add_argument("--output", type=Path, required=True)
    command.add_argument("--context", required=True)
    command.add_argument("--namespace", default="free5gc-onprem")
    command.add_argument("--values", action="append", default=[], type=Path,
                         help="Operational values used at render time, in the same order (repeatable).")
    args = parser.parse_args(argv)
    try:
        if args.command == "materialize":
            print(json.dumps(materialize(args.example, args.output, context=args.context,
                                         namespace=args.namespace, overlays=args.values), indent=2))
            return 0
        documents = build(args.ues, args.gnbs)
        if args.command == "write":
            write(args.output, documents)
            print(f"wrote {len(FILES)} files to {args.output} ({args.ues} UEs, {args.gnbs} gNBs)")
            return 0
        changed = drift(args.output, documents)
        if changed:
            print("drift from generator: " + ", ".join(changed), file=sys.stderr)
            return 1
        print("checked-in files match the generator")
        return 0
    except (ValueError, OSError) as error:
        print(f"generate.py failed: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
