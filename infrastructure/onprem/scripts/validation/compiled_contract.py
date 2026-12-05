"""Bind rendered bootstrap back to its metre authority, not a legacy city fallback."""
import hashlib
import json
import math


def require(condition, message):
    if not condition:
        raise ValueError(message)


def canonical_numbers(value):
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, dict):
        return {k: canonical_numbers(v) for k, v in value.items()}
    if isinstance(value, list):
        return [canonical_numbers(v) for v in value]
    return value


def digest(value):
    return hashlib.sha256(json.dumps(canonical_numbers(value), sort_keys=True,
                                    separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def _cpu(value):
    value = str(value)
    return int(value[:-1]) if value.endswith("m") else int(float(value) * 1000)


def _memory(value):
    value = str(value)
    for suffix, factor in (("Gi", 1 << 30), ("Mi", 1 << 20), ("Ki", 1 << 10)):
        if value.endswith(suffix):
            return int(value[:-2]) * factor
    return int(value)


def validate_upf_slots(city, inventory):
    """Slots are run-time templates, not baseline workloads: only static budget rules apply."""
    slots = city.get("upfSlots", [])
    budgets = {s["siteId"]: s["admissionBudget"] for s in inventory["sites"]}
    per_site = {}
    for slot in slots:
        require(slot["site"] in budgets, "UPF slot site is not a declared infrastructure site: " + slot["id"])
        budget = budgets[slot["site"]]
        per_site[slot["site"]] = per_site.get(slot["site"], 0) + 1
        requests = slot["resources"]["requests"]
        require(_cpu(requests["cpu"]) <= budget["cpuMillicores"] and _memory(requests["memory"]) <= int(budget["memoryBytes"]),
                "UPF slot requests exceed the site admission budget: " + slot["id"])
    require(len({s["id"] for s in slots}) == len(slots), "duplicate UPF slot id")
    for slot in slots:
        capacity = slot.get("capacityMbps")
        require(capacity is None or (type(capacity) in (int, float) and math.isfinite(capacity) and 1 <= capacity <= 10000),
                "UPF slot capacityMbps must be a finite number between 1 and 10000: " + slot["id"])
    for site, count in per_site.items():
        require(count <= budgets[site]["maxUpfInstances"], "UPF slots exceed maxUpfInstances at " + site)


def validate_compiled_city(names, inventory, pod_requests):
    compiled = inventory.get("compiledCity")
    require(compiled and compiled["schemaVersion"] == "cityverse.compiled-city/v1", "compiled metre city authority required")
    definition = compiled["definition"]
    city = json.loads(names[("ConfigMap", "cityverse-city-inventory")]["data"]["city.json"])
    require(city["schemaVersion"] == "cityverse.city-infra/v2" and "map" not in city,
            "retired kilometre city configuration")
    require(digest(city) == compiled["derivedCityDigest"], "compiled city values drifted after validation")
    validate_upf_slots(city, inventory)
    coordinates = definition["coordinates"]
    require(coordinates == inventory["coordinates"] == city["coordinates"], "city/display coordinate authority differs")
    require(coordinates["unit"] == "m" and coordinates["system"] == "local-cartesian"
            and coordinates["displayBounds"] == "same-as-city-bounds", "metre coordinates required")
    bounds = coordinates["bounds"]
    require(all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)
                for v in bounds.values()) and bounds["xMin"] < bounds["xMax"]
            and bounds["yMin"] < bounds["yMax"], "invalid city bounds")
    facilities = {f["id"]: f for f in definition["facilities"]}
    require(len(facilities) == len(definition["facilities"]), "duplicate declared facilities")
    actual = {s["siteId"]: s for s in inventory["sites"]}
    actual.update({c["cellId"]: c for c in inventory["cells"]})
    require(set(actual) == set(facilities), "compiled facility inventory differs from definition")
    for name, facility in facilities.items():
        position = facility["position"]
        require(bounds["xMin"] <= position["x"] <= bounds["xMax"] and bounds["yMin"] <= position["y"] <= bounds["yMax"],
                "declared facility outside city bounds")
        require(actual[name]["positionM"] == [position["x"], position["y"]]
                and "positionKm" not in actual[name], "rendered position differs from metre authority")
    bootstrap = json.loads(names[("ConfigMap", "cityverse-bootstrap-contract")]["data"]["bootstrap.json"])
    require(bootstrap["centralSiteId"] == definition["bootstrap"]["centralSiteId"]
            and bootstrap["selectedGnbId"] == definition["bootstrap"]["gnbId"], "bootstrap selection differs from metre authority")
    require(compiled["configRevision"] == "sha256:" + compiled["configDigest"], "invalid compiled revision")
    require(compiled["registration"]["expectedCount"] == definition["ues"]["count"]
            and compiled["registration"]["position"] is None and not compiled["nativeBootstrapExecuted"],
            "declaration cannot assert registration or UE position")
    for site in inventory["sites"]:
        budget = site["admissionBudget"]
        state = "blocked-zero-capacity" if not budget["cpuMillicores"] or not int(budget["memoryBytes"]) else "requires-runtime-admission"
        require(site.get("deploymentEligibility") == state
                and site.get("servingCandidate") is False,
                "declared site cannot assert serving/deployment eligibility")
    expected = {}
    for component in compiled["coreComponents"]:
        kind = component["nfType"] if component["kind"] == "nf" else {"webui": "WEBUI", "mongodb": "MongoDB"}[component["name"]]
        require(kind not in expected and component["count"] == 1, "unsupported duplicate core component")
        expected[kind] = component["resources"]
    seen = set()
    for workload in inventory["fixedWorkloads"]:
        kind = workload["kind"]
        doc = names.get(("Deployment", workload["workloadId"]), names.get(("StatefulSet", workload["workloadId"])))
        resource = compiled["ranResources"] if kind == "gNB" else expected[kind]
        measured_cpu, measured_mib = pod_requests(doc["spec"]["template"]["spec"])
        require(measured_cpu == resource["cpuMillicores"] and measured_mib * 1024 * 1024 == resource["memoryBytes"],
                "rendered whole-pod requests differ from pinned core profile: " + workload["workloadId"])
        if kind != "gNB":
            require(workload["computeSiteId"] == definition["bootstrap"]["centralSiteId"], "core outside central")
            seen.add(kind)
    require(seen == set(expected), "rendered core differs from pinned profile")
    for link in inventory["links"]:
        up = link["direction"] == "uplink"
        a, b = link.get("cellId", definition["bootstrap"]["gnbId"]), definition["bootstrap"]["centralSiteId"]
        pair = (a, b) if up else (b, a)
        declared = [l for l in compiled["connectivity"] if (l["fromId"], l["toId"], l["interface"]) == (*pair, "N3")]
        require(len(declared) == 1 and declared[0]["reachable"]
                and math.isclose(declared[0]["declaredDelayMs"] * 1000, link["delayUs"], rel_tol=0, abs_tol=1e-9),
                "rendered delay differs from explicit connectivity profile")
