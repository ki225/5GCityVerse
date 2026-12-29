"""Bind rendered bootstrap back to its metre authority, not a legacy city fallback."""
import hashlib
from ipaddress import IPv4Network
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


def deployed_cells(inventory):
    return {cell["cellId"]: cell["gnbWorkload"] for cell in inventory["cells"]
            if cell.get("deployed", cell.get("bootstrapSelected", False))}


def upf_peers(connectivity, cells, site):
    routes = {(l["fromId"], l["toId"]) for l in connectivity if l["interface"] == "N3" and l["reachable"]}
    return [cell for cell in cells if (cell, site) in routes and (site, cell) in routes]


def validate_upf_slots(city, inventory, primary_name, central):
    connectivity = inventory["compiledCity"]["connectivity"]
    cells = deployed_cells(inventory)
    peers = {site: upf_peers(connectivity, cells, site) for site in city["sites"]}
    require(len(peers[central]) == len(cells), "central UPF cannot reach every deployed gNB")
    expected = [(primary_name, central, 1)]
    for site, policy in sorted(city["sites"].items()):
        if not peers[site] or policy["deploymentEligibility"] != "requires-runtime-admission":
            continue
        count = min(policy["instanceLimits"].get("UPF", 0), policy["maxNfPods"])
        expected.extend((f"upf-{site}-{ordinal}", site, 0)
                        for ordinal in range(1 + (site == central), int(count) + 1))
    upfs = city["upfs"]
    require([(u["name"], u["site"], u["replicas"]) for u in upfs] == expected,
            "UPF slot set differs from city configuration")
    primary = upfs[0]
    require(primary["n3Host"] == primary["n6Host"] == 10, "bootstrap UPF transport identity differs")
    prefix = primary["n4Address"].rsplit(".", 1)[0]
    require(all(u["n3Host"] == u["n6Host"] and u["n4Address"] == f"{prefix}.{int(u['n3Host'])}"
                and all(u[key] == primary[key] for key in ("n3Network", "n3Subnet", "n6Network", "n6Subnet", "resources"))
                for u in upfs[1:]), "UPF slot transport or resources differ from city configuration")
    for key in ("n3Host", "n4Address", "n6Host"):
        require(len({u[key] for u in upfs}) == len(upfs), "UPF slot identity reused: " + key)
    bits = (len(upfs) - 1).bit_length()
    require(all(set(u["uePools"]) == set(city["slices"]) for u in upfs), "UPF pool service set differs")
    for service_id, service in city["slices"].items():
        subnets = IPv4Network(service["uePool"]).subnets(prefixlen_diff=bits)
        require(all(u["uePools"][service_id] == str(subnet) for u, subnet in zip(upfs, subnets)),
                "UPF pool partition differs: " + service_id)

    declared = {(l["fromId"], l["toId"]): l["declaredDelayMs"] for l in connectivity
                if l["interface"] == "N3" and l["reachable"]}
    links = {}
    for upf in upfs:
        site = upf["site"]
        for cell in peers[site]:
            for direction, source, target, pair in (
                    ("uplink", cells[cell], upf["name"], (cell, site)),
                    ("downlink", upf["name"], cells[cell], (site, cell))):
                links[source, target] = (cell, direction, site, city["sites"][site]["tier"], declared[pair] * 1000)
    actual = {(l["sourceId"], l["targetId"]): l for l in inventory["links"]}
    require(len(actual) == len(inventory["links"]) and set(actual) == set(links), "UPF N3 link set differs")
    for key, (cell, direction, site, tier, delay) in links.items():
        link = actual[key]
        require((link["cellId"], link["direction"], link["computeSiteId"], link["tier"]) == (cell, direction, site, tier)
                and math.isclose(delay, link["delayUs"], rel_tol=0, abs_tol=1e-9),
                "UPF N3 link differs from explicit connectivity profile")


def _cpu(value):
    value = str(value)
    return int(value[:-1]) if value.endswith("m") else int(float(value) * 1000)


def _memory(value):
    value = str(value)
    for suffix, factor in (("Gi", 1 << 30), ("Mi", 1 << 20), ("Ki", 1 << 10)):
        if value.endswith(suffix):
            return int(value[:-2]) * factor
    return int(value)


def validate_dynamic_upf_slots(city, inventory):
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
    validate_dynamic_upf_slots(city, inventory)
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
    if "upfs" in city:
        validate_upf_slots(city, inventory, bootstrap["upfInstanceId"], definition["bootstrap"]["centralSiteId"])
        for upf in city["upfs"]:
            cpu, mib = pod_requests(names[("Deployment", upf["name"])]["spec"]["template"]["spec"])
            require(cpu == expected["UPF"]["cpuMillicores"] and mib * 1024 * 1024 == expected["UPF"]["memoryBytes"],
                    "rendered whole-pod requests differ from pinned core profile: " + upf["name"])
        return
    for link in inventory["links"]:
        up = link["direction"] == "uplink"
        a, b = link.get("cellId", definition["bootstrap"]["gnbId"]), definition["bootstrap"]["centralSiteId"]
        pair = (a, b) if up else (b, a)
        declared = [l for l in compiled["connectivity"] if (l["fromId"], l["toId"], l["interface"]) == (*pair, "N3")]
        require(len(declared) == 1 and declared[0]["reachable"]
                and math.isclose(declared[0]["declaredDelayMs"] * 1000, link["delayUs"], rel_tol=0, abs_tol=1e-9),
                "rendered delay differs from explicit connectivity profile")
