"""Pure compiler: no Kubernetes calls, reservations, registration or observations."""
from decimal import Decimal
import hashlib
from ipaddress import IPv4Address, IPv4Network
import re

import msgspec

from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.city.definitions import DEFAULT_COVERAGE_RADIUS_M
from backend.onprem.domain.city.profiles import ProfileCatalog, profile_record
from backend.onprem.domain.city.validation import validate_definition

from .deployment.pair_profile import compile_pair
from .deployment.ran_configuration import configuration
from .deployment.resources import MIB, compile_resources
from .deployment.runtime_profile import compiled_latency_model, parse_runtime
from .deployment.upf_slots import compile_upf_slots


def canonical_numbers(value):
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, dict):
        return {k: canonical_numbers(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [canonical_numbers(v) for v in value]
    return value


def require(condition, message):
    if not condition:
        raise ValueError(message)


def label(value, field):
    require(isinstance(value, str) and len(value) <= 63
            and re.fullmatch(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?", value),
            field + ": current Kubernetes adapter requires DNS-label-compatible IDs")
    return value


def compile_city(definition, records, runtime, base):
    """Return declarations only after portable and adapter-specific validation."""
    require(all(isinstance(p, dict) and set(p) == {"ref", "version", "kind", "data"} for p in records),
            "profile records require exactly ref/version/kind/data")
    catalog = ProfileCatalog(tuple(profile_record(p["ref"], p["version"], p["kind"], p["data"]) for p in records))
    checked = validate_definition(definition, catalog)
    require(checked.valid, "; ".join(i.field_path + ": " + i.reason for i in checked.errors))
    validated = checked.normalized
    city = validated.definition
    adapter, adapter_digest = parse_runtime(runtime)
    core = validated.profile(city.bootstrap.core_profile_ref, "core")
    identity = validated.profile(city.ues.identity_profile_ref, "identity")
    services = validated.profile(city.service_catalog_ref, "services").services
    connectivity = validated.profile(city.connectivity_profile_ref, "connectivity").links
    require(bool(services), "bootstrap needs an explicit nonempty service catalog")
    require(set(adapter.service_pools) == {s.id for s in services}, "runtime service pools must match every declared service exactly")
    sites = [f for f in city.facilities if f.kind != "gnb"]
    require(set(adapter.site_applications) == {f.id for f in sites}, "runtime application policy must cover exactly declared infra sites")
    central, selected = city.bootstrap.central_site_id, city.bootstrap.gnb_id
    label(adapter.ran_transport.workload, "runtime.ranTransport.workload")
    require(adapter.ran_transport.workload.startswith("gnb-"), "selected RAN workload must start gnb-")
    values = compile_resources(core, base, central)
    compiled_sites = {}
    for facility in sites:
        label(facility.id, "facilities.id")
        cap = validated.profile(facility.capacity_profile_ref, "capacity").cap
        nf = validated.profile(facility.allowed_nf_profile_ref, "nf")
        limits = {limit.nf_type: limit.max_instances for limit in nf.limits}
        app = adapter.site_applications[facility.id]
        compiled_sites[facility.id] = {"tier": facility.kind,
            "position": [facility.position.x, facility.position.y], "allowedNfTypes": sorted(limits),
            "allowedWorkloadKinds": sorted(limits) + (["application"] if app.allowed else []),
            "maxNfPods": sum(limits.values()) if nf.max_nf_pods is msgspec.UNSET else nf.max_nf_pods,
            "instanceLimits": limits, "hostRef": city.deployment.host_ref,
            "deploymentEligibility": "blocked-zero-capacity" if not cap.cpu_millicores or not cap.memory_bytes else "requires-runtime-admission",
            "admissionBudget": {"cpuMillicores": cap.cpu_millicores, "memoryBytes": str(cap.memory_bytes),
                "maxUpfInstances": limits.get("UPF", 0), "maxApplicationInstances": app.max_instances}}
    declared_gnbs = {f.id for f in city.facilities if f.kind == "gnb"}
    require(set(adapter.gnb_transports) <= declared_gnbs - {selected},
            "runtime.gnbTransports must name declared gNBs other than bootstrap.gnbId")
    transports = {selected: adapter.ran_transport, **adapter.gnb_transports}
    additional = sorted(adapter.gnb_transports)
    for transport in transports.values():
        label(transport.workload, "runtime gNB transport workload")
        require(transport.workload.startswith("gnb-"), "deployed RAN workload must start gnb-")
    cells = []
    for facility in city.facilities:
        if facility.kind != "gnb":
            continue
        label(facility.id, "facilities.id")
        transport = transports.get(facility.id)
        active = transport is not None
        # Undeployed declarations have no reserved IP or protocol identity.
        workload = transport.workload if active else "gnb-declared-" + hashlib.sha256(facility.id.encode()).hexdigest()[:16]
        cell = {"id": facility.id, "workload": workload,
                "position": [facility.position.x, facility.position.y], "serviceIds": sorted(s.id for s in services),
                "coverageRadiusM": DEFAULT_COVERAGE_RADIUS_M if facility.coverage_radius_m is msgspec.UNSET
                                   else facility.coverage_radius_m}
        if active:
            cell.update(networkIndex=transport.network_index, n3Host=transport.n3_host)
        cells.append(cell)
    compiled_services = {}
    for service in services:
        label(service.id, "serviceCatalog.id")
        require(service.sd is not None, "current adapter needs explicit SD; absent SD is unsupported, not silently replaced")
        compiled_services[service.id] = {"sst": service.sst, "sd": service.sd.lower(), "dnn": service.dnn,
                                          "uePool": adapter.service_pools[service.id]}
    links = []
    transport = values["bootstrap"]["upf"]
    networks = values.get("networks")
    require(isinstance(networks, dict), "explicit transport master mappings required")
    for name in ("n2", "n4", transport["n3Network"], transport["n6Network"]):
        master = networks.get(name)
        require(isinstance(master, str) and bool(master.strip()) and master == master.strip(),
                "explicit nonempty transport master mapping required: " + name)
    routes = {}
    for link in connectivity:
        if link.interface == "N3":
            pair = (link.from_id, link.to_id)
            require(pair not in routes, "duplicate N3 direction")
            if link.reachable:
                routes[pair] = link
    peers = {site: [g for g in transports if (g, site) in routes and (site, g) in routes]
             for site in compiled_sites}
    require(len(peers[central]) == len(transports), "bootstrap requires both explicit reachable N3 directions in connectivity profile")
    upf_slots = compile_upf_slots(adapter.upf_slots, sites=compiled_sites, service_pools=adapter.service_pools.values(),
        shared=transport, gnb_n3_hosts=[t.n3_host for t in transports.values()], central=central,
        default_capacity_mbps=adapter.latency_model.upf_capacity_mbps if adapter.latency_model is not None else None)
    upfs = [dict(transport, site=central, replicas=1, n3Host=10, n6Host=10)]
    reserved = {t.n3_host for t in transports.values()} | {10, int(IPv4Address(transport["n4Address"])) % 256}
    hosts = iter(h for h in range(30, 254) if h not in reserved)
    for site, policy in sorted(compiled_sites.items()):
        if not peers[site] or policy["deploymentEligibility"] != "requires-runtime-admission":
            continue
        count = min(policy["instanceLimits"].get("UPF", 0), policy["maxNfPods"])
        for ordinal in range(1 + (site == central), count + 1):
            host = next(hosts, None)
            require(host is not None, "UPF slots exceed available transport addresses")
            name = label(f"upf-{site}-{ordinal}", "UPF slot")
            require(len(name) <= 54, "UPF evidence service name too long")
            upfs.append(dict(transport, name=name, site=site, replicas=0, n3Host=host, n6Host=host,
                             n4Address=transport["n4Address"].rsplit(".", 1)[0] + "." + str(host)))
    bits = (len(upfs) - 1).bit_length()
    for name, service in compiled_services.items():
        pool = IPv4Network(service["uePool"])
        require(pool.num_addresses >> bits >= max(4, city.ues.count + 2), "UE pool too small for independent UPF pools")
        for upf, subnet in zip(upfs, pool.subnets(prefixlen_diff=bits)):
            upf.setdefault("uePools", {})[name] = str(subnet)
    for upf in upfs:
        site = upf["site"]
        for gnb_id in peers[site]:
            ran = transports[gnb_id]
            for up in (True, False):
                link = routes[gnb_id, site] if up else routes[site, gnb_id]
                delay = Decimal(str(link.declared_delay_ms)) * 1000
                require(delay == delay.to_integral_value(), "declared delay must be exactly representable in microseconds")
                links.append({"sourceId": ran.workload if up else upf["name"],
                    "targetId": upf["name"] if up else ran.workload,
                    "plane": "N3", "interface": "n3", "direction": "uplink" if up else "downlink",
                    "peerIp": upf["n3Subnet"] + "." + str(upf["n3Host"] if up else ran.n3_host),
                    "delayUs": int(delay), "computeSiteId": site, "tier": compiled_sites[site]["tier"], "cellId": gnb_id,
                    "model": "declared-connectivity/v1"})
    envelope = msgspec.to_builtins(adapter.host_envelope)
    # Decimal strings survive Helm's JSON float decoding even beyond 2**53.
    # The v1 runtime profile remains MiB; this conversion is exact, never rounded.
    for amount in (envelope, envelope["ranReserve"], envelope["systemReserve"]):
        amount["memoryBytes"] = str(amount.pop("memoryMiB") * MIB)
    ue = identity.per_ue_resources.times(city.ues.count)
    envelope["ueReserve"] = {"cpuMillicores": ue.cpu_millicores, "memoryBytes": str(ue.memory_bytes)}
    require(core.ran_resources.cpu_millicores * len(transports) <= envelope["ranReserve"]["cpuMillicores"]
            and core.ran_resources.memory_bytes * len(transports) <= int(envelope["ranReserve"]["memoryBytes"]),
            "RAN resources exceed host RAN reserve")
    core_cpu = sum(c.resources.cpu_millicores * c.count for c in core.components)
    core_memory = sum(c.resources.memory_bytes * c.count for c in core.components)
    require(core_cpu + sum(envelope[k]["cpuMillicores"] for k in ("ueReserve", "ranReserve", "systemReserve")) <= envelope["cpuMillicores"],
            "complete bootstrap exceeds declared host CPU envelope")
    require(core_memory + sum(int(envelope[k]["memoryBytes"]) for k in ("ueReserve", "ranReserve", "systemReserve")) <= int(envelope["memoryBytes"]),
            "complete bootstrap exceeds declared host memory envelope")
    transport_delay = {"enabled": adapter.transport_delay_enabled}
    if adapter.latency_model is not None:  # absent: segmented latency actuator disabled
        transport_delay["latencyModel"] = compiled_latency_model(adapter.latency_model)
    values["city"].update(schemaVersion="cityverse.city-infra/v2", coordinates=msgspec.to_builtins(city.coordinates),
        sites=compiled_sites, gnbs=cells, slices=compiled_services, hostEnvelope=envelope,
        transportDelay=transport_delay, n3Links=links, upfs=upfs)
    values["city"].pop("upfSlots", None)
    if upf_slots:
        require(not {s["id"] for s in upf_slots} & {u["name"] for u in upfs}, "UPF slots must use unique names")
        values["city"]["upfSlots"] = upf_slots
    values["bootstrap"].update(centralSiteId=central, selectedGnbId=selected)
    values["bootstrap"].pop("additionalGnbIds", None)
    values["bootstrap"].pop("gnbConfigurations", None)
    if additional:
        values["bootstrap"]["additionalGnbIds"] = additional
    pair = compile_pair(adapter.native_pair, count=city.ues.count, services=services)
    # Remove stale operational/base values; only the pinned typed profile owns this.
    values["bootstrap"].pop("nativePair", None)
    if pair is not None:
        values["bootstrap"]["nativePair"] = pair
        values["images"]["gnb"] = pair["image"]
    values["bootstrap"]["gnbConfiguration"] = configuration(values)
    if additional:
        # Same AMF/UPF/PLMN/TAC; unique gnbId/gnbName/N2/N3 per deployed gNB.
        values["bootstrap"]["gnbConfigurations"] = {gnb_id: configuration(values, gnb_id) for gnb_id in additional}
    contract = {"schemaVersion": "cityverse.compiled-city/v1", "cityId": city.city_id,
        "configDigest": validated.config_digest, "configRevision": validated.config_revision,
        "profilePins": msgspec.to_builtins(validated.profile_pins),
        "runtimeProfile": {"ref": adapter.ref, "version": adapter.version, "digest": adapter_digest},
        "definition": msgspec.to_builtins(city), "connectivity": msgspec.to_builtins(connectivity),
        "coreComponents": msgspec.to_builtins(core.components), "ranResources": msgspec.to_builtins(core.ran_resources),
        "registration": {"mode": "infrastructure-only" if not city.ues.count else "all-register",
            "expectedCount": city.ues.count, "identityProfileRef": city.ues.identity_profile_ref,
            "position": None, "pduSessionCreation": "on-scenario-demand", "applicationTraffic": False,
            "executionStatus": "not-applicable" if not city.ues.count else "blocked-native-identity-and-registration-profile-required"},
        "effectState": "declared", "nativeBootstrapExecuted": False}
    values["city"] = canonical_numbers(values["city"])
    contract["derivedCityDigest"] = digest(values["city"])
    values["compiledCity"] = contract
    if pair is not None:
        contract["nativePair"] = pair
    return values
