"""Versioned adapter-only inputs absent from the domain's portable definitions."""
import ipaddress
from typing import Literal

import msgspec

from backend.onprem.domain.city.definitions import Value
from backend.onprem.core.struct_digest import digest
from .native_profile import NativePair


class Amount(Value):
    cpu_millicores: int
    memory_mi_b: int = msgspec.field(name="memoryMiB")


class HostEnvelope(Value):
    cpu_millicores: int
    memory_mi_b: int = msgspec.field(name="memoryMiB")
    allow_overcommit: Literal[False]
    system_reserve: Amount
    ran_reserve: Amount


class RanTransport(Value):
    workload: str
    network_index: int
    n3_host: int


class LatencyTierMs(Value):
    edge: float | None = None
    distributed: float | None = None
    central: float | None = None


class LatencyModelProfile(Value):
    enabled: bool
    a_ms_per_metre: float | None = None
    b_ms_per_metre: float | None = None
    tier_ms: LatencyTierMs | None = None
    jitter_ratio: float | None = None
    access_loss_per_km: float | None = None
    service_ms_per_metre: float | None = None
    backhaul_loss_per_km: float | None = None
    service_loss_per_km: float | None = None
    access_jitter_ratio: float | None = None
    backhaul_jitter_ratio: float | None = None
    service_jitter_ratio: float | None = None


class SiteApplications(Value):
    allowed: bool
    max_instances: int


class RuntimeProfile(Value):
    schema_version: Literal["cityverse.helm-adapter/v1"]
    ref: str
    version: str
    host_envelope: HostEnvelope
    service_pools: dict[str, str]
    ran_transport: RanTransport
    site_applications: dict[str, SiteApplications]
    transport_delay_enabled: bool
    native_pair: NativePair | None = None
    # Optional extra deployed gNBs (gNB facility id -> transport). The selected
    # bootstrap gNB always uses ran_transport; omitted ids stay declarations.
    gnb_transports: dict[str, RanTransport] = msgspec.field(default_factory=dict)
    # Optional segmented latency actuator (access/backhaul/UPF tier); absent = disabled.
    latency_model: LatencyModelProfile | None = None


def parse_runtime(raw):
    result = msgspec.convert(raw, type=RuntimeProfile, strict=True)
    if not result.ref.strip() or not result.version.strip():
        raise ValueError("runtime profile ref/version required")
    amounts = [result.host_envelope, result.host_envelope.system_reserve, result.host_envelope.ran_reserve]
    if any(a.cpu_millicores < 0 or a.memory_mi_b < 0 for a in amounts):
        raise ValueError("runtime host amounts must be nonnegative")
    if any(a.max_instances < 0 or (not a.allowed and a.max_instances != 0)
           for a in result.site_applications.values()):
        raise ValueError("invalid application admission profile")
    transports = [result.ran_transport, *result.gnb_transports.values()]
    if any(not 1 <= t.network_index <= 200 or not 31 <= t.n3_host <= 230 for t in transports):
        raise ValueError("selected RAN transport exceeds current IPv4 adapter range")
    for field in ("workload", "network_index", "n3_host"):
        if len({getattr(t, field) for t in transports}) != len(transports):
            raise ValueError("deployed gNB transports require unique workload, networkIndex and n3Host")
    if result.latency_model is not None:
        from backend.onprem.runtime.ue.latency_model import model_from_config
        model_from_config(compiled_latency_model(result.latency_model))  # ValueError on a > b, tiers, ranges
    pools = [ipaddress.ip_network(value, strict=True) for value in result.service_pools.values()]
    if any(pool.version != 4 for pool in pools) or any(
            a.overlaps(b) for i, a in enumerate(pools) for b in pools[i + 1:]):
        raise ValueError("service pools require disjoint IPv4 networks")
    raw = msgspec.to_builtins(result)
    if not raw["gnbTransports"]:
        raw.pop("gnbTransports")  # single-gNB profiles keep their historical digest
    if raw.get("latencyModel") is None:
        raw.pop("latencyModel", None)  # profiles without it keep their historical digest
    else:
        for key in ("serviceMsPerMetre", "backhaulLossPerKm", "serviceLossPerKm",
                    "accessJitterRatio", "backhaulJitterRatio", "serviceJitterRatio"):
            if raw["latencyModel"][key] is None:
                del raw["latencyModel"][key]
    return result, digest(raw)


def compiled_latency_model(profile):
    """city.transportDelay.latencyModel: the switch plus only the overridden numbers."""
    raw = {key: value for key, value in msgspec.to_builtins(profile).items() if value is not None}
    if "tierMs" in raw:
        raw["tierMs"] = {key: value for key, value in raw["tierMs"].items() if value is not None}
    return raw
