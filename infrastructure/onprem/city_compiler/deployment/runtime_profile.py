"""Versioned adapter-only inputs absent from the domain's portable definitions."""
import ipaddress
import math
import re
from typing import Literal

import msgspec

from backend.onprem.domain.city.definitions import Value
from backend.onprem.core.struct_digest import digest
from .pair_profile import RegistrationPair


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
    cell_capacity_mbps: float | None = None
    cell_queue_ms: float | None = None
    upf_capacity_mbps: float | None = None
    backhaul_loss_per_km: float | None = None
    service_loss_per_km: float | None = None
    access_jitter_ratio: float | None = None
    backhaul_jitter_ratio: float | None = None
    service_jitter_ratio: float | None = None


class SiteApplications(Value):
    allowed: bool
    max_instances: int


class UpfSlot(Value):
    """A pre-declared UPF slot; addresses and pool are derived by the compiler."""
    id: str
    site: str
    capacity_mbps: float | None = None   # per-direction capacity of this slot; absent = latencyModel.upfCapacityMbps


UPF_SLOT_ID = re.compile(r"^upf-[a-z0-9-]+$")


class RuntimeProfile(Value):
    schema_version: Literal["cityverse.helm-adapter/v1"]
    ref: str
    version: str
    host_envelope: HostEnvelope
    service_pools: dict[str, str]
    ran_transport: RanTransport
    site_applications: dict[str, SiteApplications]
    transport_delay_enabled: bool
    native_pair: RegistrationPair | None = None
    # Optional extra deployed gNBs (gNB facility id -> transport). The selected
    # bootstrap gNB always uses ran_transport; omitted ids stay declarations.
    gnb_transports: dict[str, RanTransport] = msgspec.field(default_factory=dict)
    # Optional segmented latency actuator (access/backhaul/UPF tier); absent = disabled.
    latency_model: LatencyModelProfile | None = None
    # Optional pre-declared UPF slots (ordered); the backend activates them at run time.
    upf_slots: list[UpfSlot] = msgspec.field(default_factory=list)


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
    ids = [slot.id for slot in result.upf_slots]
    if len(set(ids)) != len(ids) or any(not UPF_SLOT_ID.fullmatch(i) or len(i) > 63 for i in ids):
        raise ValueError("upfSlots ids must be unique and match ^upf-[a-z0-9-]+$")
    if len(ids) > 9:  # n3/n6 hosts .11-.19; .20 is the application endpoint (see upf_slots.py)
        raise ValueError("too many upfSlots for the current IPv4 adapter range")
    for slot in result.upf_slots:
        value = slot.capacity_mbps
        if value is not None and not (math.isfinite(value) and 1 <= value <= 10000):
            raise ValueError(f"upfSlots {slot.id}: capacityMbps must be between 1 and 10000")
    raw = msgspec.to_builtins(result)
    if not raw["upfSlots"]:
        raw.pop("upfSlots")  # profiles without slots keep their historical digest
    for slot in raw.get("upfSlots", ()):
        if slot.get("capacityMbps") is None:
            slot.pop("capacityMbps", None)  # slots without an override keep their historical digest
    if raw.get("latencyModel") is not None and raw["latencyModel"].get("upfCapacityMbps") is None:
        raw["latencyModel"].pop("upfCapacityMbps", None)  # profiles without it keep their historical digest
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
