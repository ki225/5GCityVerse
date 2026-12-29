from dataclasses import dataclass, field
import math
from types import MappingProxyType

MODEL_NOTE = 'equivalent model, not a physical value'
TIERS = ('edge', 'distributed', 'central')
JITTER_FIELDS = ('access_jitter_ratio', 'backhaul_jitter_ratio', 'service_jitter_ratio')
LOSS_FIELDS = ('access_loss_per_km', 'backhaul_loss_per_km', 'service_loss_per_km')
CONFIG_FIELDS = {
    'aMsPerMetre': 'a_ms_per_m', 'bMsPerMetre': 'b_ms_per_m', 'serviceMsPerMetre': 'service_ms_per_m',
    'jitterRatio': 'jitter_ratio', 'accessJitterRatio': 'access_jitter_ratio',
    'backhaulJitterRatio': 'backhaul_jitter_ratio', 'serviceJitterRatio': 'service_jitter_ratio',
    'accessLossPerKm': 'access_loss_per_km', 'backhaulLossPerKm': 'backhaul_loss_per_km',
    'serviceLossPerKm': 'service_loss_per_km',
    'cellCapacityMbps': 'cell_capacity_mbps', 'cellQueueMs': 'cell_queue_ms',
    'upfCapacityMbps': 'upf_capacity_mbps',
}
CONFIG_KEYS = frozenset({'enabled', 'tierMs', *CONFIG_FIELDS})


def _number(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        raise ValueError(name + ' must be a finite nonnegative number')
    return float(value)


@dataclass(frozen=True)
class LatencyModel:
    a_ms_per_m: float = 0.002
    b_ms_per_m: float = 0.0005
    tier_ms: dict = field(default_factory=lambda: {'edge': 0.5, 'distributed': 1.5, 'central': 3.0})
    jitter_ratio: float = 0.05
    access_loss_per_km: float = 0.001  # fraction per km per direction (0.001 == 0.1 %/km)
    note: str = MODEL_NOTE
    service_ms_per_m: float = 0.0005
    backhaul_loss_per_km: float = 0.0
    service_loss_per_km: float = 0.0
    access_jitter_ratio: float | None = None
    backhaul_jitter_ratio: float | None = None
    service_jitter_ratio: float | None = None
    cell_capacity_mbps: float = 50.0
    cell_queue_ms: float = 60.0
    upf_capacity_mbps: float = 0.0

    def __post_init__(self):
        a = _number(self.a_ms_per_m, 'a_ms_per_m')
        b = _number(self.b_ms_per_m, 'b_ms_per_m')
        _number(self.service_ms_per_m, 'service_ms_per_m')
        _number(self.cell_capacity_mbps, 'cell_capacity_mbps')
        queue = _number(self.cell_queue_ms, 'cell_queue_ms')
        upf = _number(self.upf_capacity_mbps, 'upf_capacity_mbps')
        if upf and not 1 <= upf <= 10000:
            raise ValueError('upf_capacity_mbps must be 0 (off) or between 1 and 10000')
        if (self.cell_capacity_mbps or upf) and not 1 <= queue <= 1000:
            raise ValueError('cell_queue_ms must be between 1 and 1000 ms')
        if not a > b:
            raise ValueError('latency model requires a_ms_per_m > b_ms_per_m (access must cost more than backhaul)')
        if not hasattr(self.tier_ms, 'keys') or set(self.tier_ms) != set(TIERS):
            raise ValueError('tier_ms requires exactly edge, distributed and central')
        tiers = {tier: _number(self.tier_ms[tier], 'tier_ms.' + tier) for tier in TIERS}
        if not tiers['edge'] <= tiers['distributed'] <= tiers['central']:
            raise ValueError('tier_ms must be monotonic: edge <= distributed <= central')
        if _number(self.jitter_ratio, 'jitter_ratio') >= 1:
            raise ValueError('jitter_ratio must be below 1')
        for name in JITTER_FIELDS:
            value = getattr(self, name)
            value = _number(self.jitter_ratio if value is None else value, name)
            if value >= 1:
                raise ValueError(name + ' must be below 1')
            object.__setattr__(self, name, value)
        for name in LOSS_FIELDS:
            if _number(getattr(self, name), name) > 1:
                raise ValueError(name + ' is a fraction and cannot exceed 1')
        object.__setattr__(self, 'tier_ms', MappingProxyType(tiers))

    def as_config(self):
        return {**{key: getattr(self, name) for key, name in CONFIG_FIELDS.items()},
                'tierMs': dict(self.tier_ms), 'note': self.note}


DEFAULT_LATENCY_MODEL = LatencyModel()


def tier_ms(model, tier):
    if tier not in model.tier_ms:
        raise ValueError('unknown UPF tier: ' + str(tier))
    return model.tier_ms[tier]


def access_ms(model, access_m):
    return _number(access_m, 'access_m') * model.a_ms_per_m


def backhaul_ms(model, backhaul_m):
    return _number(backhaul_m, 'backhaul_m') * model.b_ms_per_m


def service_ms(model, service_m):
    return _number(service_m, 'service_m') * model.service_ms_per_m


def one_way_ms(model, access_m, backhaul_m, tier, service_m=0):
    return (access_ms(model, access_m) + backhaul_ms(model, backhaul_m) + tier_ms(model, tier)
            + service_ms(model, service_m))


def rtt_ms(model, access_m, backhaul_m, tier, service_m=0):
    """Nominal echo RTT (jitter is zero-mean, so it does not shift the nominal value)."""
    return 2 * one_way_ms(model, access_m, backhaul_m, tier, service_m)


def _loss(distance_m, name, per_km):
    return min(1.0, _number(distance_m, name) / 1000 * per_km)


def access_loss(model, access_m):
    """Per-direction loss fraction of the access segment."""
    return _loss(access_m, 'access_m', model.access_loss_per_km)


def backhaul_loss(model, backhaul_m):
    return _loss(backhaul_m, 'backhaul_m', model.backhaul_loss_per_km)


def service_loss(model, service_m):
    return _loss(service_m, 'service_m', model.service_loss_per_km)


def echo_loss(model, access_m, backhaul_m=0, service_m=0):
    delivered = ((1 - access_loss(model, access_m)) * (1 - backhaul_loss(model, backhaul_m))
                 * (1 - service_loss(model, service_m)))
    return 1 - delivered ** 2


def model_from_config(raw):
    """(model, enabled) from a latencyModel mapping; omitted fields keep DEFAULT_LATENCY_MODEL values."""
    if raw is None:
        return DEFAULT_LATENCY_MODEL, False
    if not isinstance(raw, dict) or set(raw) - CONFIG_KEYS - {'note'}:
        raise ValueError('unknown latencyModel field')
    enabled = raw.get('enabled', False)
    if type(enabled) is not bool:
        raise ValueError('latencyModel.enabled must be boolean')
    tiers = raw.get('tierMs')
    if tiers is not None and (not isinstance(tiers, dict) or set(tiers) - set(TIERS)):
        raise ValueError('latencyModel.tierMs accepts only edge, distributed and central')
    overrides = {name: raw[key] for key, name in CONFIG_FIELDS.items() if key in raw}
    for key in ('cell_capacity_mbps', 'upf_capacity_mbps'):
        if key in overrides and overrides[key] is None:
            overrides[key] = 0
    model = LatencyModel(tier_ms={**DEFAULT_LATENCY_MODEL.tier_ms, **(tiers or {})}, **overrides)
    return model, enabled


def load_latency_model(compiled):
    """(model, enabled) from the compiled city; absent configuration means disabled."""
    raw = (((compiled or {}).get('city') or {}).get('transportDelay') or {}).get('latencyModel')
    return model_from_config(raw)


def cell_capacity_bps(model):
    """Per-gNB N3 capacity in bit/s per direction; None when the shared bottleneck is off."""
    return round(model.cell_capacity_mbps * 1_000_000) if model.cell_capacity_mbps > 0 else None


def slot_capacity_mbps(slot, model):
    """Capacity (Mbit/s per direction) of a compiled upfSlots row: its own value or the model default; 0 = off."""
    value = slot.get('capacityMbps') if isinstance(slot, dict) else None
    if value is None:
        return model.upf_capacity_mbps
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not 1 <= value <= 10000:
        raise ValueError('upfSlots capacityMbps must be between 1 and 10000')
    return float(value)


def upf_capacity_bps(model, compiled, upf_id):
    """Per-direction capacity of one UPF in bit/s (shared UPF: latencyModel; slot: its row, else the model default);
    None = no limit, also for an unknown id."""
    shared = (((compiled or {}).get('bootstrap') or {}).get('upf') or {}).get('name')
    static = ((compiled or {}).get('city') or {}).get('upfs') or ()
    if upf_id is not None and (upf_id == shared or any(u['name'] == upf_id for u in static)):
        mbps = model.upf_capacity_mbps
    else:
        rows = ((compiled or {}).get('city') or {}).get('upfSlots') or ()
        slot = next((s for s in rows if s.get('id') == upf_id), None)
        mbps = slot_capacity_mbps(slot, model) if slot is not None else 0
    return round(mbps * 1_000_000) if mbps and mbps > 0 else None
