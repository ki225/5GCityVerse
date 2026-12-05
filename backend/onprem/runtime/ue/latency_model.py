"""Segmented UE-to-UPF latency model: the single configurable source of its numbers.

EQUIVALENT MODEL, NOT A PHYSICAL VALUE. Virtual city metres are mapped onto an
amplified delay so that topology changes (a nearer gNB, a nearer UPF) are
measurable by the UE echo probe:

    one_way_ms = access_m * a + backhaul_m * b + tier_ms[upf tier] + app_m * c
    rtt_ms     = 2 * one_way_ms            (each segment jitters by +-jitter_ratio)
    access loss per direction = access_km * access_loss_per_km (backhaul/tier: 0)

access_m is the 2D distance from the UE's scenario position (positionSource
"scenario", never bootstrapPosition) to its serving gNB; backhaul_m is the
distance from that gNB to its UPF's facility. a > b is mandatory: otherwise a
gNB deployed nearer to the UE could not lower the delay.

app_m is the distance from the serving UPF's site to the site the demand's application Pod is placed on
(place_application); c = app_ms_per_m (config appMsPerMetre). An application at the UPF's own site adds 0, so a
demand without a placement (default site = the central site, where the shared UPF lives) keeps its previous RTT.
The segment is applied once on the UPF n6 uplink (round-trip share 2 * app_m * c), because application Pods run
without NET_ADMIN and cannot shape their own return path.

Not a delay but a shared bottleneck: each gNB's N3 has a fixed capacity (cellCapacityMbps, default 50, 0 = off) per
direction that all UEs under that gNB share, with a bounded queue (cellQueueMs). Delay and RTT numbers above are the
unloaded values; load adds queueing delay up to the queue bound and loss beyond it.

DEFAULT_LATENCY_MODEL holds the values decided by the project owner for P2c
(2026-11, "a=0.004 ms/m, b=0.001 ms/m, edge 1 / distributed 3 / central 6 ms,
jitter +-5 % per segment, access loss 0.1 %/km per direction"). A runtime
profile may override them through `latencyModel` (compiled to
city.transportDelay.latencyModel); load_latency_model() is the only reader.
"""
from dataclasses import dataclass, field
import math
from types import MappingProxyType

MODEL_NOTE = 'equivalent model, not a physical value'
TIERS = ('edge', 'distributed', 'central')
CONFIG_KEYS = frozenset({'enabled', 'aMsPerMetre', 'bMsPerMetre', 'tierMs', 'appMsPerMetre', 'jitterRatio', 'accessLossPerKm',
                         'cellCapacityMbps', 'cellQueueMs', 'upfCapacityMbps'})


def _number(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        raise ValueError(name + ' must be a finite nonnegative number')
    return float(value)


@dataclass(frozen=True)
class LatencyModel:
    a_ms_per_m: float = 0.004
    b_ms_per_m: float = 0.001
    tier_ms: dict = field(default_factory=lambda: {'edge': 1.0, 'distributed': 3.0, 'central': 6.0})
    jitter_ratio: float = 0.05
    access_loss_per_km: float = 0.001  # fraction per km per direction (0.001 == 0.1 %/km)
    note: str = MODEL_NOTE
    # Default 0.003 ms/m: with the shared UPF at the central site (12000, 12000) every non-central site is
    # >= 7000 m away (distributed 7000 m, edge 8485 m), i.e. >= 2 * 7000 * 0.003 = 42 ms RTT more than central.
    app_ms_per_m: float = 0.003
    # Shared cell capacity: every gNB's N3 carries at most this many Mbit/s per direction, shared by all UEs under
    # it (a UPF's downlink class per gNB gets the same figure). 0 turns the shared bottleneck off. cell_queue_ms
    # bounds the queue in front of the bottleneck (about that many ms of line-rate bytes), so overload shows up as
    # queueing delay up to that bound plus loss beyond it, never as unbounded delay.
    cell_capacity_mbps: float = 50.0
    cell_queue_ms: float = 60.0
    # UPF capacity per direction (shared UPF and the default of every slot; a slot may override it in the compiled
    # city). 0 = no UPF limit. Enforced by the same tc plan: HTB parent class on UPF n6 (uplink) and n3 (downlink).
    upf_capacity_mbps: float = 0.0

    def __post_init__(self):
        a = _number(self.a_ms_per_m, 'a_ms_per_m')
        b = _number(self.b_ms_per_m, 'b_ms_per_m')
        if not a > b:
            raise ValueError('latency model requires a_ms_per_m > b_ms_per_m (access must cost more than backhaul)')
        if not hasattr(self.tier_ms, 'keys') or set(self.tier_ms) != set(TIERS):
            raise ValueError('tier_ms requires exactly edge, distributed and central')
        tiers = {tier: _number(self.tier_ms[tier], 'tier_ms.' + tier) for tier in TIERS}
        if not tiers['edge'] <= tiers['distributed'] <= tiers['central']:
            raise ValueError('tier_ms must be monotonic: edge <= distributed <= central')
        _number(self.app_ms_per_m, 'app_ms_per_m')
        _number(self.cell_capacity_mbps, 'cell_capacity_mbps')
        queue = _number(self.cell_queue_ms, 'cell_queue_ms')
        upf = _number(self.upf_capacity_mbps, 'upf_capacity_mbps')
        if upf and not 1 <= upf <= 10000:
            raise ValueError('upf_capacity_mbps must be 0 (off) or between 1 and 10000')
        if (self.cell_capacity_mbps or upf) and not 1 <= queue <= 1000:
            raise ValueError('cell_queue_ms must be between 1 and 1000 ms')
        jitter = _number(self.jitter_ratio, 'jitter_ratio')
        if jitter >= 1:
            raise ValueError('jitter_ratio must be below 1')
        loss = _number(self.access_loss_per_km, 'access_loss_per_km')
        if loss > 1:
            raise ValueError('access_loss_per_km is a fraction and cannot exceed 1')
        object.__setattr__(self, 'tier_ms', MappingProxyType(tiers))

    def as_config(self):
        return {'aMsPerMetre': self.a_ms_per_m, 'bMsPerMetre': self.b_ms_per_m, 'tierMs': dict(self.tier_ms),
                'appMsPerMetre': self.app_ms_per_m, 'cellCapacityMbps': self.cell_capacity_mbps,
                'cellQueueMs': self.cell_queue_ms, 'upfCapacityMbps': self.upf_capacity_mbps, 'jitterRatio': self.jitter_ratio, 'accessLossPerKm': self.access_loss_per_km, 'note': self.note}


DEFAULT_LATENCY_MODEL = LatencyModel()


def tier_ms(model, tier):
    if tier not in model.tier_ms:
        raise ValueError('unknown UPF tier: ' + str(tier))
    return model.tier_ms[tier]


def access_ms(model, access_m):
    return _number(access_m, 'access_m') * model.a_ms_per_m


def backhaul_ms(model, backhaul_m):
    return _number(backhaul_m, 'backhaul_m') * model.b_ms_per_m


def app_ms(model, app_m):
    """One-way delay of the UPF-to-application segment."""
    return _number(app_m, 'app_m') * model.app_ms_per_m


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
    if upf_id is not None and upf_id == shared:
        mbps = model.upf_capacity_mbps
    else:
        rows = ((compiled or {}).get('city') or {}).get('upfSlots') or ()
        slot = next((s for s in rows if s.get('id') == upf_id), None)
        mbps = slot_capacity_mbps(slot, model) if slot is not None else 0
    return round(mbps * 1_000_000) if mbps and mbps > 0 else None


def one_way_ms(model, access_m, backhaul_m, tier, app_m=0.0):
    return access_ms(model, access_m) + backhaul_ms(model, backhaul_m) + tier_ms(model, tier) + app_ms(model, app_m)


def rtt_ms(model, access_m, backhaul_m, tier, app_m=0.0):
    """Nominal echo RTT (jitter is zero-mean, so it does not shift the nominal value)."""
    return 2 * one_way_ms(model, access_m, backhaul_m, tier, app_m)


def access_loss(model, access_m):
    """Per-direction loss fraction of the access segment."""
    return min(1.0, _number(access_m, 'access_m') / 1000 * model.access_loss_per_km)


def echo_loss(model, access_m):
    """Loss fraction seen by a round trip (both access directions)."""
    return 1 - (1 - access_loss(model, access_m)) ** 2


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
    base = DEFAULT_LATENCY_MODEL
    model = LatencyModel(a_ms_per_m=raw.get('aMsPerMetre', base.a_ms_per_m),
                         b_ms_per_m=raw.get('bMsPerMetre', base.b_ms_per_m),
                         tier_ms={**base.tier_ms, **(tiers or {})},
                         app_ms_per_m=raw.get('appMsPerMetre', base.app_ms_per_m),
                         cell_capacity_mbps=0 if raw.get('cellCapacityMbps', base.cell_capacity_mbps) is None
                         else raw.get('cellCapacityMbps', base.cell_capacity_mbps),
                         cell_queue_ms=raw.get('cellQueueMs', base.cell_queue_ms),
                         upf_capacity_mbps=0 if raw.get('upfCapacityMbps') is None else raw['upfCapacityMbps'],
                         jitter_ratio=raw.get('jitterRatio', base.jitter_ratio),
                         access_loss_per_km=raw.get('accessLossPerKm', base.access_loss_per_km))
    return model, enabled


def load_latency_model(compiled):
    """(model, enabled) from the compiled city; absent configuration means disabled."""
    raw = (((compiled or {}).get('city') or {}).get('transportDelay') or {}).get('latencyModel')
    return model_from_config(raw)
