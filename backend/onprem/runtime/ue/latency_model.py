"""Segmented UE-to-UPF latency model: the single configurable source of its numbers.

EQUIVALENT MODEL, NOT A PHYSICAL VALUE. Virtual city metres are mapped onto an
amplified delay so that topology changes (a nearer gNB, a nearer UPF) are
measurable by the UE echo probe:

    one_way_ms = access_m * a + backhaul_m * b + tier_ms[upf tier]
    rtt_ms     = 2 * one_way_ms            (each segment jitters by +-jitter_ratio)
    access loss per direction = access_km * access_loss_per_km (backhaul/tier: 0)

access_m is the 2D distance from the UE's scenario position (positionSource
"scenario", never bootstrapPosition) to its serving gNB; backhaul_m is the
distance from that gNB to its UPF's facility. a > b is mandatory: otherwise a
gNB deployed nearer to the UE could not lower the delay.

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
CONFIG_KEYS = frozenset({'enabled', 'aMsPerMetre', 'bMsPerMetre', 'tierMs', 'jitterRatio', 'accessLossPerKm'})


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
        jitter = _number(self.jitter_ratio, 'jitter_ratio')
        if jitter >= 1:
            raise ValueError('jitter_ratio must be below 1')
        loss = _number(self.access_loss_per_km, 'access_loss_per_km')
        if loss > 1:
            raise ValueError('access_loss_per_km is a fraction and cannot exceed 1')
        object.__setattr__(self, 'tier_ms', MappingProxyType(tiers))

    def as_config(self):
        return {'aMsPerMetre': self.a_ms_per_m, 'bMsPerMetre': self.b_ms_per_m, 'tierMs': dict(self.tier_ms),
                'jitterRatio': self.jitter_ratio, 'accessLossPerKm': self.access_loss_per_km, 'note': self.note}


DEFAULT_LATENCY_MODEL = LatencyModel()


def tier_ms(model, tier):
    if tier not in model.tier_ms:
        raise ValueError('unknown UPF tier: ' + str(tier))
    return model.tier_ms[tier]


def access_ms(model, access_m):
    return _number(access_m, 'access_m') * model.a_ms_per_m


def backhaul_ms(model, backhaul_m):
    return _number(backhaul_m, 'backhaul_m') * model.b_ms_per_m


def one_way_ms(model, access_m, backhaul_m, tier):
    return access_ms(model, access_m) + backhaul_ms(model, backhaul_m) + tier_ms(model, tier)


def rtt_ms(model, access_m, backhaul_m, tier):
    """Nominal echo RTT (jitter is zero-mean, so it does not shift the nominal value)."""
    return 2 * one_way_ms(model, access_m, backhaul_m, tier)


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
                         jitter_ratio=raw.get('jitterRatio', base.jitter_ratio),
                         access_loss_per_km=raw.get('accessLossPerKm', base.access_loss_per_km))
    return model, enabled


def load_latency_model(compiled):
    """(model, enabled) from the compiled city; absent configuration means disabled."""
    raw = (((compiled or {}).get('city') or {}).get('transportDelay') or {}).get('latencyModel')
    return model_from_config(raw)
