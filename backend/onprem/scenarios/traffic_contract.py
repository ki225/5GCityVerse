"""Additive traffic semantics. Offered load never supplies an SLA or capacity.

All rates in this view are decimal bps (1 Mbps = 1000000 bps). Capacity sources
are explicit caller supplied facts; missing facts remain unknown.
"""
from copy import deepcopy
import math
from typing import Literal, TypedDict

SCHEMA = 'cityverse.traffic-semantics/v1'
SENDER_MAX_KBPS_PER_UE_PER_DIRECTION = 4000
MAX_TRAFFIC_UES = 100


class DirectionalRates(TypedDict):
    uplinkBps: int | float
    downlinkBps: int | float
    combinedBps: int | float


class CapacityFact(TypedDict):
    scope: Literal['per-ue', 'scenario-total', 'slice-total', 'system-total']
    scopeId: str
    sourceKind: Literal['configured', 'physical', 'approved', 'policy']
    sourceRef: str
    rates: DirectionalRates
    validFrom: float
    validUntil: float


class CapacityState(TypedDict):
    status: Literal['unknown', 'current', 'expired', 'not_yet_valid']
    fact: CapacityFact | None


class TrafficSemantics(TypedDict):
    schemaVersion: str
    unit: Literal['bps']
    observedAt: float
    services: dict
    slices: dict
    system: dict
    sliceObjectives: dict
    limits: dict | None
    policyCeiling: CapacityState
    approvedCapacity: CapacityState
    configuredCapacity: CapacityState
    physicalCapacity: CapacityState


def directional_rates(uplink, downlink):
    if any(type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in (uplink, downlink)):
        raise ValueError('Rates must be finite nonnegative decimal bps')
    return dict(uplinkBps=uplink, downlinkBps=downlink, combinedBps=uplink + downlink)


def _sla_bps(sla):
    if sla is None:
        return None
    result = deepcopy(sla)
    for old, new in (('minUplinkMbps', 'minUplinkBps'), ('minDownlinkMbps', 'minDownlinkBps')):
        if old in result:
            value = result.pop(old)
            result[new] = value * 1_000_000 if value is not None else None
    return result


def capacity_fact(value, *, kind, now):
    """A descriptor is usable only within its own finite validity interval."""
    if type(now) not in (int, float) or not math.isfinite(now):
        raise ValueError('Finite observation time required')
    if value is None:
        return dict(status='unknown', fact=None)
    fields = {'scope', 'scopeId', 'sourceKind', 'sourceRef', 'rates', 'validFrom', 'validUntil'}
    if (not isinstance(value, dict) or set(value) != fields or value['sourceKind'] != kind
            or value['scope'] not in {'per-ue', 'scenario-total', 'slice-total', 'system-total'}
            or any(not isinstance(value[k], str) or not value[k] for k in ('scopeId', 'sourceRef'))
            or any(type(value[k]) not in (int, float) or not math.isfinite(value[k]) for k in ('validFrom', 'validUntil'))
            or value['validFrom'] >= value['validUntil']):
        raise ValueError('Invalid capacity source, scope or validity')
    rates = value['rates']
    if not isinstance(rates, dict) or set(rates) != {'uplinkBps', 'downlinkBps', 'combinedBps'}:
        raise ValueError('Capacity requires explicit directional rates')
    expected = directional_rates(rates['uplinkBps'], rates['downlinkBps'])
    if type(rates['combinedBps']) not in (int, float) or rates != expected:
        raise ValueError('Combined capacity must equal UL plus DL')
    return dict(status='current' if value['validFrom'] <= now < value['validUntil'] else 'expired' if now >= value['validUntil'] else 'not_yet_valid',
                fact=deepcopy(value))


def traffic_contract(resolved, *, now, limits=None, policy=None, approved=None,
                     configured=None, physical=None):
    """Project a compiled v2 requirement without changing its public schema.

    Descriptors never authorize actions: native admission and evidence gates
    must still validate exact round, generation and ownership independently.
    """
    if type(now) not in (int, float) or not math.isfinite(now):
        raise ValueError('Finite observation time required')
    if not isinstance(resolved, dict) or resolved.get('schemaVersion') != 'cityverse.resolved-service-requirements/v2':
        raise ValueError('Compiled service requirements v2 required')
    services = {}
    for name, row in resolved['services'].items():
        ul, dl, count = (row[k] for k in ('offeredUplinkKbpsPerUe', 'offeredDownlinkKbpsPerUe', 'ueCount'))
        if type(count) is not int or not 1 <= count <= MAX_TRAFFIC_UES:
            raise ValueError('Invalid traffic UE count')
        services[name] = dict(ueCount=count, slice=row['slice'],
            offeredPerUe=directional_rates(ul * 1000, dl * 1000), offeredTotal=directional_rates(ul * count * 1000, dl * count * 1000),
            sla=_sla_bps(row.get('sla')), evaluation=deepcopy(row.get('evaluation')))
    slices = {name: dict(ueCount=row['ueCount'],
        offeredTotal=directional_rates(row['offeredUplinkKbps'] * 1000, row['offeredDownlinkKbps'] * 1000),
        requiredMinimum=directional_rates(row['requiredUplinkKbps'] * 1000, row['requiredDownlinkKbps'] * 1000))
        for name, row in resolved['slices'].items()}
    ul = sum(row['offeredTotal']['uplinkBps'] for row in services.values())
    dl = sum(row['offeredTotal']['downlinkBps'] for row in services.values())
    return dict(schemaVersion=SCHEMA, unit='bps', observedAt=now,
        services=services, slices=slices, system=dict(ueCount=sum(r['ueCount'] for r in services.values()),
        offeredTotal=directional_rates(ul, dl)),
        sliceObjectives={key: dict(sla=_sla_bps(value['sla']), evaluation=deepcopy(value['evaluation']))
                         for key, value in resolved.get('sliceObjectives', {}).items()},
        limits=deepcopy(limits), policyCeiling=capacity_fact(policy, kind='policy', now=now),
        approvedCapacity=capacity_fact(approved, kind='approved', now=now),
        configuredCapacity=capacity_fact(configured, kind='configured', now=now),
        physicalCapacity=capacity_fact(physical, kind='physical', now=now))
