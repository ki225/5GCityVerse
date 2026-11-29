"""Interpret offered traffic and check it against the generator limits."""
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

import os

from backend.onprem.domain.scenarios.demand import RoundUnavailable, SCENARIO_SLICES
from backend.onprem.domain.scenarios.workload import QOS_MAX_KBPS, _PROFILES

ENVIRONMENT_KEY = "CITYVERSE_ONPREM_QOS_MAX_OFFERED_KBPS"
COMBINED_ENVIRONMENT_KEY = 'CITYVERSE_ONPREM_QOS_MAX_COMBINED_KBPS'
PER_UE_ENVIRONMENT_KEY = 'CITYVERSE_ONPREM_QOS_MAX_PER_UE_KBPS'
PER_SCENARIO_ENVIRONMENT_KEY = 'CITYVERSE_ONPREM_QOS_MAX_PER_SCENARIO_KBPS'


class TrafficAdmissionBlocked(RoundUnavailable):
    def __init__(self, code, detail, *, limits=None):
        super().__init__(detail)
        self.code = code
        self.limits = limits


def generator_limits(environ=None):
    environment = os.environ if environ is None else environ
    def setting(key, default, ceiling):
        raw = environment.get(key, str(default))
        if (not isinstance(raw, str) or not raw.isascii() or not raw.isdecimal()
                or len(raw) > 6 or not 1 <= int(raw) <= ceiling):
            raise TrafficAdmissionBlocked('TRAFFIC_GENERATOR_LIMIT_UNAVAILABLE',
                f'Invalid generator setting {key}; allowed integer 1..{ceiling} kbps',
                limits={'invalidSetting': key, 'maximumBps': ceiling * 1000})
        return int(raw), 'environment' if key in environment else 'default'
    direction, direction_source = setting(ENVIRONMENT_KEY, 10_000, QOS_MAX_KBPS)
    combined, combined_source = setting(COMBINED_ENVIRONMENT_KEY, direction * 2, QOS_MAX_KBPS * 2)
    per_ue, ue_source = setting(PER_UE_ENVIRONMENT_KEY, SENDER_MAX_KBPS_PER_UE_PER_DIRECTION, SENDER_MAX_KBPS_PER_UE_PER_DIRECTION)
    scenario, scenario_source = setting(PER_SCENARIO_ENVIRONMENT_KEY, direction, QOS_MAX_KBPS)
    return dict(schemaVersion='cityverse.generator-limits/v1', unit='bps',
        systemPerDirectionBps=direction * 1000, systemCombinedBps=combined * 1000,
        perUePerDirectionBps=per_ue * 1000, perScenarioPerDirectionBps=scenario * 1000,
        senderPerUePerDirectionBps=SENDER_MAX_KBPS_PER_UE_PER_DIRECTION * 1000,
        minUes=1, maxUes=MAX_TRAFFIC_UES, source='operator-generator-configuration',
        sources=dict(systemPerDirectionBps=direction_source, systemCombinedBps=combined_source,
            perUePerDirectionBps=ue_source, perScenarioPerDirectionBps=scenario_source), capacityVerified=False)


def admit_traffic(body, environ=None):
    if body.get('trafficMode', 'functional') != 'qos':
        return
    policy = generator_limits(environ)
    counts = {"web_browsing": body["baselineUes"], **body["events"]}
    if "serviceRequirements" in body:
        from backend.onprem.domain.scenarios.service_requirements import ServiceRequirementCompiler
        resolved = ServiceRequirementCompiler.compile(body["serviceRequirements"], body)
        rates = {name: (row['offeredUplinkKbpsPerUe'], row['offeredDownlinkKbpsPerUe'])
                 for name, row in resolved['services'].items()}
    else:
        rates = {name: (_PROFILES[name][1], _PROFILES[name][1]) for name in SCENARIO_SLICES if counts[name]}
    uplink = sum(counts[name] * rate[0] for name, rate in rates.items())
    downlink = sum(counts[name] * rate[1] for name, rate in rates.items())
    total, violations = sum(counts.values()), []
    def check(resource, requested, maximum, scope, scope_id='system'):
        if requested > maximum:
            violations.append(dict(resource=resource, requested=requested, limit=maximum,
                unit='bps', comparison='max', scope=scope, scopeId=scope_id))
    for direction, value in (('uplink', uplink), ('downlink', downlink)):
        check(direction + '_rate', value * 1000, policy['systemPerDirectionBps'], 'system-total')
    check('combined_rate', (uplink + downlink) * 1000, policy['systemCombinedBps'], 'system-total')
    for name, rate in rates.items():
        for direction, value in zip(('uplink', 'downlink'), rate):
            check(direction + '_rate', value * 1000, policy['perUePerDirectionBps'], 'per-ue', name)
            check('sender_' + direction + '_rate', value * 1000, policy['senderPerUePerDirectionBps'], 'sender', name)
            check(direction + '_rate', counts[name] * value * 1000, policy['perScenarioPerDirectionBps'], 'scenario-total', name)
    if not 1 <= total <= MAX_TRAFFIC_UES:
        violations.append(dict(resource='ue_count', requested=total, limit=1 if total < 1 else MAX_TRAFFIC_UES,
            unit='UE', comparison='min' if total < 1 else 'max', scope='system-total', scopeId='system'))
    if violations:
        legacy_violations = [dict(resource=row['resource'], requested=row['requested'] / 1000,
            limit=row['limit'] / 1000, unit='kbps', comparison=row['comparison'])
            for row in violations if row['scope'] == 'system-total' and row['resource'] in {'uplink_rate', 'downlink_rate'}]
        legacy_violations.extend({key: row[key] for key in ('resource', 'requested', 'limit', 'unit', 'comparison')}
            for row in violations if row['resource'] == 'ue_count')
        limits = dict(requestedUplinkKbps=uplink, requestedDownlinkKbps=downlink,
            maxOfferedKbps=policy['systemPerDirectionBps'] // 1000, requestedUes=total,
            minUes=1, maxUes=MAX_TRAFFIC_UES, violations=legacy_violations,
            scopedViolations=violations, generatorLimits=policy)
        raise TrafficAdmissionBlocked("TRAFFIC_GENERATOR_LIMIT_EXCEEDED",
            f'QoS requested UL {uplink} / DL {downlink} kbps and {total} UEs; '
            'generator limits exceeded; inspect scoped violations; no load was reduced', limits=limits)
    return policy
