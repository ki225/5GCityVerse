"""Validate spatial scenario demands and check their commissioned slot limits."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
from copy import deepcopy
import math
import re


class SpatialDemandIneligible(EvidenceConflict):
    """Complete native proof is available, but requested demand cannot fit."""
    DETAILS = {
        'SPATIAL_SLICE_UNAVAILABLE': 'No commissioned gNB supports the requested slice',
        'SPATIAL_COVERAGE_UNAVAILABLE': 'Requested location is outside commissioned gNB coverage',
        'SPATIAL_CAPACITY_EXCEEDED': 'Requested demand exceeds available commissioned gNB capacity',
    }

    def __init__(self, blocked_groups):
        self.blocked_groups = deepcopy(blocked_groups)
        super().__init__('Requested spatial demand is not eligible')




def assign_allocation(allocation, body, resolution):
    """No grouped resolution can authorize an allocation mutation."""
    raise EvidenceIntegrityFault('startup_executor_not_configured')


def validate_spatial_request(body, *, historical=False):
    """Validate the legacy grouped request shape; only historical replay may use it."""
    present = {'topologyRevision', 'demandGroups'} & set(body)
    if not present:
        return
    if present != {'topologyRevision', 'demandGroups'}:
        raise ValueError('Provide topologyRevision and demandGroups together')
    if type(body['topologyRevision']) is not int or body['topologyRevision'] < 1:
        raise ValueError('topologyRevision must be a positive integer')
    if not historical:
        raise ValueError('Legacy grouped spatial request retired; use structured city demands')
    validate_demand_groups(body['demandGroups'],
                           expected_counts={'web_browsing': body['baselineUes'], **body['events']})


# Commissioned metre city (local-cartesian, 24 km square); the former 0..24 km check in metres.
DEFAULT_CITY_COORDINATES = {'unit': 'm', 'system': 'local-cartesian', 'displayBounds': 'same-as-city-bounds',
                            'bounds': {'xMin': 0, 'xMax': 24000, 'yMin': 0, 'yMax': 24000}}


def validate_demand_groups(groups, *, expected_counts=None, coordinates=None):
    """Validate point demand groups of the current structured demand shape.

    Used where the groups were already admitted through structured city demands
    (exact replacement, device scope); it does not accept a client request.
    Positions must lie within the city's metre bounds (default: the 24 km city).
    """
    from backend.onprem.domain.scenarios.demand import SCENARIO_SLICES
    from backend.onprem.domain.city.definitions import position as validate_position
    if not isinstance(groups, list) or not 1 <= len(groups) <= 100:
        raise ValueError('demandGroups must contain 1 to 100 groups')
    counts, seen = dict.fromkeys(SCENARIO_SLICES, 0), set()
    for group in groups:
        required = {'groupId', 'profileId', 'ueCount', 'sourceLocation'}
        if not isinstance(group, dict) or not required <= set(group) or set(group) - required - {'serviceId', 'deviceIds'}:
            raise ValueError('Each demand group requires groupId, profileId, ueCount and sourceLocation')
        if 'serviceId' in group and (not isinstance(group['serviceId'], str)
                or re.fullmatch(r'[A-Za-z0-9_.:-]{1,100}', group['serviceId']) is None):
            raise ValueError('serviceId must be a bounded service identifier')
        identifier = group['groupId']
        if not isinstance(identifier, str) or re.fullmatch(r'[A-Za-z0-9_.:-]{1,100}', identifier) is None or identifier in seen:
            raise ValueError('Demand group IDs must be unique bounded identifiers')
        seen.add(identifier)
        event, count = group['profileId'], group['ueCount']
        if not isinstance(event, str) or event not in counts or type(count) is not int or count < 1:
            raise ValueError('Demand groups require a known event and positive integer ueCount')
        if 'deviceIds' in group:
            ids = group['deviceIds']
            if (not isinstance(ids, list) or len(ids) != count or len(set(ids)) != len(ids)
                    or any(not isinstance(i, str) or re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:/-]{0,199}', i) is None for i in ids)):
                raise ValueError('deviceIds must contain exactly the requested unique device identities')
        location = group['sourceLocation']
        if (not isinstance(location, dict) or not {'type', 'position'} <= set(location)
                or set(location) - {'type', 'position', 'buildingId'} or location['type'] != 'point'):
            raise ValueError('sourceLocation must be a point with position')
        if 'buildingId' in location and (not isinstance(location['buildingId'], str)
                or re.fullmatch(r'[A-Za-z0-9_.:-]{1,100}', location['buildingId']) is None):
            raise ValueError('buildingId must be a bounded map object identifier')
        position = location['position']
        if not isinstance(position, dict) or set(position) != {'x', 'y'}:
            raise ValueError('Position requires exactly x and y in metres')
        if any(type(v) not in (int, float) or not math.isfinite(v) for v in position.values()):
            raise ValueError('Position must contain finite numbers')
        validate_position(position, coordinates or DEFAULT_CITY_COORDINATES)
        counts[event] += count
    if expected_counts is not None and counts != expected_counts:
        raise ValueError('Demand group counts must exactly match baselineUes and each event count')


def bind_spatial_groups(allocation, rows):
    """Annotate real allocated identities without inventing attachment evidence."""
    groups = allocation.get('demandGroups')
    if not groups:
        return rows
    result = deepcopy(rows)
    for scenario in {group['profileId'] for group in groups}:
        members = sorted((row for row in result if row['scenario'] == scenario), key=lambda row: row['supi'])
        offset = 0
        for group in groups:
            if group['profileId'] != scenario:
                continue
            end = offset + group['ueCount']
            if end > len(members):
                raise ValueError('Spatial demand exceeds real allocated identities')
            for row in members[offset:end]:
                row['demandGroupId'] = group['groupId']
                row['sourceLocation'] = deepcopy(group['sourceLocation'])
                if 'serviceId' in group:
                    row['serviceId'] = group['serviceId']
            offset = end
        if offset != len(members):
            raise ValueError('Spatial demand does not cover real allocated identities')
    return result

from backend.onprem.core.errors import ApplicationError

AI_DEMAND_CODE = 'scenario.ai_receiver_demand_required'
SLOT_DEMAND_CODE = 'scenario.demand_exceeds_application_slots'


def application_slot_counts(profile_bindings):
    """Commissioned slot count per application profile ref (read from the commission, never hardcoded)."""
    counts = {}
    for pin in (profile_bindings or {}).values():
        counts[pin['ref']] = counts.get(pin['ref'], 0) + 1
    return counts


def check_demands_fit_slots(profile_refs, profile_bindings):
    """422 when more demands need a profile than it has commissioned slots."""
    slots = application_slot_counts(profile_bindings)
    needed = {}
    for ref in profile_refs:
        needed[ref] = needed.get(ref, 0) + 1
    for ref, count in sorted(needed.items()):
        if count > slots.get(ref, 0):
            raise ApplicationError(422, SLOT_DEMAND_CODE,
                'Scenario demands exceed the commissioned application slots (%d demands, %d slots)'
                % (count, slots.get(ref, 0)))


def check_ai_demand_count(count):
    """AI managed needs at least one receiver demand; the upper bound is the slot count (P0)."""
    if count < 1:
        raise ApplicationError(422, AI_DEMAND_CODE, 'AI managed scenarios need at least one receiver demand')
