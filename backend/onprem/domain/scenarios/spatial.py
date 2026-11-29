"""Validate spatial scenario demands and check their commissioned slot limits."""
from __future__ import annotations


# Commissioned metre city (local-cartesian, 24 km square); the former 0..24 km check in metres.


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
