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


def application_limits(commission, profile_ref):
    import msgspec
    from backend.onprem.domain.city.profiles import ApplicationProfile
    compiled = commission.compiled
    central = compiled['bootstrap']['centralSiteId']
    record = next(r for r in commission.source_profiles if r.kind == 'application' and r.ref == profile_ref)
    profile = msgspec.json.decode(record.payload, type=ApplicationProfile)
    movable = profile.placement == commission.city.definition.application_services.placement == 'allowed-sites'
    limits = {}
    for name, site in compiled['city']['sites'].items():
        if (name != central and not movable or 'application' not in site['allowedWorkloadKinds']
                or site['deploymentEligibility'] != 'requires-runtime-admission'):
            continue
        budget = site['admissionBudget']
        limit = budget['maxApplicationInstances']
        for cap, request in ((budget['cpuMillicores'], profile.resources.cpu_millicores),
                             (int(budget['memoryBytes']), profile.resources.memory_bytes)):
            if request:
                limit = min(limit, cap // request)
        if limit > 0:
            limits[name] = limit
    return limits


def check_application_start(commission, demands):
    central = commission.compiled['bootstrap']['centralSiteId']
    for ref in {d.application_profile_ref for d in demands}:
        if len(demands) > application_limits(commission, ref).get(central, 0):
            raise ApplicationError(422, 'no_application_site', 'Central site cannot admit the requested applications')
