"""Location legality for future gNB/UPF deployment proposals.

The only authority is the city catalog (cityverse.city-catalog/v2, the same
document the frontend city map reads). This module is pure: no I/O and no
action kind of its own; validators of deployment actions call it.
"""
from dataclasses import dataclass

MAX_FACILITY_ID_LENGTH = 128
UPF_TIERS = ('central', 'distributed', 'edge')
WORKLOAD_KINDS = ('gnb', 'upf')
DECLARED_WORKLOAD_PREFIX = 'gnb-declared-'

# Reason codes (stable; part of the validator contract).
OK = 'ok'
UNSUPPORTED_KIND = 'unsupported_workload_kind'
INVALID_ID = 'invalid_facility_id'
NOT_IN_CATALOG = 'facility_not_in_catalog'
KIND_MISMATCH = 'facility_kind_mismatch'
GNB_ALREADY_DEPLOYED = 'gnb_already_deployed'
GNB_STATE_UNKNOWN = 'gnb_deployment_state_unknown'


@dataclass(frozen=True)
class LocationCheck:
    ok: bool
    reason_code: str
    facility_id: object = None
    facility_tier: str | None = None


def catalog_facilities(city_catalog):
    """Facility id -> tier ('central'/'distributed'/'edge'/'gnb') from a city catalog."""
    if not isinstance(city_catalog, dict):
        return {}
    result = {row['siteId']: row['tier'] for row in city_catalog.get('sites') or ()
        if isinstance(row, dict) and isinstance(row.get('siteId'), str)}
    for row in city_catalog.get('gnbs') or ():
        if isinstance(row, dict) and isinstance(row.get('cellId'), str):
            result[row['cellId']] = 'gnb'
    return result


def validate_deployable_location(city_catalog, kind, facility_id, *, deployed_gnb_ids=None):
    """Accept only a catalog facility of the right tier; gNB also must be undeployed.

    `deployed_gnb_ids` is the observed set of deployed gNB facility ids (the
    static catalog carries no deployment flag). None means unknown: a gNB
    location is then refused rather than assumed free.
    """
    def refuse(code, tier=None):
        return LocationCheck(False, code, facility_id if isinstance(facility_id, str) else None, tier)
    if kind not in WORKLOAD_KINDS:
        return refuse(UNSUPPORTED_KIND)
    if (not isinstance(facility_id, str) or not facility_id.strip()
            or len(facility_id) > MAX_FACILITY_ID_LENGTH):
        return refuse(INVALID_ID)
    facilities = catalog_facilities(city_catalog)
    tier = facilities.get(facility_id)
    # Workload names (e.g. gnb-declared-<hash>, gnb-embb) are not facility ids, even if a catalog row repeats one.
    if tier is None or facility_id.startswith(DECLARED_WORKLOAD_PREFIX):
        return refuse(NOT_IN_CATALOG)
    if kind == 'gnb':
        if tier != 'gnb':
            return refuse(KIND_MISMATCH, tier)
        gnb_ids = {fid for fid, t in facilities.items() if t == 'gnb'}
        if deployed_gnb_ids is None or not set(deployed_gnb_ids) <= gnb_ids:
            # An id outside the catalog's gNB facilities (a workload name) makes the deployed set unreadable.
            return refuse(GNB_STATE_UNKNOWN, tier)
        if facility_id in deployed_gnb_ids:
            return refuse(GNB_ALREADY_DEPLOYED, tier)
    elif tier not in UPF_TIERS:
        return refuse(KIND_MISMATCH, tier)
    return LocationCheck(True, OK, facility_id, tier)
