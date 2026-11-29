"""Canonical city demand, profiles, request validation and round envelope."""
from __future__ import annotations

from backend.onprem.core.config_files import service_profile_catalog
from copy import deepcopy
from types import MappingProxyType
from backend.onprem.core.errors import RoundConflict

_catalog = service_profile_catalog()
PROFILE_IDS = tuple(row['id'] for row in _catalog['profiles'])
if len(PROFILE_IDS) != 5 or len(set(PROFILE_IDS)) != 5:
    raise ValueError('Exactly five unique city service profiles required')
PROFILE_SLICES = MappingProxyType({row['id']: row['slice'] for row in _catalog['profiles']})
DEFAULT_TRAFFIC = MappingProxyType({row['id']: {
    'slice': row['slice'], 'protocol': 'udp',
    'offeredUplinkMbpsPerUe': row['offeredUplinkMbpsPerUe'],
    'offeredDownlinkMbpsPerUe': row['offeredDownlinkMbpsPerUe'],
} for row in _catalog['profiles']})

def public_catalog():
    return deepcopy(_catalog)

SCENARIO_SLICES = dict(PROFILE_SLICES)
EVENT_SLICES = {key:value for key,value in SCENARIO_SLICES.items() if key != 'web_browsing'}


class ScenarioRequestError(ValueError):
    def __init__(self, code, detail):
        super().__init__(detail)
        self.code = code


class RoundUnavailable(RoundConflict):
    """Valid input cannot currently run against the native environment."""


def idle_snapshot():
    return {"roundId": None, "generation": None, "policyRevision": 0, "sequence": 0,
            "observedAt": None, "stage": "idle", "executionOutcome": None,
            "cleanupStatus": "not_started", "allocation": {"baselineUes": 0,
            "events": dict.fromkeys(EVENT_SLICES, 0), "total": 0},
            "counts": dict.fromkeys(("allocated", "registered", "pduEstablished", "trafficVerified")),
            "perUe": [], "fleetLease": None, "actions": [], "measurements": [], "errors": [],
            "capabilities": {"start": False, "staticPolicy": False, "aiPolicy": False,
                             "reason": "Native scenario capability verification is incomplete"}}
