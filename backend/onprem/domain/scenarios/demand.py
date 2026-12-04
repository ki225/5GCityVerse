"""Canonical city demand, profiles, request validation and round envelope."""
from __future__ import annotations

from backend.onprem.core.config_files import service_profile_catalog
from types import MappingProxyType
from backend.onprem.core.errors import RoundConflict

_catalog = service_profile_catalog()
PROFILE_IDS = tuple(row['id'] for row in _catalog['profiles'])
if PROFILE_IDS != ('embb',):
    raise ValueError('The city catalog contains the single eMBB service')
PROFILE_SLICES = MappingProxyType({row['id']: row['slice'] for row in _catalog['profiles']})
SCENARIO_SLICES = dict(PROFILE_SLICES)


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
            "events": {}, "total": 0},
            "counts": dict.fromkeys(("allocated", "registered", "pduEstablished", "trafficVerified")),
            "perUe": [], "fleetLease": None, "actions": [], "measurements": [], "errors": [],
            "capabilities": {"start": False, "staticPolicy": False, "aiPolicy": False,
                             "reason": "Native scenario capability verification is incomplete"}}
