"""Resolve continuity requirements per UE."""

from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY, STRICT_CONTINUITY

class ContinuityConflict(ValueError):
    pass


def by_ue(children):
    modes = {}
    for child in children.values():
        ue, mode = child["ueId"], child.get("continuityRequirement")
        if mode not in (STRICT_CONTINUITY, OBSERVE_CONTINUITY):
            raise ContinuityConflict("Missing or unsupported continuity requirement")
        if modes.get(ue) != STRICT_CONTINUITY:
            modes[ue] = mode
    return modes
