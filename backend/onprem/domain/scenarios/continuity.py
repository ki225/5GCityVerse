"""A radio registration, PDU session and its applications belong to the UE, not just one demand."""

from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY, STRICT_CONTINUITY

INTERRUPTS = {"reattach_ue", "steer_session", "reestablish_sessions", "place_application",
              "remove_application", "stop_service_flows"}
PRESERVE = ("preserveRegistration", "preservePduSession", "preserveUeIp", "preserveApplicationConnection")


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


def _preserve(source):
    for key in PRESERVE:
        if key in source and type(source[key]) is not bool:
            raise ContinuityConflict("Invalid preservation rule")
    return any(source.get(key) for key in PRESERVE)


def protected_ues(body, current):
    """Match the frozen submission to the live scope, including legacy rounds that only stored demandContext."""
    contract = body.get("intentContract")
    if contract != current.get("intentContract"):
        raise ContinuityConflict("The intent contract changed")
    children = (contract or {}).get("children") or {}
    guidance = (contract or {}).get("invariantGuidance") or {}
    rows = current["startupReceipt"]["demands"]
    if contract is not None and (len(children) != len(rows) or set(children) != {r["demandId"] for r in rows}):
        raise ContinuityConflict("The intent demand scope changed")
    modes = by_ue(children)
    if (guidance.get("scope") == "scenario" or "continuityByUe" in guidance) and (
            guidance.get("continuityByUe") != modes or guidance.get("noPreemption") is not True):
        raise ContinuityConflict("Inconsistent per-UE guidance")
    protect_all = _preserve(guidance) or guidance.get("continuityRequirement") == STRICT_CONTINUITY
    protected = set()
    for row in rows:
        key, ue = row["demandId"], row["ueId"]
        child = children.get(key, {})
        if child and (child["ueId"] != ue or child.get("serviceId", row.get("serviceId")) != row.get("serviceId")):
            raise ContinuityConflict("The demand no longer belongs to the contracted service")
        sources = (child, row, (body.get("demandContext") or {}).get(key, {}),
                   (current.get("demandContext") or {}).get(key, {}))
        labels = {s["continuityRequirement"] for s in sources if "continuityRequirement" in s}
        if len(labels) > 1 or labels - {OBSERVE_CONTINUITY, STRICT_CONTINUITY}:
            raise ContinuityConflict("The demand continuity requirements disagree")
        if protect_all or STRICT_CONTINUITY in labels or any(_preserve(s) for s in sources):
            protected.add(ue)
    return protected


def interrupts(kind, protected, ue=None, *, rows=(), slot=None, owners=()):
    if kind == "drain_upf":
        return (any(r.get("upfId") == slot and r["ueId"] in protected for r in rows)
                or not protected.isdisjoint(owners))
    return kind in INTERRUPTS and ue in protected
