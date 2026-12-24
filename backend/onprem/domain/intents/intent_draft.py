"""Interpret explicit city requests locally. Only the pinned catalog can define an SLA."""
from decimal import Decimal
from datetime import datetime, timezone
from copy import deepcopy
import hashlib
import json
import re

from backend.onprem.core.errors import ApplicationError, ContractError
from backend.onprem.domain.city.definitions import bounds, position
from backend.onprem.domain.city.profiles import MAX_TARGET_SEND_BPS, MIN_TARGET_SEND_BPS, TARGET_SEND_STEP_BPS
from backend.onprem.domain.intents.city_resolution import (MAX_REFERENCE_LENGTH, OBSERVE_CONTINUITY, STRICT_CONTINUITY,
                                                          _continuity_complete, _quality_complete)

_ID = r"[\w.:-]+"
_FIELDS = {
    "ueId": rf"(?:請)?(?:讓|為)?\s*({_ID}(?:\s*、\s*{_ID})*)",
    "serviceId": rf"(?:使用|服務)\s*({_ID})",
    "traffic.profileId": rf"(?:流量設定|流量範本|profile)\s*({_ID})",
    "traffic.loadParameters.targetSendRateBps": r"(?:傳送速率|傳送|速率)?\s*(\d{1,16}(?:\.\d{1,6})?)\s*([mk]?bps)",
    "qualityLevel": r"(?:品質)?\s*(高品質|基本)",
    "continuityRequirement": r"(?:連線)?\s*(嚴格連線保持|僅觀測連線狀態)",
    "priority": r"優先權\s*(high|normal|low)",
}
RATE = "traffic.loadParameters.targetSendRateBps"
HARD_FIELDS = ("demandId", "ueId", "serviceId", "qualityLevel", "continuityRequirement", "traffic.profileId")
QUESTIONS = {
    "ueId": "這項要求適用哪些 UE？請填入城市清單內的 UE ID。",
    "serviceId": "這些 UE 要使用哪一項已授權的服務？",
    "traffic.profileId": "要使用該服務的哪個流量設定？",
    RATE: "傳送速率是多少？請註明 bps、kbps 或 Mbps。",
    "qualityLevel": "服務品質要求為基本或高品質？",
    "continuityRequirement": "需要嚴格連線保持或僅觀測連線狀態？請依目錄選擇。",
}


def rate_range(profile):
    """Intersection of the authorized profile and the rates the traffic job can actually represent."""
    if not profile.get("supportsTargetSendRate"):
        return None
    low, high = profile.get("minBps"), profile.get("maxBps")
    if type(low) not in (float, int) or type(high) not in (float, int):
        return None
    step = TARGET_SEND_STEP_BPS
    low = int(-(-max(low, MIN_TARGET_SEND_BPS) // step)) * step
    high = int(min(high, MAX_TARGET_SEND_BPS) // step) * step
    if low <= high:
        return dict(minBps=low, maxBps=high, stepBps=step)


def _example(roster, services, modes):
    if not modes:
        return None
    for ue in roster:
        for name in ue["serviceIds"]:
            service = services.get(name)
            if not service or not service["targetsAtDefaultRate"]:
                continue
            level = next(iter(service["targetsAtDefaultRate"]))
            for key, profile in service["trafficProfiles"].items():
                rate = profile["editableRange"]
                ids = (ue["ueId"], name, key)
                if not rate or not all(re.fullmatch(_ID, k) and "使用" not in k for k in ids):
                    continue
                text = (f"請讓 {ue['ueId']} 使用 {name}，流量設定 {key}，傳送速率 {rate['minBps']} bps，"
                        f"品質 {level}，連線 {modes[0]}")
                if len(text) <= MAX_REFERENCE_LENGTH:
                    return text


def capabilities(source):
    """Describe accepted inputs, not a guarantee of resource availability."""
    services = {}
    for name, service in source["catalog"].get("services", {}).items():
        targets = {level: profile["targets"] for level, profile in (service.get("qualityProfiles") or {}).items()
                   if _quality_complete(profile)}
        profiles = {key: dict(defaultBps=p.get("defaultBps"), editableRange=rate_range(p))
                    for key, p in (service.get("trafficProfiles") or {}).items() if p}
        services[name] = dict(targetsAtDefaultRate=targets, trafficProfiles=profiles)
    modes = [mode for mode in (STRICT_CONTINUITY, OBSERVE_CONTINUITY)
             if _continuity_complete(source.get("continuityProfile"), mode)]
    return dict(expectationObject="serviceDemand", scope="whole-city", services=services,
                feasibilityChecks=["FEASIBILITYCHECK_WITH_RECOMMENDATIONS"],
                negotiableFields=["targetSendRateBps"],
                context=dict(ueIds="exact-group", area=(source["cityDefinition"].get("coordinates") or {}).get("bounds"),
                             admission="admitFrom inclusive, admitUntil exclusive, timezone required"),
                continuityRequirements=modes, maxTextLength=MAX_REFERENCE_LENGTH,
                textExample=_example(source["cityDefinition"].get("ueRoster", []), services, modes))


def interpret(intent):
    """Read the UE/service clause followed by unordered named clauses. Never ignore an unknown constraint."""
    if type(intent) is not dict or set(intent) != {"text"}:
        raise ContractError("Expected an intent with text")
    text = intent["text"]
    if not isinstance(text, str) or not text.strip() or len(text) > MAX_REFERENCE_LENGTH:
        raise ContractError("A short city request is required")
    values, sources = {}, {}
    clauses = re.split(r"[,，;；。\n]", text.strip().rstrip("。"))
    first = re.split(r"(?=使用)", clauses.pop(0), maxsplit=1)
    for index, clause in enumerate([*first, *clauses]):
        clause = clause.strip()
        if not clause:
            continue
        for field, pattern in _FIELDS.items():
            if field == "ueId" and index:
                continue
            match = re.fullmatch(pattern, clause, re.I)
            if not match:
                continue
            if field in values:
                raise ApplicationError(422, "intent.duplicate_field", f"Repeated {field}")
            value = match[1]
            if field == RATE:
                bps = Decimal(value) * {"mbps": 1_000_000, "kbps": 1000, "bps": 1}[match[2].lower()]
                if bps != int(bps) or bps <= 0:
                    raise ApplicationError(422, "intent.invalid_rate", "A positive integer bps rate is required")
                value = int(bps)
            values[field], sources[field] = value, clause
            break
        else:
            raise ApplicationError(422, "intent.unsupported_clause", f"Check clause {index + 1} against the catalog example")
    missing = [dict(field=k, question=q) for k, q in QUESTIONS.items() if k not in values]
    if missing:
        raise ApplicationError(422, "intent.incomplete", "Clarify the request before saving",
                               body=dict(clarifications=missing, intentOrigin=dict(text=text, fieldSources=sources)))
    demands = []
    members = re.split(r"\s*、\s*", values["ueId"])
    if len(set(members)) != len(members):
        raise ApplicationError(422, "intent.duplicate_ue", "Specify each UE once in the group")
    for number, ue in enumerate(members, 1):
        demands.append(dict(demandId=f"d{number}", ueId=ue, serviceId=values["serviceId"],
                            traffic=dict(profileId=values["traffic.profileId"],
                                         loadParameters=dict(targetSendRateBps=values[RATE])),
                            **{k: values[k] for k in ("qualityLevel", "continuityRequirement", "priority") if k in values}))
    return demands, dict(text=text, fieldSources=sources)


def _instant(value):
    if not isinstance(value, str) or "T" not in value:
        raise ContractError("Expected ISO 8601 admission time")
    instant = datetime.fromisoformat(value)
    if instant.utcoffset() is None:
        raise ContractError("Admission time requires a timezone")
    return instant


def context(scope, source):
    """Contexts restrict the declared demands. They never silently add or drop a UE."""
    if type(scope) is not dict or set(scope) - {"cityId", "ueIds", "area", "admitFrom", "admitUntil"}:
        raise ContractError("Invalid intent context")
    city = source["cityDefinition"]
    members = sorted({d["ueId"] for d in source["serviceDemands"]})
    ids = scope.get("ueIds", members)
    if (scope.get("cityId", city["cityId"]) != city["cityId"] or not isinstance(ids, list)
            or not all(isinstance(v, str) for v in ids) or sorted(ids) != members):
        raise ApplicationError(422, "intent.group_mismatch", "The requested city and UE group must match the demands")
    if "area" in scope:
        coordinates = city.get("coordinates") or {}
        area = bounds(dict(coordinates, bounds=scope["area"]))
        for end in ("Min", "Max"):
            position(dict(x=area["x" + end], y=area["y" + end]), coordinates)
        roster = {row["ueId"]: row.get("position") for row in city["ueRoster"]}
        for demand in source["serviceDemands"]:
            point = demand.get("position") or roster.get(demand["ueId"])
            if not point or not all(area[k + "Min"] <= point[k] <= area[k + "Max"] for k in ("x", "y")):
                raise ApplicationError(422, "intent.outside_area", "A UE position is missing or outside the requested area")
            # Pin the checked coordinates rather than letting startup choose a different template position.
            demand["position"] = dict(x=point["x"], y=point["y"])
    times = {k: _instant(scope[k]) for k in ("admitFrom", "admitUntil") if k in scope}
    if len(times) == 2 and times["admitUntil"] <= times["admitFrom"]:
        raise ContractError("Admission window must be nonempty")
    return dict(scope, cityId=city["cityId"], ueIds=members)


def check_admission(scope, now=None):
    """This window limits the start time only. It is independent from each receiver measurement window."""
    now = now or datetime.now(timezone.utc)
    if (("admitFrom" in scope and now < _instant(scope["admitFrom"]))
            or ("admitUntil" in scope and now >= _instant(scope["admitUntil"]))):
        raise ApplicationError(422, "intent.outside_admission_window", "The requested start window is not open")


def policy(preferences):
    if preferences not in ([], ["targetSendRateBps"]):
        raise ContractError("Only the send rate can be marked as a preference")
    return dict(hardFields=list(HARD_FIELDS) + ([] if preferences else [RATE]),
                preferences=[RATE] if preferences else [], requiresAcceptance=True)


def check_revision(original, updated):
    """An accepted rate is pinned too. Changing the contract requires a new operator submission."""
    def locked(rows):
        return {d["demandId"]: (d["ueId"], d["serviceId"], d["qualityLevel"], d["continuityRequirement"], d["traffic"])
                for d in rows}
    if locked(original) != locked(updated):
        raise ApplicationError(409, "intent.contract_changed", "Submit a new intent to change accepted service requirements")


def rate_alternative(rows, catalog):
    """Only explicit rate preferences are eligible. The proposed rows still go through the full resolver."""
    if type(rows) is not list:
        return None
    alternative = None
    for index, row in enumerate(rows):
        try:
            demand = row["traffic"]
            rate = demand["loadParameters"].get("targetSendRateBps")
            profile = catalog["services"][row["serviceId"]]["trafficProfiles"][demand["profileId"]]
        except (AttributeError, TypeError, KeyError):
            return None  # let the normal parser reject malformed or unregistered input
        limits = rate_range(profile)
        if not limits or type(rate) not in (int, float) or not 0 < rate <= 2**53 - 1:
            continue
        step = limits["stepBps"]
        supported = max(limits["minBps"], min(limits["maxBps"], int(rate // step) * step))
        if supported != rate:
            if alternative is None:
                alternative = deepcopy(rows)
            alternative[index]["traffic"]["loadParameters"]["targetSendRateBps"] = supported
    return alternative


def recommendation_id(request, source):
    """Bind acknowledgement to both the original operator request and the currently resolved alternative."""
    proposed = {k: v for k, v in request.items() if k != "acceptRecommendation"}
    encoded = json.dumps([proposed, source], ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":"))
    return hashlib.sha256(encoded.encode()).hexdigest()


def contract(resolved, scope):
    """One downstream task per demand. The target IDs reference this revision's pinned qualityTargets."""
    ref = resolved["scenarioDemandRef"]
    parent = f"scenario-{ref['scenarioRunId']}-r{ref['revision']}"
    tasks = {}
    for demand in resolved["serviceDemands"]:
        key = demand["demandId"]
        tasks[key] = dict(intentId=f"{parent}/{key}", parentIntentId=parent, expectationId=key,
                          ueId=demand["ueId"], serviceId=demand["serviceId"], qualityLevel=demand["qualityLevel"],
                          continuityRequirement=demand["continuityRequirement"],
                          targetSendRateBps=demand["resolvedTraffic"]["targetSendRateBps"],
                          targetIds=[t["targetId"] for t in demand["resolvedQualityProfile"]["targets"]])
    return dict(intentId=parent, scenarioDemandRef=ref, context=scope,
                invariantGuidance=resolved["hardConstraints"], children=tasks)


def scenario_contract(resolved, scope):
    """Freeze operator-approved scenario constraints separately from the read-only city intent's write guards."""
    from backend.onprem.domain.scenarios.continuity import by_ue
    result = contract(resolved, scope)
    for demand in resolved["serviceDemands"]:
        result["children"][demand["demandId"]]["traffic"] = dict(profileId=demand["traffic"]["profileId"])
    result["invariantGuidance"] = dict(scope="scenario", noPreemption=True, continuityByUe=by_ue(result["children"]))
    return result
