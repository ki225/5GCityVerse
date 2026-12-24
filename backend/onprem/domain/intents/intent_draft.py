"""Interpret explicit city requests locally. Only the pinned catalog can define an SLA."""
from decimal import Decimal
import re

from backend.onprem.core.errors import ApplicationError, ContractError
from backend.onprem.domain.intents.city_resolution import MAX_REFERENCE_LENGTH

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
    missing = [k for k in _FIELDS if k != "priority" and k not in values]
    if missing:
        raise ApplicationError(422, "intent.incomplete", "Missing intent fields", body={"missing": missing})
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
