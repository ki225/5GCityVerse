import re
import unicodedata
from decimal import Decimal

from backend.onprem.domain.city.definitions import position
from backend.onprem.domain.intents.city_resolution import (
    OBSERVE_CONTINUITY, STRICT_CONTINUITY, parse_service_demands,
)


MAX_TEXT_LENGTH = 4000
MAX_FLOWS = 32

_SERVICE_NAMES = {
    "web": ("網頁瀏覽", "web browsing"), "web_browsing": ("網頁瀏覽", "web browsing"),
    "video": ("影音串流", "video streaming"), "video_streaming": ("影音串流", "video streaming"),
    "realtime_control": ("即時控制", "realtime control", "real-time control"),
    "connected_traffic": ("聯網交通", "connected traffic"), "factory_iot": ("工廠物聯網", "factory iot"),
    "embb": ("行動寬頻",), "urllc": ("低延遲通訊",), "mmtc": ("大量裝置通訊",), "v2x": ("聯網交通",),
}
_APPLICATION_NAMES = {
    "web-browsing": ("網頁瀏覽", "web browsing"), "video-streaming": ("影音串流", "video streaming"),
    "video-meeting": ("視訊會議", "video meeting"), "online-gaming": ("線上遊戲", "online gaming"),
    "monitoring": ("影像監控",), "iot-telemetry": ("感測器回報", "iot telemetry"),
}
_QUALITY = {"高品質": ("高品質", "high quality", "high-quality"),
            "基本": ("基本品質", "基本", "basic quality", "basic")}
_CONTINUITY = {
    STRICT_CONTINUITY: (STRICT_CONTINUITY, "嚴格連線", "strict connection continuity", "strict continuity"),
    OBSERVE_CONTINUITY: (OBSERVE_CONTINUITY, "僅觀測連線", "observe connection only", "observe only", "observe-only"),
}
_PREFERENCE = {
    "hard": ("不可協商", "不能協商", "non-negotiable", "not negotiable", "硬性要求", "硬性", "必須", "hard requirement", "must"),
    "negotiable": ("可協商", "negotiable"),
}
_DIRECTIONS = {
    "uplink": ("上行", "上傳", "uplink", "upload", "ul"), "downlink": ("下行", "下載", "downlink", "download", "dl"),
    "bidirectional": ("雙向", "bidirectional"),
}
_SHORT_DIRECTIONS = {"ul": "uplink", "dl": "downlink"}
_PROTOCOLS = {"tcp": ("tcp",), "udp": ("udp",)}
_NUMBER = r"-?\d+(?:\.\d+)?"
_POSITION = re.compile(
    rf"(?:位置|座標|position|location)\s*(?:at\s*)?[:=]?\s*\(\s*({_NUMBER})\s*,\s*({_NUMBER})\s*\)(?:\s*m(?![A-Za-z]))?",
    re.IGNORECASE)
_RATE = re.compile(r"(?<![\d.,A-Za-z_-])(\d+(?:\.\d+)?)\s*(?:[Mm]bps|Mb/s)(?![A-Za-z0-9_/])")
_FILLER_EN = re.compile(
    r"(?<![A-Za-z0-9_-])(?:please|i want|i need|for|add|create|start|set up|set|to|use|using|with|at|a|an|the|of|and|on|"
    r"service|flow|traffic|quality|rate|send|profile|ue|continuity|run)(?![A-Za-z0-9_-])", re.IGNORECASE)
_FILLER_ZH = re.compile(
    "請|幫我|幫|給|讓|使用|需要|我要|要|進行|開啟|啟動|建立|新增|設定|一條|一個|一項|流量類型|流量|服務|品質|"
    "傳送速率|速率|傳輸|連線保持|類型|裝置|的|以|在|和|並|且|為|用")


def _words(aliases):
    ordered = sorted(aliases, key=len, reverse=True)
    parts = [("(?<![A-Za-z0-9_-])" + re.escape(a) + "(?![A-Za-z0-9_-])") if a.isascii() else re.escape(a)
             for a in ordered]
    return re.compile("|".join(parts) or r"(?!)", re.IGNORECASE)


def _take(text, table):
    lookup = {}
    for value, aliases in table.items():
        for alias in aliases:
            lookup.setdefault(alias.casefold(), set()).add(value)
    found = []

    def remove(match):
        found.append(lookup[match.group().casefold()])
        return " "

    return _words(lookup).sub(remove, text), found


def _one(found):
    values = set().union(*found)
    return next(iter(values)) if len(values) == 1 else None


def _ue_aliases(roster):
    """Accept UE1 / UE001 / ue-1 for ue-001; an exact roster ID always wins."""
    exact = {ue.casefold() for ue in roster}
    table = {}
    for ue in roster:
        numbered = re.fullmatch(r"ue-(\d+)", ue, re.IGNORECASE)
        short = set()
        if numbered:
            digits, number = numbered[1], str(int(numbered[1]))
            for width in range(len(number), max(len(digits), 3) + 1):
                short |= {f"ue{number.zfill(width)}", f"ue-{number.zfill(width)}"}
        table[ue] = (ue, *(short - exact))
    return table


def _flow(clause, catalog):
    roster = {row["ueId"]: row for row in catalog["cityDefinition"]["ueRoster"]}
    services = catalog["catalog"]["services"]
    problems, assumptions = [], []

    points = _POSITION.findall(clause)
    text = _POSITION.sub(" ", clause)
    rates = _RATE.findall(text)
    text = _RATE.sub(" ", text)
    text, ues = _take(text, _ue_aliases(roster))
    names = {key: (key, *_SERVICE_NAMES.get(key, ())) for key in services}
    text, named = _take(text, names)
    text, qualities = _take(text, _QUALITY)
    text, continuities = _take(text, _CONTINUITY)
    text, preferences = _take(text, _PREFERENCE)
    taken = {alias.casefold() for aliases in names.values() for alias in aliases}
    profile_ids = {key for row in services.values() for key in (row.get("trafficProfiles") or {})}
    text, profile_names = _take(text, {key: (key, *_APPLICATION_NAMES.get(key, ()))
                                       for key in profile_ids if key.casefold() not in taken})
    text, directions = _take(text, _DIRECTIONS)
    text, protocols = _take(text, _PROTOCOLS)
    text = _FILLER_ZH.sub(" ", _FILLER_EN.sub(" ", text))
    if re.sub(r"[\s,、:.!。]+", "", text):
        problems.append("含有無法確認或不支援的內容（例如否定、代稱、範圍、時間或其他指標），請改用明確且支援的條件重述。")

    ue = _one(ues)
    if ue is None:
        problems.append("請指定一個名冊中的 UE 編號。")
    if len(points) > 1:
        problems.append("每項流量只能指定一個位置。")
    if any(len(rate) > 20 for rate in rates):
        rates = []
        problems.append("速率數值過長，請使用精確至 kbps 的數值。")
    if len(rates) > 1:
        problems.append("每項流量只能指定一個 Mbps 速率。")
    for found, label in ((qualities, "服務品質"), (continuities, "連線保持要求"), (preferences, "硬性或可協商偏好")):
        if found and _one(found) is None:
            problems.append(f"{label}互相衝突，請擇一。")
    if ue is None:
        return None, None, problems, assumptions

    entitled = [key for key in roster[ue]["serviceIds"] if (services.get(key) or {}).get("trafficProfiles")]
    candidates = set(entitled)
    for matches in named:
        candidates &= matches

    def matching_profiles(key):
        return [
            profile_key for profile_key, row in services[key]["trafficProfiles"].items()
            if all(profile_key in found for found in profile_names)
            and all(_SHORT_DIRECTIONS.get(str(row.get("direction")).lower(), str(row.get("direction")).lower()) in found
                    for found in directions)
            and all(str(row.get("protocol")).lower() in found for found in protocols)
        ]

    compatible = [key for key in entitled if key in candidates and matching_profiles(key)]
    if named and len(candidates) == 1:
        service_id = candidates.pop()
    elif len(compatible) == 1:
        service_id = compatible[0]
    else:
        choices = "、".join(f"{_SERVICE_NAMES[key][0]}（{key}）" if key in _SERVICE_NAMES else key
                           for key in compatible)
        problems.append("請指定一項該 UE 有權使用的服務" + (f"，可選：{choices}。" if choices else "。"))
        return None, None, problems, assumptions
    if not named:
        assumptions.append(f"採用該 UE 唯一相容的服務 {service_id}。")

    profiles = services[service_id]["trafficProfiles"]
    matching = matching_profiles(service_id)
    if len(matching) != 1:
        problems.append("請指定一個此服務支援的流量類型。")
        return None, None, problems, assumptions
    profile_id = matching[0]
    profile = profiles[profile_id]
    if not (profile_names or directions or protocols):
        assumptions.append(f"採用唯一的流量類型 {profile_id}。")

    load = {}
    editable = profile.get("supportsTargetSendRate")
    if type(editable) is not bool:
        problems.append("此流量類型的定義不完整。")
    elif not editable:
        if rates:
            problems.append("此流量類型不支援指定速率。")
        elif not profile.get("defaultBps"):
            problems.append("此流量類型的定義不完整。")
    else:
        rate = Decimal(rates[0]) * 1_000_000 if rates else profile.get("defaultBps")
        low, high = profile.get("minBps"), profile.get("maxBps")
        if rate is None or low is None or high is None:
            problems.append("請指定傳送速率（Mbps），或確認此流量類型的定義。")
        elif not low <= rate <= high or rate % 1000:
            problems.append(f"速率必須介於 {low / 1e6:g} 至 {high / 1e6:g} Mbps，且為 1 kbps 的整數倍。")
        else:
            load["targetSendRateBps"] = int(rate)
            if not rates:
                assumptions.append(f"採用預設速率 {rate / 1e6:g} Mbps。")

    quality = _one(qualities)
    if not qualities:
        quality = catalog.get("defaultQualityLevel", "基本")
        assumptions.append(f"採用預設服務品質「{quality}」。")
    if quality and quality not in (services[service_id].get("qualityProfiles") or {}):
        problems.append("此服務未定義所要求的服務品質。")

    continuity = _one(continuities)
    supported = catalog.get("continuityRequirements", [STRICT_CONTINUITY])
    if not continuities:
        if STRICT_CONTINUITY not in supported and OBSERVE_CONTINUITY in supported:
            continuity = OBSERVE_CONTINUITY
            assumptions.append(f"目前不提供嚴格連線保持，採用「{continuity}」（不保證連線不中斷）。")
        else:
            continuity = STRICT_CONTINUITY
            assumptions.append(f"採用預設連線要求「{continuity}」。")
    if continuity and continuity not in supported:
        problems.append("目前不支援所要求的連線保持方式。")

    preference = _one(preferences)
    if not preferences:
        preference = "hard"
        assumptions.append("需求視為硬性條件。")

    point = None
    if len(points) == 1:
        try:
            point = position({"x": float(points[0][0]), "y": float(points[0][1])},
                             catalog["cityDefinition"]["coordinates"])
        except ValueError:
            problems.append("指定位置超出城市範圍或城市座標定義無效。")

    demand = {"ueId": ue, "serviceId": service_id,
              "traffic": {"profileId": profile_id, "loadParameters": load},
              "qualityLevel": quality, "continuityRequirement": continuity,
              **({"position": point} if point else {})}
    return demand, preference, problems, assumptions


def _result(demands=(), questions=(), assumptions=(), constraints=()):
    return {"status": "clarify" if questions else "ready", "serviceDemands": list(demands),
            "questions": list(questions), "assumptions": list(assumptions), "constraints": list(constraints)}


def understand(text, catalog):
    if type(text) is not str or not text.strip():
        return _result(questions=["請描述至少一項流量需求。"])
    if len(text) > MAX_TEXT_LENGTH:
        return _result(questions=[f"輸入過長，請控制在 {MAX_TEXT_LENGTH} 字元以內。"])
    clauses = [c for c in re.split(r"[;。\n]|\.(?=\s|$)", unicodedata.normalize("NFKC", text)) if c.strip()]
    limit = (catalog.get("limits") or {}).get("maxDemands")
    limit = MAX_FLOWS if limit is None else min(limit, MAX_FLOWS)
    if not clauses:
        return _result(questions=["請描述至少一項流量需求。"])
    if len(clauses) > limit:
        return _result(questions=[f"流量項目過多，最多 {limit} 項。"])

    demands, questions, assumptions, constraints, places = [], [], [], [], {}
    for number, clause in enumerate(clauses, 1):
        demand, preference, problems, assumed = _flow(clause, catalog)
        questions.extend(f"第 {number} 項 · {message}" for message in problems)
        assumptions.extend(f"第 {number} 項 · {message}" for message in assumed)
        if demand is None or problems:
            continue
        point = demand.get("position")
        if places.setdefault(demand["ueId"], point) != point:
            questions.append(f"第 {number} 項 · 同一 UE 的各項流量必須使用相同位置。")
            continue
        demand_id = f"flow-{number}"
        demands.append({"demandId": demand_id, **demand})
        constraints.append({"demandId": demand_id, "preference": preference})
    if questions:
        return _result(questions=questions)
    return _result(parse_service_demands(demands), assumptions=assumptions, constraints=constraints)
