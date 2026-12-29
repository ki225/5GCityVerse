"""Assess traffic and service quality separately."""
from datetime import datetime

from backend.onprem.core.decision_settings import ROAD_MAX_AGE_SECONDS
from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.intents.intent_report import child_report
from backend.onprem.domain.scenarios.round_verdict import demand_samples, demand_verdict, observation_time


def validate(request):
    required = ("roundId", "demandId", "road")
    if (request.keys() - {*required, "observation"}
            or any(not isinstance(request.get(k), str) or not 1 <= len(request[k].strip()) <= 120
                   or not request[k].isprintable() for k in required)):
        raise ApplicationError(400, "INVALID_REQUEST", "Expected a round, service demand and road")
    if "observation" not in request:
        return
    data = request["observation"]
    try:
        if not isinstance(data, dict) or data.keys() != {"observedAt", "speedKmh", "congestedBelowKmh"}:
            raise ValueError
        stamp = datetime.fromisoformat(data["observedAt"])
        if stamp.tzinfo is None or any(type(data[k]) not in (int, float) or not 0 <= data[k] <= 300
                                      for k in ("speedKmh", "congestedBelowKmh")) or data["congestedBelowKmh"] == 0:
            raise ValueError
        return stamp.timestamp()
    except (TypeError, ValueError, OverflowError, OSError):
        raise ApplicationError(400, "INVALID_REQUEST", "Expected a timed road observation in km/h") from None


def road_answer(request, observed, now):
    data = request.get("observation")
    if observed is None or not 0 <= now - observed <= ROAD_MAX_AGE_SECONDS:
        return dict(status="insufficient_evidence", reasonCode="missing_road_data" if data is None else "invalid_window",
                    congested=None, cause=None, answer=f"缺少最近 {ROAD_MAX_AGE_SECONDS} 秒的道路觀測，無法確認壅塞狀態或原因。")
    congested = data["speedKmh"] < data["congestedBelowKmh"]
    result = "低於門檻，判為壅塞" if congested else "未低於門檻，未判為壅塞"
    return dict(status="answered", source="operator", evidence=data, congested=congested, cause=None,
                answer=f"現場回報車速 {data['speedKmh']} km/h，{result}。沒有原因證據。")


def network_quality(snapshot, targets, key, demand):
    definitions = targets.get(key, [])
    child = (snapshot.get("intentContract") or {}).get("children", {}).get(key)
    if not child:
        return dict(measurementState="undecided", reasonCodes=["missing_contract"])
    verdict, reason, observed, metrics, _, pending = demand_verdict(
        demand_samples(snapshot).get(key, []), definitions, observation_time(snapshot))
    return child_report(key, child, definitions, dict(
        ueId=demand["ueId"], serviceId=demand["serviceId"], verdict=verdict, reason=reason,
        observedAt=observed, metrics=metrics, pending=pending))
