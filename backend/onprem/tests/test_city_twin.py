import pytest

from backend.onprem.agents.roles import ROLES
from backend.onprem.agents.tools.round_tools import RoundView, call_tool
from backend.onprem.domain.intents.city_resolution import CityDemandValidationError, parse_service_demands


def test_demand_and_path_reach_the_agent():
    raw = dict(demandId="d", ueId="ue1", serviceId="embb", useCase="emergency", priority="high",
               position=dict(x=100, y=200), traffic=dict(profileId="ul", loadParameters=dict(targetSendRateBps=4000000)))
    demand, = parse_service_demands([raw])
    view = RoundView("run", demands={"d": dict(demand, applicationSite="edge", actualGnbId="gnb-1")})
    info = call_tool(view, ROLES["service"], "get_ue_qos", {"ueId": "ue1"})["demands"]["d"]
    assert info["priority"] == "high" and info["request"]["useCase"] == "emergency"
    assert info["request"]["position"] == raw["position"] and info["request"]["applicationSite"] == "edge"
    with pytest.raises(CityDemandValidationError):
        parse_service_demands([dict(raw, useCase="unknown")])
