from types import SimpleNamespace

import pytest

from backend.onprem.orchestration.managed_rounds.action_candidates import build_candidates, validate
from backend.onprem.runtime.resources.nf_scaling import scale_options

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


def test_scale_only_a_saturated_ready_nf_with_room_and_recheck_before_writing():
    pod = dict(metadata=dict(labels={"cityverse.io/site": "central"}),
               spec=dict(containers=[dict(resources=dict(requests=dict(cpu="100m", memory="32Mi")))]))
    deployment = dict(spec=dict(replicas=1, template=pod), status=dict(replicas=1, readyReplicas=1, updatedReplicas=1))
    cache = SimpleNamespace(get=lambda kind, name: deployment)
    spec = dict(deployments=dict(udr=dict(nfType="UDR", deployment="real"), amf=dict(nfType="AMF", deployment="stateful")))
    site = dict(budgetMillicores=200, requestedMillicores=100, budgetMemoryBytes=2**28, requestedMemoryBytes=0, unknown=None)
    compiled = dict(city=dict(sites=dict(central=dict(instanceLimits=dict(UDR=3, AMF=3)))))
    reading = dict(nf="udr", verdict="saturated", pods=1)
    core = dict(controlPlane=dict(available=True, nfs=[reading, dict(reading, nf="amf")]), host=dict(cpuPressurePercent=2))

    def options():
        return scale_options(cache, spec, compiled, core, dict(sites=dict(central=site)), 20)

    def pool():
        return build_candidates({}, ["scale_nf"], upf=dict(scaling=options()))[0]

    hold, scale = pool()
    assert scale["params"] == dict(deployment="udr", replicas=2)
    assert validate(scale, [], [], ["scale_nf"], None, scaling=options()) is None
    site["requestedMillicores"] += 1
    assert pool() == [hold] and validate(scale, [], [], ["scale_nf"], None, scaling=options())
    site["requestedMillicores"] -= 1
    for key, value in [("pods", 2), ("verdict", "busy")]:
        old = reading[key]
        reading[key] = value
        assert pool() == [hold]
        reading[key] = old
    core["host"] = {}
    assert pool() == [hold]


def test_strict_continuity_keeps_ue_on_its_session():
    demand = dict(ueId="u", pduEstablished=False, continuityRequirement="嚴格連線保持")
    pool, excluded = build_candidates({"d": demand}, ["reestablish_sessions"])
    assert len(pool) == 1 and "continuity" in excluded[0]["reason"]
