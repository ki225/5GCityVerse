import asyncio
import sqlite3
from types import SimpleNamespace

import pytest

from backend.onprem.orchestration.managed_rounds.action_candidates import build_candidates, validate
from backend.onprem.orchestration.managed_rounds.negotiation import arbitrate, negotiate, new_record
from backend.onprem.runtime.resources.nf_scaling import scale_options

from backend.onprem.api.scenarios.direct_views import city_view
from backend.onprem.storage.scenario import round_events
from backend.onprem.domain.scenarios import round_verdict, decision_results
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


def test_hold_skips_model_and_tool_inputs_are_closed():
    view = RoundView("r", candidates=[dict(id="H", kind="hold")])
    record = new_record(view)
    plan = asyncio.run(negotiate(view, None, record))
    assert plan["candidateId"] == "H" and record["totals"]["modelCalls"] == 0
    assert "error" in call_tool(view, ROLES["service"], "get_round_overview", {"extra": 1})


def test_priority_breaks_equal_severity_before_disruption():
    candidates = {"a": dict(kind="reattach_ue", ueId="urgent"), "b": dict(kind="update_qos", ueId="normal")}
    brief = dict(issues=[dict(ueId=u, severity="major") for u in ("urgent", "normal")])
    chosen, _, _ = arbitrate(brief, dict(ran=[dict(candidateId="a")], core=[dict(candidateId="b")]),
                             {k: dict(verdict="accept") for k in candidates}, candidates, {"urgent": 3, "normal": 2})
    assert chosen == "a"


def test_downlink_uses_ue_receiver_only():
    from backend.onprem.domain.intents.city_resolution import _quality_at_rate
    from backend.onprem.domain.intents.quality_targets import QUALITY_THRESHOLDS, quality_targets
    from backend.onprem.domain.scenarios.round_verdict import window_metrics

    profile = dict(targets=quality_targets(QUALITY_THRESHOLDS["基本"], 5000, 1200000))
    target = _quality_at_rate(profile, 6000000, dict(direction="DL", defaultBps=1200000))["targets"][0]
    assert target["direction"] == "DL" and target["threshold"] == 5000000
    row = dict(sampledAt=5, observedAt="t", receiverInterval=dict(bits_per_second=5800000))
    assert window_metrics([dict(row, direction="ul")], [target])[0]["value"] is None
    assert window_metrics([dict(row, direction="dl")], [target])[0]["met"] is True


def test_city_view_and_path_events_expose_only_observed_changes():
    row = dict(ueId="u", demandId="d", state="traffic-active", actualGnbId="g2", upfId="edge", podUid="private")
    snapshot = dict(sequence=5, startupReceipt=dict(demands=[row]), demandContext={"d": dict(useCase="video")})
    decision = dict(id="k", coreObservations=dict(siteBudgets={"edge": dict(applications=2)}),
                    negotiation=dict(messages=[dict(agent="core", phase="proposal", toolCalls=[dict(name="get_core_load")],
                                                     answer="private")]))
    city = city_view(snapshot, decision)
    assert city["demands"][0]["useCase"] == "video" and city["sites"]["edge"]["applications"] == 2
    assert city["calls"][0]["tools"] == ["get_core_load"] and "private" not in str(city)
    assert "decisionId" not in city_view(snapshot, None)
    db = sqlite3.connect(":memory:")
    round_events.ensure(db)
    for _ in range(2):
        round_events.demand_events(db, "round", snapshot, row, dict(row, actualGnbId="g1", upfId=None), row, {}, False)
    assert db.execute("SELECT kind,text FROM round_events").fetchall() == [("ue.path_changed", "u gNB g1 → g2")]
    db.close()


def test_stalled_city_cannot_authorize_a_change_or_expire_an_archived_round(monkeypatch):
    rows = [dict(demandId="d", sampledAt=t, windowOpenedAt=t, receiverInterval=dict(bits_per_second=1),
                 applicationProbe=dict(windowStart=t, sent=1)) for t in range(100, 130, 5)]
    snapshot = dict(directExecution=True, stage="running", recentIntervals=rows)
    monkeypatch.setattr(round_verdict.time, "time", lambda: 200)
    assert round_verdict.sample_shortfalls(snapshot, ["d"])["d"]["rate"] == 0
    snapshot["stage"] = "completed"
    assert not round_verdict.sample_shortfalls(snapshot, ["d"])


def test_event_poll_does_not_repeat_negotiation_payload():
    snapshot = dict(roundId="r", sequence=1)
    decision_results.record_event(snapshot, ("d", "deciding", {}), "a")
    payload = dict(negotiationOutcome="ok", negotiation=dict(messages=["private"]), view={"demands": {}})
    decision_results.record_event(snapshot, ("d", "negotiated", payload), "b")
    assert snapshot["aiEvents"][-1]["outputSummary"] == {"negotiationOutcome": "ok"}
    assert snapshot["aiDecisions"][-1]["negotiation"] == payload["negotiation"]
