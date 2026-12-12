import asyncio
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.onprem.orchestration.managed_rounds.action_candidates import build_candidates, validate
from backend.onprem.orchestration.managed_rounds.negotiation import arbitrate, negotiate, new_record
from backend.onprem.runtime.resources.nf_scaling import scale_options
from backend.onprem.domain.city.profiles import ProfileCatalog, profile_record
from backend.onprem.domain.city.validation import validate_definition
from backend.onprem.intents.sources.city_demand_source import OperatorCityDemandAuthority
from backend.onprem.operations.deployment.commission_catalog import write_catalog
from backend.onprem.operations.deployment.commission_sources import application_catalog
from infrastructure.onprem.city_compiler.compiler import compile_city
from infrastructure.onprem.city_compiler.input import load, load_city
from backend.onprem.api.scenarios.direct_views import agent_trace, city_view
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


def test_equal_cell_load_requires_confirmed_latency_need_and_a_safe_shorter_path():
    current = dict(current=True, gnbId="g1", utilization=.08, modelRttMs=150)
    target = dict(eligible=True, gnbId="g2", utilizationIfMoved=.08, modelRttMs=80)
    metric = dict(key="rtt_p95", target=120, met=False)
    demand = dict(ueId="u", actualGnbId="g1", accessOptions=dict(options=[current, target]),
                  windowQos=dict(metrics=[metric]), roundVerdict=dict(state="not_met"))

    def moves():
        return [c for c in build_candidates({"d": demand}, ["reattach_ue"])[0] if c["kind"] == "reattach_ue"]

    assert moves()[0]["params"]["gnb"] == "g2"
    for change in (dict(modelRttMs=121), dict(utilizationIfMoved=.09), dict(bottleneck="congested")):
        demand["accessOptions"]["options"] = [current, dict(target, **change)]
        assert not moves()
    demand["accessOptions"]["options"] = [current, target]
    metric["met"] = True
    assert not moves()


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
    trace = agent_trace(decision)
    assert trace["steps"][0]["tools"][0]["name"] == "get_core_load"
    assert "private" not in str((city, trace))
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


def test_next_decision_waits_only_for_live_post_action_measurements():
    from backend.onprem.orchestration.managed_rounds.direct_decision import measurement_wait

    decision = dict(phase="applied", measurementState="awaiting_interval", appliedAt=100)
    snapshot = dict(aiDecisions=[decision])
    assert measurement_wait(snapshot, 130) == 150
    assert measurement_wait(snapshot, 280) == 0
    decision.update(phase="measured", measurementState="measured")
    assert measurement_wait(snapshot, 140) == 0


def test_rejected_model_request_is_counted_without_exposing_the_error_body():
    import httpx
    from backend.onprem.agents.model.model_client import OpenAIClient, OpenAIError

    client = OpenAIClient("test", OpenAIClient.ALLOWED_MODEL)
    client._transport = httpx.MockTransport(lambda _: httpx.Response(401, json={"error": {"message": "private"}}))
    schema = ROLES["service"].output_schema("brief", ue_ids=["ue-001"])
    with pytest.raises(OpenAIError) as failure:
        asyncio.run(client.structured_with_tools("test", "test", name="brief", schema=schema, tools=[], call_tool=None))
    error = failure.value
    assert error.requests == 1 and error.usage is None and error.code == "provider_http_401"
    assert "private" not in str(error)


def test_live_agent_progress_keeps_roles_and_tool_receipts_without_arguments():
    tool = dict(name="get_core_load", arguments={"id": "private"}, ms=1)
    proposal = dict(candidateId="C1", rationale="降低延遲", expectedEffect="縮短路徑")
    record = dict(messages=[dict(agent="ran", phase="propose", attempts=[{}], answer=dict(proposals=[proposal])),
                            dict(agent="core", phase="propose", toolCalls=[tool], prompt="private")])
    trace = agent_trace({}, record)
    assert trace["pending"] == "propose" and "private" not in str(trace)
    assert trace["steps"][0]["proposals"] == [proposal] and not trace["steps"][0]["running"]
    assert trace["steps"][1]["running"] and trace["steps"][1]["tools"][0]["ms"] == 1


def test_event_poll_does_not_repeat_negotiation_payload():
    snapshot = dict(roundId="r", sequence=1)
    decision_results.record_event(snapshot, ("d", "deciding", {}), "a")
    payload = dict(negotiationOutcome="ok", negotiation=dict(messages=["private"]), view={"demands": {}})
    decision_results.record_event(snapshot, ("d", "negotiated", payload), "b")
    assert snapshot["aiEvents"][-1]["outputSummary"] == {"negotiationOutcome": "ok"}
    assert snapshot["aiDecisions"][-1]["negotiation"] == payload["negotiation"]


def test_example_compiles_mixed_ue_traffic_with_real_site_limits(tmp_path, monkeypatch):
    chart = Path(__file__).resolve().parents[3] / "infrastructure/onprem"
    definition, records, runtime = load_city(chart / "examples/city-20ue/city.json")
    base = load(chart / "values.yaml")
    base["bootstrap"]["upf"] = load(chart / "profiles/shared-upf.yaml")
    compiled = compile_city(definition, records, runtime, base)
    sites = compiled["city"]["sites"]
    assert {s["tier"]: s["admissionBudget"]["maxApplicationInstances"] for s in sites.values()} == {
        "central": 20, "distributed": 4, "edge": 2}
    assert sites["central"]["instanceLimits"]["NRF"] == 3
    profiles = tuple(profile_record(p["ref"], p["version"], p["kind"], p["data"]) for p in records)
    city = validate_definition(definition, ProfileCatalog(profiles)).normalized
    commission = SimpleNamespace(city=city, compiled=compiled, source_profiles=profiles, count=20)
    monkeypatch.setenv("CITYVERSE_DEMAND_CATALOG_FILE", str(write_catalog(commission, tmp_path)))
    identity = city.profile(city.definition.ues.identity_profile_ref, "identity")
    _, _, slots = application_catalog(commission, "node", identity.resident_pod.traffic_manager_image)
    authority = OperatorCityDemandAuthority(commission, {"applications": {"profileBindings": slots}})
    source = authority.read(city.definition.city_id)
    for ue, use, direction, bps in zip(source["cityDefinition"]["ueRoster"], ("video", "emergency"),
                                       ("dl", "ul"), (8000000, 4000000)):
        source["serviceDemands"].append(dict(
            demandId=use, ueId=ue["ueId"], serviceId="embb", useCase=use, qualityLevel="高品質",
            continuityRequirement="僅觀測連線狀態", priority="high" if use == "emergency" else "normal",
            traffic=dict(profileId=f"ue-udp-{direction}-1200k-5s-v1", loadParameters=dict(targetSendRateBps=bps))))
    payload = authority.prepare_startup(source)["payload"]
    assert payload["demandContext"]["video"]["useCase"] == "video"
    assert payload["qualityTargets"]["video"][0]["direction"] == "DL"
    assert payload["qualityTargets"]["emergency"][0]["direction"] == "UL"
    assert {d["demandId"]: d["priority"] for d in payload["cityScenarioDefinition"]["demands"]} == {
        "video": "normal", "emergency": "high"}
