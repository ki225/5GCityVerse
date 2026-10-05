from copy import deepcopy
from dataclasses import FrozenInstanceError
from itertools import product

import pytest

from backend.onprem.scenarios.workload_plan import PROFILE_ID, plan_workload


SCENARIOS = {"baseline": ("embb", 1000), "concert": ("embb", 4000),
             "typhoon": ("urllc", 2000), "accident": ("v2x", 2000),
             "medical": ("urllc", 2000), "iot_surge": ("mmtc", 1000)}


def binding(index=0, scenario="baseline"):
    return {"supi": f"imsi-{208930100000001 + index}", "scenario": scenario,
            "slice": SCENARIOS[scenario][0]}


def test_zero_is_empty_not_fake_traffic():
    plan = plan_workload([])
    assert plan.per_ue == () and plan.applied_combined_kbps == 0
    assert plan.cap_reason is None and plan.qos_effect_claimed is False


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_single_retains_exact_requested_profile(scenario):
    plan = plan_workload([binding(scenario=scenario)])
    expected = SCENARIOS[scenario][1]
    assert plan.profile_id == PROFILE_ID
    assert plan.per_ue[0].requested_kbps == plan.per_ue[0].applied_kbps == expected
    assert plan.applied_ul_kbps == plan.applied_dl_kbps == expected
    assert plan.applied_combined_kbps == 2 * expected and plan.cap_reason is None


def test_exact_budget_retains_rates_and_overbudget_is_explicit():
    rows = [binding(i, scenario) for i, scenario in enumerate(("concert", "concert", "medical"))]
    exact = plan_workload(rows)
    assert exact.applied_ul_kbps == 10000 and exact.cap_reason is None
    capped = plan_workload(rows + [binding(3)])
    assert capped.requested_ul_kbps == 11000
    assert capped.applied_ul_kbps == 10000 and capped.applied_combined_kbps == 20000
    assert capped.cap_reason and not capped.qos_effect_claimed


def test_largest_remainder_uses_stable_supi_tie_break():
    rows = [binding(i) for i in range(3)]
    plan = plan_workload(rows, budget_kbps=1000)
    assert [row.applied_kbps for row in plan.per_ue] == [334, 333, 333]
    assert plan == plan_workload(list(reversed(rows)), budget_kbps=1000)


def test_proportional_integer_rates():
    plan = plan_workload([binding(0), binding(1, "concert")], budget_kbps=1000)
    assert [row.applied_kbps for row in plan.per_ue] == [200, 800]


@pytest.mark.parametrize("count", [1, 5, 10, 25, 50, 100, 250, 500])
def test_stages_all_scenario_mixes_positive_and_bounded(count):
    scenarios = list(SCENARIOS)
    for offset in range(len(scenarios)):
        rows = [binding(i, scenarios[(i + offset) % len(scenarios)]) for i in range(count)]
        for budget in (count, max(count, 101), 10000):
            plan = plan_workload(rows, budget_kbps=budget)
            assert len(plan.per_ue) == count
            assert all(1 <= row.applied_kbps <= row.requested_kbps for row in plan.per_ue)
            assert plan.applied_ul_kbps == min(plan.requested_ul_kbps, budget)
            assert plan.applied_combined_kbps <= 20000


def test_all_32_event_selections_at_fifty_ues():
    events = list(SCENARIOS)[1:]
    for selection in product((False, True), repeat=5):
        groups = ["baseline"] + [event for event, selected in zip(events, selection) if selected]
        rows = [binding(i, groups[i % len(groups)]) for i in range(50)]
        plan = plan_workload(rows)
        assert {row.scenario for row in plan.per_ue} == set(groups)
        assert plan.applied_ul_kbps == 10000
        assert all(row.applied_kbps > 0 for row in plan.per_ue)


def test_no_input_mutation_and_output_is_deeply_immutable():
    rows = [binding()]
    before = deepcopy(rows)
    plan = plan_workload(rows)
    assert rows == before
    rows[0]["scenario"] = "concert"
    assert plan.per_ue[0].scenario == "baseline"
    with pytest.raises(FrozenInstanceError):
        plan.per_ue[0].applied_kbps = 999
    with pytest.raises(FrozenInstanceError):
        plan.cap_reason = "changed"


def test_fingerprint_comparable_but_not_an_identity_or_capacity_certificate():
    row = binding()
    plan = plan_workload([row])
    assert plan.comparison_fingerprint == plan_workload([{**row, "roundId": "other", "generation": 99,
                                                         "sessionId": 9, "podUid": "different"}]).comparison_fingerprint
    for changed in ([binding(1)], [binding(0, "concert")]):
        assert plan.comparison_fingerprint != plan_workload(changed).comparison_fingerprint
    assert plan.comparison_fingerprint != plan_workload([row], budget_kbps=9999).comparison_fingerprint


@pytest.mark.parametrize("budget", [0, -1, 10001, 1000.0, float("nan"), float("inf"), True, "10000", None])
def test_invalid_budget_rejected(budget):
    with pytest.raises(ValueError):
        plan_workload([binding()], budget_kbps=budget)


@pytest.mark.parametrize("rows", [None, {}, "bad", [None], [{}], [binding(), binding()],
    [binding(i) for i in range(501)], [{**binding(), "supi": "imsi-1"}],
    [{**binding(), "scenario": "unknown"}], [{**binding(), "scenario": float("nan")}],
    [{**binding(), "slice": "urllc"}]])
def test_invalid_assignment_rejected(rows):
    with pytest.raises(ValueError):
        plan_workload(rows)


def test_budget_must_allow_positive_rate_for_every_binding():
    with pytest.raises(ValueError):
        plan_workload([binding(0), binding(1)], budget_kbps=1)
