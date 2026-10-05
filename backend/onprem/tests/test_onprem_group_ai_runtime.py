from copy import deepcopy
import asyncio
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.onprem.scenarios.round_runtime import NativeRoundCoordinator
from backend.onprem.scenarios.rounds import RoundConflict
from backend.onprem.policy.policy import PolicyBlocked


EVENTS = {"concert": 100, "typhoon": 100, "accident": 100,
          "medical": 100, "iot_surge": 100}


class Ledger:
    def __init__(self, value):
        self.value = deepcopy(value)

    def current(self):
        return deepcopy(self.value)

    def update(self, round_id, sequence, patch):
        assert (round_id, sequence) == (self.value["roundId"], self.value["sequence"])
        self.value.update(deepcopy(patch))
        self.value["sequence"] += 1
        return self.current()


class Resources:
    baseline_called = False

    async def baseline(self):
        self.baseline_called = True
        return True


def test_missing_group_providers_disable_ai_before_any_native_work():
    ledger = Ledger({"roundId": None, "stage": "idle", "sequence": 0, "actions": []})
    resources = Resources()
    coordinator = NativeRoundCoordinator(
        ledger, resources, verified_max_ues=1,
        group_ai_reason="SMF SUPI actuator commissioning proof is unavailable")
    assert coordinator.capabilities["aiPolicy"] is False
    assert coordinator.capabilities["groupAiPolicy"] is False
    assert "SMF SUPI" in coordinator.capabilities["reason"]
    with pytest.raises(RoundConflict, match="capability"):
        asyncio.run(coordinator.start({"requestId": "group-1", "baselineUes": 0,
                                      "events": EVENTS, "strategy": "ai"}))
    assert resources.baseline_called is False


def test_injected_group_providers_do_not_claim_unverified_500_ue_capacity():
    ledger = Ledger({"roundId": None, "stage": "idle", "sequence": 0, "actions": []})
    resources = Resources()
    coordinator = NativeRoundCoordinator(
        ledger, resources, verified_max_ues=1,
        group_adapter=object(), group_oracle=object(), group_ai_planner=object())
    assert coordinator.group_ai_ready is False
    assert coordinator.capabilities["aiPolicy"] is False
    assert coordinator.capabilities["groupAiPolicy"] is False
    assert coordinator.capabilities["verifiedMaxUes"] == 1
    with pytest.raises(RoundConflict, match="capability"):
        asyncio.run(coordinator.start({"requestId": "group-unverified", "baselineUes": 0,
                                      "events": EVENTS, "strategy": "ai"}))
    assert resources.baseline_called is False


def effect_snapshot(*, after=12.0, holdout=10.0):
    baseline = [
        {"supi": "imsi-000000000000001", "eventId": "concert", "receivedUplinkMbps": 10.0},
        {"supi": "imsi-000000000000002", "eventId": "concert", "receivedUplinkMbps": 10.0},
    ]
    action = {"id": "p1", "kind": "group_policy_plan", "installed": True,
              "effectVerified": False, "eventId": "concert", "effectBaseline": baseline,
              "effectObjective": {"metric": "receivedUplinkMbps", "direction": "increase"},
              "effectThresholds": {"minimumImprovementPercent": 10.0,
                                   "holdoutTolerancePercent": 5.0,
                                   "sameSliceTolerancePercent": 5.0},
              "treatmentSupis": [baseline[0]["supi"]], "holdoutSupis": [baseline[1]["supi"]]}
    return {"roundId": "r1", "sequence": 1, "actions": [action],
            "measurements": [{"supi": baseline[0]["supi"], "receivedUplinkMbps": after},
                             {"supi": baseline[1]["supi"], "receivedUplinkMbps": holdout}]}


def test_effect_gate_distinguishes_installation_from_verified_n6_effect():
    ledger = Ledger(effect_snapshot())
    coordinator = object.__new__(NativeRoundCoordinator)
    coordinator.ledger = ledger
    coordinator._verify_group_effect()
    receipt = ledger.current()["actions"][0]
    assert receipt["installed"] is True
    assert receipt["effectStatus"] == "effect_verified"
    assert receipt["effectVerified"] is True


@pytest.mark.parametrize(("after", "holdout", "status"), [
    (10.5, 10.0, "no_effect"),
    (12.0, 9.0, "regressed"),
])
def test_effect_gate_fails_closed_for_no_effect_or_control_regression(after, holdout, status):
    ledger = Ledger(effect_snapshot(after=after, holdout=holdout))
    coordinator = object.__new__(NativeRoundCoordinator)
    coordinator.ledger = ledger
    with pytest.raises(PolicyBlocked, match="effect gate"):
        coordinator._verify_group_effect()
    receipt = ledger.current()["actions"][0]
    assert receipt["installed"] is True
    assert receipt["effectStatus"] == status
    assert receipt["effectVerified"] is False
