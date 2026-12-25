import unittest
from copy import deepcopy

from backend.onprem.domain.intents.city_resolution import parse_service_demands
from backend.onprem.domain.intents.feasibility import assess


CATALOG = dict(limits=dict(maxDemands=2, slotSource="commissioned"),
               actionAvailability=dict(execute=True), reasonCodes=[])


def evaluate(demands, catalog, negotiable, **kwargs):
    resolved = dict(resolutionStatus="ready", serviceDemands=[
        dict(demand, resolvedTraffic=dict(minBps=1_000_000, supportsTargetSendRate=True,
                                          **demand["traffic"]["loadParameters"])) for demand in demands])
    return assess(demands, resolved, catalog, negotiable, **kwargs)


def _demands(*rates):
    return parse_service_demands([
        dict(demandId=f"flow-{i}", ueId="ue-1", serviceId="video",
             traffic=dict(profileId="down", loadParameters=dict(targetSendRateBps=rate)))
        for i, rate in enumerate(rates)])


class FeasibilityTest(unittest.TestCase):
    def test_feasible_and_unknown(self):
        demands = _demands(5_000_000)
        self.assertEqual("feasible", evaluate(demands, CATALOG, [], capacity_bps=5_000_000)["status"])
        self.assertEqual(["capacity_unknown"], evaluate(demands, CATALOG, [])["reasons"])
        catalog = dict(CATALOG, actionAvailability=dict(execute=False))
        self.assertEqual("unknown", evaluate(demands, catalog, [], capacity_bps=9_000_000)["status"])

    def test_alternatives_keep_hard_demands(self):
        demands = _demands(8_000_000, 6_000_000)
        original = deepcopy(demands)
        result = evaluate(demands, CATALOG, ["flow-0"], capacity_bps=10_000_500)
        self.assertEqual(("infeasible", ["capacity_exceeded"]), (result["status"], result["reasons"]))
        option = result["alternatives"][0]
        self.assertEqual((10_000_000, 4_000_000), (option["totalBps"], option["costBps"]))
        self.assertEqual(original[1], option["serviceDemands"][1])
        self.assertEqual(original, demands)

    def test_proportional_alternative(self):
        result = evaluate(_demands(9_000_000, 5_000_000), CATALOG, ["flow-0", "flow-1"], capacity_bps=11_000_000)
        self.assertEqual([3_000_000, 3_000_000], [o["costBps"] for o in result["alternatives"]])
        self.assertEqual(["fewest_changes", "proportional_concession"],
                         [o["reason"] for o in result["alternatives"]])

    def test_no_alternative(self):
        result = evaluate(_demands(8_000_000, 6_000_000), CATALOG, ["flow-0"], capacity_bps=6_000_000)
        self.assertEqual([], result["alternatives"])
        self.assertIn("negotiable_headroom_insufficient", result["reasons"])
        result = evaluate(_demands(2_000_000, 2_000_000, 2_000_000), CATALOG, [], capacity_bps=9_000_000)
        self.assertEqual(["scenario.demand_exceeds_application_slots"], result["reasons"])


if __name__ == "__main__":
    unittest.main()
