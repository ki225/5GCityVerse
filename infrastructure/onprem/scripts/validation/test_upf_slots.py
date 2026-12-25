from copy import deepcopy
import unittest

from compiled_contract import validate_upf_slots


def fixture():
    base = dict(n3Network="embb", n3Subnet="10.0.3", n6Network="n6", n6Subnet="10.0.6", resources={})
    city = dict(
        slices={"a": {"uePool": "10.60.0.0/16"}},
        sites={"central": dict(tier="central", deploymentEligibility="requires-runtime-admission",
                               instanceLimits={"UPF": 2}, maxNfPods=8)},
        upfs=[dict(base, name=name, site="central", replicas=replicas, n3Host=host, n6Host=host,
                   n4Address=f"10.0.4.{host}", uePools={"a": pool})
              for name, replicas, host, pool in (("upf-main", 1, 10, "10.60.0.0/17"),
                                                 ("upf-central-2", 0, 30, "10.60.128.0/17"))])
    links = [dict(sourceId=source, targetId=target, cellId="cell", direction=direction,
                  computeSiteId="central", tier="central", delayUs=1000)
             for upf in ("upf-main", "upf-central-2")
             for source, target, direction in (("gnb-a", upf, "uplink"), (upf, "gnb-a", "downlink"))]
    inventory = dict(
        cells=[dict(cellId="cell", gnbWorkload="gnb-a", bootstrapSelected=True)], links=links,
        compiledCity={"connectivity": [dict(fromId=a, toId=b, interface="N3", reachable=True, declaredDelayMs=1)
                                       for a, b in (("cell", "central"), ("central", "cell"))]})
    return city, inventory


class UpfSlotTests(unittest.TestCase):
    def check(self, city, inventory):
        validate_upf_slots(city, inventory, "upf-main", "central")

    def test_accepts_compiled_slots(self):
        self.check(*fixture())

    def test_rejects_drift(self):
        mutations = (
            lambda c, i: c["upfs"].pop(),
            lambda c, i: c["upfs"][1].update(replicas=1),
            lambda c, i: c["upfs"][1]["uePools"].update(a="10.60.0.0/17"),
            lambda c, i: c["upfs"][1].update(n4Address="10.0.4.10"),
            lambda c, i: i["links"].pop(),
            lambda c, i: i["links"][0].update(delayUs=999),
        )
        for index, mutate in enumerate(mutations):
            with self.subTest(index):
                city, inventory = deepcopy(fixture())
                mutate(city, inventory)
                with self.assertRaises(ValueError):
                    self.check(city, inventory)


if __name__ == "__main__":
    unittest.main()
