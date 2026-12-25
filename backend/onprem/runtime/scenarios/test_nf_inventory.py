import unittest
from types import SimpleNamespace

from backend.onprem.runtime.scenarios.nf_inventory import nf_costs


def deployment(nf, site, replicas):
    labels = {"cityverse.io/site": site, "nf": nf}
    return dict(spec=dict(replicas=replicas, template=dict(metadata=dict(labels=labels))))


class NfCostsTest(unittest.TestCase):
    def setUp(self):
        self.objects = dict(amf=deployment("amf", "central", 1), upf=deployment("upf", "edge", 1))
        self.sites = dict(central=dict(tier="central", maxNfPods=3), edge=dict(tier="edge", maxNfPods=2),
                          ran=dict(tier="ran", maxNfPods=0))
        self.cache = SimpleNamespace(synced={"Deployment"}, errors={}, list=lambda kind: self.objects.values(),
                                     get=lambda kind, name: self.objects.get(name))
        commission = SimpleNamespace(compiled=dict(city=dict(sites=self.sites)))
        self.context = SimpleNamespace(kube_cache=self.cache, bootstrap_commission=commission)

    def test_prices_sites_and_options(self):
        result = nf_costs(self.context, dict(amf=[2], upf=[0]))
        self.assertEqual(result["status"], "known")
        self.assertEqual(result["totalCost"], 0.833333)
        self.assertEqual(result["sites"]["central"],
                         dict(tier="central", maxNfPods=3, usedNfPods=1, freeNfPods=2, cost=0.333333))
        self.assertIsNone(result["sites"]["ran"]["cost"])
        self.assertEqual(result["options"]["amf"],
                         [dict(replicas=2, siteId="central", nfType="AMF", deltaCost=0.333333, totalCost=1.166667)])
        self.assertEqual(result["options"]["upf"][0]["deltaCost"], -0.5)

    def test_used_zero_capacity_site_has_no_total(self):
        self.sites["edge"]["maxNfPods"] = 0
        result = nf_costs(self.context, dict(amf=[2], upf=[0]))
        self.assertIsNone(result["totalCost"])
        self.assertEqual(result["options"]["amf"][0]["deltaCost"], 0.333333)
        self.assertIsNone(result["options"]["amf"][0]["totalCost"])
        self.assertIsNone(result["options"]["upf"][0]["deltaCost"])

    def test_unavailable_inventory_is_unknown(self):
        unknown = dict(status="unknown", totalCost=None, sites={}, options={})
        self.assertEqual(nf_costs(self.context, dict(missing=[1])), unknown)
        del self.sites["ran"]["maxNfPods"]
        self.assertEqual(nf_costs(self.context, {}), unknown)
        self.cache.synced.clear()
        self.assertEqual(nf_costs(self.context, {}), unknown)


if __name__ == "__main__":
    unittest.main()
