import unittest
from types import SimpleNamespace

from backend.onprem.orchestration.observations.network_state import network_state


class Cache:
    def __init__(self, objects=(), synced=(), errors=()):
        self.objects, self.synced, self.errors = objects, set(synced), dict.fromkeys(errors, "private detail")

    def list(self, kind, selector=None):
        return [o for k, o in self.objects if k == kind]


def state(cache, sample=None, rtt=None):
    body = dict(cityScenarioDefinition=dict(demands=[dict(demandId="d1", ueId="u1")]))
    current = dict(startupReceipt=dict(demands=[dict(demandId="d1", state="traffic-active",
                                                     receiverMeasurement=sample)]))
    return network_state(SimpleNamespace(kube_cache=cache), body, current, rtt, now=1000)


class NetworkStateTest(unittest.TestCase):
    def test_missing_sources_are_unknown(self):
        result = state(None)
        meta = result["metadata"]
        self.assertEqual(result["workloads"], [])
        self.assertIsNone(result["demands"]["d1"]["latestInterval"])
        self.assertEqual(meta["metrics"]["d1"]["status"], "unknown")
        self.assertEqual(meta["latestRtt"]["status"], "unknown")
        self.assertEqual(meta["topology"]["status"], "unknown")
        self.assertEqual(meta["capacity"], dict(status="unknown", truncated=False, items=[]))

    def test_snapshot_projects_only_metrics(self):
        value = state(None, dict(error="raw", receiverInterval={"bits_per_second": 123, "detail": "raw"}),
                      dict(detail="raw", lossRatio=0))
        self.assertNotIn("raw", str(value))
        self.assertEqual(value["demands"]["d1"]["latestInterval"]["receiverInterval"]["bits_per_second"], 123)
        self.assertEqual(value["latestRttObservation"]["lossRatio"], 0)

    def test_metric_age(self):
        for stamp, expected in ((990, "fresh"), (900, "stale"), (1100, "unknown"), ("bad", "unknown")):
            with self.subTest(stamp=stamp):
                meta = state(None, dict(sampledAt=stamp), dict(observedAt=stamp))["metadata"]
                self.assertEqual(meta["metrics"]["d1"]["status"], expected)
                self.assertEqual(meta["latestRtt"]["status"], expected)

    def test_node_capacity_is_only_what_was_reported(self):
        node = dict(metadata=dict(name="n1"), status=dict(allocatable=dict(cpu="4", pods="110")))
        result = state(Cache([("Node", node)], synced=["Node", "Pod"], errors=["Pod"]))["metadata"]
        self.assertEqual(result["capacity"]["items"],
                         [dict(name="n1", ready=None, allocatable=dict(cpu="4", memory=None))])
        self.assertEqual(result["resources"]["Node"], "fresh")
        self.assertEqual(result["resources"]["Pod"], "stale")
        self.assertEqual(result["resources"]["Deployment"], "unknown")
        self.assertNotIn("private detail", str(result))


if __name__ == "__main__":
    unittest.main()
