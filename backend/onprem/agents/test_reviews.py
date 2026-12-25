import copy
import json
import unittest

from backend.onprem.agents.reviews import LIMIT, reviews
from backend.onprem.domain.intents.quality_targets import QUALITY_THRESHOLDS, quality_targets
from backend.onprem.governance.registry import AgentRegistry


def snapshot():
    demand = dict(
        state="traffic-active", podName="ue", actualGnbId="g", expectedGnbId="g", pduEstablished=True,
        pduSessionId=1, measurementFailed=False,
        qualityTargets=quality_targets(next(iter(QUALITY_THRESHOLDS.values())), 1000, 1_200_000),
        latestInterval=dict(direction="ul", receiverInterval=dict(bits_per_second=1_200_000),
                            applicationProbe=dict(rttMs=dict(p95=10), lossRatio=0)))
    return dict(
        demands=dict(d1=demand),
        workloads=[dict(kind="Pod", name="ue", phase="Running", ready=True),
                   dict(kind="Deployment", name="upf", replicas=1, readyReplicas=1)],
        metadata=dict(metrics=dict(d1=dict(status="fresh")),
                      resources=dict.fromkeys(("Pod", "Deployment", "StatefulSet"), "fresh"),
                      topology=dict(status="fresh", gnbs=[dict(id="g", ready=True)])))


class ReviewsTest(unittest.TestCase):
    def run_reviews(self, value):
        before = copy.deepcopy(value)
        messages = reviews(AgentRegistry(), value)
        self.assertEqual(value, before)
        json.dumps(messages, allow_nan=False)
        return {m["sender"]: m for m in messages}

    def check(self, value, sender, assessment, reason):
        message = self.run_reviews(value)[sender]
        self.assertEqual(message["assessment"], assessment)
        self.assertIn(reason, message["reasons"])

    def test_healthy_is_feasible(self):
        result = self.run_reviews(snapshot())
        self.assertEqual(list(result), ["qos", "resource", "ran", "core"])
        for message in result.values():
            self.assertEqual((message["recipient"], message["assessment"], message["reasons"]),
                             ("planner", "feasible", []))

    def test_stale_and_missing_are_unknown(self):
        value = snapshot()
        value["metadata"]["metrics"]["d1"]["status"] = "stale"
        value["metadata"]["resources"]["Pod"] = "stale"
        value["metadata"]["topology"] = dict(status="unknown", gnbs=None)
        self.check(value, "qos", "unknown", "metric_stale")
        self.check(value, "core", "unknown", "metric_stale")
        self.check(value, "resource", "unknown", "resource_stale")
        self.check(value, "ran", "unknown", "topology_missing")

    def test_bad_evidence_is_infeasible(self):
        value = snapshot()
        demand = value["demands"]["d1"]
        demand.update(actualGnbId="other", pduEstablished=False, podName="gone")
        demand["latestInterval"]["receiverInterval"]["bits_per_second"] = 0
        value["workloads"][1]["readyReplicas"] = None
        self.check(value, "qos", "infeasible", "target_not_met")
        self.check(value, "resource", "infeasible", "deployment_unavailable")
        self.check(value, "resource", "infeasible", "pod_missing")
        self.check(value, "ran", "infeasible", "gnb_mismatch")
        self.check(value, "core", "infeasible", "continuity_lost")

    def test_non_finite_is_unknown(self):
        value = snapshot()
        value["demands"]["d1"]["latestInterval"]["receiverInterval"]["bits_per_second"] = float("nan")
        messages = reviews(AgentRegistry(), value)
        json.dumps(messages, allow_nan=False)
        self.assertEqual(messages[0]["assessment"], "unknown")

    def test_output_is_bounded_and_keeps_failures(self):
        value = snapshot()
        for n in range(LIMIT + 1):
            value["demands"][f"x{n}"] = dict(value["demands"]["d1"])
            value["metadata"]["metrics"][f"x{n}"] = dict(status="fresh")
        value["demands"][f"x{LIMIT}"]["pduEstablished"] = False
        core = self.run_reviews(value)["core"]
        self.assertEqual(len(core["evidence"]["items"]), LIMIT)
        self.assertTrue(core["evidence"]["truncated"])
        self.assertEqual(core["evidence"]["items"][0]["id"], f"x{LIMIT}")

    def test_empty_and_disabled(self):
        value = snapshot()
        value["demands"] = {}
        self.check(value, "qos", "unknown", "no_demands")
        registry = AgentRegistry()
        registry.set_active("ran", False)
        self.assertEqual([m["sender"] for m in reviews(registry, snapshot())], ["qos", "resource", "core"])


if __name__ == "__main__":
    unittest.main()
