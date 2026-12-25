import unittest

from backend.onprem.domain.intents.quality_targets import QUALITY_THRESHOLDS, quality_targets
from backend.onprem.domain.scenarios.decision_results import discussion, measure

TARGETS = quality_targets(QUALITY_THRESHOLDS["基本"], 1000, 1_200_000)
STAMP = "1970-01-01T00:16:35Z"


def sample(bps=1_100_000, job="j1", started=900):
    return dict(demandId="d1", ueId="u1", sequence=3, nativeJobId=job, jobStartedAt=started, direction="ul",
                windowOpenedAt=993,
                receiverInterval=dict(start=24, end=25, closedAt=994, bits_per_second=bps),
                applicationProbe=dict(windowStart=992, windowEnd=993.5, sent=20, received=20,
                                      lossRatio=0, rttMs=dict(p95=10)))


def decide(before, after, cost=1.0, nf=True, targets=TARGETS, **readback):
    decision = dict(id="a", cycle=0, at="now", phase="applied", action="scale_nf", appliedAt=950,
                    targets=dict(d1=targets), baseline=dict(d1=before), afterSampleIds=[],
                    readback=dict(dict(deployment="upf", previousReplicas=0, readyReplicas=1,
                                       previousUpfs={}), **readback))
    if nf:
        decision["nfDeployment"] = dict(totalCost=1.0, options=dict(upf=[dict(replicas=1, totalCost=cost)]))
    measure(dict(roundId="r", sequence=3, aiDecisions=[decision]), after, STAMP)
    return decision


class NfOutcomeTest(unittest.TestCase):
    def check(self, decision, reason, improved):
        impact = decision["impact"]
        self.assertEqual((impact["reason"], impact["rollbackRequired"], decision["improved"]),
                         (reason, not improved, improved))
        self.assertEqual(decision["outcome"], {True: "improved", False: "no-improvement",
                                               None: "incomparable"}[improved])

    def test_keep_or_rollback(self):
        good, bad = sample(), sample(bps=1)
        for before, after, cost, reason, improved in (
                (bad, good, 2.0, "qos_improved", True),
                (good, good, .5, "cost_reduced", True),
                (good, good, 1.0, "no_benefit", False),
                (bad, sample(bps=2), 2.0, "no_benefit", False),
                (good, good, None, "no_benefit", False),
                (good, bad, .5, "qos_regression", False)):
            with self.subTest(reason=reason, cost=cost):
                self.check(decide(before, after, cost), reason, improved)

    def test_discussion_distinguishes_execution_from_rollback(self):
        d = decide(sample(), sample(), 2.0)
        for status, state, result in (("success", "succeeded", "met"), ("failed", "failed", "unknown")):
            row = dict(d, choice=dict(kind="scale_nf"), applied=True, rollback=dict(status=status))
            view = discussion(dict(roundId="r", aiDecisions=[row]))
            self.assertTrue(view["operationApplied"])
            self.assertEqual(view["nfImpact"]["rollback"], status)
            self.assertEqual(view["executionState"], state)
            self.assertEqual(view["observedFulfilment"], result)
            if status == "failed":
                self.assertTrue(view["attentionRequired"])

    def test_impact_values(self):
        impact = decide(sample(bps=1), sample(), 2.0)["impact"]
        self.assertEqual((impact["beforeCost"], impact["afterCost"], impact["afterMetRatio"]), (1.0, 2.0, 1))
        self.assertEqual(impact["beforeMetRatio"], 0)
        self.assertEqual(decide(sample(), sample(), 2.0, totalCostAfter=.5)["impact"]["afterCost"], .5)

    def test_job_identity(self):
        before, new = sample(bps=1), sample(job="j2", started=940)
        migrated = dict(previousUpfs=dict(u1="old"), replacementJobs=dict(d1="j2"))
        self.check(decide(before, new, **migrated), "qos_improved", True)
        for after, readback in ((new, {}), (sample(), migrated), (new, dict(previousUpfs=dict(u1="old"))),
                                (sample(started=940), {})):
            with self.subTest(readback=readback, job=after["nativeJobId"]):
                self.check(decide(before, after, .5, **readback), "incomparable", None)
        self.check(decide({}, sample(), .5), "incomparable", None)

    def test_waits_for_full_windows_on_both_legs(self):
        early = dict(sample(), windowOpenedAt=940)
        self.assertNotIn("impact", decide(sample(), early))
        targets = [t for t in quality_targets(QUALITY_THRESHOLDS["基本"], 5000, 1_200_000)
                   if t["metric"] == "app_received_bps"]
        dl = dict(sample(), direction="dl", nativeJobId="j1-dl",
                  receiverWindow=dict(closedAt=994, seconds=50, bits_per_second=1_100_000))
        both = dict(sample(), direction="bidirectional", downlink=dl,
                    receiverWindow=dict(closedAt=994, seconds=5, bits_per_second=1_100_000))
        self.assertNotIn("comparisons", decide(both, both, targets=targets))

    def test_history_without_nf_deployment(self):
        decision = decide(sample(bps=1), sample(), nf=False)
        self.assertNotIn("impact", decision)
        self.assertTrue(decision["improved"])


if __name__ == "__main__":
    unittest.main()
