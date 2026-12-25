import unittest

from backend.onprem.domain.intents.quality_targets import QUALITY_THRESHOLDS, quality_targets
from backend.onprem.domain.scenarios.assurance import assurance
from backend.onprem.domain.scenarios.decision_results import measure

TARGETS = dict(d1=quality_targets(QUALITY_THRESHOLDS["基本"], 1000, 1_200_000))


def sample(n, bps=1_100_000, loss=0, job="j1", received=20):
    closed = 970 + n * 8
    return dict(demandId="d1", sequence=n, nativeJobId=job, jobStartedAt=900, direction="ul",
                receiverInterval=dict(start=n * 8, end=n * 8 + 1, closedAt=closed, bits_per_second=bps),
                applicationProbe=dict(windowStart=closed - 2, windowEnd=closed - .5, sent=20, received=received,
                                      lossRatio=loss, rttMs=dict(p95=10) if received else None))


def run(samples, stage="running", now=996, **row):
    row = dict(dict(demandId="d1", state="traffic-active", jobId="j1", jobStartedAt=900, direction="ul"), **row)
    return assurance(dict(stage=stage, startupReceipt=dict(demands=[row]), recentIntervals=samples),
                     TARGETS, now=now)


class AssuranceTest(unittest.TestCase):
    def check(self, result, status, reason=None, breaches=0):
        demand = result["demands"]["d1"]
        self.assertEqual((result["status"], demand["status"], demand["consecutiveBreaches"]),
                         (status, status, breaches))
        self.assertEqual(demand["reasons"], [reason] if reason else [])

    def test_commissioned_window_required(self):
        row = dict(demandId="d1", state="traffic-active", jobId="j1", jobStartedAt=900, pduSessionId=2)
        s = sample(3)
        data = dict(stage="running", startupReceipt=dict(demands=[row]), recentIntervals=[s])
        targets = dict(d1=quality_targets(QUALITY_THRESHOLDS["基本"], 5000, 1_200_000))
        self.check(assurance(data, targets, now=996), "unknown", "metric_unavailable")
        s["receiverWindow"] = dict(s["receiverInterval"], start=20, seconds=5, bits_per_second=900_000)
        self.check(assurance(data, targets, now=996), "violated", "target_missed", 1)
        s["pduSessionId"] = 3
        self.check(assurance(data, targets, now=996), "unknown", "session_changed")

    def test_met(self):
        self.check(run([sample(1), sample(2), sample(3)]), "met")

    def test_persistent_miss(self):
        result = run([sample(n, bps=1) for n in (1, 2, 3)])
        self.check(result, "violated", "target_missed", 3)
        self.assertTrue(result["needsRenegotiation"])
        value = result["demands"]["d1"]["evidence"]["values"][0]
        self.assertEqual((value["metric"], value["threshold"], value["value"], value["met"]),
                         ("app_received_bps", 1_000_000, 1, False))

    def test_recovery_ends_breaches(self):
        result = run([sample(1, bps=1), sample(2, bps=1), sample(3)])
        self.check(result, "met")
        self.assertFalse(result["needsRenegotiation"])

    def test_total_probe_loss_is_violation(self):
        self.check(run([sample(3, loss=1, received=0)]), "violated", "target_missed", 1)

    def test_unusable_latest_evidence(self):
        partial = sample(3)
        partial["receiverInterval"]["end"] = 24.2
        cases = (([], {}, "evidence_missing"), ([sample(3)], dict(now=1100), "evidence_stale"),
                 ([dict(sample(3), receiverInterval=None)], {}, "evidence_malformed"),
                 ([partial], {}, "evidence_partial"), ([sample(3, job="old")], {}, "wrong_job"),
                 ([sample(3)], dict(measurementError="raw"), "measurement_error"),
                 ([sample(3)], dict(state="failed"), "service_not_active"),
                 ([sample(3)], dict(stage="completed"), "round_not_running"),
                 ([dict(sample(3), applicationProbe=dict(error="raw"))], {}, "metric_unavailable"))
        for samples, options, reason in cases:
            with self.subTest(reason=reason):
                result = run(samples, **options)
                self.check(result, "unknown", reason)
                self.assertNotIn("raw", str(result))

    def test_chain_stops_at_discontinuity(self):
        overlap = sample(2, bps=1)
        overlap["receiverInterval"]["end"] = 25
        gap = sample(2, bps=1)
        gap["receiverInterval"]["closedAt"] = 940
        for older, reason in ((overlap, "window_overlap"), (gap, "observation_gap"),
                              (sample(2, job="old"), "job_changed")):
            with self.subTest(reason=reason):
                demand = run([older, sample(3, bps=1)])["demands"]["d1"]
                self.assertEqual(demand["consecutiveBreaches"], 1)
                self.assertEqual(demand["reasons"], ["target_missed", reason])

    def test_mismatched_echo_is_not_judged_or_compared(self):
        stale = sample(3)
        stale["applicationProbe"].update(windowStart=stale["applicationProbe"]["windowStart"] - 3,
                                         windowEnd=stale["applicationProbe"]["windowEnd"] - 3)
        self.check(run([stale]), "unknown", "metric_unavailable")
        for after, compared in ((stale, False), (sample(3), True)):
            decision = dict(id="a", cycle=0, at="now", phase="applied", action="update_qos", appliedAt=950,
                            targets=TARGETS, baseline={}, afterSampleIds=[])
            snapshot = dict(roundId="r", sequence=3, aiDecisions=[decision])
            measure(snapshot, dict(after, ueId="u", windowOpenedAt=993), "1970-01-01T00:16:35Z")
            self.assertEqual("comparisons" in decision, compared)

    def test_bidirectional_requires_both_receivers_and_independent_targets(self):
        ul = sample(3)
        dl = dict(sample(3, bps=0), direction="dl", nativeJobId="j1-dl")
        ul.update(direction="bidirectional", downlink=dl)
        row = dict(demandId="d1", state="traffic-active", jobId="j1", jobStartedAt=900, direction="bidirectional")
        data = dict(stage="running", startupReceipt=dict(demands=[row]), recentIntervals=[ul])
        rate = dict(TARGETS["d1"][0], direction="DL", targetId="receiver-mean-dl-bps")
        targets = dict(d1=[*TARGETS["d1"], rate])
        self.check(assurance(data, targets, now=996), "violated", "target_missed", 1)
        dl["receiverInterval"]["bits_per_second"] = 1_100_000
        self.check(assurance(data, targets, now=996), "met")
        dl["receiverInterval"]["closedAt"] -= 3
        self.check(assurance(data, targets, now=996), "unknown", "evidence_malformed")
        dl["receiverInterval"]["closedAt"] += 3
        dl["nativeJobId"] = "other"
        self.check(assurance(data, targets, now=996), "unknown", "evidence_malformed")

    def test_pending_and_empty(self):
        self.check(run([], stage="starting"), "pending", "awaiting_service")
        self.assertEqual(assurance({}, {}, now=1)["status"], "unknown")


if __name__ == "__main__":
    unittest.main()
