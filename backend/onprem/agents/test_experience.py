import unittest

from backend.onprem.agents.experience import guidance, summarize


class ExperienceTest(unittest.TestCase):
    def test_aggregate_without_replaying_parameters(self):
        base = dict(action="scale_nf", improved=True, deficitChanges={"rate": 1}, fulfilment="met")
        result = summarize([base, dict(base, deficitChanges={}), dict(base, action="unknown"),
                            dict(base, action="update_qos", deficitChanges={"rate": 2, "loss": -1})])
        self.assertEqual(result[0], dict(action="scale_nf", samples=1, improved=1, regressed=0, met=1))
        self.assertEqual(result[1]["regressed"], 1)
        self.assertEqual(result[1]["improved"], 0)

    def test_knowledge_selection(self):
        state = dict(assurance=dict(needsRenegotiation=False), agentReviews=[])
        self.assertEqual(len(guidance(state)), 1)
        state["assurance"]["needsRenegotiation"] = True
        state["agentReviews"].append(dict(assessment="unknown"))
        self.assertEqual(len(guidance(state)), 3)
