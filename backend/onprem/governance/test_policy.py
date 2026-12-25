import unittest

from backend.onprem.governance.policy import evaluate
from backend.onprem.governance.managed_actions import ACTION_FIELDS, RETIRED_ACTIONS
from backend.onprem.governance.registry import AgentRegistry
from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
from backend.onprem.storage.scenario.direct_rounds import DirectRounds


class PolicyTest(unittest.TestCase):
    def setUp(self):
        self.registry = AgentRegistry()
        self.catalog = dict.fromkeys(ACTION_FIELDS, "provider")
        demands = [dict(demandId=d, ueId=u) for d, u in (("d1", "u1"), ("d2", "u1"), ("d3", "u2"))]
        self.body = dict(
            requestId="request",
            cityScenarioDefinitionDigest="digest",
            cityScenarioDefinition=dict(scenarioRunId="run", configRevision="c", scenarioRevision="s",
                                        demands=demands, participants=[dict(ueId="u1"), dict(ueId="u2")]),
        )
        rows = [dict(d, pduSessionId=1, pduEstablished=True, trafficStarted=True) for d in demands]
        self.current = DirectRounds.snapshot(self.body, "queue", rows, stage="running")

    def run_policy(self, kind="scale_nf", fields=None, **limits):
        if fields is None:
            fields = dict(deployment="pcf", replicas=2)
        return evaluate(self.registry, self.catalog, self.body, self.current, dict(fields, kind=kind), **limits)

    def declined(self, status, reason, *args, **limits):
        with self.assertRaises(ApplicationError) as raised:
            self.run_policy(*args, **limits)
        self.assertEqual((raised.exception.status, raised.exception.code), (status, "policy." + reason))

    def test_scaling_requires_approval(self):
        self.assertEqual(self.run_policy(), dict(agentId="resource", requiresApproval=True,
                                                 affectedDemands=["d1", "d2", "d3"],
                                                 reason="infrastructure_change"))

    def test_retired_actions_are_rejected_despite_catalog_and_scope(self):
        self.catalog.update(dict.fromkeys(RETIRED_ACTIONS, "provider"))
        for kind in RETIRED_ACTIONS:
            self.declined(403, "unknown_action", kind, {"demandId": "d1"}, allowed_actions=[kind])

    def test_frozen_demand_roundtrip(self):
        import msgspec
        from backend.onprem.domain.city.scenario import QosDemand, ServiceDemand
        row = ServiceDemand("d1", "u1", "s", "a", (), 1200000, QosDemand(None, None, None))
        self.assertNotIn("continuityRequirement", msgspec.to_builtins(row))
        wire = dict(msgspec.to_builtins(row), continuityRequirement=OBSERVE_CONTINUITY)
        self.assertEqual(msgspec.convert(wire, type=ServiceDemand).continuity_requirement, OBSERVE_CONTINUITY)

    def test_unverified_change_is_flagged(self):
        self.current["aiDecisions"] = [dict(measurementState="awaiting_interval", targets={"d2": []})]
        self.assertEqual(self.run_policy()["reason"], "verification_pending")
        self.current["aiDecisions"][0]["comparisons"] = {"d2": {}}
        self.assertEqual(self.run_policy()["reason"], "infrastructure_change")

    def test_replacement_closes_only_overlapping_windows(self):
        from backend.onprem.domain.scenarios.decision_results import record_event
        pending = [dict(id=key, targets={key: []}, measurementState="awaiting_interval") for key in ("d1", "d2")]
        self.current["aiDecisions"] = [*pending, dict(id="new", at="now", cycle=2, targets={"d1": []})]
        record_event(self.current, ("new", "applied", dict(applied=True)), "now")
        self.assertEqual(pending[0]["measurementState"], "superseded")
        self.assertEqual(pending[1]["measurementState"], "awaiting_interval")

    def test_scope(self):
        self.declined(403, "action_not_allowed", allowed_actions=[])
        self.declined(403, "action_not_allowed", allowed_actions=["update_qos"])
        self.declined(403, "ue_not_allowed", allowed_ues=["u1"])
        self.run_policy(allowed_actions=["update_qos", "scale_nf"], allowed_ues=["u1", "u2"])

    def test_rejects_unknown_invalid_and_disabled(self):
        self.declined(403, "unknown_action", "hold", {})
        self.declined(403, "invalid_action", "scale_nf", {"deployment": "pcf", "replicas": 2, "role": "qos"})
        self.declined(403, "invalid_action", "scale_nf", {"deployment": "pcf", "replicas": True})
        self.registry.set_active("resource", False)
        self.declined(403, "agent_unavailable")
        del self.catalog["scale_nf"]
        self.declined(409, "action_unavailable")

    def test_rejects_stale_state(self):
        self.current["startupReceipt"]["demands"].pop()
        self.declined(409, "stale_population")
        self.current["stage"] = "completed"
        self.declined(409, "not_running")
        self.current["roundId"] = "other"
        self.declined(409, "stale_run")
        self.current = None
        self.declined(409, "invalid_state")


if __name__ == "__main__":
    unittest.main()
