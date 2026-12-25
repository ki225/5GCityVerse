import unittest

from backend.onprem.governance.policy import evaluate
from backend.onprem.governance.managed_actions import ACTION_FIELDS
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

    def run_policy(self, kind="update_qos", fields=None, **limits):
        if fields is None:
            fields = dict(demandId="d1", uplinkKbps=10, downlinkKbps=20)
        return evaluate(self.registry, self.catalog, self.body, self.current, dict(fields, kind=kind), **limits)

    def declined(self, status, reason, *args, **limits):
        with self.assertRaises(ApplicationError) as raised:
            self.run_policy(*args, **limits)
        self.assertEqual((raised.exception.status, raised.exception.code), (status, "policy." + reason))

    def observe(self):
        for demand in self.body["cityScenarioDefinition"]["demands"]:
            demand["continuityRequirement"] = OBSERVE_CONTINUITY

    def test_shared_session_requires_approval(self):
        self.assertEqual(self.run_policy(), dict(agentId="qos", requiresApproval=True,
                                                 affectedDemands=["d1", "d2"], reason="shared_effect"))
        self.current["startupReceipt"]["demands"][1]["pduSessionId"] = 2
        self.assertFalse(self.run_policy()["requiresApproval"])

    def test_strict_is_default_and_observe_needs_approval(self):
        for kind, fields in (("stop_service_flows", {}), ("remove_application", {}),
                             ("reestablish_sessions", {}), ("reattach_ue", {"gnb": "g"}),
                             ("place_application", {"site": "s"})):
            self.declined(403, "continuity_protected", kind, dict(fields, demandId="d1"))
        self.observe()
        result = self.run_policy("reestablish_sessions", {"demandId": "d1"})
        self.assertEqual((result["requiresApproval"], result["affectedDemands"]), (True, ["d1", "d2"]))

    def test_strict_neighbor_on_same_ue_is_protected(self):
        self.observe()
        del self.body["cityScenarioDefinition"]["demands"][1]["continuityRequirement"]
        self.declined(403, "continuity_protected", "reattach_ue", {"demandId": "d1", "gnb": "g"})

    def test_frozen_demand_roundtrip(self):
        import msgspec
        from backend.onprem.domain.city.scenario import QosDemand, ServiceDemand
        row = ServiceDemand("d1", "u1", "s", "a", (), 1200000, QosDemand(None, None, None))
        self.assertNotIn("continuityRequirement", msgspec.to_builtins(row))
        wire = dict(msgspec.to_builtins(row), continuityRequirement=OBSERVE_CONTINUITY)
        self.assertEqual(msgspec.convert(wire, type=ServiceDemand).continuity_requirement, OBSERVE_CONTINUITY)

    def test_shared_rate_floor(self):
        from backend.onprem.domain.intents.quality_targets import QUALITY_THRESHOLDS, quality_targets
        targets = quality_targets(QUALITY_THRESHOLDS["基本"], 5000, 7200)
        self.body["qualityTargets"] = dict(d1=targets, d2=targets)
        self.declined(409, "shared_rate_conflict")
        self.current["startupReceipt"]["demands"][1]["pduSessionId"] = 2
        self.assertFalse(self.run_policy()["requiresApproval"])

    def test_unverified_change_needs_review(self):
        self.current["aiDecisions"] = [dict(measurementState="awaiting_interval", targets={"d2": []})]
        self.assertEqual(self.run_policy()["reason"], "verification_pending")
        self.declined(409, "already_active", "start_service_flows", dict(demandId="d1"))

    def test_replacement_closes_only_overlapping_windows(self):
        from backend.onprem.domain.scenarios.decision_results import record_event
        pending = [dict(id=key, targets={key: []}, measurementState="awaiting_interval") for key in ("d1", "d2")]
        self.current["aiDecisions"] = [*pending, dict(id="new", at="now", cycle=2, targets={"d1": []})]
        record_event(self.current, ("new", "applied", dict(applied=True)), "now")
        self.assertEqual(pending[0]["measurementState"], "superseded")
        self.assertEqual(pending[1]["measurementState"], "awaiting_interval")

    def test_inactive_session(self):
        self.current["startupReceipt"]["demands"][0]["pduEstablished"] = False
        self.declined(409, "no_session")

    def test_infrastructure_requires_approval_and_full_scope(self):
        fields = {"deployment": "upf", "replicas": 2}
        self.assertTrue(self.run_policy("scale_nf", fields)["requiresApproval"])
        self.declined(403, "ue_not_allowed", "scale_nf", fields, allowed_ues=["u1"])

    def test_scope_and_budget(self):
        self.declined(403, "action_not_allowed", allowed_actions=[])
        self.declined(403, "ue_not_allowed", allowed_ues=["u2"])
        self.declined(403, "rate_over_budget", max_rate_kbps=19)
        self.run_policy(max_rate_kbps=20)

    def test_rejects_unknown_invalid_and_disabled(self):
        self.declined(403, "unknown_action", "hold", {})
        self.declined(403, "invalid_action", "stop_service_flows", {"demandId": "d1", "role": "qos"})
        self.declined(403, "invalid_action", "scale_nf", {"deployment": "upf", "replicas": True})
        self.declined(403, "unknown_demand", "start_service_flows", {"demandId": "d9"})
        self.registry.set_active("qos", False)
        self.declined(403, "agent_unavailable")
        del self.catalog["update_qos"]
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
