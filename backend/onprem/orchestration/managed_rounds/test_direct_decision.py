import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from backend.onprem.core.resource_locks import ResourceLocks
from backend.onprem.domain.scenarios.decision_results import discussion, record_event
from backend.onprem.governance.registry import AgentRegistry
from backend.onprem.orchestration.managed_rounds import direct_decision as decisions
from backend.onprem.runtime.scenarios.decision_actions import DecisionActions
from backend.onprem.storage.scenario.direct_rounds import DirectRounds


class DecisionTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.waiting = asyncio.Event()
        demand = dict(demandId="d", ueId="u")
        self.body = dict(requestId="request", cityScenarioDefinitionDigest="digest", cityScenarioDefinition=dict(
            scenarioRunId="run", configRevision="c", scenarioRevision="s", demands=[demand], participants=[]))
        row = dict(demand, state="traffic-active", pduEstablished=True, trafficStarted=True, pduSessionId=1)
        self.current = DirectRounds.snapshot(self.body, "queue", [row], stage="running")
        store = SimpleNamespace(current=lambda run: self.current, related_outcomes=lambda run: [], decision_inputs=lambda run: (self.body, None))
        self.direct = SimpleNamespace(store=store, stopping=set(), save=self.save)
        self.client = SimpleNamespace(model="offline", structured=AsyncMock(side_effect=self.reply))
        self.context = SimpleNamespace(
            agent_registry=AgentRegistry(), agent_journal=Mock(), resource_locks=ResourceLocks(),
            intent_discussion_model=SimpleNamespace(client=self.client),
            kube_cache=SimpleNamespace(list=lambda kind: [], synced={"Deployment"}, errors={},
                                       get=lambda *args: dict(metadata=dict(uid="x", generation=1),
                                                              spec=dict(replicas=1))),
            round_coordinator=SimpleNamespace(direct=self.direct))
        self.runner = decisions.DirectDecisionRunner(self.context, dict(
            providers=dict(kubernetes_scale=dict(deployments={"worker": "NRF"}))))
        self.enterContext(patch.object(decisions, "action_catalog", return_value={"scale_nf": "kubernetes"}))
        self.enterContext(patch.object(self.runner.authorization, "_scale_options", return_value={"worker": [2]}))
        self.execute = self.enterContext(patch.object(DecisionActions, "execute", return_value={}))

    async def save(self, run, decisionEvent):
        record_event(self.current, decisionEvent, "2026-01-01T00:00:00+00:00")
        if decisionEvent[1] == "awaiting_approval":
            self.waiting.set()

    async def reply(self, prompt, instructions, *, name, schema):
        if name == "discussion":
            data = {role: dict(assessment="unknown", reason="sample") for role in decisions.ROLES}
        else:
            data = dict(choice=dict(scale_nf=dict(deployment="worker", replicas=2)), reason="capacity")
        return data, dict(response_id=name)

    async def test_effect_timeout_rolls_back_and_success_is_kept(self):
        record_event(self.current, ("test", "deciding", {}), "2026-01-01T00:00:00+00:00")
        receipt = dict(deploymentUid="uid", totalCostBefore=1, totalCostAfter=2)
        entry = self.current["aiDecisions"][-1]
        entry.update(phase="applied", appliedAt=0, readback=receipt, measurementState="awaiting_interval")
        with patch.object(DecisionActions, "undo", return_value={}) as undo:
            self.assertEqual(await self.runner.verify_effect("run", "test", self.body), "hold")
            undo.assert_awaited_once_with("run", self.body, receipt)
            self.assertEqual(entry["outcome"], "rolled_back")
            self.assertEqual(entry["impact"]["reason"], "measurement_timeout")
            del entry["rollback"]
            entry["impact"] = dict(rollbackRequired=False)
            await self.runner.verify_effect("run", "test", self.body)
            self.assertEqual(undo.await_count, 1)

    async def test_no_benefit_recovery_and_guarded_rollback_failure(self):
        record_event(self.current, ("test", "deciding", {}), "2026-01-01T00:00:00+00:00")
        entry = self.current["aiDecisions"][-1]
        entry.update(phase="measured", appliedAt=0, readback=dict(deploymentUid="uid"), measurementState="measured",
                     impact=dict(rollbackRequired=True, reason="no_benefit"))
        with patch.object(DecisionActions, "undo", side_effect=RuntimeError):
            self.assertEqual(await self.runner.run(scenario_run_id="run"), "hold")
        self.assertEqual(entry["outcome"], "rollback_failed")
        self.assertEqual(entry["rollback"]["status"], "failed")
        self.client.structured.assert_not_awaited()

    async def test_no_permitted_replica_change_skips_model_and_write(self):
        with patch.object(self.runner.authorization, "_scale_options", return_value={}):
            self.assertEqual(await self.runner.run(scenario_run_id="run"), "hold")
        self.assertEqual(self.current["aiDecisions"][-1]["action"], "hold")
        self.client.structured.assert_not_awaited()
        self.execute.assert_not_awaited()

    async def test_distance_breach_cannot_trigger_scaling(self):
        state = dict(demands={"d": dict(ueId="u", path=dict(status="negotiate"))},
                     assurance=dict(demands={"d": dict(status="violated")}, needsRenegotiation=False),
                     agentReviews=[])
        with patch.object(decisions, "decision_context", return_value=state):
            self.assertEqual(await self.runner.run(scenario_run_id="run"), "hold")
        self.assertTrue(self.current["aiDecisions"][-1]["needsRenegotiation"])
        self.assertEqual(discussion(self.current)["decisionState"], "infeasible")
        self.client.structured.assert_not_awaited()
        self.execute.assert_not_awaited()

    async def test_operator_decision(self):
        for mode in ("reject", "revoke", "stop", "approve"):
            with self.subTest(mode=mode):
                self.waiting.clear()
                self.direct.stopping.clear()
                self.context.agent_registry.set_active("resource", True)
                task = asyncio.create_task(self.runner.run(scenario_run_id="run"))
                await asyncio.wait_for(self.waiting.wait(), 2)
                pending, = self.runner.authorization.pending()
                self.assertFalse(discussion(self.current)["executionAllowed"])
                self.assertNotIn("managedPlan", discussion(self.current))
                self.assertEqual(discussion(self.current)["operations"], [])
                self.execute.assert_not_awaited()
                if mode == "revoke":
                    self.context.agent_registry.set_active("resource", False)
                if mode == "stop":
                    self.direct.stopping.add("run")
                await self.runner.authorization.respond("run", pending["decisionId"], mode != "reject")
                await task
                self.assertEqual(discussion(self.current)["executionAllowed"], mode == "approve")
                self.assertEqual(self.execute.await_count, int(mode == "approve"))

        self.assertEqual(self.current["aiDecisions"][-1]["delegation"]["state"], "completed")

    async def test_expired_baseline_after_approval_keeps_deployment(self):
        from backend.onprem.domain.scenarios.test_nf_outcomes import TARGETS, sample

        self.body["qualityTargets"] = {"d": TARGETS}
        self.current["startupReceipt"]["demands"][0].update(jobId="j1", jobStartedAt=900)
        self.current["recentIntervals"] = [dict(sample(bps=1), demandId="d", ueId="u")]
        task = asyncio.create_task(self.runner.run(scenario_run_id="run"))
        await asyncio.wait_for(self.waiting.wait(), 2)
        pending, = self.runner.authorization.pending()
        await self.runner.authorization.respond("run", pending["decisionId"], True)
        self.assertEqual(await task, "hold")
        decision = self.current["aiDecisions"][-1]
        self.assertEqual(decision["assurance"]["demands"]["d"]["reasons"], ["evidence_stale"])
        self.execute.assert_not_awaited()

    async def test_expiry(self):
        self.runner.authorization.config["approval_timeout_seconds"] = 0.02
        await self.runner.run(scenario_run_id="run")
        self.assertEqual(self.current["aiDecisions"][-1]["errorCode"], "approval.timeout")
        self.execute.assert_not_awaited()

    async def test_disabled_planner(self):
        self.context.agent_registry.set_active("planner", False)
        await self.runner.run(scenario_run_id="run")
        self.client.structured.assert_not_awaited()
        self.execute.assert_not_awaited()
