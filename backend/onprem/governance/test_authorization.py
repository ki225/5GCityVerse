import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from backend.onprem.governance.managed_actions import ACTION_FIELDS, RETIRED_ACTIONS
from backend.onprem.governance.registry import AgentRegistry
from backend.onprem.core.errors import ApplicationError
from backend.onprem.core.resource_locks import ResourceLocks
from backend.onprem.governance.authorization import ActionAuthorization
from backend.onprem.storage.journals.agents import AgentJournal
from backend.onprem.storage.scenario.direct_rounds import DirectRounds


class AuthorizationTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.journal = AgentJournal(Path(folder.name) / "agents.db")
        self.journal.initialize()
        demands = [dict(demandId=d, ueId="u1") for d in ("d1", "d2")]
        self.body = dict(
            requestId="request",
            cityScenarioDefinitionDigest="digest",
            cityScenarioDefinition=dict(scenarioRunId="run", configRevision="c", scenarioRevision="s",
                                        demands=demands, participants=[dict(ueId="u1")]),
        )
        rows = [dict(d, podUid="pod", jobId="job", pduSessionId=1, pduEstablished=True, trafficStarted=True)
                for d in demands]
        self.current = DirectRounds.snapshot(self.body, "queue", rows, stage="running")
        store = SimpleNamespace(current=lambda run: self.current)
        self.deployment = dict(metadata=dict(uid="nf", generation=1), spec=dict(replicas=1))
        cache = SimpleNamespace(synced={"Deployment"}, errors={}, get=lambda kind, name: self.deployment)
        context = SimpleNamespace(
            agent_registry=AgentRegistry(), agent_journal=self.journal, resource_locks=ResourceLocks(),
            round_coordinator=SimpleNamespace(direct=SimpleNamespace(store=store)), kube_cache=cache)
        self.options = {"pcf": [2, 3]}
        self.enterContext(patch("backend.onprem.runtime.scenarios.decision_actions.scale_options",
                                lambda context, providers: self.options, create=True))
        self.config = {}
        self.auth = ActionAuthorization(context, self.config)
        self.choice = dict(kind="scale_nf", deployment="pcf", replicas=2)
        self.asked = asyncio.Event()
        self.phases = []

    def catalog(self):
        return dict.fromkeys(ACTION_FIELDS, "provider")

    async def event(self, phase, **fields):
        self.phases.append(phase)
        self.asked.set()

    async def start(self):
        task = asyncio.create_task(
            self.auth.authorize("run", "key", self.body, self.choice, self.catalog, self.event))
        await asyncio.wait_for(self.asked.wait(), 5)
        return task

    async def declined(self, code, awaitable):
        with self.assertRaises(ApplicationError) as raised:
            await awaitable
        self.assertEqual(raised.exception.code, code)

    def reasons(self):
        return [(e["event"], e["reason"]) for e in reversed(self.journal.events())]

    async def test_approval_is_single_use_and_rechecked(self):
        task = await self.start()
        self.assertEqual(self.auth.pending("run")[0]["affectedDemands"], ["d1", "d2"])
        self.assertEqual(self.auth.pending("other"), [])
        await self.declined("approval.not_found", self.auth.respond("other", "key", True))
        await self.declined("approval.invalid", self.auth.respond("run", "key", 1))
        await self.auth.respond("run", "key", True)
        await self.declined("approval.closed", self.auth.respond("run", "key", True))
        grant, current = await task
        self.assertEqual(self.auth.pending(), [])
        self.assertEqual(self.phases, ["awaiting_approval"])
        self.auth.recheck("run", self.body, current, self.choice, self.catalog, grant)
        current["startupReceipt"]["demands"][1]["jobId"] = "replaced"
        with self.assertRaises(ApplicationError):
            self.auth.recheck("run", self.body, current, self.choice, self.catalog, grant)
        self.assertEqual(self.reasons(), [("approval_requested", "infrastructure_change"),
                                          ("permission_allowed", "approval.approved")])

    async def test_resource_change_during_approval(self):
        task = await self.start()
        self.current["startupReceipt"]["demands"][0]["podUid"] = "replaced"
        await self.auth.respond("run", "key", True)
        await self.declined("policy.authorization_stale", task)

    async def test_takeover_invalidates_outstanding_proposals(self):
        task = await self.start()
        self.auth.revoke("run")
        await self.declined("approval.rejected", task)
        self.current.update(agentMode="manual", aiDecisions=[dict(trigger="automatic")])
        await self.declined("policy.manual_control", self.auth.authorize(
            "run", "key", self.body, self.choice, self.catalog, self.event))

    async def test_outstanding_measurement_can_complete_during_approval(self):
        previous = dict(measurementState="awaiting_interval", targets=dict(d1=[]))
        self.current["aiDecisions"] = [previous]
        task = await self.start()
        previous["measurementState"] = "measured"
        await self.auth.respond("run", "key", True)
        grant, _ = await task
        self.assertEqual(grant["reason"], "verification_pending")
        self.assertEqual(self.reasons()[0], ("approval_requested", "verification_pending"))

    def test_planner_choices_obey_scope_and_options(self):
        demands = {"d1": dict(ueId="u1"), "d2": dict(ueId="u2")}
        self.options = {"udm": [], "pcf": [2, 3]}
        catalog = ["scale_nf", *RETIRED_ACTIONS]
        hold, scale = self.auth.choices(catalog, demands)["anyOf"]
        fields = scale["properties"]["scale_nf"]["properties"]
        self.assertEqual((fields["deployment"]["enum"], fields["replicas"]["enum"]), (["pcf"], [2, 3]))
        self.config["agent_policy"] = dict(allowed_ues=["u1"])
        self.assertEqual(self.auth.choices(catalog, demands)["anyOf"], [hold])

    def test_legacy_config_only_narrows_the_catalog(self):
        def providers():
            return dict.fromkeys([*ACTION_FIELDS, *RETIRED_ACTIONS], "provider")

        self.assertEqual(list(self.auth.catalog(providers())), ["scale_nf"])
        self.config["agent_policy"] = dict(allowed_actions=["update_qos"], max_rate_kbps=19)
        self.assertEqual(self.auth.catalog(providers()), {})
        self.config["agent_policy"]["allowed_actions"].append("scale_nf")
        self.assertEqual(list(self.auth.catalog(providers())), ["scale_nf"])

    async def test_unpermitted_targets_and_retired_actions_are_audited(self):
        for choice, code in ((dict(self.choice, replicas=4), "policy.target_not_permitted"),
                             (dict(self.choice, deployment="amf"), "policy.target_not_permitted"),
                             (dict(kind="update_qos", demandId="d1"), "policy.unknown_action")):
            self.choice = choice
            await self.declined(code, self.auth.authorize(
                "run", "key", self.body, choice, self.catalog, self.event))
            self.assertEqual(self.reasons()[-1], ("permission_denied", code))
        self.assertEqual(self.phases, [])

    async def test_options_change_during_approval(self):
        task = await self.start()
        self.options = {}
        await self.auth.respond("run", "key", True)
        await self.declined("policy.target_not_permitted", task)

    async def test_reactivation_never_restores_old_grants(self):
        task = await self.start()
        await self.auth.set_active("resource", False)
        await self.auth.set_active("resource", True)
        await self.declined("approval.rejected", task)
        self.asked.clear()
        task = await self.start()
        await self.auth.respond("run", "key", True)
        grant, current = await task
        await self.auth.set_active("monitor", False)
        await self.auth.set_active("monitor", True)
        with self.assertRaises(ApplicationError) as caught:
            self.auth.recheck("run", self.body, current, self.choice, self.catalog, grant)
        self.assertEqual(caught.exception.code, "policy.authorization_stale")

    async def test_rejected(self):
        task = await self.start()
        await self.auth.respond("run", "key", False)
        await self.declined("approval.rejected", task)
        self.assertEqual(self.reasons()[-1], ("permission_denied", "approval.rejected"))

    async def test_timeout(self):
        self.config["approval_timeout_seconds"] = 0.05
        task = await self.start()
        await self.declined("approval.timeout", task)
        self.assertEqual(self.auth.pending(), [])
        self.assertEqual(self.reasons()[-1], ("permission_denied", "approval.timeout"))

    async def test_cancelled(self):
        task = await self.start()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(self.auth.pending(), [])
        self.assertEqual(self.reasons()[-1], ("permission_cancelled", "approval.cancelled"))

    async def test_fails_closed(self):
        def run():
            return self.auth.authorize("run", "key", self.body, self.choice, self.catalog, self.event)

        for limits in ({"other": 1}, {"allowed_actions": ["hold"]}, {"max_rate_kbps": True}, None):
            self.config["agent_policy"] = limits
            await self.declined("policy.invalid_config", run())
        self.config["agent_policy"] = {"allowed_actions": ["update_qos"]}
        await self.declined("policy.action_not_allowed", run())
        del self.config["agent_policy"]
        for agent_id in ("planner", "monitor"):
            self.auth.context.agent_registry.set_active(agent_id, False)
            await self.declined("policy.agent_unavailable", run())
            self.auth.context.agent_registry.set_active(agent_id, True)
        self.assertEqual(self.phases, [])


if __name__ == "__main__":
    unittest.main()
