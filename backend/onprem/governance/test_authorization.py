import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from backend.onprem.governance.managed_actions import ACTION_FIELDS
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
        context = SimpleNamespace(
            agent_registry=AgentRegistry(), agent_journal=self.journal, resource_locks=ResourceLocks(),
            round_coordinator=SimpleNamespace(direct=SimpleNamespace(store=store)))
        self.config = {}
        self.auth = ActionAuthorization(context, self.config)
        self.choice = dict(kind="update_qos", demandId="d1", uplinkKbps=10, downlinkKbps=20)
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
        self.assertEqual(self.reasons(), [("approval_requested", "shared_effect"),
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
        self.current["startupReceipt"]["demands"][1]["pduSessionId"] = 2
        previous = dict(measurementState="awaiting_interval", targets=dict(d1=[]))
        self.current["aiDecisions"] = [previous]
        task = await self.start()
        previous["measurementState"] = "measured"
        await self.auth.respond("run", "key", True)
        grant, _ = await task
        self.assertEqual(grant["reason"], "verification_pending")

    def test_planner_choices_obey_scope_and_limits(self):
        self.config["agent_policy"] = dict(allowed_ues=["u1"], max_rate_kbps=12)
        demands = {"d1": dict(ueId="u1"), "d2": dict(ueId="u2")}
        schema = self.auth.choices(["update_qos", "deploy_gnb"], demands, {}, ["f"])
        hold, qos = schema["anyOf"]
        fields = qos["properties"]["update_qos"]["properties"]
        self.assertEqual(fields["demandId"]["enum"], ["d1"])
        self.assertEqual(fields["uplinkKbps"]["maximum"], 12)
        self.assertEqual(fields["downlinkKbps"]["maximum"], 12)

    async def test_reactivation_never_restores_old_grants(self):
        task = await self.start()
        await self.auth.set_active("qos", False)
        await self.auth.set_active("qos", True)
        await self.declined("approval.rejected", task)
        self.current["startupReceipt"]["demands"][1]["pduSessionId"] = 2
        grant, current = await self.auth.authorize("run", "key", self.body, self.choice, self.catalog, self.event)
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
        self.config["agent_policy"] = {"max_rate_kbps": 19}
        await self.declined("policy.rate_over_budget", run())
        del self.config["agent_policy"]
        for agent_id in ("planner", "monitor"):
            self.auth.context.agent_registry.set_active(agent_id, False)
            await self.declined("policy.agent_unavailable", run())
            self.auth.context.agent_registry.set_active(agent_id, True)
        self.assertEqual(self.phases, [])


if __name__ == "__main__":
    unittest.main()
