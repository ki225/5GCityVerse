import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from backend.onprem.agents.delegation import Delegation
from backend.onprem.core.errors import ApplicationError
from backend.onprem.governance.registry import AgentRegistry
from backend.onprem.runtime.scenarios.decision_actions import DecisionActions


class DelegationTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.execute = self.enterContext(patch.object(DecisionActions, "execute", return_value={}))
        self.registry = AgentRegistry()
        self.delegation = Delegation(SimpleNamespace(agent_registry=self.registry, kube_cache=None), {})
        self.messages = []
        self.checks = 0
        self.revoke_at = None

    async def event(self, phase, **fields):
        self.assertEqual(phase, "applying")
        self.messages.append(fields["delegation"])

    async def recheck(self):
        self.checks += 1
        if self.checks == self.revoke_at:
            raise PermissionError("revoked")

    def dispatch(self, kind="update_qos", agent="qos", event=None):
        grant = dict(agentId=agent, choice=dict(kind=kind))
        return self.delegation.dispatch("run", "key", {}, grant, event or self.event, self.recheck)

    def states(self):
        self.assertEqual([m["sequence"] for m in self.messages], list(range(1, len(self.messages) + 1)))
        return [m["state"] for m in self.messages]

    async def test_routes_once_and_returns_readback(self):
        for kind, agent in (("update_qos", "qos"), ("deploy_gnb", "ran"),
                            ("reestablish_sessions", "core"), ("scale_nf", "resource")):
            self.messages.clear()
            self.execute.reset_mock()
            self.assertIs(await self.dispatch(kind, agent), self.execute.return_value)
            self.execute.assert_awaited_once_with("run", {}, dict(kind=kind))
            self.assertEqual(self.states(), ["sent", "accepted", "completed"])
            self.assertEqual({(m["runId"], m["decisionId"], m["recipient"]) for m in self.messages},
                             {("run", "key", agent)})
            self.assertEqual(len({m["messageId"] for m in self.messages}), 1)

    async def test_wrong_or_disabled_agent_is_rejected(self):
        with self.assertRaises(ApplicationError):
            await self.dispatch(agent="ran")
        self.registry.set_active("qos", False)
        with self.assertRaises(ApplicationError):
            await self.dispatch()
        self.assertEqual([m["state"] for m in self.messages], ["sent", "rejected"] * 2)
        self.execute.assert_not_awaited()

    async def test_revocation_prevents_execution(self):
        for revoke_at, states in ((1, ["sent", "rejected"]), (2, ["sent", "accepted", "rejected"])):
            self.messages.clear()
            self.checks, self.revoke_at = 0, revoke_at
            with self.assertRaises(PermissionError):
                await self.dispatch()
            self.assertEqual(self.states(), states)
        self.execute.assert_not_awaited()

    async def test_execution_failure_escalates(self):
        self.execute.side_effect = RuntimeError("native")
        with self.assertRaisesRegex(RuntimeError, "native"):
            await self.dispatch()
        self.assertEqual(self.states(), ["sent", "accepted", "escalated"])
        self.assertNotIn("native", str(self.messages))

    async def test_cancellation_reaches_execution(self):
        started = asyncio.Event()

        async def wait(*args):
            started.set()
            await asyncio.Event().wait()

        self.execute.side_effect = wait
        task = asyncio.create_task(self.dispatch())
        await asyncio.wait_for(started.wait(), 5)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(self.states(), ["sent", "accepted", "cancelled"])

    async def test_journal_failure(self):
        async def broken(phase, **fields):
            if fields["delegation"]["state"] == self.broken_state:
                raise OSError("journal")

        self.broken_state = "accepted"
        with self.assertRaises(OSError):
            await self.dispatch(event=broken)
        self.execute.assert_not_awaited()
        self.broken_state = "completed"
        with self.assertLogs("uvicorn.error.scenario_ai", "ERROR"):
            self.assertIs(await self.dispatch(event=broken), self.execute.return_value)


if __name__ == "__main__":
    unittest.main()
