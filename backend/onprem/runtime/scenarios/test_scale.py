import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from backend.onprem.core.resource_locks import ResourceLocks
from backend.onprem.runtime.scenarios.decision_actions import DecisionActions


class ScaleTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.replicas, self.generation, self.version = 1, 5, 10
        self.writes = []
        self.outcomes = []
        self.write_error = None
        cache = SimpleNamespace(client=SimpleNamespace(run=self.run_kubectl), get=self.get, wait_for=self.wait_for)
        context = SimpleNamespace(kube_cache=cache, resource_locks=ResourceLocks())
        self.actions = DecisionActions(context, dict(kubernetes_scale=dict(deployments={"worker": "NRF"})),
                                       recheck=AsyncMock(), deployment=("u", 5, 1))

    def get(self, *args, **kwargs):
        status = dict.fromkeys(("replicas", "updatedReplicas", "readyReplicas"), self.replicas)
        return dict(
            metadata=dict(uid="u", generation=self.generation, resourceVersion=str(self.version)),
            spec=dict(replicas=self.replicas),
            status=dict(status, observedGeneration=self.generation),
        )

    async def run_kubectl(self, *args):
        if args[0] == "get":
            return json.dumps(self.get())
        if self.write_error:
            raise self.write_error
        self.assertIn("--current-replicas=" + str(self.replicas), args)
        self.assertIn("--resource-version=" + str(self.version), args)
        self.change(int(args[3].split("=")[1]))
        self.writes.append(self.replicas)

    def change(self, replicas):
        self.replicas = replicas
        self.generation += 1
        self.version += 1

    async def wait_for(self, predicate, timeout):
        if self.outcomes:
            await self.outcomes.pop(0)()
        self.assertTrue(predicate(self.actions.cache))

    async def fail(self):
        raise TimeoutError

    def scale(self):
        return self.actions.scale(dict(deployment="worker", replicas=2))

    async def assert_status(self, status, writes):
        with self.assertRaises(TimeoutError) as caught:
            await self.scale()
        self.assertEqual(caught.exception.safe_evidence["status"], status)
        self.assertEqual(self.writes, writes)

    async def test_replaced_since_approval(self):
        self.change(3)
        with self.assertRaises(RuntimeError):
            await self.scale()
        self.assertEqual(self.writes, [])

    async def test_revoked_while_waiting(self):
        self.actions.recheck.side_effect = PermissionError
        with self.assertRaises(PermissionError):
            await self.scale()
        self.assertEqual(self.writes, [])

    async def test_success(self):
        self.assertEqual((await self.scale())["previousReplicas"], 1)
        self.assertEqual(self.writes, [2])

    async def test_rollback(self):
        self.outcomes = [self.fail]
        await self.assert_status("success", [2, 1])

    async def test_rollback_failure(self):
        self.outcomes = [self.fail, self.fail]
        await self.assert_status("failure", [2, 1])

    async def test_newer_work_is_kept(self):
        async def operator():
            self.change(3)
            raise TimeoutError

        self.outcomes = [operator]
        await self.assert_status("skipped", [2])
        self.assertEqual(self.replicas, 3)

    async def test_unconfirmed_write(self):
        self.write_error = TimeoutError()
        await self.assert_status("unknown", [])

    async def test_cancellation(self):
        started = asyncio.Event()

        async def hang():
            started.set()
            await asyncio.Event().wait()

        self.outcomes = [hang]
        task = asyncio.create_task(self.scale())
        await asyncio.wait_for(started.wait(), 2)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(self.writes, [2, 1])
