import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from backend.onprem.core.resource_locks import ResourceLocks
from backend.onprem.runtime.scenarios.decision_actions import DecisionActions, scale_options


class ScaleTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.replicas, self.generation, self.version = 1, 5, 10
        self.writes = []
        self.outcomes = []
        self.write_error = None
        cache = SimpleNamespace(client=SimpleNamespace(run=self.run_kubectl), get=self.get, wait_for=self.wait_for)
        cache.synced, cache.errors = {"Deployment"}, {}
        self.others = []
        cache.list = lambda kind: [self.get(), *self.others]
        self.labels = {"cityverse.io/site": "central", "nf": "nrf"}
        self.policy = dict(allowedNfTypes=["NRF"], instanceLimits={"NRF": 3},
                           deploymentEligibility="requires-runtime-admission")
        compiled = dict(city=dict(core=dict(worker=dict(site="central")), sites=dict(central=self.policy)),
                        compiledCity=dict(coreComponents=[dict(kind="nf", name="worker", nfType="NRF")]))
        context = SimpleNamespace(kube_cache=cache, resource_locks=ResourceLocks(),
                                  bootstrap_commission=SimpleNamespace(compiled=compiled))
        self.actions = DecisionActions(context, dict(kubernetes_scale=dict(deployments={"worker": "NRF"})),
                                       recheck=AsyncMock(), deployment=("u", 5, 1))

    def get(self, *args, **kwargs):
        status = dict.fromkeys(("replicas", "updatedReplicas", "readyReplicas"), self.replicas)
        return dict(
            metadata=dict(uid="u", generation=self.generation, resourceVersion=str(self.version)),
            spec=dict(replicas=self.replicas, template=dict(metadata=dict(labels=self.labels))),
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

    async def test_rejects_forged_actions_and_out_of_site_workloads(self):
        for kind in ("deploy_gnb", "reattach_ue", "place_application", "update_qos", "remove_application",
                     "start_service_flows", "stop_service_flows", "reestablish_sessions"):
            with self.assertRaises(ValueError):
                await self.actions.execute("run", {}, dict(kind=kind, deployment="worker", replicas=2))
        self.labels["cityverse.io/site"] = "elsewhere"
        with self.assertRaises(ValueError):
            await self.scale()
        self.labels.update({"cityverse.io/site": "central", "nf": "gnb"})
        with self.assertRaises(ValueError):
            await self.scale()
        self.assertEqual(self.writes, [])

    async def test_configured_limits_and_readback_identity(self):
        self.policy["instanceLimits"]["NRF"] = 2
        self.assertEqual(scale_options(self.actions.context, self.actions.config), {"worker": [2]})
        self.policy["instanceLimits"]["NRF"] = 1
        with self.assertRaises(ValueError):
            await self.scale()
        self.assertEqual(self.writes, [])

    def options(self):
        return scale_options(self.actions.context, self.actions.config).get("worker", [])

    def add(self, nf, replicas, site="central"):
        labels = {"cityverse.io/site": site, "cityverse.io/component": nf}
        self.others.append(dict(spec=dict(replicas=replicas, template=dict(metadata=dict(labels=labels)))))

    async def test_site_budget_is_shared_with_every_nf(self):
        self.policy["maxNfPods"] = 3
        self.add("upf", 1)
        self.assertEqual(self.options(), [2])
        self.add("amf", 1)
        self.assertEqual(self.options(), [])
        with self.assertRaises(ValueError):
            await self.scale()
        self.assertEqual(self.writes, [])

    async def test_default_budget_and_type_cap_shared_across_deployments(self):
        self.add("nrf", 1)
        self.assertEqual(self.options(), [2])
        self.policy["instanceLimits"] = {"NRF": 3, "UPF": 1}
        self.add("upf", 2)
        self.assertEqual(self.options(), [])

    async def test_reductions_and_restore_from_zero(self):
        self.change(3)
        self.policy["maxNfPods"] = 0
        self.assertEqual(self.options(), [1, 2])
        self.change(0)
        self.assertEqual(self.options(), [])
        del self.policy["maxNfPods"]
        self.assertEqual(self.options(), [1, 2, 3])

    async def test_last_critical_replica_is_retained(self):
        self.assertNotIn(0, self.options())
        self.policy["instanceLimits"]["NRF"] = 1
        self.actions.context.bootstrap_commission.compiled["city"]["sites"]["edge"] = {}
        self.add("nrf", 1, "edge")
        self.assertEqual(self.options(), [])

    async def test_bad_inventory_offers_nothing(self):
        for nf, replicas, site in (("upf", None, "central"), ("upf", -1, "central"), ("upf", 1, "unknown")):
            self.others.clear()
            self.add(nf, replicas, site)
            self.assertEqual(self.options(), [])
        self.others.clear()
        for bad in (None, "3", -1):
            self.policy["maxNfPods"] = bad
            self.assertEqual(self.options(), [])
        del self.policy["maxNfPods"]
        self.actions.cache.synced.clear()
        self.assertEqual(self.options(), [])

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
