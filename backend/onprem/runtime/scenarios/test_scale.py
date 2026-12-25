import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from backend.onprem.core.errors import ApplicationError
from backend.onprem.core.resource_locks import ResourceLocks
from backend.onprem.governance.policy import evaluate
from backend.onprem.runtime.resources.upf_control import NativeSmfUpfClient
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

    async def run_kubectl(self, *args, **kwargs):
        if args[0] == "exec":
            return json.dumps(self.native)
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

    async def test_uses_rendered_deployment_name(self):
        spec = self.actions.config["kubernetes_scale"]
        spec.update(core_deployments=dict(worker="release-worker"), deployments={"release-worker": "NRF"})
        compiled = self.actions.context.bootstrap_commission.compiled
        compiled["city"]["core"] = {}
        compiled["bootstrap"] = dict(centralSiteId="central")
        self.assertEqual(scale_options(self.actions.context, self.actions.config), {"release-worker": [2, 3]})

    async def test_site_and_host_request_limits(self):
        compiled = self.actions.context.bootstrap_commission.compiled
        compiled['bootstrap'] = dict(centralSiteId='central')
        unit = dict(cpuMillicores=100, memoryBytes=256)
        compiled['compiledCity']['coreComponents'][0].update(resources=unit)
        compiled['city']['hostEnvelope'] = dict(cpuMillicores=600, memoryBytes=2048, allowOvercommit=False,
                                                systemReserve=unit, ranReserve=unit, ueReserve=unit)
        self.policy['admissionBudget'] = dict(cpuMillicores=300, memoryBytes="512")
        self.assertEqual(self.options(), [])
        self.actions.cache.synced.add('Pod')
        self.actions.cache.list = lambda kind: [self.get()] if kind == "Deployment" else []
        self.assertEqual(self.options(), [2])
        compiled['city']['hostEnvelope']['cpuMillicores'] = 490
        self.assertEqual(self.options(), [])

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

    def slot(self, replicas):
        self.replicas = replicas
        self.labels.update({"nf": "upf", "cityverse.io/role": "upf", "app.kubernetes.io/name": "upf-central-2"})
        self.policy.update(allowedNfTypes=["UPF"], instanceLimits={"UPF": 1})
        context = self.actions.context
        context.bootstrap_commission.compiled["city"]["upfs"] = [
            dict(name="upf-shared", site="central", replicas=1),
            dict(name="upf-central-2", site="central", replicas=0)]
        self.actions.config["kubernetes_scale"]["deployments"] = {"upf-shared": "UPF", "upf-central-2": "UPF"}
        self.actions.deployment = ("u", self.generation, replicas)
        context.bootstrap_commission.bindings = [SimpleNamespace(ue_id="ue1", supi="imsi-1")]
        context.bootstrap_commission.registration = SimpleNamespace(control_timeout_ms=1000)
        context.city_bootstrap = SimpleNamespace(
            residents=dict(ue1=dict(state="registered", podName="p", podUid="pu")))
        context.city_observation_configuration = SimpleNamespace(sessions=dict(
            smfOrigin="http://smf:8000", requestTimeoutSeconds=1,
            targets={"upf-shared": {}, "upf-central-2": {}}))
        pod = dict(metadata={}, status=dict(phase="Running"))
        context.kube_cache.get = lambda kind, *a, **k: pod if kind == "Pod" else self.get()
        self.native = dict(supi="imsi-1", registrationState="registered", sessionState="active", nextPduSessionId=1)
        return self.enterContext(patch.object(NativeSmfUpfClient, "select_session",
                                              return_value=dict(name="upf-shared")))

    def retire(self):
        return self.actions.scale(dict(deployment="upf-central-2", replicas=0))

    async def test_only_extra_upf_slots_toggle(self):
        self.slot(0)
        self.assertEqual(scale_options(self.actions.context, self.actions.config), {"upf-central-2": [1]})
        self.policy["maxNfPods"] = 0
        self.assertEqual(scale_options(self.actions.context, self.actions.config), {})
        self.replicas = 1
        self.assertEqual(scale_options(self.actions.context, self.actions.config), {"upf-central-2": [0]})

    async def test_idle_upf_slot_is_retired(self):
        select = self.slot(1)
        await self.retire()
        self.assertEqual(self.writes, [0])
        select.assert_called_once_with(dict(supi="imsi-1", pduSessionId=1))

    async def test_retirement_fails_closed(self):
        select = self.slot(1)
        residents = self.actions.context.city_bootstrap.residents
        cases = (
            lambda: setattr(select, "return_value", dict(name="upf-central-2")),
            lambda: setattr(select, "return_value", dict(name="other")),
            lambda: setattr(select, "side_effect", OSError),
            lambda: self.native.update(sessionState="pending"),
            lambda: self.native.update(registrationState="deregistered"),
            lambda: self.native.update(supi="imsi-2"),
            lambda: self.actions.context.bootstrap_commission.bindings.append(
                SimpleNamespace(ue_id="ue2", supi="imsi-2")),
            lambda: residents["ue1"].update(state="pending"),
        )
        for index, broken in enumerate(cases):
            with self.subTest(index):
                select = self.slot(1)
                residents = self.actions.context.city_bootstrap.residents
                select.side_effect = None
                broken()
                with self.assertRaises((RuntimeError, OSError)) as caught:
                    await self.retire()
                self.assertEqual(caught.exception.safe_evidence["status"], "skipped")
                self.assertEqual(self.writes, [])

    def test_policy_accepts_zero_but_not_negative_replicas(self):
        for replicas, code in ((0, "policy.action_unavailable"), (-1, "policy.invalid_action")):
            with self.assertRaises(ApplicationError) as caught:
                evaluate(None, {}, {}, {}, dict(kind="scale_nf", deployment="upf-central-2", replicas=replicas))
            self.assertEqual(caught.exception.code, code)

    async def test_undo_scales_only_the_generation_this_action_created(self):
        receipt = await self.scale()
        await self.actions.undo("r", {}, receipt)
        self.assertEqual(self.writes, [2, 1])
        self.change(2)
        with self.assertRaises(RuntimeError):
            await self.actions.undo("r", {}, receipt)
        self.assertEqual(self.writes, [2, 1])

    async def test_failed_receipt_restores_moved_sessions_before_retirement(self):
        self.slot(0)
        context = self.actions.context
        context.kube_cache.synced.add("Pod")
        store = SimpleNamespace(current=Mock(side_effect=RuntimeError("lost receipt")))
        context.round_coordinator = SimpleNamespace(direct=SimpleNamespace(store=store))
        name = "upf-central-2"
        routes = {"ue1": "upf-shared"}
        with patch("backend.onprem.runtime.ue.direct_gnb.ready_upfs", return_value={name}), \
             patch("backend.onprem.runtime.scenarios.upf_routing.reroute", return_value=routes) as reroute:
            with self.assertRaisesRegex(RuntimeError, "lost receipt") as caught:
                await self.actions.scale(dict(deployment=name, replicas=1), run="r", body={})
            reroute.assert_awaited_with(context, "r", {}, name, restore=routes)
            self.assertEqual(caught.exception.safe_evidence["status"], "success")
            self.assertEqual(self.writes, [1, 0])

    async def test_undo_restores_pdu_before_retiring_slot(self):
        self.slot(1)
        receipt = dict(deployment="upf-central-2", deploymentUid="u", generation=5, readyReplicas=1,
                       previousReplicas=0, previousUpfs={"ue1": "upf-shared"})
        with patch("backend.onprem.runtime.scenarios.upf_routing.reroute") as reroute:
            await self.actions.undo("r", {}, receipt)
            reroute.assert_awaited_once_with(self.actions.context, "r", {}, "upf-central-2",
                                            restore=receipt["previousUpfs"])
        self.assertEqual(self.writes, [0])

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
