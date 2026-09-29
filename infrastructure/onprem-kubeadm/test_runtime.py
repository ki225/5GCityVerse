import unittest
from pathlib import Path
from unittest.mock import patch

import runtime
import policy_callback


class PlatformTests(unittest.TestCase):
    def test_callback_renderer_is_internal_durable_and_secret_referenced(self):
        docs = {d["kind"]: d for d in policy_callback.objects("10.244.1.22")}
        self.assertEqual(docs["Service"]["spec"]["type"], "ClusterIP")
        self.assertEqual(docs["PersistentVolume"]["spec"]["persistentVolumeReclaimPolicy"], "Retain")
        pod = docs["Deployment"]["spec"]["template"]["spec"]
        self.assertFalse(pod["automountServiceAccountToken"])
        self.assertTrue(pod["containers"][0]["securityContext"]["runAsNonRoot"])
        env = {v["name"]: v for v in pod["containers"][0]["env"]}
        self.assertIn("secretKeyRef", env["CITYVERSE_AF_ADMIN_TOKEN"]["valueFrom"])
        self.assertEqual(env["CITYVERSE_AF_PCF_IPS"]["value"], "10.244.1.22")
        self.assertIn("@sha256:", pod["containers"][0]["image"])
        self.assertIn("backend.onprem_policy_callback_asgi", pod["containers"][0]["command"])
        self.assertEqual(set(docs["ConfigMap"]["data"]), {"onprem_policy_callback.py", "onprem_policy_callback_asgi.py"})
        self.assertEqual(len(docs["Deployment"]["spec"]["template"]["metadata"]["annotations"]["checksum/callback-source"]), 64)

    def test_callback_renderer_rejects_cidr_or_wildcard_peer(self):
        for value in ("10.244.0.0/16", "*", "pcf"):
            with self.assertRaises(ValueError):
                policy_callback.objects(value)

    def test_callback_resource_base_is_exact_and_not_arbitrary_path(self):
        base = "http://cityverse-free5gc-pcf-service:8080/npcf-policyauthorization/v1"
        docs = policy_callback.objects("10.244.1.22", resource_base=base)
        dep = next(d for d in docs if d["kind"] == "Deployment")
        env = dep["spec"]["template"]["spec"]["containers"][0]["env"]
        self.assertEqual(next(v["value"] for v in env if v["name"] == "CITYVERSE_AF_PCF_RESOURCE_BASE"), base)
        for value in ("http://pcf:8080", base + "?other=1", base + "/app-sessions", "http://user:pass@pcf/npcf-policyauthorization/v1"):
            with self.assertRaises(ValueError):
                policy_callback.objects("10.244.1.22", resource_base=value)

    def test_n6_traffic_worker_is_idle_unprivileged_and_digest_pinned(self):
        deployment = {"spec": {"template": {"spec": {"containers": []}}}}
        runtime.add_n6_traffic_worker(deployment)
        pod = deployment["spec"]["template"]["spec"]
        worker = pod["containers"][0]
        self.assertEqual(worker["name"], "traffic")
        self.assertIn("@sha256:", worker["image"])
        self.assertEqual(worker["command"], ["bash", "-c", "trap 'exit 0' TERM INT; while :; do sleep 1 & wait $!; done"])
        self.assertTrue(worker["securityContext"]["runAsNonRoot"])
        self.assertTrue(worker["securityContext"]["readOnlyRootFilesystem"])
        self.assertEqual(worker["securityContext"]["capabilities"], {"drop": ["ALL"]})
        self.assertEqual(worker["resources"], {"requests": {"cpu": "25m", "memory": "32Mi"},
                                               "limits": {"cpu": "1000m", "memory": "128Mi"}})
        self.assertEqual(pod["volumes"][0]["emptyDir"]["sizeLimit"], "32Mi")

    def test_nf_discovery_rejects_missing_duplicate_and_nonregistered_profiles(self):
        profiles = {nf: {"nfInstances": [{"nfInstanceId": nf, "nfType": nf, "nfStatus": "REGISTERED"}]} for nf in runtime.REQUIRED_NF_TYPES}
        self.assertEqual(len(runtime.validate_nf_registration(profiles)), 7)
        for value in (None, [], profiles["PCF"]["nfInstances"] * 2):
            with self.subTest(value=value):
                bad = {**profiles, "PCF": {"nfInstances": value}}
                with self.assertRaisesRegex(ValueError, "PCF"):
                    runtime.validate_nf_registration(bad)
        profiles["SMF"]["nfInstances"][0]["nfStatus"] = "SUSPENDED"
        with self.assertRaisesRegex(ValueError, "SMF"):
            runtime.validate_nf_registration(profiles)

    def test_latency_sensitive_resources_keep_requests_and_memory_without_cpu_ceiling(self):
        resources = runtime.burst_resources("100m", "128Mi", "256Mi")
        self.assertEqual(resources["requests"], {"cpu": "100m", "memory": "128Mi"})
        self.assertEqual(resources["limits"]["memory"], "256Mi")
        self.assertIsNone(resources["limits"]["cpu"])

    def test_render_rejects_null_resource_quantity(self):
        rendered = Path("artifacts/onprem-kubeadm/runtime.yaml")
        if not rendered.exists():
            self.skipTest("render artifact unavailable")
        text = rendered.read_text(encoding="utf-8") + "\n---\napiVersion: v1\nkind: Pod\nmetadata: {name: null-resource}\nspec:\n  containers:\n  - name: test\n    image: test@sha256:abc\n    resources:\n      limits: {cpu: null}\n"
        with self.assertRaisesRegex(ValueError, "null resource quantity"):
            runtime.validate_render(text)

    def test_live_measured_pcf_throttle_has_no_rendered_cpu_ceiling(self):
        rendered = Path("artifacts/onprem-kubeadm/runtime.yaml")
        if not rendered.exists():
            self.skipTest("render artifact unavailable")
        docs = list(runtime.yaml.safe_load_all(rendered.read_text(encoding="utf-8")))
        pcf = next(d for d in docs if d["kind"] == "Deployment" and d["metadata"]["name"].endswith("-pcf-pcf"))
        resources = pcf["spec"]["template"]["spec"]["containers"][0]["resources"]
        self.assertNotIn("cpu", resources["limits"])
        self.assertEqual(resources["requests"]["cpu"], "100m")
        self.assertEqual(resources["limits"]["memory"], "256Mi")

    def test_smf_logical_access_reaches_all_four_upfs(self):
        nodes = {'ran-access': {'type': 'AN'}, **{'upf-' + name: {'type': 'UPF'} for name, _, _ in runtime.SLICES}}
        topology = {'upNodes': nodes, 'links': [{'A': 'ran-access', 'B': 'upf-' + name} for name, _, _ in runtime.SLICES]}
        config = {'configuration': {'userplaneInformation': topology}}
        runtime.validate_smf_topology(config)
        nodes['second-access'] = {'type': 'AN'}
        with self.assertRaisesRegex(ValueError, 'one logical AN'):
            runtime.validate_smf_topology(config)
        del nodes['second-access']
        topology['links'].pop()
        with self.assertRaisesRegex(ValueError, 'reach all four'):
            runtime.validate_smf_topology(config)

    def test_namespace_composition_covers_upstream_and_rejects_drift(self):
        source = "kind: Service\napiVersion: v1\nmetadata: {name: upstream}\nspec: {}\n"
        composed = runtime.compose_namespace(source, "free5gc-onprem")
        self.assertIn("namespace: free5gc-onprem", composed)
        self.assertEqual(composed, runtime.compose_namespace(composed, "free5gc-onprem"))
        with self.assertRaisesRegex(ValueError, "unexpected namespace"):
            runtime.compose_namespace(composed, "other")

    def test_route_selection_rejects_wrong_interface(self):
        expected = {"destination": "192.168.240.11", "interface": "mgmt0"}
        with self.assertRaisesRegex(ValueError, "wrong interface"):
            runtime.validate_route_lookup([{"dev": "eth1"}], expected)
        result = runtime.validate_route_lookup([{"dev": "mgmt0"}], expected)
        self.assertEqual(result["reachable"], "not_tested")
    def test_unsupported_context_never_calls_cluster(self):
        for context in ("kind-local", "docker-desktop", "arn:aws:eks:example", "minikube", "REPLACE_ME"):
            with self.subTest(context=context), patch.object(runtime, "run") as call:
                with self.assertRaises(ValueError):
                    runtime.preflight({"context": context})
                call.assert_not_called()

    def test_wrong_upstream_revision_rejected(self):
        with patch.object(runtime, "run", return_value="deadbeef"):
            with self.assertRaisesRegex(ValueError, "revision mismatch"):
                runtime.verify_upstream(Path("unused"))

    def test_modified_upstream_rejected(self):
        with patch.object(runtime, "run", side_effect=[runtime.LOCK["revision"], " M templates/smf.yaml"]):
            with self.assertRaisesRegex(ValueError, "modified"):
                runtime.verify_upstream(Path("unused"))

    def test_duplicate_render_resources_rejected(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            runtime.validate_render("kind: ConfigMap\nmetadata: {name: same}\n---\nkind: ConfigMap\nmetadata: {name: same}\n")

    def test_duplicate_yaml_key_rejected(self):
        with self.assertRaisesRegex(ValueError, "duplicate YAML key"):
            runtime.validate_render("kind: ConfigMap\nkind: Secret\nmetadata: {name: same}\n")

    def test_private_runtime_rejects_demo_storage_and_external_services(self):
        with self.assertRaisesRegex(ValueError, "demo PersistentVolume"):
            runtime.validate_render("kind: PersistentVolume\nmetadata: {name: free5gc-pv-mongo}\n")
        for service_type in ("NodePort", "LoadBalancer"):
            with self.assertRaisesRegex(ValueError, "externally exposed"):
                runtime.validate_render("kind: Service\nmetadata: {name: exposed}\nspec: {type: " + service_type + "}\n")

    def test_owned_configs_and_collector_sources_change_pod_template(self):
        image = runtime.LOCK['images']['upf']
        first = runtime.deployment('upf-embb', 'upf', image, [], {'value': 1})
        second = runtime.deployment('upf-embb', 'upf', image, [], {'value': 2})
        annotations = lambda dep: dep['spec']['template']['metadata']['annotations']
        self.assertNotEqual(annotations(first)['checksum/config'], annotations(second)['checksum/config'])
        runtime.add_upf_collector(first, 'embb', 'old-source')
        runtime.add_upf_collector(second, 'embb', 'new-source')
        self.assertNotEqual(annotations(first)['checksum/upf-collector'], annotations(second)['checksum/upf-collector'])

    def test_embedded_config_duplicate_key_rejected(self):
        with self.assertRaisesRegex(ValueError, "duplicate YAML key"):
            runtime.validate_render("kind: ConfigMap\nmetadata: {name: nf}\ndata:\n  nfcfg.yaml: |\n    configuration:\n      serviceNameList: []\n      serviceNameList: []\n")

    def test_all_pod_kinds_require_image_digests(self):
        # Check runs after required topology; use the real rendered artifact when available.
        rendered = Path("artifacts/onprem-kubeadm/runtime.yaml")
        if not rendered.exists():
            self.skipTest("render artifact unavailable")
        text = rendered.read_text(encoding="utf-8") + "\n---\napiVersion: v1\nkind: Pod\nmetadata: {name: bad-test-hook}\nspec:\n  containers:\n  - name: test\n    image: busybox\n"
        with self.assertRaisesRegex(ValueError, "image digest missing"):
            runtime.validate_render(text)


if __name__ == "__main__":
    unittest.main()
