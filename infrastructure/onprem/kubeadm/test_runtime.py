import unittest
import json
from copy import deepcopy
import tempfile
from pathlib import Path
from unittest.mock import patch

import runtime
import policy_callback

MONGO_INIT_VALUES = """initContainers:
  - name: install-tini
    image: debian:12-slim
    command: [sh, -c, apt-get]
    volumeMounts:
      - name: tini-volume
        mountPath: /tmp
extraVolumes:
  - name: tini-volume
    emptyDir: {}
"""


class PlatformTests(unittest.TestCase):
    def test_pcf_recovery_quarantine_is_explicit_and_preserves_fixed_identity(self):
        image = "docker.io/cityverse/pcf@sha256:" + "c" * 64
        self.assertIsNone(runtime.selected_pcf_recovery_image({}))
        self.assertEqual(runtime.selected_pcf_recovery_image({
            "pcfRecoveryQuarantine": {"enabled": True, "image": image}}), image)
        pcf = {"apiVersion": "apps/v1", "kind": "Deployment",
               "metadata": {"name": "free5gc-pcf", "labels": {
                   "nf": "pcf", "app.kubernetes.io/name": "free5gc-pcf"}},
               "spec": {"replicas": 1, "strategy": {"type": "RollingUpdate"},
                        "template": {"spec": {"containers": [{"name": "pcf", "image": "stock@sha256:" + "b" * 64,
                            "readinessProbe": {"exec": {"command": ["/bin/sh", "-ec", "test -f /proc/net/tcp"]}}}]}}}}
        other = {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "other"},
                 "spec": {"type": "ClusterIP", "ports": [{"port": 8080}]}}
        raw = runtime.yaml.safe_dump_all([pcf, other], sort_keys=False)
        default = runtime.compose_namespace(raw, "free5gc-onprem")
        self.assertEqual(default, runtime.compose_namespace(raw, "free5gc-onprem", pcf_recovery_image=None))
        candidate_text = runtime.compose_namespace(raw, "free5gc-onprem", pcf_recovery_image=image)
        baseline = list(runtime.yaml.safe_load_all(default))
        candidate = list(runtime.yaml.safe_load_all(candidate_text))
        self.assertEqual(candidate[1], baseline[1])
        base_pcf, new_pcf = baseline[0], candidate[0]
        base_container = base_pcf["spec"]["template"]["spec"]["containers"][0]
        container = new_pcf["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(container["image"], image)
        self.assertEqual(new_pcf["spec"]["strategy"], {"type": "Recreate"})
        self.assertIn({"name": "PCF_NF_INSTANCE_ID", "value": runtime.NF_INSTANCE_IDS["pcf"]}, container["env"])
        self.assertIn({"name": "CITYVERSE_PCF_RECOVERY_QUARANTINE", "value": "1"}, container["env"])
        self.assertIn({"name": "CITYVERSE_PCF_POD_UID", "valueFrom": {"fieldRef": {
            "apiVersion": "v1", "fieldPath": "metadata.uid"}}}, container["env"])
        command = container["readinessProbe"]["exec"]["command"]
        self.assertEqual(command[:2], ["/bin/sh", "-ec"])
        self.assertIn("http://127.0.0.1:8080/npcf-oam/v1/boot-receipt", command[2])
        self.assertIn("http://127.0.0.1:8080/npcf-oam/v1/recovery-current", command[2])
        reset = deepcopy(new_pcf)
        reset["spec"]["strategy"] = base_pcf["spec"]["strategy"]
        reset_container = reset["spec"]["template"]["spec"]["containers"][0]
        reset_container["image"] = base_container["image"]
        reset_container["readinessProbe"] = base_container["readinessProbe"]
        reset_container["env"] = base_container["env"]
        self.assertEqual(reset, base_pcf)
        self.assertEqual(candidate_text, runtime.compose_namespace(candidate_text,
                         "free5gc-onprem", pcf_recovery_image=image))

    def test_pcf_recovery_quarantine_rejects_ambiguous_or_unpinned_selection(self):
        image = "docker.io/cityverse/pcf@sha256:" + "c" * 64
        for setting in ({"enabled": False, "image": image}, {"enabled": True},
                        {"enabled": True, "image": "docker.io/cityverse/pcf:latest"},
                        {"enabled": True, "image": image, "other": 1}, None, True):
            with self.subTest(setting=setting), self.assertRaises(ValueError):
                runtime.selected_pcf_recovery_image({"pcfRecoveryQuarantine": setting})
        with self.assertRaisesRegex(ValueError, "exclusive"):
            runtime.selected_pcf_recovery_image({"pcfRecoveryQuarantine": {
                "enabled": True, "image": image}, "pcfBootReceipt": {"enabled": True, "image": image}})
        with self.assertRaisesRegex(ValueError, "exclusive"):
            runtime.compose_namespace("", "free5gc-onprem", pcf_boot_image=image,
                                      pcf_recovery_image=image)
        other = {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "other"},
                 "spec": {"ports": [{"port": 8080}]}}
        with self.assertRaisesRegex(ValueError, "exact singleton"):
            runtime.compose_namespace(runtime.yaml.safe_dump(other), "free5gc-onprem",
                                      pcf_recovery_image=image)

    def test_pcf_boot_receipt_opt_in_only_changes_pcf_image_env_and_readiness(self):
        image = "docker.io/cityverse/pcf@sha256:" + "a" * 64
        self.assertIsNone(runtime.selected_pcf_boot_image({}))
        self.assertEqual(runtime.selected_pcf_boot_image({
            "pcfBootReceipt": {"enabled": True, "image": image}}), image)
        pcf = {"apiVersion": "apps/v1", "kind": "Deployment",
               "metadata": {"name": "free5gc-pcf", "labels": {
                   "nf": "pcf", "app.kubernetes.io/name": "free5gc-pcf"}},
               "spec": {"replicas": 1, "strategy": {"type": "RollingUpdate"},
                        "template": {"spec": {"containers": [{"name": "pcf", "image": "stock@sha256:" + "b" * 64,
                            "readinessProbe": {"exec": {"command": ["/bin/sh", "-ec", "test -f /proc/net/tcp"]}}}]}}}}
        other = {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "other"},
                 "spec": {"type": "ClusterIP", "ports": [{"port": 8080}]}}
        text = runtime.yaml.safe_dump_all([pcf, other], sort_keys=False)
        baseline = list(runtime.yaml.safe_load_all(runtime.compose_namespace(text, "free5gc-onprem")))
        selected_text = runtime.compose_namespace(text, "free5gc-onprem", pcf_boot_image=image)
        selected = list(runtime.yaml.safe_load_all(selected_text))
        self.assertEqual(selected[1], baseline[1])
        base_pcf, candidate_pcf = baseline[0], selected[0]
        base_container = base_pcf["spec"]["template"]["spec"]["containers"][0]
        candidate_container = candidate_pcf["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(candidate_container["image"], image)
        self.assertIn({"name": "CITYVERSE_PCF_POD_UID", "valueFrom": {"fieldRef": {
            "apiVersion": "v1", "fieldPath": "metadata.uid"}}}, candidate_container["env"])
        probe = candidate_container["readinessProbe"]
        self.assertEqual(probe["exec"]["command"], ["/bin/sh", "-ec",
            "wget -q -O /dev/null http://127.0.0.1:8080/npcf-oam/v1/boot-receipt"])
        self.assertNotIn("httpGet", probe)
        reset = deepcopy(candidate_pcf)
        reset_container = reset["spec"]["template"]["spec"]["containers"][0]
        reset_container["image"] = base_container["image"]
        reset_container["readinessProbe"] = base_container["readinessProbe"]
        reset_container["env"] = base_container["env"]
        self.assertEqual(reset, base_pcf)
        self.assertEqual(selected_text,
                         runtime.compose_namespace(selected_text, "free5gc-onprem", pcf_boot_image=image))

    def test_pcf_boot_receipt_opt_in_rejects_ambiguous_selection(self):
        image = "docker.io/cityverse/pcf@sha256:" + "a" * 64
        for setting in ({"enabled": False, "image": image}, {"enabled": True},
                        {"enabled": True, "image": "docker.io/cityverse/pcf:latest"},
                        {"enabled": True, "image": image, "other": 1}, None, True):
            with self.subTest(setting=setting), self.assertRaises(ValueError):
                runtime.selected_pcf_boot_image({"pcfBootReceipt": setting})
        other = {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "other"},
                 "spec": {"ports": [{"port": 8080}]}}
        with self.assertRaisesRegex(ValueError, "exact singleton"):
            runtime.compose_namespace(runtime.yaml.safe_dump(other), "free5gc-onprem", pcf_boot_image=image)

    def test_free_ran_gnb_objects_match_pinned_parallel_benchmark_contract(self):
        import json
        inventory = {"release": "cityverse"}
        configmap, deployment, service = runtime.free_ran_gnb_objects(
            "embb", 1, 1, "000001", "172.22.31", inventory)
        config = json.loads(configmap["data"]["gnb.json"])["gnb"]
        self.assertEqual(config["gnbId"], "000351")
        self.assertEqual(config["ranN2Ip"], "172.22.2.31")
        self.assertEqual(config["ranN3Ip"], "172.22.31.31")
        self.assertEqual(config["snssai"], {"sst": "1", "sd": "000001"})
        self.assertEqual(config["api"], {"ip": "127.0.0.1", "port": 40104})
        pod = deployment["spec"]["template"]["spec"]
        gnb = pod["containers"][0]
        self.assertEqual(gnb["image"], runtime.FREE_RAN_UE_GNB_IMAGE)
        self.assertEqual(gnb["readinessProbe"]["tcpSocket"]["port"], 31413)
        self.assertEqual(gnb["securityContext"]["capabilities"],
                         {"drop": ["ALL"], "add": ["NET_ADMIN"]})
        self.assertEqual(pod["containers"][1]["name"], "gnb-evidence")
        self.assertIn("@sha256:", pod["containers"][1]["image"])
        networks = json.loads(deployment["spec"]["template"]["metadata"]["annotations"]
                              ["k8s.v1.cni.cncf.io/networks"])
        self.assertEqual([row["ips"] for row in networks],
                         [["172.22.2.31/24"], ["172.22.31.31/24"]])
        self.assertEqual([(p["name"], p["protocol"]) for p in service["spec"]["ports"]],
                         [("control", "TCP"), ("data", "UDP")])

    def test_free_ran_backend_renders_four_gnbs_without_ueransim(self):
        inventory = {"storageClass": "local", "release": "cityverse", "namespace": "free5gc-onprem",
                     "ranBackend": "free-ran-ue", "interfaces": {name: "eth1" for name in
                         ("n2", "n4", *[prefix + slice_name for slice_name, _, _ in runtime.SLICES
                                         for prefix in ("n3-", "n6-")])}}
        original = Path.read_text
        def upstream(path, *args, **kwargs):
            if "mongodb-15.6.0" in str(path):
                return MONGO_INIT_VALUES
            if "free5gc-amf/values.yaml" in path.as_posix():
                return "amf:\n  configuration:\n    configuration: '{}'"
            return original(path, *args, **kwargs)
        with patch.object(Path, "read_text", upstream):
            objects = runtime.build_values(Path("unused-upstream"), inventory)["runtimeObjects"]
        gnb = [item for item in objects if item["kind"] == "Deployment"
               and item["metadata"]["name"].startswith("gnb-")]
        self.assertEqual(len(gnb), 4)
        self.assertEqual({item["spec"]["template"]["spec"]["containers"][0]["image"]
                          for item in gnb}, {runtime.FREE_RAN_UE_GNB_IMAGE})
        self.assertFalse(any("/ueransim/" in str(item) for item in gnb))

    def test_embb_gnb_canary_image_is_explicit_immutable_and_slice_scoped(self):
        candidate = "docker.io/cityverse/free-ran-ue@sha256:" + "1" * 64
        inventory = {"release": "cityverse", "embbGnbCanaryImage": candidate}
        self.assertEqual(runtime.free_ran_gnb_objects(
            "embb", 1, 1, "000001", "172.22.31", inventory
        )[1]["spec"]["template"]["spec"]["containers"][0]["image"], candidate)
        self.assertEqual(runtime.free_ran_gnb_objects(
            "urllc", 2, 2, "000002", "172.22.32", inventory
        )[1]["spec"]["template"]["spec"]["containers"][0]["image"],
                         runtime.FREE_RAN_UE_GNB_IMAGE)
        for invalid in ("cityverse/free-ran-ue:latest", "docker.io/other/free-ran-ue@sha256:" + "1" * 64,
                        "docker.io/cityverse/free-ran-ue@sha256:123", "", None, 17):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "immutable"):
                runtime.selected_gnb_image("embb", {"embbGnbCanaryImage": invalid})

    def test_legacy_ran_backend_is_rejected_before_render(self):
        inventory = {"ranBackend": "ueransim"}
        with self.assertRaisesRegex(ValueError, "Only free-ran-ue"):
            runtime.build_values(Path("unused-upstream"), inventory)
        self.assertNotIn("ueransim", runtime.LOCK["images"])


    def test_lab_inventory_is_three_nodes_with_combined_control_plane_core(self):
        import json
        inventory = json.loads(Path(__file__).with_name("inventory.kvm-lab.json").read_text())
        self.assertEqual([(n["name"], n["role"]) for n in inventory["nodes"]],
                         [("cv5g-cp", "core"), ("cv5g-upf", "upf"), ("cv5g-ran", "ran")])
        self.assertEqual([n["name"] for n in inventory["nodes"] if n.get("controlPlane") is True],
                         ["cv5g-cp"])
        storage = runtime.yaml.safe_load_all(Path(__file__).with_name("lab-storage.yaml").read_text())
        pv = next(item for item in storage if item["kind"] == "PersistentVolume")
        terms = pv["spec"]["nodeAffinity"]["required"]["nodeSelectorTerms"]
        self.assertEqual(terms[0]["matchExpressions"][0]["values"], ["cv5g-cp"])

    def test_optional_amf_image_is_immutable_and_lab_inventory_selects_candidate(self):
        import json
        expected = 'docker.io/cityverse/amf@sha256:2cbb81d389c899b24690ba3f8de175a7a5f4e7160a163c6b109dfcbf1efaefd6'
        self.assertIsNone(runtime.selected_amf_image({}))
        self.assertEqual(runtime.selected_amf_image({'amfImage': expected}), expected)
        inventory = json.loads(Path(__file__).with_name('inventory.kvm-lab.json').read_text())
        self.assertEqual(runtime.selected_amf_image(inventory), expected)
        for image in (None, True, '', 'docker.io/cityverse/amf:latest', expected.upper(),
                      expected + '?tag=latest', expected.replace('cityverse', 'other')):
            with self.subTest(image=image), self.assertRaises(ValueError):
                runtime.selected_amf_image({'amfImage': image})

    def test_optional_ausf_image_is_immutable_and_selects_lab_candidate(self):
        import json
        expected = 'docker.io/cityverse/ausf@sha256:91e0a48f7ed5f8764533b892b552d372e7e7b987fc9d7c52749c64d1e5252777'
        self.assertIsNone(runtime.selected_ausf_image({}))
        inventory = json.loads(Path(__file__).with_name('inventory.kvm-lab.json').read_text())
        self.assertEqual(runtime.selected_ausf_image(inventory), expected)
        for image in (None, True, '', 'docker.io/cityverse/ausf:latest', expected.upper(),
                      expected + '?tag=latest', expected.replace('cityverse', 'other')):
            with self.subTest(image=image), self.assertRaises(ValueError):
                runtime.selected_ausf_image({'ausfImage': image})

    def test_ausf_composition_changes_only_exact_ausf_deployment(self):
        import copy
        image = 'docker.io/cityverse/ausf@sha256:' + 'a' * 64
        ausf = {'apiVersion': 'apps/v1', 'kind': 'Deployment',
                'metadata': {'name': 'ausf', 'labels': {'app.kubernetes.io/name': 'free5gc-ausf', 'nf': 'ausf'}},
                'spec': {'template': {'spec': {'containers': [{'name': 'ausf', 'image': 'old'}]}}}}
        other = copy.deepcopy(ausf)
        other['metadata'] = {'name': 'other', 'labels': {'app.kubernetes.io/name': 'other', 'nf': 'ausf'}}
        serialized = runtime.yaml.safe_dump_all([ausf, other])
        selected = list(runtime.yaml.safe_load_all(runtime.compose_namespace(serialized, 'test', ausf_image=image)))
        self.assertEqual(selected[0]['spec']['template']['spec']['containers'][0]['image'], image)
        self.assertEqual(selected[1]['spec']['template']['spec']['containers'][0]['image'], 'old')
        with self.assertRaisesRegex(ValueError, 'singleton Deployment'):
            runtime.compose_namespace(runtime.yaml.safe_dump_all([other]), 'test', ausf_image=image)

    def test_optional_udm_image_is_immutable_and_selects_exact_deployment(self):
        import copy
        import json
        expected = 'docker.io/cityverse/udm@sha256:c46ec013fb286c7ff61ed59998b0fda06a5a148cce34d9e5105732a98b77a810'
        self.assertIsNone(runtime.selected_udm_image({}))
        inventory = json.loads(Path(__file__).with_name('inventory.kvm-lab.json').read_text())
        self.assertEqual(runtime.selected_udm_image(inventory), expected)
        for image in (None, True, '', 'docker.io/cityverse/udm:latest', expected.upper(),
                      expected.replace('cityverse', 'other')):
            with self.subTest(image=image), self.assertRaises(ValueError):
                runtime.selected_udm_image({'udmImage': image})
        udm = {'apiVersion': 'apps/v1', 'kind': 'Deployment',
               'metadata': {'name': 'udm', 'labels': {'app.kubernetes.io/name': 'free5gc-udm', 'nf': 'udm'}},
               'spec': {'template': {'spec': {'containers': [{'name': 'udm', 'image': 'old'}]}}}}
        other = copy.deepcopy(udm)
        other['metadata'] = {'name': 'other', 'labels': {'app.kubernetes.io/name': 'other', 'nf': 'udm'}}
        serialized = runtime.yaml.safe_dump_all([udm, other])
        selected = list(runtime.yaml.safe_load_all(runtime.compose_namespace(serialized, 'test', udm_image=expected)))
        self.assertEqual(selected[0]['spec']['template']['spec']['containers'][0]['image'], expected)
        self.assertEqual(selected[1]['spec']['template']['spec']['containers'][0]['image'], 'old')
        with self.assertRaisesRegex(ValueError, 'singleton Deployment'):
            runtime.compose_namespace(runtime.yaml.safe_dump_all([other]), 'test', udm_image=expected)

    def test_persistent_amf_selection_changes_only_exact_amf_image_and_strategy(self):
        import copy
        image = 'docker.io/cityverse/amf@sha256:' + 'a' * 64
        amf = {'apiVersion': 'apps/v1', 'kind': 'Deployment',
               'metadata': {'name': 'amf', 'labels': {'app.kubernetes.io/name': 'free5gc-amf', 'nf': 'amf'}},
               'spec': {'replicas': 1, 'strategy': {'type': 'RollingUpdate'},
                        'template': {'spec': {'containers': [{'name': 'amf', 'image': 'old'},
                                                             {'name': 'sidecar', 'image': 'unchanged'}]}}}}
        other = copy.deepcopy(amf)
        other['metadata'] = {'name': 'other', 'labels': {'app.kubernetes.io/name': 'other', 'nf': 'smf'}}
        serialized = runtime.yaml.safe_dump_all([amf, other])
        baseline = list(runtime.yaml.safe_load_all(runtime.compose_namespace(serialized, 'test')))
        selected = list(runtime.yaml.safe_load_all(runtime.compose_namespace(serialized, 'test', image)))
        baseline[0]['spec']['template']['spec']['containers'][0]['image'] = image
        self.assertEqual(selected, baseline)
        self.assertEqual(selected[0]['spec']['strategy'], {'type': 'Recreate'})
        for documents in ([other], [amf, copy.deepcopy(amf)]):
            with self.subTest(documents=len(documents)), self.assertRaises(ValueError):
                runtime.compose_namespace(runtime.yaml.safe_dump_all(documents), 'test', image)
        for replicas in (True, 1.0, 0, 2):
            invalid = copy.deepcopy(amf); invalid['spec']['replicas'] = replicas
            with self.subTest(replicas=replicas), self.assertRaises(ValueError):
                runtime.compose_namespace(runtime.yaml.safe_dump(invalid), 'test', image)
        for containers in ([{'name': 'other', 'image': 'old'}],
                           [{'name': 'amf', 'image': 'old'}, {'name': 'amf', 'image': 'old'}]):
            invalid = copy.deepcopy(amf); invalid['spec']['template']['spec']['containers'] = containers
            with self.subTest(containers=containers), self.assertRaises(ValueError):
                runtime.compose_namespace(runtime.yaml.safe_dump(invalid), 'test', image)

    def test_amf_composition_recreates_only_fixed_address_singleton(self):
        import copy
        amf = {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "cityverse-free5gc-amf-amf",
               "labels": {"app.kubernetes.io/name": "free5gc-amf", "nf": "amf"}},
               "spec": {"replicas": 1, "strategy": {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": "25%"}},
                        "template": {"spec": {"containers": [{"name": "amf", "image": "unchanged"}]}}}}
        other = copy.deepcopy(amf)
        other["metadata"] = {"name": "other", "labels": {"app.kubernetes.io/name": "other", "nf": "smf"}}
        actual = list(runtime.yaml.safe_load_all(runtime.compose_namespace(runtime.yaml.safe_dump_all([amf, other]), "test")))
        expected = copy.deepcopy(amf); expected["metadata"]["namespace"] = "test"; expected["spec"]["strategy"] = {"type": "Recreate"}
        expected["spec"]["template"]["spec"]["containers"][0]["env"] = [{"name": "AMF_NF_INSTANCE_ID", "value": runtime.NF_INSTANCE_IDS["amf"]}]
        source = runtime.source_configmap("cityverse-ran-evidence-source", ["onprem/api/evidence_endpoint.py"])
        runtime.attach_ran_evidence(expected, "amf", runtime.digest(json.dumps(source["data"], sort_keys=True)))
        other["metadata"]["namespace"] = "test"
        self.assertEqual(actual, [expected, other])
        amf["spec"]["replicas"] = 2
        with self.assertRaisesRegex(ValueError, "one replica"):
            runtime.compose_namespace(runtime.yaml.safe_dump(amf), "test")

    def test_smf_pfcp_recovery_intervals_are_explicit_positive_durations(self):
        inventory = {"storageClass": "local", "release": "cityverse", "namespace": "free5gc-onprem",
                     "smfInventoryImage": "docker.io/cityverse/free5gc-smf@sha256:" + "a" * 64,
                     "interfaces": {name: "eth1" for name in
                                    ("n2", "n4", *[prefix + name for name, _, _ in runtime.SLICES
                                                   for prefix in ("n3-", "n6-")])}}
        def upstream(path, *args, **kwargs):
            if "mongodb-15.6.0" in str(path):
                return MONGO_INIT_VALUES
            if "free5gc-amf/values.yaml" in path.as_posix():
                return "amf:\n  configuration:\n    configuration: '{}'"
            return original(path, *args, **kwargs)
        original = Path.read_text
        with patch.object(Path, "read_text", upstream):
            objects = runtime.build_values(Path("unused-upstream"), inventory)["runtimeObjects"]
        cm = next(d for d in objects if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "smf-config")
        config = runtime.yaml.load(cm["data"]["smfcfg.yaml"], Loader=runtime.UniqueLoader)
        self.assertEqual(config["configuration"]["pfcp"], {
            "nodeID": "172.22.4.10", "listenAddr": "172.22.4.10", "externalAddr": "172.22.4.10",
            "heartbeatInterval": "5s", "assocFailRetryInterval": "5s", "assocFailAlertInterval": "5m"})
        runtime.validate_smf_topology(config)
        dep = next(d for d in objects if d["kind"] == "Deployment" and d["metadata"]["name"] == "smf")
        self.assertEqual(dep["spec"]["template"]["metadata"]["annotations"]["checksum/config"], runtime.digest(runtime.yaml.safe_dump(config)))
        container = dep["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(container["image"], inventory["smfInventoryImage"])
        token = next(item for item in container["env"] if item["name"] == "CITYVERSE_SMF_INVENTORY_TOKEN")
        self.assertEqual(token, {"name": "CITYVERSE_SMF_INVENTORY_TOKEN", "valueFrom": {
            "secretKeyRef": {"name": "cityverse-smf-inventory", "key": "token"}}})

    def test_authoritative_smf_image_is_digest_pinned_and_secret_referenced(self):
        image = "docker.io/cityverse/free5gc-smf@sha256:" + "a" * 64
        self.assertIsNone(runtime.selected_smf_inventory_image({}))
        self.assertEqual(runtime.selected_smf_inventory_image({"smfInventoryImage": image}), image)
        for invalid in ("cityverse/free5gc-smf:latest", "sha256:" + "a" * 64,
                        image.upper(), image.replace("cityverse", "other")):
            with self.subTest(image=invalid), self.assertRaises(ValueError):
                runtime.selected_smf_inventory_image({"smfInventoryImage": invalid})

    def test_group_qer_opt_in_is_supi_only_and_secret_required(self):
        image = "docker.io/cityverse/free5gc-smf@sha256:" + "a" * 64
        inventory = {"storageClass": "local", "release": "cityverse", "namespace": "free5gc-onprem",
                     "interfaces": {name: "eth1" for name in
                                    ("n2", "n4", *[prefix + name for name, _, _ in runtime.SLICES
                                                   for prefix in ("n3-", "n6-")])}}
        original = Path.read_text
        def upstream(path, *args, **kwargs):
            if "mongodb-15.6.0" in str(path):
                return MONGO_INIT_VALUES
            if "free5gc-amf/values.yaml" in path.as_posix():
                return "amf:\n  configuration:\n    configuration: '{}'"
            return original(path, *args, **kwargs)
        with patch.object(Path, "read_text", upstream):
            baseline = runtime.build_values(Path("unused-upstream"), inventory)["runtimeObjects"]
            inventory["smfGroupQer"] = {"enabled": True, "image": image}
            enabled = runtime.build_values(Path("unused-upstream"), inventory)["runtimeObjects"]
        get_smf = lambda objects: next(d for d in objects if d["kind"] == "Deployment" and d["metadata"]["name"] == "smf")
        base_smf, qer_smf = get_smf(baseline), get_smf(enabled)
        base_pod, qer_pod = (d["spec"]["template"]["spec"] for d in (base_smf, qer_smf))
        self.assertNotIn("qer-actuator-token", str(base_pod))
        self.assertNotIn("SMF_QER_ACTUATOR_SUPI_ONLY", str(base_pod))
        self.assertNotIn("fsGroup", base_pod.get("securityContext", {}))
        self.assertEqual(qer_pod["securityContext"]["fsGroup"], 65532)
        self.assertEqual(qer_pod["containers"][0]["image"], image)
        env = {e["name"]: e["value"] for e in qer_pod["containers"][0]["env"]}
        self.assertEqual(env["SMF_QER_ACTUATOR_SUPI_ONLY"], "true")
        self.assertEqual(env["SMF_QER_ACTUATOR_TOKEN_FILE"], "/var/run/secrets/5gcityverse/qer-actuator/token")
        self.assertIn({"name": "qer-actuator-token", "mountPath": "/var/run/secrets/5gcityverse/qer-actuator", "readOnly": True},
                      qer_pod["containers"][0]["volumeMounts"])
        volume = next(v["secret"] for v in qer_pod["volumes"] if v["name"] == "qer-actuator-token")
        self.assertEqual(volume, {"secretName": "smf-qer-actuator-token", "optional": False,
                                  "defaultMode": 288, "items": [{"key": "token", "path": "token"}]})
        self.assertEqual(qer_smf["spec"]["template"]["spec"]["containers"][0]["readinessProbe"],
                         base_smf["spec"]["template"]["spec"]["containers"][0]["readinessProbe"])
        self.assertEqual(next(d for d in enabled if d["kind"] == "Service" and d["metadata"]["name"] == "smf")["spec"]["ports"],
                         [{"name": "sbi", "port": 8000, "targetPort": 8000}])

    def test_group_qer_opt_in_rejects_ambiguous_or_mutable_images(self):
        image = "docker.io/cityverse/free5gc-smf@sha256:" + "a" * 64
        self.assertIsNone(runtime.selected_smf_group_qer_image({}))
        self.assertEqual(runtime.selected_smf_group_qer_image({"smfGroupQer": {"enabled": True, "image": image}}), image)
        for setting in ({"enabled": False, "image": image}, {"enabled": True},
                        {"enabled": True, "image": "docker.io/cityverse/free5gc-smf:latest"},
                        {"enabled": True, "image": image, "secretName": "other"}, True, None):
            with self.subTest(setting=setting), self.assertRaises(ValueError):
                runtime.selected_smf_group_qer_image({"smfGroupQer": setting})
        with self.assertRaisesRegex(ValueError, "must equal"):
            runtime.selected_smf_group_qer_image({"smfInventoryImage": "docker.io/cityverse/free5gc-smf@sha256:" + "b" * 64,
                                                   "smfGroupQer": {"enabled": True, "image": image}})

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
        self.assertIn("backend.onprem.api.policy_callback_asgi", pod["containers"][0]["command"])
        self.assertEqual(set(docs["ConfigMap"]["data"]), {"onprem__policy__policy_callback.py", "onprem__api__policy_callback_asgi.py"})
        self.assertEqual(len(docs["Deployment"]["spec"]["template"]["metadata"]["annotations"]["checksum/callback-source"]), 64)
        self.assertEqual(pod["nodeSelector"], {"kubernetes.io/hostname": "cv5g-cp"})
        terms = docs["PersistentVolume"]["spec"]["nodeAffinity"]["required"]["nodeSelectorTerms"]
        self.assertEqual(terms[0]["matchExpressions"][0]["values"], ["cv5g-cp"])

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

    def test_nf_identity_is_stable_uuid4_and_injected_once(self):
        import uuid
        for nf, value in runtime.NF_INSTANCE_IDS.items():
            self.assertEqual(uuid.UUID(value).version, 4, nf)
        deployment = {'apiVersion': 'apps/v1', 'kind': 'Deployment',
                      'metadata': {'name': 'ausf', 'labels': {'nf': 'ausf', 'app.kubernetes.io/name': 'free5gc-ausf'}},
                      'spec': {'replicas': 1, 'template': {'spec': {'containers': [{'name': 'ausf'}]}}}}
        result = next(runtime.yaml.safe_load_all(runtime.compose_namespace(
            runtime.yaml.safe_dump(deployment), 'free5gc-onprem')))
        self.assertEqual(result['spec']['template']['spec']['containers'][0]['env'], [{
            'name': 'AUSF_NF_INSTANCE_ID', 'value': runtime.NF_INSTANCE_IDS['ausf']}])
        self.assertEqual(runtime.compose_namespace(runtime.yaml.safe_dump(result), 'free5gc-onprem'),
                         runtime.compose_namespace(runtime.compose_namespace(runtime.yaml.safe_dump(result), 'free5gc-onprem'), 'free5gc-onprem'))
        result['spec']['template']['spec']['containers'][0]['env'][0]['value'] = 'aaaaaaaa-aaaa-4aaa-8aaa-000000000001'
        with self.assertRaisesRegex(ValueError, 'conflicting'):
            runtime.compose_namespace(runtime.yaml.safe_dump(result), 'free5gc-onprem')

    def test_reconciliation_dry_run_separates_stale_from_current(self):
        profiles = {}
        for nf, current_id in runtime.expected_nf_instance_ids().items():
            base = {'nfInstanceId': current_id, 'nfType': nf, 'nfStatus': 'REGISTERED',
                    'ipv4Addresses': ['10.0.0.' + str(len(profiles) + 1)]}
            stale = {**base, 'nfInstanceId': 'aaaaaaaa-aaaa-4aaa-8aaa-' + str(len(profiles) + 1).zfill(12)}
            profiles[nf] = {'nfInstances': [stale, base]}
        plan = runtime.plan_nf_reconciliation(profiles)
        self.assertEqual(plan['mode'], 'dry-run')
        self.assertFalse(plan['deletionAllowed'])
        self.assertEqual(plan['activeSessionSafety'], 'not_proven')
        self.assertNotEqual(plan['staleCandidates']['AMF'][0], plan['current']['AMF'])

    def test_reconciliation_fails_closed_on_missing_current_or_endpoint_drift(self):
        profiles = {nf: {'nfInstances': [{
            'nfInstanceId': current_id, 'nfType': nf, 'nfStatus': 'REGISTERED',
            'ipv4Addresses': ['10.0.0.1']}]} for nf, current_id in runtime.expected_nf_instance_ids().items()}
        profiles['PCF']['nfInstances'][0]['nfInstanceId'] = 'aaaaaaaa-aaaa-4aaa-8aaa-000000000001'
        with self.assertRaisesRegex(ValueError, 'stable current'):
            runtime.plan_nf_reconciliation(profiles)
        profiles['PCF']['nfInstances'][0]['nfInstanceId'] = runtime.expected_nf_instance_ids()['PCF']
        profiles['PCF']['nfInstances'].append({'nfInstanceId': 'aaaaaaaa-aaaa-4aaa-8aaa-000000000002',
                                               'nfType': 'PCF', 'nfStatus': 'REGISTERED',
                                               'ipv4Addresses': ['10.0.0.2']})
        with self.assertRaisesRegex(ValueError, 'ambiguous stale'):
            runtime.plan_nf_reconciliation(profiles)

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

    def test_upf_bootstrap_replays_without_duplicate_network_rules(self):
        command = runtime.upf_bootstrap_command('10.103.0.0/21', '172.22.63')
        self.assertEqual(command[:2], ['/bin/sh', '-ec'])
        script = command[2]
        self.assertIn('iptables -C FORWARD -j ACCEPT', script)
        self.assertIn('iptables -t nat -C POSTROUTING -s 10.103.0.0/21 -o n6', script)
        self.assertIn("grep -Fq 'from 10.103.0.0/21 lookup 1200'", script)
        self.assertIn('ip route replace 172.22.63.0/24 dev n6 table 1200', script)
        self.assertIn('ip route replace default via 172.22.63.1 dev n6 table 1200', script)
        self.assertNotIn('ip route add', script)
        self.assertNotIn('|| true', script)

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

    def test_preflight_requires_explicit_ssh_identity_and_host_key_before_cluster_access(self):
        with tempfile.TemporaryDirectory() as directory:
            kubeconfig = Path(directory) / "kubeconfig"
            identity = Path(directory) / "id_ed25519"
            kubeconfig.write_text("test", encoding="utf-8")
            identity.write_text("test", encoding="utf-8")
            with patch.object(runtime, "run") as call:
                with self.assertRaisesRegex(ValueError, "--ssh-identity"):
                    runtime.preflight({"context": "cityverse-kubeadm-lab"}, kubeconfig)
                with self.assertRaisesRegex(ValueError, "--ssh-known-hosts"):
                    runtime.preflight({"context": "cityverse-kubeadm-lab"}, kubeconfig, ssh_identity=identity)
                call.assert_not_called()

    def test_preflight_ssh_uses_only_explicit_identity_and_host_keys(self):
        class PrivateKey:
            name = "/dev/shm/test-preflight-key"

            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

            def write(self, content):
                self.content = content

            def flush(self):
                pass

        with tempfile.TemporaryDirectory() as directory:
            identity = Path(directory) / "identity"
            known_hosts = Path(directory) / "known_hosts"
            identity.write_bytes(b"test-key")
            known_hosts.write_text("host-key", encoding="utf-8")
            private_key = PrivateKey()
            with patch.object(runtime.tempfile, "NamedTemporaryFile", return_value=private_key), patch.object(runtime, "run", return_value="ok") as call:
                self.assertEqual(runtime.preflight_ssh("ubuntu@192.168.240.11", "true", identity, known_hosts), "ok")
            args = call.call_args.args
            self.assertEqual(args[:5], ("ssh", "-F", "none", "-i", private_key.name))
            options = [args[i + 1] for i, arg in enumerate(args[:-1]) if arg == "-o"]
            self.assertIn("IdentitiesOnly=yes", options)
            self.assertIn("IdentityAgent=none", options)
            self.assertIn("GlobalKnownHostsFile=/dev/null", options)
            self.assertIn("UserKnownHostsFile=" + str(known_hosts), options)
            self.assertIn("StrictHostKeyChecking=yes", options)
            self.assertIn("UpdateHostKeys=no", options)
            self.assertEqual(private_key.content, b"test-key")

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
