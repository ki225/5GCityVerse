"""Offline configuration regression checks; optional Helm integration checks."""

import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/render-cluster-config.py"
SPEC = importlib.util.spec_from_file_location("cluster_config", SCRIPT)
config = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(config)
SMF = ("registry.example.org/lab/smf", "a" * 64)
RAN = ("registry.example.org/lab/ueransim", "b" * 64)


class ClusterConfigTests(unittest.TestCase):
    def test_eks_preserves_existing_values_and_slice_routing(self):
        values, services = config.build_config("eks")
        self.assertEqual(values["ueransim-values.yaml"], config.platform_values("eks", "ueransim"))
        base = config.platform_values("eks", "free5gc")
        self.assertEqual(values["free5gc-values.yaml"]["free5gc-amf"], base["free5gc-amf"])
        for name in config.SLICES:
            self.assertEqual(values[f"upf-{name}-values.yaml"]["upf"]["nodeSelector"], {"plane": "user-plane"})
        self.assertEqual([s["spec"]["type"] for s in services if s["kind"] == "Service"], ["LoadBalancer"] * 2)

    def test_k8s_retains_5g_settings_without_aws_scheduling(self):
        eks, _ = config.build_config("eks", SMF, RAN)
        values, services = config.build_config("k8s", SMF, RAN)
        core = values["free5gc-values.yaml"]
        self.assertFalse(core["deployUpf"])
        self.assertEqual(core["global"]["amf"]["service"]["ngap"]["clusterIP"], "None")
        eks_amf = eks["free5gc-values.yaml"]["global"]["amf"]
        self.assertNotIn("clusterIP", eks_amf.get("service", {}).get("ngap", {}))
        upf_services = core["free5gc-smf"]["smf"]["configuration"]["upfServiceNames"]
        self.assertEqual(upf_services, [
            "upf-embb-free5gc-upf-upf-embb-service",
            "upf-urllc-free5gc-upf-upf-urllc-service",
            "upf-mmtc-free5gc-upf-upf-mmtc-service",
            "upf-v2x-free5gc-upf-upf-v2x-service",
        ])
        self.assertNotIn("upfServiceNames", eks["free5gc-values.yaml"]["free5gc-smf"]["smf"]["configuration"])
        self.assertEqual(core["mongodb"]["persistence"], {
            "enabled": True,
            "storageClass": "standard",
            "size": "8Gi",
        })
        for component in ("amf", "smf", "webui"):
            workload = core[f"free5gc-{component}"][component]
            self.assertIsNone(workload["affinity"])
        for component in ("amf", "nssf"):
            self.assertEqual(core[f"free5gc-{component}"][component].get("configuration"),
                             eks["free5gc-values.yaml"][f"free5gc-{component}"][component].get("configuration"))
        onprem_smf = dict(core["free5gc-smf"]["smf"]["configuration"])
        onprem_smf.pop("upfServiceNames")
        self.assertEqual(onprem_smf,
                         eks["free5gc-values.yaml"]["free5gc-smf"]["smf"]["configuration"])
        for name in config.SLICES:
            upf = values[f"upf-{name}-values.yaml"]["upf"]
            self.assertEqual(upf["configuration"], eks[f"upf-{name}-values.yaml"]["upf"]["configuration"])
            self.assertEqual(upf["nodeSelector"]["5gcityverse.io/gtp5g"], "true")
            self.assertNotIn("plane", upf["nodeSelector"])
        self.assertEqual([s["spec"]["type"] for s in services if s["kind"] == "Service"], ["ClusterIP"] * 2)
        serialized = yaml.safe_dump([values, services])
        self.assertNotIn("amazonaws.com", serialized)
        self.assertNotIn("aws-load-balancer", serialized)
        self.assertNotIn("10.60.", serialized)

    def test_images_use_chart_specific_digest_syntax(self):
        values, _ = config.build_config("k8s", SMF, RAN)
        self.assertEqual(values["free5gc-values.yaml"]["free5gc-smf"]["smf"]["image"],
                         {"name": SMF[0], "tag": "", "digest": SMF[1]})
        for component in ("gnb", "ue"):
            image = values["ueransim-values.yaml"][component]["image"]
            self.assertEqual(f'{image["name"]}:{image["tag"]}', f'{RAN[0]}@sha256:{RAN[1]}')

    def test_onprem_aliases_are_identical(self):
        expected = config.build_config("onprem", SMF, RAN)
        for alias in ("k8s", "on-prem"):
            self.assertEqual(config.build_config(alias, SMF, RAN), expected)

    def test_base_has_no_aws_dependencies(self):
        for path in (ROOT / "k8s/base").rglob("*.yaml"):
            text = path.read_text(encoding="utf-8")
            for forbidden in ("amazonaws.com", "aws-load-balancer", "10.60.", "plane: user-plane"):
                self.assertNotIn(forbidden, text, str(path))

    def test_assets_resolve_images_and_node_scheduling(self):
        for path in (ROOT / "k8s/base").rglob("*.yaml"):
            relative = path.relative_to(ROOT / "k8s/base").as_posix()
            if not relative.startswith(("observability/", "scenarios/", "ueransim/ue-config/")):
                continue
            for platform in ("eks", "onprem"):
                docs = config.build_asset(platform, relative, RAN)
                text = yaml.safe_dump(docs)
                self.assertNotIn("configure-before-use", text)
                if platform == "onprem":
                    self.assertNotIn("amazonaws.com", text)
                    self.assertNotIn("plane: user-plane", text)
                if relative.startswith("scenarios/deployments/"):
                    self.assertIn(f"{RAN[0]}@sha256:{RAN[1]}", text)
        with self.assertRaises(ValueError):
            config.build_asset("onprem", "scenarios/deployments/ueransim-iot.yaml")
        with self.assertRaises(ValueError):
            config.build_asset("eks", "../overlays/eks/free5gc-values.yaml")

    def test_asset_cli_and_full_bundle(self):
        result = self.run_cli("--platform", "onprem", "--asset", "observability/gtp5g-metrics-exporter.yaml")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(list(yaml.safe_load_all(result.stdout)))
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "bundle"
            result = self.run_cli("--platform", "on-prem", "--include-assets", "--output", str(output),
                                  "--smf-image", f"{SMF[0]}@sha256:{SMF[1]}",
                                  "--ueransim-image", f"{RAN[0]}@sha256:{RAN[1]}")
            self.assertEqual(result.returncode, 0, result.stderr)
            import json
            metadata = json.loads((output / "config.json").read_text())
            self.assertEqual(metadata["platform"], "onprem")
            self.assertEqual(len(list((output / "assets").rglob("*.yaml"))), 17)

    def test_missing_k8s_images_fails_before_writing(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            result = self.run_cli("--platform", "k8s", "--output", str(output))
            self.assertEqual(result.returncode, 2)
            self.assertIn("requires --smf-image", result.stderr)
            self.assertFalse(output.exists())

    def test_invalid_platform_and_image_are_rejected(self):
        for arguments in (("--platform", "aks"),
                          ("--platform", "k8s", "--smf-image", "repo:latest"),
                          ("--platform", "k8s", "--smf-image", "repo:tag@sha256:" + "a" * 64)):
            result = self.run_cli(*arguments, "--output", "unused")
            self.assertEqual(result.returncode, 2)

    def test_cli_output_roundtrip_and_existing_directory_protection(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "config with spaces"
            args = ("--platform", "k8s", "--output", str(output),
                    "--smf-image", f"{SMF[0]}@sha256:{SMF[1]}",
                    "--ueransim-image", f"{RAN[0]}@sha256:{RAN[1]}")
            result = self.run_cli(*args)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(len(list(output.iterdir())), 8)
            expected, _ = config.build_config("k8s", SMF, RAN)
            for name, value in expected.items():
                self.assertEqual(yaml.safe_load((output / name).read_text()), value)
            snapshot = {p.name: p.read_bytes() for p in output.iterdir()}
            self.assertEqual(self.run_cli(*args).returncode, 2)
            self.assertEqual({p.name: p.read_bytes() for p in output.iterdir()}, snapshot)

    @staticmethod
    def run_cli(*args):
        return subprocess.run([sys.executable, "-X", "utf8", str(SCRIPT), *args], capture_output=True,
                              text=True, encoding="utf-8", timeout=20)

    @unittest.skipUnless(os.environ.get("CLUSTER_CONFIG_HELM_DIR") and shutil.which("helm"),
                         "Set CLUSTER_CONFIG_HELM_DIR to the prepared pinned chart checkout")
    def test_helm_renders_both_platforms(self):
        charts = Path(os.environ["CLUSTER_CONFIG_HELM_DIR"]) / "charts"
        with tempfile.TemporaryDirectory() as directory:
            for platform in ("eks", "onprem"):
                values, services = config.build_config(platform, SMF, RAN)
                resources = list(services)
                for filename, value in values.items():
                    if filename.startswith("upf-"):
                        release = filename.removesuffix("-values.yaml")
                        chart = charts / "free5gc/charts/free5gc-upf"
                    else:
                        is_core = filename == "free5gc-values.yaml"
                        release = "free5gc" if is_core else "ueransim-city"
                        chart = charts / ("free5gc" if is_core else "ueransim")
                    path = Path(directory) / filename
                    path.write_text(yaml.safe_dump(value), encoding="utf-8")
                    result = subprocess.run(["helm", "template", release, str(chart),
                                             "-n", "free5gc", "-f", str(path)],
                                            capture_output=True, text=True, encoding="utf-8", timeout=60)
                    self.assertEqual(result.returncode, 0, f"{platform}/{filename}: {result.stderr}")
                    resources.extend(r for r in yaml.safe_load_all(result.stdout) if r)
                if platform == "onprem":
                    text = yaml.safe_dump(resources)
                    self.assertNotIn("amazonaws.com", text)
                    self.assertNotIn("aws-load-balancer", text)
                    self.assertNotIn("10.60.", text)
                    for resource in resources:
                        if resource["kind"] == "Service":
                            self.assertNotEqual(resource["spec"]["type"], "LoadBalancer")
                            if resource["spec"]["type"] == "ClusterIP":
                                for port in resource["spec"]["ports"]:
                                    self.assertIn(port.get("nodePort"), (None, 0))
                        if resource["kind"] == "Deployment":
                            spec = resource["spec"]["template"]["spec"]
                            self.assertNotIn("plane", spec.get("nodeSelector") or {})
                ngap = next(resource for resource in resources
                            if resource["kind"] == "Service" and
                            resource["metadata"]["name"] == "free5gc-free5gc-amf-amf-n2")
                if platform == "onprem":
                    self.assertEqual(ngap["spec"]["clusterIP"], "None")
                else:
                    self.assertNotIn("clusterIP", ngap["spec"])
                smf_config = next(resource for resource in resources
                                  if resource["kind"] == "ConfigMap" and
                                  resource["metadata"]["name"] == "free5gc-free5gc-smf-configmap")
                wrapper = smf_config["data"]["wrapper.sh"]
                if platform == "onprem":
                    self.assertNotIn("free5gc-free5gc-upf-upf-service", wrapper)
                    for service in config.build_config("onprem", SMF, RAN)[0]["free5gc-values.yaml"]["free5gc-smf"]["smf"]["configuration"]["upfServiceNames"]:
                        self.assertIn(service, wrapper)
                images = [container["image"] for r in resources if r["kind"] == "Deployment"
                          for container in r["spec"]["template"]["spec"]["containers"]]
                self.assertIn(f"{SMF[0]}@sha256:{SMF[1]}", images)
                self.assertIn(f"{RAN[0]}@sha256:{RAN[1]}", images)
                print(f"Helm {platform}: {len(resources)} resources rendered")


if __name__ == "__main__":
    unittest.main()
