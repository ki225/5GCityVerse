import json
import subprocess
import unittest
from unittest.mock import Mock, patch

from backend.onprem.operations.validation.network_lifecycle_receipts import LifecycleReceiptError, collect_network_lifecycle_receipts


class NetworkLifecycleReceiptTests(unittest.TestCase):
    identity = {"supi": "imsi-208930000000001", "pduSessionId": "10",
                "ueIp": "10.60.0.1", "tun": "uesimtun0", "pfcpSeid": "77"}
    environment = {
        "CITYVERSE_NATIVE_SESSION_GENERATION": "12",
        "CITYVERSE_ONPREM_UE_STATE_FILE": "/evidence/ledger.json",
        "CITYVERSE_ONPREM_AMF_OAM_URL": "http://amf/status",
        "CITYVERSE_ONPREM_SMF_OAM_URL": "http://smf/status",
        "CITYVERSE_ONPREM_UPF_EVIDENCE_URLS": '{"embb":"http://upf/status"}',
        "CITYVERSE_OWNED_RESOURCE_REGISTRY": "/evidence/owned.json",
    }

    def native(self, **change):
        value = {"schemaVersion": "cityverse.native-session-readback/v1",
                 "runId": "run-1", "epoch": "epoch-1",
                 "generation": 12,
                 "amf": {"supi": self.identity["supi"], "pduSessionId": "10",
                         "state": "registered"},
                 "smf": {"supi": self.identity["supi"], "pduSessionId": "10",
                         "state": "active"},
                 "upf": {"supi": self.identity["supi"], "pduSessionId": "10",
                         "state": "active", "ueIp": "10.60.0.1", "tun": "uesimtun0"},
                 "ue": {"supi": self.identity["supi"], "ueIp": "10.60.0.1",
                        "tun": "uesimtun0", "podUid": "uid-1"},
                 "native": {"upf": "upf-embb", "pfcpSeid": "77",
                            "sourceEpochs": {"embb": "boot-1"},
                            "sourceTimestamps": {"upf": 99.0}},
                 "provenance": [{
                     "request": {"transport": "in-process",
                                 "method": "NativeCollector.observe", "generation": 12},
                     "responseSchemaVersion": "cityverse.evidence/v1",
                     "responseSha256": "a" * 64, "receivedAt": 100.0,
                     "sourceTimestamps": {"amf": 99.0}},
                     {"request": {"transport": "in-process",
                                  "method": "NativeCollector.observe", "generation": 12},
                      "responseSchemaVersion": "cityverse.evidence/v1",
                      "responseSha256": "b" * 64, "receivedAt": 100.1,
                      "sourceTimestamps": {"amf": 99.1}}]}
        value.update(change)
        return value

    def cleanup(self, **change):
        value = {"schemaVersion": "cityverse.owned-resource-cleanup/v1",
                 "runId": "run-1", "epoch": "epoch-1", "identity": self.identity,
                 "status": "complete", "complete": True, "residuals": [], "reasons": []}
        value.update(change)
        return value

    @staticmethod
    def completed(value, code=0, stderr=""):
        return subprocess.CompletedProcess([], code, json.dumps(value), stderr)

    def test_runs_only_exact_fixed_commands_and_bundles_matching_stdout(self):
        results = [self.completed(self.native()), self.completed(self.cleanup())]
        executor = Mock(side_effect=results)
        bundle = collect_network_lifecycle_receipts(
            run_id="run-1", epoch="epoch-1", identity=self.identity,
            producer_environment=self.environment, timeout=4,
            executor=executor, clock=lambda: 100.0)
        expected = [
            ("python", "-m", "backend.onprem.operations.diagnostics.native_session_readback",
             "--run-id", "run-1", "--epoch", "epoch-1", "--status"),
            ("python", "-m", "backend.onprem.operations.diagnostics.owned_resource_cleanup",
             "--run-id", "run-1", "--epoch", "epoch-1", "--status"),
        ]
        self.assertEqual([call.args[0] for call in executor.call_args_list], expected)
        self.assertTrue(all(call.args[1] == 4.0 for call in executor.call_args_list))
        child_env = executor.call_args_list[0].args[2]
        self.assertEqual(child_env["CITYVERSE_NATIVE_SESSION_SUPI"], self.identity["supi"])
        self.assertEqual(child_env["CITYVERSE_ONPREM_EVIDENCE_MODE"], "native")
        self.assertNotIn("UNRELATED_AMBIENT_VALUE", child_env)
        self.assertEqual(bundle["pduSessionEvidence"]["command"], list(expected[0]))
        self.assertEqual(bundle["cleanupEvidence"]["source"],
                         "cityverse-owned-resource-cleanup/v1")
        self.assertEqual((bundle["status"], bundle["complete"], bundle["residuals"]),
                         ("complete", True, []))

    def test_each_producer_requires_its_specific_success_invariants(self):
        faults = [
            [self.native(amf={"supi": self.identity["supi"], "pduSessionId": "10",
                              "state": "unknown"}), self.cleanup()],
            [self.native(provenance=[]), self.cleanup()],
            [self.native(), self.cleanup(status="incomplete")],
            [self.native(), self.cleanup(complete=False)],
            [self.native(), self.cleanup(residuals=[{"kind": "pod"}])],
            [self.native(), self.cleanup(reasons=["query incomplete"])],
        ]
        for results in faults:
            executor = Mock(side_effect=[self.completed(value) for value in results])
            with self.subTest(results=results), self.assertRaises(LifecycleReceiptError):
                collect_network_lifecycle_receipts(
                    run_id="run-1", epoch="epoch-1", identity=self.identity,
                    producer_environment=self.environment, executor=executor)

    def test_nonzero_and_timeout_do_not_produce_bundle_and_preserve_receipts(self):
        cases = [
            [subprocess.CompletedProcess([], 2, "", "failed"), self.completed(self.cleanup())],
            [subprocess.CompletedProcess([], 124, "partial", "command timed out"),
             self.completed(self.cleanup())],
        ]
        for results in cases:
            with self.subTest(code=results[0].returncode):
                with self.assertRaises(LifecycleReceiptError) as raised:
                    collect_network_lifecycle_receipts(
                        run_id="run-1", epoch="epoch-1", identity=self.identity,
                        producer_environment=self.environment,
                        executor=Mock(side_effect=results))
                self.assertEqual(raised.exception.receipts["pduSessionEvidence"]["exitCode"],
                                 results[0].returncode)

    def test_wrong_run_epoch_or_identity_is_rejected(self):
        cases = [self.native(runId="other"), self.native(epoch="other"),
                 self.native(upf={"supi": self.identity["supi"], "pduSessionId": "10",
                                  "ueIp": "10.60.0.99", "tun": "uesimtun0"})]
        for native in cases:
            with self.subTest(native=native), self.assertRaises(LifecycleReceiptError):
                collect_network_lifecycle_receipts(
                    run_id="run-1", epoch="epoch-1", identity=self.identity,
                    producer_environment=self.environment,
                    executor=Mock(side_effect=[self.completed(native),
                                               self.completed(self.cleanup())]))

    def test_bad_stdout_schema_and_cleanup_identity_are_rejected(self):
        cases = [
            [subprocess.CompletedProcess([], 0, "not-json", ""), self.completed(self.cleanup())],
            [self.completed(self.native(schemaVersion="wrong")), self.completed(self.cleanup())],
            [self.completed(self.native()), self.completed(self.cleanup(identity={"supi": "other"}))],
        ]
        for results in cases:
            with self.subTest(results=results), self.assertRaises(LifecycleReceiptError):
                collect_network_lifecycle_receipts(
                    run_id="run-1", epoch="epoch-1", identity=self.identity,
                    producer_environment=self.environment,
                    executor=Mock(side_effect=results))

    def test_default_executor_is_bounded_and_never_uses_shell(self):
        timeout = subprocess.TimeoutExpired(["python"], 1, output=b"partial")
        with patch("backend.onprem.operations.validation.network_lifecycle_receipts.subprocess.run",
                   side_effect=timeout) as run:
            with self.assertRaises(LifecycleReceiptError) as raised:
                collect_network_lifecycle_receipts(
                    run_id="run-1", epoch="epoch-1", identity=self.identity,
                    producer_environment=self.environment, timeout=1)
        self.assertEqual(run.call_count, 2)
        self.assertTrue(all(call.kwargs["shell"] is False for call in run.call_args_list))
        self.assertTrue(all(call.kwargs["timeout"] == 1.0 for call in run.call_args_list))
        self.assertEqual(raised.exception.receipts["pduSessionEvidence"]["exitCode"], 124)

    def test_missing_producer_readiness_fails_before_commands(self):
        for missing in ("CITYVERSE_NATIVE_SESSION_GENERATION",
                        "CITYVERSE_ONPREM_UE_STATE_FILE",
                        "CITYVERSE_ONPREM_AMF_OAM_URL",
                        "CITYVERSE_ONPREM_SMF_OAM_URL",
                        "CITYVERSE_ONPREM_UPF_EVIDENCE_URLS",
                        "CITYVERSE_OWNED_RESOURCE_REGISTRY"):
            configured = dict(self.environment)
            configured.pop(missing)
            executor = Mock()
            with self.subTest(missing=missing), self.assertRaises(LifecycleReceiptError):
                collect_network_lifecycle_receipts(
                    run_id="run-1", epoch="epoch-1", identity=self.identity,
                    producer_environment=configured, executor=executor)
            executor.assert_not_called()


if __name__ == "__main__":
    unittest.main()
