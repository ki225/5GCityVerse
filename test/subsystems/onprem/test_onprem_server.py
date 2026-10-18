from __future__ import annotations

import asyncio
import json
from pathlib import Path
import sys
import time
import subprocess

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.onprem.integrations.openai.openai_client import OpenAIError
from backend.onprem.runtime.errors import ScenarioRuntimeError
from archive.legacy.runtime.local_kubernetes import ALLOWED_CONTEXT, LocalKubernetesRuntime, ReceiverEvidenceWindow, iperf_watchdog_seconds, local_traffic_profile, scenario_traffic_command
from starlette.testclient import TestClient


class FakeRuntime:
    def __init__(self) -> None:
        self.cleaned: list[str] = []

    def snapshot(self, *, force: bool = False) -> dict:
        return live_snapshot()

    def start_scenario(self, event_type, cfg, execution_id: str) -> dict:
        snapshot = live_snapshot(event_type, execution_id)
        return {"status": "success", "executionId": execution_id, "deployment": "cv-event", "service": "cv-event-iperf", "bearerReady": True, "throughputMbps": 7.5, "sustainedSeconds": 35, "requestedTrafficProfile": {"rateMbps": 13, "aggregateRateMbps": 13, "packetBytes": 1400}, "appliedTrafficProfile": {"rateMbps": 0.24, "aggregateRateMbps": 0.24, "packetBytes": 200}, "localTrafficCapMbps": 1, "localTrafficCapPps": 150, "snapshot": snapshot, "actions": ["applied execution-owned resources", "verified PDU", "measured 7.5 Mbps"]}

    def cleanup_execution(self, execution_id: str) -> dict:
        self.cleaned.append(execution_id)
        return {"status": "success", "executionId": execution_id}


class FakeOpenAI:
    model = "test-model"

    @classmethod
    def from_env(cls):
        return cls()

    def generate_text(self, prompt: str, system_instruction: str = "") -> str:
        assert '"observedBeforePlanning": true' in prompt
        assert "never claim a QER" in system_instruction
        return "Keep the verified bearer and review the proposed URLLC policy."


def test_runtime_rejects_any_nonlocal_context(tmp_path) -> None:
    try:
        LocalKubernetesRuntime(ROOT, kubeconfig=tmp_path / "kubeconfig", context="remote-eks")
    except RuntimeError as exc:
        assert ALLOWED_CONTEXT in str(exc)
    else:
        raise AssertionError("nonlocal Kubernetes context was accepted")


def test_cleanup_pins_context_and_uses_only_execution_label(tmp_path) -> None:
    kubeconfig = tmp_path / "kubeconfig"
    kubectl = tmp_path / "kubectl.exe"
    kubeconfig.write_text("test", encoding="utf-8")
    kubectl.write_text("test", encoding="utf-8")
    calls: list[list[str]] = []

    def runner(command, **kwargs):
        calls.append(command)
        output = json.dumps({"apiVersion": "v1", "kind": "List", "items": []}) if "get" in command else ""
        return subprocess.CompletedProcess(command, 0, output, "")

    runtime = LocalKubernetesRuntime(ROOT, kubeconfig=kubeconfig, kubectl=kubectl, runner=runner)
    execution_id = "12345678-1234-1234-1234-123456789abc"
    runtime.cleanup_execution(execution_id)
    assert len(calls) == 2
    for command in calls:
        assert command[1:7] == ["--kubeconfig", str(kubeconfig), "--context", ALLOWED_CONTEXT, "--namespace", "free5gc"]
    assert f"5gcityverse.io/execution-id={execution_id}" in calls[0]
    assert "--all" not in calls[0]


def test_destination_throughput_parser_normalizes_units() -> None:
    parse = LocalKubernetesRuntime._throughput
    assert parse("998 Kbits/sec") == 0.998
    assert parse("1.25 Gbits/sec") == 1250.0
    assert parse("0.00 bits/sec") == 0.0
    assert parse("80.0 Mbits/sec\n0.00 bits/sec") == 0.0


def test_destination_throughput_prefers_last_complete_sum_from_real_iot_log() -> None:
    # Captured receiver output: the last interval is not yet complete. Keep the
    # regression self-contained so a clean checkout needs no local artifacts.
    log = "\n".join([
        "[SUM]  96.00-97.00 sec 9.75 KBytes 79.9 Kbits/sec 1.455 ms 0/156 (0%)",
        "[SUM]  97.00-98.00 sec 9.00 KBytes 73.7 Kbits/sec 1.261 ms 0/144 (0%)",
        "[ 25]  98.00-99.00 sec 832 Bytes 6.66 Kbits/sec 0.729 ms 0/13 (0%)",
        "[ 27]  98.00-99.00 sec 832 Bytes 6.66 Kbits/sec 0.570 ms 0/13 (0%)",
    ])
    assert LocalKubernetesRuntime._throughput(log) == 0.0737


def test_destination_throughput_uses_latest_zero_sum_without_falling_back() -> None:
    log = "\n".join([
        "[SUM]   8.00-9.00 sec 9.75 KBytes 79.9 Kbits/sec",
        "[  5]   9.00-10.00 sec 832 Bytes 6.66 Kbits/sec",
        "[SUM]   9.00-10.00 sec 0.00 Bytes 0.00 bits/sec",
        "[  5]  10.00-11.00 sec 768 Bytes 6.14 Kbits/sec",
    ])
    assert LocalKubernetesRuntime._throughput(log) == 0.0


def test_receiver_evidence_must_be_sustained_and_zero_resets_window() -> None:
    gate = ReceiverEvidenceWindow(max_gap_seconds=5)
    assert gate.observe(80.0, 10.0) == 0.0
    assert gate.observe(79.0, 30.0) == 0.0  # a long observation gap restarts evidence
    assert gate.observe(78.0, 34.0) == 4.0
    assert gate.observe(0.0, 35.0) == 0.0
    assert gate.observe(80.0, 36.0) == 0.0


def test_local_traffic_profile_caps_high_rate_and_packet_size() -> None:
    profile = local_traffic_profile("concert", 1)
    assert profile["requested"]["rateMbps"] == 80
    assert profile["requested"]["packetBytes"] == 1400
    assert profile["applied"]["rateMbps"] == 0.96
    assert profile["applied"]["aggregateRateMbps"] == 0.96
    assert profile["applied"]["estimatedAggregatePps"] == 150
    assert profile["applied"]["packetBytes"] == 800
    assert profile["applied"]["args"] == ["-u", "-b", "960K", "-t", "120", "-l", "800", "-i", "1", "--forceflush"]
    assert profile["capPps"] == 150
    assert profile["capped"] is True


def test_local_traffic_profile_caps_aggregate_across_parallel_streams() -> None:
    profile = local_traffic_profile("iot_surge", 1, 100_000)
    assert profile["requested"]["rateMbps"] == 0.417
    assert profile["requested"]["aggregateRateMbps"] == 5.004
    assert profile["applied"]["aggregateRateMbps"] == 1
    assert round(profile["applied"]["rateMbps"], 6) == 0.083333
    assert profile["applied"]["args"][0:7] == ["-u", "-b", "83.3333K", "-P", "12", "-t", "120"]


def test_local_traffic_profile_caps_total_packet_rate() -> None:
    profile = local_traffic_profile("iot_surge", 1)
    assert profile["requested"]["aggregateRateMbps"] == 5.004
    assert profile["applied"]["aggregateRateMbps"] == 0.0768
    assert profile["applied"]["rateMbps"] == 0.0064
    assert profile["applied"]["estimatedAggregatePps"] == 150
    assert profile["applied"]["packetBytes"] == 64
    assert profile["applied"]["args"][0:7] == ["-u", "-b", "6.4K", "-P", "12", "-t", "120"]
    assert profile["capped"] is True


def test_watchdog_wraps_each_iperf_run_without_stopping_healthy_loop() -> None:
    profile = local_traffic_profile("iot_surge", 1)
    watchdog = iperf_watchdog_seconds(profile["applied"]["durationSeconds"])
    command = scenario_traffic_command("iot_surge", "cv-iot-iperf", "free5gc", profile, watchdog)
    assert watchdog == 135
    assert "while true; do" in command
    assert "timeout -k 5 135 iperf3" in command
    assert "rc=$?" in command
    assert 'if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]' in command
    assert "timeout -k 5 135 sh -c" not in command
    assert command.endswith("sleep 1; done")


def test_watchdog_override_must_exceed_profile_duration() -> None:
    assert iperf_watchdog_seconds(30) == 45
    assert iperf_watchdog_seconds(120, "180") == 180
    try:
        iperf_watchdog_seconds(120, "120")
    except RuntimeError as exc:
        assert "must exceed" in str(exc)
    else:
        raise AssertionError("unsafe per-invocation watchdog was accepted")


def test_execution_observation_is_label_scoped_and_receiver_measured(tmp_path) -> None:
    kubeconfig = tmp_path / "kubeconfig"
    kubectl = tmp_path / "kubectl.exe"
    kubeconfig.write_text("test", encoding="utf-8")
    kubectl.write_text("test", encoding="utf-8")
    execution_id = "12345678-1234-1234-1234-123456789abc"
    ready = {"phase": "Running", "containerStatuses": [{"ready": True}]}
    pods = [
        {
            "metadata": {"name": "cv-iot-ue", "labels": {"app.kubernetes.io/component": "ueransim"}},
            "spec": {"containers": [{"name": "scenario-iperf3", "command": ["iperf3", "--bind-dev", "uesimtun0"]}]},
            "status": ready,
        },
        {
            "metadata": {"name": "cv-iot-iperf", "labels": {"app.kubernetes.io/component": "iperf3-server"}},
            "status": ready,
        },
    ]
    calls: list[list[str]] = []

    def runner(command, **kwargs):
        calls.append(command)
        if "get" in command:
            output = json.dumps({"items": pods})
        elif "cv-iot-ue" in command:
            output = "PDU Session establishment is successful"
        else:
            output = "0.00-1.00 sec 9.38 KBytes 76.8 Kbits/sec"
        return subprocess.CompletedProcess(command, 0, output, "")

    runtime = LocalKubernetesRuntime(ROOT, kubeconfig=kubeconfig, kubectl=kubectl, runner=runner)
    sample = runtime.observe_execution(execution_id, "iot_surge")
    assert sample is not None
    assert sample["bearerReady"] is True
    assert sample["throughputMbps"] == 0.0768
    assert len(calls) == 3
    get_call = next(command for command in calls if "get" in command)
    assert get_call[get_call.index("get") + 1 : get_call.index("get") + 4] == ["pods", "-l", f"5gcityverse.io/execution-id={execution_id}"]


