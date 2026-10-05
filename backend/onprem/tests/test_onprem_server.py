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
from backend.onprem.api import server as onprem_server
from backend.onprem.runtime.local_kubernetes import ALLOWED_CONTEXT, LocalKubernetesRuntime, ReceiverEvidenceWindow, ScenarioRuntimeError, iperf_watchdog_seconds, local_traffic_profile, scenario_traffic_command
from starlette.testclient import TestClient


def test_configured_round_coordinator_enables_none_only_subset_wiring():
    source = Path(onprem_server.__file__).read_text(encoding="utf-8")
    configured = source[source.index("async def configured_round_coordinator"):
                        source.index("def load_terminal_recovery_receipt")]
    assert "resources.subset_leasing_enabled = True" in configured


def live_snapshot(event_type: str | None = None, execution_id: str = "") -> dict:
    traffic, edges, throughput = [], [], None
    if event_type:
        throughput = 7.5
        traffic = [{"scenario": event_type, "executionId": execution_id, "pod": "cv-event-pod", "bearerReady": True, "throughputMbps": throughput}]
        edges = [{"id": "event-n3", "sourceNodeId": "gnb1", "targetNodeId": "upf", "sliceType": "URLLC", "plane": "user", "scenario": event_type, "active": True, "throughputMbps": throughput, "uplinkMbps": throughput, "downlinkMbps": None, "latencyMs": None}]
    metrics = {"upfCpuPercent": None, "upfPodCount": 4, "amfPodCount": 1, "gtpPacketsPerSec": None, "pduSessionCount": int(bool(event_type)), "latencyMs": None, "throughputMbps": throughput, "timestamp": 1, "dataSource": "kubernetes+iperf3" if event_type else "kubernetes", "scenarioTraffic": traffic, "podComponents": []}
    slices = onprem_server.configured_slices()
    free5gc = {"connected": True, "status": "ready", "source": "kubectl:test", "subscribers": [], "eventSubscribers": [], "registeredUes": [], "profiles": ["AMF", "SMF", "UPF"], "metrics": metrics, "slices": slices, "networkSnapshot": {"id": "test", "timestamp": 1, "source": metrics["dataSource"], "metrics": metrics, "slices": slices, "edges": edges}, "podComponents": [], "checkedAt": "2026-09-07T00:00:00Z"}
    return {"runtime": {"configured": True, "status": "ready", "detail": "20/20 pods ready", "context": ALLOWED_CONTEXT, "namespace": "free5gc"}, "free5gc": free5gc, "metrics": metrics, "slices": slices}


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


async def finish_render_ack(service: onprem_server.OnPremService, execution_id: str) -> None:
    for _ in range(100):
        record = service.state.executions.get(execution_id) or {}
        if record.get("awaitingTrafficRenderAck"):
            service.traffic_rendered.setdefault(execution_id, asyncio.Event()).set()
            return
        await asyncio.sleep(0.001)
    raise AssertionError("workflow never reached the traffic render gate")


def test_workflow_uses_live_runtime_then_openai(tmp_path, monkeypatch) -> None:
    async def run() -> dict:
        state = onprem_server.LocalState(tmp_path / "state.json")
        service = onprem_server.OnPremService(state, FakeRuntime())
        monkeypatch.setattr(onprem_server, "OpenAIClient", FakeOpenAI)
        record = await service.create_execution("medical", 25, 1000, "en", "session-a", "ai")
        await finish_render_ack(service, record["executionId"])
        await asyncio.gather(*service.tasks)
        return state.executions[record["executionId"]]

    result = asyncio.run(run())
    assert result["status"] == "AGENT_COMPLETE"
    assert result["runtimePrime"]["observedBeforePlanning"] is True
    assert result["agentDecision"]["evidenceLevel"] == "live_bearer"
    assert result["agentDecision"]["selectedPlan"]["status"] == "proposed"
    assert "unapplied" in result["agentDecision"]["selectedPlan"]["name"]
    assert [action["status"] for action in result["agentDecision"]["actions"]] == ["success", "skipped"]
    assert result["agentDecision"]["verificationSummary"]["status"] == "degraded"


def test_workflow_reports_openai_failure_after_live_runtime(tmp_path, monkeypatch) -> None:
    class BrokenOpenAI:
        @classmethod
        def from_env(cls):
            raise OpenAIError("OpenAI API returned HTTP 429")

    async def run() -> dict:
        state = onprem_server.LocalState(tmp_path / "state.json")
        service = onprem_server.OnPremService(state, FakeRuntime())
        monkeypatch.setattr(onprem_server, "OpenAIClient", BrokenOpenAI)
        record = await service.create_execution("concert", 1, 1, "en", "session-a", "none")
        await finish_render_ack(service, record["executionId"])
        await asyncio.gather(*service.tasks)
        return state.executions[record["executionId"]]

    result = asyncio.run(run())
    assert result["status"] == "AGENT_FAILED"
    assert result["error"] == "AI_GENERATION_FAILED"
    assert result["detail"] == "OpenAI API returned HTTP 429"


def test_workflow_preserves_applied_profile_when_receiver_gate_blocks(tmp_path) -> None:
    class BlockedRuntime(FakeRuntime):
        def start_scenario(self, event_type, cfg, execution_id: str) -> dict:
            raise ScenarioRuntimeError(
                "destination receiver traffic was not sustained",
                {
                    "status": "error",
                    "observedBeforePlanning": False,
                    "requestedTrafficProfile": {"aggregateRateMbps": 5.004, "parallel": 12},
                    "appliedTrafficProfile": {"aggregateRateMbps": 0.0768, "rateMbps": 0.0064, "parallel": 12},
                    "localTrafficCapMbps": 1,
                    "localTrafficCapPps": 150,
                },
            )

    async def run() -> dict:
        state = onprem_server.LocalState(tmp_path / "state.json")
        service = onprem_server.OnPremService(state, BlockedRuntime())
        record = await service.create_execution("iot_surge", 1, 1, "en", "session-a", "ai")
        await asyncio.gather(*service.tasks)
        return state.executions[record["executionId"]]

    result = asyncio.run(run())
    assert result["status"] == "AGENT_BLOCKED"
    assert result["progressStage"] == "runtime_blocked"
    assert result["runtimePrime"]["observedBeforePlanning"] is False
    assert result["runtimePrime"]["appliedTrafficProfile"]["aggregateRateMbps"] == 0.0768
    assert result["runtimePrime"]["localTrafficCapPps"] == 150


def test_decision_compares_receiver_rate_to_requested_aggregate() -> None:
    record = {
        "executionId": "execution-a",
        "eventType": "iot_surge",
        "created_at": "2026-09-08T00:00:00Z",
    }
    live = {
        "throughputMbps": 0.0768,
        "requestedTrafficProfile": {"rateMbps": 0.417, "aggregateRateMbps": 5.004},
        "appliedTrafficProfile": {"rateMbps": 0.0064, "aggregateRateMbps": 0.0768, "packetBytes": 64},
    }
    decision = onprem_server.OnPremService.build_decision(record, "Keep the verified bearer.", "test-model", live)
    assert decision["verification"][1]["target"] == 5.004
    assert decision["verification"][1]["status"] == "failed"
    assert "Requested aggregate 5.004 Mbps" in decision["observations"][2]["value"]
    assert "aggregate traffic (0.0768 Mbps" in decision["actions"][0]["description"]


def test_default_service_is_fail_closed_without_explicit_opt_in(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("CITYVERSE_LOCAL_KUBERNETES_ENABLED", raising=False)
    service = onprem_server.OnPremService(onprem_server.LocalState(tmp_path / "state.json"))
    assert service.kubernetes.configuration()["configured"] is False
    assert "CITYVERSE_LOCAL_KUBERNETES_ENABLED" in service.runtime_status()["kubernetes"]["detail"]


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


def test_state_reload_cancels_incomplete_execution(tmp_path) -> None:
    path = tmp_path / "state.json"
    path.write_text(json.dumps({"executions": {"one": {"status": "AGENT_RUNNING"}}}), encoding="utf-8")
    state = onprem_server.LocalState(path)
    asyncio.run(state.load())
    assert state.executions["one"]["status"] == "AGENT_CANCELLED"


def test_reset_is_session_scoped_and_invokes_only_owned_cleanup(tmp_path) -> None:
    async def run() -> tuple[dict, list[str]]:
        state = onprem_server.LocalState(tmp_path / "state.json")
        state.executions = {"mine": {"executionId": "mine", "sessionId": "session-a", "status": "AGENT_COMPLETE"}, "other": {"executionId": "other", "sessionId": "session-b", "status": "AGENT_COMPLETE"}}
        runtime = FakeRuntime()
        service = onprem_server.OnPremService(state, runtime)
        service.resets["reset-a"] = {"resetId": "reset-a", "sessionId": "session-a", "status": "queued"}
        await service.reset_session("reset-a", "session-a")
        return state.executions, runtime.cleaned

    executions, cleaned = asyncio.run(run())
    assert list(executions) == ["other"]
    assert cleaned == ["mine"]


def test_reset_during_generation_does_not_restore_stale_execution(tmp_path, monkeypatch) -> None:
    class SlowOpenAI(FakeOpenAI):
        def generate_text(self, prompt: str, system_instruction: str = "") -> str:
            time.sleep(0.05)
            return "A late answer that must not recreate cleared state."

    async def run() -> dict:
        state = onprem_server.LocalState(tmp_path / "state.json")
        service = onprem_server.OnPremService(state, FakeRuntime())
        monkeypatch.setattr(onprem_server, "OpenAIClient", SlowOpenAI)
        record = await service.create_execution("medical", 1, 1, "en", "session-a", "ai")
        await finish_render_ack(service, record["executionId"])
        await state.clear_session("session-a")
        await asyncio.gather(*service.tasks)
        return state.executions

    assert asyncio.run(run()) == {}


def test_runtime_status_does_not_expose_api_key(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "top-secret-value")
    service = onprem_server.OnPremService(onprem_server.LocalState(tmp_path / "state.json"), FakeRuntime())
    body = json.dumps(service.runtime_status())
    assert "top-secret-value" not in body
    assert service.runtime_status()["ai"]["configured"] is True
    assert service.runtime_status()["kubernetes"]["status"] == "ready"


def test_kubeadm_detail_does_not_confuse_lifecycle_with_ran_health(tmp_path, monkeypatch) -> None:
    from datetime import datetime, timezone
    from backend.onprem.runtime.ue import SLICES, blank_status
    monkeypatch.setenv("CITYVERSE_ONPREM_RUNTIME", "kubeadm")
    service = onprem_server.OnPremService(onprem_server.LocalState(tmp_path / "state.json"), FakeRuntime())
    # Test-only projection fixture; it is not native commissioning evidence.
    def observed(stage, age=0, errors=None):
        at = datetime.fromtimestamp(time.time() - age, timezone.utc).isoformat()
        row = {"source": "native-ngap-sctp/v2", "available": True, "ngapAssociated": True,
               "gnbIncarnation": {"fixture": True}, "amfIncarnation": {"fixture": True},
               "peer": {"ngSetupState": "CONNECTED"}, "observedAt": at}
        sample = blank_status()
        sample.update({"status": stage, "errors": errors or [], "ranHealth": {"source": "native-ngap-sctp/v2",
                       "connected": True, "slices": {name: dict(row) for name in SLICES}}})
        return sample
    def project(sample):
        monkeypatch.setattr(onprem_server.ue_controller, "status", lambda: sample)
        direct = service.runtime_status(observed=sample)
        snapshot = asyncio.run(service.snapshot())
        assert snapshot["free5gc"]["error"] == direct["free5gc"]["detail"]
        assert snapshot["free5gc"]["status"] == direct["free5gc"]["status"]
        assert snapshot["runtime"] == direct["kubernetes"]
        assert snapshot["free5gc"]["connected"] is (direct["status"] == "ready")
        return direct
    for stage in ("verifying_traffic", "verifying_sessions", "verification_unavailable"):
        result = project(observed(stage))
        assert result["free5gc"]["detail"] == ""
        assert result["free5gc"]["status"] == stage
        assert result["kubernetes"]["status"] == stage
        assert result["status"] == "degraded"  # No green promotion from positive RAN alone.
    result = project(observed("verifying_traffic", errors=["Receiver evidence unavailable"]))
    assert result["free5gc"]["detail"] == "Receiver evidence unavailable"
    assert result["kubernetes"]["detail"] == "Receiver evidence unavailable"
    for age in (16, -2):
        result = project(observed("established", age=age))
        assert result["free5gc"]["detail"] == "Current NGAP/SCTP peer proof unavailable"
        assert result["free5gc"]["status"] == "verification_unavailable"
        assert result["status"] == "degraded"
    missing = blank_status(); missing["status"] = "verifying_traffic"
    result = project(missing)
    assert result["free5gc"]["detail"] == "Current NGAP/SCTP peer proof unavailable"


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


def test_event_ue_config_uses_ready_gnb_pod_ip_not_clusterip_dns() -> None:
    config = LocalKubernetesRuntime._ue_config(onprem_server.EVENT_CONFIG["concert"], "10.244.0.21")
    assert "gnbSearchList:\n  - 10.244.0.21" in config
    assert "gnb-service" not in config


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


def test_browser_preflight_accepts_actual_frontend_headers() -> None:
    requested_headers = "authorization,content-type,x-cityverse-session-id,x-session-id"
    with TestClient(onprem_server.app) as client:
        for path, method in (("/metrics/current", "GET"), ("/free5gc/status", "GET"), ("/api/scenario/trigger", "POST")):
            response = client.options(path, headers={"Origin": "http://127.0.0.1:5173", "Access-Control-Request-Method": method, "Access-Control-Request-Headers": requested_headers})
            assert response.status_code == 200, response.text
            allowed = response.headers["access-control-allow-headers"].lower()
            assert "x-cityverse-session-id" in allowed
            assert "x-session-id" in allowed


def test_ue_post_blocks_residual_generation_zero_without_request(monkeypatch) -> None:
    class ResidualController:
        def __init__(self):
            self.requests = []

        def mutation_blocker(self, counts):
            assert counts == {"embb": 0, "urllc": 0, "mmtc": 0, "v2x": 0}
            return "Current UE generation requires operator reconciliation before resize or retirement"

        async def request(self, counts):
            self.requests.append(counts)
            raise AssertionError("residual generation must not be mutated")

    controller = ResidualController()
    monkeypatch.setattr(onprem_server, "ue_controller", controller)
    monkeypatch.setattr(onprem_server, "maintenance_blocked", lambda: False)
    monkeypatch.setattr(onprem_server, "application_shutting_down", False)
    monkeypatch.setattr(onprem_server.round_ledger, "current", lambda: {"roundId": None, "stage": "idle"})
    client = TestClient(onprem_server.app)
    response = client.post("/api/onprem/ue", json={"embb": 0, "urllc": 0, "mmtc": 0, "v2x": 0})
    client.close()
    assert response.status_code == 409
    assert response.json()["error"] == "UE_GENERATION_RECONCILIATION_REQUIRED"
    assert controller.requests == []


def test_ue_post_allows_healthy_explicit_zero(monkeypatch) -> None:
    class HealthyController:
        def __init__(self):
            self.requests = []

        def mutation_blocker(self, counts):
            return None

        async def request(self, counts):
            self.requests.append(counts)
            return {"generation": 187, "status": "requested", "requested": 0}

    async def broadcast(_message):
        return None

    controller = HealthyController()
    monkeypatch.setattr(onprem_server, "ue_controller", controller)
    monkeypatch.setattr(onprem_server, "maintenance_blocked", lambda: False)
    monkeypatch.setattr(onprem_server, "application_shutting_down", False)
    monkeypatch.setattr(onprem_server.round_ledger, "current", lambda: {"roundId": None, "stage": "idle"})
    monkeypatch.setattr(onprem_server.service, "broadcast", broadcast)
    zero = {"embb": 0, "urllc": 0, "mmtc": 0, "v2x": 0}
    client = TestClient(onprem_server.app)
    response = client.post("/api/onprem/ue", json=zero)
    client.close()
    assert response.status_code == 202
    assert response.json()["generation"] == 187
    assert controller.requests == [zero]
