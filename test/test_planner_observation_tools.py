"""Planner readers must preserve unknowns, acquisition times and readonly scope."""
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from backend.onprem.agents.contracts import AgentLoopBlocked
from backend.onprem.agents.observations import CATALOG, PlannerObservations, _ref
from test_langgraph_agents import NativeLab


class Driver:
    context = "test-context"
    namespace = "project-only"

    def __init__(self):
        self.calls = []
        self.data = {"nodes": {"items": [{"metadata": {"uid": "node-private"}, "status": {"conditions": [
            {"type": "Ready", "status": "True"}, {"type": "MemoryPressure", "status": "False"}]}}]},
            "pods": {"items": [self.pod("amf-one", "amf", "uid-1"), self.pod("amf-two", "amf", "uid-2"),
                                self.pod("n6-receiver", "receiver", "uid-3")]},
            "events": {"items": [{"involvedObject": {"uid": "uid-1"}, "lastTimestamp": "1970-01-01T00:16:39Z",
                                  "type": "Warning", "reason": "BackOff", "count": 2, "message": "private-credential"}]},
            "metrics": {"items": [{"metadata": {"name": "amf-one"}, "timestamp": "1970-01-01T00:16:39Z", "window": "30s",
                                   "containers": [{"name": "amf", "usage": {"cpu": "250m", "memory": "32Mi"}}]},
                                  {"metadata": {"name": "n6-receiver"}, "timestamp": "1970-01-01T00:16:39Z", "window": "30s",
                                   "containers": [{"name": "receiver", "usage": {"cpu": "100000000n", "memory": "1Gi"}}]}]}}

    @staticmethod
    def pod(name, role, uid):
        return {"metadata": {"name": name, "uid": uid, "labels": {"app.kubernetes.io/name": role}},
                "spec": {"nodeName": "private-node", "containers": [{"name": role, "resources": {
                    "requests": {"cpu": "100m", "memory": "16Mi"}, "limits": {"cpu": "1", "memory": "128Mi"}}}]},
                "status": {"phase": "Running", "containerStatuses": [{"name": role, "ready": True,
                    "restartCount": 2, "lastState": {"terminated": {"reason": "OOMKilled"}}}]}}

    def kubectl(self, *args):
        self.calls.append(args)
        assert args[0] == "get" and "secrets" not in args
        if args[1] == "pod":
            return deepcopy(next(p for p in self.data["pods"]["items"] if p["metadata"]["name"] == args[2]))
        key = "metrics" if args[1] == "--raw" else args[1]
        return deepcopy(self.data[key])

    def runner(self, command, **kwargs):
        self.calls.append(command)
        assert command[:6] == ["kubectl", "--context", self.context, "--namespace", self.namespace, "logs"]
        return SimpleNamespace(returncode=0, stdout="error authentication API_KEY=private-credential\npfcp timeout secret=value\n")


def fixture(*, driver=True, native=True):
    lab = NativeLab({"concert": 10, "typhoon": 5}, windows=100)
    snapshot = lab.read()
    snapshot["allocation"] = {"baselineUes": 0, "events": {"concert": 10, "typhoon": 5}}
    snapshot["counts"] = {"registered": 15, "pduEstablished": 15}
    clock = [1000]
    d = Driver() if driver else None
    service = PlannerObservations(lambda: snapshot, driver=d, qer_reader=lab.native if native else None,
                                  clock=lambda: clock[0])
    return service, snapshot, d, clock


def test_all_22_tools_are_callable_and_sources_report_truthfully():
    service, _, _, _ = fixture()
    tools = service.tools()
    assert len(tools) == len(CATALOG) == 22
    for tool in tools:
        result = tool.handler(target=_ref("pod", "uid-1") if tool.name == "get_nf_log_excerpt" else None,
                              slice_id=None, window_seconds=None, limit=None)
        assert result["status"] in {"available", "partial", "not_configured", "unavailable"}
        assert "observed_at" in result and "missing_fields" in result
        assert result["errors"] == [], (tool.name, result)
    assert service.read("get_packet_path_metrics")["status"] == "not_configured"
    capabilities = service.read("get_observation_capabilities")["data"]
    assert capabilities["get_slice_qos"]["configured"] is True
    assert capabilities["get_packet_path_metrics"]["configured"] is False
    unconfigured, _, _, _ = fixture(driver=False, native=False)
    caps = unconfigured.read("get_observation_capabilities")["data"]
    assert caps["get_nf_inventory"]["configured"] is False
    assert caps["get_slice_qos"]["configured"] is False
    assert unconfigured.read("get_k8s_cluster_health")["status"] == "not_configured"
    assert unconfigured.read("get_slice_qos")["status"] == "not_configured"


def test_workload_ready_does_not_imply_nf_registration_or_application_health():
    service, _, _, _ = fixture()
    result = service.read("get_nf_inventory", target="amf")
    assert result["status"] == "partial" and len(result["data"]) == 2
    assert all(row["ready"] and row["nrf_registration"] is None and row["application_health"] is None for row in result["data"])
    assert result["data"][0]["termination_reasons"] == ["OOMKilled"]
    assert result["data"][0]["restarts"] == 2
    assert "private-node" not in json.dumps(result)


def test_cache_keeps_original_acquisition_time_then_refreshes():
    service, _, driver, clock = fixture()
    first = service.read("get_k8s_cluster_health")
    clock[0] += 3
    second = service.read("get_k8s_cluster_health")
    assert first["observed_at"] == second["observed_at"]
    assert len(driver.calls) == 1
    clock[0] += 3
    third = service.read("get_k8s_cluster_health")
    assert third["observed_at"] != first["observed_at"] and len(driver.calls) == 2


def test_nf_metrics_use_actual_units_time_and_exclude_receiver():
    service, _, _, clock = fixture()
    result = service.read("get_nf_resource_usage")
    assert len(result["data"]) == 1
    container = result["data"][0]["containers"][0]
    assert container["cpu_cores"] == .25 and container["memory_bytes"] == 32 * 1024**2
    assert container["requests"]["cpu"] == "100m"
    assert result["observed_at"] == "1970-01-01T00:16:39+00:00"
    assert len(service.read("get_k8s_resource_usage")["data"]) == 2
    clock[0] = 1200
    assert service.read("get_nf_resource_usage")["status"] == "stale"


def test_missing_metrics_are_partial_instead_of_zero_usage():
    service, _, driver, _ = fixture()
    driver.data["metrics"]["items"] = []
    result = service.read("get_nf_resource_usage")
    assert result["status"] == "partial" and result["data"] == [] and result["observed_at"] is None


@pytest.mark.parametrize("target", ["unknown-nf", "another-namespace", "amf;delete", "$(read-secret)"])
def test_unknown_or_injected_targets_are_rejected(target):
    service, _, driver, _ = fixture()
    with pytest.raises(AgentLoopBlocked):
        service.read("get_nf_log_excerpt", target=target)
    assert not any("logs" in call for call in driver.calls)


@pytest.mark.parametrize("arguments", [{"limit": 101}, {"limit": True}, {"window_seconds": 3601}, {"slice_id": "unknown"}])
def test_query_bounds_are_enforced(arguments):
    service, _, _, _ = fixture()
    with pytest.raises(AgentLoopBlocked, match="invalid_arguments"):
        service.read("get_traffic_metrics", **arguments)


def test_logs_and_events_keep_diagnostics_without_returning_credentials():
    service, _, driver, _ = fixture()
    result = service.read("get_nf_log_excerpt", target=_ref("pod", "uid-1"), limit=10, window_seconds=60)
    assert result["data"]["categories"] == {"error": 1, "authentication": 1, "pfcp": 1, "timeout": 1}
    assert "private-credential" not in json.dumps(result) and "secret=value" not in json.dumps(result)
    command = next(call for call in driver.calls if "logs" in call)
    assert "--tail=10" in command and "--since=60s" in command and "amf-one" in command
    assert driver.calls[-1] == ("get", "pod", "amf-one", "-o", "json")
    assert service.log_evidence[_ref("pod", "uid-1")]["podUid"] == "uid-1"
    assert "private-credential" not in json.dumps(service.log_evidence)
    events = service.read("get_k8s_events")
    assert events["data"][0]["reason"] == "BackOff" and "private-credential" not in json.dumps(events)


def test_slice_counts_are_scoped_and_missing_qos_or_peers_are_unknown():
    service, _, _, _ = fixture()
    result = service.read("get_slice_status", slice_id="urllc")["data"]["urllc"]
    assert result["selected_ues"] == result["requested_ues"] == 5
    assert result["registration_counts_scope"] == "round" and result["counts"]["registered"] == 15
    assert result["shared_control_nf_binding"] is None
    qos = service.read("get_slice_qos", slice_id="urllc")
    assert qos["data"]["session_count"] == 5 and "5qi" in qos["missing_fields"]
    assert service.read("get_nf_peer_status")["status"] == "unavailable"


def test_traffic_missing_measurement_is_null_and_trends_exclude_changed_epochs():
    service, snapshot, _, _ = fixture()
    service.record(snapshot)
    snapshot["sequence"] += 1
    snapshot["perUe"][0]["receivedDownlinkMbps"] = None
    result = service.read("get_traffic_metrics", slice_id="embb")["data"]
    assert result["selected_ues"] == 10 and result["receivedDownlinkMbps"] is None
    assert result["observed_transmitting_ues"] is None
    assert len(service.read("get_metric_trend")["data"]["samples"]) == 2
    snapshot["sequence"] += 1
    snapshot["perUe"][0]["upfEpoch"] = "new-epoch"
    trend = service.read("get_metric_trend")
    assert trend["status"] == "partial" and len(trend["data"]["samples"]) == 1


def test_partial_overview_preserves_available_parts_and_never_probes():
    service, _, _, _ = fixture(driver=False)
    result = service.read("get_environment_overview")
    assert result["status"] == "partial"
    assert result["data"]["get_k8s_cluster_health"]["status"] == "not_configured"
    assert result["data"]["get_slice_status"]["data"]["embb"]["selected_ues"] == 10


def test_injected_reader_must_provide_sanitized_structured_provenance():
    service, _, _, _ = fixture()
    service.readers["get_packet_path_metrics"] = lambda **_: {"data": {"drops": 3}, "observed_at": 999,
                                                             "status": "partial", "missing_fields": ["per_slice"]}
    result = service.read("get_packet_path_metrics")
    assert result["data"] == {"drops": 3} and result["status"] == "partial"
    service.readers["get_packet_path_metrics"] = lambda **_: {"raw_log": "private-credential"}
    assert service.read("get_packet_path_metrics")["status"] == "unavailable"
