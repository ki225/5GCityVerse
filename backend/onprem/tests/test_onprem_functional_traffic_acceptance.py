from copy import deepcopy
import json
import time

import pytest

from backend.onprem.evidence.functional_traffic_acceptance import (
    SCHEMA_VERSION,
    assemble_functional_acceptance,
    main,
)
from backend.onprem.tests.test_onprem_capacity_performance import individual_snapshot


def fixture(now=106):
    source = individual_snapshot()
    reports = deepcopy(source["actions"][0]["reports"])
    for report in reports:
        report.update(startedAt=now - 6, finishedAt=now - 1, durationSeconds=5, offeredTargetMbps=10)
        for raw in (report["client"], report["server"]):
            for name in ("sum_sent", "sum_received"):
                summary = raw["end"].get(name)
                if isinstance(summary, dict):
                    for field in ("bytes", "packets", "lost_packets"):
                        if type(summary.get(field)) is int:
                            summary[field] *= 10
                    if type(summary.get("bits_per_second")) in (int, float):
                        summary["bits_per_second"] *= 10
            for stream in raw["end"].get("streams", []):
                udp = stream.get("udp", {})
                if type(udp.get("out_of_order")) is int:
                    udp["out_of_order"] *= 10
        receiver = report["server"] if report["direction"] == "ul" else report["client"]
        sender = report["client"] if report["direction"] == "ul" else report["server"]
        report["receivedBytes"] = receiver["end"]["sum_received"]["bytes"]
        report["packets"] = receiver["end"]["sum_received"]["packets"]
        report["lostPackets"] = receiver["end"]["sum_received"]["lost_packets"]
        report["receivedMbps"] = receiver["end"]["sum_received"]["bits_per_second"] / 1e6
        report["offeredObservedMbps"] = sender["end"]["sum_sent"]["bits_per_second"] / 1e6
    binding = deepcopy(reports[0]["binding"])
    identity = {"workloadId": "fixed-functional-10m", "supi": binding["supi"],
                "pduSessionId": binding["sessionId"], "ueIp": binding["ip"],
                "tun": binding["tun"], "receiverId": reports[0]["receiverPodUid"],
                "vmEpoch": "upf-vm-epoch-1", "interfaceEpoch": "upf-if-epoch-1"}
    run_id, epoch = "bench-run-1", "session-epoch-1"
    source_times = {name: datetime_iso(now - .4) for name in ("amf", "smf", "upf", "ue", "traffic")}

    def evidence(source, payload):
        return {"source": f"{source}/v1", "timestamp": now - .5,
                "command": ["python", "-m", "backend.onprem.evidence." + (
                    "native_session_readback" if source == "cityverse-native-session-readback"
                    else "owned_resource_cleanup"), "--run-id", run_id,
                    "--epoch", epoch, "--status"],
                "exitCode": 0, "stdout": json.dumps(payload), "stderr": "", "epoch": epoch}

    return {"runId": run_id, "identity": identity, "epoch": epoch, "reports": reports,
            "pduSessionEvidence": evidence("cityverse-native-session-readback", {
                "schemaVersion": "cityverse.native-session-readback/v1", "runId": run_id,
                "epoch": epoch,
                "amf": {"supi": identity["supi"], "pduSessionId": identity["pduSessionId"],
                        "state": "registered"},
                "smf": {"supi": identity["supi"], "pduSessionId": identity["pduSessionId"],
                        "state": "active"},
                "upf": {"supi": identity["supi"], "pduSessionId": identity["pduSessionId"],
                        "state": "active", "ueIp": identity["ueIp"], "tun": identity["tun"]},
                "generation": binding["generation"],
                "ue": {"supi": identity["supi"], "podUid": binding["podUid"],
                       "ueIp": identity["ueIp"], "tun": identity["tun"]},
                "native": {"upf": binding["upf"], "pfcpSeid": binding["pfcpSeid"],
                           "sourceEpochs": {"embb": binding["upfEpoch"], "urllc": "epoch-urllc",
                                            "mmtc": "epoch-mmtc", "v2x": "epoch-v2x"},
                           "sourceTimestamps": source_times},
                "provenance": [{"request": {"transport": "in-process",
                                               "method": "NativeCollector.observe",
                                               "generation": binding["generation"]},
                                "responseSchemaVersion": "cityverse.evidence/v1",
                                "responseSha256": digit * 64, "receivedAt": now - .3,
                                "sourceTimestamps": source_times}
                               for digit in ("a", "b")]}),
            "cleanupEvidence": evidence("cityverse-owned-resource-cleanup", {
                "schemaVersion": "cityverse.owned-resource-cleanup/v1", "runId": run_id,
                "epoch": epoch, "identity": identity, "complete": True, "residuals": []})}


def datetime_iso(value):
    from datetime import datetime, timezone
    return datetime.fromtimestamp(value, timezone.utc).isoformat()


def test_complete_raw_bidirectional_acceptance_is_bound_to_run_identity_epoch():
    raw = fixture()
    result = assemble_functional_acceptance(raw, now=106)
    assert result["schemaVersion"] == SCHEMA_VERSION
    assert result["status"] == "complete" and result["accepted"] is True
    assert {flow["direction"] for flow in result["flows"]} == {"ul", "dl"}
    assert result["profile"] == "functional-traffic"
    assert result["settings"] == {"rateMbps": 10, "packetBytes": 1200,
                                    "flowCount": 1, "gso": False}
    assert result["benchmarkRunId"] == raw["runId"] and result["epoch"] == raw["epoch"]
    assert result["pduHealthy"] is result["sessionHealthy"] is result["cleanupVerified"] is True
    assert result["residualResources"] == []


@pytest.mark.parametrize("fault", ["missing_direction", "wrong_rate", "wrong_payload",
                                    "gso", "stale", "identity", "pdu", "cleanup"])
def test_incomplete_or_non_pinned_raw_evidence_fails_closed(fault):
    raw = fixture()
    if fault == "missing_direction":
        raw["reports"].pop()
    elif fault == "wrong_rate":
        raw["reports"][0]["offeredTargetMbps"] = 9
    elif fault == "wrong_payload":
        raw["reports"][0]["client"]["start"]["test_start"]["blksize"] = 1400
    elif fault == "gso":
        raw["reports"][0]["server"]["start"]["test_start"]["gso"] = 1
    elif fault == "stale":
        for report in raw["reports"]:
            report["startedAt"], report["finishedAt"] = -400, -395
    elif fault == "identity":
        raw["reports"][0]["binding"]["podUid"] = "foreign"
    elif fault == "pdu":
        raw.pop("pduSessionEvidence")
    else:
        payload = json.loads(raw["cleanupEvidence"]["stdout"])
        payload["residuals"] = ["owned-pod"]
        raw["cleanupEvidence"]["stdout"] = json.dumps(payload)
    raw["accepted"] = True  # Caller assertion must have no effect.
    result = assemble_functional_acceptance(raw, now=106)
    assert result["status"] == "incomplete" and result["accepted"] is False
    assert result["flows"] == [] and result["reasons"]


def test_raw_lifecycle_provenance_must_be_fresh_and_same_epoch():
    stale = fixture()
    stale["pduSessionEvidence"]["timestamp"] = 1
    assert assemble_functional_acceptance(stale, now=106, maximum_age=10)["status"] == "incomplete"
    mixed = fixture()
    mixed["cleanupEvidence"]["epoch"] = "other-epoch"
    assert assemble_functional_acceptance(mixed, now=106)["status"] == "incomplete"
    fake = fixture()
    fake["pduSessionEvidence"]["command"] = ["echo", "self-asserted"]
    assert assemble_functional_acceptance(fake, now=106)["status"] == "incomplete"


@pytest.mark.parametrize("fault", [
    "missing_ue", "generation", "pod_uid", "pfcp", "source_epoch",
    "stale_source", "missing_snapshot", "snapshot_generation", "snapshot_hash",
    "missing_binding_upf",
])
def test_native_producer_stdout_identity_and_snapshots_fail_closed(fault):
    raw = fixture()
    payload = json.loads(raw["pduSessionEvidence"]["stdout"])
    if fault == "missing_ue":
        payload.pop("ue")
    elif fault == "generation":
        payload["generation"] += 1
    elif fault == "pod_uid":
        payload["ue"]["podUid"] = "replacement-pod"
    elif fault == "pfcp":
        payload["native"]["pfcpSeid"] = "999"
    elif fault == "source_epoch":
        payload["native"]["sourceEpochs"]["embb"] = "restarted-upf"
    elif fault == "stale_source":
        payload["native"]["sourceTimestamps"]["upf"] = datetime_iso(-1000)
        payload["provenance"][-1]["sourceTimestamps"]["upf"] = datetime_iso(-1000)
    elif fault == "missing_snapshot":
        payload["provenance"].pop()
    elif fault == "snapshot_generation":
        payload["provenance"][-1]["request"]["generation"] += 1
    elif fault == "snapshot_hash":
        payload["provenance"][-1]["responseSha256"] = "not-a-sha256"
    else:
        for report in raw["reports"]:
            report["binding"].pop("upf")
    raw["pduSessionEvidence"]["stdout"] = json.dumps(payload)
    result = assemble_functional_acceptance(raw, now=106)
    assert result["status"] == "incomplete" and result["accepted"] is False
    assert result["flows"] == [] and result["reasons"]


def test_operator_cli_uses_wall_clock_and_exclusive_create(tmp_path):
    source, output = tmp_path / "raw.json", tmp_path / "acceptance.json"
    source.write_text(json.dumps(fixture(time.time())), encoding="utf-8")
    assert main([str(source), str(output)]) == 0
    value = json.loads(output.read_text(encoding="utf-8"))
    assert value["status"] == "complete" and value["finishedAt"] > 0
    with pytest.raises(FileExistsError):
        main([str(source), str(output)])
