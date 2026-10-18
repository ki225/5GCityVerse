import subprocess
import json
from copy import deepcopy

import pytest

from backend.onprem.operations.diagnostics.network_telemetry_bundle import BUNDLE_SCHEMA_VERSION, BundleArtifactWriteError, capture_bundle, observe_bundle, write_bundle_artifacts, main
from test.subsystems.onprem.test_onprem_network_telemetry_cli import Clock, fixture_executor


def config():
    common = {"node": "lab-node-1", "podNamespace": "free5gc",
              "sessionEpoch": "session-1", "pduSessionId": 10,
              "supi": "imsi-208930000000001", "ueIp": "10.101.0.2",
              "tun": "uesimtun0", "receiverId": "n6-receiver-1"}
    return {
        "ran": {"identity": {**common, "pod": "gnb-0", "workloadPodUid": "ran-uid-1",
                               "vm": "cv5g-ran", "interface": "ens4",
                               "vmEpoch": "ran-vm-epoch-1", "interfaceEpoch": "ran-if-1"},
                "guestSshTarget": "telemetry@192.0.2.20", "qemuPid": 220,
                "qemuNetdevId": "net1"},
        "upf": {"identity": {**common, "pod": "upf-0", "upfPodUid": "upf-uid-1",
                               "vm": "cv5g-upf", "interface": "ens4",
                               "vmEpoch": "upf-vm-epoch-1", "interfaceEpoch": "upf-if-1"},
                "guestSshTarget": "telemetry@192.0.2.10", "qemuPid": 123,
                "qemuNetdevId": "net1",
                "cgroupCpuStat": "/sys/fs/cgroup/kubepods.slice/upf/cpu.stat"},
    }


def side_executor(vm, *, after=False, observed_vm=None):
    base = fixture_executor(after=after, qemu_vm=observed_vm or vm)

    def execute(argv, timeout):
        inner = tuple(argv[7:]) if argv[0] == "ssh" else tuple(argv)
        if inner == ("hostname",):
            return subprocess.CompletedProcess(argv, 0, f"{observed_vm or vm}\n", "")
        return base(argv, timeout)

    return execute


def executors(*, after=False):
    return {"ran": side_executor("cv5g-ran", after=after),
            "upf": side_executor("cv5g-upf", after=after)}


def receiver_result(started=105.0, finished=119.0):
    return {"schemaVersion": "cityverse.network-throughput-benchmark-result/v1",
            "runId": "run-1", "profile": "network-throughput", "status": "complete",
            "benchmarkComplete": True, "startedAt": started, "finishedAt": finished,
            "durationSeconds": 20, "source": "native-iperf3-receiver",
            "rawArtifactRefs": ["run-1/receiver.raw.json#sha256:" + "a" * 64],
            "receiverGoodputBps": 8_000_000, "receivedPackets": 1000,
            "deliveredPackets": 999, "lostPackets": 1, "reorderedPackets": 0,
            "identity": {"supi": "imsi-208930000000001", "pduSessionId": 10,
                         "ueIp": "10.101.0.2", "tun": "uesimtun0",
                         "receiverId": "n6-receiver-1"}}


def test_observe_has_two_explicit_vm_plans_and_cgroup_only_on_upf():
    value = observe_bundle(config())
    assert set(value["sides"]) == {"ran", "upf"} and value["readOnly"] is True
    ran = value["sides"]["ran"]["commands"]
    upf = value["sides"]["upf"]["commands"]
    assert not any(row["kind"] == "cgroup_cpu" for row in ran)
    cgroup = next(row for row in upf if row["kind"] == "cgroup_cpu")
    assert cgroup["argv"][:7] == ["ssh", "-o", "BatchMode=yes", "-o",
                                    "ConnectTimeout=2", "--", "telemetry@192.0.2.10"]


def test_cross_vm_before_after_preserves_distinct_epochs_and_common_session():
    before = capture_bundle(phase="before", config=config(), executors=executors(), clock=Clock())
    assert before["status"] == "complete"
    assert before["sides"]["ran"]["snapshot"]["epoch"] == "ran-vm-epoch-1"
    assert before["sides"]["upf"]["snapshot"]["epoch"] == "upf-vm-epoch-1"
    after = capture_bundle(phase="after", config=config(), before=before,
                           receiver_result=receiver_result(),
                           run_id="run-1",
                           executors=executors(after=True), clock=Clock(120))
    assert after["status"] == "complete"
    assert all("delta" in after["sides"][role]["snapshot"] for role in ("ran", "upf"))
    assert after["receiverResult"]["receiverGoodputBps"] == 8_000_000
    assert after["excludedEvidence"] == ["cleanup"]


@pytest.mark.parametrize("receiver,reason", [
    (None, "receiver result missing"),
    (receiver_result(started=99.0), "outside telemetry bracket"),
    (receiver_result(finished=999.0), "exceeded duration bound"),
    ({**receiver_result(), "benchmarkComplete": False}, "not complete"),
    ({**receiver_result(), "identity": {**receiver_result()["identity"],
                                          "pduSessionId": 11}},
     "pduSessionId identity mismatch"),
    ({key: value for key, value in receiver_result().items() if key != "schemaVersion"},
     "schema mismatch"),
])
def test_after_requires_complete_receiver_result_inside_two_vm_bracket(receiver, reason):
    before = capture_bundle(phase="before", config=config(), executors=executors(), clock=Clock())
    after = capture_bundle(phase="after", config=config(), before=before,
                           receiver_result=receiver, run_id="run-1",
                           executors=executors(after=True),
                           clock=Clock(120))
    assert after["status"] == "incomplete"
    assert any(reason in item for item in after["reasons"])
    assert "receiverResult" not in after


@pytest.mark.parametrize("field,foreign", [
    ("supi", "imsi-208930000000099"),
    ("pduSessionId", 11),
    ("ueIp", "10.101.0.99"),
    ("tun", "uesimtun9"),
    ("receiverId", "foreign-receiver"),
])
def test_after_rejects_foreign_receiver_identity(field, foreign):
    before = capture_bundle(phase="before", config=config(), executors=executors(), clock=Clock())
    receiver = receiver_result()
    receiver["identity"][field] = foreign
    after = capture_bundle(phase="after", config=config(), before=before,
                           receiver_result=receiver, run_id="run-1",
                           executors=executors(after=True), clock=Clock(120))
    assert after["status"] == "incomplete"
    assert after["reasons"] == [f"receiver {field} identity mismatch"]


def test_after_rejects_foreign_receiver_run_id():
    before = capture_bundle(phase="before", config=config(), executors=executors(), clock=Clock())
    after = capture_bundle(phase="after", config=config(), before=before,
                           receiver_result=receiver_result(), run_id="run-foreign",
                           executors=executors(after=True), clock=Clock(120))
    assert after["status"] == "incomplete"
    assert after["reasons"] == ["receiver run ID mismatch"]


def test_wrong_vm_epoch_drift_and_missing_side_fail_closed():
    wrong = capture_bundle(phase="before", config=config(),
                           executors={"ran": side_executor("cv5g-ran", observed_vm="wrong-ran"),
                                      "upf": side_executor("cv5g-upf")}, clock=Clock())
    assert wrong["status"] == "incomplete" and "ran capture incomplete" in wrong["reasons"]
    before = capture_bundle(phase="before", config=config(), executors=executors(), clock=Clock())
    changed = config()
    changed["ran"]["identity"]["vmEpoch"] = "ran-vm-epoch-2"
    drift = capture_bundle(phase="after", config=changed, before=before,
                           run_id="run-1", executors=executors(after=True), clock=Clock(120))
    assert drift["status"] == "incomplete" and "ran capture incomplete" in drift["reasons"]
    absent = config()
    absent.pop("ran")
    missing = capture_bundle(phase="before", config=absent,
                             executors={"upf": side_executor("cv5g-upf")}, clock=Clock())
    assert missing["status"] == "incomplete"
    assert any("requires both RAN and UPF" in reason for reason in missing["reasons"])


@pytest.mark.parametrize("mutate", [
    lambda value: value.update(schemaVersion="wrong/v1"),
    lambda value: value.update(phase="after"),
    lambda value: value.update(status="incomplete"),
    lambda value: value["sides"].pop("ran"),
    lambda value: value["sides"]["upf"].update(status="incomplete"),
])
def test_after_rejects_non_complete_or_malformed_before_bundle_without_execution(mutate):
    before = capture_bundle(phase="before", config=config(), executors=executors(), clock=Clock())
    invalid = deepcopy(before)
    mutate(invalid)

    def must_not_execute(argv, timeout):
        pytest.fail(f"invalid before executed {argv}")

    result = capture_bundle(phase="after", config=config(), before=invalid,
                            run_id="run-1",
                            executors={"ran": must_not_execute, "upf": must_not_execute},
                            clock=Clock(120))
    assert result["status"] == "incomplete" and result["sides"] == {}
    assert result["reasons"] == ["complete before bundle required"]


def test_bundle_writes_each_side_and_manifest_exclusively(tmp_path):
    bundle = capture_bundle(phase="before", config=config(), executors=executors(), clock=Clock())
    paths = write_bundle_artifacts(tmp_path, "run-1", bundle)
    assert len(paths) == 3 and all(path.exists() for path in paths)
    with pytest.raises(FileExistsError):
        write_bundle_artifacts(tmp_path, "run-1", bundle)


def test_after_cli_loads_receiver_result_and_writes_complete_bundle(tmp_path, monkeypatch):
    import backend.onprem.operations.diagnostics.network_telemetry_bundle as module

    before = capture_bundle(phase="before", config=config(), executors=executors(), clock=Clock())
    config_path, before_path, receiver_path = (tmp_path / name for name in
                                                ("config.json", "before.json", "receiver.json"))
    cli_receiver = receiver_result()
    cli_receiver["runId"] = "run-cli"
    for path, value in ((config_path, config()), (before_path, before),
                        (receiver_path, cli_receiver)):
        path.write_text(json.dumps(value), encoding="utf-8")
    original = module.capture_bundle

    def fixture_capture(**kwargs):
        kwargs["executors"] = executors(after=True)
        kwargs["clock"] = Clock(120)
        return original(**kwargs)

    monkeypatch.setattr(module, "capture_bundle", fixture_capture)
    output = tmp_path / "output"
    output.mkdir()
    assert main(["capture", "--config", str(config_path), "--phase", "after",
                 "--run-id", "run-cli", "--output-dir", str(output),
                 "--before", str(before_path), "--receiver", str(receiver_path)]) == 0
    bundle = json.loads((output / "run-cli.after.bundle.json").read_text(encoding="utf-8"))
    assert bundle["status"] == "complete"
    assert bundle["receiverResult"]["source"] == "native-iperf3-receiver"


def test_bundle_write_race_records_partial_error(tmp_path, monkeypatch):
    import backend.onprem.operations.diagnostics.network_telemetry_bundle as module

    bundle = capture_bundle(phase="before", config=config(), executors=executors(), clock=Clock())
    original = module.write_new_artifact
    failed = False

    def racing_write(path, value):
        nonlocal failed
        if path.name.endswith(".upf.json") and not failed:
            failed = True
            raise FileExistsError("simulated race")
        return original(path, value)

    monkeypatch.setattr(module, "write_new_artifact", racing_write)
    with pytest.raises(BundleArtifactWriteError) as caught:
        write_bundle_artifacts(tmp_path, "run-race", bundle)
    assert [path.name for path in caught.value.created] == ["run-race.before.ran.json"]
    marker = tmp_path / "run-race.before.partial-error.json"
    assert marker.exists()
    payload = __import__("json").loads(marker.read_text(encoding="utf-8"))
    assert payload["status"] == "partial" and payload["createdArtifacts"]
    assert payload["schemaVersion"] == BUNDLE_SCHEMA_VERSION
