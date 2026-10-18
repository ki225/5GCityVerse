import json
import subprocess

import pytest

from backend.onprem.evidence.network_telemetry import (
    TelemetryValidationError,
    validate_read_only_command,
)
from backend.onprem.operations.diagnostics.network_telemetry_cli import build_plan, capture_snapshot, main, serialize_plan, write_new_artifact


IDENTITY = {
    "node": "lab-node-1", "podNamespace": "free5gc", "pod": "upf-0",
    "upfPodUid": "12345678-abcd", "vm": "cv5g-upf", "interface": "ens4",
    "vmEpoch": "vm-epoch-1", "interfaceEpoch": "ifindex-9-boot-1",
    "sessionEpoch": "session-1", "pduSessionId": 10,
}


def plan():
    return build_plan(IDENTITY, qemu_pid=123, qemu_netdev_id="net1",
                      cgroup_cpu_stat="/sys/fs/cgroup/kubepods.slice/upf/cpu.stat",
                      guest_ssh_target="telemetry@192.0.2.10")


class Clock:
    def __init__(self, start=100.0):
        self.value = start

    def __call__(self):
        self.value += 0.1
        return self.value


def fixture_executor(*, after=False, unsupported=frozenset(), malformed=frozenset(),
                     qemu_vm="cv5g-upf"):
    add = 10 if after else 0

    def execute(argv, timeout):
        command = tuple(argv)
        if command[0] == "ssh":
            command = command[7:]
        if command[0] == "ls":
            kind, output = "queue_inventory", "rx-0\nrx-1\ntx-0\ntx-1\n"
        elif command[:2] == ("ethtool", "-l"):
            kind, output = "queue_capability", "Pre-set maximums:\nCombined: 2\nCurrent hardware settings:\nCombined: 2\n"
        elif command[:2] == ("ethtool", "-k"):
            kind, output = "offload", "Features for ens4:\nrx-checksumming: on\ngeneric-segmentation-offload: off [fixed]\n"
        elif command[:2] == ("ethtool", "-g"):
            kind, output = "ring", "Pre-set maximums:\nRX: 256\nTX: 256\nCurrent hardware settings:\nRX: 128\nTX: 128\n"
        elif command[:2] == ("ethtool", "-S"):
            kind, output = "driver_counters", f"NIC statistics:\nrx_queue_0_packets: {10 + add}\ntx_queue_0_packets: {20 + add}\n"
        elif command == ("cat", "/proc/net/softnet_stat"):
            kind, output = "softnet", f"{10 + add:08x} 00000001 00000000 00000000\n"
        elif command == ("cat", "/proc/net/snmp"):
            kind, output = "udp", ("Udp: InDatagrams NoPorts InErrors OutDatagrams RcvbufErrors SndbufErrors\n"
                                    f"Udp: {10 + add} 0 0 {20 + add} 0 0\n")
        elif command[:5] == ("ip", "-j", "-s", "link", "show"):
            kind = "link"
            output = json.dumps([{"ifname": "ens4", "mtu": 1500, "stats64": {
                "rx": {"bytes": 1000 + add, "packets": 10 + add, "errors": 0, "dropped": 0},
                "tx": {"bytes": 2000 + add, "packets": 20 + add, "errors": 0, "dropped": 0}}}])
        elif command == ("cat", "/proc/interrupts"):
            kind, output = "interrupts", f"           CPU0 CPU1\n 24: {1 + add} {2 + add} PCI-MSI virtio0-input.0\n"
        elif command == ("cat", "/proc/softirqs"):
            kind, output = "softirqs", f"           CPU0 CPU1\nNET_TX: {1 + add} {2 + add}\nNET_RX: {3 + add} {4 + add}\n"
        elif command == ("cat", "/proc/stat"):
            kind, output = "per_cpu", f"cpu0 {10 + add} 0 4 20 0 0 1 0\ncpu1 {9 + add} 0 3 21 0 0 2 0\n"
        elif command == ("nproc",):
            kind, output = "cpu_count", "2\n"
        elif command == ("getconf", "CLK_TCK"):
            kind, output = "clock_ticks", "100\n"
        elif command == ("hostname",):
            kind, output = "guest_identity", "cv5g-upf\n"
        elif command[-1].endswith("/cpu.stat"):
            kind, output = "cgroup_cpu", (f"usage_usec {100 + add}\nuser_usec {60 + add}\n"
                                                f"system_usec {40 + add}\nnr_periods {10 + add}\n"
                                                "nr_throttled 1\nthrottled_usec 4\n")
        else:
            kind = "qemu"
            output = (f"qemu-system-x86_64 -name {qemu_vm} "
                      "-netdev tap,id=net1,ifname=tap1,queues=2 "
                      "-device virtio-net-pci,netdev=net1,mq=on,vectors=6")
        if kind in malformed:
            return subprocess.CompletedProcess(command, 0, "malformed\n", "")
        if kind in unsupported:
            return subprocess.CompletedProcess(command, 1, "", "Operation not supported")
        return subprocess.CompletedProcess(command, 0, output, "")

    return execute


def test_observe_plan_is_explicit_complete_and_does_not_execute(monkeypatch, capsys):
    monkeypatch.setattr(subprocess, "run", lambda *args, **kwargs: pytest.fail("observe executed a command"))
    args = ["observe", "--node", "lab-node-1", "--pod-namespace", "free5gc",
            "--pod", "upf-0", "--pod-uid", "12345678-abcd", "--vm", "cv5g-upf",
            "--interface", "ens4", "--vm-epoch", "vm-epoch-1", "--interface-epoch",
            "ifindex-9-boot-1", "--session-epoch", "session-1", "--pdu-session-id", "10",
            "--qemu-pid", "123", "--qemu-netdev-id", "net1", "--cgroup-cpu-stat",
            "/sys/fs/cgroup/kubepods.slice/upf/cpu.stat", "--guest-ssh-target",
            "telemetry@192.0.2.10"]
    assert main(args) == 0
    value = json.loads(capsys.readouterr().out)
    assert value["mode"] == "observe" and value["readOnly"] is True
    assert {row["kind"] for row in value["commands"]} >= {
        "queue_inventory", "queue_capability", "offload", "ring", "driver_counters",
        "softnet", "udp", "link", "interrupts", "softirqs", "per_cpu", "cgroup_cpu", "qemu"}
    assert value["identity"]["node"] == "lab-node-1" and value["identity"]["pod"] == "upf-0"


def test_capture_records_exact_outcomes_and_qemu_argv_readback():
    artifact = capture_snapshot(phase="before", epoch="run-epoch-1", identity=IDENTITY,
                                plan=plan(), executor=fixture_executor(), clock=Clock())
    assert artifact["status"] == "complete" and artifact["excludedEvidence"] == ["receiverResult", "cleanup"]
    rows = artifact["snapshot"]["observations"]
    assert len(rows) == 16 and all({"command", "exitCode", "stdout", "stderr", "epoch",
                                    "scope", "timestamp"} <= set(row) for row in rows)
    qemu = next(row for row in rows if row["kind"] == "qemu")
    assert qemu["stdout"].startswith("qemu-system-x86_64")
    assert qemu["value"]["frontendQueues"] == qemu["value"]["backendQueues"] == 2


def test_qemu_process_name_must_match_requested_vm():
    artifact = capture_snapshot(phase="before", epoch="run-epoch-1", identity=IDENTITY,
                                plan=plan(), executor=fixture_executor(qemu_vm="other-vm"),
                                clock=Clock())
    assert artifact["status"] == "incomplete"
    assert any("QEMU VM identity mismatch" in reason for reason in artifact["reasons"])


def test_after_capture_requires_same_epoch_and_derives_delta():
    before_artifact = capture_snapshot(phase="before", epoch="run-epoch-1", identity=IDENTITY,
                                       plan=plan(), executor=fixture_executor(), clock=Clock())
    after = capture_snapshot(phase="after", epoch="run-epoch-1", identity=IDENTITY,
                             plan=plan(), executor=fixture_executor(after=True), clock=Clock(120),
                             before=before_artifact["snapshot"])
    assert after["status"] == "complete" and after["snapshot"]["delta"]["epoch"] == "run-epoch-1"
    drift = capture_snapshot(phase="after", epoch="other-epoch", identity=IDENTITY,
                             plan=plan(), executor=fixture_executor(after=True), clock=Clock(120),
                             before=before_artifact["snapshot"])
    assert drift["status"] == "incomplete"
    assert any("mixed telemetry epoch" in reason for reason in drift["reasons"])
    unpaired = capture_snapshot(phase="after", epoch="run-epoch-1", identity=IDENTITY,
                                plan=plan(), executor=fixture_executor(after=True), clock=Clock(120))
    assert unpaired["status"] == "incomplete"
    assert any("requires a before artifact" in reason for reason in unpaired["reasons"])


def test_missing_fields_and_unsupported_remain_explicit_and_incomplete_only_when_required():
    unsupported = capture_snapshot(phase="before", epoch="run-epoch-1", identity=IDENTITY,
                                   plan=plan(), executor=fixture_executor(unsupported={"ring"}),
                                   clock=Clock())
    ring = next(row for row in unsupported["snapshot"]["observations"] if row["kind"] == "ring")
    assert unsupported["status"] == "complete"
    assert ring["state"] == "unsupported" and ring["value"] is None and ring["stderr"]
    missing = capture_snapshot(phase="before", epoch="run-epoch-1", identity=IDENTITY,
                               plan=plan(), executor=fixture_executor(malformed={"udp"}), clock=Clock())
    assert missing["status"] == "incomplete" and any("udp" in reason for reason in missing["reasons"])
    inactive = capture_snapshot(phase="before", epoch="run-epoch-1", identity=IDENTITY,
                                plan=plan(), executor=fixture_executor(
                                    unsupported={"queue_capability"}), clock=Clock())
    assert inactive["status"] == "incomplete"
    assert any("active queue channel" in reason for reason in inactive["reasons"])
    no_hz = capture_snapshot(phase="before", epoch="run-epoch-1", identity=IDENTITY,
                             plan=plan(), executor=fixture_executor(unsupported={"clock_ticks"}),
                             clock=Clock())
    assert no_hz["status"] == "incomplete"


def test_generated_commands_are_fixed_read_only_argv_and_executor_uses_no_shell(monkeypatch):
    forbidden = {"-L", "-K", "-G", "-N", "patch", "exec", "apply", "delete", "-w"}
    assert not any(forbidden.intersection(row.argv) for row in plan())
    guest = next(row.argv for row in plan() if row.scope == "guest")
    assert guest[:7] == ("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=2", "--",
                         "telemetry@192.0.2.10")
    assert guest[7] == "ls"  # OpenSSH syntax: destination is followed directly by command.
    with pytest.raises(TelemetryValidationError, match="unsafe command token"):
        validate_read_only_command(("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=2",
                                    "--", "telemetry@192.0.2.10", "cat", "/proc/stat;id"))
    with pytest.raises(TelemetryValidationError, match="outside the read-only"):
        validate_read_only_command(("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=2",
                                    "--", "telemetry@192.0.2.10", "ethtool", "-L", "ens4"))
    calls = []

    def fake_run(argv, **kwargs):
        calls.append((argv, kwargs))
        return subprocess.CompletedProcess(argv, 1, "", "unsupported")

    monkeypatch.setattr(subprocess, "run", fake_run)
    from backend.onprem.operations.diagnostics.network_telemetry_cli import _execute
    _execute(("ethtool", "-l", "ens4"), 2.0)
    assert calls[0][0] == ["ethtool", "-l", "ens4"]
    assert calls[0][1]["shell"] is False and calls[0][1]["stdin"] is subprocess.DEVNULL


def test_artifact_is_exclusive_create(tmp_path):
    target = tmp_path / "capture.json"
    write_new_artifact(target, {"status": "complete"})
    assert json.loads(target.read_text(encoding="utf-8"))["status"] == "complete"
    with pytest.raises(FileExistsError):
        write_new_artifact(target, {"status": "overwritten"})
    assert json.loads(target.read_text(encoding="utf-8"))["status"] == "complete"


def test_plan_rejects_unsafe_identity_and_cgroup_path():
    with pytest.raises(TelemetryValidationError):
        build_plan({**IDENTITY, "interface": "ens4;reboot"}, qemu_pid=123,
                   qemu_netdev_id="net1", cgroup_cpu_stat="/sys/fs/cgroup/x/cpu.stat",
                   guest_ssh_target="telemetry@192.0.2.10")
    with pytest.raises(TelemetryValidationError):
        build_plan(IDENTITY, qemu_pid=123, qemu_netdev_id="net1",
                   cgroup_cpu_stat="/sys/fs/cgroup/../etc/passwd",
                   guest_ssh_target="telemetry@192.0.2.10")


def test_serialize_plan_contains_only_plan_metadata():
    value = serialize_plan(IDENTITY, plan())
    assert value["schemaVersion"].endswith("plan/v1")
    assert "receiverResult" not in value and "cleanup" not in value


def test_plan_captures_each_explicit_interface_and_guest_vcpu_count():
    rows = build_plan(IDENTITY, qemu_pid=123, qemu_netdev_id="net1",
                      cgroup_cpu_stat="/sys/fs/cgroup/kubepods.slice/upf/cpu.stat",
                      guest_ssh_target="telemetry@192.0.2.10",
                      additional_targets=(("ens5", 123, "net2"),))
    keys = {(row.kind, row.subject) for row in rows}
    for iface, netdev in (("ens4", "net1"), ("ens5", "net2")):
        assert ("queue_inventory", f"cv5g-upf/{iface}") in keys
        assert ("link", f"cv5g-upf/{iface}") in keys
        assert ("qemu", f"cv5g-upf/{iface}/{netdev}") in keys
    assert ("cpu_count", "cv5g-upf/ens4") in keys


def test_cgroup_is_read_in_verified_guest_and_wrong_guest_fails_closed():
    cgroup = next(row for row in plan() if row.kind == "cgroup_cpu")
    assert cgroup.scope == "cgroup" and cgroup.subject.endswith("12345678-abcd")
    assert cgroup.argv[:7] == ("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=2",
                                "--", "telemetry@192.0.2.10")
    assert cgroup.argv[7:] == ("cat", "/sys/fs/cgroup/kubepods.slice/upf/cpu.stat")
    wrong_identity = {**IDENTITY, "vm": "other-vm"}
    wrong_plan = build_plan(wrong_identity, qemu_pid=123, qemu_netdev_id="net1",
                            cgroup_cpu_stat="/sys/fs/cgroup/kubepods.slice/upf/cpu.stat",
                            guest_ssh_target="telemetry@192.0.2.10")
    artifact = capture_snapshot(phase="before", epoch="run-epoch-1", identity=wrong_identity,
                                plan=wrong_plan, executor=fixture_executor(qemu_vm="other-vm"),
                                clock=Clock())
    assert artifact["status"] == "incomplete"
    assert any("guest SSH identity" in reason for reason in artifact["reasons"])
