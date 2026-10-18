from copy import deepcopy
import json

import pytest

from backend.onprem.evidence.network_telemetry import (
    RUN_SCHEMA_VERSION,
    SCHEMA_VERSION,
    TelemetryValidationError,
    command_record,
    derive_delta,
    parse_observation,
    parse_snapshot,
    validate_read_only_command,
    validate_run_evidence,
)


EPOCH = "vm-epoch-1"
IDENTITY = {
    "vm": "cv5g-upf", "interface": "ens4", "vmEpoch": EPOCH,
    "interfaceEpoch": "if-epoch-1", "sessionEpoch": "session-1",
    "pduSessionId": 10, "upfPodUid": "upf-pod-uid-1",
}


def raw(kind, command, stdout, timestamp, *, scope="guest", subject="cv5g-upf/ens4",
        exit_code=0, stderr="", optional=False, epoch=EPOCH):
    return {"kind": kind, "scope": scope, "subject": subject, "epoch": epoch,
            "timestamp": timestamp, "command": command, "exitCode": exit_code,
            "stdout": stdout, "stderr": stderr, "optional": optional}


def link(packets, dropped):
    return json.dumps([{"ifname": "ens4", "mtu": 1500, "stats64": {
        "rx": {"bytes": packets * 1200, "packets": packets, "errors": 0, "dropped": dropped},
        "tx": {"bytes": packets * 1000, "packets": packets, "errors": 0, "dropped": 0},
    }}])


def observations(timestamp, *, after=False, unsupported_kinds=frozenset()):
    add = 10 if after else 0
    values = [
        raw("queue_inventory", ["ls", "-1", "/sys/class/net/ens4/queues"],
            "rx-0\nrx-1\ntx-0\ntx-1\n", timestamp),
        raw("softnet", ["cat", "/proc/net/softnet_stat"],
            ("00000014 00000003 00000001 00000000\n00000010 00000002 00000001 00000000\n"
             if after else "0000000a 00000001 00000000 00000000\n00000008 00000000 00000000 00000000\n"), timestamp),
        raw("udp", ["cat", "/proc/net/snmp"],
            "Udp: InDatagrams NoPorts InErrors OutDatagrams RcvbufErrors SndbufErrors\n"
            f"Udp: {10 + add} 0 {1 + int(after)} {20 + add} {1 + int(after)} 0\n", timestamp),
        raw("link", ["ip", "-j", "-s", "link", "show", "dev", "ens4"],
            link(10 + add, 1 + int(after)), timestamp),
        raw("interrupts", ["cat", "/proc/interrupts"],
            ("           CPU0 CPU1\n 24: 4 6 PCI-MSI virtio0-input.0\n"
             if after else "           CPU0 CPU1\n 24: 1 2 PCI-MSI virtio0-input.0\n"), timestamp),
        raw("softirqs", ["cat", "/proc/softirqs"],
            ("           CPU0 CPU1\nNET_TX: 4 6\nNET_RX: 8 10\n"
             if after else "           CPU0 CPU1\nNET_TX: 1 2\nNET_RX: 3 4\n"), timestamp),
        raw("per_cpu", ["cat", "/proc/stat"],
            ("cpu0 20 0 8 40 0 0 3 0\ncpu1 19 0 7 41 0 0 4 0\n"
             if after else "cpu0 10 0 4 20 0 0 1 0\ncpu1 9 0 3 21 0 0 2 0\n"), timestamp),
        raw("cpu_count", ["nproc"], "2\n", timestamp),
        raw("clock_ticks", ["getconf", "CLK_TCK"], "100\n", timestamp),
        raw("guest_identity", ["hostname"], "cv5g-upf\n", timestamp,
            subject="cv5g-upf"),
        raw("cgroup_cpu", ["cat", "/sys/fs/cgroup/kubepods.slice/upf/cpu.stat"],
            ("usage_usec 200\nuser_usec 120\nsystem_usec 80\nnr_periods 20\nnr_throttled 2\nthrottled_usec 10\n"
             if after else "usage_usec 100\nuser_usec 60\nsystem_usec 40\nnr_periods 10\nnr_throttled 1\nthrottled_usec 4\n"),
            timestamp, scope="cgroup", subject="upf/container"),
        raw("qemu", ["ps", "-ww", "-p", "123", "-o", "args="],
            json.dumps({"vm": "cv5g-upf", "interface": "ens4", "netdevId": "net1",
                        "matchCount": 1, "frontendQueues": 2, "backendQueues": 2}),
            timestamp, scope="host", subject="cv5g-upf/net1"),
    ]
    ethtool = {
        "offload": (["ethtool", "-k", "ens4"],
                    "Features for ens4:\nrx-checksumming: on\ngeneric-segmentation-offload: off [fixed]\n"),
        "queue_capability": (["ethtool", "-l", "ens4"],
                    "Pre-set maximums:\nCombined: 2\nCurrent hardware settings:\nCombined: 2\n"),
        "ring": (["ethtool", "-g", "ens4"],
                 "Pre-set maximums:\nRX: 256\nTX: 256\nCurrent hardware settings:\nRX: 128\nTX: 128\n"),
        "driver_counters": (["ethtool", "-S", "ens4"],
                            f"NIC statistics:\nrx_queue_0_packets: {10 + add}\ntx_queue_0_packets: {20 + add}\n"),
    }
    for kind, (command, stdout) in ethtool.items():
        unsupported = kind in unsupported_kinds
        values.append(raw(kind, command, "" if unsupported else stdout, timestamp,
                          exit_code=1 if unsupported else 0,
                          stderr="netlink error: Operation not supported" if unsupported else "",
                          optional=True))
    return values


def snapshot(phase, timestamp, **kwargs):
    return {"schemaVersion": SCHEMA_VERSION, "phase": phase, "epoch": EPOCH,
            "identity": deepcopy(IDENTITY), "timestamp": timestamp,
            "observations": observations(timestamp, **kwargs)}


def external(timestamp, **extra):
    return {"timestamp": timestamp, "command": ["external-producer"], "exitCode": 0,
            "stdout": "{}", "stderr": "", "epoch": EPOCH, **extra}


def complete_run(*, unsupported_kinds=frozenset()):
    return {"schemaVersion": RUN_SCHEMA_VERSION, "runId": "run-1",
            "identity": deepcopy(IDENTITY),
            "configuration": {"requestedQueues": 2, "configurationHash": "sha256:abc"},
            "before": snapshot("before", 100, unsupported_kinds=unsupported_kinds),
            "after": snapshot("after", 120, after=True, unsupported_kinds=unsupported_kinds),
            "timing": {"startedAt": 99, "measurementStartedAt": 101,
                       "measurementFinishedAt": 119, "finishedAt": 121},
            "receiverResult": external(119, status="complete", receivedBps=8_000_000,
                                       receivedPps=800, lossPercent=.1, reorderedPackets=0,
                                       latencyLabel="application-rtt", p99LatencyMs=2.5),
            "cleanup": external(121, complete=True, residuals=[])}


def test_complete_schema_parsers_delta_and_truthful_claim_states():
    run = complete_run()
    result = validate_run_evidence(run, now=122)
    assert result["status"] == "complete"
    assert (result["configured"], result["read_back"], result["observed"], result["improved"]) == (True, True, True, False)
    assert result["claimState"] == "benchmark_complete"
    softnet = next(row for row in result["delta"]["observations"] if row["kind"] == "softnet")
    assert softnet["value"]["perCpu[0].dropped"] == 2
    assert softnet["value"]["perCpu[0].timeSqueeze"] == 1
    driver = next(row for row in result["delta"]["observations"] if row["kind"] == "driver_counters")
    assert driver["value"]["sections.NIC statistics.rx_queue_0_packets"] == 10
    assert parse_snapshot(run["before"])["observations"][0]["value"]["rxCount"] == 2


def test_optional_ethtool_unsupported_is_explicit_and_never_zero():
    record = command_record("offload", "guest", "cv5g-upf/ens4", EPOCH, 100,
                            ["ethtool", "-k", "ens4"], 1, "", "not supported", optional=True)
    assert record["state"] == "unsupported" and record["value"] is None
    result = validate_run_evidence(complete_run(unsupported_kinds={"offload"}), now=122)
    assert result["status"] == "complete" and result["observed"] is True


@pytest.mark.parametrize("kind", ["queue_capability", "ring", "driver_counters"])
def test_each_optional_ethtool_query_must_exist_before_and_after(kind):
    run = complete_run()
    for phase in ("before", "after"):
        run[phase]["observations"] = [row for row in run[phase]["observations"] if row["kind"] != kind]
    result = validate_run_evidence(run, now=122)
    assert result["status"] == "incomplete"
    assert any(f"{kind} capability evidence missing" in reason for reason in result["reasons"])


@pytest.mark.parametrize("kind", ["ring", "driver_counters"])
def test_each_optional_ethtool_query_may_be_explicitly_unsupported(kind):
    result = validate_run_evidence(complete_run(unsupported_kinds={kind}), now=122)
    assert result["status"] == "complete" and result["observed"] is True
    rows = [row for phase in ("before", "after") for row in parse_snapshot(
        complete_run(unsupported_kinds={kind})[phase])["observations"] if row["kind"] == kind]
    assert len(rows) == 2 and all(row["state"] == "unsupported" and row["value"] is None
                                  and row["exitCode"] == 1 and row["stderr"] for row in rows)


def test_active_queue_channel_must_be_observed_and_match_requested():
    unsupported = validate_run_evidence(complete_run(unsupported_kinds={"queue_capability"}), now=122)
    assert unsupported["status"] == "incomplete" and unsupported["read_back"] is False
    current = complete_run()
    for phase in ("before", "after"):
        row = next(value for value in current[phase]["observations"]
                   if value["kind"] == "queue_capability")
        row["stdout"] = row["stdout"].replace("Current hardware settings:\nCombined: 2",
                                               "Current hardware settings:\nCombined: 1")
    result = validate_run_evidence(current, now=122)
    assert result["status"] == "incomplete" and result["read_back"] is False
    maximum = complete_run()
    for phase in ("before", "after"):
        row = next(value for value in maximum[phase]["observations"]
                   if value["kind"] == "queue_capability")
        row["stdout"] = row["stdout"].replace("Pre-set maximums:\nCombined: 2",
                                               "Pre-set maximums:\nCombined: 1")
    assert validate_run_evidence(maximum, now=122)["status"] == "incomplete"


def test_guest_clock_ticks_are_required_and_stable():
    missing = complete_run()
    for phase in ("before", "after"):
        missing[phase]["observations"] = [row for row in missing[phase]["observations"]
                                           if row["kind"] != "clock_ticks"]
    assert validate_run_evidence(missing, now=122)["status"] == "incomplete"
    changed = complete_run()
    row = next(value for value in changed["after"]["observations"] if value["kind"] == "clock_ticks")
    row["stdout"] = "250\n"
    result = validate_run_evidence(changed, now=122)
    assert result["status"] == "incomplete"
    assert any("CLK_TCK" in reason for reason in result["reasons"])


def test_queue_capability_and_genuine_raw_zeroes_parse_without_invention():
    capability = command_record("queue_capability", "guest", "cv5g-upf/ens4", EPOCH, 100,
        ["ethtool", "-l", "ens4"], 0,
        "Pre-set maximums:\nRX: 0\nTX: 0\nOther: 0\nCombined: 2\nCurrent hardware settings:\nRX: 0\nTX: 0\nOther: 0\nCombined: 2\n", "", optional=True)
    assert capability["value"]["sections"]["Current hardware settings"]["Combined"] == 2
    udp = command_record("udp", "guest", "cv5g-upf/ens4", EPOCH, 100,
        ["cat", "/proc/net/snmp"], 0,
        "Udp: InDatagrams NoPorts InErrors OutDatagrams RcvbufErrors SndbufErrors\nUdp: 0 0 0 0 0 0\n", "")
    assert udp["state"] == "observed" and set(udp["value"].values()) == {0}


def test_qemu_readback_requires_one_explicit_targeted_nic_json_object():
    ambiguous_argv = raw("qemu", ["ps", "-ww", "-p", "123", "-o", "args="],
        "qemu-system-x86_64 -netdev tap,id=net0,queues=1 -netdev tap,id=net1,queues=2",
        100, scope="host", subject="cv5g-upf/net1")
    with pytest.raises(TelemetryValidationError, match="targeted QEMU NIC JSON"):
        parse_observation(ambiguous_argv)
    ambiguous_json = deepcopy(ambiguous_argv)
    ambiguous_json["stdout"] = json.dumps({"vm": "cv5g-upf", "interface": "ens4", "netdevId": "net1",
        "matchCount": 2, "frontendQueues": 2, "backendQueues": 2})
    with pytest.raises(TelemetryValidationError, match="ambiguous"):
        parse_observation(ambiguous_json)


def test_missing_command_result_stays_missing():
    record = command_record("udp", "guest", "cv5g-upf/ens4", EPOCH, 100,
                            ["cat", "/proc/net/snmp"], 2, "", "not found")
    assert record["state"] == "missing" and record["value"] is None


def test_counter_reset_or_wrap_is_rejected_instead_of_guessed():
    before, after = snapshot("before", 100), snapshot("after", 120, after=True)
    udp = next(row for row in after["observations"] if row["kind"] == "udp")
    udp["stdout"] = "Udp: InDatagrams NoPorts InErrors OutDatagrams RcvbufErrors SndbufErrors\nUdp: 1 0 0 1 0 0\n"
    with pytest.raises(TelemetryValidationError, match="reset or wrap"):
        derive_delta(before, after)


def test_mixed_epoch_and_stale_evidence_fail_closed():
    after = snapshot("after", 120, after=True)
    after["epoch"] = "other-epoch"
    for row in after["observations"]:
        row["epoch"] = "other-epoch"
    with pytest.raises(TelemetryValidationError, match="mixed telemetry epoch"):
        derive_delta(snapshot("before", 100), after)
    stale = validate_run_evidence(complete_run(), now=1000, max_age_seconds=300)
    assert stale["status"] == "incomplete" and any("stale run" in reason for reason in stale["reasons"])


def test_fabricated_zero_and_timestamp_substitution_are_rejected():
    fabricated = raw("udp", ["cat", "/proc/net/snmp"], "", 100)
    fabricated.update(state="observed", value={"InErrors": 0, "RcvbufErrors": 0})
    with pytest.raises(TelemetryValidationError, match="empty zero evidence"):
        parse_observation(fabricated)
    mixed = snapshot("before", 100)
    mixed["observations"][0]["timestamp"] = 1000
    with pytest.raises(TelemetryValidationError, match="stale snapshot"):
        parse_snapshot(mixed)


@pytest.mark.parametrize("command", [
    ["cat", "/proc/net/softnet_stat"],
    ["sudo", "-n", "--", "cat", "/sys/fs/cgroup/kubepods.slice/upf/cpu.stat"],
    ["ls", "-1", "/sys/class/net/ens4/queues"],
    ["ethtool", "-S", "ens4"],
    ["ip", "-j", "-s", "link", "show", "dev", "ens4"],
    ["kubectl", "get", "pod", "upf", "-o", "json"],
])
def test_read_only_command_allowlist_accepts_only_bounded_queries(command):
    assert validate_read_only_command(command) == tuple(command)


@pytest.mark.parametrize("command", [
    ["sysctl", "-w", "net.core.netdev_max_backlog=10000"],
    ["ethtool", "-L", "ens4", "combined", "2"],
    ["ethtool", "-K", "ens4", "gro", "on"],
    ["ethtool", "-G", "ens4", "rx", "4096"],
    ["ethtool", "-N", "ens4", "rx-flow-hash", "udp4", "sdfn"],
    ["sh", "-c", "echo ff > /sys/class/net/ens4/queues/rx-0/rps_cpus"],
    ["cat", "/proc/interrupts;reboot"],
    ["kubectl", "patch", "deployment", "upf"],
    ["kubectl", "exec", "upf", "--", "cat", "/proc/stat"],
    ["qemu-system-x86_64", "-monitor", "stop"],
])
def test_command_allowlist_rejects_all_write_mutation_and_shell_forms(command):
    with pytest.raises(TelemetryValidationError):
        validate_read_only_command(command)


@pytest.mark.parametrize("missing", ["receiver", "drop", "queue", "identity", "timing", "cleanup"])
def test_completeness_requires_receiver_drop_queue_identity_timing_and_cleanup(missing):
    run = complete_run()
    if missing == "receiver":
        run.pop("receiverResult")
    elif missing == "drop":
        for phase in ("before", "after"):
            run[phase]["observations"] = [row for row in run[phase]["observations"] if row["kind"] != "softnet"]
    elif missing == "queue":
        for phase in ("before", "after"):
            run[phase]["observations"] = [row for row in run[phase]["observations"] if row["kind"] != "queue_inventory"]
    elif missing == "identity":
        run["identity"].pop("interfaceEpoch")
    elif missing == "timing":
        run.pop("timing")
    else:
        run.pop("cleanup")
    result = validate_run_evidence(run, now=122)
    assert result["status"] == "incomplete" and result["observed"] is False and result["reasons"]


def test_changed_queue_or_offload_readback_is_incomplete():
    queues = complete_run()
    row = next(row for row in queues["after"]["observations"] if row["kind"] == "queue_inventory")
    row["stdout"] = "rx-0\ntx-0\n"
    assert validate_run_evidence(queues, now=122)["status"] == "incomplete"
    offload = complete_run()
    row = next(row for row in offload["after"]["observations"] if row["kind"] == "offload")
    row["stdout"] = "Features for ens4:\nrx-checksumming: off\ngeneric-segmentation-offload: off [fixed]\n"
    result = validate_run_evidence(offload, now=122)
    assert result["status"] == "incomplete" and any("offload readback changed" in reason for reason in result["reasons"])


@pytest.mark.parametrize("kind,old,new", [
    ("queue_capability", "Combined: 2", "Combined: 1"),
    ("ring", "RX: 128", "RX: 64"),
])
def test_observed_static_ethtool_capability_must_compare_equal(kind, old, new):
    run = complete_run()
    row = next(row for row in run["after"]["observations"] if row["kind"] == kind)
    row["stdout"] = row["stdout"].replace(old, new, 1)
    result = validate_run_evidence(run, now=122)
    assert result["status"] == "incomplete"
    assert any(f"{kind} readback changed" in reason for reason in result["reasons"])
