import copy
import json
from types import SimpleNamespace

import pytest

from backend.onprem.runtime.kubeadm import KubeadmDriver, TRAFFIC_IMAGE
from backend.onprem.policy.policy import PolicyBlocked
from backend.onprem.policy.policy_traffic import IperfCapabilityTraffic, ReceiverWindowBlocked, UDP_PAYLOAD_BYTES, receiver_summary, sender_summary, native_qos_enabled, sender_window_diagnostic


def test_actual_gtp5g_procfs_qos_format():
    assert native_qos_enabled("QoS Enable: 1\n") is True
    assert native_qos_enabled("QoS Enable: 0\n") is False
    for value in ("1", "QoS Enable: 2", "prefix QoS Enable: 1", "QoS Enable: 1\nunknown"):
        with pytest.raises(PolicyBlocked):
            native_qos_enabled(value)


def test_optional_traffic_sidecar_does_not_change_ue():
    shard = {"slice": "embb", "credentialGroup": 0, "supis": ["imsi-208930100000001"]}
    old = KubeadmDriver("onprem-test").pod_manifest(1, 0, shard)
    new = KubeadmDriver("onprem-test", traffic_enabled=True).pod_manifest(1, 0, shard)
    assert old["spec"]["containers"][0] == new["spec"]["containers"][0]
    traffic = new["spec"]["containers"][1]
    assert traffic["image"] == TRAFFIC_IMAGE and "sha256:" in traffic["image"]
    assert traffic["securityContext"]["capabilities"] == {"drop": ["ALL"], "add": ["NET_RAW"]}
    assert traffic["securityContext"]["readOnlyRootFilesystem"] is True
    assert new["spec"]["automountServiceAccountToken"] is False


def report(ip="10.101.0.1", endpoint="172.22.61.20", reverse=0):
    return {"start": {"connected": [{"local_host": ip, "remote_host": endpoint}],
                      "test_start": {"protocol": "UDP", "reverse": reverse, "blksize": UDP_PAYLOAD_BYTES}},
            "end": {"sum_sent": {"sender": True, "bits_per_second": 3999000,"seconds":10,"bytes":5000000,"packets":3700},
                    "sum_received": {"sender": False, "bits_per_second": 1234567,
                     "seconds": 10, "bytes": 1234, "packets": 100, "lost_packets": 2}}}


@pytest.mark.parametrize("value", [None, True, -1, float("nan"), float("inf")])
def test_bad_receiver_metrics(value):
    raw = report()
    raw["end"]["sum_received"]["bits_per_second"] = value
    with pytest.raises(PolicyBlocked): receiver_summary(raw)


@pytest.mark.parametrize("field,value,flag", [
    ("seconds", 0, "secondsNonpositive"),
    ("packets", 0, "packetsNonpositive"),
    ("lost_packets", 101, "lossExceedsPackets"),
    ("lost_packets", 100, "noDeliveredPackets"),
    ("bytes", 0, "bytesNonpositive"),
    ("bits_per_second", 0, "rateNonpositive"),
])
def test_receiver_requires_actual_delivery_and_bounded_diagnostic(field, value, flag):
    raw = report()
    raw["end"]["sum_received"][field] = value
    with pytest.raises(ReceiverWindowBlocked) as caught:
        receiver_summary(raw)
    diagnostic = caught.value.diagnostic
    assert diagnostic[flag] is True
    assert diagnostic["packets"] == raw["end"]["sum_received"]["packets"]
    assert set(diagnostic) == {"secondsNonpositive", "packetsNonpositive", "lossExceedsPackets",
                               "noDeliveredPackets", "bytesNonpositive", "rateNonpositive",
                               "seconds", "packets", "lostPackets", "receivedBytes", "bitsPerSecond"}


def test_sender_diagnostic_contains_only_bounded_numbers():
    row = report()["end"]["sum_sent"]
    assert sender_window_diagnostic(row) == {
        "seconds": 10, "packets": 3700, "sentBytes": 5000000, "bitsPerSecond": 3999000}
    row["bytes"] = 1_000_000_001
    assert sender_window_diagnostic(row)["sentBytes"] is None


def test_sender_summary_not_receiver_proof():
    raw = report()
    raw["end"]["sum_received"]["sender"] = True
    with pytest.raises(PolicyBlocked): receiver_summary(raw)


@pytest.mark.parametrize("direction", ["ul", "dl"])
@pytest.mark.parametrize("tun", ["uesimtun0", "ueTun0"])
@pytest.mark.parametrize("reported_blksize", [UDP_PAYLOAD_BYTES, 1448])
def test_actual_command_binding_and_raw_receiver(direction, tun, reported_blksize, monkeypatch):
    monkeypatch.setattr("backend.onprem.policy.policy_traffic.time.sleep", lambda _: None)
    binding = {"supi": "imsi-208930100000001", "ip": "10.101.0.1", "tun": tun, "podUid": "ue-uid", "generation": 1}
    shard = {"slice": "embb", "credentialGroup": 0, "supis": [binding["supi"]]}
    pod = KubeadmDriver("onprem-test", traffic_enabled=True).pod_manifest(1, 0, shard)
    pod["metadata"]["uid"] = "ue-uid"
    receiver = copy.deepcopy(pod)
    receiver["metadata"]["uid"] = "n6-uid"
    calls = []
    def runner(command, **kwargs):
        calls.append(command)
        if "get" in command:
            data = receiver if "n6-embb-test" in command else pod
        elif "ip" in command:
            data = [{"ifname": tun, "addr_info": [{"local": binding["ip"]}]}]
        elif "--version" in command:
            return SimpleNamespace(returncode=0, stdout="iperf 3.20")
        else:
            data = report(reverse=int(direction == "dl"))
            data["start"]["test_start"]["blksize"] = reported_blksize
        return SimpleNamespace(returncode=0, stdout=json.dumps(data))
    traffic = IperfCapabilityTraffic("kubectl", "explicit.cfg", "onprem-test", runner=runner)
    if reported_blksize != UDP_PAYLOAD_BYTES:
        with pytest.raises(PolicyBlocked, match="Unexpected traffic direction/protocol"):
            traffic.sample(binding, "cv-ue-g1-0", "n6-embb-test", "n6-uid", "172.22.61.20", 5201,
                           direction=direction, guard=lambda _: True)
        return
    result = traffic.sample(binding, "cv-ue-g1-0", "n6-embb-test", "n6-uid", "172.22.61.20", 5201,
                            direction=direction, guard=lambda _: True)
    assert result["receivedMbps"] == 1.234567 and result["offeredTargetMbps"] == 4
    assert result["offeredObservedMbps"] == 3.999
    client = next(c for c in calls if "--bind-dev" in c)
    assert client[client.index("--bind-dev") + 1] == tun
    assert client[client.index("-B") + 1] == binding["ip"]
    assert client[client.index("-l") + 1] == "1200"
    assert ("-R" in client) is (direction == "dl")
    assert all("--kubeconfig" in c and "--context" in c for c in calls)


def test_reverse_dl_failure_retains_safe_server_sender_counts(monkeypatch):
    monkeypatch.setattr("backend.onprem.policy.policy_traffic.time.sleep", lambda _: None)
    binding = {"supi": "imsi-208930100000001", "ip": "10.101.0.1", "tun": "ueTun0",
               "podUid": "ue-uid", "generation": 1}
    shard = {"slice": "embb", "credentialGroup": 0, "supis": [binding["supi"]]}
    pod = KubeadmDriver("onprem-test", traffic_enabled=True).pod_manifest(1, 0, shard)
    pod["metadata"]["uid"] = "ue-uid"
    n6 = copy.deepcopy(pod)
    n6["metadata"]["uid"] = "n6-uid"
    def runner(command, **kwargs):
        if "get" in command:
            data = n6 if "n6-embb-test" in command else pod
        elif "ip" in command:
            data = [{"ifname": "ueTun0", "addr_info": [{"local": binding["ip"]}]}]
        elif "--version" in command:
            return SimpleNamespace(returncode=0, stdout="iperf 3.20")
        else:
            data = report(reverse=1)
            if "cv-ue-g1-0" in command:
                data["end"]["sum_received"].update(bytes=0, bits_per_second=0, lost_packets=100)
        return SimpleNamespace(returncode=0, stdout=json.dumps(data))
    traffic = IperfCapabilityTraffic("kubectl", "explicit.cfg", "onprem-test", runner=runner)
    with pytest.raises(ReceiverWindowBlocked) as caught:
        traffic.sample(binding, "cv-ue-g1-0", "n6-embb-test", "n6-uid", "172.22.61.20", 5201,
                       direction="dl", guard=lambda _: True)
    assert caught.value.diagnostic["noDeliveredPackets"] is True
    assert caught.value.diagnostic["serverSender"] == {
        "seconds": 10, "packets": 3700, "sentBytes": 5000000, "bitsPerSecond": 3999000}


def test_missing_sidecar_or_replaced_pod_stops_before_traffic():
    runner = lambda *a, **kw: SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "other"}}))
    traffic = IperfCapabilityTraffic("kubectl", "explicit.cfg", "onprem-test", runner=runner)
    with pytest.raises(PolicyBlocked): traffic.pod("cv-ue-g1-0", "expected")


@pytest.mark.parametrize("value", [None,True,0,-1,float("nan")])
def test_actual_sender_rate_cannot_be_target_or_invalid(value):
    raw=report()
    raw["end"]["sum_sent"]["bits_per_second"]=value
    with pytest.raises(PolicyBlocked): sender_summary(raw)
