import copy
import json
from types import SimpleNamespace

import pytest

from backend.onprem_kubeadm import KubeadmDriver, TRAFFIC_IMAGE
from backend.onprem_policy import PolicyBlocked
from backend.onprem_policy_traffic import IperfCapabilityTraffic, receiver_summary, sender_summary, native_qos_enabled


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
                      "test_start": {"protocol": "UDP", "reverse": reverse}},
            "end": {"sum_sent": {"sender": True, "bits_per_second": 3999000,"seconds":10,"bytes":5000000,"packets":3700},
                    "sum_received": {"sender": False, "bits_per_second": 1234567,
                     "seconds": 10, "bytes": 1234, "packets": 100, "lost_packets": 2}}}


@pytest.mark.parametrize("value", [None, True, -1, float("nan"), float("inf")])
def test_bad_receiver_metrics(value):
    raw = report()
    raw["end"]["sum_received"]["bits_per_second"] = value
    with pytest.raises(PolicyBlocked): receiver_summary(raw)


def test_sender_summary_not_receiver_proof():
    raw = report()
    raw["end"]["sum_received"]["sender"] = True
    with pytest.raises(PolicyBlocked): receiver_summary(raw)


@pytest.mark.parametrize("direction", ["ul", "dl"])
def test_actual_command_binding_and_raw_receiver(direction, monkeypatch):
    monkeypatch.setattr("backend.onprem_policy_traffic.time.sleep", lambda _: None)
    binding = {"supi": "imsi-208930100000001", "ip": "10.101.0.1", "tun": "uesimtun0", "podUid": "ue-uid", "generation": 1}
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
            data = [{"ifname": "uesimtun0", "addr_info": [{"local": binding["ip"]}]}]
        elif "--version" in command:
            return SimpleNamespace(returncode=0, stdout="iperf 3.20")
        else:
            data = report(reverse=int(direction == "dl"))
        return SimpleNamespace(returncode=0, stdout=json.dumps(data))
    traffic = IperfCapabilityTraffic("kubectl", "explicit.cfg", "onprem-test", runner=runner)
    result = traffic.sample(binding, "cv-ue-g1-0", "n6-embb-test", "n6-uid", "172.22.61.20", 5201,
                            direction=direction, guard=lambda _: True)
    assert result["receivedMbps"] == 1.234567 and result["offeredTargetMbps"] == 4
    assert result["offeredObservedMbps"] == 3.999
    client = next(c for c in calls if "--bind-dev" in c)
    assert client[client.index("--bind-dev") + 1] == "uesimtun0"
    assert client[client.index("-B") + 1] == binding["ip"]
    assert ("-R" in client) is (direction == "dl")
    assert all("--kubeconfig" in c and "--context" in c for c in calls)


def test_missing_sidecar_or_replaced_pod_stops_before_traffic():
    runner = lambda *a, **kw: SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "other"}}))
    traffic = IperfCapabilityTraffic("kubectl", "explicit.cfg", "onprem-test", runner=runner)
    with pytest.raises(PolicyBlocked): traffic.pod("cv-ue-g1-0", "expected")


@pytest.mark.parametrize("value", [None,True,0,-1,float("nan")])
def test_actual_sender_rate_cannot_be_target_or_invalid(value):
    raw=report()
    raw["end"]["sum_sent"]["bits_per_second"]=value
    with pytest.raises(PolicyBlocked): sender_summary(raw)
