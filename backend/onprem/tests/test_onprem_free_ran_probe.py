from copy import deepcopy
from threading import Event
import json
import subprocess
import time

import pytest

from backend.onprem.evidence.free_ran_probe import FreeRanTunProber
from backend.onprem.runtime.ue import EvidenceUnavailable


SUPI = "imsi-208930100000001"


class Driver:
    context = "cityverse-kubeadm-lab"
    namespace = "free5gc-onprem"

    def __init__(self, pod):
        self.pod = pod

    def kubectl(self, *args):
        assert args == ("get", "pod", "cv-ue-g1-0", "-o", "json")
        return deepcopy(self.pod)


def owned_pod():
    return {"metadata": {"name": "cv-ue-g1-0", "uid": "pod-uid",
            "labels": {"cityverse.io/managed-by": "onprem-ue-controller",
                       "cityverse.io/generation": "1"},
            "annotations": {"cityverse.io/supis": json.dumps([SUPI])}},
            "status": {"phase": "Running"}}


def request():
    return {"supi": SUPI, "smf": {"established": True, "sessionId": "10",
                                 "ip": "10.101.0.2"}, "endpoint": "172.22.61.20"}


def test_probe_requires_per_supi_log_exact_tun_ip_and_actual_n6_reply():
    pod = owned_pod()
    calls = []
    def runner(command, **_kwargs):
        calls.append(command)
        if "logs" in command:
            output = "UE 208930100000001 PDU session establishment complete\n"
        elif "ip" in command:
            output = json.dumps([{"ifname": "ueTun0", "addr_info": [{"local": "10.101.0.2"}]}])
        else:
            output = SUPI + "\tueTun0\t0\n"
        return subprocess.CompletedProcess(command, 0, output, "")
    rows = FreeRanTunProber(Driver(pod), runner).probe_pod(
        pod, [request()], cancel=Event(), deadline=time.monotonic() + 30)
    assert len(rows) == 1
    assert rows[0]["ue"]["tun"] == "ueTun0"
    assert rows[0]["traffic"]["received"] == 1
    assert len(calls) == 3


def test_probe_rejects_missing_real_pdu_completion():
    pod = owned_pod()
    def runner(command, **_kwargs):
        return subprocess.CompletedProcess(command, 0, "", "")
    with pytest.raises(EvidenceUnavailable, match="PDU completion"):
        FreeRanTunProber(Driver(pod), runner).probe_pod(
            pod, [request()], cancel=Event(), deadline=time.monotonic() + 30)


def test_probe_fails_closed_on_malformed_native_smf_ip():
    pod = owned_pod()
    def runner(command, **_kwargs):
        if "logs" in command:
            output = "UE 208930100000001 PDU session establishment complete\n"
        else:
            output = json.dumps([{"ifname": "ueTun0", "addr_info": [{"local": "10.101.0.2"}]}])
        return subprocess.CompletedProcess(command, 0, output, "")
    malformed = request()
    malformed["smf"]["ip"] = "not-an-ip"
    with pytest.raises(EvidenceUnavailable, match="IPv4 address malformed"):
        FreeRanTunProber(Driver(pod), runner).probe_pod(
            pod, [malformed], cancel=Event(), deadline=time.monotonic() + 30)
