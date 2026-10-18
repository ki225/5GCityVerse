"""Offline RAN release proof tests; no live Kubernetes acceptance claim."""
import asyncio
import json
import subprocess
import time
from copy import deepcopy
from types import SimpleNamespace

import pytest

from backend.onprem.runtime.kubeadm import KubeadmDriver
from backend.onprem.runtime.round_resources import NativeRoundResources
from backend.onprem.runtime.errors import ReleaseProofBlocked
from backend.onprem.runtime.ue import SLICES, EvidenceUnavailable, timestamp
from test.subsystems.onprem.native_round_fixtures import rendered_n6_pods


def gnb_pod(name, uid=None, container_id=None, restart=0):
    return {"metadata": {"name": "gnb-" + name + "-replica", "namespace": "free5gc-onprem",
                         "uid": uid or "uid-gnb-" + name},
            "spec": {"containers": [{"name": "gnb-" + name}]},
            "status": {"phase": "Running", "containerStatuses": [{
                "name": "gnb-" + name,
                "containerID": container_id or "containerd://" + str(list(SLICES).index(name) + 1) * 64,
                "restartCount": restart}]}}


class Runner:
    def __init__(self, counts=None, pods=None, mutate_after=None, timeout=False):
        self.counts = counts or dict.fromkeys(SLICES, 0)
        self.pods = [*(pods or [gnb_pod(name) for name in SLICES]), *rendered_n6_pods()]
        self.mutate_after = mutate_after
        self.timeout = timeout

    def __call__(self, command, **kwargs):
        if self.timeout and command[-1] == "--dump":
            raise subprocess.TimeoutExpired(command, kwargs.get("timeout", 0))
        if command[0] == "kubectl" and command[5:9] == ["get", "pods", "-o", "json"]:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": self.pods}))
        if command[0] == "kubectl" and command[5:7] == ["get", "pod"]:
            pod = next(p for p in self.pods if p["metadata"]["name"] == command[7])
            if self.mutate_after and command[7] == "gnb-embb-replica":
                pod = self.mutate_after(deepcopy(pod))
            return SimpleNamespace(returncode=0, stdout=json.dumps(pod))
        if command[0] == "kubectl" and command[5] == "exec":
            name = command[6][4:].split("-replica")[0]
            if command[-1] == "--dump":
                return SimpleNamespace(returncode=0, stdout="UERANSIM-gnb-" + name + "\n")
            if command[-1] == "ue-count":
                return SimpleNamespace(returncode=0, stdout=str(self.counts[name]) + "\n")
        return SimpleNamespace(returncode=1, stdout="")


def driver(runner):
    return KubeadmDriver("cityverse-kubeadm-lab", runner=runner)


def evidence():
    return {"generation": 7, "observedAt": timestamp(), "ues": [],
            "sources": {k: {"available": True, "observedAt": timestamp(), "inventoryComplete": False}
                        for k in ("ue", "amf", "smf", "upf")}}


def resources(kube):
    controller = SimpleNamespace(
        driver=kube,
        store=SimpleNamespace(current=lambda: {"generation": 7, "desired": dict.fromkeys(SLICES, 0)}),
        adapter=SimpleNamespace(observe_release=lambda generation: deepcopy(evidence())))
    return NativeRoundResources(controller, SimpleNamespace(_run=lambda args: "absent", pod=lambda *args: None),
                                policy_quiet=lambda: True,
                                pcf_absence=lambda _: {
                                    # Explicit synthetic upstream proof isolates the RAN gate.
                                    # This is not a live/global SM policy inventory claim.
                                    "source": "native-pcf-known-round", "available": True,
                                    "observedAt": timestamp(), "knownRoundAbsent": True,
                                    "globalSmInventoryComplete": False})


@pytest.mark.parametrize("fault", ["missing", "residual", "stale"])
def test_pcf_guard_still_blocks_before_zero_ran(fault):
    value = resources(driver(Runner()))
    if fault == "missing":
        value.pcf_absence = None
    else:
        proof = value.pcf_absence(None)
        if fault == "residual":
            proof["knownRoundAbsent"] = False
        else:
            proof["observedAt"] = timestamp(time.time() - 16)
        value.pcf_absence = lambda _: proof
    with pytest.raises(ReleaseProofBlocked) as error:
        value._release_proof(None)
    assert error.value.code == ("release.pcf_policies_remain" if fault == "residual"
                                else "release.pcf_observation_unavailable")


def test_release_and_baseline_require_four_zero_ran_contexts():
    proof = resources(driver(Runner()))._release_proof(None)
    assert proof["uesReleased"] is True
    assert proof["ranContextProof"]["counts"] == dict.fromkeys(SLICES, 0)
    assert asyncio.run(resources(driver(Runner())).baseline()) is True


def test_ran_residual_280_blocks_release_and_baseline():
    counts = dict.fromkeys(SLICES, 0)
    counts["embb"] = 280
    with pytest.raises(ReleaseProofBlocked) as error:
        resources(driver(Runner(counts)))._release_proof(None)
    assert error.value.code == "release.ran_contexts_remain"
    with pytest.raises(ReleaseProofBlocked):
        asyncio.run(resources(driver(Runner(counts))).baseline())


def test_timeout_or_unavailable_ran_context_blocks_release():
    with pytest.raises(ReleaseProofBlocked) as error:
        resources(driver(Runner(timeout=True)))._release_proof(None)
    assert error.value.code == "release.ran_context_unavailable"


def test_partial_missing_ran_context_blocks_release_before_zero_claim():
    pods = [gnb_pod(name) for name in list(SLICES)[:-1]]
    with pytest.raises(ReleaseProofBlocked) as error:
        resources(driver(Runner(pods=pods)))._release_proof(None)
    assert error.value.code == "release.ran_context_unavailable"


def test_uid_container_or_restart_epoch_change_blocks_release():
    def mutate(pod):
        pod["metadata"]["uid"] = "replacement"
        return pod
    with pytest.raises(EvidenceUnavailable):
        driver(Runner(mutate_after=mutate)).observe_gnb_contexts()


def test_stale_ran_zero_proof_is_not_reused(monkeypatch):
    stale = {"source": "native-gnb-nr-cli-ue-count", "scope": "four-kubeadm-gnb-pods",
             "observedAt": timestamp(time.time() - 16),
             "readouts": {name: {"ueCount": 0, "observedAt": timestamp(time.time() - 16)}
                          for name in SLICES}}
    kube = SimpleNamespace(kubectl=lambda *a: {"items": rendered_n6_pods()}, namespace="free5gc-onprem",
                           observe_gnb_contexts=lambda: stale)
    with pytest.raises(ReleaseProofBlocked) as error:
        resources(kube)._release_proof(None)
    assert error.value.code == "release.ran_context_unavailable"
