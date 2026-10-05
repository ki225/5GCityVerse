import json
from copy import deepcopy
import subprocess

import pytest

from backend.onprem.runtime.free_ran_ue import INIT_IMAGE, UE_IMAGE, FreeRanKubeadmDriver, pod_manifest
from backend.onprem.runtime.kubeadm import configured_driver
from backend.onprem.runtime.ue import EvidenceUnavailable, allocate, shards


def test_manifest_uses_pinned_free_ran_ue_and_secret_only_in_init_container():
    shard = shards(allocate({"embb": 50, "urllc": 0, "mmtc": 0, "v2x": 0}))[0]
    pod = pod_manifest(9, 0, shard, "free5gc-onprem")
    assert pod["metadata"]["annotations"]["cityverse.io/supis"] == json.dumps(shard["supis"])
    assert pod["spec"]["terminationGracePeriodSeconds"] == 180
    assert pod["spec"]["initContainers"][0]["image"] == INIT_IMAGE
    assert pod["spec"]["containers"][0]["image"] == UE_IMAGE
    assert pod["spec"]["containers"][0]["args"] == [
        "exec ./free-ran-ue ue -c /run/fru/ue.json -n 50 -p 1"]
    env = {row["name"]: row["value"] for row in pod["spec"]["initContainers"][0]["env"]}
    assert env == {"GROUP": "0", "SST": "1", "SD": "000001",
                   "MSIN": "0100000001", "GNB_HOST": "gnb-embb"}
    assert "encPermanentKey" not in json.dumps(pod["metadata"])
    assert "cityverse-ue-credentials" in json.dumps(pod["spec"]["volumes"])


def test_manifest_rejects_group_boundary_and_noncontiguous_allocation():
    shard = shards(allocate({"embb": 251, "urllc": 0, "mmtc": 0, "v2x": 0}))[-1]
    assert shard["credentialGroup"] == 1
    pod = pod_manifest(10, 2, shard, "free5gc-onprem", gnb_host="cv-fru-gnb-embb")
    env = {row["name"]: row["value"] for row in pod["spec"]["initContainers"][0]["env"]}
    assert env["GROUP"] == "1"
    assert env["MSIN"] == "0100000251"
    for bad in ({**shard, "credentialGroup": 0},
                {**shard, "supis": [shard["supis"][0], "imsi-208930100000253"]}):
        with pytest.raises(ValueError):
            pod_manifest(10, 2, bad, "free5gc-onprem")


def test_driver_gracefully_retires_exact_owned_pod_without_nr_cli():
    shard = shards(allocate({"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0}))[0]
    pod = pod_manifest(9, 0, shard, "free5gc-onprem")
    pod["metadata"]["uid"] = "owned-uid"
    pod["status"] = {"phase": "Running"}
    driver = FreeRanKubeadmDriver("cityverse-kubeadm-lab", batch_size=50)
    calls = []
    def kubectl(*args, **kwargs):
        calls.append((args, kwargs))
        if args[:2] == ("get", "pod"):
            return deepcopy(pod)
        return {}
    driver.kubectl = kubectl
    assert driver.retire_owned_pod(pod, {"ues": []}) == "graceful_deregistration_requested"
    assert len(calls) == 2
    assert calls[1][0][:2] == ("delete", "--raw")
    assert calls[1][1]["body"]["preconditions"] == {"uid": "owned-uid"}
    assert "gracePeriodSeconds" not in calls[1][1]["body"]
    assert all("nr-cli" not in str(call) for call in calls)


def test_driver_refuses_changed_process_before_term():
    shard = shards(allocate({"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0}))[0]
    pod = pod_manifest(9, 0, shard, "free5gc-onprem")
    pod["metadata"]["uid"] = "owned-uid"
    pod["status"] = {"phase": "Running"}
    driver = FreeRanKubeadmDriver("cityverse-kubeadm-lab", batch_size=50)
    changed = deepcopy(pod)
    changed["spec"]["containers"][0]["image"] = "wrong-image"
    driver.kubectl = lambda *args, **kwargs: changed
    with pytest.raises(EvidenceUnavailable, match="Pod/process fence changed"):
        driver.retire_owned_pod(pod, {"ues": []})


@pytest.mark.parametrize("embb_rows,valid", [
    ([], True),
    ([{"imsi": "imsi-208930100000001"}], True),
    ([{"imsi": "208930100000001"}], True),
    ([{"imsi": "imsi-208930100000001"}, {"imsi": "208930100000001"}], False),
    ([{"imsi": "imsi-short"}], False),
    (["imsi-208930100000001"], False),
])
def test_driver_gnb_context_count_reads_each_live_api_with_uid_fence(embb_rows, valid):
    driver = FreeRanKubeadmDriver("cityverse-kubeadm-lab")
    names = ("embb", "urllc", "mmtc", "v2x")
    pods = []
    for name in names:
        pods.append({"metadata": {"name": f"gnb-{name}-pod", "uid": f"uid-{name}",
                                   "namespace": "free5gc-onprem"},
                     "spec": {"containers": [{"name": f"gnb-{name}"}]},
                     "status": {"phase": "Running", "containerStatuses": [
                         {"name": f"gnb-{name}", "restartCount": 0,
                          "containerID": "containerd://" + "a" * 64}]}})
    def kubectl(*args):
        if args == ("get", "pods", "-o", "json"):
            return {"items": deepcopy(pods)}
        return deepcopy(next(row for row in pods if row["metadata"]["name"] == args[2]))
    timeouts = []
    def runner(command, **_kwargs):
        timeouts.append(_kwargs['timeout'])
        pod_name = command[command.index("exec") + 1]
        name = pod_name.removeprefix("gnb-").removesuffix("-pod")
        from backend.onprem.runtime.ue import SLICES
        payload = {"gnbInfo": {"gnbName": f"cv-fru-{name}", "plmnId": "20893",
                               "snssai": {"sst": str(SLICES[name]["sst"]),
                                          "sd": SLICES[name]["sd"]},
                               "ranUeList": embb_rows if name == "embb" else []}}
        return subprocess.CompletedProcess(command, 0, json.dumps(payload), "")
    driver.kubectl, driver.runner = kubectl, runner
    if not valid:
        with pytest.raises(EvidenceUnavailable, match="context list malformed"):
            driver.observe_gnb_contexts()
        return
    proof = driver.observe_gnb_contexts()
    assert proof["source"] == "free-ran-ue-gnb-api-ue-count"
    assert set(proof["readouts"]) == set(names)
    assert proof["readouts"]["embb"]["ueCount"] == len(embb_rows)
    assert proof["readouts"]["embb"]["supis"] == sorted(
        "imsi-" + row["imsi"].removeprefix("imsi-") for row in embb_rows)
    assert all(proof["readouts"][name]["supis"] == [] for name in names[1:])
    assert all(proof["readouts"][name]["ueCount"] == 0 for name in names[1:])
    assert timeouts == [12] * 4
    driver.observe_gnb_contexts(exec_timeout=30)
    assert timeouts[4:] == [30] * 4
    driver.observe_gnb_contexts(exec_timeout=30, parallel=True)
    assert sorted(timeouts[8:]) == [30] * 4
    with pytest.raises(ValueError, match="timeout"):
        driver.observe_gnb_contexts(exec_timeout=31)


@pytest.mark.parametrize("fault,expected", [
    ("timeout", ("embb", "infoExec", "TimeoutExpired", "operation_timeout")),
    ("json", ("embb", "schema", "JSONDecodeError", "invalid_json")),
    ("schema", ("embb", "schema", "EvidenceUnavailable", "info_schema_invalid")),
    ("uid", ("embb", "fence", "EvidenceUnavailable", "pod_uid_fence_unavailable")),
])
def test_gnb_diagnostic_identifies_failure_without_raw_output(fault, expected):
    driver = FreeRanKubeadmDriver("cityverse-kubeadm-lab")
    names = ("embb", "urllc", "mmtc", "v2x")
    pods = [{"metadata": {"name": f"gnb-{name}-pod", "uid": f"uid-{name}",
                          "namespace": "free5gc-onprem"},
             "spec": {"containers": [{"name": f"gnb-{name}"}]},
             "status": {"phase": "Running", "containerStatuses": [
                 {"name": f"gnb-{name}", "restartCount": 0,
                  "containerID": "containerd://" + "a" * 64}]}} for name in names]
    def kubectl(*args):
        if args == ("get", "pods", "-o", "json"):
            return {"items": deepcopy(pods)}
        pod = deepcopy(next(row for row in pods if row["metadata"]["name"] == args[2]))
        if fault == "uid" and args[2] == "gnb-embb-pod":
            pod["metadata"]["uid"] = "changed-secret-uid"
        return pod
    def runner(command, **_kwargs):
        name = command[command.index("exec") + 1].removeprefix("gnb-").removesuffix("-pod")
        if name == "embb" and fault == "timeout":
            raise subprocess.TimeoutExpired(command, 12, output="SECRET-RESPONSE")
        if name == "embb" and fault == "json":
            return subprocess.CompletedProcess(command, 0, "SECRET-BAD-JSON", "SECRET-STDERR")
        from backend.onprem.runtime.ue import SLICES
        payload = {"gnbInfo": {"gnbName": "bad-name" if name == "embb" and fault == "schema" else f"cv-fru-{name}",
                               "plmnId": "20893", "snssai": {"sst": str(SLICES[name]["sst"]),
                                                             "sd": SLICES[name]["sd"]},
                               "ranUeList": []}}
        return subprocess.CompletedProcess(command, 0, json.dumps(payload), "")
    driver.kubectl, driver.runner = kubectl, runner
    with pytest.raises(EvidenceUnavailable):
        driver.observe_gnb_contexts(parallel=True)
    diagnostic = driver.last_gnb_diagnostic
    assert tuple(diagnostic.values()) == expected
    assert set(diagnostic) == {"name", "phase", "errorType", "reasonCode"}
    assert driver.last_gnb_diagnostics[0] == diagnostic
    assert "SECRET" not in json.dumps(diagnostic)


def test_configured_driver_defaults_to_free_ran_and_rejects_legacy_backend(monkeypatch):
    monkeypatch.setenv("CITYVERSE_ONPREM_UE_MUTATIONS_ENABLED", "true")
    monkeypatch.setenv("CITYVERSE_ONPREM_KUBE_CONTEXT", "cityverse-kubeadm-lab")
    monkeypatch.delenv("CITYVERSE_ONPREM_RAN_BACKEND", raising=False)
    driver = configured_driver()
    assert isinstance(driver, FreeRanKubeadmDriver)
    assert driver.image == UE_IMAGE
    monkeypatch.setenv("CITYVERSE_ONPREM_RAN_BACKEND", "invalid")
    with pytest.raises(ValueError, match="Only free-ran-ue"):
        configured_driver()
