import json
import subprocess

from backend.onprem.operations.diagnostics.owned_resource_cleanup import produce_status


IDENTITY = {"supi": "imsi-208930000000001", "pduSessionId": 10,
            "ueIp": "10.60.0.1", "tun": "uesimtun0"}
REGISTRY = {"runs": {"run-1": {
    "epoch": "epoch-1", "identity": IDENTITY, "nativePfcpSeid": "7", "namespace": "cityverse",
    "ownedPodSelector": "cityverse.io/benchmark-run-id=run-1",
    "processChecks": [{"pod": "ue-0", "podUid": "uid-1", "container": "traffic",
                       "forbiddenExecutables": ["iperf3", "nr-ue"]}],
    "upfChecks": [{"url": "http://192.0.2.10:9090/v1/upf-state", "upf": "upf-v2x",
                   "epoch": "upf-9", "selectors": [{"ip": "10.60.0.1", "pfcpSeid": "7"}]}],
}}}


class Clock:
    def __init__(self): self.value = 100.0
    def __call__(self): self.value += .1; return self.value


def executor(*, process="", pods=None, upf=None, fail=None, changed_uid=False):
    calls = {"pod": 0}
    pods = {"items": []} if pods is None else pods
    upf = ({"schemaVersion": "cityverse.upf/v1", "available": True, "upf": "upf-v2x",
            "source": "gtp5g-netlink", "errors": [], "epoch": "upf-9", "observedAt": 100.0,
            "sessions": [{"upf": "upf-v2x", "ip": "10.60.0.1", "pfcpSeid": "7"}],
            "residuals": [], "pdrs": [{"seid": 7, "id": 1, "ip": "10.60.0.1"}],
            "qers": []} if upf is None else upf)
    def run(argv, timeout):
        argv = tuple(argv)
        if fail and fail in argv: return subprocess.CompletedProcess(argv, 1, "", "failed")
        if argv[0] == "curl": value = upf
        elif "exec" in argv: return subprocess.CompletedProcess(argv, 0, process, "")
        elif "pods" in argv: value = pods
        else:
            calls["pod"] += 1
            value = {"metadata": {"uid": "changed" if changed_uid and calls["pod"] > 1 else "uid-1"}}
        return subprocess.CompletedProcess(argv, 0, json.dumps(value), "")
    return run


def test_zero_owned_residuals_is_complete_with_raw_read_only_provenance():
    result = produce_status(REGISTRY, run_id="run-1", epoch="epoch-1",
                            executor=executor(process="1 tini /tini\n2 python worker.py\n"), clock=Clock())
    assert result["complete"] is True and result["residuals"] == []
    assert result["identity"] == IDENTITY and result["globalZeroClaimed"] is False
    assert {row["kind"] for row in result["observations"]} == {
        "ownedPodsBefore", "ownedPodsAfter", "processPodIdentity",
        "ownedProcesses", "processPodIdentityAfter", "upfSessions"}
    assert all({"command", "exitCode", "stdout", "stderr", "timestamp", "epoch"} <= row.keys()
               for row in result["observations"])
    assert all("delete" not in row["command"] and "kill" not in row["command"]
               for row in result["observations"])


def test_pod_process_and_upf_residuals_are_reported_not_cleaned():
    pods = {"items": [{"metadata": {"name": "job-1", "uid": "job-uid"}}]}
    upf = {"schemaVersion": "cityverse.upf/v1", "available": True, "errors": [],
           "source": "gtp5g-netlink", "upf": "upf-v2x", "epoch": "upf-9", "observedAt": 100.0,
           "sessions": [{"upf": "upf-v2x", "ip": "10.60.0.1", "pfcpSeid": "7"}],
           "residuals": [{"ip": "10.60.0.1", "pfcpSeid": "7", "reason": "orphan_qer"}],
           "pdrs": [{"seid": 7, "id": 1, "ip": "10.60.0.1"}], "qers": []}
    result = produce_status(REGISTRY, run_id="run-1", epoch="epoch-1",
                            executor=executor(process="44 iperf3 iperf3 -c 10.0.0.1\n", pods=pods, upf=upf),
                            clock=Clock())
    assert result["complete"] is False
    assert {row["kind"] for row in result["residuals"]} == {"ownedPod", "ownedProcess", "upf-residual"}


def test_unknown_partial_and_identity_drift_fail_closed():
    missing = produce_status({}, run_id="run-1", epoch="epoch-1", executor=executor(), clock=Clock())
    assert missing["complete"] is False and missing["identity"] is None
    failed = produce_status(REGISTRY, run_id="run-1", epoch="epoch-1",
                            executor=executor(fail="curl"), clock=Clock())
    assert failed["complete"] is False and any("UPF status query failed" in x for x in failed["reasons"])
    drift = produce_status(REGISTRY, run_id="run-1", epoch="epoch-1",
                           executor=executor(changed_uid=True), clock=Clock())
    assert drift["complete"] is False and any("changed during query" in x for x in drift["reasons"])


def test_epoch_selector_and_scope_must_match_registry():
    wrong_epoch = produce_status(REGISTRY, run_id="run-1", epoch="epoch-2",
                                 executor=executor(), clock=Clock())
    assert wrong_epoch["complete"] is False
    bad = json.loads(json.dumps(REGISTRY))
    bad["runs"]["run-1"]["ownedPodSelector"] = "app=iperf"
    result = produce_status(bad, run_id="run-1", epoch="epoch-1", executor=executor(), clock=Clock())
    assert result["complete"] is False and any("bound to run ID" in x for x in result["reasons"])


def test_upf_identity_epoch_freshness_and_exact_selector_fail_closed():
    for field, value in (("upf", "upf-embb"), ("epoch", "other"), ("source", "cache"),
                         ("observedAt", 1.0)):
        bad_dump = {
            "schemaVersion": "cityverse.upf/v1", "available": True, "upf": "upf-v2x",
            "source": "gtp5g-netlink", "errors": [], "epoch": "upf-9", "observedAt": 100.0,
            "sessions": [{"upf": "upf-v2x", "ip": "10.60.0.1", "pfcpSeid": "7"}],
            "residuals": [], "pdrs": [{"seid": 7, "id": 1, "ip": "10.60.0.1"}], "qers": []}
        bad_dump[field] = value
        result = produce_status(REGISTRY, run_id="run-1", epoch="epoch-1",
                                executor=executor(upf=bad_dump), clock=Clock())
        assert result["complete"] is False
    bad_registry = json.loads(json.dumps(REGISTRY))
    bad_registry["runs"]["run-1"]["upfChecks"][0]["selectors"] = [{"foo": "bar"}]
    result = produce_status(bad_registry, run_id="run-1", epoch="epoch-1",
                            executor=executor(), clock=Clock())
    assert result["complete"] is False and any("selectors unavailable" in x for x in result["reasons"])
    missing_pfcp = json.loads(json.dumps(REGISTRY))
    del missing_pfcp["runs"]["run-1"]["nativePfcpSeid"]
    result = produce_status(missing_pfcp, run_id="run-1", epoch="epoch-1",
                            executor=executor(), clock=Clock())
    assert result["complete"] is False and result["identity"] == IDENTITY
    assert any("native PFCP identity" in x for x in result["reasons"])


def test_active_session_is_required_but_is_not_a_cleanup_residual():
    dump = {"schemaVersion": "cityverse.upf/v1", "available": True, "upf": "upf-v2x",
            "source": "gtp5g-netlink", "errors": [], "epoch": "upf-9", "observedAt": 100.0,
            "sessions": [], "residuals": [],
            "pdrs": [{"seid": 7, "id": 1, "ip": "10.60.0.1"}], "qers": []}
    missing = produce_status(REGISTRY, run_id="run-1", epoch="epoch-1",
                             executor=executor(upf=dump), clock=Clock())
    assert missing["complete"] is False and any("active UPF session" in x for x in missing["reasons"])
    healthy = produce_status(REGISTRY, run_id="run-1", epoch="epoch-1",
                             executor=executor(), clock=Clock())
    assert healthy["complete"] is True
    assert not any(row["kind"].startswith("upf-session") for row in healthy["residuals"])
