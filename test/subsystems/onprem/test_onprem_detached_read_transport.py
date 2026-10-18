"""Local fake-runner coverage; no CRI, Pod, or external endpoint is contacted."""
import asyncio
import base64
from copy import deepcopy
import hashlib
import stat
import subprocess
from types import SimpleNamespace

import pytest

from backend.onprem.policy.errors import PolicyBlocked
from backend.onprem.traffic.transports import cri_read as subject
from backend.onprem.traffic.protocol import build_jobs, detached_worker_command
from backend.onprem.traffic.batch import detached_manifest_sha256
from backend.onprem.runtime.errors import RoundRuntimeBlocked
from backend.onprem.traffic.tuning import DEFAULT_TUNING, TUNED_SCHEMA
from test.subsystems.onprem.test_onprem_round_batch import detached_reservation_fixture, rig


BOOT = "01234567-89ab-cdef-0123-456789abcdef"
IDENTITY = f"IDENTITYv1 {BOOT} net:[4026532999]\n".encode()
CID = "containerd://" + "1" * 64


def selected_reservation(tuned=False):
    jobs, base = detached_reservation_fixture()
    if tuned:
        base.update(schemaVersion=TUNED_SCHEMA, trafficTuning=dict(DEFAULT_TUNING),
                    manifestSha256=detached_manifest_sha256(jobs, DEFAULT_TUNING))
    selected = next(r for r in base["roles"] if r["role"] == "server")
    base.update(selectedRole=selected["role"], selectedPodUid=selected["podUid"],
                selectedBootId=selected["bootId"], selectedNetns=selected["netns"])
    return jobs, base, selected


def execute(adapter, action="identity", reservation=None, cid=CID, argv=None, **bounds):
    return adapter.execute(action, cid, detached_worker_command(action, reservation) if argv is None else argv,
                           reservation=reservation, timeout=bounds.get("timeout", 5 if action == "status" else 2),
                           maximum=bounds.get("maximum", 128 if action == "identity" else 1024))


def test_identity_uses_fixed_local_immutable_cid_argv_and_exact_framing():
    calls = []
    def runner(argv, **kwargs):
        calls.append((argv, kwargs))
        return subprocess.CompletedProcess(argv, 0, IDENTITY + b"\n\n", b"")
    assert execute(subject.LocalCriReadTransport(runner)) == IDENTITY.decode()
    argv, kwargs = calls[0]
    assert argv[:8] == ["/usr/bin/crictl", "--runtime-endpoint",
                         "unix:///run/containerd/containerd.sock", "exec", "--sync", "--timeout", "2", "1" * 64]
    assert argv[8:] == detached_worker_command("identity")
    assert kwargs == dict(capture_output=True, text=False, timeout=2, check=False, shell=False)


@pytest.mark.parametrize("action,tuned", [("status", False), ("status", True), ("capability", True)])
def test_reserved_reads_preserve_v1_v2_builder_and_bounds(action, tuned):
    _, reservation, selected = selected_reservation(tuned)
    wire = (b"CAPABLEv1 " if action == "capability" else b"STATUSv1 ") + b"fake\n"
    seen = []
    def runner(argv, **kwargs):
        seen.append((argv, kwargs))
        return subprocess.CompletedProcess(argv, 0, wire + b"\n\n", b"")
    assert execute(subject.LocalCriReadTransport(runner), action, reservation, selected["containerID"]) == wire.decode()
    assert seen[0][0][8:] == detached_worker_command(action, reservation)
    assert seen[0][1]["timeout"] == (5 if action == "status" else 2)


@pytest.mark.parametrize("fault", ["start", "release", "cancel", "collect", "unknown", "cid_short",
    "cid_upper", "cid_foreign", "cid_option", "argv", "timeout", "float_timeout", "maximum",
    "unknown_schema", "legacy_capability", "reserved_cid"])
def test_invalid_action_schema_cid_argv_or_bounds_never_dispatches(fault):
    def forbidden(*args, **kwargs): pytest.fail("Invalid command reached CRI")
    adapter = subject.LocalCriReadTransport(forbidden)
    kwargs = {}
    if fault in {"start", "release", "cancel", "collect", "unknown"}:
        with pytest.raises(PolicyBlocked):
            adapter.execute(fault, CID, [], timeout=2, maximum=128)
        return
    if fault.startswith("cid_"):
        kwargs["cid"] = {"cid_short": "containerd://123", "cid_upper": "containerd://" + "A" * 64,
                         "cid_foreign": "docker://" + "1" * 64, "cid_option": "--endpoint=bad"}[fault]
    if fault == "argv": kwargs["argv"] = ["bash", "-c", "arbitrary"]
    if fault == "timeout": kwargs["timeout"] = 3
    if fault == "float_timeout": kwargs["timeout"] = 2.0
    if fault == "maximum": kwargs["maximum"] = 129
    with pytest.raises(PolicyBlocked):
        if fault in {"unknown_schema", "legacy_capability", "reserved_cid"}:
            _, value, selected = selected_reservation(fault != "legacy_capability")
            if fault == "unknown_schema": value["schemaVersion"] = "unknown"
            execute(adapter, "capability" if fault != "reserved_cid" else "status", value,
                    CID if fault == "reserved_cid" else selected["containerID"])
        else:
            execute(adapter, **kwargs)


@pytest.mark.parametrize("raw,stderr", [
    (IDENTITY, b""), (IDENTITY + b"\n", b""), (IDENTITY + b"\n\n\n", b""),
    (b" " + IDENTITY + b"\n\n", b""), (IDENTITY + b"noise\n\n", b""),
    (IDENTITY + b"\nremote stderr\n", b""), (IDENTITY + b"\n\n", b"x" * 1025),
    (IDENTITY.replace(b" ", b"\t", 1) + b"\n\n", b""),
    (IDENTITY.replace(b"\n", b"\r\n") + b"\n\n", b""),
    (b"IDENTITYv1 \xff\n\n\n", b""), (b"IDENTITYv1 " + b"a" * 128 + b"\n\n\n", b""),
    (IDENTITY.decode() + "\n\n", b""), (IDENTITY + b"\n\n", ""),
])
def test_noisy_malformed_or_oversized_success_is_not_a_protocol_receipt(raw, stderr):
    adapter = subject.LocalCriReadTransport(lambda argv, **kw: subprocess.CompletedProcess(argv, 0, raw, stderr))
    with pytest.raises(PolicyBlocked): execute(adapter)


@pytest.mark.parametrize("stderr_size", [135, 1024])
def test_bounded_cli_warning_does_not_change_the_exact_success_wire(stderr_size):
    adapter = subject.LocalCriReadTransport(lambda argv, **kw: subprocess.CompletedProcess(
        argv, 0, IDENTITY + b"\n\n", b"x" * stderr_size))
    assert execute(adapter) == IDENTITY.decode()


@pytest.mark.parametrize("action", ["identity", "status", "capability"])
@pytest.mark.parametrize("extra", [0, 1])
def test_each_original_stdout_boundary_is_preserved(action, extra):
    _, value, selected = selected_reservation(True)
    maximum = 128 if action == "identity" else 1024
    prefix = {"identity": b"IDENTITYv1 ", "status": b"STATUSv1 ", "capability": b"CAPABLEv1 "}[action]
    wire = prefix + b"a" * (maximum - len(prefix) - 1 + extra) + b"\n"
    adapter = subject.LocalCriReadTransport(lambda argv, **kw: subprocess.CompletedProcess(argv, 0, wire + b"\n\n", b""))
    call = lambda: execute(adapter, action, None if action == "identity" else value,
                           CID if action == "identity" else selected["containerID"])
    if extra:
        with pytest.raises(PolicyBlocked): call()
    else:
        assert call() == wire.decode()


@pytest.mark.parametrize("failure", ["nonzero", "unknown", "timeout", "oserror"])
def test_failed_dispatch_never_falls_back_or_parses_remote_error(failure):
    seen = []
    def runner(argv, **kwargs):
        seen.append(1)
        if failure == "timeout": raise subprocess.TimeoutExpired("PRIVATE PROGRAM", 2, b"partial", b"secret")
        if failure == "oserror": raise OSError("private socket detail")
        return subprocess.CompletedProcess(argv, 1 if failure == "nonzero" else None,
                                           IDENTITY + b"\n\n", b"remote exit 7 private")
    expected = subprocess.TimeoutExpired if failure == "timeout" else PolicyBlocked
    with pytest.raises(expected) as caught: execute(subject.LocalCriReadTransport(runner))
    assert seen == [1] and "private" not in str(caught.value).lower()


def valid_local_configuration(monkeypatch):
    monkeypatch.setattr(subject, "os", SimpleNamespace(name="posix", geteuid=lambda: 0,
        access=lambda *args: True, X_OK=1, R_OK=4, W_OK=2))
    monkeypatch.setattr(subject, "WSL_RELEASE", SimpleNamespace(read_text=lambda **kw: "5.15-microsoft-standard-WSL2"))
    monkeypatch.setattr(subject, "CRI_BINARY", SimpleNamespace(is_file=lambda: True))
    monkeypatch.setattr(subject, "CRI_SOCKET", SimpleNamespace(stat=lambda: SimpleNamespace(st_mode=stat.S_IFSOCK)))


@pytest.mark.parametrize("fault", [None, "default", "explicit_kubectl", "unknown_mode", "wrong_profile",
    "detached_off", "windows", "nonroot", "not_wsl", "binary", "socket", "permission", "runner"])
def test_explicit_startup_selection_is_local_root_wsl_only(monkeypatch, caplog, fault):
    valid_local_configuration(monkeypatch)
    runner = lambda *a, **kw: pytest.fail("Startup must not exec")
    driver = SimpleNamespace(runner=runner)
    env = {subject.ENVIRONMENT_KEY: "local-cri", "CITYVERSE_ONPREM_PROFILE": "wsl-kubeadm"}
    if fault == "default": env.pop(subject.ENVIRONMENT_KEY)
    if fault == "explicit_kubectl": env[subject.ENVIRONMENT_KEY] = "kubectl"
    if fault == "unknown_mode": env[subject.ENVIRONMENT_KEY] = "auto"
    if fault == "wrong_profile": env["CITYVERSE_ONPREM_PROFILE"] = "legacy-windows"
    if fault == "windows": subject.os.name = "nt"
    if fault == "nonroot": subject.os.geteuid = lambda: 1000
    if fault == "permission": subject.os.access = lambda *a: False
    if fault == "not_wsl": subject.WSL_RELEASE.read_text = lambda **kw: "6.8-generic"
    if fault == "binary": subject.CRI_BINARY.is_file = lambda: False
    if fault == "socket": subject.CRI_SOCKET.stat = lambda: SimpleNamespace(st_mode=stat.S_IFREG)
    if fault == "runner": driver.runner = None
    if fault in {None, "default", "explicit_kubectl"}:
        result = subject.configured_read_transport(env, driver, detached_enabled=True)
        assert (result is None) == (fault is not None)
        if result is not None:
            assert result.runner is runner and "transport=local-cri" in caplog.text
    else:
        with pytest.raises(PolicyBlocked):
            subject.configured_read_transport(env, driver, detached_enabled=fault != "detached_off")


@pytest.mark.parametrize("fault", [None, "restart", "owner"])
def test_provider_identity_routes_cri_and_keeps_fresh_epoch_and_owner_fences(rig, monkeypatch, fault):
    rig.ue["status"]["containerStatuses"][0].update(containerID=CID, restartCount=0)
    jobs = build_jobs(rig.provider._bindings(rig.snapshot)); job = jobs[0]
    original = rig.provider._pod; calls = []
    def pod(*args):
        value = original(*args); calls.append(1)
        if fault == "restart" and len(calls) == 2: value["status"]["containerStatuses"][0]["restartCount"] = 1
        return value
    monkeypatch.setattr(rig.provider, "_pod", pod)
    def runner(argv, **kw):
        if fault == "owner": monkeypatch.setattr(rig.provider, "_owned", lambda _: False)
        return subprocess.CompletedProcess(argv, 0, IDENTITY + b"\n\n", b"")
    rig.provider.detached_read_transport = subject.LocalCriReadTransport(runner)
    rig.traffic._run = lambda *a, **kw: pytest.fail("CRI read fell back to kubectl")
    if fault:
        with pytest.raises(RoundRuntimeBlocked): rig.provider._detached_identity(job.ue_pod, job.ue_uid, jobs, rig.snapshot)
    else:
        assert rig.provider._detached_identity(job.ue_pod, job.ue_uid, jobs, rig.snapshot)["containerID"] == CID
    assert calls == [1, 1]


@pytest.mark.parametrize("action", ["capability", "status", "start", "release", "cancel", "collect"])
@pytest.mark.parametrize("fault", [None, "restart"])
def test_provider_routes_only_three_reads_and_keeps_control_epoch_fences(rig, monkeypatch, action, fault):
    jobs, value, selected = selected_reservation(True)
    base = deepcopy(value)
    for key in ["selectedRole", "selectedPodUid", "selectedBootId", "selectedNetns"]: base.pop(key)
    record = dict(executionMode="detached-shard-v1", detachedReservation=base, shardIndex=2,
                  shardCount=5, token=base["token"])
    snapshot = dict(roundId=base["roundId"], generation=base["generation"])
    monkeypatch.setattr(rig.provider, "_owned", lambda _: True)
    monkeypatch.setattr("backend.onprem.traffic.batch.detached_boottime", lambda: base["createdMonotonic"] + 1)
    calls = []
    def pod(*args):
        calls.append("pod")
        return {"status": {"containerStatuses": [{"name": "traffic", "ready": True,
            "containerID": selected["containerID"], "restartCount": int(fault == "restart" and calls.count("pod") == 2)}]}}
    monkeypatch.setattr(rig.provider, "_pod", pod)
    def wire(argv):
        digest = hashlib.sha256(base64.b64decode(argv[-2])).hexdigest()
        prefix = f'{base["token"]} {digest}'
        if action == "capability": return f"CAPABLEv1 {prefix}\n"
        if action == "status": return f'STATUSv1 {base["token"]} LISTENING {digest} 101 202 101 {BOOT} {selected["netns"]} -\n'
        if action == "start": return f'STARTEDv1 {prefix} 101 202 101 {BOOT} {selected["netns"]}\n'
        if action == "release": return f"RELEASEDv1 {prefix} 7\n"
        if action == "cancel": return f'ABSENTv2 {prefix} {"c" * 64}\n'
        batch = "BATCHv1\tfake\n"
        return f'SEALEDv1 {base["token"]} {digest} {hashlib.sha256(batch.encode()).hexdigest()} 1\n{batch}'
    def cri(argv, **kw):
        calls.append("cri")
        return subprocess.CompletedProcess(argv, 0, wire(argv[8:]).encode() + b"\n\n", b"")
    def kubectl(argv, **kw):
        calls.append("kubectl")
        return wire(argv[5:])
    rig.provider.detached_read_transport = subject.LocalCriReadTransport(cri)
    rig.traffic._run = kubectl
    call = lambda: rig.provider._detached_control(action, record, jobs, snapshot, role="server",
        name=selected["pod"], uid=selected["podUid"], epoch=7 if action == "release" else 0)
    if fault:
        with pytest.raises(RoundRuntimeBlocked, match="postflight identity"): call()
    else:
        assert call()["token"] == base["token"]
    assert calls == ["pod", "cri" if action in {"capability", "status"} else "kubectl", "pod"]


