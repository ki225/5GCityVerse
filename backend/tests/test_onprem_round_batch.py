"""Offline production-provider contracts; no cluster or capability claims."""
import asyncio
import base64
from copy import deepcopy
from dataclasses import asdict
import json
import subprocess
from threading import Event
import time
from types import SimpleNamespace

import pytest

from backend.onprem_batch_traffic import build_jobs, worker_command
from backend.onprem_kubeadm import TRAFFIC_IMAGE
from backend.onprem_round_batch import NativeBatchSnapshotBlocked, NativeRoundBatch
from backend.onprem_round_runtime import NativeRoundCoordinator, NativeRoundResources, RoundRuntimeBlocked, action
from backend.onprem_rounds import RoundLedger, RoundConflict
from backend.onprem_ue import EvidenceVerifier, GenerationStore, timestamp, seconds
from backend.tests.native_round_fixtures import rendered_n6_pods
from backend.tests.test_onprem_ue import counts, evidence
from backend.tests.test_onprem_batch_traffic import evidence as traffic_evidence
from backend.tests.test_onprem_round_runtime import request, DeadlineClock


@pytest.fixture
def rig(tmp_path):
    store = GenerationStore(tmp_path / "ue.db")
    generation, _ = store.request(counts())
    epoch = "00000000-0000-0000-0000-000000000001:net:[4026532325]:6:00000000-0000-0000-0000-000000000002"
    uid = "00000000-0000-0000-0000-000000000003"
    pods = rendered_n6_pods()
    for index, pod in enumerate(pods):
        pod["metadata"]["uid"] = f"00000000-0000-0000-0000-{index+10:012d}"
        pod["metadata"]["name"] = "n6-" + list(counts())[index] + "-abcde-abcde"
    ue = {"metadata": {"name": "cv-ue-g1-0", "uid": uid, "namespace": "free5gc-onprem",
                       "labels": {"cityverse.io/managed-by": "onprem-ue-controller", "cityverse.io/generation": "1"},
                       "annotations": {"cityverse.io/supis": json.dumps([generation["allocation"][0]["supi"]])}},
          "spec": {"containers": [{"name": "ue", "image": "ue@sha256:" + "a"*64}, {"name": "traffic", "image": TRAFFIC_IMAGE}]}}
    pods.append(ue)
    for pod in pods:
        pod["status"] = {"phase": "Running", "containerStatuses": [{"name": "traffic", "ready": True, "state": {"running": {}}}]}
    mutation = {}
    def native(_generation):
        data = evidence(generation, time.time())
        data["sources"]["upf"]["epoch"] = json.dumps(dict.fromkeys(counts(), epoch))
        row = data["ues"][0]
        row["smf"]["smContextRef"] = "urn:uuid:00000000-0000-0000-0000-000000000004"
        row["upf"]["pfcpSeid"] = "123"
        row["ue"]["podUid"] = row["traffic"]["podUid"] = uid
        for section, fields in mutation.items():
            row[section].update(fields)
        return data
    def status():
        return EvidenceVerifier(stable_seconds=0).evaluate(generation, native(1))
    driver = SimpleNamespace(namespace="free5gc-onprem", image="ue@sha256:" + "a"*64,
                             kubectl=lambda *a: {"items": deepcopy(pods)})
    controller = SimpleNamespace(driver=driver, store=store, status=status, adapter=SimpleNamespace(observe=native))
    ledger = RoundLedger(tmp_path / "rounds.db")
    current = ledger.reserve(request(), baseline_verified=True, capabilities={"start": True})
    owner = status()["perUe"][0]
    snapshot = ledger.update(current["roundId"], current["sequence"], {"generation": 1, "stage": "verifying_connectivity",
        "perUe": [{k: owner[k] for k in ("supi", "slice", "sessionId", "podUid", "upf", "smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch")} |
                  {"scenario": "baseline", "ueIp": owner["ip"], "tun": owner["interface"]}]})
    calls, fences = [], []
    measured_at = time.time() - .25
    fault = {"raise": False, "block": None}
    def pod(name, expected_uid):
        found = next(p for p in pods if p["metadata"]["name"] == name)
        assert found["metadata"]["uid"] == expected_uid
        fences.append((name, expected_uid))
        return deepcopy(found)
    def run(args, timeout):
        argv = args[5:]
        role = argv[4]
        records = ledger.current()["actions"]
        assert any(r.get("mode") == "batch" for r in records)  # Every exec follows durable write.
        record = next(a for a in records if a.get("token") == argv[5])
        calls.append((args[1], role, record["token"]))
        if fault["raise"]:
            raise TimeoutError("unknown native exec outcome")
        if role in ("ready", "client_ready"):
            return "READY\n"
        if role == "release":
            return "RELEASED\n"
        if role == "cancel":
            return ""
        if fault["block"] is not None:
            fault["block"].wait(timeout=5)
        jobs = build_jobs(record["bindings"], aggregate_kbps=record["aggregateKbps"], offered_by_supi=record["offeredBySupi"])
        lines = []
        for job in jobs:
            expected_pod = job.receiver_pod if role == "server" else job.ue_pod
            if expected_pod != args[1]:
                continue
            report = traffic_evidence(job)["server" if role == "server" else "client"]
            encoded = base64.b64encode(json.dumps(report).encode()).decode()
            lines.append(f"BATCHv1\t{job.key}\t{measured_at-5}\t{measured_at}\t0\t{encoded}")
        return "\n".join(lines)
    traffic = SimpleNamespace(pod=pod, _run=run)
    resources = NativeRoundResources(controller, traffic, policy_quiet=lambda: True)
    provider = NativeRoundBatch(resources, ledger, enabled=True)
    resources.batch = provider
    worker = NativeRoundCoordinator(ledger, resources, poll_seconds=.001, monotonic=DeadlineClock(), cleanup_timeout=.3)
    def reserve(token, bindings, jobs, rates, budget, *, workload=None):
        worker._action(action("traffic_window", mode="batch", token=token, bindings=bindings,
                              jobs=jobs, offeredBySupi=rates, aggregateKbps=budget, cleanupVerified=False,
                              **({"workload": workload} if workload is not None else {})))
        return True
    return SimpleNamespace(**locals())


def test_real_provider_journals_before_exec_and_preserves_measurement_age(rig):
    asyncio.run(rig.worker._measure("measuring_baseline"))
    result = rig.ledger.current()
    assert result["actions"][-1]["cleanupVerified"] is True
    assert len(result["actions"][-1]["jobs"]) == 2
    assert result["actions"][-1]["jobs"][0]["session_id"] == "1"
    assert result["actions"][-1]["jobs"][0]["pfcp_seid"] == "123"
    assert len(result["measurements"]) == 1
    assert result["measurements"][0]["receivedUplinkMbps"] == 1
    assert result["measurements"][0]["receivedDownlinkMbps"] == 1
    assert abs(seconds(result["observedAt"]) - rig.measured_at) < .00001
    assert len(rig.fences) == len(rig.calls) * 2


def test_original_worker_diagnostics_persist_before_first_cleanup_and_never_validate(rig):
    original = rig.traffic._run
    def run(args, timeout):
        if args[9] == 'cancel':
            window = next(a for a in rig.ledger.current()['actions'] if a.get('kind')=='traffic_window')
            diagnostics=window['workerDiagnostics']
            assert diagnostics['validated'] is False and diagnostics['effectVerified'] is False
            assert len(diagnostics['rawRecords'])==2
            assert window['effectVerified'] is False
        return original(args, timeout)
    rig.traffic._run=run
    asyncio.run(rig.worker._measure('measuring_baseline'))
    window=next(a for a in rig.ledger.current()['actions'] if a.get('kind')=='traffic_window')
    assert [p['phase'] for p in window['workerDiagnostics']['checkpoints']]==[
        'native_postflight','evidence_reduce','final_freshness']
    from backend.onprem_round_summary import project_round_summary
    assert 'workerDiagnostics' not in json.dumps(project_round_summary(rig.ledger.current()))


def test_diagnostic_reporter_rejects_unknown_owner_and_oversized_report(rig):
    bindings=rig.provider._bindings(rig.snapshot)
    jobs=build_jobs(bindings)
    reporter=rig.provider._diagnostic_reporter(rig.snapshot,jobs)
    numbers={'observerNow':106} | {n+s:105 for n in
        ('startedAt','finishedAt','receiverStartedAt','receiverFinishedAt') for s in ('Min','Max')}
    records={j.key:traffic_evidence(j) for j in jobs}
    assert reporter('a'*32,'native_postflight',records,numbers) is False
    records[jobs[0].key]['client']['oversized']='x'*(128*1024)
    assert reporter('a'*32,'native_postflight',records,numbers) is False


@pytest.mark.parametrize('poison', [float('nan'), float('inf'), float('-inf')])
def test_nested_nonfinite_raw_diagnostic_never_writes_and_cleanup_still_drains(rig, poison):
    original = rig.traffic._run
    def run(args, timeout):
        output = original(args, timeout)
        if args[9] not in {'client', 'server'}:
            return output
        lines=[]
        for line in output.splitlines():
            fields=line.split('\t')
            report=json.loads(base64.b64decode(fields[-1]))
            report['nestedDiagnostic']={'value':poison}
            fields[-1]=base64.b64encode(json.dumps(report).encode()).decode()
            lines.append('\t'.join(fields))
        return '\n'.join(lines)
    rig.traffic._run=run
    with pytest.raises(ValueError, match='Out of range float') as error:
        asyncio.run(rig.worker._measure('measuring_baseline'))
    assert error.value.diagnostic_persistence_failed is True
    windows=[a for a in rig.ledger.current()['actions'] if a.get('kind')=='traffic_window']
    assert len(windows)==1 and 'workerDiagnostics' not in windows[0]
    assert windows[0]['effectVerified'] is False
    assert sum(role=='cancel' for _,role,_ in rig.calls)==4


@pytest.mark.parametrize("section,field,value", [("smf", "smContextRef", "urn:uuid:00000000-0000-0000-0000-000000000099"),
                                                 ("upf", "pfcpSeid", "124")])
def test_same_ip_reconnect_fails_native_guard(rig, section, field, value):
    bindings = rig.provider._bindings(rig.snapshot)
    jobs = build_jobs(bindings)
    rig.mutation[section] = {field: value}
    assert rig.provider._native_guard(jobs, rig.snapshot) is False
    with pytest.raises(RoundRuntimeBlocked, match="immutable PDU"):
        rig.provider._bindings(rig.snapshot)


def test_stale_native_batch_snapshot_reports_failed_conjunct(rig, monkeypatch):
    import backend.onprem_round_batch as module
    now = 2000.0
    stale = timestamp(now - 15.25)
    status = rig.resources.status()
    status.update(generation=rig.snapshot["generation"], status="established", observedAt=stale)
    rig.controller.status = lambda: deepcopy(status)
    monkeypatch.setattr(module.time, "time", lambda: now)
    with pytest.raises(NativeBatchSnapshotBlocked, match="Fresh native batch snapshot required") as caught:
        rig.provider._bindings(rig.snapshot)
    diagnostic = caught.value.nativeSnapshotDiagnostic
    assert diagnostic["failedConjuncts"] == ["freshness"]
    assert diagnostic["expectedGeneration"] == diagnostic["observedGeneration"] == rig.snapshot["generation"]
    assert diagnostic["status"] == "established"
    assert diagnostic["observedAt"] == stale
    assert diagnostic["ageSeconds"] == pytest.approx(15.25)
    assert diagnostic["freshnessMaxSeconds"] == 15


@pytest.mark.parametrize("fault", ["namespace", "unpinned", "not_ready", "uid", "generation", "supi"])
def test_exec_fences_pod_identity_image_and_ownership(rig, fault):
    bindings = rig.provider._bindings(rig.snapshot)
    jobs = build_jobs(bindings)
    token = "a" * 32
    rig.reserve(token, bindings, [asdict(j) for j in jobs], {jobs[0].supi: 10000}, 10000)
    if fault == "namespace": rig.ue["metadata"]["namespace"] = "other"
    if fault == "unpinned": rig.ue["spec"]["containers"][1]["image"] = "latest"
    if fault == "not_ready": rig.ue["status"]["containerStatuses"][0]["ready"] = False
    if fault == "uid": rig.ue["metadata"]["uid"] = "replacement"
    if fault == "generation": rig.ue["metadata"]["labels"]["cityverse.io/generation"] = "2"
    if fault == "supi": rig.ue["metadata"]["annotations"]["cityverse.io/supis"] = "[]"
    with pytest.raises((RoundRuntimeBlocked, AssertionError)):
        rig.provider._transport(jobs, rig.snapshot)(jobs[0].ue_pod, jobs[0].ue_uid, worker_command("cancel", token), 38)
    assert not rig.calls


def test_modified_shell_or_unjournaled_token_starts_nothing(rig):
    bindings = rig.provider._bindings(rig.snapshot)
    jobs = build_jobs(bindings)
    execute = rig.provider._transport(jobs, rig.snapshot)
    command = worker_command("cancel", "a" * 32)
    with pytest.raises(RoundRuntimeBlocked): execute(jobs[0].ue_pod, jobs[0].ue_uid, command, 38)
    rig.reserve("a" * 32, bindings, [asdict(j) for j in jobs], {jobs[0].supi: 10000}, 10000)
    command[2] += "\nprintf injected"
    with pytest.raises(RoundRuntimeBlocked): execute(jobs[0].ue_pod, jobs[0].ue_uid, command, 38)
    assert not rig.calls


@pytest.mark.parametrize("fault", ["cleaning", "finished", "cleaned"])
@pytest.mark.parametrize("role", ["client", "client_ready", "release"])
def test_late_launch_cannot_reuse_closed_batch_reservation(rig, fault, role):
    bindings = rig.provider._bindings(rig.snapshot)
    jobs = build_jobs(bindings)
    rig.reserve("a"*32, bindings, [asdict(j) for j in jobs], {jobs[0].supi: 10000}, 10000)
    current = rig.ledger.current()
    actions = deepcopy(current["actions"])
    actions[0]["stage"] = "measuring_baseline"
    if fault == "cleaned": actions[0]["cleanupVerified"] = True
    patch = {"actions": actions, "stage": "cleaning" if fault == "cleaning" else "measuring_baseline"}
    if fault == "finished": patch["executionOutcome"] = "failed"
    rig.ledger.update(current["roundId"], current["sequence"], patch)
    with pytest.raises(RoundRuntimeBlocked, match="reservation"):
        rig.provider._transport(jobs, rig.snapshot)(jobs[0].ue_pod, jobs[0].ue_uid, worker_command(role, "a"*32, jobs, epoch=1), 38)
    assert not rig.calls


@pytest.mark.parametrize("timeout", [True, False, 0, -1, 39, float('nan'), float('inf'), '2'])
def test_barrier_transport_rejects_invalid_remaining_timeout(rig, timeout):
    bindings=rig.provider._bindings(rig.snapshot)
    jobs=build_jobs(bindings)
    rig.reserve('a'*32,bindings,[asdict(j) for j in jobs],{jobs[0].supi:10000},10000)
    with pytest.raises(RoundRuntimeBlocked):
        rig.provider._transport(jobs,rig.snapshot)(jobs[0].ue_pod,jobs[0].ue_uid,worker_command('cancel','a'*32),timeout)
    assert not rig.calls


@pytest.mark.parametrize('role',['client_ready','release'])
def test_barrier_transport_rejects_partial_manifest(rig,role):
    from backend.onprem_round_workload import applied_rates, workload_metadata
    bindings=rig.provider._bindings(rig.snapshot)
    workload=workload_metadata(rig.snapshot['perUe'])
    rates=applied_rates(workload)
    budget=workload['appliedUplinkKbps']
    jobs=build_jobs(bindings,aggregate_kbps=budget,offered_by_supi=rates)
    rig.reserve('a'*32,bindings,[asdict(j) for j in jobs],rates,budget,workload=workload)
    current=rig.ledger.current()
    actions=deepcopy(current['actions']);actions[0]['stage']='measuring_baseline'
    rig.ledger.update(current['roundId'],current['sequence'],{'actions':actions,'stage':'measuring_baseline'})
    with pytest.raises(RoundRuntimeBlocked,match='validated job manifest'):
        rig.provider._transport(jobs,rig.snapshot)(jobs[0].ue_pod,jobs[0].ue_uid,worker_command(role,'a'*32,jobs[:1],epoch=1),2)
    assert not rig.calls


@pytest.mark.parametrize('slow_stage',['before_preflight_read','after_dispatch','after_postflight_read'])
def test_barrier_transport_deadline_includes_noninterruptible_fences(rig,slow_stage,monkeypatch):
    from backend.onprem_round_workload import applied_rates, workload_metadata
    bindings=rig.provider._bindings(rig.snapshot)
    workload=workload_metadata(rig.snapshot['perUe']);rates=applied_rates(workload)
    budget=workload['appliedUplinkKbps'];jobs=build_jobs(bindings,aggregate_kbps=budget,offered_by_supi=rates)
    rig.reserve('a'*32,bindings,[asdict(j) for j in jobs],rates,budget,workload=workload)
    current=rig.ledger.current();actions=deepcopy(current['actions']);actions[0]['stage']='measuring_baseline'
    rig.ledger.update(current['roundId'],current['sequence'],{'actions':actions,'stage':'measuring_baseline'})
    pod,run=rig.provider._pod,rig.traffic._run
    calls={'pod':0}
    clock=[100.0]
    import backend.onprem_round_batch as module
    monkeypatch.setattr(module,'time',SimpleNamespace(monotonic=lambda:clock[0],time=time.time))
    def fence(kind,original,*args):
        calls[kind]+=1
        stage = ('before_preflight_read' if kind == 'pod' and calls[kind] == 1 else
                 'after_postflight_read')
        if slow_stage == stage:
            clock[0]+=.03
        return original(*args)
    def run_with_delay(args, timeout):
        result = run(args, timeout)
        if slow_stage == 'after_dispatch':
            clock[0]+=.03
        return result
    rig.provider._pod=lambda *a: fence('pod',pod,*a)
    rig.traffic._run=run_with_delay
    with pytest.raises(RoundRuntimeBlocked,match='deadline expired'):
        rig.provider._transport(jobs,rig.snapshot)(jobs[0].ue_pod,jobs[0].ue_uid,
            worker_command('release','a'*32,jobs,epoch=int(time.time())+5),.02)
    assert bool(rig.calls) == (slow_stage != 'before_preflight_read')


def test_transport_deadline_failure_persists_typed_diagnostic(rig,monkeypatch):
    from backend.onprem_round_workload import applied_rates, workload_metadata
    bindings=rig.provider._bindings(rig.snapshot)
    workload=workload_metadata(rig.snapshot['perUe']);rates=applied_rates(workload)
    budget=workload['appliedUplinkKbps'];jobs=build_jobs(bindings,aggregate_kbps=budget,offered_by_supi=rates)
    rig.reserve('a'*32,bindings,[asdict(j) for j in jobs],rates,budget,workload=workload)
    current=rig.ledger.current();actions=deepcopy(current['actions']);actions[0]['stage']='measuring_baseline'
    rig.ledger.update(current['roundId'],current['sequence'],{'actions':actions,'stage':'measuring_baseline'})
    clock=[100.0]
    import backend.onprem_round_batch as module
    monkeypatch.setattr(module,'time',SimpleNamespace(monotonic=lambda:clock[0],time=time.time))
    original_pod=rig.provider._pod
    def slow_pod(*args):
        clock[0]+=.03
        return original_pod(*args)
    rig.provider._pod=slow_pod
    execute=rig.provider._transport(jobs,rig.snapshot)
    with pytest.raises(Exception,match='deadline expired') as caught:
        execute(jobs[0].ue_pod,jobs[0].ue_uid,worker_command('release','a'*32,jobs,epoch=int(time.time())+5),.02)
    assert caught.value.code == 'batch.transport_deadline_expired'
    row=caught.value.transport_diagnostic
    assert row['role']=='release' and row['pod']==jobs[0].ue_pod and row['transportSubstage']=='after_preflight_read'
    assert row['elapsedSeconds'] > row['budgetSeconds'] and 'a'*32 not in json.dumps(row)


def test_transport_timeout_failure_persists_ledger_receipt(rig):
    original = rig.traffic._run
    def timeout_release(args, timeout):
        role = args[9]
        if role == 'release':
            raise subprocess.TimeoutExpired(cmd=args, timeout=timeout)
        return original(args, timeout)
    rig.traffic._run = timeout_release
    with pytest.raises(RoundRuntimeBlocked, match='deadline expired'):
        asyncio.run(rig.worker._measure("measuring_baseline"))
    failures = [a for a in rig.ledger.current()['actions'] if a.get('kind') == 'traffic_failure']
    assert len(failures) == 1
    receipt = failures[0]
    assert receipt['phase'] == 'client_measurement' and receipt['code'] == 'batch.transport_deadline_expired'
    diagnostic = next(row for row in receipt['workerExits'] if row.get('kind') == 'transport')
    assert diagnostic['transportSubstage'] == 'dispatch' and diagnostic['role'] == 'release'
    assert 'token' not in receipt and 'a'*32 not in json.dumps(receipt)


def test_transport_invalid_command_is_not_labeled_as_dispatch(rig):
    bindings=rig.provider._bindings(rig.snapshot)
    jobs=build_jobs(bindings)
    rig.reserve('a'*32,bindings,[asdict(j) for j in jobs],{jobs[0].supi:10000},10000)
    current=rig.ledger.current();actions=deepcopy(current['actions']);actions[0]['stage']='measuring_baseline'
    rig.ledger.update(current['roundId'],current['sequence'],{'actions':actions,'stage':'measuring_baseline'})
    bad=worker_command('release','a'*32,jobs,epoch=1)
    bad[4]='debug'
    with pytest.raises(Exception,match='Invalid batch worker command') as caught:
        rig.provider._transport(jobs,rig.snapshot)(jobs[0].ue_pod,jobs[0].ue_uid,bad,2)
    assert caught.value.code == 'batch.transport_command_invalid'
    assert caught.value.transport_diagnostic['role']=='unknown'
    assert caught.value.transport_diagnostic['transportSubstage']=='command_validate'
    assert not rig.calls


def test_failed_unknown_batch_stays_owned_until_exact_restart_recovery(rig):
    rig.fault["raise"] = True
    with pytest.raises(Exception): asyncio.run(rig.worker._measure("measuring_baseline"))
    current = rig.ledger.current()
    assert current["actions"][0]["cleanupVerified"] is False
    with pytest.raises(RoundConflict): rig.ledger.reserve(request(key="next"), baseline_verified=True, capabilities={"start": True})
    disabled = NativeRoundBatch(rig.resources, rig.ledger, enabled=False)
    with pytest.raises(Exception): asyncio.run(disabled.cleanup(current))
    assert rig.ledger.current()["actions"][0]["cleanupVerified"] is False
    rig.fault["raise"] = False
    rig.calls.clear()
    assert asyncio.run(disabled.cleanup(rig.ledger.current())) is True
    assert {call[1] for call in rig.calls} == {"cancel"}
    assert rig.ledger.current()["actions"][0]["cleanupVerified"] is True


def test_cancel_drains_inflight_batch_before_cleanup(rig):
    async def run():
        gate = Event()
        rig.fault["block"] = gate
        task = asyncio.create_task(rig.worker._measure("measuring_baseline"))
        for _ in range(100):
            if any(role == "client" for _, role, _ in rig.calls): break
            await asyncio.sleep(.01)
        assert any(role == "client" for _, role, _ in rig.calls)
        rig.worker._cancel.set()
        await asyncio.sleep(.02)
        assert not task.done()
        gate.set()
        with pytest.raises(RoundRuntimeBlocked, match="cancelled"): await task
        assert rig.ledger.current()["actions"][0]["cleanupVerified"] is False
        await rig.provider.cleanup(rig.ledger.current())
        assert rig.ledger.current()["actions"][0]["cleanupVerified"] is True
    asyncio.run(run())


def test_disabled_batch_cannot_execute_and_missing_recovery_provider_blocks(rig):
    rig.provider.enabled = False
    with pytest.raises(RoundRuntimeBlocked): asyncio.run(rig.provider.sample(rig.snapshot, rig.reserve))
    assert not rig.calls
    rig.worker._action(action("traffic_window", mode="batch", token="a"*32))
    rig.resources.batch = None
    with pytest.raises(RoundRuntimeBlocked): asyncio.run(rig.resources.prepare_cleanup(rig.ledger.current()))


def test_coordinator_startup_recovery_drains_batch_before_zero_with_flag_off(rig):
    async def run():
        rig.fault["raise"] = True
        with pytest.raises(Exception): await rig.worker._measure("measuring_baseline")
        rig.fault["raise"] = False
        rig.calls.clear()
        rig.resources.batch = NativeRoundBatch(rig.resources, rig.ledger, enabled=False)
        rig.resources._traffic_absent = lambda _: True
        async def stop(desired):
            assert rig.ledger.current()["actions"][0]["cleanupVerified"] is True
            assert {role for _, role, _ in rig.calls} == {"cancel"}
            result, _ = rig.store.request(desired)
            return {"generation": result["generation"]}
        async def released(_):
            return {**dict.fromkeys(("trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent"), True),
                    "observedAt": timestamp()}
        rig.resources.request, rig.resources.release_proof = stop, released
        worker = NativeRoundCoordinator(rig.ledger, rig.resources, poll_seconds=.001, monotonic=DeadlineClock(), cleanup_timeout=.3)
        await worker.recover()
        await worker.wait()
        result = rig.ledger.current()
        assert result["stage"] == "completed" and result["executionOutcome"] == "failed"
        assert result["cleanupStatus"] == "verified"
    asyncio.run(run())


@pytest.mark.parametrize("stale", [False, True])
def test_coordinator_maps_all_100_windows_without_refreshing_old_evidence(tmp_path, stale):
    from backend.tests.test_onprem_batch_traffic import binding
    from backend.tests.test_onprem_round_runtime import Resources, window
    async def run():
        ledger = RoundLedger(tmp_path / "rounds.db")
        initial = ledger.reserve(request(50), baseline_verified=True, capabilities={"start": True})
        bindings = [binding(i) for i in range(50)]
        owners = [{"supi": b["supi"], "scenario": "baseline", "slice": "embb", "sessionId": b["sessionId"],
                   "podUid": b["podUid"], "ueIp": b["ip"], "tun": b["tun"], "upf": b["upf"]} |
                   {k: b[k] for k in ("smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch")} for b in bindings]
        ledger.update(initial["roundId"], initial["sequence"], {"generation": 18, "stage": "verifying_connectivity", "perUe": owners})
        resources = Resources()
        finished = time.time() - (16 if stale else .5)
        class Provider:
            enabled = True
            async def sample(self, snapshot, reserve, **_kwargs):
                jobs = build_jobs(bindings)
                serialized = [asdict(j) for j in jobs]
                reserve("a"*32, bindings, serialized, {b["supi"]: 200 for b in bindings}, 10000)
                reports = []
                by_supi = {o["supi"]: o for o in owners}
                for job in jobs:
                    reports.append(window({"binding": {**by_supi[job.supi], "ip": job.ue_ip, "generation": job.generation},
                        "direction": job.direction, "receiver_uid": job.receiver_uid, "endpoint": job.endpoint,
                        "port": job.port, "duration": 5, "offered_mbps": .2}, finished=finished))
                return {"token": "a"*32, "jobs": serialized, "reports": reports, "cleanupVerified": True}
        resources.batch = Provider()
        worker = NativeRoundCoordinator(ledger, resources)  # Public admission remains one UE.
        assert worker.verified_max_ues == 1
        if stale:
            with pytest.raises(RoundRuntimeBlocked): await worker._measure("measuring_baseline")
            assert ledger.current()["measurements"] == []
        else:
            await worker._measure("measuring_baseline")
            result = ledger.current()
            assert len(result["measurements"]) == 50
            assert sum(len(r["windows"]) for r in result["measurements"]) == 100
            assert abs(seconds(result["observedAt"]) - finished) < .00001
    asyncio.run(run())


def test_cancel_during_prelaunch_native_guard_starts_no_new_worker(rig):
    original = rig.controller.adapter.observe
    def cancel_after_read(generation):
        value = original(generation)
        rig.worker._cancel.set()
        return value
    rig.controller.adapter.observe = cancel_after_read
    with pytest.raises(RoundRuntimeBlocked, match="cancelled"):
        asyncio.run(rig.worker._measure("measuring_baseline"))
    assert not any(role in {"server", "client"} for _, role, _ in rig.calls)
    assert rig.ledger.current()["actions"][0]["cleanupVerified"] is False


def test_reducer_failure_persists_bounded_receipt_before_first_cancel(rig):
    original = rig.traffic._run
    cancelled = []
    def corrupt_server(args, timeout):
        output = original(args, timeout)
        if args[9] == "server":
            lines = []
            for line in output.splitlines():
                fields = line.split("\t")
                report = json.loads(base64.b64decode(fields[5]))
                report["start"]["connected"][0]["remote_host"] = "172.22.62.10"
                fields[5] = base64.b64encode(json.dumps(report).encode()).decode()
                lines.append("\t".join(fields))
            return "\n".join(lines)
        if args[9] == "cancel":
            receipt = next(a for a in rig.ledger.current()["actions"] if a.get("kind") == "traffic_failure")
            assert receipt["code"] == "batch.receiver_socket_identity_mismatch"
            assert receipt["phase"] == "evidence_reduce"
            assert len(receipt["workerExits"]) == 2
            assert all(r["clientExit"] == r["serverExit"] == 0 for r in receipt["workerExits"])
            assert "token" not in receipt and "stderr" not in receipt
            cancelled.append(True)
        return output
    rig.traffic._run = corrupt_server
    with pytest.raises(Exception, match="receiver socket"):
        asyncio.run(rig.worker._measure("measuring_baseline"))
    assert len(cancelled) == 4


def test_failure_receipt_rejects_foreign_token_raw_fields_and_round(rig):
    asyncio.run(rig.worker._measure("measuring_baseline"))
    window = rig.ledger.current()["actions"][0]
    persist = rig.provider._failure_reporter(rig.snapshot)
    assert persist("b"*32, "evidence_reduce", "batch.worker_failed", []) is False
    assert persist(window["token"], "evidence_reduce", "batch.worker_failed", [{"key":"u00-ul", "stderr":"secret"}]) is False
    assert persist(window["token"], "evidence_reduce", "untrusted", []) is False
    other = {**rig.snapshot, "generation":999}
    assert rig.provider._failure_reporter(other)(window["token"], "cleanup", "batch.worker_failed", []) is False


def test_failure_receipt_persists_transport_elapsed_beyond_exec_budget(rig):
    asyncio.run(rig.worker._measure("measuring_baseline"))
    window = rig.ledger.current()["actions"][0]
    row = {"kind": "transport", "role": "release", "pod": "cv-ue-g1-0",
           "transportSubstage": "after_preflight_read", "elapsedSeconds": 39.5, "budgetSeconds": 38}
    assert rig.provider._failure_reporter(rig.snapshot)(window["token"], "client_measurement",
                                                        "batch.transport_deadline_expired", [row]) is True
    receipt = [a for a in rig.ledger.current()["actions"] if a.get("kind") == "traffic_failure"][-1]
    assert receipt["workerExits"] == [row]
