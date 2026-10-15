import asyncio, hashlib, json
from copy import deepcopy
from uuid import uuid4
import pytest

from backend.onprem.policy.gen13_round_owned_ue_stop import *
from backend.onprem.scenarios.rounds import RoundConflict, RoundLedger


def fixture():
    jobs=[{"receiver_pod":"n6","receiver_uid":POD_UID,"supi":f"imsi-{i}","direction":d}
          for i in range(50) for d in ("ul","dl")]
    action={"id":ACTION_ID,"kind":"traffic_window","mode":"batch","token":"a"*32,"cleanupVerified":False,"jobs":jobs,
            "bindings":[{"supi":f"imsi-{i}"} for i in range(50)]}
    snap={"roundId":ROUND_ID,"generation":13,"sequence":366,"stage":"cleaning",
          "executionOutcome":"failed","cleanupStatus":"blocked","actions":[action],
          "perUe":[{"supi":f"imsi-{i}"} for i in range(50)],"errors":["original"],
          "measurements":[{"failed":True}]}
    before={"schema":"cityverse.wsl-pre-ready-before/v2","mutationAuthorized":False,
            "roundId":ROUND_ID,"generation":13,"sequence":366,"actionId":ACTION_ID,
            "pod":"n6","podUid":POD_UID,"token":"a"*32,"snapshotDigest":digest(snap),"jobsDigest":digest(jobs),
            "residentCount":50,"residentDigest":digest(snap["perUe"]),
            "nativeIdentityDigest":native_identity_digest(snap["perUe"]),
            "bindingsDigest":digest(action["bindings"])}
    return snap,{"evidence":before,"sha256":digest(before)}


def ledger(tmp_path):
    snap,env=fixture(); value=RoundLedger(tmp_path/"r.db")
    with value.connection() as db:
        db.execute("INSERT INTO rounds(round_id,request_id,fingerprint,snapshot,released) VALUES(?,?,?,?,0)",
                   (ROUND_ID,str(uuid4()),"x",json.dumps(snap)))
    return value,snap,env


def zero(gen=14):
    return {"generation":gen,"requested":0,"allocated":0,"registered":0,
            "pduEstablished":0,"trafficVerified":0,"perUe":[],"status":"requested"}


def test_intent_and_ack_preserve_failed_gen13_history(tmp_path):
    value,snap,env=ledger(tmp_path); stop=str(uuid4())
    assert value.reserve_gen13_round_owned_ue_stop(before_envelope=env,stop_id=stop,now=1)["sequence"]==367
    result=value.complete_gen13_round_owned_ue_stop(stop_id=stop,result=zero(),now=2)
    assert result["sequence"]==368 and result["generation"]==13
    assert result["perUe"]==snap["perUe"] and result["errors"]==snap["errors"]
    assert result["measurements"]==snap["measurements"] and result["executionOutcome"]=="failed"


def test_restart_and_ack_are_idempotent(tmp_path):
    value,_,env=ledger(tmp_path); stop=str(uuid4())
    first=value.reserve_gen13_round_owned_ue_stop(before_envelope=env,stop_id=stop,now=1)
    assert value.reserve_gen13_round_owned_ue_stop(before_envelope=env,stop_id=stop,now=9)==first
    a=value.complete_gen13_round_owned_ue_stop(stop_id=stop,result=zero(),now=2)
    assert value.complete_gen13_round_owned_ue_stop(stop_id=stop,result=zero(),now=20)==a


@pytest.mark.parametrize("fault",["seq","uid","digest","nonzero","generation"])
def test_drift_rejected(tmp_path,fault):
    value,snap,env=ledger(tmp_path); stop=str(uuid4())
    if fault=="seq": env["evidence"]["sequence"]=365; env["sha256"]=digest(env["evidence"])
    elif fault=="uid": env["evidence"]["podUid"]="other"; env["sha256"]=digest(env["evidence"])
    elif fault=="digest": env["sha256"]="0"*64
    if fault in {"seq","uid","digest"}:
        with pytest.raises(RoundConflict): value.reserve_gen13_round_owned_ue_stop(before_envelope=env,stop_id=stop,now=1)
    else:
        value.reserve_gen13_round_owned_ue_stop(before_envelope=env,stop_id=stop,now=1); z=zero()
        if fault=="nonzero": z["registered"]=1
        else: z["generation"]=13
        with pytest.raises(RoundConflict): value.complete_gen13_round_owned_ue_stop(stop_id=stop,result=z,now=2)


def test_controller_zero_runs_only_inside_admission_owner_and_failure_is_durable():
    class Lock:
        held=False
        async def __aenter__(self): self.held=True
        async def __aexit__(self,*_): self.held=False
    class Coordinator:
        def __init__(self,lock): self.lock,self.failed=lock,[]
        def reserve_ue_stop(self,**_): assert self.lock.held; return {"state":"intent"}
        async def request_round_owned_zero(self,_): assert self.lock.held; return zero()
        def complete_ue_stop(self,**_): assert self.lock.held; return {"state":"completed"}
        def record_ue_stop_failure(self,**value): self.failed.append(value)
    lock=Lock(); owner=Coordinator(lock)
    assert asyncio.run(execute(coordinator=owner,admission_lock=lock,envelope={},
                               stop_id=str(uuid4()),now=lambda:1))["state"]=="completed"
    async def fail(_): raise OSError("uncertain")
    owner.request_round_owned_zero=fail
    with pytest.raises(Gen13UeStopBlocked):
        asyncio.run(execute(coordinator=owner,admission_lock=lock,envelope={},
                            stop_id=str(uuid4()),now=lambda:2))
    assert owner.failed and owner.failed[0]["reason"]=="OSError"


def test_startup_intent_requires_exact_file_sha_and_embedded_before_snapshot(tmp_path):
    from backend.onprem.policy.gen13_round_owned_ue_stop import load_startup_intent
    snap,env=fixture(); env["evidence"]["roundSnapshot"]=snap
    env["sha256"]=digest(env["evidence"])
    value={"schema":"cityverse.gen13-round-owned-ue-stop-startup/v1",
           "stopId":str(uuid4()),"expectedSequence":366,"beforeEnvelope":env}
    path=tmp_path/"intent.json"; raw=json.dumps(value,separators=(",",":"),sort_keys=True).encode()
    path.write_bytes(raw)
    settings={"CITYVERSE_GEN13_UE_STOP_FILE":str(path.resolve()),
              "CITYVERSE_GEN13_UE_STOP_SHA256":hashlib.sha256(raw).hexdigest()}
    assert load_startup_intent(settings)["stopId"]==value["stopId"]
    settings["CITYVERSE_GEN13_UE_STOP_SHA256"]="0"*64
    with pytest.raises(Gen13UeStopBlocked): load_startup_intent(settings)


def test_reservation_compares_official_hydrated_batch_snapshot(tmp_path):
    from backend.onprem.evidence import batch_receipts
    snap,_=fixture(); action=snap["actions"][0]
    records={"job-1":{"client":{"exitCode":1}}}
    raw_json=batch_receipts.encoded(records); raw_sha=batch_receipts.digest(raw_json)
    action["workerDiagnostics"]={"rawRecordsRef":{"schema":"cityverse.batch-raw/v1","sha256":raw_sha},
                                 "checkpoints":[],"validated":False}
    value=RoundLedger(tmp_path/"hydrated.db")
    with value.connection() as db:
        db.execute("INSERT INTO rounds(round_id,request_id,fingerprint,snapshot,released) VALUES(?,?,?,?,0)",
                   (ROUND_ID,str(uuid4()),"hydrated",json.dumps(snap)))
        db.execute("INSERT INTO batch_raw_receipts(round_id,action_id,binding_sha,raw_sha,raw_json) VALUES(?,?,?,?,?)",
                   (ROUND_ID,ACTION_ID,batch_receipts.binding(snap,action),raw_sha,raw_json))
        public=batch_receipts.hydrate(db,snap)
    before={"schema":"cityverse.wsl-pre-ready-before/v2","mutationAuthorized":False,
            "roundId":ROUND_ID,"generation":13,"sequence":366,"actionId":ACTION_ID,
            "pod":"n6","podUid":POD_UID,"token":"a"*32,"snapshotDigest":digest(public),
            "residentCount":50,"residentDigest":digest(public["perUe"]),
            "nativeIdentityDigest":native_identity_digest(public["perUe"]),
            "jobsDigest":digest(public["actions"][0]["jobs"]),
            "bindingsDigest":digest(public["actions"][0]["bindings"])}
    receipt=value.reserve_gen13_round_owned_ue_stop(
        before_envelope={"evidence":before,"sha256":digest(before)},stop_id=str(uuid4()),now=1)
    assert receipt["sequence"]==367
    with value.connection() as db:
        stored=json.loads(db.execute("SELECT snapshot FROM rounds WHERE round_id=?",(ROUND_ID,)).fetchone()[0])
    assert "rawRecordsRef" in stored["actions"][0]["workerDiagnostics"]
    assert "rawRecords" not in stored["actions"][0]["workerDiagnostics"]


def test_fresh_later_failed_cleanup_sequence_replaces_stale_seq366_authority(tmp_path):
    snap,_=fixture(); snap["sequence"]=368
    value=RoundLedger(tmp_path/"later.db")
    with value.connection() as db:
        db.execute("INSERT INTO rounds(round_id,request_id,fingerprint,snapshot,released) VALUES(?,?,?,?,0)",
                   (ROUND_ID,str(uuid4()),"later",json.dumps(snap)))
    action=snap["actions"][0]
    before={"schema":"cityverse.wsl-pre-ready-before/v2","mutationAuthorized":False,
            "roundId":ROUND_ID,"generation":13,"sequence":368,"actionId":ACTION_ID,
            "pod":"n6","podUid":POD_UID,"token":"a"*32,"snapshotDigest":digest(snap),"jobsDigest":digest(action["jobs"]),
            "residentCount":50,"residentDigest":digest(snap["perUe"]),
            "nativeIdentityDigest":native_identity_digest(snap["perUe"]),
            "bindingsDigest":digest(action["bindings"])}
    receipt=value.reserve_gen13_round_owned_ue_stop(
        before_envelope={"evidence":before,"sha256":digest(before)},stop_id=str(uuid4()),now=1)
    assert receipt["sequence"]==369


def test_committed_seq369_resume_waits_for_fresh_established_before_zero(tmp_path):
    from datetime import datetime, timezone
    value,_,env=ledger(tmp_path); stop=str(uuid4())
    intent=value.reserve_gen13_round_owned_ue_stop(before_envelope=env,stop_id=stop,now=1)
    class Resources:
        def __init__(self): self.ready=False; self.requests=0
        def current_generation(self): return {"generation":13,"desired":{"embb":50,"urllc":0,"mmtc":0,"v2x":0},
                                              "result":{"generation":13,"requested":50}}
        def status(self):
            rows=env["evidence"]["roundSnapshot"]["perUe"] if "roundSnapshot" in env["evidence"] else fixture()[0]["perUe"]
            rows=deepcopy(rows)
            for index,row in enumerate(rows): row["observedAt"]=f"changing-{index}-{self.ready}"
            return {"generation":13,"status":"established" if self.ready else "verifying_traffic",
                    "requested":50,"allocated":50,"registered":50,"pduEstablished":50,
                    "trafficVerified":50 if self.ready else 0,"errors":[],"perUe":rows,
                    "observedAt":datetime.now(timezone.utc).isoformat()}
        async def request(self,counts):
            self.requests+=1; assert sum(counts.values())==0; return zero()
    resources=Resources()
    async def sleep(_): resources.ready=True
    owner=Gen13RoundOwnedStopCoordinator(value,resources,readiness_timeout=10,poll_seconds=0,
                                          monotonic=lambda:0,sleep=sleep)
    owner._before=env["evidence"]
    result=asyncio.run(owner.request_round_owned_zero(intent))
    assert result["generation"]==14 and resources.requests==1


@pytest.mark.parametrize("mode",["timeout","identity","generation","desired"])
def test_readiness_wait_rejects_timeout_or_drift(tmp_path,mode):
    from datetime import datetime, timezone
    value,snap,env=ledger(tmp_path); stop=str(uuid4())
    intent=value.reserve_gen13_round_owned_ue_stop(before_envelope=env,stop_id=stop,now=1)
    class Resources:
        def current_generation(self):
            return {"generation":14 if mode=="generation" else 13,
                    "desired":({"embb":49,"urllc":1,"mmtc":0,"v2x":0} if mode=="desired" else
                               {"embb":50,"urllc":0,"mmtc":0,"v2x":0}),
                    "result":{"generation":13,"requested":50}}
        def status(self):
            rows=deepcopy(snap["perUe"])
            if mode=="identity": rows[0]["supi"]="drift"
            return {"generation":13,"status":"verifying_traffic","requested":50,"allocated":50,
                    "registered":50,"pduEstablished":50,"trafficVerified":0,"errors":[],
                    "perUe":rows,"observedAt":datetime.now(timezone.utc).isoformat()}
        async def request(self,_): raise AssertionError("zero requested before readiness")
    owner=Gen13RoundOwnedStopCoordinator(value,Resources(),readiness_timeout=0,
                                          poll_seconds=0,monotonic=lambda:0)
    owner._before=env["evidence"]
    with pytest.raises(Gen13UeStopBlocked): asyncio.run(owner.request_round_owned_zero(intent))
