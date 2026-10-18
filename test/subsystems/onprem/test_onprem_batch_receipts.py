"""Temporary-ledger-only checks: no live DB migrations or cluster operations."""
from copy import deepcopy
from contextlib import contextmanager
import asyncio
from dataclasses import asdict
import json
import sqlite3
import pytest
from backend.onprem.traffic.protocol import build_jobs
from backend.onprem.storage.rounds import RoundLedger
from backend.onprem.scenarios.contracts import RoundConflict
from test.subsystems.onprem.test_onprem_round_batch import rig

def seed(rig):
    bindings=rig.provider._bindings(rig.snapshot)
    jobs=build_jobs(bindings)
    token='a'*32
    manifest=[asdict(j) for j in jobs]
    rig.reserve(token,bindings,manifest,{j.supi:j.offered_kbps for j in jobs},10000)
    raw={j.key:{'client':{'payload':'x'*4096}} for j in jobs}
    timing={'observerNow':100.,**{name+suffix:None for name in
        ('startedAt','finishedAt','receiverStartedAt','receiverFinishedAt') for suffix in ('Min','Max')}}
    return token,manifest,raw,timing

def append(rig,token,jobs,timing,**kwargs):
    return rig.ledger.batch_checkpoint(rig.snapshot['roundId'],rig.snapshot['generation'],token,jobs,
                                        'native_postflight',timing,**kwargs)


def test_control_projection_four_transport_reads_never_load_raw(rig,monkeypatch):
    from backend.onprem.traffic.protocol import worker_command
    from backend.onprem.evidence import batch_receipts as receipts
    token,manifest,raw,timing=seed(rig)
    append(rig,token,manifest,timing,raw=raw)
    jobs=build_jobs(rig.provider._bindings(rig.snapshot))
    queries=[]; original=rig.ledger.connection
    @contextmanager
    def traced():
        with original() as db:
            db.set_trace_callback(queries.append)
            yield db
    monkeypatch.setattr(rig.ledger,'connection',traced)
    monkeypatch.setattr(rig.ledger,'current',lambda: pytest.fail('transport hydrated public evidence'))
    monkeypatch.setattr(receipts,'hydrate',lambda *args: pytest.fail('transport hydrated raw'))
    encode=receipts.encoded
    def safe_encode(value):
        assert 'payload' not in str(value)
        return encode(value)
    monkeypatch.setattr(receipts,'encoded',safe_encode)
    monkeypatch.setattr(rig.traffic,'_run',lambda *args,**kwargs:'')
    rig.provider._transport(jobs,rig.snapshot)(jobs[0].ue_pod,jobs[0].ue_uid,worker_command('cancel',token),5)
    assert sum(q.startswith('SELECT snapshot FROM rounds') for q in queries)==4
    assert not any('raw_json' in q.lower() for q in queries)
    control=rig.ledger.batch_control()
    assert control['controlOnly'] is True
    assert set(control)<= {'controlOnly','roundId','generation','stage','executionOutcome','fleetLease','perUe','actions'}
    assert not any(k in str(control) for k in ('rawRecords','workerDiagnostics','measurements','effectVerified'))
    assert control['perUe'] == [{key: rig.snapshot['perUe'][0][key]
                                 for key in ('supi', 'scenario', 'slice', 'podUid')}]
    assert all('pod' not in row for row in control['perUe'])


def test_control_projection_retains_exact_detached_recovery_identity(rig):
    token, jobs, raw, timing = seed(rig)
    append(rig, token, jobs, timing, raw=raw)
    reservation = {'schemaVersion': 'cityverse.detached-batch/v1', 'token': token,
                   'roles': [{'role': 'server', 'podUid': 'uid'}], 'jobs': deepcopy(jobs)}
    with rig.ledger.connection() as db:
        value = json.loads(db.execute('SELECT snapshot FROM rounds').fetchone()[0])
        value['actions'][0].update(executionMode='detached-shard-v1',
                                   detachedReservation=deepcopy(reservation))
        db.execute('UPDATE rounds SET snapshot=?', (json.dumps(value),))
    control = rig.ledger.batch_control()
    projected = control['actions'][0]
    assert projected['executionMode'] == 'detached-shard-v1'
    assert projected['detachedReservation'] == reservation
    assert rig.provider._detached_recovery_owned(value['actions'][0], value) is True
    changed = deepcopy(value['actions'][0])
    changed['detachedReservation']['token'] = 'b' * 32
    assert rig.provider._detached_recovery_owned(changed, value) is False


@pytest.mark.parametrize('mode,reservation', [
    ('detached-shard-v1', None),
    (None, {'schemaVersion': 'cityverse.detached-batch/v1'}),
    ('unknown', {}),
    ('detached-shard-v1', {'padding': 'x' * 49153}),
])
def test_control_projection_rejects_unpaired_unknown_or_oversized_detached_identity(
        rig, mode, reservation):
    token, jobs, raw, timing = seed(rig)
    append(rig, token, jobs, timing, raw=raw)
    with rig.ledger.connection() as db:
        value = json.loads(db.execute('SELECT snapshot FROM rounds').fetchone()[0])
        value['actions'][0]['executionMode'] = mode
        value['actions'][0]['detachedReservation'] = reservation
        db.execute('UPDATE rounds SET snapshot=?', (json.dumps(value),))
    with pytest.raises(ValueError, match='detached batch control reservation'):
        rig.ledger.batch_control()


@pytest.mark.parametrize('fault',['deleted','binding','hash','reference','null_reference','missing_diagnostics','missing_action','token','jobs'])
def test_control_projection_rejects_corrupt_metadata(rig,fault):
    token,jobs,raw,timing=seed(rig)
    append(rig,token,jobs,timing,raw=raw)
    with rig.ledger.connection() as db:
        value=json.loads(db.execute('SELECT snapshot FROM rounds').fetchone()[0])
        if fault=='deleted': db.execute('DELETE FROM batch_raw_receipts')
        elif fault=='binding': db.execute("UPDATE batch_raw_receipts SET binding_sha='bad'")
        elif fault=='hash': db.execute("UPDATE batch_raw_receipts SET raw_sha='bad'")
        elif fault=='reference': value['actions'][0]['workerDiagnostics']['rawRecordsRef']['sha256']='f'*64
        elif fault=='null_reference':
            db.execute('DELETE FROM batch_raw_receipts')
            value['actions'][0]['workerDiagnostics']['rawRecordsRef']=None
        elif fault=='missing_diagnostics': value['actions'][0].pop('workerDiagnostics')
        elif fault=='missing_action': value['actions']=[]
        elif fault=='token': value['actions'][0]['token']='b'*32
        elif fault=='jobs': value['actions'][0]['jobs'][0]['port']+=1
        db.execute('UPDATE rounds SET snapshot=?',(json.dumps(value),))
    with pytest.raises(ValueError):rig.ledger.batch_control()


def test_control_is_not_raw_acceptance_public_read_still_checks_hash(rig):
    token,jobs,raw,timing=seed(rig)
    append(rig,token,jobs,timing,raw=raw)
    with rig.ledger.connection() as db:
        db.execute("UPDATE batch_raw_receipts SET raw_json='{}'")
    assert rig.ledger.batch_control()['controlOnly'] is True
    with pytest.raises(ValueError):rig.ledger.current()


@pytest.mark.parametrize('fault',['round','generation','completed','quiet','current_generation'])
def test_control_preserves_owner_refusal(rig,fault,monkeypatch):
    token,jobs,raw,timing=seed(rig)
    append(rig,token,jobs,timing,raw=raw)
    supplied=deepcopy(rig.snapshot)
    if fault=='round': supplied['roundId']='wrong'
    elif fault=='generation': supplied['generation']+=1
    elif fault=='quiet': monkeypatch.setattr(rig.resources,'policy_quiet',lambda:False)
    elif fault=='current_generation': monkeypatch.setattr(rig.resources,'current_generation',lambda:{'generation':999})
    else:
        with rig.ledger.connection() as db:
            value=json.loads(db.execute('SELECT snapshot FROM rounds').fetchone()[0]);value['stage']='completed'
            db.execute('UPDATE rounds SET snapshot=?',(json.dumps(value),))
    assert rig.provider._owned(supplied) is False


def test_real_batch_control_projects_lease_and_fences_stale_or_malformed_scope(rig):
    owner = rig.provider._bindings(rig.snapshot)[0]
    identity = {key: owner[key] for key in ('supi','slice','generation','podUid','ip','sessionId',
                                             'tun','upf','smContextRef','pfcpSeid','dnn','sst','sd','upfEpoch')}
    identity['interface'] = identity.pop('tun')
    lease = {'generation': rig.snapshot['generation'], 'fleetDigest': 'a'*64,
             'counts': {'embb': 1, 'urllc': 0, 'mmtc': 0, 'v2x': 0},
             'supis': [owner['supi']], 'identities': [identity]}
    supplied = {**deepcopy(rig.snapshot), 'fleetLease': deepcopy(lease)}
    with rig.ledger.connection() as db:
        value = json.loads(db.execute('SELECT snapshot FROM rounds').fetchone()[0])
        value['fleetLease'] = deepcopy(lease)
        db.execute('UPDATE rounds SET snapshot=?', (json.dumps(value),))
    control = RoundLedger(rig.ledger.path).batch_control()
    assert control['fleetLease'] == lease
    assert rig.provider._owned(supplied) is True
    stale = deepcopy(supplied); stale['fleetLease']['fleetDigest'] = 'b'*64
    assert rig.provider._owned(stale) is False
    with rig.ledger.connection() as db:
        value = json.loads(db.execute('SELECT snapshot FROM rounds').fetchone()[0])
        value['fleetLease']['fleetDigest'] = 'malformed'
        db.execute('UPDATE rounds SET snapshot=?', (json.dumps(value),))
    assert rig.provider._owned(supplied) is False

def test_raw_is_once_durable_and_restart_public_snapshot_hydrates(rig,monkeypatch):
    token,jobs,raw,timing=seed(rig)
    first=append(rig,token,jobs,timing,raw=raw)
    with rig.ledger.connection() as db:
        before=db.execute('SELECT * FROM batch_raw_receipts').fetchone()
        snapshot=db.execute('SELECT snapshot FROM rounds').fetchone()[0]
        assert 'rawRecordsRef' in snapshot and 'x'*4096 not in snapshot
    with rig.ledger.connection() as db:
        # Appending a checkpoint must never SELECT raw_json or update raw table.
        db.execute("CREATE TRIGGER no_raw_update BEFORE UPDATE ON batch_raw_receipts BEGIN SELECT RAISE(ABORT,'raw rewrite'); END")
    queries=[]
    original=rig.ledger.connection
    @contextmanager
    def traced():
        with original() as db:
            db.set_trace_callback(queries.append)
            yield db
    with monkeypatch.context() as scoped:
        scoped.setattr(rig.ledger,'connection',traced)
        scoped.setattr(rig.ledger,'current',lambda: pytest.fail('checkpoint must not hydrate current'))
        second=append(rig,token,jobs,{**timing,'observerNow':101.},raw_sha=first['rawSha256'])
    assert not any('raw_json' in query.lower() for query in queries)
    assert not any(query.lstrip().upper().startswith(('INSERT INTO BATCH_RAW','UPDATE BATCH_RAW')) for query in queries)
    assert second['sequence']==first['sequence']+1
    with rig.ledger.connection() as db:
        assert db.execute('SELECT * FROM batch_raw_receipts').fetchone()==before
    public=RoundLedger(rig.ledger.path).current()
    diagnostic=public['actions'][0]['workerDiagnostics']
    assert diagnostic['rawRecords']==raw and 'rawRecordsRef' not in diagnostic
    assert len(diagnostic['checkpoints'])==2
    updated=rig.ledger.update(public['roundId'],public['sequence'],{'actions':public['actions']})
    assert updated['actions'][0]['workerDiagnostics']['rawRecords']==raw

@pytest.mark.parametrize('fault',['token','jobs','round','generation','hash','replace_raw'])
def test_checkpoint_identity_and_raw_are_immutable(rig,fault):
    token,jobs,raw,timing=seed(rig)
    receipt=append(rig,token,jobs,timing,raw=raw)
    options={'raw_sha':receipt['rawSha256']}
    if fault=='token': token='b'*32
    elif fault=='jobs': jobs=deepcopy(jobs); jobs[0]['port']+=1
    elif fault=='round': rig.snapshot['roundId']='other'
    elif fault=='generation': rig.snapshot['generation']+=1
    elif fault=='hash': options['raw_sha']='f'*64
    elif fault=='replace_raw': options['raw']=raw
    with pytest.raises(ValueError): append(rig,token,jobs,timing,**options)

@pytest.mark.parametrize('fault',['delete','content','hash','reference','missing_diagnostics','missing_action'])
def test_corrupt_or_missing_receipt_fails_closed(rig,fault):
    token,jobs,raw,timing=seed(rig)
    append(rig,token,jobs,timing,raw=raw)
    with rig.ledger.connection() as db:
        if fault=='delete': db.execute('DELETE FROM batch_raw_receipts')
        elif fault=='content': db.execute("UPDATE batch_raw_receipts SET raw_json='{}'")
        elif fault=='hash': db.execute("UPDATE batch_raw_receipts SET raw_sha='bad'")
        else:
            value=json.loads(db.execute('SELECT snapshot FROM rounds').fetchone()[0])
            if fault=='reference': value['actions'][0]['workerDiagnostics']['rawRecordsRef']['sha256']='bad'
            elif fault=='missing_diagnostics': value['actions'][0].pop('workerDiagnostics')
            else: value['actions']=[]
            db.execute('UPDATE rounds SET snapshot=?',(json.dumps(value),))
    with pytest.raises(ValueError): rig.ledger.current()

def test_failed_snapshot_transaction_rolls_back_raw_insert(rig):
    token,jobs,raw,timing=seed(rig)
    with rig.ledger.connection() as db:
        db.execute("CREATE TRIGGER fail_snapshot BEFORE UPDATE ON rounds BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    with pytest.raises(sqlite3.IntegrityError): append(rig,token,jobs,timing,raw=raw)
    with rig.ledger.connection() as db:
        assert db.execute('SELECT COUNT(*) FROM batch_raw_receipts').fetchone()[0]==0
    assert 'workerDiagnostics' not in rig.ledger.current()['actions'][0]

def test_old_inline_history_is_not_rewritten_or_referenced(rig):
    token,jobs,raw,timing=seed(rig)
    public=rig.ledger.current()
    public['actions'][0]['workerDiagnostics']={'rawRecords':raw,'checkpoints':[],'validated':False}
    with rig.ledger.connection() as db:
        original=json.dumps(public)
        db.execute('UPDATE rounds SET snapshot=?',(original,))
        db.execute('DROP TABLE batch_raw_receipts')
    reopened=RoundLedger(rig.ledger.path)
    assert reopened.current()==public
    with reopened.connection() as db:
        assert db.execute('SELECT snapshot FROM rounds').fetchone()[0]==original
        assert db.execute('SELECT COUNT(*) FROM batch_raw_receipts').fetchone()[0]==0

def test_ordinary_update_cannot_change_or_drop_original_raw(rig):
    token,jobs,raw,timing=seed(rig)
    append(rig,token,jobs,timing,raw=raw)
    public=rig.ledger.current()
    public['actions'][0]['workerDiagnostics']['rawRecords'][jobs[0]['key']]['client']['payload']='altered'
    with pytest.raises(ValueError): rig.ledger.update(public['roundId'],public['sequence'],{'actions':public['actions']})
    assert rig.ledger.current()['actions'][0]['workerDiagnostics']['rawRecords']==raw


def test_checkpoint_write_failure_does_not_skip_two_cleanup_sweeps(rig,monkeypatch):
    def broken(*args,**kwargs): raise sqlite3.OperationalError('injected persistence failure')
    monkeypatch.setattr(rig.ledger,'batch_checkpoint',broken)
    with pytest.raises(sqlite3.OperationalError): asyncio.run(rig.worker._measure('measuring_baseline'))
    assert sum(role=='cancel' for _,role,_ in rig.calls)==4
    action=rig.ledger.current()['actions'][0]
    assert action['effectVerified'] is False and 'workerDiagnostics' not in action


def test_type_strict_raw_comparison_does_not_accept_boolean_substitution():
    from backend.onprem.evidence.batch_receipts import same_json
    assert not same_json({'nested':[1]},{'nested':[True]})
    assert not same_json({'nested':[1]},{'nested':[1.0]})
