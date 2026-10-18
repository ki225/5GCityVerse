"""Publication remains control-only; actual raw hashes are never skipped."""
from copy import deepcopy
import json
import sqlite3
import pytest
from backend.onprem.evidence import batch_receipts as receipts
from backend.onprem.storage.rounds import RoundLedger
from backend.onprem.scenarios.contracts import RoundConflict
from test.subsystems.onprem.test_onprem_batch_receipts import seed, append
from test.subsystems.onprem.test_onprem_round_batch import rig


def prepared(rig):
    token,jobs,raw,timing=seed(rig)
    append(rig,token,jobs,timing,raw=raw)
    with rig.ledger.connection() as db:
        s=json.loads(db.execute('SELECT snapshot FROM rounds').fetchone()[0])
        s['stage']='measuring_result';s['actions'][0]['stage']='measuring_result'
        db.execute('UPDATE rounds SET snapshot=?',(json.dumps(s),))
    return dict(round_id=s['roundId'],generation=s['generation'],identifier=s['actions'][0]['id'],
        token=token,jobs=jobs,stage='measuring_result',reports=[{'finishedAt':105}],
        measurements=[{'observedAt':'1970-01-01T00:01:45+00:00'}],
        observed_at='1970-01-01T00:01:45+00:00',finished_at='1970-01-01T00:01:46+00:00')


def test_exact_legacy_output_no_hydrate_or_raw_reencoding_in_transitions(rig,monkeypatch):
    args=prepared(rig)
    old=RoundLedger(rig.tmp_path/'old.db')
    with sqlite3.connect(rig.ledger.path) as src,sqlite3.connect(old.path) as dst:src.backup(dst)
    current=old.current();actions=deepcopy(current['actions'])
    actions[0].update(accepted=True,installed=True,effectVerified=True,cleanupVerified=True,
        finishedAt=args['finished_at'],reports=args['reports'])
    current=old.update(current['roundId'],current['sequence'],dict(actions=actions,
        measurements=args['measurements'],observedAt=args['observed_at']))
    expected=old.update(current['roundId'],current['sequence'],dict(stage='results_ready',executionOutcome='passed'))
    with monkeypatch.context() as patch:
        patch.setattr(receipts,'hydrate',lambda *a:pytest.fail('publication hydrated reports'))
        encode=receipts.encoded
        def checked(value):
            assert 'payload' not in str(value)
            return encode(value)
        patch.setattr(receipts,'encoded',checked)
        cursor=rig.ledger.finish_batch_action(**args)
        result=rig.ledger.publish_batch_results(cursor)
    assert result['controlOnly'] is True and 'observedAt' not in result
    assert rig.ledger.current()==expected
    assert rig.ledger.current()['observedAt']==args['observed_at']  # no redating stale input


@pytest.mark.parametrize('fault',['raw','hash','binding','missing','reference','no_reference','token','jobs'])
def test_tamper_missing_receipt_refused_transaction_unchanged(rig,fault):
    args=prepared(rig)
    with rig.ledger.connection() as db:
        s=json.loads(db.execute('SELECT snapshot FROM rounds').fetchone()[0])
        if fault=='raw':db.execute("UPDATE batch_raw_receipts SET raw_json='{}'")
        elif fault=='hash':db.execute("UPDATE batch_raw_receipts SET raw_sha='wrong'")
        elif fault=='binding':db.execute("UPDATE batch_raw_receipts SET binding_sha='wrong'")
        elif fault=='missing':db.execute('DELETE FROM batch_raw_receipts')
        elif fault=='reference':s['actions'][0]['workerDiagnostics']['rawRecordsRef']['sha256']='f'*64
        elif fault=='no_reference':s['actions'][0]['workerDiagnostics'].pop('rawRecordsRef')
        elif fault=='token':args['token']='b'*32
        elif fault=='jobs':args['jobs'][0]['port']+=1
        original=json.dumps(s);db.execute('UPDATE rounds SET snapshot=?',(original,))
    with pytest.raises((ValueError,RoundConflict)):rig.ledger.finish_batch_action(**args)
    with rig.ledger.connection() as db:assert db.execute('SELECT snapshot FROM rounds').fetchone()[0]==original


@pytest.mark.parametrize('fault',['round','generation','stage','identifier','replay','released'])
def test_exact_owner_and_single_finish(rig,fault):
    args=prepared(rig)
    if fault=='round':args['round_id']='foreign'
    elif fault=='generation':args['generation']=True
    elif fault=='stage':args['stage']='measuring_baseline'
    elif fault=='identifier':args['identifier']='foreign'
    elif fault=='replay':rig.ledger.finish_batch_action(**args)
    elif fault=='released':
        with rig.ledger.connection() as db:db.execute('UPDATE rounds SET released=1')
    with pytest.raises(RoundConflict):rig.ledger.finish_batch_action(**args)


@pytest.mark.parametrize('fault',['sequence','stage','generation','raw_after_finish'])
def test_publication_stale_cursor_or_late_raw_corruption_rejected(rig,fault):
    cursor=rig.ledger.finish_batch_action(**prepared(rig))
    if fault=='sequence':cursor['sequence']-=1
    elif fault=='stage':cursor['stage']='measuring_baseline'
    elif fault=='generation':cursor['generation']+=1
    else:
        with rig.ledger.connection() as db:db.execute("UPDATE batch_raw_receipts SET raw_json='{}'")
    with pytest.raises((ValueError,RoundConflict)):rig.ledger.publish_batch_results(cursor)


def test_serialization_failure_rolls_back(rig):
    args=prepared(rig);before=rig.ledger.current()
    args['reports']=[{'bad':float('nan')}]
    with pytest.raises(ValueError):rig.ledger.finish_batch_action(**args)
    assert rig.ledger.current()==before
