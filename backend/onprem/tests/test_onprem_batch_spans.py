"""Offline bounded diagnostics; never changes native or receiver acceptance."""
from copy import deepcopy
import itertools
import pytest
from backend.onprem.scenarios.batch_traffic import _BatchSpans, validate_batch_spans, SPAN_NAMES
from backend.onprem.scenarios.rounds import RoundLedger
from backend.onprem.tests.test_onprem_parallel_postflight import fixture, run, closed
from backend.onprem.tests.test_onprem_batch_receipts import seed, append
from backend.onprem.tests.test_onprem_round_batch import rig


def valid():
    return {'schema':'cityverse.batch-spans/v1','clockAvailable':True,
            'spans':{'native_postflight':{'start':1.,'end':2.}}}


@pytest.mark.parametrize('fault',['nan','inf','bool','negative','backward','missing','extra','unknown','schema','null_start','too_large','overflow'])
def test_strict_diagnostic_schema(fault):
    value=valid();row=value['spans']['native_postflight']
    if fault=='nan':row['start']=float('nan')
    elif fault=='inf':row['end']=float('inf')
    elif fault=='bool':row['end']=True
    elif fault=='negative':row['start']=-1
    elif fault=='backward':row['end']=.5
    elif fault=='missing':del row['end']
    elif fault=='extra':row['raw']='forbidden'
    elif fault=='unknown':value['spans']['foreign']=value['spans'].pop('native_postflight')
    elif fault=='schema':value['schema']='wrong'
    elif fault=='null_start':row['start']=None
    elif fault=='overflow':row['end']=10**1000
    else:value['spans']={name:{'start':10**150,'end':10**150} for name in SPAN_NAMES}
    assert validate_batch_spans(value) is False


@pytest.mark.parametrize('last',[9.,float('nan'),float('inf'),True])
def test_invalid_monotonic_clock_never_skips_work_or_fabricates_end(last):
    clock=iter([10.,last]);spans=_BatchSpans(lambda:next(clock));calls=[]
    with spans.measure('worker_join'):calls.append('actual join')
    value=spans.snapshot()
    assert calls==['actual join'] and value['clockAvailable'] is False
    assert value['spans']['worker_join']=={'start':0.,'end':None}
    assert validate_batch_spans(value)


def test_exception_records_real_span_end_and_keeps_original_exception():
    clock=iter([10.,12.]);spans=_BatchSpans(lambda:next(clock));original=OSError('actual failure')
    with pytest.raises(OSError) as caught:
        with spans.measure('native_postflight'):raise original
    assert caught.value is original
    assert spans.snapshot()['spans']['native_postflight']=={'start':0.,'end':2.}


def test_true_join_and_overlap_frozen_snapshots_without_more_checkpoints(monkeypatch):
    case=fixture(monkeypatch);batch=case[0];original=batch.diagnostic_reporter;points=[]
    counter=itertools.count(100, .01);batch.monotonic=lambda:next(counter)
    def reporter(token,phase,raw,diagnostics):
        points.append((phase,deepcopy(diagnostics)))
        return original(token,phase,raw,diagnostics)
    batch.diagnostic_reporter=reporter
    run(case);closed(case)
    assert [p for p,_ in points]==['native_postflight','evidence_reduce','final_freshness']
    first=points[0][1]['phaseSpans'];last=points[-1][1]['phaseSpans']
    assert first['spans']=={'immutable_checkpoint':{'start':0.,'end':None}}
    assert validate_batch_spans(first) and validate_batch_spans(last)
    assert set(last['spans'])==SPAN_NAMES
    spans=last['spans']
    assert all(v['end'] is not None and v['end']>=v['start'] for v in spans.values())
    assert spans['worker_join']['end']<=spans['cancel_sweep2']['start']
    assert spans['cancel_sweep2']['end']<=spans['cleanup']['end']
    assert max(spans['native_postflight']['start'],spans['cancel_sweep1']['start']) <= min(spans['native_postflight']['end'],spans['cancel_sweep1']['end'])


def test_old_checkpoint_restart_new_optional_spans_preserves_raw(rig):
    token,jobs,raw,timing=seed(rig);receipt=append(rig,token,jobs,timing,raw=raw)
    first=rig.ledger.current();oldpoint=deepcopy(first['actions'][0]['workerDiagnostics']['checkpoints'][0])
    enriched={**timing,'phaseSpans':valid()}
    append(rig,token,jobs,enriched,raw_sha=receipt['rawSha256'])
    reopened=RoundLedger(rig.ledger.path).current()
    diagnostics=reopened['actions'][0]['workerDiagnostics']
    assert diagnostics['checkpoints'][0]==oldpoint and 'phaseSpans' not in oldpoint
    assert diagnostics['checkpoints'][1]['phaseSpans']==valid()
    assert diagnostics['rawRecords']==raw and diagnostics['validated'] is False


def test_malformed_diagnostics_roll_back_without_hydration(rig,monkeypatch):
    from backend.onprem.evidence import batch_receipts as receipts
    token,jobs,raw,timing=seed(rig);receipt=append(rig,token,jobs,timing,raw=raw)
    prior=rig.ledger.current()
    with monkeypatch.context() as patch:
        patch.setattr(receipts,'hydrate',lambda *a:pytest.fail('checkpoint hydrated raw'))
        invalid=valid();invalid['spans']['native_postflight']['end']=float('nan')
        with pytest.raises(ValueError):append(rig,token,jobs,{**timing,'phaseSpans':invalid},raw_sha=receipt['rawSha256'])
    assert rig.ledger.current()==prior
