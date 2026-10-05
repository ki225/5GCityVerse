"""Offline diagnostics retain original failed gate, never relax freshness."""
from copy import deepcopy
import importlib.util
from pathlib import Path
from types import SimpleNamespace
import pytest
from backend.onprem.evidence.commissioning_snapshot import safe_freshness_diagnostic
from backend.onprem.tests.test_onprem_commissioning_snapshot import maturity_fixture
from backend.onprem.tests.test_onprem_amf_ambr import ts
from backend.onprem.tests.local_runner import require_current_runner


@pytest.mark.parametrize('fault,gate',[
    ('future','initial_window'),('deadline','maturity_budget'),
    ('drift','clock_continuity'),('old_after_wait','final_window'),
    ('oversleep','maturity_deadline'),('invalid_stamp','parse_timestamps')])
def test_exact_original_gate_is_retained(tmp_path,fault,gate):
    f,wall,mono,slept=maturity_fixture(tmp_path,1.1 if fault=='future' else .8)
    original=deepcopy(f.upf)
    if fault=='old_after_wait':f.upf['sessions'][0]['observedAt']=ts(85.5)
    if fault=='invalid_stamp':f.upf['observedAt']='not-a-timestamp-secret'
    if fault=='deadline':
        def change(phase,value):
            if phase=='receiver_ip':mono[0]=111.5
            return value
        f.change=change
    sleep=f.factory.sleeper
    def changed_sleep(delay):
        sleep(delay)
        if fault=='drift':wall[0]+=.2
        if fault=='oversleep':wall[0]+=12;mono[0]+=12
    f.factory.sleeper=changed_sleep
    result=f.factory.observe(f.rig.supi)
    assert result['available'] is False
    diag=result['freshnessDiagnostic']
    assert diag['gate']==gate and safe_freshness_diagnostic(diag)==diag
    assert 'secret' not in str(diag)
    if fault=='future':
        assert diag['sourceAgesSeconds']['upf']==pytest.approx(-1.1) and slept==[]
    if fault=='old_after_wait':
        assert diag['sourceAgesSeconds']['target_session']==pytest.approx(15.3)
    if fault=='drift':assert diag['clockDeltaSeconds']==pytest.approx(.2)
    if fault not in ('old_after_wait','invalid_stamp'):assert f.upf==original


def test_success_payload_not_extended_and_no_extra_observation(tmp_path):
    f,wall,mono,slept=maturity_fixture(tmp_path)
    original=deepcopy(f.upf)
    result=f.factory.observe(f.rig.supi)
    assert result['available'] is True and 'freshnessDiagnostic' not in result
    assert result['upf']==original and slept==[pytest.approx(.8)]


@pytest.mark.parametrize('fault',['extra','enum','bool','nan','inf','missing','raw_secret'])
def test_projection_rejects_unbounded_or_invalid_fields(tmp_path,fault):
    f,*_=maturity_fixture(tmp_path,1.1)
    diagnostic=f.factory.observe(f.rig.supi)['freshnessDiagnostic']
    if fault=='extra':diagnostic['secret']='never-export'
    elif fault=='enum':diagnostic['gate']='raw-secret'
    elif fault=='bool':diagnostic['remainingSeconds']=True
    elif fault=='nan':diagnostic['clockDeltaSeconds']=float('nan')
    elif fault=='inf':diagnostic['receiverAgeSeconds']=float('inf')
    elif fault=='missing':diagnostic['sourceAgesSeconds'].pop('upf')
    else:diagnostic['sourceAgesSeconds']['upf']='raw-secret'
    assert safe_freshness_diagnostic(diagnostic) is None


def test_runner_only_exports_safe_failed_snapshot(tmp_path,monkeypatch):
    lab=require_current_runner().parent
    monkeypatch.syspath_prepend(str(lab))
    spec=importlib.util.spec_from_file_location('snapshot167_runner',lab/'two_ue_baseline_arm117.py')
    runner=importlib.util.module_from_spec(spec);spec.loader.exec_module(runner)
    inventory=tmp_path/'inventory';inventory.write_text('{}')
    experiment=runner.RetainedExperiment(lambda _:None,None,inventory)
    f,*_=maturity_fixture(tmp_path/'fixture',1.1)
    native=f.factory.observe(f.rig.supi)
    experiment.baseline=SimpleNamespace(native=native)
    original=RuntimeError('do-not-export-secret')
    experiment._error(original)
    assert experiment.diagnostics()['baselineSnapshotFreshness']==native['freshnessDiagnostic']
    assert 'do-not-export-secret' not in str(experiment.diagnostics())
    native['freshnessDiagnostic']['extra']='do-not-export-secret'
    experiment._error(original)
    assert 'baselineSnapshotFreshness' not in experiment.diagnostics()
