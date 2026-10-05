import base64
from copy import deepcopy
import json
import time
from types import SimpleNamespace

import pytest

from backend.onprem.runtime.kubeadm import KubeadmDriver
from backend.onprem.runtime.ue import BASE_IMSI, EvidenceUnavailable, timestamp


def fixture():
    supi = f'imsi-{BASE_IMSI}'
    pod = {'metadata': {'name': 'cv-ue-g1-0', 'uid': 'uid1', 'labels': {'cityverse.io/managed-by': 'onprem-ue-controller', 'cityverse.io/generation': '1'}, 'annotations': {'cityverse.io/supis': json.dumps([supi])}}, 'status': {'phase': 'Running'}}
    calls = []
    def runner(args, **kwargs):
        calls.append(args)
        if 'exec' in args:
            disabled = 'uid1' in driver._deregistered_pod_uids or any('deregister disable-5g' in call[-1] for call in calls if 'exec' in call)
            state = b'mm-state: MM-NULL\nrm-state: RM-REGISTERED' if disabled else b'mm-state: MM-REGISTERED/NORMAL-SERVICE\nrm-state: RM-REGISTERED'
            value = base64.b64encode(state if '--exec status' in args[-1] else b'De-registration procedure triggered').decode()
            return SimpleNamespace(returncode=0, stdout=f'{supi}\t{value}\n')
        return SimpleNamespace(returncode=0, stdout=json.dumps(pod))
    driver = KubeadmDriver('onprem-test', runner=runner)
    return driver, pod, calls, supi


def test_deregister_ack_does_not_delete_until_native_release():
    driver, pod, calls, supi = fixture()
    evidence = {'ues': [{'supi': supi, 'amf': {'registered': True}}]}
    driver.retire_owned_pod(pod, evidence)
    assert any('deregister disable-5g' in arg for call in calls for arg in call)
    assert not any('delete' in call for call in calls)
    with pytest.raises(EvidenceUnavailable, match='Waiting for native'):
        driver.retire_owned_pod(pod, evidence)
    assert len([call for call in calls if 'exec' in call and 'deregister disable-5g' in call[-1]]) == 1
    after_ack = timestamp(driver._deregistered_pod_uids['uid1'] + 0.001)
    driver.retire_owned_pod(pod, {'ues': [], 'sources': {name: {'available': True, 'observedAt': after_ack} for name in ('amf', 'smf', 'upf')}})
    assert not any('delete' in call for call in calls)
    after_quiescence = timestamp(driver._quiescent_pod_uids['uid1'] + 0.001)
    driver.retire_owned_pod(pod, {'ues': [], 'sources': {name: {'available': True, 'observedAt': after_quiescence} for name in ('amf', 'smf', 'upf')}})
    assert len([call for call in calls if 'delete' in call]) == 1


@pytest.mark.parametrize('field,value', [('uid', 'replacement'), ('owner', 'other'), ('generation', '2')])
def test_changed_pod_identity_prevents_deregistration(field, value):
    driver, live, calls, _ = fixture()
    expected = deepcopy(live)
    if field == 'uid': live['metadata']['uid'] = value
    elif field == 'owner': live['metadata']['labels']['cityverse.io/managed-by'] = value
    else: live['metadata']['labels']['cityverse.io/generation'] = value
    with pytest.raises(EvidenceUnavailable, match='identity changed'):
        driver.retire_owned_pod(expected, {'ues': []})
    assert not any('exec' in call or 'delete' in call for call in calls)


@pytest.mark.parametrize('context', [{'smf': {'sessionCount': 1}}, {'upf': {'pfcpSeid': '1'}}])
def test_smf_and_kernel_residuals_hold_pod(context):
    driver, pod, calls, supi = fixture()
    driver.retire_owned_pod(pod, {'ues': []})
    with pytest.raises(EvidenceUnavailable, match='Waiting for native'):
        driver.retire_owned_pod(pod, {'ues': [{'supi': supi, **context}]})
    assert not any('delete' in call for call in calls)


def test_missing_deregistration_ack_never_deletes():
    driver, pod, calls, _ = fixture()
    original = driver.runner
    def runner(args, **kwargs):
        response = original(args, **kwargs)
        if 'exec' in args and 'deregister disable-5g' in args[-1]: response.stdout = ''
        return response
    driver.runner = runner
    with pytest.raises(EvidenceUnavailable, match='acknowledgement incomplete'):
        driver.retire_owned_pod(pod, {'ues': []})
    assert not any('delete' in call for call in calls)


def test_delete_uses_atomic_uid_precondition_and_default_grace():
    driver, pod, calls, _ = fixture()
    original = driver.runner
    def runner(args, **kwargs):
        assert '--raw' in args and '-f' in args and '-o' not in args
        body = json.loads(kwargs['input'])
        assert body['preconditions'] == {'uid': 'uid1'}
        assert 'gracePeriodSeconds' not in body
        return original(args, **kwargs)
    driver.runner = runner
    driver.delete_owned_pod(pod)


def test_unattributed_kernel_residual_also_prevents_pod_delete():
    driver, pod, calls, _ = fixture()
    driver.retire_owned_pod(pod, {'ues': []})
    with pytest.raises(EvidenceUnavailable, match='unattributed'):
        driver.retire_owned_pod(pod, {'ues': [{'supi': 'residual-upf-embb-88'}]})
    assert not any('delete' in call for call in calls)


def test_pre_ack_empty_snapshot_cannot_prove_release(monkeypatch):
    driver, pod, calls, _ = fixture()
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time', lambda: 1001.0)
    evidence = {'ues': [], 'sources': {name: {'observedAt': timestamp(1000.0)} for name in ('amf', 'smf', 'upf')}}
    driver.retire_owned_pod(pod, evidence)
    with pytest.raises(EvidenceUnavailable, match='post-deregistration'):
        driver.retire_owned_pod(pod, evidence)
    assert not any('delete' in call for call in calls)


def test_changed_supi_annotation_cannot_deregister_other_identity():
    driver, live, calls, _ = fixture()
    expected = deepcopy(live)
    live['metadata']['annotations']['cityverse.io/supis'] = json.dumps([f'imsi-{BASE_IMSI+1}'])
    with pytest.raises(EvidenceUnavailable, match='allocation changed'):
        driver.retire_owned_pod(expected, {'ues': []})
    assert not any('exec' in call or 'delete' in call for call in calls)


def test_equal_ack_timestamp_is_not_post_ack_evidence():
    driver, pod, calls, _ = fixture()
    driver._deregistered_pod_uids['uid1'] = 1000.0
    evidence = {'ues': [], 'sources': {name: {'observedAt': timestamp(1000.0)} for name in ('amf', 'smf', 'upf')}}
    with pytest.raises(EvidenceUnavailable, match='post-deregistration'):
        driver.retire_owned_pod(pod, evidence)
    assert not any('delete' in call for call in calls)


@pytest.mark.parametrize('available,age', [(False, 0), (True, 16), (True, -2)])
def test_delete_requires_available_fresh_native_sources(available, age):
    driver, pod, calls, _ = fixture()
    driver._deregistered_pod_uids['uid1'] = time.time() - 60
    evidence = {'ues': [], 'sources': {name: {'available': available, 'observedAt': timestamp(time.time()-age)} for name in ('amf','smf','upf')}}
    with pytest.raises(EvidenceUnavailable, match='fresh native'):
        driver.retire_owned_pod(pod, evidence)
    assert not any('delete' in call for call in calls)


def test_watchdog_cleanup_only_acknowledges_when_sources_missing():
    driver, pod, calls, _ = fixture()
    original = driver.runner
    def runner(args, **kwargs):
        if 'namespace' in args and 'get' in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps({'metadata': {'labels': {'cityverse.io/platform': 'kubeadm'}}}))
        if 'pods' in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps({'items': [pod]}))
        return original(args, **kwargs)
    driver.runner = runner
    assert driver.cleanup(1) is False
    with pytest.raises(EvidenceUnavailable): driver.cleanup(1)
    assert len([call for call in calls if 'exec' in call and 'deregister disable-5g' in call[-1]]) == 1
    assert not any('delete' in call for call in calls)


def test_ack_and_empty_core_do_not_delete_nonquiescent_ue():
    driver, pod, calls, supi = fixture()
    driver.retire_owned_pod(pod, {})
    original = driver.runner
    def runner(args, **kwargs):
        response = original(args, **kwargs)
        if 'exec' in args and '--exec status' in args[-1]:
            response.stdout = supi+'\t'+base64.b64encode(b'mm-state: MM-REGISTERED/NORMAL-SERVICE').decode()+'\n'
        return response
    driver.runner = runner
    evidence = {'ues': [], 'sources': {source: {'available': True, 'observedAt': timestamp(driver._deregistered_pod_uids['uid1']+.001)} for source in ('amf','smf','upf')}}
    with pytest.raises(EvidenceUnavailable, match='retry is bounded'):
        driver.retire_owned_pod(pod, evidence)
    assert not any('delete' in call for call in calls)


@pytest.mark.parametrize('state,expected', [
    ({'mm-state':'MM-NULL'},True),
    ({'mm-state':'MM-DEREGISTERED/NO-SUPI','sim-inserted':False,'has-emergency':False},True),
    ({'mm-state':'MM-DEREGISTERED/NO-SUPI','sim-inserted':False,'has-emergency':True},False),
    ({'mm-state':'MM-DEREGISTERED/NO-SUPI','sim-inserted':False},False),
    ({'mm-state':'MM-DEREGISTERED/NO-SUPI','sim-inserted':'false','has-emergency':False},False),
])
def test_exact_quiescence_states(state,expected):
    assert KubeadmDriver.ue_quiescent(state) is expected


def test_inflight_deregistration_is_not_reissued(monkeypatch):
    driver,pod,calls,supi=fixture()
    monkeypatch.setattr(driver,'ue_states',lambda *_:{supi:{'mm-state':'MM-DEREGISTER-INITIATED'}})
    with pytest.raises(EvidenceUnavailable,match='registration state'):
        driver.retire_owned_pod(pod,{})
    assert not any('deregister disable-5g' in call[-1] for call in calls)


def test_cancelled_ack_can_retry_registered_ue_with_new_timestamp(monkeypatch):
    driver,pod,calls,supi=fixture()
    clock=[1000.0]
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time',lambda:clock[0])
    monkeypatch.setattr(driver,'ue_states',lambda *_:{supi:{'mm-state':'MM-REGISTERED/NORMAL-SERVICE'}})
    driver.retire_owned_pod(pod,{})
    clock[0]=1031.0
    driver.retire_owned_pod(pod,{})
    assert driver._deregistered_pod_uids['uid1']==1031.0
    assert len([call for call in calls if 'deregister disable-5g' in call[-1]])==2
    clock[0]=1062.0
    driver.retire_owned_pod(pod,{})
    clock[0]=1093.0
    with pytest.raises(EvidenceUnavailable,match='retry is bounded'):
        driver.retire_owned_pod(pod,{})
    assert not any('delete' in call for call in calls)


def test_uid_replaced_during_state_query_cannot_receive_deregistration():
    driver,pod,calls,_=fixture()
    original=driver.runner;reads=[0]
    def runner(args,**kwargs):
        result=original(args,**kwargs)
        if 'get' in args and 'pod' in args:
            reads[0]+=1
            if reads[0]==2:
                replacement=deepcopy(pod);replacement['metadata']['uid']='replacement'
                result.stdout=json.dumps(replacement)
        return result
    driver.runner=runner
    with pytest.raises(EvidenceUnavailable,match='before normal deregistration'):
        driver.retire_owned_pod(pod,{})
    assert not any('deregister disable-5g' in call[-1] for call in calls)
