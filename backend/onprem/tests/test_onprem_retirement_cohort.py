"""Offline cohort progress: no forced deletion or weakened release evidence."""
from copy import deepcopy
import json
import pytest

from backend.onprem.runtime.kubeadm import KubeadmDriver
from backend.onprem.runtime.ue import EvidenceUnavailable, timestamp


def pod(index, generation=1, deleting=False):
    return {'metadata': {'name':f'cv-ue-g{generation}-{index}', 'uid':f'uid-{generation}-{index}',
        'labels':{'cityverse.io/managed-by':'onprem-ue-controller','cityverse.io/generation':str(generation)},
        'annotations':{'cityverse.io/supis':json.dumps([f'imsi-{208930100000001+index}'])},
        **({'deletionTimestamp':timestamp(99)} if deleting else {})}, 'status':{'phase':'Running'}}


def evidence():
    return {'generation':2,'observedAt':timestamp(100),'ues':[],
            'sources':{s:{'available':True,'observedAt':timestamp(100)} for s in ('ue','amf','smf','upf')}}


@pytest.fixture
def driver(monkeypatch):
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time',lambda:101)
    return KubeadmDriver('owned-test')


def test_four_independent_pods_progress_sequentially_without_group_mutation(driver):
    pods=[pod(i) for i in range(4)]; original=deepcopy(pods); calls=[]
    driver.retire_owned_pod=lambda p,e:calls.append(p['metadata']['uid'])
    driver._retire_cohort(pods,evidence(),maximum_generation=1)
    assert calls==[p['metadata']['uid'] for p in pods]
    assert pods==original


def test_deletion_grace_does_not_monopolize_pending_groups(driver):
    pods=[pod(0,deleting=True),pod(1),pod(2,deleting=True),pod(3)];calls=[]
    driver.retire_owned_pod=lambda p,e:calls.append(p['metadata']['uid'])
    driver._retire_cohort(pods,evidence(),maximum_generation=1)
    assert calls==['uid-1-1','uid-1-3']


def test_one_failure_is_reported_after_other_independent_pods_advance(driver):
    calls=[]
    def retire(p,e):
        calls.append(p['metadata']['uid'])
        if len(calls)==1: raise EvidenceUnavailable('Waiting for post-ACK native release')
    driver.retire_owned_pod=retire
    with pytest.raises(EvidenceUnavailable,match='post-ACK'):
        driver._retire_cohort([pod(i) for i in range(4)],evidence(),maximum_generation=1)
    assert len(calls)==4


def test_max_four_and_round_robin_prevent_larger_cohort_starvation(driver):
    calls=[];driver.retire_owned_pod=lambda p,e:calls.append(p['metadata']['uid'])
    pods=[pod(i) for i in range(7)]
    driver._retire_cohort(pods,evidence(),maximum_generation=1)
    assert len(calls)==4
    driver._retire_cohort(pods,evidence(),maximum_generation=1)
    assert len(calls)==8 and len(set(calls))==7


@pytest.mark.parametrize('fault',['overlap','foreign','future','duplicate_uid','malformed_group'])
def test_entire_cohort_validated_before_first_side_effect(driver,fault):
    pods=[pod(i) for i in range(4)]; calls=[]
    if fault=='overlap':pods[-1]['metadata']['annotations']=deepcopy(pods[0]['metadata']['annotations'])
    if fault=='foreign':pods[-1]['metadata']['labels']['cityverse.io/managed-by']='other'
    if fault=='future':pods[-1]=pod(3,2)
    if fault=='duplicate_uid':pods[-1]['metadata']['uid']=pods[0]['metadata']['uid']
    if fault=='malformed_group':pods[-1]['metadata']['annotations']['cityverse.io/supis']='{}'
    driver.retire_owned_pod=lambda *a:calls.append(a)
    with pytest.raises(EvidenceUnavailable):driver._retire_cohort(pods,evidence(),maximum_generation=1)
    assert calls==[]


def test_stale_evidence_between_pods_blocks_remaining_mutations(driver,monkeypatch):
    now=[101];monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time',lambda:now[0]);calls=[]
    def retire(p,e):calls.append(p);now[0]=116
    driver.retire_owned_pod=retire
    with pytest.raises(EvidenceUnavailable,match='expired'):
        driver._retire_cohort([pod(i) for i in range(4)],evidence(),maximum_generation=1)
    assert len(calls)==1


def test_upf_vm_clock_skew_is_bounded_during_retirement(driver):
    proof = evidence()
    proof['sources']['upf']['observedAt'] = timestamp(105)
    calls = []
    driver.retire_owned_pod = lambda p, e: calls.append(p['metadata']['uid'])
    driver._retire_cohort([pod(0)], proof, maximum_generation=1)
    assert calls == ['uid-1-0']
    proof['sources']['upf']['observedAt'] = timestamp(107)
    with pytest.raises(EvidenceUnavailable, match='expired'):
        driver._retire_cohort([pod(1)], proof, maximum_generation=1)
    assert calls == ['uid-1-0']


@pytest.mark.parametrize('pods',[[pod(0),pod(1,2)],[pod(0),pod(1,3)]])
def test_reconcile_never_retires_current_or_future_generation(driver,pods):
    calls=[]
    driver.kubectl=lambda *a,**kw: ({'metadata':{'labels':{'cityverse.io/platform':'kubeadm'}}}
                                  if a[1]=='namespace' else {'items':pods})
    driver.retire_owned_pod=lambda *a:calls.append(a)
    with pytest.raises(EvidenceUnavailable):
        driver.reconcile({'generation':2,'desired':{}},evidence())
    assert calls==[]


def test_all_terminating_pods_still_block_new_allocation(driver):
    pods=[pod(i,deleting=True) for i in range(4)];calls=[]
    def kubectl(*args,**kwargs):
        calls.append(args)
        return {'metadata':{'labels':{'cityverse.io/platform':'kubeadm'}}} if args[1]=='namespace' else {'items':pods}
    driver.kubectl=kubectl
    driver.retire_owned_pod=lambda *_:pytest.fail('Do not repeat retirement during grace')
    driver.reconcile({'generation':2,'desired':{'embb':1}},evidence())
    assert not any('apply' in c or 'delete' in c for c in calls)


def test_cleanup_selector_mismatch_never_retires_new_allocation(driver):
    driver.kubectl=lambda *a,**kw: ({'metadata':{'labels':{'cityverse.io/platform':'kubeadm'}}}
                                  if a[1]=='namespace' else {'items':[pod(0,3)]})
    driver.retire_owned_pod=lambda *_:pytest.fail('No side effects')
    with pytest.raises(EvidenceUnavailable,match='exact requested generation'):
        driver.cleanup(2,evidence())


def test_real_retirement_guards_allow_independent_postack_deletes_only(driver,monkeypatch):
    pods=[pod(i) for i in range(4)]
    by_name={p['metadata']['name']:p for p in pods}
    deletes=[]
    def kubectl(*args,body=None):
        if args[0]=='get':return deepcopy(by_name[args[2]])
        assert args[:2]==('delete','--raw')
        assert set(body)=={'apiVersion','kind','preconditions','propagationPolicy'}
        deletes.append(body['preconditions']['uid'])
        return {}
    driver.kubectl=kubectl
    driver.ue_states=lambda name,supis:{s:{'mm-state':'MM-NULL'} for s in supis}
    # First observation records actual quiescence; it is not native release.
    driver._retire_cohort(pods,evidence(),maximum_generation=1)
    assert deletes==[] and len(driver._deregistered_pod_uids)==4
    proof=evidence()
    for row in proof['sources'].values():row['observedAt']=timestamp(102)
    proof['ues']=[{'supi':json.loads(pods[2]['metadata']['annotations']['cityverse.io/supis'])[0],
                   'smf':{'sessionCount':1}}]
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time',lambda:103)
    with pytest.raises(EvidenceUnavailable,match='native AMF/SMF/UPF release'):
        driver._retire_cohort(pods,proof,maximum_generation=1)
    for row in proof['sources'].values():row['observedAt']=timestamp(104)
    monkeypatch.setattr('backend.onprem.runtime.kubeadm.time.time',lambda:105)
    with pytest.raises(EvidenceUnavailable,match='native AMF/SMF/UPF release'):
        driver._retire_cohort(pods,proof,maximum_generation=1)
    assert deletes==['uid-1-0','uid-1-1','uid-1-3']


def test_watchdog_stale_proof_is_removed_before_ack_path(driver):
    seen=[]
    driver.retire_owned_pod=lambda p,e:seen.append(e)
    stale=evidence()
    for row in stale['sources'].values():row['observedAt']=timestamp(1)
    driver._retire_cohort([pod(0)],stale,maximum_generation=1,watchdog_ack_only=True)
    assert seen==[{'ues':[]}]
