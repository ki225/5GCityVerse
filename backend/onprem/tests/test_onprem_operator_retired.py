"""Offline synthetic timelines using saved159 readback format; no live handoff."""
from copy import deepcopy
import json
from pathlib import Path
import sys
import pytest
from backend.onprem.policy import operator_physical as p
from backend.onprem.tests import test_onprem_operator_physical as fx
from backend.onprem.tests.local_runner import require_current_runner
from backend.onprem.tests.test_onprem_operator_journal import rig,texts

LAB=Path(__file__).resolve().parents[3]/'.cache/kubeadm-lab'

def fixture():
    # Reuse actual format but explicitly SYNTHETIC observation time/handoff.
    saved=json.loads((LAB/'retired-ue159-readback.json').read_text())
    node=deepcopy(saved['nodeReadback'])
    node['startedAt']=100.;node['finishedAt']=100.4
    node['before']['observedAt']=100.1;node['after']['observedAt']=100.3
    node['sweeps'][0]['observedAt']=100.2;node['sweeps'][1]['observedAt']=100.25
    old=fx.pin(p.RETIRED_UE)
    old.update(nodeUid=p.RETIRE_NODE['uid'],bootId=p.RETIRE_NODE['bootId'],
               netns=node['originalNamespaces']['net'],pidns=node['originalNamespaces']['pid'])
    k={'node':deepcopy(p.RETIRE_NODE),'ueGet':{'returnCode':1,'stdout':'',
          'stderr':'Error from server (NotFound): pods "'+p.RETIRED_UE+'" not found\n'}}
    value={'source':'trusted-retired-ue/v1','historicalBytes':(LAB/'proc-permissions151-readback.json').read_bytes(),
        'historicalSha256':p.RETIRE_HISTORY_SHA,'observations':[{'hostStartedAt':99.,'hostReceivedAt':100.5,
        'kubernetesBefore':deepcopy(k),'kubernetesAfter':deepcopy(k),'nodeReadback':node,'collectorSha256':p.RETIRE_COLLECTOR_SHA}]}
    return old,value

def mixed(rig):
    rig.handoff['absence']['observedAt']=101.;rig.handoff['observedAt']=101.
    pins=deepcopy(rig.prepared._pins);pins[p.RETIRED_UE],retired=fixture()
    observations={p.LIVE_N6:deepcopy(rig.prepared._observations[p.LIVE_N6])}
    acks={p.LIVE_N6:deepcopy(rig.prepared._acks[p.LIVE_N6])}
    return pins,observations,acks,retired

def test_mixed_actual_sqlite_historical_and_maintenance_integration(rig):
    pins,observations,acks,retired=mixed(rig)
    prepared=p.PreparedOperatorClosure(rig.scope,pins,observations,rig.owner,rig.handoff,acks,now=101.,retired_ue=retired)
    result=rig.store._operator_release_from_producer(prepared)
    assert result['traffic']['rawReceipt'] is None
    receipt=result['parent']['operatorClosure']['physical']
    assert receipt['physical']['source']=='operator-retired-ue-live-n6-physical-only/v1'
    assert len(receipt['physical']['installAcks'])==1
    assert receipt['physical']['proofs'][0]['namespaceDestructionClaimed'] is False
    rig.held[0]=False;rig.now[0]=100000.
    before=texts(rig)
    assert rig.store.operator_readback(rig.scope.plan_sha256)['historicalOnly'] is True
    sys.path.insert(0,str(require_current_runner('maintenance_ownership118.py').parent));import maintenance_ownership118 as maintenance
    assert maintenance.ownership(rig.inventory,rig.journal.path)['physicalAbsenceVerified'] is False
    assert texts(rig)==before

@pytest.mark.parametrize('fault',['history','collector','boot','nodeuid','podnotfound','alias404','container',
    'task','poduid','process','thread','fd','error','vanished','boolcount','zerothreads','cri_missing_as_zero',
    'runtimeplugin','sandbox','stale','future','beforehandoff','historicalpin','extra','missing','fakebarrier',
    'missing_n6_ack','fake_ue_ack','lost_fence','taskdir_missing','vanished_process','wrong_runtime_socket'])
def test_retirement_negative(rig,fault):
    pins,observations,acks,retired=mixed(rig)
    sample=retired['observations'][0];node=sample['nodeReadback'];scan=node['sweeps'][0]
    if fault=='history':retired['historicalBytes']+=b' '
    elif fault=='collector':sample['collectorSha256']='0'*64
    elif fault=='boot':node['bootId']='0'*36
    elif fault=='nodeuid':sample['kubernetesAfter']['node']['uid']='0'*36
    elif fault=='podnotfound':sample['kubernetesAfter']['ueGet']['stderr']='unavailable'
    elif fault=='alias404':sample['kubernetesBefore']['ueGet']['returnCode']=True
    elif fault=='container':node['after']['containerIds'].append(p.PINS[p.RETIRED_UE][1])
    elif fault=='task':node['after']['tasks'].append([p.PINS[p.RETIRED_UE][1],'42','RUNNING'])
    elif fault=='poduid':node['after']['containerdMetadata'][0]['podUid']=p.PINS[p.RETIRED_UE][0]
    elif fault in ('process','thread'):scan['namespaceMatches']=[{'pid':42,'tid':43,'state':'Z'}]
    elif fault=='fd':scan['namespaceFdMatches']=[{'target':pins[p.RETIRED_UE]['netns']}]
    elif fault=='error':scan['errors']=[{'reason':'read_unavailable'}]
    elif fault=='vanished':scan['vanishedThreads']=[{'pid':42}]
    elif fault=='boolcount':scan['fdCount']=False
    elif fault=='zerothreads':scan['threadCount']=0
    elif fault=='cri_missing_as_zero':node['after']['containerCount']=0
    elif fault=='runtimeplugin':node['pluginInventory']['stdout']=node['pluginInventory']['stdout'].replace('ok','error')
    elif fault=='sandbox':node['sandboxInventory']['returnCode']=1
    elif fault=='stale':sample['hostStartedAt']=85.
    elif fault=='future':node['finishedAt']=101.01
    elif fault=='beforehandoff':sample['hostStartedAt']=0.
    elif fault=='historicalpin':pins[p.RETIRED_UE]['netns']='net:[999]'
    elif fault=='extra':retired['retired']=True
    elif fault=='missing':retired['observations']=[]
    elif fault=='fakebarrier':observations[p.RETIRED_UE]=deepcopy(observations[p.LIVE_N6])
    elif fault=='missing_n6_ack':acks.clear()
    elif fault=='fake_ue_ack':acks[p.RETIRED_UE]=deepcopy(acks[p.LIVE_N6])
    elif fault=='taskdir_missing':scan['errors']=[{'pid':42,'reason':'task_inventory_missing_existing_process'}]
    elif fault=='vanished_process':scan['vanishedProcesses']=[42]
    elif fault=='wrong_runtime_socket':node['before']['commands'][0]['argv'][2]='/run/foreign.sock'
    else:rig.held[0]=False
    with pytest.raises((p.PhysicalClosureBlocked,KeyError)):
        p.PreparedOperatorClosure(rig.scope,pins,observations,rig.owner,rig.handoff,acks,now=101.,retired_ue=retired)
    assert texts(rig)==rig.originals

def test_empty_named_namespace_is_not_a_task_or_process(rig):
    pins,observations,acks,retired=mixed(rig)
    retired['observations'][0]['nodeReadback']['sweeps'][0]['namedNamespaces'].append(
        {'name':'empty-reference','inode':4026532676,'device':4,'originalMatch':True})
    result=p.validate_all_absence(rig.scope,pins,observations,rig.owner,rig.handoff,
        now=101.,install_acks=acks,retired_ue=retired)
    assert result['proofs'][0]['namespaceDestructionClaimed'] is False

def test_mixed_maturity_keeps_all_original_times(rig):
    pins,observations,acks,retired=mixed(rig);copy=deepcopy(retired)
    wall=[100.3];mono=[10.]
    def sleep(delay):wall[0]+=delay;mono[0]+=delay
    # This fixture's handoff is future by0.7s; all raworiginal stamps preserved.
    result=p.mature_then_validate_all(rig.scope,pins,observations,rig.owner,rig.handoff,
       deadline=12.,final_identity_check=lambda *_:True,clock=lambda:wall[0],monotonic=lambda:mono[0],
       sleep=sleep,install_acks=acks,retired_ue=retired)
    assert wall[0]==101. and result['measurementAccepted'] is False and retired==copy

def test_mixed_historical_tamper_even_rehashed_rejected(rig):
    pins,observations,acks,retired=mixed(rig)
    prepared=p.PreparedOperatorClosure(rig.scope,pins,observations,rig.owner,rig.handoff,acks,now=101.,retired_ue=retired)
    receipt=prepared.current(101.)
    receipt['evidence']['retiredUe']['observations'][0]['nodeReadback']['sweeps'][0]['fdCount']=False
    receipt['evidenceSha256']=p.digest(receipt['evidence'])
    with pytest.raises(p.PhysicalClosureBlocked):p.validate_historical_physical(receipt,released_at=101.)
