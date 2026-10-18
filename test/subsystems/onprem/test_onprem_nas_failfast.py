"""Offline denied-registration identities; no live network claims."""
import asyncio
from copy import deepcopy
import json
from threading import Event, Lock
import time
from types import SimpleNamespace
import pytest
from backend.onprem.evidence.collector import NativeCollector
from backend.onprem.runtime.ue import EvidenceVerifier, GenerationStore, timestamp
from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
from backend.onprem.runtime.errors import RoundRuntimeBlocked
from backend.onprem.runtime.round_resources import failure_code
from backend.onprem.scenarios.presentation import project_round_summary
from test.subsystems.onprem.test_onprem_ue import counts, evidence

STATE={'rm-state':'RM-DEREGISTERED','mm-state':'MM-DEREGISTERED/NO-CELL-AVAILABLE','5u-state':'5U3-ROAMING-NOT-ALLOWED'}

def fixture(tmp_path):
    generation,_=GenerationStore(tmp_path/'ue.db').request(counts(1))
    now=time.time(); data=evidence(generation,now); row=data['ues'][0]
    row.update(ownedPodUid='owned', amf={},smf={},upf={},ue={},traffic={})
    row['nas']=dict(source='owned-ueransim-nr-cli-status',supi=row['supi'],generation=generation['generation'],podUid='owned',observedAt=timestamp(now),rmState=STATE['rm-state'],mmState=STATE['mm-state'],updateState=STATE['5u-state'])
    return generation,data,now

def test_terminal_denial_without_smf_is_verified_and_summary_safe(tmp_path):
    gen,data,now=fixture(tmp_path)
    result=EvidenceVerifier().evaluate(gen,data,now)
    assert result['failed']==1 and result['registered']==0
    row=result['perUe'][0]
    assert row['failureCode']=='ue.registration_rejected' and row['nas']['observedAt']==timestamp(now)
    row['nas']['secret']='must not escape'
    summary=project_round_summary({'perUe':[row]})
    assert 'secret' not in summary['perUe'][0]['nas']
    assert summary['perUe'][0]['failureCode']=='ue.registration_rejected'

@pytest.mark.parametrize('fault',['uid','supi','generation','source','stale','future','missing','mm','rm','update','no_cell_only'])
def test_untrusted_or_transient_state_never_terminal(tmp_path,fault):
    gen,data,now=fixture(tmp_path); nas=data['ues'][0]['nas']
    if fault=='uid': nas['podUid']='other'
    if fault=='supi': nas['supi']='imsi-208930100000002'
    if fault=='generation': nas['generation']+=1
    if fault=='source': nas['source']='untrusted'
    if fault=='stale': nas['observedAt']=timestamp(now-30)
    if fault=='future': nas['observedAt']=timestamp(now+30)
    if fault=='missing': nas.pop('observedAt')
    if fault=='mm': nas['mmState']='MM-REGISTERED/NORMAL-SERVICE'
    if fault=='rm': nas['rmState']='RM-REGISTERED'
    if fault in ('update','no_cell_only'): nas['updateState']='5U2-NOT-UPDATED'
    result=EvidenceVerifier().evaluate(gen,data,now)
    assert result['failed']==0
    assert all(row.get('failureCode') is None for row in result['perUe'])
    assert result['status']!='established'

def test_nas_capture_bounded_four_all_owned_and_original_clock(monkeypatch):
    pods=[]
    for i in range(8):
        supi=f'imsi-{208930100000001+i}'
        pods.append({'metadata':{'name':f'ue-{i}','uid':f'uid-{i}','labels':{'cityverse.io/managed-by':'onprem-ue-controller','cityverse.io/generation':'1'},'annotations':{'cityverse.io/supis':json.dumps([supi])}},'status':{'phase':'Running'}})
    table={p['metadata']['name']:p for p in pods}; active=maximum=0; lock=Lock()
    def states(name,supis):
        nonlocal active,maximum
        with lock: active+=1;maximum=max(maximum,active)
        time.sleep(.02)
        with lock: active-=1
        return {s:dict(STATE,secret='never copy') for s in supis}
    driver=SimpleNamespace(kubectl=lambda *args:deepcopy(table[args[2]]),ue_states=states)
    collector=object.__new__(NativeCollector);collector.driver=driver
    before=time.time(); result=collector._nas_states(pods,1,Event(),time.monotonic()+2)
    assert len(result)==8 and 1<maximum<=4
    assert all('secret' not in row and row['observedAt']>=timestamp(before) for row in result.values())
    assert all(row['podUid'].startswith('uid-') for row in result.values())
    table['ue-0']['metadata']['uid']='replaced'
    original=deepcopy(pods);original[0]['metadata']['uid']='uid-0'
    assert len(collector._nas_states(original,1,Event(),time.monotonic()+2))==7

def test_runtime_fails_before_measurement_preserving_terminal_identity(tmp_path):
    gen,data,now=fixture(tmp_path); status=EvidenceVerifier().evaluate(gen,data,now)
    current={'generation':gen['generation'],'stage':'registering','allocation':{'total':1}}
    coordinator=object.__new__(NativeRoundCoordinator)
    coordinator.setup_timeout=1;coordinator._monotonic=time.monotonic;coordinator._check_cancel=lambda:None
    coordinator.ledger=SimpleNamespace(current=lambda:deepcopy(current))
    coordinator.resources=SimpleNamespace(status=lambda:status)
    coordinator._update=lambda **fields:current.update(fields)
    with pytest.raises(RoundRuntimeBlocked,match='ue.registration_rejected') as caught:
        asyncio.run(coordinator._established())
    assert failure_code(caught.value)=='ue.registration_rejected'
    assert current['counts']['registered']==0
    assert current['perUe'][0]['nas']['observedAt']==data['ues'][0]['nas']['observedAt']

def test_denied_round_retains_error_after_normal_verified_cleanup(tmp_path):
    from test.subsystems.onprem.test_onprem_round_runtime import Resources, coordinator, request
    async def run():
        resources=Resources()
        native_status=resources.status
        def denied_status():
            status=native_status(); row=status['perUe'][0]
            row.update(failureCode='ue.registration_rejected',nas={
                'source':'owned-ueransim-nr-cli-status','podUid':row['podUid'],'supi':row['supi'],
                'generation':status['generation'],'observedAt':status['observedAt'],
                'rmState':STATE['rm-state'],'mmState':STATE['mm-state'],'updateState':STATE['5u-state']})
            status.update(status='registering',registered=0,pduEstablished=0,trafficVerified=0)
            return status
        resources.status=denied_status
        worker=coordinator(tmp_path,resources)
        await worker.start(request());await worker.wait()
        end=await worker.snapshot()
        assert end['executionOutcome']=='failed' and end['cleanupStatus']=='verified'
        assert end['stage']=='completed' and resources.samples==[] and len(resources.requests)==2
        receipt=next(a for a in end['actions'] if a['kind']=='execution_failure')
        assert receipt['code']=='ue.registration_rejected'
        assert end['perUe'][0]['failureCode']=='ue.registration_rejected'
        worker._record_execution_failure(RuntimeError('secondary cleanup exception'))
        assert next(a for a in worker.ledger.current()['actions'] if a['kind']=='execution_failure')==receipt
    asyncio.run(run())
