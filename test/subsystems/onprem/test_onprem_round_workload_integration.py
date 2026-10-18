"""Offline provider wiring tests, not network evidence or raised admission."""
import asyncio
import base64
from copy import deepcopy
from dataclasses import asdict
import json
import time
from types import SimpleNamespace
from threading import Event

import pytest

from backend.onprem.traffic.protocol import build_jobs
from backend.onprem.traffic.batch import NativeRoundBatch
from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
from backend.onprem.runtime.round_resources import action
from backend.onprem.storage.rounds import RoundLedger
from backend.onprem.traffic.workload import WorkloadContractError, workload_metadata
from test.subsystems.onprem.test_onprem_round_batch import rig
from test.subsystems.onprem.test_onprem_batch_traffic import binding, evidence
from test.subsystems.onprem.test_onprem_workload_plan import SCENARIOS


def window(rig):
    return next(a for a in rig.ledger.current()['actions'] if a.get('kind')=='traffic_window')


def test_atomic_workload_precedes_remote_ops_and_matches_result_plan(rig):
    original=rig.traffic._run
    def checked(args,timeout):
        record=rig.ledger.current()['actions'][-1]
        plan=record['workload']
        assert plan==workload_metadata(rig.ledger.current()['perUe'])
        assert record['offeredBySupi']=={r['supi']:r['appliedKbps'] for r in plan['perUe']}
        return original(args,timeout)
    rig.traffic._run=checked
    asyncio.run(rig.worker._measure('measuring_baseline'))
    baseline=deepcopy(window(rig)['workload'])
    asyncio.run(rig.worker._measure('measuring_result'))
    windows=[a for a in rig.ledger.current()['actions'] if a.get('kind')=='traffic_window']
    assert len(windows)==2 and all(a['workload']==baseline and a['cleanupVerified'] for a in windows)
    assert rig.worker.verified_max_ues==1


@pytest.mark.parametrize('mutation',['owner','metadata','fingerprint','jobs'])
def test_changed_plan_or_recovery_job_journal_cannot_launch_again(rig,mutation):
    asyncio.run(rig.worker._measure('measuring_baseline'))
    current=rig.ledger.current();actions=deepcopy(current['actions']);owners=deepcopy(current['perUe'])
    if mutation=='owner':owners[0]['scenario']='concert'
    if mutation=='metadata':actions[0]['workload']['perUe'][0]['requestedKbps']+=1
    if mutation=='fingerprint':actions[0]['workload']['comparisonFingerprint']='0'*64
    if mutation=='jobs':
        actions[0]['jobs'].reverse();actions[0]['cleanupVerified']=False
        # Completed measurements bind immutable raw receipts to exact jobs.
        # The ledger now rejects this mutation before it can reach cleanup.
        rig.calls.clear()
        with pytest.raises(ValueError,match='mismatched immutable batch receipt'):
            rig.ledger.update(current['roundId'],current['sequence'],{'actions':actions,'perUe':owners})
        assert rig.ledger.current()==current
        assert not rig.calls
        return
    rig.ledger.update(current['roundId'],current['sequence'],{'actions':actions,'perUe':owners})
    rig.calls.clear()
    with pytest.raises(Exception):
        if mutation=='jobs':asyncio.run(rig.provider.cleanup(rig.ledger.current()))
        else:asyncio.run(rig.worker._measure('measuring_result'))
    assert not rig.calls


def test_legacy_cleanup_remains_exact_and_does_not_synthesize_plan(rig):
    rig.fault['raise']=True
    with pytest.raises(Exception):asyncio.run(rig.worker._measure('measuring_baseline'))
    current=rig.ledger.current();actions=deepcopy(current['actions'])
    del actions[0]['workload']
    rig.ledger.update(current['roundId'],current['sequence'],{'actions':actions})
    rig.fault['raise']=False;rig.calls.clear()
    assert asyncio.run(rig.provider.cleanup(rig.ledger.current())) is True
    assert all(role=='cancel' for _,role,_ in rig.calls)
    assert 'workload' not in window(rig)


@pytest.mark.parametrize('count',[5,10,25,50])
def test_mixed_provider_compiles_explicit_frozen_rates_at_every_size(tmp_path,count):
    names=list(SCENARIOS);bindings=[];owners=[]
    for i in range(count):
        scenario=names[i%len(names)];name=SCENARIOS[scenario][0]
        sliceindex=('embb','urllc','mmtc','v2x').index(name)
        row=binding(i);row.update(slice=name,ip=f'10.{101+sliceindex}.0.{i+1}',upf='upf-'+name,
            receiverPod=f'n6-{name}-abcde-abcde',receiverUid=f'00000000-0000-0000-0000-{100+sliceindex:012d}',
            sst=(1,2,3,4)[sliceindex],sd=('000001','000002','000004','000005')[sliceindex])
        bindings.append(row)
        owners.append({**row,'scenario':scenario,'ueIp':row['ip']})
    ledger=RoundLedger(tmp_path/'round.db')
    body={'requestId':'offline','strategy':'none','baselineUes':sum(r['scenario']=='baseline' for r in owners),
          'events':{name:sum(r['scenario']==name for r in owners) for name in names[1:]}}
    initial=ledger.reserve(body,baseline_verified=True,capabilities={'start':True})
    snapshot=ledger.update(initial['roundId'],initial['sequence'],{'generation':18,'stage':'measuring_baseline','perUe':owners})
    provider=NativeRoundBatch(SimpleNamespace(),ledger,enabled=True)
    provider._bindings=lambda _:list(reversed(bindings))
    provider._owned=lambda _:True
    provider._native_guard=lambda jobs,snapshot:True
    calls=[];finished=float(int(time.time())-1)
    client_started=Event()
    def transport(jobs,snapshot,cancelled):
        def execute(pod,uid,argv,timeout):
            intent=ledger.current()['actions'][-1]
            assert intent['workload']==workload_metadata(owners)
            assert intent['jobs']==[asdict(j) for j in jobs]
            calls.append(argv[4])
            if argv[4]=='ready':return 'READY'
            if argv[4]=='client_ready':return 'READY' if client_started.is_set() else 'PENDING'
            if argv[4]=='release':return 'RELEASED'
            if argv[4]=='cancel':return ''
            if argv[4]=='client':client_started.set()
            result=[]
            for job in jobs:
                expected=job.receiver_pod if argv[4]=='server' else job.ue_pod
                if expected!=pod:continue
                report=evidence(job)['server' if argv[4]=='server' else 'client']
                if argv[4]=='client':
                    report['start']['timestamp'] = {
                        'timesecs': int(finished-5), 'timemillisecs': int((finished-5)*1000)}
                result.append(f'BATCHv1\t{job.key}\t{finished-5}\t{finished}\t0\t'+base64.b64encode(json.dumps(report).encode()).decode())
            return '\n'.join(result)
        return execute
    provider._transport=transport
    def reserve(token,bindings,jobs,rates,budget,*,workload):
        current=ledger.current()
        ledger.update(current['roundId'],current['sequence'],{'actions':[action('traffic_window',mode='batch',stage='measuring_baseline',
            token=token,bindings=bindings,jobs=jobs,offeredBySupi=rates,aggregateKbps=budget,workload=workload,cleanupVerified=False)]})
        return True
    result=asyncio.run(provider.sample(snapshot,reserve))
    assert len(result['reports'])==count*2 and result['cleanupVerified'] is True
    plan=result['workload'];assert plan['appliedUplinkKbps']<=10000 and plan['appliedDownlinkKbps']<=10000
    expected={r['supi']:r['appliedKbps'] for r in plan['perUe']}
    assert all(j['offered_kbps']==expected[j['supi']] for j in result['jobs'])
    assert [j['supi'] for j in result['jobs'][::2]]==sorted(expected)
    assert calls.count('client')==1
    assert calls.count('client_ready')>=1 and calls.count('release')==1
    assert calls.index('client') < max(i for i,role in enumerate(calls) if role=='client_ready') < calls.index('release')
