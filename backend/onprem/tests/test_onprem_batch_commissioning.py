"""Explicit offline v2 worker profile; no live commissioning claim."""
from copy import deepcopy
from dataclasses import replace
import base64,subprocess,json
from pathlib import Path
import pytest
from backend.onprem.scenarios.batch_traffic import (build_jobs,worker_command,reduce_evidence,
    WORKER_SCRIPT,COMMISSIONING_PROFILE,BatchTraffic)
from backend.onprem.policy.policy import PolicyBlocked
from backend.onprem.tests.test_onprem_batch_traffic import binding,evidence

def fixture():
    jobs=build_jobs([binding(0),binding(1)],aggregate_kbps=8000,profile=COMMISSIONING_PROFILE)
    records={}
    for job in jobs:
        row=evidence(job);row.update(startedAt=100.,finishedAt=110.2,receiverStartedAt=99.,receiverFinishedAt=110.3)
        for raw in (row['client'],row['server']):
            raw['start'].update(version='iperf 3.21',timestamp={'timesecs':100,'timemillisecs':100000},
                test_start={'protocol':'UDP','reverse':int(job.direction=='dl'),'duration':10,'num_streams':1,
                    'omit':0,'target_bitrate':4000000,'bidir':0,'gso':0,'gro':0})
            for summary in raw['end'].values():summary['seconds']=10.
            raw['end']['sum']={'start':0.,'end':10.,'seconds':10.}
            raw['intervals']=[{'sum':{'start':float(i),'end':float(i+1),'seconds':1.,'bytes':500000,
                'bits_per_second':4000000.,'omitted':False}} for i in range(10)]
        records[job.key]=row
    return jobs,records

def test_exact_ordered_target_control_profile_and_legacy_unchanged():
    jobs,records=fixture()
    assert [(j.port,j.direction,j.duration,j.offered_kbps) for j in jobs]==[
        (5201,'ul',10,4000),(5203,'dl',10,4000),(5202,'ul',10,4000),(5204,'dl',10,4000)]
    assert [j.port for j in build_jobs([binding(0),binding(1)])]==[5200,5201,5202,5203]
    assert all(j.duration==5 for j in build_jobs([binding(0),binding(1)]))
    rows=reduce_evidence(jobs,records,now=111,profile=COMMISSIONING_PROFILE)
    assert all(r['startedAt']==100 and r['finishedAt']==110 for r in rows)
    command=worker_command('client','a'*32,jobs,profile=COMMISSIONING_PROFILE)
    manifest=base64.b64decode(command[-1]).decode().splitlines()
    assert all(row.split('\t')[-1]==COMMISSIONING_PROFILE for row in manifest)
    assert len(manifest)==4

@pytest.mark.parametrize('fault',['unknown','legacy_ten','v2_five','wrong_port','wrong_rate','wrong_count'])
def test_profile_confusion_refused(fault):
    jobs,records=fixture()
    with pytest.raises(PolicyBlocked):
        if fault=='unknown':build_jobs([binding()],profile='unknown')
        elif fault=='legacy_ten':worker_command('client','a'*32,jobs)
        elif fault=='v2_five':worker_command('client','a'*32,build_jobs([binding()]),profile=COMMISSIONING_PROFILE)
        elif fault=='wrong_port':worker_command('client','a'*32,[replace(jobs[0],port=5200)],profile=COMMISSIONING_PROFILE)
        elif fault=='wrong_rate':build_jobs([binding(0),binding(1)],aggregate_kbps=4000,profile=COMMISSIONING_PROFILE)
        else:build_jobs([binding()],aggregate_kbps=8000,profile=COMMISSIONING_PROFILE)

@pytest.mark.parametrize('fault',['short_raw','wrapper_only','old_raw','future','gap','empty_interval','offered','delivery','overlap','cookie','port','exit','role'])
def test_raw_negative_evidence_fails_closed(fault):
    jobs,records=fixture();row=records[jobs[0].key]
    if fault=='short_raw':row['client']['end']['sum']['seconds']=9.99
    if fault=='wrapper_only':del row['client']['start']['timestamp']
    if fault=='old_raw':row['client']['start']['timestamp']={'timesecs':70,'timemillisecs':70000}
    if fault=='future':row['client']['start']['timestamp']={'timesecs':120,'timemillisecs':120000}
    if fault=='gap':row['client']['intervals'][4]['sum']['start']=4.1
    if fault=='empty_interval':row['client']['intervals'][4]['sum']['bytes']=0
    if fault=='offered':row['client']['end']['sum_sent']['bits_per_second']=3000000
    if fault=='delivery':row['server']['end']['sum_received']['bits_per_second']=2000000
    if fault=='cookie':row['server']['start']['cookie']='z'*36
    if fault=='port':row['server']['start']['connected'][0]['local_port']=5209
    if fault=='exit':row['clientExit']=True
    if fault=='role':records[jobs[0].key]['job']=jobs[1]
    if fault=='overlap':
        row.update(startedAt=102.,finishedAt=112.2,receiverStartedAt=101.,receiverFinishedAt=112.3)
        for side in ('client','server'):row[side]['start']['timestamp']={'timesecs':102,'timemillisecs':102000}
    with pytest.raises(PolicyBlocked):reduce_evidence(jobs,records,now=113,profile=COMMISSIONING_PROFILE)

def test_final_original_freshness_not_replaced_by_wrapper():
    jobs,records=fixture()
    with pytest.raises(PolicyBlocked):reduce_evidence(jobs,records,now=125,profile=COMMISSIONING_PROFILE)

def test_bash_syntax_and_explicit_ten_second_command():
    bash=Path('C:/Program Files/Git/bin/bash.exe')
    if not bash.exists():pytest.skip('Local Bash unavailable')
    result=subprocess.run([str(bash),'-n'],input=WORKER_SCRIPT,text=True,capture_output=True)
    assert result.returncode==0,result.stderr
    assert '-t "${durations[$index]}"' in WORKER_SCRIPT
    assert 'duration=5' in WORKER_SCRIPT and 'duration=10' in WORKER_SCRIPT

def test_actual_bash_manifest_parser_selects_fixed_duration_and_rejects_unknown():
    bash=Path('C:/Program Files/Git/bin/bash.exe')
    if not bash.exists():pytest.skip('Local Bash unavailable')
    jobs,_=fixture()
    parser=WORKER_SCRIPT.split('durations=()\n',1)[1].split('(( ${#keys[@]}',1)[0]
    script='set -Eeuo pipefail\nmanifest=$1\ndurations=()\n'+parser+'printf "%s\\n" "${durations[@]}"\n'
    for v2,expected in ((True,['10']*4),(False,['5']*4)):
        values=jobs if v2 else build_jobs([binding(0),binding(1)])
        args=worker_command('client','a'*32,values,**({'profile':COMMISSIONING_PROFILE} if v2 else {}))
        out=subprocess.run([str(bash),'-c',script,'test',args[-1]],text=True,capture_output=True)
        assert out.returncode==0,out.stderr
        assert out.stdout.splitlines()==expected
    manifest=base64.b64decode(worker_command('client','a'*32,jobs,profile=COMMISSIONING_PROFILE)[-1]).decode()
    bad=base64.b64encode(manifest.replace(COMMISSIONING_PROFILE,'unknown').encode()).decode()
    assert subprocess.run([str(bash),'-c',script,'test',bad],capture_output=True).returncode==7

def test_v2_existing_coordinator_runs_four_jobs_and_retains_both_cleanup_sweeps():
    jobs,records=fixture();calls=[];receipts=[];reserved=[]
    def execute(pod,uid,args,timeout):
        role=args[4];calls.append(role)
        assert reserved and 0<timeout<=38
        if role in ('ready','client_ready'):return 'READY'
        if role=='release':return 'RELEASED'
        if role=='cancel':return '' # explicit fixture; real worker verifies absence before exit0
        lines=[]
        for job in jobs:
            row=records[job.key];side='client' if role=='client' else 'server'
            start,end=(row['startedAt'],row['finishedAt']) if side=='client' else (row['receiverStartedAt'],row['receiverFinishedAt'])
            raw=base64.b64encode(json.dumps(row[side]).encode()).decode()
            lines.append(f'BATCHv1\t{job.key}\t{start}\t{end}\t0\t{raw}')
        return '\n'.join(lines)
    batch=BatchTraffic(execute=execute,fence=lambda:True,native_guard=lambda actual:actual==jobs,clock=lambda:111.,
        failure_reporter=lambda *args:True,
        diagnostic_reporter=lambda token,phase,raw,diag:receipts.append((phase,len(raw))) or True)
    result=batch.sample([binding(0),binding(1)],token='a'*32,aggregate_kbps=8000,profile=COMMISSIONING_PROFILE,
        reserve=lambda token,actual:reserved.append(actual) or actual==jobs)
    assert len(result['samples'])==4 and result['cleanupVerified'] is True
    assert calls.count('cancel')==4 and calls.count('client')==calls.count('server')==1
    assert ('native_postflight',4) in receipts

def test_v2_without_explicit_receipt_producer_starts_nothing():
    calls=[]
    batch=BatchTraffic(execute=lambda *args:calls.append(args),fence=lambda:True,native_guard=lambda _:True)
    with pytest.raises(PolicyBlocked,match='durable receipt'):
        batch.sample([binding(0),binding(1)],token='a'*32,aggregate_kbps=8000,profile=COMMISSIONING_PROFILE,
            reserve=lambda *args:calls.append('reserve') or True)
    assert not calls
