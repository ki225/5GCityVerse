"""Synthetic proof fixtures only: never native attestation or maintenance."""
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from uuid import uuid4

import pytest

from backend.onprem.runtime.kubeadm import TRAFFIC_IMAGE
from backend.onprem.operations.recovery.retired_epoch import RetirementBlocked, canonical, digest, validate, validate_preclaim
from backend.onprem.operations.recovery.retired_epoch_worker import command

ARTIFACTS = {k: ('SYNTHETIC FIXTURE ONLY ' + k).encode() for k in ('archive', 'plan', 'drain')}

def fixture():
    jobs = [{'receiver_pod': 'n6-embb-fixture', 'receiver_uid': str(uuid4())}]
    files = {k: hashlib.sha256(k.encode()).hexdigest() for k in ('owner', 'children', 'keys', 'manifest', 'control.lock')}
    a = dict(schema='cityverse.retired-container-epoch/v1', approvalId=str(uuid4()), reservationId=str(uuid4()), issuedAt=100,
             expiresAt=200, roundId=str(uuid4()), generation=96, actionId=str(uuid4()), token=uuid4().hex,
             jobsDigest=digest(jobs), bindingsDigest=digest([{'fixtureOnly':True}]), context='fixture', namespace='fixture', node='fixture', nodeBootId=str(uuid4()),
             pod='n6-embb-fixture', podUid=jobs[0]['receiver_uid'], containerName='traffic', image=TRAFFIC_IMAGE,
             oldContainerId='containerd://'+'a'*64, newContainerId='containerd://'+'b'*64,
             oldPidNamespace='pid:[111]', newPidNamespace='pid:[222]', oldPid=10, oldStartTicks=11,
             oldPid1={'pid':1,'comm':'sleep','startTicks':11},newPid=12,newStartTicks=13,restartCount=1,
             otherIdentitiesDigest='c'*64, **{k+'Digest':hashlib.sha256(v).hexdigest() for k,v in ARTIFACTS.items()},
             files=files, directories=['cancelling'])
    s = dict(roundId=a['roundId'], generation=96, stage='cleaning', executionOutcome='failed',
             actions=[dict(id=a['actionId'], kind='traffic_window', mode='batch', token=a['token'],
                           cleanupVerified=False, jobs=jobs,bindings=[{'fixtureOnly':True}])])
    keys = ('context', 'namespace', 'node', 'nodeBootId', 'pod', 'podUid', 'containerName', 'image',
            'oldContainerId', 'oldPidNamespace', 'newContainerId', 'newPidNamespace', 'otherIdentitiesDigest',
            'oldPid','oldStartTicks','oldPid1','newPid','newStartTicks','restartCount')
    p = dict(identity={k:a[k] for k in keys}, observedAt={k:105 for k in ('pod','runtime','namespace','drain','files')},
             oldTasks=[], oldNamespaceProcesses=[], newWorkers=[], scanComplete=True, ready=True,
             drainDigest=a['drainDigest'], originalFiles=deepcopy(files))
    return a, s, p


def check(a, s, p, **kwargs):
    raw = canonical(a)
    sha = hashlib.sha256(raw).hexdigest()
    reservation = dict(state='closure_claimed', approvalDigest=sha, actionId=a['actionId'],
                       token=a['token'], approvalId=a['approvalId'], reservationId=a['reservationId'], planDigest=a['planDigest'])
    return validate(raw, sha, s, p, reservation, now=kwargs.pop('now',110), enabled=kwargs.pop('enabled',True), artifacts=kwargs.pop('artifacts',ARTIFACTS), **kwargs)


def test_valid_is_only_physical_closure_not_effect():
    a,s,p=fixture()
    approved,receipt=check(a,s,p)
    assert approved==a and receipt['evidenceValidity'] is False
    assert 'effectVerified' not in receipt
    assert command(approved,receipt)[:2]==['bash','-c']


@pytest.mark.parametrize('key', ['roundId','actionId','token','jobsDigest','podUid','oldContainerId','newContainerId',
                                'nodeBootId','newPidNamespace','otherIdentitiesDigest','drainDigest'])
def test_changed_identity_rejects(key):
    a,s,p=fixture();a[key]='wrong'
    with pytest.raises(RetirementBlocked):check(a,s,p)


@pytest.mark.parametrize('field', ['oldTasks','oldNamespaceProcesses','newWorkers'])
def test_even_one_remaining_process_including_zombie_rejects(field):
    a,s,p=fixture();p[field]=[{'state':'Z','pid':1}]
    with pytest.raises(RetirementBlocked):check(a,s,p)


@pytest.mark.parametrize('now', [99,121,200,float('nan'),float('inf')])
def test_expiry_freshness_finite(now):
    a,s,p=fixture()
    with pytest.raises(RetirementBlocked):check(a,s,p,now=now)


@pytest.mark.parametrize('field,value', [('stage','measuring_baseline'),('executionOutcome','passed'),('generation',True)])
def test_active_successful_untyped_round_rejects(field,value):
    a,s,p=fixture();s[field]=value
    with pytest.raises(RetirementBlocked):check(a,s,p)


def test_default_off_and_missing_claim():
    a,s,p=fixture();raw=canonical(a);sha=hashlib.sha256(raw).hexdigest()
    with pytest.raises(RetirementBlocked):check(a,s,p,enabled=False)
    with pytest.raises(RetirementBlocked):validate(raw,sha,s,p,{},now=110,enabled=True)


@pytest.mark.parametrize('field', ['reservationId','planDigest','approvalDigest','approvalId'])
def test_postreplacement_authorization_must_join_original_reservation(field):
    a,s,p=fixture();raw=canonical(a);sha=hashlib.sha256(raw).hexdigest()
    reservation=dict(state='closure_claimed',approvalDigest=sha,actionId=a['actionId'],token=a['token'],
                     approvalId=a['approvalId'],reservationId=a['reservationId'],planDigest=a['planDigest'])
    reservation[field]='different'
    with pytest.raises(RetirementBlocked):validate(raw,sha,s,p,reservation,now=110,enabled=True,artifacts=ARTIFACTS)


@pytest.mark.parametrize('field', ['newPid','newStartTicks','restartCount','oldPid1'])
def test_physical_process_epoch_cannot_drift(field):
    a,s,p=fixture();p['identity'][field]='changed'
    with pytest.raises(RetirementBlocked):check(a,s,p)


def test_actual_retained_artifact_bytes_required():
    a,s,p=fixture()
    with pytest.raises(RetirementBlocked):check(a,s,p,artifacts=None)
    with pytest.raises(RetirementBlocked):check(a,s,p,artifacts={**ARTIFACTS,'archive':b'tampered'})


def test_preclaim_receipt_matches_claimed_without_mutation_or_dispatch_authority():
    a,s,p=fixture();raw=canonical(a);sha=hashlib.sha256(raw).hexdigest()
    reserved=dict(state='reserved',reservationId=a['reservationId'],planDigest=a['planDigest'],
                  actionId=a['actionId'],token=a['token'])
    before=deepcopy((a,s,p,reserved))
    receipt=validate_preclaim(raw,sha,s,p,reserved,now=110,enabled=True,artifacts=ARTIFACTS)
    assert receipt==check(a,s,p)[1] and receipt['evidenceValidity'] is False
    assert (a,s,p,reserved)==before
    assert 'command' not in receipt and 'argv' not in receipt
    with pytest.raises(RetirementBlocked):validate(raw,sha,s,p,reserved,now=110,enabled=True,artifacts=ARTIFACTS)
    with pytest.raises(RetirementBlocked):validate_preclaim(raw,sha,s,p,reserved,now=110,artifacts=ARTIFACTS)


@pytest.mark.parametrize('fault',['plan','reservation','action','token','expired','stale','future','claim','artifacts'])
def test_preclaim_same_strict_proof_rules(fault):
    a,s,p=fixture();raw=canonical(a);sha=hashlib.sha256(raw).hexdigest()
    reserved=dict(state='reserved',reservationId=a['reservationId'],planDigest=a['planDigest'],
                  actionId=a['actionId'],token=a['token'])
    now=110;artifacts=ARTIFACTS
    if fault=='plan':reserved['planDigest']='0'*64
    if fault=='reservation':reserved['reservationId']=str(uuid4())
    if fault=='action':reserved['actionId']=str(uuid4())
    if fault=='token':reserved['token']=uuid4().hex
    if fault=='expired':now=200
    if fault=='stale':p['observedAt']['runtime']=94
    if fault=='future':p['observedAt']['runtime']=111
    if fault=='claim':reserved['state']='closure_claimed'
    if fault=='artifacts':artifacts={**ARTIFACTS,'plan':b'changed'}
    with pytest.raises(RetirementBlocked):validate_preclaim(raw,sha,s,p,reserved,now=now,enabled=True,artifacts=artifacts)


def test_duplicate_json_and_unknown_fields_and_modified_files():
    a,s,p=fixture();raw=b'{"x":1,"x":2}'
    with pytest.raises(RetirementBlocked):validate(raw,hashlib.sha256(raw).hexdigest(),s,p,{},now=110,enabled=True)
    a['unexpected']=True
    with pytest.raises(RetirementBlocked):check(a,s,p)
    a,s,p=fixture();p['originalFiles']['children']='0'*64
    with pytest.raises(RetirementBlocked):check(a,s,p)


@pytest.mark.skipif(sys.platform != 'linux', reason='Actual Bash/file-lock fixture requires Linux')
@pytest.mark.parametrize('fault', [None,'modified','symlink','extra','expired','wrong_namespace','partial_claim'])
def test_fixed_worker_preserves_partial_token_and_replay(fault):
    # Test-only synthetic epoch. No container/node observation is manufactured.
    import time
    a,s,p=fixture()
    a['newPidNamespace']=os.readlink('/proc/self/ns/pid')
    a['nodeBootId']=Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    a['expiresAt']=int(time.time())+30
    token_dir=Path('/tmp')/('cityverse-batch-'+a['token'])
    token_dir.mkdir(mode=0o700)
    try:
        for name in a['files']:(token_dir/name).write_bytes(name.encode())
        (token_dir/'cancelling').mkdir()
        receipt={'fixtureOnly':True,'evidenceValidity':False,'approvalId':a['approvalId']}
        before={name:(token_dir/name).read_bytes() for name in a['files']}
        if fault=='modified':(token_dir/'children').write_text('changed')
        if fault=='symlink':
            (token_dir/'children').unlink();(token_dir/'children').symlink_to(token_dir/'owner')
        if fault=='extra':(token_dir/'unowned').write_text('unexpected')
        if fault=='expired':a['expiresAt']=int(time.time())-1
        if fault=='wrong_namespace':a['newPidNamespace']='pid:[1]'
        if fault=='partial_claim':(token_dir/'retired-epoch-claim').mkdir()
        r=subprocess.run(command(a,receipt),capture_output=True,text=True,timeout=5)
        if fault:
            assert r.returncode != 0 and not (token_dir/'closed').exists(),r.stderr
        else:
            assert r.returncode==0,r.stderr
            assert json.loads(r.stdout)==receipt
            assert (token_dir/'closed').is_dir() and not (token_dir/'ready').exists()
            assert {name:(token_dir/name).read_bytes() for name in before}==before
            assert subprocess.run(command(a,receipt),capture_output=True,timeout=5).returncode==0
            receipt['approvalId']=str(uuid4())
            assert subprocess.run(command(a,receipt),capture_output=True,timeout=5).returncode!=0
            receipt['approvalId']=a['approvalId']
            (token_dir/'children').write_text('changed after closure')
            assert subprocess.run(command(a,receipt),capture_output=True,timeout=5).returncode!=0
            (token_dir/'children').write_bytes(before['children'])
            from backend.onprem.traffic.protocol import worker_command
            assert subprocess.run(worker_command('cancel',a['token'],[]),capture_output=True,timeout=5).returncode==0
    finally:
        assert token_dir.parent==Path('/tmp') and token_dir.name=='cityverse-batch-'+a['token']
        shutil.rmtree(token_dir)


@pytest.mark.skipif(sys.platform != 'linux', reason='Actual Bash partial-token rejection requires Linux')
def test_ordinary_partial_token_cancel_is_still_blocked():
    from backend.onprem.traffic.protocol import worker_command
    token=uuid4().hex;directory=Path('/tmp')/('cityverse-batch-'+token)
    directory.mkdir(mode=0o700)
    try:
        (directory/'owner').write_text('99999999 1\n')
        (directory/'children').write_text('')
        (directory/'keys').write_text('u00-ul\n')
        r=subprocess.run(worker_command('cancel',token,[]),capture_output=True,timeout=5)
        assert r.returncode==4 and not (directory/'closed').exists()
    finally:
        assert directory.parent==Path('/tmp') and directory.name=='cityverse-batch-'+token
        shutil.rmtree(directory)
