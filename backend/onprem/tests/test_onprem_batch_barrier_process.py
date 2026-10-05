"""Actual fixed Bash, fake iperf without sockets; run under unshare -n.

Fifty jobs mean25 UEs x2directions, never50 UE. Not native capacity proof.
"""
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import time
import uuid

import pytest

from backend.onprem.scenarios.batch_traffic import build_jobs, worker_command, parse_worker_output
from backend.onprem.tests.test_onprem_batch_traffic import binding

pytestmark=pytest.mark.skipif(os.name!='posix',reason='Actual Linux Bash/process groups required')


@pytest.fixture
def rig(tmp_path):
    fake=tmp_path/'iperf3'
    fake.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$EPOCHREALTIME" >> "$BARRIER_EXEC_LOG"\nsleep 5\nprintf "{}\\n"\n')
    fake.chmod(0o755)
    env={**os.environ,'PATH':str(tmp_path)+':'+os.environ['PATH'],'BARRIER_EXEC_LOG':str(tmp_path/'execs')}
    jobs=build_jobs([binding(i) for i in range(25)])
    token=uuid.uuid4().hex
    directory=Path('/tmp/cityverse-batch-'+token)
    processes=[]
    owned_groups=set()
    def command(role, epoch=0, group=None):
        return worker_command(role,token,jobs if group is None and role in ('client','client_ready','release') else (group or ()),epoch=epoch)
    def call(role,epoch=0,group=None):
        return subprocess.run(command(role,epoch,group),env=env,capture_output=True,text=True,timeout=8)
    def launch():
        proc=subprocess.Popen(command('client'),env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        processes.append(proc)
        return proc
    def ready():
        limit=time.monotonic()+10
        while time.monotonic()<limit:
            value=call('client_ready')
            if value.returncode: raise AssertionError(value.stderr or 'Readiness rejected')
            if value.stdout.strip()=='READY':
                owned_groups.update(int(row.split()[1]) for row in (directory/'children').read_text().splitlines())
                return
            time.sleep(.05)
        raise AssertionError('Readiness timeout')
    yield dict(jobs=jobs,token=token,directory=directory,env=env,call=call,launch=launch,ready=ready,log=tmp_path/'execs')
    cancelled=call('cancel')
    for proc in processes:
        try: proc.communicate(timeout=8)
        except subprocess.TimeoutExpired:
            proc.terminate();proc.communicate(timeout=8)
    # Never delete unknown ownership just because the test parent exited.
    assert cancelled.returncode==0, cancelled.stderr
    assert (directory/'closed').is_dir()
    for stat in Path('/proc').glob('[0-9]*/stat'):
        try: fields=stat.read_text().rsplit(') ',1)[1].split()
        except (OSError, IndexError): continue
        assert int(fields[2]) not in owned_groups, 'Owned process group remains; preserve token evidence'
    shutil.rmtree(directory)  # exact test token, closed and all known PGIDs absent


def test_all50_prearmed_before_exec_with_delayed_arm_and_real_overlap(rig):
    # Deliberately slow each preparation spawn; unlike old post-epoch launch,
    # this overhead must never consume the measurement interval.
    shim=rig['log'].parent/'setsid'
    shim.write_text('#!/usr/bin/env bash\nsleep .03\nexec /usr/bin/setsid "$@"\n')
    shim.chmod(0o755)
    proc=rig['launch']()
    rig['ready']()
    assert not rig['log'].exists()
    assert len(list(rig['directory'].glob('*.armed')))==50
    time.sleep(.4)  # All children remain armed, not measuring.
    assert not rig['log'].exists()
    epoch=math.ceil(time.time())+3
    result=rig['call']('release',epoch)
    assert result.returncode==0 and result.stdout.strip()=='RELEASED',result.stderr
    assert rig['call']('release',epoch).returncode!=0
    stdout,stderr=proc.communicate(timeout=15)
    assert proc.returncode==0,stderr
    rows=parse_worker_output(stdout,{j.key for j in rig['jobs']})
    assert len(rows)==50
    assert min(r['startedAt'] for r in rows.values())>=epoch
    assert min(r['finishedAt'] for r in rows.values())-max(r['startedAt'] for r in rows.values())>=4
    assert len(rig['log'].read_text().splitlines())==50


@pytest.mark.parametrize('fault',['late','foreign_manifest','missing_child','pid_reuse','cancel_before_release'])
def test_invalid_or_cancelled_release_never_executes(rig,fault):
    rig['launch']();rig['ready']()
    epoch=math.ceil(time.time())+3
    if fault=='late': epoch=int(time.time())-1
    elif fault=='missing_child': next(rig['directory'].glob('*.armed')).unlink()
    elif fault=='pid_reuse':
        p=next(rig['directory'].glob('*.armed'));v=p.read_text().split();v[1]='1';p.write_text(' '.join(v)+'\n')
    elif fault=='cancel_before_release': assert rig['call']('cancel').returncode==0
    result=rig['call']('release',epoch,rig['jobs'][:1] if fault=='foreign_manifest' else None)
    assert result.returncode!=0
    assert not rig['log'].exists()


def test_cancel_after_release_before_epoch_never_executes(rig):
    proc=rig['launch']();rig['ready']()
    assert rig['call']('release',math.ceil(time.time())+5).returncode==0
    assert rig['call']('cancel').returncode==0
    proc.communicate(timeout=8)
    assert not rig['log'].exists()
    assert (rig['directory']/'closed').is_dir()


def test_unknown_token_release_does_not_create_or_launch(rig):
    assert rig['call']('release',math.ceil(time.time())+3).returncode!=0
    assert not rig['directory'].exists() and not rig['log'].exists()


@pytest.mark.parametrize('fault',['duplicate_children','truncated_children','duplicate_keys','wrong_live_group'])
def test_release_requires_exact_unique_live_manifest_join(rig,fault):
    rig['launch']();rig['ready']()
    children=rig['directory']/'children'
    rows=children.read_text().splitlines()
    if fault=='duplicate_children':
        (rig['directory']/(rows[1].split()[0]+'.armed')).unlink()
        rows[1]=rows[0];children.write_text('\n'.join(rows)+'\n')
    elif fault=='truncated_children':
        children.write_text('\n'.join(rows[:-1])+'\n')
    elif fault=='duplicate_keys':
        keys=rig['directory']/'keys'; values=keys.read_text().splitlines()
        values[1]=values[0];keys.write_text('\n'.join(values)+'\n')
    else:
        key,group,_=rows[0].split()
        pid,start=(rig['directory']/'owner').read_text().split()
        # Valid live PID/start but not a member of this child's process group.
        (rig['directory']/(key+'.armed')).write_text(f'{pid} {start} {group}\n')
    assert rig['call']('client_ready').returncode!=0
    assert rig['call']('release',math.ceil(time.time())+5).returncode!=0
    assert not rig['log'].exists()


def test_orphan_supervisor_children_stop_without_release(rig):
    import ctypes
    # Adopt only our actual orphan descendants so fixture can reap them;
    # process absence must never be inferred merely from supervisor death.
    assert ctypes.CDLL(None).prctl(36,1,0,0,0)==0
    proc=rig['launch']();rig['ready']()
    proc.kill();proc.wait(timeout=5)
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        try:
            pid,_=os.waitpid(-1,os.WNOHANG)
            if pid==0: time.sleep(.05)
        except ChildProcessError: break
    assert not rig['log'].exists()
    assert rig['call']('release',math.ceil(time.time())+3).returncode!=0
    assert rig['call']('cancel').returncode==0
    assert (rig['directory']/'closed').is_dir()


@pytest.mark.parametrize('fault',['supervisor_killed','owner_identity_changed'])
def test_postrelease_owner_failure_never_executes(rig,fault):
    import ctypes
    assert ctypes.CDLL(None).prctl(36,1,0,0,0)==0
    proc=rig['launch']();rig['ready']()
    epoch=math.ceil(time.time())+3
    assert rig['call']('release',epoch).returncode==0
    assert not rig['log'].exists()
    if fault=='supervisor_killed':
        proc.kill();proc.wait(timeout=3)
    else:
        owner=rig['directory']/'owner'
        pid,started=owner.read_text().split()
        owner.write_text(f'{pid} {int(started)+1}\n')
        proc.communicate(timeout=5)
    deadline=time.monotonic()+8
    while time.monotonic()<deadline:
        try:
            pid,_=os.waitpid(-1,os.WNOHANG)
            if pid==0: time.sleep(.05)
        except ChildProcessError: break
    else: raise AssertionError('Owned descendants did not drain')
    # Observe beyond the former release epoch, not merely before it.
    time.sleep(max(0,epoch+.1-time.time()))
    assert not rig['log'].exists()
    assert rig['call']('cancel').returncode==0
    assert (rig['directory']/'closed').is_dir()
