"""Offline fixed status transport and actual local Bash/proc fixtures only."""
from copy import deepcopy
import hashlib,json,os,re,subprocess,time
from pathlib import Path
from types import SimpleNamespace
import pytest
from backend.onprem.scenarios.batch_traffic import (WORKER_SCRIPT, SHARD_WORKER_SCRIPT,
    worker_command, COMMISSIONING_PROFILE, SHARD_PROFILE)
from backend.onprem.policy.policy import PolicyBlocked,canonical
from backend.onprem.tests.test_onprem_commissioning_traffic_adapter import adapter,rig
from backend.onprem.tests.test_onprem_batch_commissioning import fixture


@pytest.fixture
def ready_status(adapter):
    b,calls,fault,now,j,*_=adapter;b.run('action')
    j.transition('action',{'create_inflight'},'guard_rejected',maintenanceBaselineArm=True)
    original=b.snapshot.driver.runner
    def run(argv,**kw):
        if argv[0]=='exec' and argv[11]=='status':
            calls.append((deepcopy(argv),kw['timeout']))
            return SimpleNamespace(returncode=0,stdout='ABSENTv2 '+argv[12]+' '+'a'*64+'\n')
        return original(argv,**kw)
    b.snapshot.driver.runner=run
    return adapter


def test_fixed_status_is_readonly_fresh_and_restartable(ready_status):
    from backend.onprem.scenarios.commissioning_traffic_adapter import FixedCommissioningBaseline
    b,calls,fault,now,j,*_=ready_status;before=len(calls)
    now[0]+=100  # historical data is NOT current traffic evidence
    fresh=FixedCommissioningBaseline(b.snapshot,b.journal,enabled=True)
    proof=fresh.current_absence('action')
    assert proof['commandsReadOnly'] and not proof['workersRelaunched']
    assert proof['observedAt']==now[0] and len(proof['proofs'])==len(b.pins)
    commands=[argv for argv,_ in calls[before:] if argv[0]=='exec']
    assert len(commands)==len(b.pins) and all(argv[11]=='status' for argv in commands)
    assert j.get('action')['state']=='guard_rejected'


@pytest.mark.parametrize('fault',['missing','foreign_token','ack','uid','timeout','foreign','parent','stale'])
def test_fixed_status_refuses_unavailable_or_changed_ownership(ready_status,fault):
    b,calls,f,now,j,other,*_=ready_status;original=b.snapshot.driver.runner
    if fault=='foreign':other.reserve({'id':'foreign','fingerprint':'x','state':'outcome_unknown'})
    if fault=='parent':j.transition('action',{'guard_rejected'},'outcome_unknown')
    def run(argv,**kw):
        result=original(argv,**kw)
        if argv[0]=='exec':
            if fault=='missing':return SimpleNamespace(returncode=4,stdout='')
            if fault=='foreign_token':return SimpleNamespace(returncode=0,stdout='ABSENTv2 '+'f'*32+' '+'a'*64+'\n')
            if fault=='ack':return SimpleNamespace(returncode=0,stdout='ACK\n')
            if fault=='timeout':raise subprocess.TimeoutExpired('fixed status',kw['timeout'])
            if fault=='stale':now[0]+=16
        if fault=='uid' and argv[:2]==['get','pod']:
            value=json.loads(result.stdout);value['metadata']['uid']='replacement';result.stdout=json.dumps(value)
        return result
    b.snapshot.driver.runner=run
    with pytest.raises(Exception):b.current_absence('action')


@pytest.fixture
def shell_status(tmp_path):
    if os.name!='posix':pytest.skip('actual Linux Bash/proc mode fixture')
    jobs,_=fixture();token='a'*32;command=worker_command('status',token,jobs,profile=COMMISSIONING_PROFILE)
    directory=tmp_path/'token';directory.mkdir(mode=0o700)
    if directory.stat().st_mode & 0o777 !=0o700:pytest.skip('filesystem cannot enforce Linux modes')
    (directory/'closed').mkdir()
    boot=Path('/proc/sys/kernel/random/boot_id').read_text().strip();net=os.readlink('/proc/self/ns/net')
    absent=max(int(p.name) for p in Path('/proc').iterdir() if p.name.isdigit())+1000000
    text=f'AUDITv1 {token} {boot} {net}\nMANIFEST {command[-1]}\nOWNER {absent} 1\n'
    text+=''.join(f'CHILD {j.key} {absent+i+1} 1\n' for i,j in enumerate(jobs))
    path=directory/'closure.identity';path.write_text(text);path.chmod(0o400)
    script=WORKER_SCRIPT.replace('directory=/tmp/cityverse-batch-$token','directory='+str(directory))
    def run():return subprocess.run(['bash','-c',script,*command[3:]],text=True,capture_output=True,timeout=5)
    return directory,path,text,run,command,script


def test_actual_bash_status_no_writes(shell_status):
    d,p,text,run,command,script=shell_status
    before={str(f.relative_to(d)):(f.stat().st_mode,f.stat().st_mtime_ns,f.read_bytes() if f.is_file() else None) for f in d.rglob('*')}
    result=run();assert result.returncode==0,result.stderr
    assert result.stdout=='ABSENTv2 '+'a'*32+' '+hashlib.sha256(text.encode()).hexdigest()+'\n'
    after={str(f.relative_to(d)):(f.stat().st_mode,f.stat().st_mtime_ns,f.read_bytes() if f.is_file() else None) for f in d.rglob('*')}
    assert before==after
    assert subprocess.run(['bash','-n'],input=WORKER_SCRIPT,text=True,capture_output=True).returncode==0


@pytest.mark.parametrize('fault',['missing','symlink','mode','token','manifest','owner_live','group_live','boot','netns','malformed'])
def test_actual_bash_status_negative(shell_status,fault):
    d,p,text,run,command,script=shell_status
    if fault=='missing':p.unlink()
    elif fault=='symlink':p.unlink();p.symlink_to(d/'absent')
    elif fault=='mode':p.chmod(0o600)
    else:
        if fault=='token':text=text.replace('a'*32,'b'*32,1)
        if fault=='manifest':text=text.replace(command[-1],'Zm9yZWlnbg==')
        if fault=='owner_live':text=re.sub(r'OWNER \d+ 1',f'OWNER {os.getpid()} 1',text)
        if fault=='group_live':text=re.sub(r'(CHILD \S+) \d+ 1',lambda m:m[1]+f' {os.getpgrp()} 1',text,count=1)
        if fault=='boot':text=text.replace(Path('/proc/sys/kernel/random/boot_id').read_text().strip(),'0'*36)
        if fault=='netns':text=text.replace(os.readlink('/proc/self/ns/net'),'net:[1]')
        if fault=='malformed':text+='WRONG row\n'
        p.chmod(0o600);p.write_text(text);p.chmod(0o400)
    assert run().returncode!=0


def test_actual_retained_manifest_is_atomic_bounded_and_status_readable(shell_status):
    d,p,text,run,command,script=shell_status;p.unlink()
    lines=text.splitlines();(d/'manifest').write_text(command[-1]+'\n')
    (d/'owner').write_text(lines[2].removeprefix('OWNER ')+'\n')
    children=[v.removeprefix('CHILD ') for v in lines[3:]]
    (d/'children').write_text('\n'.join(children)+'\n')
    (d/'keys').write_text('\n'.join(v.split()[0] for v in children)+'\n')
    (d/'ready').touch();(d/'audit-v2').write_text('v2\n')
    prefix=script.split('if [[ $role == status ]]; then',1)[0]
    result=subprocess.run(['bash','-c',prefix+'\nretain_audit\n',*command[3:]],text=True,capture_output=True,timeout=5)
    assert result.returncode==0,result.stderr
    assert p.stat().st_mode & 0o777==0o400 and p.stat().st_nlink==1 and p.stat().st_size<=8192
    assert not (d/'closure.pending').exists()
    assert run().returncode==0


@pytest.fixture
def shard_shell_status(tmp_path):
    if os.name!='posix':pytest.skip('actual Linux Bash/proc mode fixture')
    from backend.onprem.tests.test_onprem_batch_traffic import round_shard_fixture
    jobs=round_shard_fixture(50)[0][0];token='c'*32
    command=worker_command('status',token,jobs,profile=SHARD_PROFILE)
    directory=tmp_path/'shard-token';directory.mkdir(mode=0o700)
    absent=max(int(p.name) for p in Path('/proc').iterdir() if p.name.isdigit())+1000000
    (directory/'manifest').write_text(command[-1]+'\n')
    (directory/'owner').write_text(f'{absent} 1\n')
    (directory/'children').write_text(''.join(
        f'{job.key} {absent+i+1} 1\n' for i,job in enumerate(jobs)))
    (directory/'keys').write_text(''.join(f'{job.key}\n' for job in jobs))
    (directory/'ready').touch();(directory/'audit-v2').write_text('v2\n')
    script=SHARD_WORKER_SCRIPT.replace('directory=/tmp/cityverse-batch-$token','directory='+str(directory))
    prefix=script.split('if [[ $role == status ]]; then',1)[0]
    def retain():
        return subprocess.run(['bash','-c',prefix+'\nretain_audit\n',*command[3:]],
                              text=True,capture_output=True,timeout=5)
    def status():
        return subprocess.run(['bash','-c',script,*command[3:]],
                              text=True,capture_output=True,timeout=5)
    return directory,jobs,command,retain,status


def test_shard_twenty_key_retention_and_readonly_absence(shard_shell_status):
    directory,jobs,command,retain,status=shard_shell_status
    result=retain();assert result.returncode==0,result.stderr
    closure=(directory/'closure.identity').read_text()
    assert closure.startswith('AUDITSHARDv1 '+command[5]+' ')
    assert sum(line.startswith('CHILD ') for line in closure.splitlines())==20
    (directory/'closed').mkdir()
    result=status();assert result.returncode==0,result.stderr
    assert result.stdout.startswith('ABSENTv2 '+command[5]+' ')


def test_shard_cancel_recovers_existing_twenty_key_token(shard_shell_status):
    directory,jobs,command,retain,status=shard_shell_status
    cancel=worker_command('cancel',command[5],profile=SHARD_PROFILE)
    script=SHARD_WORKER_SCRIPT.replace('directory=/tmp/cityverse-batch-$token','directory='+str(directory))
    result=subprocess.run(['bash','-c',script,*cancel[3:]],text=True,capture_output=True,timeout=5)
    assert result.returncode==0,result.stderr
    assert (directory/'closed').is_dir()
    assert (directory/'closure.identity').read_text().startswith('AUDITSHARDv1 '+command[5]+' ')
    assert not list(directory.glob('*.meta')) and not list(directory.glob('*.json'))


@pytest.mark.parametrize('fault',['forged_manifest','mixed_profile','missing_child'])
def test_shard_retention_rejects_incomplete_or_forged_manifest(shard_shell_status,fault):
    directory,jobs,command,retain,status=shard_shell_status
    if fault=='missing_child':
        lines=(directory/'children').read_text().splitlines();(directory/'children').write_text('\n'.join(lines[:-1])+'\n')
    else:
        import base64
        raw=base64.b64decode((directory/'manifest').read_text()).decode()
        if fault=='mixed_profile':raw=raw.replace(SHARD_PROFILE,COMMISSIONING_PROFILE,1)
        else:raw=raw.replace('\t5200\t','\t5201\t',1)
        (directory/'manifest').write_text(base64.b64encode(raw.encode()).decode()+'\n')
    assert retain().returncode!=0
    assert not (directory/'closure.identity').exists()


def test_shard_status_rejects_cross_token_and_live_recorded_group(shard_shell_status):
    directory,jobs,command,retain,status=shard_shell_status
    assert retain().returncode==0;(directory/'closed').mkdir()
    closure=directory/'closure.identity';text=closure.read_text()
    closure.chmod(0o600);closure.write_text(text.replace(command[5],'d'*32,1));closure.chmod(0o400)
    assert status().returncode!=0
    closure.chmod(0o600);closure.write_text(text.replace(
        next(line for line in text.splitlines() if line.startswith('CHILD ')).split()[2],str(os.getpgrp()),1));closure.chmod(0o400)
    assert status().returncode!=0


def test_shard_status_rejects_current_flow_socket(shard_shell_status):
    import socket
    directory,jobs,command,retain,status=shard_shell_status
    assert retain().returncode==0;(directory/'closed').mkdir()
    with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
        sock.bind(('127.0.0.1',jobs[0].port))
        assert status().returncode!=0
    assert status().returncode==0


def test_actual_status_refuses_retained_live_socket_inode(shell_status):
    d,p,text,run,*_=shell_status
    inodes=[]
    for name in ('tcp','tcp6','udp','udp6'):
        inodes += [row.split()[9] for row in Path('/proc/net',name).read_text().splitlines()[1:]
                   if len(row.split())>9 and row.split()[9]!='0']
    if not inodes:pytest.skip('No existing IP socket to test; do not create network traffic')
    p.chmod(0o600);p.write_text(text+'SOCKET '+inodes[0]+'\n');p.chmod(0o400)
    assert run().returncode!=0


@pytest.mark.parametrize('family,kind,remote',[(2,2,False),(2,2,True),(10,2,False),(10,2,True),(2,1,False),(10,1,False)])
def test_actual_current_flow_socket_outside_recorded_groups_blocks_without_signal(shell_status,family,kind,remote):
    import socket
    d,p,text,run,*_=shell_status
    assert 'SOCKET ' not in text  # real retention can legitimately contain none
    address='127.0.0.1' if family==socket.AF_INET else '::1'
    with socket.socket(family,kind) as sock:
        sock.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        if remote:sock.connect((address,5201))  # UDP connect sends no datagram
        else:
            sock.bind((address,5201))
            if kind==socket.SOCK_STREAM:sock.listen(1)
        assert run().returncode!=0
        assert sock.fileno()>=0 and os.getpid()>0  # observer must not signal owner
        sock.getsockname()
    assert run().returncode==0


def test_actual_tcp_time_wait_without_inode_is_not_live_socket(shell_status):
    import socket
    d,p,text,run,*_=shell_status
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        listener.bind(('127.0.0.1',5203));listener.listen(1)
        with socket.create_connection(listener.getsockname(),timeout=2) as client:
            peer,_=listener.accept()
            with peer:
                assert run().returncode!=0
                client.shutdown(socket.SHUT_WR)
                assert peer.recv(1)==b''
                peer.shutdown(socket.SHUT_WR)
                assert client.recv(1)==b''
    rows=[row.split() for row in Path('/proc/net/tcp').read_text().splitlines()[1:]]
    assert any(r[3]=='06' and r[9]=='0' and (r[1].endswith(':1453') or r[2].endswith(':1453')) for r in rows)
    assert run().returncode==0


def test_actual_readlink_failure_on_existing_dangling_socket_symlink_is_unknown(shell_status,tmp_path):
    d,p,text,run,command,script=shell_status
    fake=tmp_path/'fd';fake.symlink_to('socket:[123456789]')
    p.chmod(0o600);p.write_text(text+'SOCKET 123456789\n');p.chmod(0o400)
    # Isolate the fd scan; readlink fails while the symlink itself still exists.
    script=script.replace('for procdir in /proc/[0-9]*; do','for procdir in /proc/self; do')
    script=script.replace('for fd in "$procdir"/fd/*; do','for fd in '+str(fake)+'; do')
    prefix='readlink() { if [[ $1 == '+str(fake)+' ]]; then return 1; else command readlink "$@"; fi; };\n'
    result=subprocess.run(['bash','-c',prefix+script,*command[3:]],text=True,capture_output=True,timeout=5)
    assert result.returncode!=0


@pytest.mark.parametrize('fault',['empty','header','short','address','state','inode','timewait_live_inode','udp_timewait','unreadable'])
def test_actual_full_table_malformed_or_unavailable_refused(shell_status,tmp_path,fault):
    d,p,text,run,command,script=shell_status
    header='sl local_address rem_address st tx_queue rx_queue tr tm->when retrnsmt uid timeout inode\n'
    row='0: 0100007F:1451 00000000:0000 06 00000000:00000000 03:00000000 00000000 0 0 0\n'
    table=tmp_path/'table'
    data=header+row
    if fault=='empty':data=''
    if fault=='header':data='invalid header\n'
    if fault=='short':data=header+'0: 00\n'
    if fault=='address':data=data.replace('0100007F','GGGGGGGG')
    if fault=='state':data=data.replace(' 06 ',' ZZ ')
    if fault=='inode':data=data.removesuffix('0\n')+'bad\n'
    if fault=='timewait_live_inode':data=data.removesuffix('0\n')+'123456789\n'
    table.write_text(data)
    replacement='cat() { if [[ $1 == /proc/net/'+('udp' if fault=='udp_timewait' else 'tcp')+' ]]; then '
    replacement+=('return 1;' if fault=='unreadable' else 'command cat '+str(table)+';')
    replacement+=' else command cat "$@"; fi; };\n'
    result=subprocess.run(['bash','-c',replacement+script,*command[3:]],text=True,capture_output=True,timeout=5)
    assert result.returncode!=0


def test_fixed_status_rejects_old_inode_only_receipt(ready_status):
    b,*_=ready_status;original=b.snapshot.driver.runner
    def run(argv,**kw):
        result=original(argv,**kw)
        if argv[0]=='exec':result.stdout=result.stdout.replace('ABSENTv2','ABSENTv1')
        return result
    b.snapshot.driver.runner=run
    with pytest.raises(Exception):b.current_absence('action')
