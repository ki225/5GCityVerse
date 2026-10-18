import base64
import hashlib
import json
import shlex
import subprocess
import time

import pytest

from backend.onprem.policy.errors import PolicyBlocked
from backend.onprem.traffic.worker import SCRIPT, TUNED_SCRIPT, command
from backend.onprem.traffic.tuning import TUNED_SCHEMA, tuning_manifest


SOCKET_HEADER = 'sl local_address rem_address st tx_queue rx_queue tr tm_when retrnsmt uid timeout inode\n'


def socket_row(port=5200, inode=123, state='0A', ipv6=False):
    address = '0' * (32 if ipv6 else 8)
    return f'0: {address}:{port:04X} {address}:0000 {state} 0:0 00:0 0 0 0 {inode}\n'


def run_socket_helper(tmp_path, helper, *, missing=None):
    # Exercise the actual Bash/awk reader against controlled procfs tables.
    body = helper + '() {\n' + SCRIPT.split(helper + '() {\n', 1)[1].split('\n}\n', 1)[0] + '\n}\n'
    for name in ('tcp6', 'tcp', 'udp6', 'udp'):
        path = tmp_path / name
        if name != missing and not path.exists():
            path.write_text(SOCKET_HEADER, encoding='utf-8')
        body = body.replace('/proc/net/' + name, shlex.quote(linux_path(path)))
    return subprocess.run(['bash', '-c',
        'directory=' + shlex.quote(linux_path(tmp_path)) + '\n' + body + helper],
        capture_output=True, text=True, timeout=3)


@pytest.mark.parametrize('fault', [None, 'missing_port', 'duplicate', 'wrong_state', 'zero_inode', 'bad_header'])
def test_listener_snapshot_requires_every_exact_port_once(tmp_path, fault):
    (tmp_path / 'keys').write_text('u00-ul 5200\nu00-dl 5201\n', encoding='utf-8')
    v4 = socket_row()
    v6 = socket_row(port=5201, inode=124, ipv6=True)
    if fault == 'missing_port': v6 = ''
    elif fault == 'duplicate': v4 += socket_row(inode=125)
    elif fault == 'wrong_state': v6 = socket_row(port=5201, inode=124, state='01', ipv6=True)
    elif fault == 'zero_inode': v6 = socket_row(port=5201, inode=0, ipv6=True)
    (tmp_path / 'tcp').write_text(SOCKET_HEADER + v4 + socket_row(port=9999, inode=999), encoding='utf-8')
    (tmp_path / 'tcp6').write_text(('malformed\n' if fault == 'bad_header' else SOCKET_HEADER) + v6, encoding='utf-8')
    result = run_socket_helper(tmp_path, 'listener_snapshot')
    if fault is None:
        assert result.returncode == 0 and set(result.stdout.split()) == {'123', '124'}
    else:
        assert result.returncode != 0 and result.stdout == ''


@pytest.mark.parametrize('fault', [None, 'tcp', 'tcp6', 'udp', 'udp6', 'bad_header', 'missing_table'])
def test_socket_absence_never_closes_over_live_or_unknown_tables(tmp_path, fault):
    (tmp_path / 'sockets').write_text('123\n124\n', encoding='utf-8')
    for name in ('tcp', 'tcp6', 'udp', 'udp6'):
        if fault == 'missing_table' and name == 'udp6': continue
        data = socket_row(inode=123 if fault == name else 999, state='07')
        (tmp_path / name).write_text(('bad header\n' if fault == 'bad_header' and name == 'udp' else SOCKET_HEADER) + data,
                                    encoding='utf-8')
    result = run_socket_helper(tmp_path, 'assert_sockets_absent', missing='udp6' if fault == 'missing_table' else None)
    assert result.returncode == (0 if fault is None else 2 if fault in {'bad_header', 'missing_table'} else 5)


def linux_path(path):
    value = path.as_posix()
    return f'/mnt/{value[0].lower()}{value[2:]}' if value[1:3] == ':/' else value

def reservation(token='a'*32):
    boot=subprocess.check_output(['bash','-lc','cat /proc/sys/kernel/random/boot_id'],text=True).strip()
    netns=subprocess.check_output(['bash','-lc','readlink /proc/self/ns/net'],text=True).strip()
    role={'role':'client','namespace':'free5gc-onprem','pod':'cv-ue-g32-0',
          'podUid':'11111111-1111-1111-1111-111111111111','containerID':'containerd://fixed',
          'restartCount':0,'bootId':boot,'netns':netns}
    job={'key':'u00-ul','endpoint':'172.22.61.20','port':5200,'ueIp':'10.101.0.2',
         'tun':'uesimtun0','direction':'ul','offeredKbps':100,'duration':18,
         'uePod':role['pod'],'ueUid':role['podUid'],'receiverPod':'n6-embb-fixed-pod',
         'receiverUid':'44444444-4444-4444-4444-444444444444'}
    manifest='u00-ul\t172.22.61.20\t5200\t10.101.0.2\tuesimtun0\tul\t100\tround-500-bidir18s-v4\n'
    origin=float(subprocess.check_output(['bash','-lc','cut -d" " -f1 /proc/uptime'],text=True))
    return {'schemaVersion':'cityverse.detached-shard/v1','profile':'round-500-bidir18s-v4',
            'roundId':'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa','generation':32,'shardIndex':0,
            'shardCount':5,'token':token,'manifestSha256':hashlib.sha256(manifest.encode()).hexdigest(),'createdMonotonic':origin,
            'admissionDeadline':origin+10,'clientChildDeadline':origin+10,'serverChildDeadline':origin+12,
            'transportDeadline':origin+15,'clockSource':'CLOCK_BOOTTIME','clockBootId':boot,
            'roles':[role],'selectedRole':'client',
            'selectedPodUid':role['podUid'],
            'selectedBootId':boot,'selectedNetns':netns,'jobs':[job]}

def run_script(tmp_path, argv, env=None):
    script=argv[2]
    if env and '_WSL_PATH' in env:
        gate=f' FAKE_GATE="{env["_WSL_GATE"]}"' if '_WSL_GATE' in env else ''
        script=script.replace('set -Eeuo pipefail',f'set -Eeuo pipefail\nexport PATH="{env["_WSL_PATH"]}" FAKE_LOG="{env["_WSL_LOG"]}"{gate}',1)
        env=None
    runner=tmp_path/'detached-worker.sh';runner.write_bytes(script.encode())
    path=linux_path(runner)
    return subprocess.run(['bash',path,*argv[4:]],capture_output=True,text=True,timeout=3,env=env)


def tuned_reservation(gsro=True, size=1048576, *, token=None):
    value = reservation(token if token is not None else f'{time.time_ns():032x}'[-32:])
    value['schemaVersion'] = TUNED_SCHEMA
    value['trafficTuning'] = {'udpGsro': gsro, 'socketBufferBytes': size}
    job = value['jobs'][0]
    text = f'{job["key"]}\t{job["endpoint"]}\t{job["port"]}\t{job["ueIp"]}\t{job["tun"]}\t{job["direction"]}\t{job["offeredKbps"]}\t{value["profile"]}\n'
    value['manifestSha256'] = hashlib.sha256(tuning_manifest(text, value['trafficTuning']).encode()).hexdigest()
    return value


def deadline_reservation(tuned, token):
    value = tuned_reservation(gsro=False, token=token) if tuned else reservation(token)
    expected = TUNED_SCRIPT if tuned else SCRIPT
    assert command('start', value)[2] == expected
    assert command('cancel', value)[2] == expected
    return value


def assert_owned_processes_absent(directory):
    # Read-only confirmation of the exact recorded PID/starttime/PGID tuple.
    # A PID reused by an unrelated process is not this worker's descendant.
    script = r'''set -euo pipefail
directory=$1
check_absent() {
  local pid=$1 started=$2 group=$3 line tail
  [[ -r /proc/$pid/stat ]] || return 0
  IFS= read -r line < "/proc/$pid/stat" || return 1
  tail=${line##*) }
  read -ra fields <<< "$tail"
  (( ${#fields[@]} >= 20 )) || return 1
  if [[ ${fields[19]} == "$started" && ${fields[2]} == "$group" &&
        ${fields[0]} != Z && ${fields[0]} != X ]]; then return 1; fi
}
if [[ -f $directory/process ]]; then
  read -r pid started group < "$directory/process"
  check_absent "$pid" "$started" "$group"
fi
if [[ -f $directory/children ]]; then
  while read -r key pid started group; do check_absent "$pid" "$started" "$group"; done < "$directory/children"
fi
printf absent
'''
    observed = subprocess.run(['bash', '-c', script, 'owned-worker-absence', directory],
                              capture_output=True, text=True, timeout=3)
    assert observed.returncode == 0 and observed.stdout == 'absent'


@pytest.mark.parametrize('gsro,size', [(False,1048576), (True,1048576), (False,0), (False,65536), (True,0)])
def test_tuned_client_executes_frozen_argv_and_collects_before_exact_cancel(tmp_path, gsro, size):
    import os
    value = tuned_reservation(gsro, size)
    directory = f'/tmp/cityverse-detached-{value["token"]}'
    fake = tmp_path/'iperf3'; log = tmp_path/'iperf.calls'
    fake.write_text('#!/usr/bin/env bash\n'
        'if [[ $1 == --help ]]; then echo "--gsro --window"; exit 0; fi\n'
        'if [[ $1 == --version ]]; then echo "iperf 3.21 GSO/GRO support"; exit 0; fi\n'
        'printf "%s\\n" "$*" >> "$FAKE_LOG"\nprintf "{}"\n', encoding='utf-8')
    fake.chmod(0o700)
    env = dict(os.environ, PATH=str(tmp_path)+':'+os.environ['PATH'], FAKE_LOG=str(log))
    try:
        capability = run_script(tmp_path, command('capability', value), env)
        assert capability.returncode == 0 and capability.stdout.startswith('CAPABLEv1 ')
        assert not __import__('pathlib').Path(directory).exists() and not log.exists()
        assert run_script(tmp_path, command('start', value), env).returncode == 0
        epoch = int(time.time())+2
        assert run_script(tmp_path, command('release', value, epoch=epoch), env).returncode == 0
        limit = time.monotonic()+5
        while time.monotonic() < limit:
            result = run_script(tmp_path, command('collect', value), env)
            if result.returncode == 0: break
            time.sleep(.05)
        assert result.returncode == 0
        args = shlex.split(log.read_text(encoding='utf-8'))
        assert ('--gsro' in args) is gsro
        assert ('-w' in args) is bool(size)
        if size: assert args[args.index('-w')+1] == str(size)
        assert args[args.index('-l')+1] == '1200'
        assert args[args.index('-b')+1] == '100000' and args[args.index('-t')+1] == '18'
        assert run_script(tmp_path, command('cancel', value), env).returncode == 0
    finally:
        run_script(tmp_path, command('cancel', value), env)
        __import__('shutil').rmtree(directory, ignore_errors=True)


@pytest.mark.parametrize('fault', ['no_gsro_help', 'no_compile_feature', 'no_window', 'nonzero', 'oversized'])
def test_tuned_binary_capability_rejects_unknown_without_any_worker_or_release(tmp_path, fault):
    import os
    value = tuned_reservation()
    directory = f'/tmp/cityverse-detached-{value["token"]}'
    fake = tmp_path/'iperf3'
    help_text = '--window' if fault == 'no_gsro_help' else '--gsro' if fault == 'no_window' else '--gsro --window'
    version = 'iperf 3.21' if fault == 'no_compile_feature' else 'iperf 3.21 GSO/GRO support'
    if fault == 'oversized': help_text += 'x'*32769
    fake.write_text('#!/usr/bin/env bash\n'+('exit 1\n' if fault == 'nonzero' else
        f'if [[ $1 == --help ]]; then echo "{help_text}"; else echo "{version}"; fi\n'), encoding='utf-8')
    fake.chmod(0o700)
    env = dict(os.environ, PATH=str(tmp_path)+':'+os.environ['PATH'])
    result = run_script(tmp_path, command('capability', value), env)
    assert result.returncode == 5 and not result.stdout
    assert not __import__('pathlib').Path(directory).exists()


def test_tuning_tamper_rejected_before_shell_and_legacy_keeps_original_program():
    from copy import deepcopy
    value = tuned_reservation()
    changed = deepcopy(value); changed['trafficTuning']['udpGsro'] = False
    with pytest.raises(PolicyBlocked, match='manifest mismatch'): command('cancel', changed)
    legacy = reservation()
    assert command('cancel', legacy)[2] == SCRIPT
    assert command('cancel', value)[2] != SCRIPT

def test_identity_is_fixed_and_pure_read(tmp_path):
    argv=command('identity'); result=run_script(tmp_path,argv)
    assert result.returncode==0 and result.stdout.startswith('IDENTITYv1 ')
    assert 'mkdir' in SCRIPT  # start exists, but identity exits before every mutation.
    with pytest.raises(PolicyBlocked): command('identity',reservation())

def test_claim_is_atomic_idempotent_and_foreign_content_is_rejected(tmp_path):
    value=reservation(f'{time.time_ns():032x}'[-32:]); argv=command('start',value)
    first=run_script(tmp_path,argv);second=run_script(tmp_path,argv)
    assert first.returncode==second.returncode==0 and first.stdout==second.stdout
    changed=dict(value);changed['generation']+=1
    foreign=run_script(tmp_path,command('start',changed))
    assert foreign.returncode==4
    assert run_script(tmp_path, command('cancel', value)).returncode == 0
    subprocess.run(['bash','-lc',f'rm -rf -- /tmp/cityverse-detached-{value["token"]}'],check=True)

def test_reservation_bytes_are_canonical_and_deadlines_fail_closed():
    value=reservation();argv=command('start',value)
    assert json.loads(base64.b64decode(argv[5]))==value
    changed=dict(value);changed['extra']=1
    with pytest.raises(PolicyBlocked):command('start',changed)
    changed=reservation();changed['admissionDeadline']=99
    with pytest.raises(PolicyBlocked):command('start',changed)
    changed=reservation();changed['clockSource']='CLOCK_MONOTONIC'
    with pytest.raises(PolicyBlocked):command('start',changed)
    changed=reservation();changed['clockBootId']='bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'
    with pytest.raises(PolicyBlocked):command('start',changed)

def test_selected_pod_uid_disambiguates_multiple_client_roles():
    value=reservation()
    other=dict(value['roles'][0])
    other['pod']='cv-ue-g32-1'
    other['podUid']='22222222-2222-2222-2222-222222222222'
    other['containerID']='containerd://other'
    value['roles']=[value['roles'][0],other]
    assert command('start',value)[1]=='-c'

    missing=dict(value)
    missing['selectedPodUid']='33333333-3333-3333-3333-333333333333'
    with pytest.raises(PolicyBlocked):
        command('start',missing)

    duplicate=dict(value)
    duplicate['roles']=[value['roles'][0],dict(value['roles'][0])]
    with pytest.raises(PolicyBlocked):
        command('start',duplicate)

def test_epoch_contract_is_fail_closed():
    value=reservation()
    with pytest.raises(PolicyBlocked): command('start',value,epoch=1)
    with pytest.raises(PolicyBlocked): command('status',value,epoch=1)
    with pytest.raises(PolicyBlocked): command('release',value)
    assert command('release',value,epoch=7)[-1]=='7'


@pytest.mark.parametrize('slice_index', [1, 2, 3, 4])
def test_prepared_plan_preserves_bidirectional_jobs_and_exact_pod_selection(tmp_path, slice_index):
    value = reservation(f'{time.time_ns():032x}'[-32:])
    selected = value['roles'][0]
    other = dict(selected, pod='cv-ue-g32-1', podUid='22222222-2222-2222-2222-222222222222')
    value['roles'].append(other)
    original = value['jobs'][0]
    value['jobs'] = [dict(original, key=f'u{i:02d}-{direction}', direction=direction,
                         endpoint=f'172.22.6{slice_index}.20', port=5200+i*2+offset,
                         ueIp=f'10.10{slice_index}.0.{i+2}', tun=f'ueTun{i}',
                         uePod=(selected if i < 10 else other)['pod'],
                         ueUid=(selected if i < 10 else other)['podUid'])
                     for i in range(20) for offset, direction in enumerate(('ul', 'dl'))]
    value['manifestSha256'] = hashlib.sha256(''.join(
        f'{j["key"]}\t{j["endpoint"]}\t{j["port"]}\t{j["ueIp"]}\t{j["tun"]}\t{j["direction"]}\t{j["offeredKbps"]}\t{value["profile"]}\n'
        for j in value['jobs']).encode()).hexdigest()
    directory = f'/tmp/cityverse-detached-{value["token"]}'
    try:
        started = run_script(tmp_path, command('start', value))
        assert started.returncode == 0, started.stderr
        observed = subprocess.check_output(['bash', '-lc', f'cat {directory}/plan'], text=True)
        fields = ('key', 'endpoint', 'port', 'ueIp', 'tun', 'offeredKbps', 'duration', 'direction')
        expected = ''.join('\t'.join(str(j[k]) for k in fields)+'\n'
                           for j in value['jobs'] if j['ueUid'] == selected['podUid'])
        assert observed == expected and len(observed.splitlines()) == 20
    finally:
        run_script(tmp_path, command('cancel', value))
        assert __import__('re').fullmatch(r'/tmp/cityverse-detached-[a-f0-9]{32}', directory)
        subprocess.run(['bash', '-lc', f'rm -rf -- {directory}'], check=True)

def test_detached_lifecycle_seals_and_collect_is_read_only(tmp_path):
    value=reservation(f'{time.time_ns():032x}'[-32:])
    directory=f'/tmp/cityverse-detached-{value["token"]}'
    try:
        started=run_script(tmp_path,command('start',value))
        assert started.returncode==0 and started.stdout.startswith('STARTEDv1 ')
        pid=started.stdout.split()[3]
        fd_listing=subprocess.check_output(['bash','-lc',f'ls -l /proc/{pid}/fd'],text=True)
        assert all(f' {number} -> /dev/null' in fd_listing for number in range(3))
        assert '/dev/ptmx' not in fd_listing and 'socket:' not in fd_listing
        armed=run_script(tmp_path,command('status',value))
        assert armed.returncode==0 and ' ARMED ' in armed.stdout
        epoch=int(time.time())+3
        released=run_script(tmp_path,command('release',value,epoch=epoch))
        replay=run_script(tmp_path,command('release',value,epoch=epoch))
        assert released.returncode==replay.returncode==0 and released.stdout==replay.stdout
        assert run_script(tmp_path,command('release',value,epoch=epoch+1)).returncode==4
        deadline=time.monotonic()+5
        while time.monotonic()<deadline:
            collected=run_script(tmp_path,command('collect',value))
            if collected.returncode==0: break
            time.sleep(.05)
        assert collected.returncode==0
        assert collected.stdout.startswith('SEALEDv1 ') and '\nBATCHv1\t' in collected.stdout
        # Sealing makes collection readable before the supervisor's final
        # duplicate compaction finishes. Observe that independent completion;
        # collect itself must remain a read-only operation.
        compact_deadline = time.monotonic() + 2
        while True:
            duplicate_probe=subprocess.run(
                ['bash','-lc',f"find {directory} -maxdepth 1 -name '*.raw' -print -quit"],
                capture_output=True,text=True,check=True)
            if not duplicate_probe.stdout or time.monotonic() >= compact_deadline:
                break
            time.sleep(.02)
        assert duplicate_probe.stdout == ''
        assert subprocess.run(['bash','-lc',f'test -f {directory}/raw']).returncode == 0
        again=run_script(tmp_path,command('collect',value))
        assert again.stdout==collected.stdout
        sleeper=subprocess.Popen(['bash','-lc','exec setsid sleep 9.123'])
        child_pid=''
        for _ in range(20):
            probe=subprocess.run(['bash','-lc',"pgrep -n -f '^sleep 9[.]123$'"],capture_output=True,text=True)
            child_pid=probe.stdout.strip()
            if child_pid: break
            time.sleep(.05)
        assert child_pid
        child_stat=subprocess.check_output(['bash','-lc',f"cut -d' ' -f5,22 /proc/{child_pid}/stat"],text=True).split()
        child=[child_pid,child_stat[1],child_stat[0]]
        subprocess.run(['bash','-lc',f'chmod 600 {directory}/children'],check=True)
        subprocess.run(['bash','-lc',f'printf "held {child[0]} {child[1]} {child[2]}\\n" > {directory}/children'],check=True)
        assert run_script(tmp_path,command('cancel',value)).returncode==5
        subprocess.run(['bash','-lc',f'kill -KILL {child[0]}'],check=True)
        sleeper.wait(timeout=2)
        cancelled=run_script(tmp_path,command('cancel',value))
        assert cancelled.returncode==0 and run_script(tmp_path,command('cancel',value)).stdout==cancelled.stdout
    finally:
        subprocess.run(['bash','-lc',f'rm -rf -- {directory}'],check=True)

def test_cancel_requires_exact_identity_then_reports_absence(tmp_path):
    value=reservation(f'{time.time_ns():032x}'[-32:])
    directory=f'/tmp/cityverse-detached-{value["token"]}'
    try:
        assert run_script(tmp_path,command('start',value)).returncode==0
        cancelled=run_script(tmp_path,command('cancel',value))
        assert cancelled.returncode==0 and cancelled.stdout.startswith('ABSENTv2 ')
        assert run_script(tmp_path,command('status',value)).returncode==0
    finally:
        subprocess.run(['bash','-lc',f'rm -rf -- {directory}'],check=True)

def test_absent_cancel_creates_closed_tombstone(tmp_path):
    value=reservation(f'{time.time_ns():032x}'[-32:]); directory=f'/tmp/cityverse-detached-{value["token"]}'
    try:
        first=run_script(tmp_path,command('cancel',value)); second=run_script(tmp_path,command('cancel',value))
        assert first.returncode==second.returncode==0 and first.stdout==second.stdout
        assert run_script(tmp_path,command('start',value)).returncode==5
    finally:
        subprocess.run(['bash','-lc',f'rm -rf -- {directory}'],check=True)

def test_release_runs_only_selected_jobs_concurrently_and_preserves_dl(tmp_path):
    value=reservation(f'{time.time_ns():032x}'[-32:])
    value['clientChildDeadline']=value['createdMonotonic']+64
    value['serverChildDeadline']=value['createdMonotonic']+68
    value['transportDeadline']=value['createdMonotonic']+73
    selected=[dict(value['jobs'][0],key=f'u{i:02d}-{("ul","dl")[i%2]}',port=5200+i,
                   direction=('ul','dl')[i%2]) for i in range(20)]
    foreign=[dict(value['jobs'][0],key=f'u{i:02d}-{("ul","dl")[i%2]}',port=5200+i,
                  direction=('ul','dl')[i%2],uePod='cv-ue-g32-1',
                  ueUid='22222222-2222-2222-2222-222222222222') for i in range(20,40)]
    other=dict(value['roles'][0],pod='cv-ue-g32-1',podUid=foreign[0]['ueUid'],containerID='containerd://other')
    value['roles'].append(other); value['jobs']=selected+foreign
    value['manifestSha256']=hashlib.sha256(''.join(
        f'{j["key"]}\t{j["endpoint"]}\t{j["port"]}\t{j["ueIp"]}\t{j["tun"]}\t{j["direction"]}\t{j["offeredKbps"]}\t{value["profile"]}\n'
        for j in value['jobs']).encode()).hexdigest()
    directory=f'/tmp/cityverse-detached-{value["token"]}'; fake=tmp_path/'iperf3'
    fake.write_bytes(b'#!/usr/bin/env bash\nprintf "%s\\n" "$*" >> "$FAKE_LOG"\nprintf "%s " "$(cut -d" " -f1 /proc/uptime)" > "$FAKE_LOG.parent.$$"; tr "\\0" " " < /proc/$PPID/cmdline >> "$FAKE_LOG.parent.$$"; printf "\\n" >> "$FAKE_LOG.parent.$$"\nsleep .25\nprintf "{}"\n')
    mounted_fake=linux_path(fake)
    fake_bin=f'/tmp/{value["token"]}.bin'; fake_path=f'{fake_bin}/iperf3'
    log=f'/tmp/{value["token"]}.iperf.log'
    subprocess.run(['bash','-lc',f'mkdir {fake_bin}'],check=True)
    subprocess.run(['bash','-lc',f'cp {mounted_fake} {fake_path}'],check=True)
    subprocess.run(['bash','-lc',f'chmod 500 {fake_path}'],check=True)
    env={'_WSL_PATH':fake_bin+':/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin','_WSL_LOG':log}
    try:
        assert run_script(tmp_path,command('start',value),env).returncode==0
        epoch=int(time.time())+3; assert run_script(tmp_path,command('release',value,epoch=epoch),env).returncode==0
        deadline=time.monotonic()+6
        while time.monotonic()<deadline:
            collected=run_script(tmp_path,command('collect',value),env)
            if collected.returncode==0: break
            time.sleep(.05)
        assert collected.returncode==0
        rows=[line.split('\t') for line in collected.stdout.splitlines()[1:]]
        assert [row[1] for row in rows]==[job['key'] for job in selected]
        assert max(float(row[2]) for row in rows)-min(float(row[2]) for row in rows) < .50
        probe=subprocess.run(['bash','-lc',f'cat {log}'],capture_output=True,text=True)
        assert probe.returncode==0, [base64.b64decode(row[5]).decode(errors='replace') for row in rows]
        calls=probe.stdout.splitlines()
        assert len(calls)==20 and sum(' -R' in f' {line}' for line in calls)==10
        assert all('--get-server-output' not in line and ' -J' in f' {line}' for line in calls)
        parents=subprocess.check_output(['bash','-lc',f'cat {log}.parent.*'],text=True).splitlines()
        assert len(parents)==20
        for line in parents:
            observed, command_line = line.split(' ', 1)
            timeout_value=int(__import__('re').search(r'--kill-after=2 ([0-9]+) iperf3',command_line)[1])
            assert timeout_value == 30
            assert timeout_value <= value['clientChildDeadline'] - float(observed)
        assert all(all(f'-p {job["port"]}' not in line for job in foreign) for line in calls)
    finally:
        subprocess.run(['bash','-lc',f'rm -rf -- {directory}'],check=True)
        subprocess.run(['bash','-lc',f'rm -rf -- {fake_bin}'],check=True)
        subprocess.run(['bash','-lc',f'rm -f -- {log}'],check=True)
        subprocess.run(['bash','-lc',f'rm -f -- {log}.parent.*'],check=True)

def test_supervisor_crash_replay_fails_closed(tmp_path):
    value=reservation(f'{time.time_ns():032x}'[-32:]); directory=f'/tmp/cityverse-detached-{value["token"]}'
    try:
        started=run_script(tmp_path,command('start',value)); assert started.returncode==0
        pgid=started.stdout.split()[5]
        subprocess.run(['bash','-lc',f'kill -KILL -- -{pgid}'],check=True)
        time.sleep(.05)
        assert run_script(tmp_path,command('status',value)).returncode==5
        assert run_script(tmp_path,command('start',value)).returncode==5
    finally:
        subprocess.run(['bash','-lc',f'rm -rf -- {directory}'],check=True)

def test_server_start_ack_requires_listener_and_rejects_release(tmp_path):
    value=reservation(f'{time.time_ns():032x}'[-32:]); client=value['roles'][0]
    server=dict(client,role='server',pod=value['jobs'][0]['receiverPod'],
                podUid=value['jobs'][0]['receiverUid'],containerID='containerd://server')
    value['roles'].append(server); value.update(selectedRole='server',selectedPodUid=server['podUid'])
    value['serverChildDeadline']=value['createdMonotonic']+48
    value['transportDeadline']=value['createdMonotonic']+52
    directory=f'/tmp/cityverse-detached-{value["token"]}'; fake_bin=f'/tmp/{value["token"]}.bin'
    log=f'/tmp/{value["token"]}.server-parent.log'
    fake=tmp_path/'iperf3'; fake.write_bytes(
        b'#!/usr/bin/env bash\ntr "\\0" " " < /proc/$PPID/cmdline >> "$FAKE_LOG"; printf "\\n" >> "$FAKE_LOG"\nport=0\nwhile (($#)); do [[ $1 != -p ]] || { port=$2; shift; }; shift; done\n'
        b'exec python3 -c \'import os,socket,sys,time; s=socket.socket(); s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1); s.bind(("0.0.0.0",int(sys.argv[1]))); s.listen(); gate=os.environ["FAKE_GATE"];\nwhile not os.path.exists(gate): time.sleep(.02)\nprint("{}")\' "$port"\n')
    mounted=linux_path(fake)
    subprocess.run(['bash','-lc',f'mkdir {fake_bin}'],check=True)
    subprocess.run(['bash','-lc',f'cp {mounted} {fake_bin}/iperf3'],check=True)
    subprocess.run(['bash','-lc',f'chmod 500 {fake_bin}/iperf3'],check=True)
    gate=f'/tmp/{value["token"]}.server-release'
    env={'_WSL_PATH':fake_bin+':/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin','_WSL_LOG':log,'_WSL_GATE':gate}
    try:
        started=run_script(tmp_path,command('start',value),env)
        assert started.returncode==0
        status=run_script(tmp_path,command('status',value),env)
        assert status.returncode==0 and ' LISTENING ' in status.stdout
        parent=subprocess.check_output(['bash','-lc',f'cat {log}'],text=True)
        timeout_value=int(__import__('re').search(r'--kill-after=2 ([0-9]+) iperf3',parent)[1])
        assert timeout_value > value['jobs'][0]['duration']+8
        assert run_script(tmp_path,command('release',value,epoch=int(time.time())+3),env).returncode==4
        time.sleep(26.5)
        held=run_script(tmp_path,command('status',value),env)
        assert held.returncode==0 and ' LISTENING ' in held.stdout
        subprocess.run(['bash','-lc',f'touch {gate}'],check=True)
        deadline=time.monotonic()+30
        while time.monotonic()<deadline:
            collected=run_script(tmp_path,command('collect',value),env)
            if collected.returncode==0: break
            time.sleep(.1)
        assert collected.returncode==0
        row=collected.stdout.splitlines()[1].split('\t')
        assert row[1]=='u00-ul' and row[4]=='0' and base64.b64decode(row[5])==b'{}'
    finally:
        run_script(tmp_path,command('cancel',value),env)
        subprocess.run(['bash','-lc',f'rm -rf -- {directory}'],check=True)
        subprocess.run(['bash','-lc',f'rm -rf -- {fake_bin}'],check=True)
        subprocess.run(['bash','-lc',f'rm -f -- {log}'],check=True)
        subprocess.run(['bash','-lc',f'rm -f -- {gate}'],check=True)

@pytest.mark.parametrize('tuned', [False, True], ids=['v1', 'v2'])
def test_original_monotonic_deadlines_never_renew(tmp_path, tuned):
    expired=deadline_reservation(tuned, f'{time.time_ns():032x}'[-32:])
    now=float(subprocess.check_output(['bash','-lc','cut -d" " -f1 /proc/uptime'],text=True))
    expired.update(createdMonotonic=now-10,admissionDeadline=now-4,clientChildDeadline=now-3,
                   serverChildDeadline=now-2,transportDeadline=now-1)
    assert run_script(tmp_path,command('start',expired)).returncode==5
    expired_directory=f'/tmp/cityverse-detached-{expired["token"]}'
    try:
        closed=run_script(tmp_path,command('cancel',expired))
        assert closed.returncode==0 and closed.stdout.startswith('ABSENTv2 ')
        assert run_script(tmp_path,command('cancel',expired)).stdout==closed.stdout
        assert run_script(tmp_path,command('start',expired)).returncode==5
        assert_owned_processes_absent(expired_directory)
    finally:
        subprocess.run(['bash','-lc',f'rm -rf -- {expired_directory}'],check=True)

    values=[deadline_reservation(tuned, f'{time.time_ns()+i:032x}'[-32:]) for i in range(3)]
    directories=[f'/tmp/cityverse-detached-{value["token"]}' for value in values]
    try:
        for value in values:
            origin=value['createdMonotonic']
            value.update(admissionDeadline=origin+8,clientChildDeadline=origin+8,
                         serverChildDeadline=origin+8,transportDeadline=origin+8)
            assert run_script(tmp_path,command('start',value)).returncode==0
        empty=hashlib.sha256(b'').hexdigest()
        subprocess.run(['bash','-lc',f': > {directories[1]}/raw'],check=True)
        subprocess.run(['bash','-lc',f'printf "{empty} 0\\n" > {directories[1]}/seal'],check=True)
        delay=max(0,values[-1]['transportDeadline']-float(subprocess.check_output(
            ['bash','-lc','cut -d" " -f1 /proc/uptime'],text=True)))+.2
        time.sleep(delay)
        assert run_script(tmp_path,command('release',values[0],epoch=int(time.time())+3)).returncode==5
        assert run_script(tmp_path,command('collect',values[1])).returncode==5
        cancelled=run_script(tmp_path,command('cancel',values[2]))
        assert cancelled.returncode==0 and cancelled.stdout.startswith('ABSENTv2 ')
        for value, directory in zip(values, directories):
            closed = run_script(tmp_path, command('cancel', value))
            assert closed.returncode == 0 and closed.stdout.startswith('ABSENTv2 ')
            assert_owned_processes_absent(directory)
    finally:
        for directory in directories:
            subprocess.run(['bash','-lc',f'rm -rf -- {directory}'],check=True)


@pytest.mark.parametrize('tuned', [False, True], ids=['v1', 'v2'])
def test_unreleased_client_expires_without_coordinator(tmp_path, tuned):
    """An admitted client must stop at its existing deadline if release never arrives."""
    value = deadline_reservation(tuned, f'{time.time_ns():032x}'[-32:])
    directory = f'/tmp/cityverse-detached-{value["token"]}'
    try:
        assert run_script(tmp_path, command('start', value)).returncode == 0
        time.sleep(11)
        failed = subprocess.run(['bash', '-lc', f'cat {directory}/failed'],
                                capture_output=True, text=True, timeout=3)
        assert failed.returncode == 0 and failed.stdout.strip() == 'release-deadline-expired'
        assert run_script(tmp_path, command('cancel', value)).returncode == 0
        assert_owned_processes_absent(directory)
    finally:
        run_script(tmp_path, command('cancel', value))
        subprocess.run(['bash', '-lc', f'rm -rf -- {directory}'], check=True)
