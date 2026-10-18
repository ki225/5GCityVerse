"""Pure batch contract tests; none of these fabricate a live UE capability."""
import base64
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
import subprocess
import threading
import hashlib
import time
from dataclasses import asdict, replace
import pytest

from backend.onprem.traffic.protocol import (BatchTraffic, WORKER_SCRIPT, FREE_RAN_WORKER_SCRIPT,
    SHARD_WORKER_SCRIPT, FREE_RAN_SHARD_WORKER_SCRIPT,
    COMMISSIONING_PROFILE, SHARD_PROFILE, SHARD_DURATION_SECONDS, SHARD_EVIDENCE_MAX_AGE_SECONDS,
    SHARD_POST_CLEANUP_MAX_AGE_SECONDS,
    SHARD_LAUNCH_INTERVAL_MS, SHARD_LAUNCH_SLOTS, SHARD_CLIENT_CHILD_TIMEOUT_SECONDS,
    SHARD_SERVER_CHILD_TIMEOUT_SECONDS, SHARD_SERVER_READINESS_ATTEMPTS,
    SHARD_ADMISSION_TIMEOUT_SECONDS, SHARD_RELEASE_LEAD_SECONDS, BatchReleaseBarrier,
    aggregate_shards, build_jobs, build_shards, readiness_seconds, release_schedule,
    receiver_readiness_seconds, reduce_evidence, worker_command, parse_worker_output)
from backend.onprem.policy.errors import PolicyBlocked


@pytest.mark.parametrize(('child', 'transport', 'reason'), [
    (1026., 1073., 'insufficient_child_completion'),
    (1040., 999., 'no_release_dispatch_budget')])
def test_release_schedule_failure_carries_fixed_numeric_budget_without_extending_deadlines(child, transport, reason):
    with pytest.raises(PolicyBlocked) as caught:
        release_schedule(wall=2000., mono_before=1000., mono_after=1000.,
                         child_deadline=child, transport_deadline=transport, duration=18)
    assert caught.value.code == 'batch.receiver_readiness_failed'
    assert caught.value.release_budget_diagnostic == {
        'kind': 'release_budget', 'reasonCode': reason, 'observerMonotonic': 1000.,
        'childDeadline': child, 'transportDeadline': transport, 'requiredSeconds': 27.,
        'remainingSeconds': child-1000.}


def test_release_barrier_wait_expiration_carries_original_child_budget():
    barrier = BatchReleaseBarrier(2, monotonic=lambda: 1010.)
    with pytest.raises(PolicyBlocked) as caught:
        barrier.schedule(wall=2000., mono_before=1000., mono_after=1000.,
                         child_deadline=1028., transport_deadline=1073., duration=18)
    assert caught.value.release_budget_diagnostic == {
        'kind': 'release_budget', 'reasonCode': 'common_release_deadline_expired', 'observerMonotonic': 1010.,
        'childDeadline': 1028., 'transportDeadline': 1073., 'requiredSeconds': 20., 'remainingSeconds': 18.}


def test_cleanup_eight_way_fanout_is_bounded_and_drains_every_identity():
    barrier = threading.Barrier(8, timeout=5)
    lock = threading.Lock()
    observed, active, peak = [], 0, 0
    identities = {(f'pod-{i:02d}', f'uid-{i:02d}') for i in range(16)}
    token = 'a' * 32
    def execute(pod, uid, argv, timeout):
        nonlocal active, peak
        assert argv == worker_command('cancel', token) and timeout == 38
        with lock:
            active += 1
            peak = max(peak, active)
        try:
            barrier.wait()
            with lock:
                observed.append((pod, uid))
            if pod == 'pod-00':
                raise OSError('owned cleanup failure')
        finally:
            with lock:
                active -= 1
    batch = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda jobs: True)
    assert batch._cancel_all(identities, token) == [('pod-00', 'uid-00')]
    assert peak == 8 and active == 0
    assert set(observed) == identities and len(observed) == 16


def test_cleanup_fanout_still_checks_ownership_before_each_transport():
    calls = []
    identities = {(f'pod-{i}', f'uid-{i}') for i in range(8)}
    batch = BatchTraffic(execute=lambda *args: calls.append(args), fence=lambda: False,
                         native_guard=lambda jobs: True)
    assert set(batch._cancel_all(identities, 'a' * 32)) == identities
    assert calls == []


def test_cleanup_speedup_does_not_relax_final_fifteen_second_freshness():
    jobs = build_jobs([binding()])
    records = {job.key: evidence(job) for job in jobs}
    oldest_finish = min(min(r['finishedAt'], r['receiverFinishedAt']) for r in records.values())
    with pytest.raises(PolicyBlocked):
        reduce_evidence(jobs, records, now=oldest_finish + 15)


def test_cancel_grace_is_skipped_only_for_proven_absent_groups():
    cancel = WORKER_SCRIPT.split('if [[ $role == cancel ]]; then', 1)[1].split('for dependency in', 1)[0]
    assert 'if ! group_absent "$pid"; then needs_grace=1; break; fi' in cancel
    assert 'if (( needs_grace )); then sleep 2.2; fi' in cancel
    before, after = cancel.split('if (( needs_grace )); then sleep 2.2; fi')
    assert 'kill -TERM -- "-$pid"' in before
    assert '$(start_time "$pid") == "$started"' in after
    assert 'group_absent "$pid" || exit 4' in after
    assert after.index('group_absent "$pid" || exit 4') < after.index('mkdir "$directory/closed"')


def test_receiver_listener_snapshot_checks_one_proc_table_for_100_ports(tmp_path):
    """Exercise the generated Bash scanner against a safe synthetic proc table."""
    start = WORKER_SCRIPT.index('listener_snapshot() {')
    end = WORKER_SCRIPT.index('if [[ $role == server ]] && listener_snapshot 0', start)
    function = WORKER_SCRIPT[start:end].replace('/proc/net/tcp', '"$listener_fixture"')
    ports = [f'{5200 + index:04X}' for index in range(100)]
    fixture = tmp_path / 'tcp'
    header = '  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt uid timeout inode\n'
    rows = ''.join(
        f'{index:4d}: 146116AC:{port} 00000000:0000 0A 00000000:00000000 00:00000000 00000000 0 0 {1000 + index}\n'
        for index, port in enumerate(ports)
    )
    fixture.write_bytes((header + rows).encode('ascii'))
    runner = tmp_path / 'listener-snapshot.sh'
    runner.write_bytes(('#!/usr/bin/env bash\n' + function +
                        '\nlistener_ports=$1\nlistener_fixture=$2\nlistener_snapshot 1\n').encode('ascii'))
    def wsl_path(path):
        value = path.as_posix()
        return f'/mnt/{value[0].lower()}{value[2:]}' if value[1:3] == ':/' else value
    fixture_arg = wsl_path(fixture)
    complete = subprocess.run(['bash', wsl_path(runner), ','.join(ports), fixture_arg],
                              check=False, capture_output=True, text=True)
    assert complete.returncode == 0, complete.stderr
    fixture.write_bytes((header + rows.rsplit('\n', 2)[0] + '\n').encode('ascii'))
    incomplete = subprocess.run(['bash', wsl_path(runner), ','.join(ports), fixture_arg],
                                check=False, capture_output=True, text=True)
    assert incomplete.returncode == 1
    readiness = WORKER_SCRIPT.split('if [[ $role == server ]]; then', 2)[-1].split(
        "printf 'ready\\n'", 1)[0]
    assert readiness.count('listener_snapshot 1') == 1
    assert '/proc/net/tcp' not in readiness
    launch = WORKER_SCRIPT[start:WORKER_SCRIPT.index("printf 'ready\\n'", start)]
    assert launch.count('/proc/net/tcp') == 1
    assert launch.count('listener_snapshot 0') == 1
    assert 'for ((attempt=0;attempt<50;attempt++)); do' in WORKER_SCRIPT
    assert SHARD_SERVER_READINESS_ATTEMPTS == 100
    assert 'for ((attempt=0;attempt<100;attempt++)); do' in SHARD_WORKER_SCRIPT
    # Worst case at 100 flows: 100 prechecks + 50*100 readiness scans became
    # one precheck + 50 snapshots, while each snapshot still checks all ports.
    assert (100 + 50 * 100, 1 + 50) == (5100, 51)


@pytest.mark.parametrize('count,seconds', [(1, 8), (50, 8), (75, 9), (100, 10)])
def test_readiness_budget_is_count_aware_and_bounded(count, seconds):
    assert readiness_seconds({('pod', 'uid'): (None,) * count}) == seconds


@pytest.mark.parametrize('count', [0, 101])
def test_readiness_budget_rejects_impossible_worker_groups(count):
    with pytest.raises(PolicyBlocked):
        readiness_seconds({('pod', 'uid'): (None,) * count})


def test_balanced_shards_reallocate_fixed_preparation_budget_to_shared_n6():
    twenty_flows = {('n6', 'uid'): (None,) * 20}
    assert readiness_seconds(twenty_flows) == 8
    assert receiver_readiness_seconds(twenty_flows, SHARD_PROFILE) == 10
    assert receiver_readiness_seconds(twenty_flows, 'legacy-bidir-udp-5s-v1') == 8
    # Sequential receiver/client readiness now has its full bounded allowance.
    assert receiver_readiness_seconds(twenty_flows, SHARD_PROFILE) + readiness_seconds(
        {('ue', 'uid'): (None,) * 10}) == 18
    assert SHARD_ADMISSION_TIMEOUT_SECONDS == 47


def binding(index=0):
    return dict(slice='embb', ip=f'10.101.0.{index+1}', supi=f'imsi-{208930100000001+index}',
                generation=18, pod='cv-ue-g18-0', podUid='00000000-0000-0000-0000-000000000001',
                receiverPod='n6-embb-abcde-abcde', receiverUid='00000000-0000-0000-0000-000000000002',
                tun=f'uesimtun{index}',sessionId='1',pfcpSeid=str(index+1),
                smContextRef=f'urn:uuid:00000000-0000-0000-0000-{index+1:012d}',
                dnn='internet',sst=1,sd='000001',upf='upf-embb',
                upfEpoch='00000000-0000-0000-0000-000000000001:net:[4026532325]:6:00000000-0000-0000-0000-000000000002')


def test_free_ran_ue_tun_is_an_exact_supported_worker_interface():
    fru = {**binding(), 'tun': 'ueTun0'}
    jobs = build_jobs([fru])
    assert len(jobs) == 2 and all(job.tun == 'ueTun0' for job in jobs)
    assert '^uesimtun[0-9]+$' in WORKER_SCRIPT
    assert '^ueTun[0-9]+$' in FREE_RAN_WORKER_SCRIPT
    assert worker_command('client', 'a' * 32, jobs[:1])[2] == FREE_RAN_WORKER_SCRIPT
    assert worker_command('client', 'a' * 32, build_jobs([binding()])[:1])[2] == WORKER_SCRIPT
    with pytest.raises(PolicyBlocked):
        build_jobs([{**fru, 'tun': 'eth0'}])


def test_shard_profile_uses_separate_fixed_script_for_run_cancel_and_recovery():
    jobs = build_jobs([{**binding(), 'tun': 'ueTun0'}], profile=SHARD_PROFILE)
    assert worker_command('client', 'a'*32, jobs, profile=SHARD_PROFILE)[2] == FREE_RAN_SHARD_WORKER_SCRIPT
    assert worker_command('cancel', 'a'*32, profile=SHARD_PROFILE)[2] == SHARD_WORKER_SCRIPT
    assert '[[ $profile == round-500-bidir18s-v4 && -z $extra ]] || exit 7' in SHARD_WORKER_SCRIPT
    assert '[[ $profile == round-500-bidir18s-v4 && -z $extra ]] || exit 7' in FREE_RAN_SHARD_WORKER_SCRIPT
    assert '^52[0-9][0-9]$' in WORKER_SCRIPT
    # The common retained-audit parser recognizes the shard closure schema,
    # while only the derived shard worker accepts it for execution.
    assert WORKER_SCRIPT.count('round-500-bidir17s-v3') == 1
    assert WORKER_SCRIPT.count('round-500-bidir18s-v4') == 0
    assert SHARD_WORKER_SCRIPT.count('round-500-bidir18s-v4') == 2
    assert '^(5[2-9]|6[01])[0-9][0-9]$' in SHARD_WORKER_SCRIPT
    assert '^ueTun[0-9]+$' in FREE_RAN_SHARD_WORKER_SCRIPT
    assert "[[ $1 == AUDITSHARDv1 ]] && printf '32768\\n' || printf '8192\\n'" in SHARD_WORKER_SCRIPT
    assert 'resume_pending_audit' in SHARD_WORKER_SCRIPT
    assert 'group_absent "$second"' in SHARD_WORKER_SCRIPT
    assert "[[ $mode == \"$EUID:600:1\" || $mode == \"$EUID:400:1\" ]]" in SHARD_WORKER_SCRIPT
    calls = []
    batch = BatchTraffic(execute=lambda pod, uid, argv, timeout: calls.append(argv) or '',
                         fence=lambda: True, native_guard=lambda _: False)
    rows = [{**binding(), 'tun': 'ueTun0'}]
    jobs = build_jobs(rows, aggregate_kbps=10, offered_by_supi={rows[0]['supi']: 10},
                      profile=SHARD_PROFILE)
    batch.recover(rows, token='a'*32, profile=SHARD_PROFILE, jobs=jobs)
    assert len(calls) == 2 and all(argv[2] == SHARD_WORKER_SCRIPT for argv in calls)


def test_shard_recovery_uses_exact_second_shard_manifest_identities():
    rows = [{**binding(), 'tun': 'ueTun0'}]
    rates = {rows[0]['supi']: 10}
    jobs = build_jobs(rows, aggregate_kbps=10, offered_by_supi=rates,
                      profile=SHARD_PROFILE, shard_index=1)
    calls = []
    batch = BatchTraffic(execute=lambda *args: calls.append(args) or '',
                         fence=lambda: True, native_guard=lambda _: False)
    result = batch.recover(rows, token='c' * 32, profile=SHARD_PROFILE,
                           jobs=[asdict(job) for job in jobs])
    assert result['cleanupVerified'] is True
    assert {(call[0], call[1]) for call in calls} == {
        (jobs[0].ue_pod, jobs[0].ue_uid),
        (jobs[0].receiver_pod, jobs[0].receiver_uid),
    }
    assert all(call[2] == worker_command('cancel', 'c' * 32, profile=SHARD_PROFILE)
               for call in calls)


def test_shard_recovery_rejects_missing_or_changed_durable_manifest():
    rows = [{**binding(), 'tun': 'ueTun0'}]
    rates = {rows[0]['supi']: 10}
    jobs = list(build_jobs(rows, aggregate_kbps=10, offered_by_supi=rates,
                           profile=SHARD_PROFILE, shard_index=1))
    batch = BatchTraffic(execute=lambda *args: '', fence=lambda: True,
                         native_guard=lambda _: False)
    with pytest.raises(PolicyBlocked, match='exact durable job manifest'):
        batch.recover(rows, token='d' * 32, profile=SHARD_PROFILE)
    changed = [asdict(job) for job in jobs]
    changed[0]['receiver_uid'] = '11111111-1111-1111-1111-111111111111'
    with pytest.raises(PolicyBlocked, match='manifest changed'):
        batch.recover(rows, token='d' * 32, profile=SHARD_PROFILE, jobs=changed)


@pytest.mark.parametrize('profile,jobs', [
    (COMMISSIONING_PROFILE,
     build_jobs([binding(), binding(1)], aggregate_kbps=8000, profile=COMMISSIONING_PROFILE)),
    (SHARD_PROFILE, build_jobs([{**binding(), 'tun': 'ueTun0'}], profile=SHARD_PROFILE)),
])
def test_actual_profile_worker_creates_retained_audit_marker(profile, jobs, tmp_path):
    """Run generated Bash through manifest validation and the real marker branch."""
    token = f'{time.time_ns():032x}'[-32:]
    command = worker_command('client', token, jobs, profile=profile)
    dependency_gate = 'for dependency in awk base64 date iperf3 setsid timeout wc sleep mv flock; do'
    assert command[2].count(dependency_gate) == 1
    command[2] = command[2].replace(dependency_gate, 'iperf3() { :; }\n' + dependency_gate)
    marker_duration = 18 if profile == SHARD_PROFILE else 17
    marker_branch = f'''if [[ ${{durations[0]}} == 10 || ${{durations[0]}} == {marker_duration} ]]; then
  printf 'v2\\n' > "$directory/audit-v2"
fi'''
    assert command[2].count(marker_branch) == 1
    probe = marker_branch + '''
[[ -f $directory/audit-v2 && $(< "$directory/audit-v2") == v2 ]] || exit 91
trap - EXIT; rm -rf -- "$directory"; printf 'AUDIT_MARKER_READY\\n'; exit 0'''
    command[2] = command[2].replace(marker_branch, probe)
    runner = tmp_path / 'generated-worker.sh'
    runner.write_bytes(command[2].encode())
    value = runner.as_posix()
    runner_arg = f'/mnt/{value[0].lower()}{value[2:]}' if value[1:3] == ':/' else value
    result = subprocess.run(['bash', runner_arg, *command[4:]], capture_output=True, text=True, timeout=8)
    assert result.returncode == 0 and result.stdout == 'AUDIT_MARKER_READY\n'


def test_shard_launch_stagger_is_fixed_bounded_and_does_not_change_other_scripts():
    assert SHARD_LAUNCH_INTERVAL_MS == 35 and SHARD_LAUNCH_SLOTS == 20
    assert 'launch_slot=$((ue_index * 2 + direction_slot))' in SHARD_WORKER_SCRIPT
    assert 'launch_slot=' not in WORKER_SCRIPT and 'launch_slot=' not in FREE_RAN_WORKER_SCRIPT
    assert WORKER_SCRIPT.count('timeout --signal=TERM --kill-after=2 30 bash -c') == 1
    assert FREE_RAN_WORKER_SCRIPT.count('timeout --signal=TERM --kill-after=2 30 bash -c') == 1
    shard_timeout = '''child_timeout=40
  [[ $role != server ]] || child_timeout=48
  setsid timeout --signal=TERM --kill-after=2 "$child_timeout" bash -c'''
    assert SHARD_WORKER_SCRIPT.count(shard_timeout) == 1
    assert FREE_RAN_SHARD_WORKER_SCRIPT.count(shard_timeout) == 1
    # The server starts before both readiness phases and the common release.
    # Keep its fixed lifetime beyond the 46-second child admission deadline,
    # while both child roles remain inside the unchanged 52-second transport cap.
    assert SHARD_CLIENT_CHILD_TIMEOUT_SECONDS == 40
    assert SHARD_DURATION_SECONDS == 18
    assert SHARD_DURATION_SECONDS + 2 < SHARD_ADMISSION_TIMEOUT_SECONDS < SHARD_SERVER_CHILD_TIMEOUT_SECONDS < 52
    assert SHARD_DURATION_SECONDS < SHARD_EVIDENCE_MAX_AGE_SECONDS < SHARD_POST_CLEANUP_MAX_AGE_SECONDS
    assert hashlib.sha256(WORKER_SCRIPT.encode()).hexdigest() == '2e7b3032d129cc25408a53bfb98c8354ef6cbbc7d7c18918ef7c92298abbf277'
    assert hashlib.sha256(FREE_RAN_WORKER_SCRIPT.encode()).hexdigest() == 'a53574eec631c4981388453d2949528147335cd9fdc77f15a9f9e4c1dd33b34a'
    assert hashlib.sha256(SHARD_WORKER_SCRIPT.encode()).hexdigest() == '3d70c6730347894f8fae3c98ffefe0ef7326d363e6f27fcd302475add51f48e0'
    assert hashlib.sha256(FREE_RAN_SHARD_WORKER_SCRIPT.encode()).hexdigest() == '5bbf425355661c001fde8a053be8e798e5c2a1e635d3133555d1cce72f210fb6'
    assert (SHARD_LAUNCH_SLOTS - 1) * SHARD_LAUNCH_INTERVAL_MS == 665
    assert 'sleep "$launch_delay"' in SHARD_WORKER_SCRIPT
    assert SHARD_WORKER_SCRIPT.index('sleep "$launch_delay"') < SHARD_WORKER_SCRIPT.index(
        '[[ ! -e $directory/cancelling && ! -e $directory/closed && $SECONDS -lt 25 ]]')


def test_shard_18s_release_fits_exact_original_lifecycle_budgets():
    # The exact worst path is readiness18 + lead<8 + measurement18 + tail2
    # <46, leaving more than one second inside fixed admission47.
    assert 18 + SHARD_RELEASE_LEAD_SECONDS + SHARD_DURATION_SECONDS + 2 == 45
    assert 45 < 46 < SHARD_ADMISSION_TIMEOUT_SECONDS
    epoch, deadline = release_schedule(
        wall=100, mono_before=18, mono_after=18,
        child_deadline=SHARD_ADMISSION_TIMEOUT_SECONDS, transport_deadline=52,
        duration=SHARD_DURATION_SECONDS)
    assert (epoch, deadline) == (107, 23)
    assert deadline - 18 == 5
    with pytest.raises(PolicyBlocked, match='child completion budget'):
        release_schedule(
            wall=100, mono_before=20, mono_after=20.001,
            child_deadline=SHARD_ADMISSION_TIMEOUT_SECONDS, transport_deadline=52,
            duration=SHARD_DURATION_SECONDS)


@pytest.mark.parametrize('duration', [5, 10])
def test_legacy_release_lead_remains_six_seconds(duration):
    epoch, deadline = release_schedule(wall=100, mono_before=1, mono_after=1,
                                       child_deadline=40, transport_deadline=48,
                                       duration=duration)
    assert epoch == 106 and deadline == 5


def test_shard_cancel_can_close_complete_pre_ready_children_only_after_full_audit():
    cancel = SHARD_WORKER_SCRIPT.split('if [[ $role == cancel ]]; then', 1)[1].split(
        'for dependency in', 1)[0]
    assert '[[ -f $directory/children && -f $directory/keys ]] || exit 4' in cancel
    assert '-f $directory/ready' not in cancel
    audit = SHARD_WORKER_SCRIPT.split('retain_audit() {', 1)[1].split('if [[ $role == status ]]', 1)[0]
    assert 'for name in manifest owner children keys; do' in audit
    assert '(( count==${#audit_expected[@]} && count==$(wc -l < "$directory/keys") )) || return 4' in audit
    assert 'group_absent "$pid" || exit 4' in cancel
    assert 'ln -- "$temporary" "$directory/closure.identity"' in audit


@pytest.mark.parametrize('altered', ['none', 'token', 'boot', 'manifest', 'owner', 'child'])
def test_shard_cancel_resumes_only_exact_large_pending_closure(tmp_path, altered):
    token = 'e' * 32
    jobs = build_jobs([binding()], aggregate_kbps=10,
                      offered_by_supi={binding()['supi']: 10}, profile=SHARD_PROFILE)
    manifest = worker_command('server', token, jobs, profile=SHARD_PROFILE)[7]
    marker = 'if [[ $role == status ]]; then'
    assert SHARD_WORKER_SCRIPT.count(marker) == 1
    fixture = r'''
rm -rf -- "$directory"; mkdir -m 700 "$directory"
printf 'v2\n' > "$directory/audit-v2"
printf '%s' "$manifest" > "$directory/manifest"
printf '999991 1\n' > "$directory/owner"
printf 'u00-ul 999992 1\nu00-dl 999993 1\n' > "$directory/children"
printf 'u00-ul\nu00-dl\n' > "$directory/keys"
: > "$directory/ready"
actual=$token
actual_boot="$(< /proc/sys/kernel/random/boot_id)"; actual_manifest=$manifest
owner='OWNER 999991 1'; children=$'CHILD u00-ul 999992 1\nCHILD u00-dl 999993 1'
case "$epoch" in
  1) actual=00000000000000000000000000000000;;
  2) actual_boot=00000000-0000-0000-0000-000000000000;;
  3) actual_manifest=YWx0ZXJlZA==;;
  4) owner='OWNER bad 1';;
  5) children=$'CHILD u00-ul 999992 1\nCHILD wrong 999993 1';;
esac
{ printf 'AUDITSHARDv1 %s %s %s\n' "$actual" "$actual_boot" "$(readlink /proc/self/ns/net)"
  printf 'MANIFEST %s\n' "$actual_manifest"
  printf '%s\n%s\n' "$owner" "$children"
  for value in $(seq 100000 101000); do printf 'SOCKET %s\n' "$value"; done
} > "$directory/closure.pending"
chmod 600 "$directory/closure.pending"
if retain_audit; then code=0; else code=$?; fi
if [[ $epoch == 0 ]]; then
  [[ $code == 0 && -f $directory/closure.identity && ! -e $directory/closure.pending &&
     $(wc -c < "$directory/closure.identity") -gt 8192 && $(wc -c < "$directory/closure.identity") -le 32768 ]] || exit 91
else
  [[ $code == 4 && ! -e $directory/closure.identity && -f $directory/closure.pending ]] || exit 92
fi
rm -rf -- "$directory"; exit 0
'''
    script = SHARD_WORKER_SCRIPT.replace(marker, fixture + '\n' + marker)
    runner = tmp_path / 'pending-replay.sh'; runner.write_bytes(script.encode())
    value = runner.as_posix()
    runner_arg = f'/mnt/{value[0].lower()}{value[2:]}' if value[1:3] == ':/' else value
    modes = {'none': '0', 'token': '1', 'boot': '2', 'manifest': '3', 'owner': '4', 'child': '5'}
    result = subprocess.run(['bash', runner_arg, 'cancel', token, modes[altered], manifest],
                            env=os.environ,
                            capture_output=True, text=True, timeout=8)
    assert result.returncode == 0, (result.stdout, result.stderr)


def test_actual_bash_shard_slot_schedule_is_stable_and_caller_cannot_set_delay(tmp_path):
    keys=[f'u{index:02d}-{direction}' for index in range(10) for direction in ('ul','dl')]
    program=r'''for key; do
      [[ $key =~ ^u([0-4][0-9])-(ul|dl)$ ]] || exit 7
      ue_index=${key:2:1}
      direction_slot=0; [[ ${key##*-} != dl ]] || direction_slot=1
      launch_slot=$((ue_index * 2 + direction_slot))
      printf '%s:%s\n' "$key" "$((launch_slot * 35))"
    done'''
    runner=tmp_path/'shard-slots.sh';runner.write_bytes(('#!/usr/bin/env bash\n'+program).encode())
    value=runner.as_posix();runner_arg=f'/mnt/{value[0].lower()}{value[2:]}' if value[1:3]==':/' else value
    result=subprocess.run(['bash',runner_arg,*keys],text=True,capture_output=True)
    assert result.returncode==0
    assert [int(line.split(':')[1]) for line in result.stdout.splitlines()] == list(range(0,666,35))
    injected=subprocess.run(['bash',runner_arg,'u50-ul'],text=True,capture_output=True)
    assert injected.returncode==7 and injected.stdout==''


def test_last_shard_slot_preserves_release_deadline_tail():
    epoch,deadline=release_schedule(wall=100.1,mono_before=5,mono_after=5.01,
        child_deadline=30,transport_deadline=38,duration=10)
    latest_completion=5.01+(epoch-100.1)+10+(SHARD_LAUNCH_SLOTS-1)*SHARD_LAUNCH_INTERVAL_MS/1000
    assert deadline > 5.01  # release controls still complete before the common epoch
    assert latest_completion < 30
    assert 30-latest_completion >= 1.3


def test_shards_with_skewed_readiness_receive_one_common_release_epoch():
    barrier = BatchReleaseBarrier(5, clock=lambda: 102.3, monotonic=lambda: 7.2)
    arrivals = [
        dict(wall=100.1 + skew, mono_before=5 + skew, mono_after=5.01 + skew,
             child_deadline=47 + skew, transport_deadline=52 + skew,
             duration=SHARD_DURATION_SECONDS)
        for skew in (0, .2, .8, 1.4, 2.1)
    ]
    with ThreadPoolExecutor(max_workers=5) as pool:
        results = list(pool.map(lambda values: barrier.schedule(**values), arrivals))
    assert len(set(results)) == 1
    epoch, deadline = results[0]
    assert epoch == math.ceil(102.3) + SHARD_RELEASE_LEAD_SECONDS
    assert deadline < min(row['transport_deadline'] for row in arrivals)


def test_common_shard_release_aborts_waiters_when_one_shard_fails():
    barrier = BatchReleaseBarrier(2)
    arrival = dict(wall=time.time(), mono_before=time.monotonic(), mono_after=time.monotonic(),
                   child_deadline=time.monotonic() + 30, transport_deadline=time.monotonic() + 38,
                   duration=10)
    with ThreadPoolExecutor(max_workers=1) as pool:
        waiting = pool.submit(barrier.schedule, **arrival)
        time.sleep(.02)
        barrier.abort()
        with pytest.raises(PolicyBlocked, match='before common release'):
            waiting.result(timeout=1)


def test_actual_bash_shard_stagger_rechecks_cancel_and_timeout(tmp_path):
    body='''set -u
key=u09-dl; directory=$1; mode=$2
owner_live() { touch "$directory/launched"; }
ue_index=${key:2:1}
direction_slot=0; [[ ${key##*-} != dl ]] || direction_slot=1
launch_slot=$((ue_index * 2 + direction_slot))
printf -v launch_delay '0.%03d' "$((launch_slot * 35))"
[[ $mode != timeout ]] || SECONDS=25
sleep "$launch_delay"
[[ ! -e $directory/cancelling && ! -e $directory/closed && $SECONDS -lt 25 ]] || exit 4
owner_live || exit 4
'''
    runner=tmp_path/'stagger-guard.sh';runner.write_bytes(body.encode())
    value=runner.as_posix();runner_arg=f'/mnt/{value[0].lower()}{value[2:]}' if value[1:3]==':/' else value
    directory=tmp_path/'token';directory.mkdir()
    dvalue=directory.as_posix();directory_arg=f'/mnt/{dvalue[0].lower()}{dvalue[2:]}' if dvalue[1:3]==':/' else dvalue
    process=subprocess.Popen(['bash',runner_arg,directory_arg,'cancel'],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    threading.Event().wait(.1);(directory/'cancelling').mkdir()
    assert process.wait(timeout=2)==4 and not (directory/'launched').exists()
    (directory/'cancelling').rmdir()
    timed=subprocess.run(['bash',runner_arg,directory_arg,'timeout'],capture_output=True,timeout=2)
    assert timed.returncode==4 and not (directory/'launched').exists()


def evidence(job):
    sender = dict(sender=True, bits_per_second=job.offered_kbps*1000, seconds=5, bytes=125000, packets=100)
    receiver = dict(sender=False, bits_per_second=job.offered_kbps*1000, seconds=5, bytes=125000,
                    packets=100, lost_packets=0)
    cookie=job.key.replace('-','').ljust(36,'x')
    client = dict(start=dict(cookie=cookie,timestamp=dict(timesecs=100, timemillisecs=100000),
                             connected=[dict(local_host=job.ue_ip, remote_host=job.endpoint,
                                             remote_port=job.port)],
                             test_start=dict(protocol='UDP', reverse=int(job.direction=='dl'))), end={})
    server = dict(start=dict(cookie=cookie,connected=[dict(local_host=job.endpoint, remote_host=job.receiver_peer,
                                             local_port=job.port)]), end={})
    (client if job.direction == 'ul' else server)['end']['sum_sent'] = sender
    (server if job.direction == 'ul' else client)['end']['sum_received'] = receiver
    return dict(job=job, clientExit=0, serverExit=0, startedAt=100, finishedAt=105,
                receiverStartedAt=99, receiverFinishedAt=105.1, client=client, server=server)


def round_shard_fixture(count):
    rows = []
    for index in range(count):
        row = binding(index)
        row['ip'] = f'10.101.{index // 254}.{index % 254 + 1}'
        rows.append(row)
    rates = {row['supi']: 10 for row in rows}
    round_id = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'
    shards = build_shards(rows, round_id=round_id, generation=18,
                          aggregate_kbps=count * 10, offered_by_supi=rates)
    receipts = []
    for index, jobs in enumerate(shards):
        records = {}
        for job in jobs:
            record = evidence(job)
            record.update(startedAt=100, finishedAt=100 + SHARD_DURATION_SECONDS,
                          receiverStartedAt=99,
                          receiverFinishedAt=100.1 + SHARD_DURATION_SECONDS)
            endpoint = record['client'] if job.direction == 'dl' else record['server']
            endpoint['end']['sum_received']['seconds'] = SHARD_DURATION_SECONDS
            sender = record['server'] if job.direction == 'dl' else record['client']
            sender['end']['sum_sent']['seconds'] = SHARD_DURATION_SECONDS
            records[job.key] = record
        receipts.append(dict(roundId=round_id, generation=18, shardIndex=index,
                             token=f'{index+1:032x}', jobs=jobs, records=records))
    return shards, receipts, round_id


@pytest.mark.parametrize('count,expected_sizes', [
    (50, [10] * 5), (51, [9, 9, 9, 8, 8, 8]), (100, [10] * 10),
    (250, [25] * 10), (500, [50] * 10),
])
def test_round_shards_cover_exact_distinct_bidirectional_flows(count, expected_sizes):
    shards, receipts, round_id = round_shard_fixture(count)
    result = aggregate_shards(shards, receipts, round_id=round_id, generation=18,
                              now=101 + SHARD_DURATION_SECONDS)
    assert [len(shard) // 2 for shard in shards] == expected_sizes
    assert len(shards) <= 10
    assert all(len(shard) <= 100 for shard in shards)
    assert result['flowCount'] == 2 * count
    assert len({(s['job'].supi, s['job'].direction) for s in result['samples']}) == 2 * count
    assert len({s['job'].port for s in result['samples']}) == 2 * count
    assert result['effectiveFinishedAt'] - result['effectiveStartedAt'] == SHARD_DURATION_SECONDS
    assert all(s['job'].duration == SHARD_DURATION_SECONDS for s in result['samples'])
    manifest = base64.b64decode(worker_command('client', receipts[-1]['token'], shards[-1],
                                               profile=SHARD_PROFILE)[-1]).decode()
    assert all(line.endswith('\tround-500-bidir18s-v4') for line in manifest.splitlines())
    assert {int(line.split('\t')[2]) for line in manifest.splitlines()} == {
        job.port for job in shards[-1]}


def test_exact_two_by_fifty_100_ue_topology_uses_five_sorted_striped_shards():
    rows = []
    for index in reversed(range(100)):
        pod_index, local_index = divmod(index, 50)
        row = binding(index)
        row.update(ip=f'10.101.{index // 254}.{index % 254 + 1}',
                   pod=f'cv-ue-g18-{pod_index}',
                   podUid=f'00000000-0000-0000-0000-{pod_index + 10:012d}',
                   tun=f'uesimtun{local_index}')
        rows.append(row)
    rates = {row['supi']: 10 for row in rows}
    shards = build_shards(rows, round_id='aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
                          generation=18, aggregate_kbps=1000, offered_by_supi=rates)
    assert len(shards) == 5 and all(len(shard) == 40 for shard in shards)
    for shard_index, shard in enumerate(shards):
        client_groups = {}
        for job in shard:
            client_groups.setdefault((job.ue_pod, job.ue_uid), []).append(job)
        assert len(client_groups) == 2
        assert all(len(jobs) == 20 for jobs in client_groups.values())
        assert {job.supi for job in shard} == {
            binding(index)['supi'] for index in range(100) if index % 50 % 5 == shard_index}


def test_100_ue_five_shard_special_case_requires_exact_two_distinct_50_ue_pod_uids():
    rows = []
    for index in range(100):
        row = binding(index)
        pod_index = 0 if index < 49 else 1
        local_index = index if pod_index == 0 else index - 49
        row.update(ip=f'10.101.{index // 254}.{index % 254 + 1}', pod=f'cv-ue-g18-{pod_index}',
                   podUid=f'00000000-0000-0000-0000-{pod_index + 10:012d}', tun=f'uesimtun{local_index}')
        rows.append(row)
    rates = {row['supi']: 10 for row in rows}
    shards = build_shards(rows, round_id='aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
                          generation=18, aggregate_kbps=1000, offered_by_supi=rates)
    assert len(shards) == 10


def test_500_ue_shards_stripe_each_fixed_capacity_client_pod_into_small_workers():
    rows = []
    for index in range(500):
        pod_index, local_index = divmod(index, 50)
        row = binding(index)
        row.update(ip=f'10.101.{index // 254}.{index % 254 + 1}',
                   pod=f'cv-ue-g18-{pod_index}',
                   podUid=f'00000000-0000-0000-0000-{pod_index + 10:012d}',
                   tun=f'uesimtun{local_index}')
        rows.append(row)
    rates = {row['supi']: 10 for row in rows}
    shards = build_shards(rows, round_id='aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
                          generation=18, aggregate_kbps=5000, offered_by_supi=rates)
    assert len(shards) == 10 and all(len(shard) == 100 for shard in shards)
    for shard in shards:
        client_groups = {}
        for job in shard:
            client_groups.setdefault((job.ue_pod, job.ue_uid), []).append(job)
        assert len(client_groups) == 10
        assert all(len(jobs) == 10 for jobs in client_groups.values())


@pytest.mark.parametrize('global_overlap,accepted', [(8.0, True), (7.831, False)])
def test_round_aggregate_enforces_eight_second_global_overlap(global_overlap, accepted):
    shards, receipts, round_id = round_shard_fixture(500)
    per_shard_skew = (SHARD_DURATION_SECONDS - global_overlap) / (len(receipts) - 1)
    for index, receipt in enumerate(receipts):
        for record in receipt['records'].values():
            offset = index * per_shard_skew
            record['startedAt'] += offset
            record['finishedAt'] += offset
            record['receiverStartedAt'] += offset
            record['receiverFinishedAt'] += offset
            stamp = record['client']['start']['timestamp']
            millis = stamp['timemillisecs'] + math.ceil(offset * 1000)
            stamp.update(timesecs=int(millis // 1000), timemillisecs=int(millis))
    observed_now = 101 + SHARD_DURATION_SECONDS + (len(receipts) - 1) * per_shard_skew
    if accepted:
        result = aggregate_shards(shards, receipts, round_id=round_id, generation=18,
                                  now=observed_now)
        assert result['effectiveFinishedAt'] - result['effectiveStartedAt'] == pytest.approx(8)
    else:
        with pytest.raises(PolicyBlocked, match='eight-second common'):
            aggregate_shards(shards, receipts, round_id=round_id, generation=18,
                             now=observed_now)


@pytest.mark.parametrize('field', ['ip', 'tun', 'smContextRef', 'pfcpSeid'])
def test_round_planner_rejects_cross_shard_native_identity_reuse(field):
    rows = []
    for index in range(100):
        row = binding(index)
        row['ip'] = f'10.101.0.{index+1}'
        rows.append(row)
    rows[50][field] = rows[0][field]
    with pytest.raises(PolicyBlocked):
        build_shards(rows, round_id='aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', generation=18,
                     aggregate_kbps=1000,
                     offered_by_supi={row['supi']: 10 for row in rows})


@pytest.mark.parametrize('fault', ['missing_shard', 'missing_flow', 'duplicate_token',
                                   'cross_round', 'cross_generation', 'stale', 'duplicate_supi'])
def test_round_aggregate_rejects_incomplete_foreign_or_stale_flow(fault):
    shards, receipts, round_id = round_shard_fixture(100)
    if fault == 'missing_shard': receipts.pop()
    elif fault == 'missing_flow': receipts[1]['records'].pop(next(iter(receipts[1]['records'])))
    elif fault == 'duplicate_token': receipts[1]['token'] = receipts[0]['token']
    elif fault == 'cross_round': receipts[1]['roundId'] = 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'
    elif fault == 'cross_generation': receipts[1]['generation'] = 19
    elif fault == 'duplicate_supi':
        jobs = list(shards[1]); jobs[0] = replace(jobs[0], supi=shards[0][0].supi)
        shards = (shards[0], tuple(jobs)); receipts[1]['jobs'] = shards[1]
        receipts[1]['records'][jobs[0].key]['job'] = jobs[0]
    now = 153.1 if fault == 'stale' else 101 + SHARD_DURATION_SECONDS
    with pytest.raises(PolicyBlocked):
        aggregate_shards(shards, receipts, round_id=round_id, generation=18, now=now)


@pytest.mark.parametrize('fail_client', [False, True])
def test_eighteen_second_shard_worker_executes_or_drains_with_partial_evidence(fail_client):
    shards, receipts, _ = round_shard_fixture(100)
    jobs, raw = shards[1], receipts[1]['records']
    supis = {job.supi for job in jobs}
    rows = [binding(i) for i in range(100) if binding(i)['supi'] in supis]
    calls, checkpoints, failures = [], [], []
    def execute(pod, uid, argv, timeout):
        role = argv[4]
        calls.append((role, argv[5], argv[2]))
        if role == 'cancel': return ''
        if role in ('ready', 'client_ready'): return 'READY\n'
        if role == 'release': return 'RELEASED\n'
        if fail_client and role == 'client': raise TimeoutError('injected shard failure')
        owned = [j for j in jobs if (j.receiver_pod if role == 'server' else j.ue_pod) == pod]
        return '\n'.join(f'BATCHv1\t{j.key}\t{raw[j.key]["startedAt"] if role == "client" else raw[j.key]["receiverStartedAt"]}'
                         f'\t{raw[j.key]["finishedAt"] if role == "client" else raw[j.key]["receiverFinishedAt"]}'
                         f'\t0\t{base64.b64encode(json.dumps(raw[j.key]["client" if role == "client" else "server"]).encode()).decode()}'
                         for j in owned)
    batch = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda seen: seen == jobs,
                         clock=lambda: 101 + SHARD_DURATION_SECONDS,
                         diagnostic_reporter=lambda token, phase, records, diagnostics:
                             checkpoints.append((phase, len(records))) or True,
                         failure_reporter=lambda token, phase, code, exits:
                             failures.append((phase, code, exits)) or True)
    options = dict(token='b' * 32, reserve=lambda token, actual: actual == jobs,
                   aggregate_kbps=500, offered_by_supi={j.supi: 10 for j in jobs},
                   profile=SHARD_PROFILE, shard_index=1)
    if fail_client:
        with pytest.raises(TimeoutError, match='injected shard failure'):
            batch.sample(rows, **options)
        assert failures and checkpoints
        assert [role for role, _, _ in calls].count('cancel') == 4
    else:
        result = batch.sample(rows, **options)
        assert len(result['samples']) == len(jobs) and result['cleanupVerified'] is True
        assert not failures
    assert {token for _, token, _ in calls} == {'b' * 32}
    assert {script for _, _, script in calls} == {SHARD_WORKER_SCRIPT}


@pytest.mark.parametrize('direction', ['ul', 'dl'])
def test_actual_gen12_snat_socket_pair_and_honest_nonbatch_rejection(direction):
    from pathlib import Path
    from backend.onprem.traffic.protocol import validate_socket_pair
    data=json.loads((Path(__file__).parent/'fixtures/batch_actual_gen12_snat.json').read_text())
    actual=next(m for m in data['measurements'] if m['direction']==direction)
    job=replace(next(j for j in build_jobs([binding()],aggregate_kbps=4000) if j.direction==direction),
                ue_ip='10.101.0.2',port=5201)
    validate_socket_pair(job, actual['client'], actual['server'])
    assert actual['server']['start']['connected'][0]['remote_host']=='172.22.61.10'
    record=dict(job=job,clientExit=0,serverExit=0,**{k:actual[k] for k in ('startedAt','finishedAt','client','server')})
    # Historical sequential 10s trials are not relabeled as overlapping 5s batches.
    with pytest.raises(PolicyBlocked, match='receiver worker timestamps'):
        reduce_evidence((job,),{job.key:record},now=actual['finishedAt']+.1)


@pytest.mark.parametrize('side,field,value', [('server','remote_host','172.22.62.10'),
    ('server','remote_host','10.101.0.1'),('client','local_host','10.101.0.2'),
    ('client','remote_port',5300),('server','local_port',5300)])
def test_snat_never_weakens_original_socket_identity(side,field,value):
    job=build_jobs([binding()])[0]; record=evidence(job)
    record[side]['start']['connected'][0][field]=value
    with pytest.raises(PolicyBlocked):reduce_evidence((job,),{job.key:record},now=106)


def test_receiver_cookie_cannot_be_swapped_between_valid_socket_pairs():
    job=build_jobs([binding()])[0]; record=evidence(job)
    record['server']['start']['cookie']='a'*36
    with pytest.raises(PolicyBlocked,match='same iperf session'):
        reduce_evidence((job,),{job.key:record},now=106)


@pytest.mark.parametrize('ahead',[0,.69,1])
def test_bounded_clock_catchup_preserves_remote_timestamps(ahead):
    now=[105.1-ahead]; mono=[0.0]
    def sleep(delay):mono[0]+=delay;now[0]=105.1-ahead+mono[0]
    batch=BatchTraffic(execute=lambda *a:None,fence=lambda:True,native_guard=lambda _:True,
                       clock=lambda:now[0],monotonic=lambda:mono[0],sleep=sleep)
    job=build_jobs([binding()])[0]; record=evidence(job)
    before=json.dumps({k:v for k,v in record.items() if k!='job'},sort_keys=True)
    batch._catch_up({job.key:record})
    assert mono[0] <= 1.000000001
    assert json.dumps({k:v for k,v in record.items() if k!='job'},sort_keys=True)==before
    assert reduce_evidence((job,),{job.key:record},now=now[0])


@pytest.mark.parametrize('value',[106.100001,float('nan'),float('inf'),-1])
def test_clock_catchup_rejects_overbudget_and_invalid_values(value):
    batch=BatchTraffic(execute=lambda *a:None,fence=lambda:True,native_guard=lambda _:True,clock=lambda:105.1)
    with pytest.raises(PolicyBlocked):batch._catch_up({'x':{'finishedAt':value,'receiverFinishedAt':value}})


@pytest.mark.parametrize('mode',['frozen','backward','cancel','forward_stale'])
def test_catchup_hard_monotonic_budget_cancel_and_age(mode):
    now=[104.5];mono=[0.0];cancel=[False]
    def sleep(delay):
        mono[0]+=delay
        if mode=='backward':now[0]-=delay
        if mode=='forward_stale':now[0]=130
        if mode=='cancel':cancel[0]=True
    batch=BatchTraffic(execute=lambda *a:None,fence=lambda:True,native_guard=lambda _:True,
                       clock=lambda:now[0],monotonic=lambda:mono[0],sleep=sleep,cancelled=lambda:cancel[0])
    job=build_jobs([binding()])[0];record=evidence(job)
    if mode=='forward_stale':
        batch._catch_up({job.key:record})
        with pytest.raises(PolicyBlocked):reduce_evidence((job,),{job.key:record},now=now[0])
    else:
        with pytest.raises(PolicyBlocked):batch._catch_up({job.key:record})
    assert mono[0] <= 1.000000001


def test_fifty_unique_bidirectional_ports_bounded_integer_rates():
    jobs = build_jobs([binding(i) for i in range(50)])
    assert len(jobs) == 100
    assert len({j.port for j in jobs}) == 100
    assert {j.offered_kbps for j in jobs} == {200}
    assert sum(j.offered_kbps for j in jobs if j.direction == 'ul') == 10000


@pytest.mark.parametrize('field,value', [('ip','10.102.0.1'), ('tun','uesimtun0; touch /tmp/x'),
    ('generation',True), ('pod','cv-ue-g19-0'), ('receiverPod','n6-urllc-abc-ab'),
    ('podUid','replacement'), ('slice','unknown')])
def test_rejects_malformed_or_cross_slice_binding(field,value):
    value_binding = binding()
    value_binding[field] = value
    with pytest.raises(PolicyBlocked):
        build_jobs([value_binding])


@pytest.mark.parametrize('count',[0,51])
def test_population_bounds(count):
    with pytest.raises(PolicyBlocked):
        build_jobs([binding(i) for i in range(count)])


def test_duplicate_identity_and_rate_bounds():
    with pytest.raises(PolicyBlocked):
        build_jobs([binding(),binding()])
    for rate in (0,10001,True,1.5):
        with pytest.raises(PolicyBlocked):
            build_jobs([binding()],aggregate_kbps=rate)


def test_requires_every_real_direction_and_preserves_json():
    jobs = build_jobs([binding()])
    records = {j.key:evidence(j) for j in jobs}
    assert len(reduce_evidence(jobs,records,now=106)) == 2
    del records[jobs[0].key]
    with pytest.raises(PolicyBlocked):
        reduce_evidence(jobs,records,now=106)


def test_common_window_uses_measured_iperf_intervals_not_wrapper_tail():
    jobs = build_jobs([binding()])
    records = {job.key: evidence(job) for job in jobs}
    first, second = jobs
    records[first.key].update(startedAt=100, finishedAt=109.5,
                              receiverStartedAt=99, receiverFinishedAt=109.6)
    records[second.key].update(startedAt=100, finishedAt=110,
                               receiverStartedAt=99, receiverFinishedAt=110.1)
    records[second.key]['client']['start']['timestamp'].update(
        timesecs=104, timemillisecs=104500)
    # Wrapper starts are identical and their windows overlap for 9.5 seconds,
    # but actual iperf starts are 4.5 seconds apart, leaving 0.5 seconds.
    with pytest.raises(PolicyBlocked, match='did not overlap'):
        reduce_evidence(jobs, records, now=110.2)


def test_cpu_delayed_wrapper_tail_does_not_invalidate_real_common_traffic():
    jobs = build_jobs([binding()])
    records = {job.key: evidence(job) for job in jobs}
    for record in records.values():
        record.update(finishedAt=109.5, receiverFinishedAt=109.6)
    samples = reduce_evidence(jobs, records, now=109.7)
    assert {sample['effectiveFinishedAt'] for sample in samples} == {105}
    assert {sample['iperfStartedAt'] for sample in samples} == {100}
    assert all(sample['finishedAt'] == 109.5 for sample in samples)


@pytest.mark.parametrize('fault', ['missing', 'fraction_mismatch', 'before_wrapper', 'after_wrapper'])
def test_iperf_start_timestamp_is_mandatory_and_bound_to_wrapper(fault):
    job = build_jobs([binding()])[0]
    record = evidence(job)
    stamp = record['client']['start']['timestamp']
    if fault == 'missing':
        record['client']['start'].pop('timestamp')
    elif fault == 'fraction_mismatch':
        stamp['timesecs'] = 99
    elif fault == 'before_wrapper':
        stamp.update(timesecs=99, timemillisecs=99999)
    else:
        stamp.update(timesecs=106, timemillisecs=106000)
    with pytest.raises(PolicyBlocked, match='iperf start'):
        reduce_evidence((job,), {job.key: record}, now=106)


def test_reverse_dl_below_original_bitrate_floor_still_fails():
    job = next(j for j in build_jobs([binding()], aggregate_kbps=400) if j.direction == 'dl')
    record = evidence(job)
    record['client']['start']['test_start'].update(blksize=1200, duration=5)
    record['server']['end']['sum_sent'].update(bits_per_second=314874.48, seconds=5.030576,
                                               bytes=198000, packets=166)
    record['client']['end']['sum_received'].update(bits_per_second=318647.92, seconds=5.001131,
                                                   bytes=199200, packets=166, lost_packets=0)
    with pytest.raises(PolicyBlocked, match='offered workload'):
        reduce_evidence((job,), {job.key: record}, now=106)


def test_genuine_low_reverse_dl_bytes_still_fail_offered_load():
    job = next(j for j in build_jobs([binding()], aggregate_kbps=400) if j.direction == 'dl')
    record = evidence(job)
    record['client']['start']['test_start'].update(blksize=1200, duration=5)
    record['server']['end']['sum_sent'].update(bits_per_second=287582.55, seconds=5.107403,
                                               bytes=183600, packets=154)
    record['client']['end']['sum_received'].update(bits_per_second=293916.27, seconds=5.030004,
                                                   bytes=184800, packets=154, lost_packets=0)
    with pytest.raises(PolicyBlocked, match='offered workload'):
        reduce_evidence((job,), {job.key: record}, now=106)


@pytest.mark.parametrize('mutation', ['failed','stale','future','nonoverlap','wrongport','badload','nan'])
def test_any_failed_inconsistent_or_stale_sample_invalidates_batch(mutation):
    jobs = build_jobs([binding()])
    records = {j.key:evidence(j) for j in jobs}
    record = records[jobs[0].key]
    now = 106
    if mutation == 'failed': record['serverExit'] = 1
    elif mutation == 'stale': now = 120
    elif mutation == 'future': record['startedAt'],record['finishedAt'] = 110,115
    elif mutation == 'nonoverlap': record['startedAt'],record['finishedAt'] = 98,103
    elif mutation == 'wrongport': record['client']['start']['connected'][0]['remote_port'] += 1
    elif mutation == 'badload': record['client']['end']['sum_sent']['bits_per_second'] *= 2
    elif mutation == 'nan': record['finishedAt'] = float('nan')
    with pytest.raises(PolicyBlocked):
        reduce_evidence(jobs,records,now=now)


def test_heterogeneous_comparison_profile_fits_budget_without_starvation():
    bindings = [binding(i) for i in range(50)]
    rates = {b['supi']:40 for b in bindings}
    rates[bindings[0]['supi']] = rates[bindings[1]['supi']] = 4000
    jobs = build_jobs(bindings,offered_by_supi=rates)
    assert sum(j.offered_kbps for j in jobs if j.direction=='ul') == 9920
    assert jobs[0].offered_kbps == 4000
    rates[bindings[2]['supi']] = 5000
    with pytest.raises(PolicyBlocked): build_jobs(bindings,offered_by_supi=rates)


def test_worker_output_requires_exact_complete_unique_records():
    encoded = base64.b64encode(b'{}').decode()
    line = f'BATCHv1\tu00-ul\t100\t105\t0\t{encoded}'
    assert parse_worker_output(line,{'u00-ul'})['u00-ul']['exit'] == 0
    for value in (line+'\n'+line, line.replace('u00-ul','foreign'), 'garbage'):
        with pytest.raises(PolicyBlocked): parse_worker_output(value,{'u00-ul'})


def test_worker_token_and_command_mode_cannot_be_shell_input():
    jobs = build_jobs([binding()])
    for token in ('../escape', 'a'*32+';x', ''):
        with pytest.raises(PolicyBlocked): worker_command('client',token,jobs)
    with pytest.raises(PolicyBlocked): worker_command('eval','a'*32,jobs)
    args = worker_command('client','a'*32,jobs,epoch=105)
    assert args[:2] == ['bash','-c'] and args[-3:-1] == ['a'*32,'105']


def test_coordinator_uses_group_execs_fences_and_exact_cleanup():
    bindings = [binding(i) for i in range(2)]
    jobs = build_jobs(bindings)
    calls, fences = [], []
    def execute(pod,uid,args,timeout):
        role = args[4]
        calls.append((pod,uid,role))
        if role in ('ready', 'client_ready'): return 'READY\n'
        if role == 'release': return 'RELEASED\n'
        if role == 'cancel': return ''
        lines = []
        for job in jobs:
            record = evidence(job)
            report = record['client' if role=='client' else 'server']
            encoded = base64.b64encode(json.dumps(report).encode()).decode()
            lines.append(f'BATCHv1\t{job.key}\t100\t105\t0\t{encoded}')
        return '\n'.join(lines)
    def fence():
        fences.append(True)
        return True
    result = BatchTraffic(execute=execute,fence=fence,native_guard=lambda _:True,clock=lambda:106).sample(
        bindings,token='a'*32,reserve=lambda *_:True)
    assert len(result['samples']) == 4 and result['cleanupVerified'] is True
    assert result['observedAt'] == 105
    assert [c[2] for c in calls].count('client') == 1
    assert [c[2] for c in calls].count('server') == 1
    assert [c[2] for c in calls].count('cancel') == 4
    assert len(fences) >= len(calls)


def test_release_transport_budget_uses_child_absolute_deadline_slack():
    jobs = build_jobs([binding()])
    mono, release_timeouts = [100.0], []
    def execute(pod, uid, args, timeout):
        role = args[4]
        if role in ('ready', 'client_ready'): return 'READY\n'
        if role == 'release':
            release_timeouts.append(timeout)
            assert timeout > 3.5
            return 'RELEASED\n'
        if role == 'cancel': return ''
        lines = []
        for job in jobs:
            record = evidence(job)
            report = record['client' if role == 'client' else 'server']
            encoded = base64.b64encode(json.dumps(report).encode()).decode()
            lines.append(f'BATCHv1\t{job.key}\t100\t105\t0\t{encoded}')
        return '\n'.join(lines)
    worker = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda _: True,
                          clock=lambda: 106, monotonic=lambda: mono[0])
    result = worker.sample([binding()], token='a'*32, reserve=lambda *_: True)
    assert result['cleanupVerified'] is True
    assert release_timeouts and 3.5 < max(release_timeouts) < 4.1


def test_worker_release_requires_epoch_lead_without_extending_child_lifetime():
    assert 'epoch >= now + 2' in WORKER_SCRIPT
    assert 'timeout --signal=TERM --kill-after=2 30 bash' in WORKER_SCRIPT


def test_release_not_dispatched_after_child_budget_expires(monkeypatch):
    from types import SimpleNamespace
    import time as real_time
    import backend.onprem.traffic.protocol as module
    calls, mono = [], [100.0]
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: mono[0], time=real_time.time,
                                                        sleep=real_time.sleep))
    def execute(pod, uid, args, timeout):
        role = args[4]
        calls.append(role)
        if role == 'ready': return 'READY\n'
        if role == 'client_ready': return 'READY\n'
        if role == 'cancel': return ''
        if role == 'release': pytest.fail('release must not dispatch after child budget')
        return ''
    def clock():
        mono[0] = 118.0
        return 106
    failures = []
    worker = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda _: True,
                          failure_reporter=lambda token, phase, code, exits: failures.append((phase, code, exits)) or True,
                          clock=clock)
    with pytest.raises(PolicyBlocked):
        worker.sample([binding()], token='a'*32, reserve=lambda *_: True)
    assert 'release' not in calls
    assert failures[-1][0] == 'client_measurement'
    assert failures[-1][1] == 'batch.receiver_readiness_failed'


def test_failed_release_is_not_reported_as_success():
    calls = []
    def execute(pod, uid, args, timeout):
        role = args[4]
        calls.append(role)
        if role in ('ready', 'client_ready'): return 'READY\n'
        if role == 'release': return 'PENDING\n'
        if role == 'cancel': return ''
        return ''
    worker = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda _: True,
                          clock=lambda: 106)
    with pytest.raises(PolicyBlocked, match='release'):
        worker.sample([binding()], token='a'*32, reserve=lambda *_: True)
    assert 'release' in calls


def test_fence_rejection_starts_no_worker():
    calls = []
    worker = BatchTraffic(execute=lambda *a:calls.append(a),fence=lambda:False,native_guard=lambda _:True)
    with pytest.raises(PolicyBlocked): worker.sample([binding()],token='a'*32,reserve=lambda *_:True)
    assert not calls


@pytest.mark.parametrize('role', ['ready', 'client_ready'])
def test_four_readiness_probes_share_one_parallel_budget(monkeypatch, role):
    from concurrent.futures import Future
    from threading import Barrier, Lock
    from types import SimpleNamespace
    import backend.onprem.traffic.protocol as module
    mono, seen = [100.0], []
    lock = Lock()
    # Four 2.1s probes would consume 8.4s serially. A synchronized fixture
    # proves they all enter concurrently, consuming one 2.1s virtual wave.
    barrier = Barrier(4, action=lambda: mono.__setitem__(0, 102.1), timeout=2)
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: mono[0]))
    groups = {(f'n6-{i}', f'uid-{i}'): [i] for i in range(4)}
    workers = {identity: Future() for identity in groups}
    def run(identity, actual_role, group, *, deadline):
        with lock: seen.append((identity, actual_role, group, deadline))
        barrier.wait()
        return 'READY'
    batch = BatchTraffic(execute=lambda *_: None, fence=lambda: True, native_guard=lambda _: True)
    batch._wait_ready(groups, workers, run, role, 108)
    assert len(seen) == 4 and mono[0] == 102.1
    assert all(row[3] == 108 and row[1] == role for row in seen)
    assert all(row[2] == (groups[row[0]] if role == 'client_ready' else ()) for row in seen)


@pytest.mark.parametrize('role', ['client', 'server'])
def test_worker_wait_error_keeps_exact_owner_and_original_error_without_secret(monkeypatch, role):
    from types import SimpleNamespace
    import backend.onprem.traffic.protocol as module
    mono = [100.0]
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: mono[0]))
    original = TimeoutError('SECRET remote command output')
    original.transport_diagnostic = {'existing': 'preserved'}
    class Pending:
        def result(self, *, timeout):
            assert timeout == 3.0
            mono[0] = 103.0
            raise original
    with pytest.raises(TimeoutError) as caught:
        BatchTraffic._worker_output(Pending(), ('pod', 'uid'), role, {'u0-ul', 'u0-dl'}, 103.0)
    assert caught.value is original
    assert original.transport_diagnostic == {'existing': 'preserved'}
    assert original.worker_diagnostic == {
        'kind': 'worker_result', 'role': role, 'pod': 'pod', 'podUid': 'uid',
        'jobKeys': ['u0-dl', 'u0-ul'], 'substage': 'wait', 'errorCategory': 'timeout',
        'elapsedSeconds': 3.0, 'budgetSeconds': 3.0,
    }
    assert 'SECRET' not in json.dumps(original.worker_diagnostic)


def test_worker_parse_error_is_not_misreported_as_wait_timeout():
    from concurrent.futures import Future
    import time
    future = Future()
    future.set_result('SECRET malformed worker output')
    with pytest.raises(PolicyBlocked) as caught:
        BatchTraffic._worker_output(future, ('pod', 'uid'), 'client', {'u0-ul'}, time.monotonic()+2)
    diagnostic = caught.value.worker_diagnostic
    assert diagnostic['substage'] == 'parse'
    assert diagnostic['errorCategory'] == 'blocked'
    assert 'SECRET' not in json.dumps(diagnostic)


def test_worker_diagnostic_is_reported_before_both_cleanup_sweeps():
    original = TimeoutError('SECRET')
    calls, failures = [], []
    def execute(pod, uid, args, timeout):
        role = args[4]
        calls.append(role)
        if role in ('ready', 'client_ready'): return 'READY'
        if role == 'release': return 'RELEASED'
        if role == 'client': raise original
        return ''
    def failure(token, phase, code, exits):
        assert 'cancel' not in calls
        failures.append((phase, code, exits))
        return True
    batch = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda _: True,
                         failure_reporter=failure, clock=lambda: 106)
    with pytest.raises(TimeoutError):
        batch.sample([binding()], token='a'*32, reserve=lambda *_: True)
    assert calls.count('cancel') == 4
    assert failures[0][:2] == ('client_measurement', 'batch.worker_failed')
    assert failures[0][2][0]['errorCategory'] == 'timeout'


def test_readiness_rejects_late_ready_even_if_transport_ignores_deadline(monkeypatch):
    from concurrent.futures import Future
    from types import SimpleNamespace
    import backend.onprem.traffic.protocol as module
    mono = [100.0]
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: mono[0]))
    def run(*_, **kwargs):
        assert kwargs['deadline'] == 108
        mono[0] = 108
        return 'READY'
    batch = BatchTraffic(execute=lambda *_: None, fence=lambda: True, native_guard=lambda _: True)
    with pytest.raises(PolicyBlocked, match='expired|deadline'):
        batch._wait_ready({('pod', 'uid'): []}, {('pod', 'uid'): Future()}, run, 'ready', 108)


def test_cancelled_readiness_does_not_dispatch():
    from concurrent.futures import Future
    import time
    calls = []
    batch = BatchTraffic(execute=lambda *_: None, fence=lambda: True, native_guard=lambda _: True,
                         cancelled=lambda: True)
    with pytest.raises(PolicyBlocked, match='cancelled'):
        batch._wait_ready({('pod', 'uid'): []}, {('pod', 'uid'): Future()},
                          lambda *a, **k: calls.append(a), 'ready', time.monotonic()+8)
    assert calls == []


def test_readiness_persists_completed_worker_error_category_without_message():
    from concurrent.futures import Future
    import time
    worker = Future()
    worker.set_exception(RuntimeError('SECRET remote worker failure'))
    identity = ('pod', 'uid')
    batch = BatchTraffic(execute=lambda *_: None, fence=lambda: True, native_guard=lambda _: True)
    with pytest.raises(PolicyBlocked, match='failed before readiness') as caught:
        batch._wait_ready({identity: [type('Job', (), {'key': 'u00-ul'})()]},
                          {identity: worker}, lambda *_a, **_k: 'PENDING',
                          'ready', time.monotonic()+2)
    assert caught.value.code == 'batch.receiver_readiness_failed'
    assert caught.value.worker_diagnostic['role'] == 'server'
    assert caught.value.worker_diagnostic['errorCategory'] == 'other'
    assert caught.value.worker_diagnostic['substage'] == 'wait'
    assert 'SECRET' not in json.dumps(caught.value.worker_diagnostic)


def test_pending_readiness_uses_fixed_deadline_without_worker_diagnostic(monkeypatch):
    from concurrent.futures import Future
    from types import SimpleNamespace
    import backend.onprem.traffic.protocol as module
    mono = [100.0]
    monkeypatch.setattr(module, 'time', SimpleNamespace(
        monotonic=lambda: mono[0], sleep=lambda delay: mono.__setitem__(0, mono[0] + delay)))
    identity = ('pod', 'uid')
    batch = BatchTraffic(execute=lambda *_: None, fence=lambda: True, native_guard=lambda _: True,
                         sleep=lambda delay: mono.__setitem__(0, mono[0] + delay))
    with pytest.raises(PolicyBlocked, match='deadline') as caught:
        batch._wait_ready({identity: []}, {identity: Future()},
                          lambda *_a, **_k: 'PENDING', 'ready', 100.2)
    assert caught.value.code == 'batch.receiver_readiness_failed'
    assert not hasattr(caught.value, 'worker_diagnostic')
    assert mono[0] >= 100.2


def test_readiness_failure_still_runs_both_exact_cleanup_sweeps():
    calls = []
    def execute(pod, uid, args, timeout):
        calls.append((pod, uid, args[4], args[5]))
        if args[4] == 'ready': raise PolicyBlocked('readiness identity changed')
        return ''
    batch = BatchTraffic(execute=execute, fence=lambda: True, native_guard=lambda _: True)
    with pytest.raises(PolicyBlocked, match='identity changed'):
        batch.sample([binding()], token='a'*32, reserve=lambda *_: True)
    assert len([c for c in calls if c[2] == 'cancel']) == 4
    assert not any(c[2] in ('client', 'release') for c in calls)
    assert all(c[3] == 'a'*32 for c in calls)


@pytest.mark.parametrize('start,finish', [(None,105),(99,None),(float('nan'),105),(99,float('nan')),(80,85),(106,111)])
def test_missing_stale_or_invalid_server_timestamps_fail(start,finish):
    jobs = build_jobs([binding()])
    records = {j.key:evidence(j) for j in jobs}
    records[jobs[0].key].update(receiverStartedAt=start,receiverFinishedAt=finish)
    with pytest.raises(PolicyBlocked): reduce_evidence(jobs,records,now=106)


def test_shard_receiver_wrapper_tail_is_bounded_without_extending_iperf_window():
    shards, receipts, _ = round_shard_fixture(50)
    jobs = shards[0]
    records = receipts[0]['records']
    first = records[jobs[0].key]
    original_finish = first['receiverFinishedAt']
    first['receiverStartedAt'] = original_finish - 47.9
    samples = reduce_evidence(jobs, records, now=119, maximum_age=25, profile=SHARD_PROFILE)
    assert len(samples) == len(jobs)
    assert samples[0]['effectiveFinishedAt'] <= original_finish
    first['receiverStartedAt'] = original_finish - 48.001
    with pytest.raises(PolicyBlocked, match='Receiver window is stale'):
        reduce_evidence(jobs, records, now=119, maximum_age=25, profile=SHARD_PROFILE)


def test_shard_post_cleanup_age_allows_bounded_cleanup_only_after_fresh_initial_reduce():
    shards, receipts, round_id = round_shard_fixture(50)
    with pytest.raises(PolicyBlocked, match='stale batch window'):
        reduce_evidence(shards[0], receipts[0]['records'], now=145,
                        maximum_age=SHARD_EVIDENCE_MAX_AGE_SECONDS, profile=SHARD_PROFILE)
    published = aggregate_shards(shards, receipts, round_id=round_id,
                                 generation=18, now=145)
    assert published['flowCount'] == 100
    with pytest.raises(PolicyBlocked):
        aggregate_shards(shards, receipts, round_id=round_id, generation=18, now=153)


def test_durable_reservation_precedes_every_remote_operation():
    calls=[]
    worker=BatchTraffic(execute=lambda *a:calls.append(a),fence=lambda:True,native_guard=lambda _:True)
    with pytest.raises(PolicyBlocked): worker.sample([binding()],token='a'*32,reserve=lambda *_:False)
    assert not calls


def test_recovery_only_cancels_exact_journaled_token_and_identities():
    calls=[]
    worker=BatchTraffic(execute=lambda *a:calls.append(a),fence=lambda:True,native_guard=lambda _:False)
    assert worker.recover([binding()],token='b'*32)['cleanupVerified']
    assert len(calls)==2
    assert all(call[2][4:6]==['cancel','b'*32] for call in calls)


def test_plan_rejects_pod_uid_epoch_conflict_and_duplicate_tun():
    first,second=binding(),binding(1)
    second['podUid']='00000000-0000-0000-0000-000000000003'
    with pytest.raises(PolicyBlocked): build_jobs([first,second])
    second=binding(1)
    second['tun']=first['tun']
    with pytest.raises(PolicyBlocked): build_jobs([first,second])


@pytest.mark.parametrize('field,value', [('sessionId','0'),('sessionId',1),('sessionId','256'),
    ('pfcpSeid','0'),('pfcpSeid',str(2**64)),('smContextRef','short-ref'),
    ('dnn','other'),('sst',2),('sd','000004'),('upf','upf-urllc'),('upfEpoch','unverified')])
def test_native_pdu_identity_is_mandatory(field,value):
    item=binding();item[field]=value
    with pytest.raises(PolicyBlocked): build_jobs([item])


def test_same_ip_tun_reconnect_cannot_replace_expected_pdu_identity():
    jobs=build_jobs([binding()]);records={j.key:evidence(j) for j in jobs}
    records[jobs[0].key]['job']=replace(jobs[0],session_id='99')
    with pytest.raises(PolicyBlocked): reduce_evidence(jobs,records,now=106)


def test_same_nas_session_and_ip_cannot_hide_changed_pfcp_seid():
    jobs=build_jobs([binding()]);records={j.key:evidence(j) for j in jobs}
    records[jobs[0].key]['job']=replace(jobs[0],pfcp_seid='99')
    with pytest.raises(PolicyBlocked): reduce_evidence(jobs,records,now=106)


def test_actual_pilot34_serialized_epoch_is_preserved_exactly():
    # Actual failed pilot public snapshot, not an invented normalized netns ABI.
    item=binding()
    item.update(ip='10.101.0.4',podUid='346a0a75-7ae1-478d-bc1d-1da220a85bdc',
                sessionId='1',pfcpSeid='2',
                smContextRef='urn:uuid:af8136d9-743f-487c-9425-b7f65dd196dd',
                upfEpoch='866c449f-301f-4d96-a589-6b16dd7d9248:net:[4026532325]:6:90131656-5f8b-4452-a612-e55e42372740')
    jobs=build_jobs([item])
    assert {j.upf_epoch for j in jobs} == {item['upfEpoch']}
    for invalid in (item['upfEpoch'].replace('net:[4026532325]','4026532325'),
                    item['upfEpoch'].replace('net:[4026532325]','net:[0]'),
                    item['upfEpoch'].replace(':6:',':0:')):
        item['upfEpoch']=invalid
        with pytest.raises(PolicyBlocked): build_jobs([item])
