"""Linux execution of v2 fixed-worker launch clocks; no network workload."""
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess
import time
from types import SimpleNamespace

import pytest

from backend.onprem.traffic.worker import SCRIPT, TUNED_SCRIPT, TUNED_CLOCK_HELPERS, command
from backend.onprem.traffic.protocol import BatchBlocked, SHARD_PROFILE, reduce_evidence
from test.subsystems.onprem.test_onprem_detached_batch_worker import assert_owned_processes_absent, deadline_reservation, run_script

pytestmark = pytest.mark.skipif(os.name != 'posix', reason='Execute Linux Bash5 fixed-worker clocks')


def remaining(limit, now, mode, cap='30'):
    return subprocess.run(['bash', '-c', TUNED_CLOCK_HELPERS+r'''
if deadline_remaining "$1" "$2" "$3" "$4"; then printf '%s' "$deadline_remaining_value"
else code=$?; [[ -z $deadline_remaining_value ]] || exit 99; exit "$code"; fi
''', 'remaining', limit, now, mode, cap], capture_output=True, text=True, timeout=3)


@pytest.mark.parametrize('mode', ['floor', 'ceil'])
@pytest.mark.parametrize('limit,now', [
    ('10', '8'), ('10.0001', '8'), ('10', '8.0001'), ('10', '9'),
    ('10', '9.0001'), ('10', '9.9999'), ('10', '10'), ('10', '10.0001'),
    ('00010.5000', '00009.5'), ('1.0', '0'), ('100', '0'),
    ('999999999999999.9', '999999999999998.8'),
])
def test_remaining_exact_floor_ceil_and_original_short_budget_rejection(mode, limit, now):
    observed = remaining(limit, now, mode)
    delta = Decimal(limit)-Decimal(now)
    if delta < 1:
        assert observed.returncode == 1 and observed.stdout == ''
    else:
        expected = int(delta.to_integral_value(rounding=ROUND_FLOOR if mode == 'floor' else ROUND_CEILING))
        if mode == 'floor': expected = min(expected, 30)
        assert observed.returncode == 0 and observed.stdout == str(expected), observed.stderr


@pytest.mark.parametrize('bad', ['', '-1', '+1', '1e3', 'NaN', 'inf', '.', '1..0', '1+1',
    'x[0]', '1<<4', '$(false)', '1\n2', '1'*16, '0.'+'1'*64, '0'*65+'1'])
@pytest.mark.parametrize('position', ['limit', 'now'])
def test_remaining_invalid_or_oversized_input_cannot_reach_arithmetic(bad, position):
    observed = remaining(bad if position == 'limit' else '100', bad if position == 'now' else '0', 'floor')
    assert observed.returncode == 2 and observed.stdout == ''


@pytest.mark.parametrize('cap', ['', '0', '-1', '+1', '1.0', '1e2', '1+1', 'x[0]', '1'*16])
def test_remaining_invalid_cap_fails_closed(cap):
    observed = remaining('100', '0', 'floor', cap)
    assert observed.returncode == 2 and observed.stdout == ''


@pytest.mark.parametrize('helper,variable,valid', [
    ('deadline_wall_epoch', 'EPOCHSECONDS', '1792223820'),
    ('deadline_wall_timestamp', 'EPOCHREALTIME', '1792223820.123456'),
])
@pytest.mark.parametrize('fault', ['missing', 'empty', 'negative', 'arithmetic', 'oversized', 'exponent', 'fraction'])
def test_wall_clock_missing_or_malformed_never_becomes_epoch_zero(helper, variable, valid, fault):
    bad = {'empty': '', 'negative': '-1', 'arithmetic': 'x[$(false)]', 'oversized': '1'*100,
           'exponent': '1e9', 'fraction': '1.12345'}.get(fault)
    script = TUNED_CLOCK_HELPERS+f'\nunset {variable}\n'
    if fault != 'missing': script += f'{variable}=$1\n'
    script += f'if {helper}; then exit 99; else code=$?; [[ -z $deadline_wall_value ]] || exit 98; exit "$code"; fi\n'
    observed = subprocess.run(['bash', '-c', script, 'invalid-clock', bad or ''],
                              capture_output=True, timeout=3)
    assert observed.returncode == 2, observed.stderr


def test_real_epoch_clocks_are_fresh_wall_time_and_monotonic_read_is_builtin():
    before = time.time()
    observed = subprocess.run(['bash', '-c', TUNED_CLOCK_HELPERS+r'''
deadline_wall_epoch; printf '%s\n' "$deadline_wall_value"
deadline_wall_timestamp; printf '%s\n' "$deadline_wall_value"
sleep .02
deadline_wall_timestamp; printf '%s\n' "$deadline_wall_value"
'''], capture_output=True, text=True, timeout=3)
    after = time.time()
    assert observed.returncode == 0, observed.stderr
    epoch, first, last = map(Decimal, observed.stdout.splitlines())
    assert Decimal(str(before))-1 <= epoch <= first <= last <= Decimal(str(after))+1
    assert last-first >= Decimal('.01')
    now = Decimal(Path('/proc/uptime').read_text().split()[0])
    measured = subprocess.run(['bash', '-c', TUNED_CLOCK_HELPERS+
        '\ndeadline_clock_remaining "$1" floor 30; printf "%s" "$deadline_remaining_value"',
        'actual-uptime', str(now+5)], capture_output=True, text=True, timeout=3)
    assert measured.returncode == 0 and 1 <= int(measured.stdout) <= 5


@pytest.mark.parametrize('text', ['', '1', '1 2 3\n', 'NaN 2\n', '2 -1\n', 'x[$(false)] 2\n'])
def test_monotonic_reader_unknown_snapshot_fails_closed(tmp_path, text):
    path = tmp_path/'uptime'; path.write_text(text)
    script = TUNED_CLOCK_HELPERS.replace('/proc/uptime', shlex.quote(str(path)))
    observed = subprocess.run(['bash', '-c', script+'\ndeadline_clock_remaining 100 floor 30'],
                              capture_output=True, timeout=3)
    assert observed.returncode == 2


def job_function(script):
    return 'run_job() {\n'+script.split('run_job() {\n', 1)[1].split('\n}\n', 1)[0]+'\n}\n'


def fake_tools(tmp_path, *, spies=False, exit_code=0):
    bindir = tmp_path/'bin'; bindir.mkdir()
    fake = bindir/'iperf3'
    fake.write_text(f'#!/usr/bin/env bash\nprintf \'{{"fake":true}}\\n\'\nexit {exit_code}\n'); fake.chmod(0o700)
    env = {**os.environ, 'PATH': str(bindir)+':'+os.environ['PATH']}
    if spies:
        log = tmp_path/'clock-commands'; env['CLOCK_SPY_LOG'] = str(log)
        for name in ['date', 'cut', 'awk']:
            real = subprocess.check_output(['which', name], text=True).strip()
            path = bindir/name
            path.write_text(f'#!/usr/bin/env bash\nprintf "{name}\\n" >> "$CLOCK_SPY_LOG"\nexec {shlex.quote(real)} "$@"\n')
            path.chmod(0o700)
    return env


def test_v2_missing_wall_clocks_refuse_start_before_creating_worker(tmp_path):
    value = deadline_reservation(True, f'{time.time_ns():032x}'[-32:])
    argv = command('start', value)
    argv[2] = argv[2].replace('set -Eeuo pipefail',
        'set -Eeuo pipefail\nunset EPOCHSECONDS EPOCHREALTIME', 1)
    observed = run_script(tmp_path, argv)
    assert observed.returncode == 5
    assert not Path('/tmp/cityverse-detached-'+value['token']).exists()


@pytest.mark.parametrize('role', ['client', 'server'])
def test_invalid_remaining_clock_never_starts_iperf_or_writes_success(tmp_path, role):
    env = fake_tools(tmp_path)
    marker = tmp_path/'iperf-started'
    (tmp_path/'bin'/'iperf3').write_text('#!/usr/bin/env bash\n: > "$IPERF_MARKER"\n')
    env['IPERF_MARKER'] = str(marker)
    uptime = tmp_path/'uptime'; uptime.write_text('invalid 0\n')
    helpers = TUNED_CLOCK_HELPERS.replace('/proc/uptime', shlex.quote(str(uptime)))
    body = helpers+job_function(TUNED_SCRIPT)+r'''
directory=$1; role=$2; child_deadline=100; gsro_requested=0; socket_buffer=0
run_job u00-ul 172.22.61.20 5200 10.101.0.2 ueTun0 100 18 ul
'''
    observed = subprocess.run(['bash', '-c', 'set -Eeuo pipefail\n'+body, 'invalid-run-clock', str(tmp_path), role],
                              capture_output=True, env=env, timeout=3)
    assert observed.returncode == 73, observed.stderr
    assert not marker.exists() and not (tmp_path/'u00-ul.raw').exists()


def test_actual_200_client_job_hotpath_has_zero_date_cut_awk_helpers(tmp_path):
    env = fake_tools(tmp_path, spies=True)
    counts = {}
    for mode, script in [('v1', SCRIPT), ('v2', TUNED_SCRIPT)]:
        directories = [tmp_path/f'{mode}-{i}' for i in range(10)]
        for directory in directories: directory.mkdir()
        log = tmp_path/'clock-commands'
        if log.exists(): log.unlink()
        deadline = Decimal(Path('/proc/uptime').read_text().split()[0])+30
        body = TUNED_CLOCK_HELPERS+job_function(script)+r'''
role=client; child_deadline=$1; shift; gsro_requested=0; socket_buffer=0
for directory; do
  for ((i=0;i<20;i++)); do
    printf -v key 'u%02d-ul' "$i"
    run_job "$key" 172.22.61.20 "$((5200+i))" 10.101.0.2 ueTun0 100 18 ul &
  done
  wait
done
'''
        observed = subprocess.run(['bash', '-c', 'set -Eeuo pipefail\n'+body,
                                  'actual-fixed-jobs', str(deadline), *map(str, directories)],
                                 capture_output=True, env=env, timeout=25)
        assert observed.returncode == 0, observed.stderr
        for directory in directories:
            rows = list(directory.glob('*.raw'))
            assert len(rows) == 20
            for path in rows:
                fields = path.read_text().split('\t')
                assert fields[4] == '0'
                assert Decimal(fields[2]) <= Decimal(fields[3])
        lines = log.read_text().splitlines() if log.exists() else []
        counts[mode] = {name: lines.count(name) for name in ['date', 'cut', 'awk']}
    assert counts == {'v1': {'date': 400, 'cut': 200, 'awk': 200}, 'v2': {'date': 0, 'cut': 0, 'awk': 0}}
    print('launch_job_helper_counts='+json.dumps(counts, sort_keys=True))


def test_release_wait_fixed_body_count_and_unspied_paired_finite_benchmark(tmp_path):
    # Same20 checks x10 supervisors and .02s polling as the production wait;
    # finite stop avoids tying a test's duration to the next integer epoch.
    old = 'observed=$(date +%s); (( observed < target )) || exit 1'
    new = 'deadline_wall_epoch; if deadline_decimal_le "$target" "$deadline_wall_value"; then exit 1; fi'
    base = ('set -euo pipefail\n'+TUNED_CLOCK_HELPERS+
            '\ntarget=$1\nfor ((worker=0;worker<10;worker++)); do (\n'
            'for ((i=0;i<20;i++)); do\nBODY\nsleep .02\ndone\n) & done\nwait\n')
    env = fake_tools(tmp_path, spies=True)
    for mode, body in [('v1', old), ('v2', new)]:
        log = tmp_path/'clock-commands'
        if log.exists(): log.unlink()
        observed = subprocess.run(['bash', '-c', base.replace('BODY', body), 'finite-waits', str(int(time.time())+20)],
                                  capture_output=True, env=env, timeout=5)
        assert observed.returncode == 0, observed.stderr
        assert (log.read_text().splitlines() if log.exists() else []) == (['date']*200 if mode == 'v1' else [])
    # Only this pair measures elapsed time; no wrapper/spy executables in PATH.
    timings = {}
    for mode, body in [('v1', old), ('v2', new)]:
        started = time.monotonic()
        observed = subprocess.run(['bash', '-c', base.replace('BODY', body), 'unspied-finite-waits', str(int(time.time())+20)],
                                  capture_output=True, timeout=5)
        timings[mode] = time.monotonic()-started
        assert observed.returncode == 0, observed.stderr
    print('unspied_finite_wait_pair_seconds='+json.dumps(timings, sort_keys=True))


@pytest.mark.parametrize('tuned', [False, True], ids=['v1', 'v2'])
@pytest.mark.parametrize('iperf_exit', [0, 124])
def test_actual_worker_release_collect_cancel_and_timeout_remains_rejected(tmp_path, tuned, iperf_exit):
    value = deadline_reservation(tuned, f'{time.time_ns():032x}'[-32:])
    directory = Path('/tmp/cityverse-detached-'+value['token'])
    env = fake_tools(tmp_path, exit_code=iperf_exit)
    try:
        started = run_script(tmp_path, command('start', value), env)
        assert started.returncode == 0, started.stderr
        released = run_script(tmp_path, command('release', value, epoch=int(time.time())+2), env)
        assert released.returncode == 0, released.stderr
        until = time.monotonic()+5
        while True:
            observed = run_script(tmp_path, command('collect', value), env)
            if observed.returncode == 0 or time.monotonic() >= until: break
            time.sleep(.02)
        assert observed.returncode == 0, observed.stderr
        fields = observed.stdout.splitlines()[1].split('\t')
        assert int(fields[4]) == iperf_exit
        assert Decimal(fields[2]) <= Decimal(fields[3])
        if iperf_exit:
            job = SimpleNamespace(duration=18, key='u00-ul')
            with pytest.raises(BatchBlocked) as failure:
                reduce_evidence((job,), {job.key: {'job': job, 'clientExit': iperf_exit, 'serverExit': 0}},
                                now=time.time(), maximum_age=25, profile=SHARD_PROFILE)
            assert failure.value.code == 'batch.worker_failed'
        closed = run_script(tmp_path, command('cancel', value), env)
        assert closed.returncode == 0 and closed.stdout.startswith('ABSENTv2 ')
        assert_owned_processes_absent(str(directory))
    finally:
        run_script(tmp_path, command('cancel', value), env)
        if directory.is_dir():
            import shutil
            shutil.rmtree(directory)
