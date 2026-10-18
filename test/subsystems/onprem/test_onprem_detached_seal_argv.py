"""Execute the fixed worker seal path with bounded fake outputs, without traffic."""
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess
import time

import pytest

from backend.onprem.traffic.worker import SCRIPT, TUNED_SCRIPT, command
from test.subsystems.onprem.test_onprem_detached_batch_worker import assert_owned_processes_absent, run_script, tuned_reservation
from backend.onprem.traffic.tuning import tuning_manifest


def seal_tail(script):
    # Execute the exact generated supervisor section, not an equivalent Python
    # implementation. Supply only the state produced before wait completes.
    supervisor = script.split("<<'SUPERVISOR'\n", 1)[1].split('\nSUPERVISOR\n', 1)[0]
    return ('set -Eeuo pipefail\n'
            'fail() { printf "%s\\n" "$1" > "$directory/failed"; }\n'
            "trap 'fail supervisor-crash' ERR\n" + supervisor.split('\nwait || true\n', 1)[1])


def output_fixture(directory, count=40):
    directory.mkdir()
    keys = [f'u{i//2:02d}-' + ('ul', 'dl')[i % 2] for i in range(count)]
    (directory/'keys').write_text(''.join(f'{key} {5200+i}\n' for i, key in enumerate(keys)))
    expected = b''
    for i, key in enumerate(keys):
        # Ordered unequal outputs expose reordering, truncation and duplicates.
        data = f'BATCHv1\t{key}\t{i}\t'.encode() + bytes([128+i % 64]) * (16+i) + b'\n'
        (directory/f'{key}.raw').write_bytes(data)
        expected += data
    origin = float(Path('/proc/uptime').read_text().split()[0])
    (directory/'reservation.json').write_text(json.dumps({'transportDeadline': origin+30}, separators=(',', ':')))
    return keys, expected


def run_tail(directory, script=TUNED_SCRIPT, *, env=None):
    return subprocess.run(['bash', '-c', 'directory=$1\n'+seal_tail(script), 'fixed-seal', str(directory)],
                          capture_output=True, timeout=15, env=env)


def install_spies(tmp_path):
    bindir = tmp_path/'bin'; bindir.mkdir()
    log = tmp_path/'commands'
    for name in ('cat', 'rm'):
        real = subprocess.check_output(['which', name], text=True).strip()
        (bindir/name).write_text('#!/usr/bin/env bash\n'
            'args=("$@"); [[ ${args[0]-} != -- ]] || args=("${args[@]:1}")\n'
            + ('[[ ${args[0]-} != -f ]] || args=("${args[@]:1}")\n'
               '[[ ${args[0]-} != -- ]] || args=("${args[@]:1}")\n' if name == 'rm' else '')
            + 'if (( ${#args[@]} > 0 )) && [[ ${args[0]} == *.raw ]]; then\n'
            + f'  printf "{name} %s\\n" "${{#args[@]}}" >> "$SEAL_SPY_LOG"\nfi\n'
            + f'exec {shlex.quote(real)} "$@"\n')
        (bindir/name).chmod(0o700)
    return {**os.environ, 'PATH': str(bindir)+':'+os.environ['PATH'], 'SEAL_SPY_LOG': str(log)}, log


def test_legacy_script_is_byte_identical():
    assert hashlib.sha256(SCRIPT.encode()).hexdigest() == 'b31c2e7781fbce56156c5d3de61d9d6ebc36584b4dca304a0a3862e6121184c5'


@pytest.mark.skipif(os.name != 'posix', reason='Execute actual Linux fixed worker')
@pytest.mark.parametrize('count', [1, 40, 100])
def test_v2_seals_identical_ordered_bytes_and_only_deletes_inputs(tmp_path, count):
    directory = tmp_path/'worker'; keys, expected = output_fixture(directory, count)
    sentinel = directory/'unrelated'; sentinel.write_bytes(b'keep')
    env, log = install_spies(tmp_path)
    observed = run_tail(directory, env=env)
    assert observed.returncode == 0, observed.stderr
    assert (directory/'raw').read_bytes() == expected
    assert (directory/'seal').read_text() == f'{hashlib.sha256(expected).hexdigest()} {count}\n'
    assert (directory/'raw').stat().st_mode & 0o777 == 0o400
    assert (directory/'seal').stat().st_mode & 0o777 == 0o400
    assert all(not (directory/f'{key}.raw').exists() for key in keys)
    assert sentinel.read_bytes() == b'keep'
    assert log.read_text().splitlines() == [f'cat {count}', f'rm {count}']


@pytest.mark.skipif(os.name != 'posix', reason='Execute actual Linux fixed worker')
@pytest.mark.parametrize('fault', ['empty', 'over_count', 'duplicate', 'traversal', 'extra_field',
    'bad_port', 'missing', 'symlink_input', 'symlink_keys', 'symlink_directory', 'expired', 'oversized'])
def test_v2_invalid_inputs_never_seal_or_delete_duplicate_evidence(tmp_path, fault):
    directory = tmp_path/'worker'; keys, _ = output_fixture(directory, 40)
    if fault == 'empty': (directory/'keys').write_text('')
    elif fault == 'over_count':
        # A 101st line must fail even if it aliases a valid output.
        (directory/'keys').write_text((directory/'keys').read_text() + 'u00-ul 5300\n'*61)
    elif fault == 'duplicate':
        (directory/'keys').write_text((directory/'keys').read_text() + 'u00-ul 5300\n')
    elif fault == 'traversal': (directory/'keys').write_text('../outside 5200\n')
    elif fault == 'extra_field': (directory/'keys').write_text('u00-ul 5200 extra\n')
    elif fault == 'bad_port': (directory/'keys').write_text('u00-ul 9999\n')
    elif fault == 'missing': (directory/f'{keys[10]}.raw').unlink()
    elif fault == 'symlink_input':
        (directory/f'{keys[10]}.raw').unlink(); (directory/f'{keys[10]}.raw').symlink_to(directory/f'{keys[0]}.raw')
    elif fault == 'symlink_keys':
        (directory/'keys').rename(directory/'original-keys'); (directory/'keys').symlink_to(directory/'original-keys')
    elif fault == 'symlink_directory':
        directory.rename(tmp_path/'original'); directory.symlink_to(tmp_path/'original', target_is_directory=True)
    elif fault == 'expired': (directory/'reservation.json').write_text('{"transportDeadline":0}')
    elif fault == 'oversized': (directory/f'{keys[0]}.raw').write_bytes(b'x'*1048577)
    env, log = install_spies(tmp_path)
    observed = run_tail(directory, env=env)
    assert observed.returncode != 0
    assert not (directory/'seal').exists() and not (directory/'raw').exists()
    assert (directory/f'{keys[0]}.raw').exists()
    assert not log.exists() or all(not line.startswith('rm ') for line in log.read_text().splitlines())


@pytest.mark.skipif(os.name != 'posix', reason='Execute actual Linux fixed worker')
@pytest.mark.parametrize('crash', ['cat', 'rm'])
def test_v2_seal_crash_preserves_evidence_and_recovery_compaction(tmp_path, crash):
    directory = tmp_path/'worker'; keys, expected = output_fixture(directory, 4)
    env, _ = install_spies(tmp_path)
    # Exit after cat has emitted partial output, or before duplicate deletion.
    (tmp_path/'bin'/crash).write_text('#!/usr/bin/env bash\n' +
        ('printf partial\n' if crash == 'cat' else '') + 'exit 9\n')
    observed = run_tail(directory, env=env)
    assert observed.returncode != 0 and (directory/'failed').exists()
    assert all((directory/f'{key}.raw').exists() for key in keys)
    if crash == 'cat':
        assert not (directory/'seal').exists() and not (directory/'raw').exists()
    else:
        assert (directory/'raw').read_bytes() == expected
        assert (directory/'seal').read_text().split()[0] == hashlib.sha256(expected).hexdigest()
        # Exercise the unchanged actual recovery helper after an interrupted rm.
        compact = 'compact_sealed() {\n'+TUNED_SCRIPT.split('compact_sealed() {\n', 1)[1].split('\n}\n', 1)[0]+'\n}\n'
        result = subprocess.run(['bash', '-c', 'set -euo pipefail\n'+compact+'compact_sealed "$1"',
                                 'fixed-compaction', str(directory)], capture_output=True, timeout=3)
        assert result.returncode == 0
        assert all(not (directory/f'{key}.raw').exists() for key in keys)
        assert (directory/'raw').read_bytes() == expected


@pytest.mark.skipif(os.name != 'posix', reason='Execute actual Linux fixed worker')
@pytest.mark.parametrize('fault', ['partial_deleted', 'symlink', 'tampered_seal', 'tampered_output'])
def test_interrupted_v2_compaction_keeps_unproven_duplicates(tmp_path, fault):
    directory = tmp_path/'worker'; keys, expected = output_fixture(directory, 4)
    # Interrupt exactly after the aggregate is durable and before bulk rm.
    env, _ = install_spies(tmp_path)
    (tmp_path/'bin'/'rm').write_text('#!/usr/bin/env bash\nexit 9\n')
    assert run_tail(directory, env=env).returncode != 0
    if fault == 'partial_deleted': (directory/f'{keys[0]}.raw').unlink()
    elif fault == 'symlink':
        path = directory/f'{keys[0]}.raw'; path.rename(directory/'held-input'); path.symlink_to(directory/'held-input')
    elif fault == 'tampered_seal':
        (directory/'seal').chmod(0o600)
        (directory/'seal').write_text('0'*64+' 4\n')
    elif fault == 'tampered_output': (directory/f'{keys[0]}.raw').write_bytes(b'changed\n')
    compact = 'compact_sealed() {\n'+TUNED_SCRIPT.split('compact_sealed() {\n', 1)[1].split('\n}\n', 1)[0]+'\n}\n'
    observed = subprocess.run(['bash', '-c', 'set -euo pipefail\n'+compact+'compact_sealed "$1"',
                               'fixed-compaction', str(directory)], capture_output=True, timeout=3)
    # Compaction is optional; returning0 does not establish receipt validity.
    # Unknown/mismatched duplicate inputs are retained, never mass-deleted.
    assert observed.returncode == 0
    assert all((directory/f'{key}.raw').exists() for key in keys[1:])
    assert (directory/'raw').read_bytes() == expected


@pytest.mark.skipif(os.name != 'posix', reason='Execute actual Linux fixed worker')
def test_v2_modeled_100ue_uses_15_cat_and_rm_instead_of_400(tmp_path):
    env, log = install_spies(tmp_path)
    timings = {}; results = {}
    # Five receivers x40 outputs plus ten clients x20 outputs =400 reports.
    for name, script in [('v1', SCRIPT), ('v2', TUNED_SCRIPT)]:
        directories = []; expected = []
        for i, count in enumerate([40]*5+[20]*10):
            directory = tmp_path/f'{name}-{i}'
            _, data = output_fixture(directory, count)
            directories.append(directory); expected.append(data)
        if log.exists(): log.unlink()
        started = time.monotonic()
        result = subprocess.run(['bash', '-c', 'set -euo pipefail\nfor directory; do (\n'+seal_tail(script)+'\n); done',
                                 'fixed-100ue-seals', *map(str, directories)],
                                capture_output=True, env=env, timeout=25)
        timings[name] = time.monotonic()-started
        assert result.returncode == 0, result.stderr
        for directory, data in zip(directories, expected):
            assert (directory/'raw').read_bytes() == data
            assert (directory/'seal').read_text().split()[0] == hashlib.sha256(data).hexdigest()
        lines = log.read_text().splitlines()
        results[name] = {command: sum(row.startswith(command+' ') for row in lines) for command in ('cat', 'rm')}
        assert sum(int(row.split()[1]) for row in lines if row.startswith('cat ')) == 400
        assert sum(int(row.split()[1]) for row in lines if row.startswith('rm ')) == 400
    assert results == {'v1': {'cat': 400, 'rm': 400}, 'v2': {'cat': 15, 'rm': 15}}
    print('seal_benchmark='+json.dumps({'seconds': timings, 'calls': results}, sort_keys=True))


@pytest.mark.skipif(os.name != 'posix', reason='Execute actual Linux fixed worker')
def test_v2_full_worker_collect_then_cancel_retains_exact_seal(tmp_path):
    value = tuned_reservation(gsro=False)
    value['jobs'] = [dict(value['jobs'][0], key=f'u{i//2:02d}-'+('ul', 'dl')[i % 2],
                          direction=('ul', 'dl')[i % 2], port=5200+i) for i in range(20)]
    text = ''.join(f'{j["key"]}\t{j["endpoint"]}\t{j["port"]}\t{j["ueIp"]}\t{j["tun"]}\t{j["direction"]}\t{j["offeredKbps"]}\t{value["profile"]}\n' for j in value['jobs'])
    value['manifestSha256'] = hashlib.sha256(tuning_manifest(text, value['trafficTuning']).encode()).hexdigest()
    directory = Path(f'/tmp/cityverse-detached-{value["token"]}')
    bindir = tmp_path/'bin'; bindir.mkdir()
    fake = bindir/'iperf3'; fake.write_text('#!/usr/bin/env bash\nprintf \'{"fake":true}\\n\'\n'); fake.chmod(0o700)
    env = {**os.environ, 'PATH': str(bindir)+':'+os.environ['PATH']}
    try:
        started = run_script(tmp_path, command('start', value), env)
        assert started.returncode == 0, started.stderr
        released = run_script(tmp_path, command('release', value, epoch=int(time.time())+2), env)
        assert released.returncode == 0, released.stderr
        until = time.monotonic()+5
        while True:
            collected = run_script(tmp_path, command('collect', value), env)
            if collected.returncode == 0 or time.monotonic() >= until: break
            time.sleep(.02)
        assert collected.returncode == 0, collected.stderr
        raw = (directory/'raw').read_bytes(); digest, count = (directory/'seal').read_text().split()
        assert hashlib.sha256(raw).hexdigest() == digest and int(count) == 20
        assert collected.stdout.split('\n', 1)[1].encode() == raw
        closed = run_script(tmp_path, command('cancel', value), env)
        assert closed.returncode == 0 and closed.stdout.startswith('ABSENTv2 ')
        assert (directory/'raw').read_bytes() == raw
        assert run_script(tmp_path, command('collect', value), env).stdout == collected.stdout
        assert_owned_processes_absent(str(directory))
    finally:
        run_script(tmp_path, command('cancel', value), env)
        if directory.is_dir():
            import shutil
            shutil.rmtree(directory)


@pytest.mark.skipif(os.name != 'posix', reason='Execute actual Linux fixed worker')
def test_v2_actual_supervisor_crash_never_restarts_and_cancel_proves_absence(tmp_path):
    value = tuned_reservation(gsro=False)
    directory = Path(f'/tmp/cityverse-detached-{value["token"]}')
    try:
        started = run_script(tmp_path, command('start', value))
        assert started.returncode == 0, started.stderr
        pgid = int(started.stdout.split()[5])
        os.killpg(pgid, __import__('signal').SIGKILL)
        # Reap observation is the actual status fence, not a guessed delay.
        until = time.monotonic()+2
        while True:
            observed = run_script(tmp_path, command('status', value))
            if observed.returncode != 0 or time.monotonic() >= until: break
            time.sleep(.02)
        assert observed.returncode == 5
        assert run_script(tmp_path, command('start', value)).returncode == 5
        assert run_script(tmp_path, command('collect', value)).returncode == 5
        closed = run_script(tmp_path, command('cancel', value))
        assert closed.returncode == 0 and closed.stdout.startswith('ABSENTv2 ')
        assert_owned_processes_absent(str(directory))
        assert not (directory/'seal').exists()
    finally:
        run_script(tmp_path, command('cancel', value))
        if directory.is_dir():
            import shutil
            shutil.rmtree(directory)
