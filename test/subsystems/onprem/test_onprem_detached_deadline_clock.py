"""Finite real-Bash clock checks; no Kubernetes, live traffic or load loops."""
from decimal import Decimal
import hashlib
import os
import shlex
import subprocess
import sys

import pytest

from backend.onprem.traffic.worker import SCRIPT, TUNED_SCRIPT, TUNED_CLOCK_HELPERS

pytestmark = pytest.mark.skipif(sys.platform != 'linux', reason='Linux Bash/procfs deadline checks')


def run(script, **environment):
    return subprocess.run(['bash', '-c', 'set -Eeuo pipefail\n'+script],
        env={**os.environ, **environment}, capture_output=True, text=True, timeout=3)


@pytest.mark.parametrize('left,right', [
    ('0','0'), ('9.99','10'), ('10.01','10'), ('123.45','123.450000000'),
    ('000123.004500','123.0045'), ('0.09','0.1'), ('0.1','0.09'),
    ('9876543210.123456789','9876543210.123456790'),
    ('9999999999.00','9999999998.999999999'),
    ('1.0000000000000000000000000000000000000001','1'),
    ('9'*200,'8'*200), ('0.000000001','0.000000001')])
@pytest.mark.parametrize('locale', ['C', 'C.UTF-8'])
def test_decimal_order_matches_exact_oracle_without_integer_overflow(left, right, locale):
    result = run(TUNED_CLOCK_HELPERS+'\ndeadline_decimal_le "$LEFT" "$RIGHT"',
                 LEFT=left, RIGHT=right, LC_ALL=locale)
    assert result.returncode == (0 if Decimal(left) <= Decimal(right) else 1)


@pytest.mark.parametrize('left,right', [('', '1'), ('-1','1'), ('NaN','1'), ('inf','1'),
    ('1e3','1000'), ('1.','2'), ('1.2.3','2'), (' 1','2'), ('1','bad'),
    ('１２','12'), ('0.'+'1'*65536,'1')])
def test_invalid_or_over_wire_clock_fails_closed(left, right):
    result = run(TUNED_CLOCK_HELPERS+'\ndeadline_decimal_le "$LEFT" "$RIGHT"\nprintf UNREACHABLE',
                 LEFT=left, RIGHT=right)
    assert result.returncode == 2 and 'UNREACHABLE' not in result.stdout


def fake_clock(tmp_path, content):
    path = tmp_path/'uptime'
    if content is not None: path.write_text(content, encoding='utf-8')
    return TUNED_CLOCK_HELPERS.replace('/proc/uptime', str(path))


@pytest.mark.parametrize('content,expected', [
    ('100.00 200.00\n',0), ('200.00 200.00\n',0), ('200.01 200.00\n',1),
    ('100.00\n',2), ('100.00 200.00 300.00\n',2), ('100.00 bad\n',2),
    ('bad 200.00\n',2), ('100.00 -1\n',2), ('',2), (None,2)])
def test_clock_reader_rejects_missing_extra_or_malformed_fields(tmp_path, content, expected):
    result = run(fake_clock(tmp_path, content)+'\ndeadline_clock_before 200')
    assert result.returncode == expected


def test_actual_proc_uptime_read_is_valid_without_cut_awk(tmp_path):
    spies = tmp_path/'bin'; spies.mkdir()
    for name in ('cut','awk'):
        path = spies/name
        path.write_text('#!/bin/bash\nprintf BAD\nexit 99\n',encoding='utf-8'); path.chmod(0o700)
    result = run(TUNED_CLOCK_HELPERS+'\ndeadline_clock_before 9999999999',
                 PATH=str(spies)+':'+os.environ['PATH'])
    assert result.returncode == 0 and 'BAD' not in result.stdout


@pytest.mark.parametrize('clock', ['expired','unknown','unknown_at_ready','valid'])
def test_ready_file_cannot_bypass_unknown_or_expired_admission(tmp_path, clock):
    directory = tmp_path/'worker'; directory.mkdir()
    ready = directory/'ready'; ready.write_text('123 456 123\n')
    initial = '201.00 0.00\n' if clock=='expired' else 'bad 0.00\n' if clock=='unknown' else '100.00 0.00\n'
    helpers = fake_clock(tmp_path,initial)
    begin = TUNED_SCRIPT.index('    admission=$(json_number admissionDeadline)\n')
    end = TUNED_SCRIPT.index('\n  else\n', begin)
    actual_wait = TUNED_SCRIPT[begin:end]
    flip = "if (( checks > 1 )); then printf 'bad 0.00\\n' > "+shlex.quote(str(tmp_path/'uptime'))+'; fi' if clock=='unknown_at_ready' else ':'
    script = helpers+'\n'+f'''
directory={shlex.quote(str(directory))}; supervisor=$$; checks=0
json_number() {{ printf 200; }}
before_deadline() {{ checks=$((checks+1)); {flip}; deadline_clock_before "$1"; }}
'''+actual_wait
    result = run(script)
    assert result.returncode == (0 if clock=='valid' else 5)
    assert (directory/'process').exists() is (clock=='valid')
    if clock!='valid': assert ready.exists()


def test_actual_client_wait_loop_uses_no_cut_awk_and_keeps_sleep_cadence(tmp_path):
    helpers = fake_clock(tmp_path,'100.00 200.00\n')
    spies=tmp_path/'bin';spies.mkdir()
    for name in ('cut','awk'):
        path=spies/name
        path.write_text('#!/bin/bash\nprintf BAD\nexit 99\n',encoding='utf-8');path.chmod(0o700)
    start=TUNED_SCRIPT.index('  while [[ ! -f $directory/release && ! -f $directory/cancel.request ]]; do')
    end=TUNED_SCRIPT.index('\n  done',start)+len('\n  done')
    actual_loop=TUNED_SCRIPT[start:end]
    script=helpers+'\n'+f'''
directory={shlex.quote(str(tmp_path))}; child_deadline=200; sleeps=0
fail() {{ printf FAILED; }}
sleep() {{ [[ $1 == .05 ]] || exit 98; sleeps=$((sleeps+1)); if (( sleeps == 3 )); then : > "$directory/release"; fi; }}
'''+actual_loop+'\n[[ $sleeps == 3 ]]'
    result=run(script,PATH=str(spies)+':'+os.environ['PATH'])
    assert result.returncode==0 and 'BAD' not in result.stdout and 'FAILED' not in result.stdout


def test_v1_program_sha_is_unchanged_and_v2_has_both_helper_scopes():
    assert hashlib.sha256(SCRIPT.encode()).hexdigest() == 'b31c2e7781fbce56156c5d3de61d9d6ebc36584b4dca304a0a3862e6121184c5'
    assert TUNED_SCRIPT.count('deadline_clock_before() {') == 2
    assert 'deadline_clock_before() {' not in SCRIPT
