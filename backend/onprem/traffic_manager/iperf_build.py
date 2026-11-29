import hashlib
import json
import os
from pathlib import Path
import subprocess
import shutil
import tarfile
import tempfile
ROOT = Path(__file__).resolve().parents[3]
IPERF_SOURCE_SHA256 = 'dd289b6700d3bc33eda7fa3ce6db217d6ca42239edbcb2e7f152bf7bf5c8a5aa'

def build_iperf3(source, directory):
    """Build pinned ESnet 3.21 with listener and accounting-clock patches."""
    if os.name != 'posix':
        raise RuntimeError('Build the optional static iperf3 binary on Linux/WSL')
    source = source.resolve()
    if hashlib.sha256(source.read_bytes()).hexdigest() != IPERF_SOURCE_SHA256:
        raise ValueError('Expected the pinned ESnet iperf 3.21 source archive')
    patch = directory / 'patches/iperf3-3.21-single-udp-listener.patch'
    clock_patch = directory / 'patches/iperf3-3.21-accounting-clock.patch'
    cache = ROOT / '.tmp/traffic-manager-build'
    cache.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='iperf3-', dir=cache) as temporary:
        work = Path(temporary)
        with tarfile.open(source) as archive:
            if any(not (work / m.name).resolve().is_relative_to(work) for m in archive.getmembers()):
                raise ValueError('Unsafe source archive path')
            archive.extractall(work, filter='data')
        project = work / 'iperf-3.21'
        with (cache / 'iperf3-build.log').open('w') as log:
            commands = [
                ['patch', '--fuzz=0', '-p1', '-i', str(patch)],
                ['patch', '--fuzz=0', '-p1', '-i', str(clock_patch)],
                ['./bootstrap.sh'],
                ['./configure', '--disable-shared', '--enable-static-bin', '--without-openssl', '--disable-profiling'],
                ['make', '-j4'],
            ]
            for command in commands:
                subprocess.run(command, cwd=project, stdout=log, stderr=log, check=True, timeout=180)
        binary = project / 'src/iperf3'
        kind = subprocess.run(['file', str(binary)], capture_output=True, text=True, check=True, timeout=5).stdout
        if 'statically linked' not in kind and 'static-pie linked' not in kind:
            raise RuntimeError('iperf3 must run without host libc dependencies')
        version = subprocess.run([str(binary), '--version'], capture_output=True, text=True, check=True, timeout=5).stdout
        shutil.copy2(binary, directory / 'iperf3')
    receipt = {'sourceUrl': 'https://codeload.github.com/esnet/iperf/tar.gz/refs/tags/3.21',
               'sourceSha256': IPERF_SOURCE_SHA256,
               'patchSha256': hashlib.sha256(patch.read_bytes()).hexdigest(),
               'accountingClockPatchSha256': hashlib.sha256(clock_patch.read_bytes()).hexdigest(),
               'binarySha256': hashlib.sha256((directory / 'iperf3').read_bytes()).hexdigest(),
               'version': version}
    (cache / 'iperf3-build.json').write_text(json.dumps(receipt, indent=2), encoding='utf-8')
    return receipt
