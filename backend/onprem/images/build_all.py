"""Build the five on-prem images without local.mk, credentials or a cluster."""
from importlib import import_module
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import yaml

from .oci_overlay import file_sha256

FRU = import_module('backend.onprem.images.fru-registration-image-v1.build')
CHART = Path('infrastructure/onprem')


def run(*args, **kwargs):
    subprocess.run(args, check=True, **kwargs)


def fetch_ran(stage):
    upstream = yaml.safe_load((CHART / 'images.yaml').read_text())['images']['ue']['upstream']
    ran = stage / 'free-ran-ue'
    run('git', 'init', '-q', ran)
    run('git', '-C', ran, 'fetch', '--depth=1', upstream['repository'], upstream['commit'])
    run('git', '-C', ran, 'checkout', '--detach', upstream['commit'])
    return ran


def build(stage):
    base = stage / 'base.oci.tar'
    iperf = stage / 'iperf-3.21.tar.gz'
    ran = fetch_ran(stage)
    env = dict(os.environ, GOTOOLCHAIN='go1.25.5')
    goroot, cache = subprocess.check_output(
        ['go', 'env', 'GOROOT', 'GOMODCACHE'], env=env, text=True).splitlines()
    # The Traffic Manager builder uses GOTOOLCHAIN=local.
    env.update(GOROOT=goroot, PATH=f"{goroot}/bin:{env['PATH']}")
    run('go', 'mod', 'download', cwd=ran, env=env)
    run('skopeo', 'copy', '--preserve-digests',
        'docker://docker.io/alonza0314/free-ran-ue@' + FRU.BASE, 'oci-archive:' + str(base))
    run('curl', '-fsSL', '--retry', '3', '-o', iperf,
        'https://codeload.github.com/esnet/iperf/tar.gz/refs/tags/3.21')
    run('make', 'image-ue', 'image-traffic', 'image-pcc', f'BUILD={stage}', f'PYTHON={sys.executable}',
        f'AMF_SOURCE={stage}/amf-source', f'RAN_SOURCE={ran}', f'BASE_OCI={base}',
        f'BASE_SHA256={file_sha256(base)}', f'GO_BIN={goroot}/bin/go',
        f'GO_MODCACHE={cache}', f'IPERF3_SOURCE={iperf}', env=env)


def validate(stage):
    run(sys.executable, CHART / 'scripts/build-images.py', 'values', '--pair-dir', stage / 'ue',
        '--require-serving-cell-identity',
        '--traffic-manager-archive', stage / 'traffic-manager.oci.tar',
        '--managed-amf-archive', stage / 'managed-amf.tar',
        '--managed-smf-archive', stage / 'managed-smf.tar',
        '--managed-pcf-archive', stage / 'managed-pcf.tar',
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)


def install(output, produce):
    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='.build-', dir=output) as tmp:
        stage = Path(tmp)
        produce(stage)
        validate(stage)
        for path in (stage / 'ue').glob('*receipt.json'):
            receipt = json.loads(path.read_bytes())
            receipt['archive'] = str(output / 'ue/free-ran-ue-registration.oci.tar')
            path.write_text(json.dumps(receipt, indent=2) + '\n')
        names = ('ue', 'traffic-manager.oci.tar', 'managed-amf.tar', 'managed-smf.tar', 'managed-pcf.tar')
        previous = output / ('previous-' + stage.name.removeprefix('.build-'))
        moved = []
        try:
            for name in names:
                if (output / name).exists():
                    previous.mkdir(exist_ok=True)
                    (output / name).rename(previous / name)
                (stage / name).rename(output / name)
                moved.append(name)
        except OSError:
            for name in moved:
                (output / name).rename(stage / name)
            for path in previous.glob('*'):
                path.rename(output / path.name)
            raise
        if previous.exists():
            print('Previous build saved in', previous)
    print('Verified five images in', output)


def main(output, reuse=False):
    if reuse and (output / 'ue/build-receipt.json').is_file():
        try:
            validate(output)
        except subprocess.CalledProcessError as exc:
            sys.exit(f'{exc.stderr or exc}\nRun make images to rebuild the image set.')
        print('Verified existing images in', output)
        return
    missing = [name for name in ('git', 'go', 'docker', 'skopeo', 'curl', 'gcc', 'patch',
                                 'autoreconf', 'libtoolize', 'file') if not shutil.which(name)]
    if missing:
        sys.exit('Missing build tools: ' + ', '.join(missing))
    install(output, build)


if __name__ == '__main__':
    try:
        main(Path(sys.argv[1]).resolve(), '--reuse' in sys.argv[2:])
    except subprocess.CalledProcessError as exc:
        sys.exit(exc.stderr or str(exc))
