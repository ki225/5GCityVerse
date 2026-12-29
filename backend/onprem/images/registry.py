"""Transport native OCI images and pin their deployment metadata in one release."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile

from infrastructure.onprem.scripts.validation.oci_artifact import inspect_oci
from . import oci_overlay as oci
from .build_all import FRU, fetch_ran, install, run, validate

IMAGES = {
    'amf': 'managed-amf.tar',
    'smf': 'managed-smf.tar',
    'pcf': 'managed-pcf.tar',
    'traffic-manager': 'traffic-manager.oci.tar',
    'free-ran-ue': 'ue/free-ran-ue-registration.oci.tar',
}
REGISTRY = os.environ['REGISTRY'].rstrip('/')
LOCAL = bool(re.fullmatch(r'127\.0\.0\.1:[0-9]+/[a-z0-9._/-]+', REGISTRY))
DIGEST = re.compile(r'sha256:[0-9a-f]{64}')


def publish(root):
    version = os.getenv('VERSION', '')
    if not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}', version):
        sys.exit('Supply a release tag with make publish VERSION=...')
    validate(root)
    ue = root / 'ue'
    receipt = json.loads((ue / 'build-receipt.json').read_bytes())
    if receipt['baseManifestDigest'] != FRU.BASE or receipt['patchesSha256'] != FRU.PATCHES:
        sys.exit('Rebuild Free-RAN-UE with make all before publishing')
    inspect_oci((root / IMAGES['free-ran-ue']).read_bytes(), receipt)
    # Keep local paths, source trees, UE fixtures and diagnostic output off the registry.
    receipt.pop('archive', None)
    tests = (ue / 'tests.log').read_text()
    if 'FAIL' in tests or 'PASS' not in tests:
        sys.exit('UE tests did not pass')
    evidence = ''.join(line for line in tests.splitlines(keepends=True)
                       if re.fullmatch(r'\s*--- PASS: Test[\w/.-]+ \([0-9.]+s\)\s*', line))
    if not evidence:
        sys.exit('Missing UE test evidence')
    release = {'receipt': receipt, 'tests': evidence, 'indexes': {}}
    for name, path in IMAGES.items():
        with tarfile.open(root / path) as archive:
            index = archive.extractfile('index.json').read().decode()
        manifest, = json.loads(index)['manifests']
        release['indexes'][name] = index
        run('oras', 'cp', '--from-oci-layout', *(['--to-plain-http'] if LOCAL else []),
            f"{root / path}@{manifest['digest']}", f'{REGISTRY}/{name}:{version}')
    # Publish last so consumers can never select a partial group of images.
    with tempfile.TemporaryDirectory() as tmp:
        (Path(tmp) / 'release.json').write_bytes(oci.stable(release))
        digest = subprocess.check_output([
            'oras', 'push', *(['--plain-http'] if LOCAL else []), '--format', 'go-template={{.digest}}',
            f'{REGISTRY}/release:{version}', 'release.json:application/json'], cwd=tmp, text=True).strip()
    print(f'make pull RELEASE={digest}')


def pull(stage):
    digest = os.getenv('RELEASE', '')
    if not DIGEST.fullmatch(digest):
        sys.exit('Provide the trusted digest printed by make publish, RELEASE=sha256:...')
    metadata = stage / 'metadata'
    run('oras', 'pull', *(['--plain-http'] if LOCAL else []), '--output', metadata,
        f'{REGISTRY}/release@{digest}')
    release = json.loads((metadata / 'release.json').read_bytes())
    ue = stage / 'ue'
    ue.mkdir()
    for name, path in IMAGES.items():
        index = release['indexes'][name].encode()
        manifest, = json.loads(index)['manifests']
        pinned = manifest['digest']
        if not DIGEST.fullmatch(pinned):
            sys.exit(f'Invalid digest for {name}')
        layout = stage / (name + '-layout')
        run('oras', 'cp', '--to-oci-layout', *(['--from-plain-http'] if LOCAL else []),
            f'{REGISTRY}/{name}@{pinned}', f'{layout}:local')
        # Recreate the original OCI index, including the tags used by containerd import.
        (layout / 'index.json').write_bytes(index)
        with tarfile.open(stage / path, 'w', format=tarfile.USTAR_FORMAT) as tar:
            for file in sorted(layout.rglob('*')):
                if file.is_file():
                    oci.add(tar, file.relative_to(layout).as_posix(), file.read_bytes())

    receipt = release['receipt']
    if receipt['baseManifestDigest'] != FRU.BASE or receipt['patchesSha256'] != FRU.PATCHES:
        sys.exit('Release does not match the checked-out Free-RAN-UE recipe')
    binary = inspect_oci((stage / IMAGES['free-ran-ue']).read_bytes(), receipt)
    (ue / 'free-ran-ue').write_bytes(binary)
    (ue / 'free-ran-ue').chmod(0o755)
    (ue / 'build-receipt.json').write_bytes(oci.stable(receipt))
    (ue / 'tests.log').write_text(release['tests'])
    source = ue / 'source'
    FRU.prepare_source(fetch_ran(stage), source)
    files = {p.relative_to(source).as_posix(): oci.file_sha256(p)
             for p in source.rglob('*') if p.is_file() and '.git' not in p.relative_to(source).parts}
    if files != receipt['sourceFilesSha256']:
        sys.exit('Reconstructed UE source differs from release')


if __name__ == '__main__':
    if not LOCAL and not re.fullmatch(r'ghcr\.io/[a-z0-9._/-]+', REGISTRY):
        sys.exit('Expected a GHCR namespace or a loopback registry')
    if not shutil.which('oras'):
        sys.exit('Install ORAS CLI 1.2.3 or later')
    action, directory = sys.argv[1:]
    try:
        if action == 'publish':
            publish(Path(directory))
        elif action == 'pull':
            install(Path(directory), pull)
    except subprocess.CalledProcessError as exc:
        sys.exit(exc.stderr or str(exc))
