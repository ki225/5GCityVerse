"""Build the pinned gNB with multi-slice NG Setup and retained transport fixes.

Produces an OCI archive only; never imports images or changes running resources.
The separately commissioned UE image is intentionally untouched.
"""
import argparse
from importlib import import_module
import hashlib
import sys
import io
import json
import os
from pathlib import Path, PurePosixPath
import subprocess
import tarfile
ROOT = str(Path(__file__).resolve().parents[4])
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
from backend.onprem.images import oci_overlay as oci

_checks = import_module('backend.onprem.images.fru-gnb-image.capability_checks')
CAPABILITY, check_binary = _checks.CAPABILITY, _checks.check_binary

COMMIT = 'f5f7848585d69dabe2e2023de388833bb80e6581'
BASE = 'sha256:be15100a4ce6fa74161ee982657d3f61ff4438b11378160992a7b09a32682228'
GUARD = '786f94c8e4683314f6783905c1e5b4a680523722f783bc720136962df34352eb'
TAG = 'docker.io/cityverse/free-ran-ue:service-slices-v1'
PATCHES = {
    'fru-gnb-ngap-id-guard.patch': GUARD,
    'fru-gnb-initial-nas-length.patch': 'a40ef1d22e2d2b9d7f0d31ad9907d6bdada203319e071e0fe52b2a0c91c47852',
    'fru-gnb-pdu-timeout.patch': 'c5232f069224cdba152736f1f0fcd444eab52c556f58f2a9f9142973058a6ef1',
    'fru-gnb-uplink-order.patch': '1893ddbf80e5c8c5de8926637707dd1aee6caa7b2b0228e6bd5ed312fb44316b',
    'fru-gnb-service-slices.patch': '53b26b4141b1f02e9daf7a73da3e3d2888a2939fa6ef53399ebd10d0f4c1202a',
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-repo', type=Path, required=True)
    parser.add_argument('--base-oci', type=Path, required=True)
    parser.add_argument('--base-sha256', required=True)
    parser.add_argument('--go', type=Path, required=True)
    parser.add_argument('--module-cache', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    root = here.parents[3]
    patches = here.parent / 'patches'
    patch_files = [patches / name for name in PATCHES]
    correction = patch_files[-1]
    for patch in patch_files:
        if oci.file_sha256(patch) != PATCHES[patch.name]:
            raise ValueError('Reviewed patch checksum differs: ' + patch.name)
    if oci.file_sha256(args.base_oci) != args.base_sha256:
        raise ValueError('Exact base OCI checksum differs')
    environment = dict(os.environ, GOMODCACHE=str(args.module_cache.resolve()), GOTOOLCHAIN='local',
                       GOROOT=str(args.go.resolve().parent.parent),
                       GOMAXPROCS='2', CGO_ENABLED='0', GOOS='linux', GOARCH='amd64')
    version = subprocess.check_output([str(args.go), 'version'], text=True, env=environment)
    if version.strip() != 'go version go1.25.5 linux/amd64':
        raise ValueError('Exact Go 1.25.5 linux/amd64 toolchain required')
    archive = subprocess.check_output(['git', '-C', str(args.source_repo), 'archive', '--format=tar', COMMIT])
    out = args.output.resolve(); out.mkdir(parents=True, exist_ok=False)
    source = out / 'source'; source.mkdir()
    with tarfile.open(fileobj=io.BytesIO(archive)) as bundle:
        for member in bundle.getmembers():
            if PurePosixPath(member.name).is_absolute() or '..' in PurePosixPath(member.name).parts or not (member.isfile() or member.isdir()):
                raise ValueError('Unsafe source archive')
        bundle.extractall(source)
    subprocess.run(['git', 'init', '-q'], cwd=source, check=True)
    for patch in patch_files:
        # Git archive has LF source; normalize checkout EOL without changing
        # the raw reviewed artifact checksum recorded above.
        payload = patch.read_bytes().replace(b'\r\n', b'\n')
        subprocess.run(['git', 'apply', '--check', '-'], cwd=source, input=payload, check=True)
        subprocess.run(['git', 'apply', '-'], cwd=source, input=payload, check=True)
    def go(*command, log):
        with (out / log).open('w') as stream:
            return subprocess.run([str(args.go), *command], cwd=source, env=environment,
                                  stdout=stream, stderr=subprocess.STDOUT)
    go('test', '-v', '-p', '1', './gnb', './model', './cmd', '-count=1', '-timeout=180s', log='tests.log').check_returncode()
    go('mod', 'verify', log='module-verify.log').check_returncode()
    binary = out / 'free-ran-ue'
    go('build', '-p', '1', '-trimpath', '-buildvcs=false', '-ldflags=-s -w', '-o', str(binary), 'main.go', log='build.log').check_returncode()
    capability_proof = check_binary(binary, source, out)
    module = Path(oci.__file__).resolve()
    config_args = dict(base=args.base_oci, base_archive_sha=args.base_sha256,
        base_manifest=BASE, binary=binary, target='free-ran-ue/free-ran-ue',
        image='docker.io/cityverse/free-ran-ue', tag=TAG, patch=correction,
        created_by='cityverse service slice list; retained NGAP guard, NAS length, PDU timeout, ordered uplink',
        output=out / 'free-ran-ue-service-slices.oci.tar')
    result = oci.package('gnb', config_args)
    result.update(sourceRepository='https://github.com/free-ran-ue/free-ran-ue', sourceCommit=COMMIT,
        sourceArchiveSha256=hashlib.sha256(archive).hexdigest(), goVersion=version.strip(),
        schemaVersion='cityverse.native-image-capability/v1',
        capabilities=[CAPABILITY], capabilityProof=capability_proof,
        retainedGuardSha256=GUARD, correctionSha256=oci.file_sha256(correction), patchesSha256=PATCHES,
        sourceFilesSha256={str(f.relative_to(source)): oci.file_sha256(f) for f in sorted(source.rglob('*'))
                          if f.is_file() and '.git' not in f.relative_to(source).parts},
        recipeSha256={str(f.relative_to(root)): oci.file_sha256(f) for f in (Path(__file__), here / 'capability_checks.py', *patch_files, module)},
        testsPassed=True, imported=False, deployed=False)
    (out / 'build-receipt.json').write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
