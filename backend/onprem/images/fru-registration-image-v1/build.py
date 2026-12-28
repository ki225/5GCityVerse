"""Build the pinned Free-RAN-UE image shared by gNB and UE offline.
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

_checks = import_module('backend.onprem.images.fru-registration-image-v1.capability_checks')
CAPABILITY, NSSAI_CAPABILITY = _checks.CAPABILITY, _checks.NSSAI_CAPABILITY
check_binary = _checks.check_binary

COMMIT = 'f5f7848585d69dabe2e2023de388833bb80e6581'
BASE = 'sha256:26b22fa3048f3107260999786a460b0c7743f5412f761397e14206b26f69f4c4'
PATCHES = {
    'fru-gnb-ngap-id-guard.patch': '786f94c8e4683314f6783905c1e5b4a680523722f783bc720136962df34352eb',
    'fru-gnb-initial-nas-length.patch': 'a40ef1d22e2d2b9d7f0d31ad9907d6bdada203319e071e0fe52b2a0c91c47852',
    'fru-gnb-pdu-timeout.patch': 'c5232f069224cdba152736f1f0fcd444eab52c556f58f2a9f9142973058a6ef1',
    'fru-gnb-uplink-order.patch': '1893ddbf80e5c8c5de8926637707dd1aee6caa7b2b0228e6bd5ed312fb44316b',
    'fru-gnb-service-slices.patch': '53b26b4141b1f02e9daf7a73da3e3d2888a2939fa6ef53399ebd10d0f4c1202a',
    'fru-registration-v1.patch': '8fe1aa39fef9998f19aaa4487881180644572aab460641f05b06e321ff17aa16',
    'fru-membership-v1.patch': 'be3dbe0a3a8c88337ef71ac17f79dc50df38c9e070265f8432569d20cf672809',
    'fru-registration-nssai-v1.patch': '5931c5dfb3ec550dacd4d13b0bea99fc30374a3f42d4322a199b92deb4a1dca6',
    'fru-gnb-serving-cell.patch': 'c14ca2e5b67b811b468cc99ee35baf124189b61bc12f32c4180a8c9748abf30b',
    'fru-multi-upf.patch': 'c230283e89e1dd19900b5da23415efc2a200681ff48333b96e42c280e741b030',
    'fru-ue-reconnect.patch': 'ed5347c9de225d51a66ebad7483dbb5dc7bef876efd63bbb43f6a2953f905c11',
    'fru-dynamic-qos.patch': '6a067cb8efa883444d96f36f5ed8e662f242e788a9f489ed9bfa2e04e75579a4',
}


def prepare_source(repo, source):
    archive = subprocess.check_output(['git', '-C', str(repo), 'archive', '--format=tar', COMMIT])
    source.mkdir()
    with tarfile.open(fileobj=io.BytesIO(archive)) as bundle:
        for member in bundle.getmembers():
            if PurePosixPath(member.name).is_absolute() or '..' in PurePosixPath(member.name).parts or not (member.isfile() or member.isdir()):
                raise ValueError('Unsafe source archive')
        bundle.extractall(source)
    subprocess.run(['git', 'init', '-q'], cwd=source, check=True)
    patch_files = [Path(__file__).resolve().parent.parent / 'patches' / name for name in PATCHES]
    for patch in patch_files:
        if oci.file_sha256(patch) != PATCHES[patch.name]:
            raise ValueError('Reviewed patch checksum differs: ' + patch.name)
        payload = patch.read_bytes().replace(b'\r\n', b'\n')
        subprocess.run(['git', 'apply', '--check', '-'], cwd=source, input=payload, check=True)
        subprocess.run(['git', 'apply', '-'], cwd=source, input=payload, check=True)
    return hashlib.sha256(archive).hexdigest(), patch_files


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('source-repo', 'base-oci', 'go', 'module-cache', 'output'):
        parser.add_argument('--' + name, type=Path, required=True)
    parser.add_argument('--base-sha256', required=True)
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    root = here.parents[3]
    if oci.file_sha256(args.base_oci) != args.base_sha256:
        raise ValueError('Exact base OCI checksum differs')
    env = dict(os.environ, GOROOT=str(args.go.resolve().parent.parent), GOMODCACHE=str(args.module_cache.resolve()),
               GOTOOLCHAIN='local', GOPROXY='off', GOSUMDB='off', GOFLAGS='-mod=readonly',
               GOMAXPROCS='2', CGO_ENABLED='0', GOOS='linux', GOARCH='amd64')
    version = subprocess.check_output([str(args.go), 'version'], env=env, text=True).strip()
    if version != 'go version go1.25.5 linux/amd64':
        raise ValueError('Exact Go 1.25.5 linux/amd64 required')
    out = args.output.resolve(); out.mkdir(parents=True, exist_ok=False)
    source = out / 'source'
    source_hash, patch_files = prepare_source(args.source_repo, source)
    def go(*command, log):
        with (out / log).open('w') as stream:
            subprocess.run([str(args.go), *command], env=env, cwd=source,
                           stdout=stream, stderr=subprocess.STDOUT, check=True)
    go('test', '-v', '-p', '1', './ue', './gnb', './model', './cmd', '-count=1', '-timeout=180s', log='tests.log')
    env['CGO_ENABLED'] = '1'
    go('test', '-race', '-v', '-p', '1', './gnb', '-run', 'TestMembership|TestDeferred', '-count=1', '-timeout=180s', log='membership-race-tests.log')
    go('test', '-race', '-v', '-p', '1', './ue', '-run', 'TestNSSAI|TestManaged', '-count=1', '-timeout=180s', log='nssai-race-tests.log')
    env['CGO_ENABLED'] = '0'
    go('mod', 'verify', log='module-verify.log')
    binary = out / 'free-ran-ue'
    go('build', '-p', '1', '-trimpath', '-buildvcs=false', '-ldflags=-s -w', '-o', str(binary), 'main.go', log='build.log')
    proof = check_binary(binary, source, out)
    package_path = Path(oci.__file__).resolve()
    config_args = dict(base=args.base_oci, base_archive_sha=args.base_sha256, base_manifest=BASE,
        binary=binary, target='free-ran-ue/free-ran-ue', image='docker.io/cityverse/free-ran-ue',
        tag='docker.io/cityverse/free-ran-ue:registration-v1-nssai', patch=here.parent/'patches'/'fru-registration-nssai-v1.patch',
        created_by='cityverse explicit registration-only UE and deferred gNB PDU lifecycle',
        output=out / 'free-ran-ue-registration.oci.tar')
    result = oci.package('registration', config_args)
    result.update(schemaVersion='cityverse.native-image-capability/v1', sourceCommit=COMMIT,
        sourceRepository='https://github.com/free-ran-ue/free-ran-ue', goVersion=version,
        sourceArchiveSha256=source_hash, patchesSha256=PATCHES,
        capabilities=[CAPABILITY, 'cityverse.free-ran-gnb.snssai-list/v1', 'cityverse.free-ran-gnb.deferred-pdu/v1', 'cityverse.ran-membership/v1', NSSAI_CAPABILITY],
        membershipRaceTestsPassed=True, nssaiAuthorizationRaceTestsPassed=True,
        capabilityProof=proof, testsPassed=True, imported=False, deployed=False, imageRuntimeTested=False,
        sourceFilesSha256={str(f.relative_to(source)): oci.file_sha256(f) for f in sorted(source.rglob('*'))
                          if f.is_file() and '.git' not in f.relative_to(source).parts},
        recipeSha256={str(f.relative_to(root)): oci.file_sha256(f) for f in (Path(__file__), here/'capability_checks.py', package_path, *patch_files)})
    (out / 'build-receipt.json').write_text(json.dumps(result, indent=2)+'\n')
    print(json.dumps({k: result.get(k) for k in ('manifestDigest', 'binarySha256', 'archiveSha256', 'image')}))


if __name__ == '__main__': main()
