"""Overlay pinned, source-built iperf on the exact supported FreeRAN UE base.

Produces a new OCI artifact, never imports/deploys it or invokes UE main/traffic.
The native driver, launcher files and runtime configuration remain unchanged.
"""
import argparse, hashlib, sys, json, subprocess
from pathlib import Path

ROOT=Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT))
from backend.onprem.images import oci_overlay as oci

BASE='sha256:1b6d966a0016df5f543f3b132d9ae704946feb87bc79fd5540bde37f6d5af55c'
SOURCE='dd289b6700d3bc33eda7fa3ce6db217d6ca42239edbcb2e7f152bf7bf5c8a5aa'


def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()


def validate_binary_receipt(binary, receipt):
    value=json.loads(receipt.read_text())
    here=ROOT/'backend/onprem/traffic_manager'
    if (value.get('sourceSha256')!=SOURCE or value.get('binarySha256')!=sha(binary)
            or value.get('patchSha256')!=sha(here/'patches/iperf3-3.21-single-udp-listener.patch')
            or value.get('accountingClockPatchSha256')!=sha(here/'patches/iperf3-3.21-accounting-clock.patch')
            or not value.get('version','').startswith('iperf 3.21 ')):
        raise ValueError('Exact pinned iperf source, both patches and binary receipt required')
    return value


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for key in ('base-oci','iperf3','iperf-build-receipt','output'):
        parser.add_argument('--'+key,type=Path,required=True)
    parser.add_argument('--base-sha256',required=True)
    args=parser.parse_args()
    if not args.output.is_absolute() or args.output.exists() or args.output.parent.is_symlink():
        parser.error('New absolute artifact directory required')
    receipt=validate_binary_receipt(args.iperf3,args.iperf_build_receipt)
    kind=subprocess.check_output(['file',str(args.iperf3)],text=True,timeout=5)
    if 'statically linked' not in kind and 'static-pie linked' not in kind:
        raise ValueError('Static Linux iperf binary required')
    tool = Path(oci.__file__).resolve()
    args.output.mkdir()
    config_args=dict(base=args.base_oci,base_archive_sha=args.base_sha256,base_manifest=BASE,
        binary=args.iperf3,target='usr/local/bin/iperf3',image='docker.io/cityverse/free-ran-ue',
        tag='docker.io/cityverse/free-ran-ue:stageA-iperf-20261105',
        patch=ROOT/'backend/onprem/traffic_manager/patches/iperf3-3.21-accounting-clock.patch',
        created_by='cityverse pinned iperf3.21 single-listener and accounting-clock; original UE driver unchanged',
        output=args.output/'free-ran-ue-iperf.oci.tar')
    result=oci.package('ue-iperf', config_args)
    # The existing packager validates every inherited layer and appends exactly
    # one executable file. Assert no launcher/config/environment drift as well.
    def config(path):
        entries=oci.archive_entries(path)
        index=json.loads(entries['index.json'])
        manifest=json.loads(oci.blob(entries,index['manifests'][0]))
        return json.loads(oci.blob(entries,manifest['config']))
    before,after=config(args.base_oci),config(config_args['output'])
    oldcfg,newcfg=before.get('config',{}),after.get('config',{})
    assert {k:v for k,v in oldcfg.items() if k!='Labels'}=={k:v for k,v in newcfg.items() if k!='Labels'}
    allowed={'cityverse.base.digest','cityverse.patch.sha256','cityverse.binary.sha256'}
    assert {k:v for k,v in oldcfg.get('Labels',{}).items() if k not in allowed}=={k:v for k,v in newcfg.get('Labels',{}).items() if k not in allowed}
    assert after['rootfs']['diff_ids'][:-1]==before['rootfs']['diff_ids']
    result.update(iperf_build=receipt,driver_and_launcher_unchanged=True,
        inherited_runtime_config_unchanged=True,only_overlay_path='usr/local/bin/iperf3',
        recipe_sha256=sha(Path(__file__)),packager_sha256=sha(tool),imported=False,deployed=False,ue_or_traffic_started=False)
    (args.output/'build-receipt.json').write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result,indent=2))


if __name__=='__main__':main()
