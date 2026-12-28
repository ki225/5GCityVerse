#!/usr/bin/env python3
"""Drive the image builders declared in infrastructure/onprem/images.yaml.

  build-images.py list
  build-images.py plan   NAME --build-root DIR [--input KEY=VALUE ...]
  build-images.py build  NAME --build-root DIR [--input KEY=VALUE ...] --apply
  build-images.py values --build-root DIR [--hostname NODE] [--output FILE]

`plan`/`build` call the repo builder named in the manifest; `build` only runs
with --apply. Nothing is pushed, imported or deployed. `values` reads the
receipts under DIR/<name>/ (and, with --traced-nf-dir, the NF archives) and
writes an operational values overlay with the built digests, then prints (does
not run) the containerd import commands.
"""
import argparse
import hashlib
import json
import re
import shlex
import subprocess
import sys
import tarfile
from pathlib import Path

import yaml

CHART = Path(__file__).resolve().parents[1]
ROOT = CHART.parents[1]
MANIFEST = CHART / 'images.yaml'
DIGEST_REF = re.compile(r'^[^@\s]+@sha256:[0-9a-f]{64}$')
OTLP_ENDPOINT = re.compile(r'https?://(?:\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9._-]+):([0-9]{1,5})')


def fail(message, code=1):
    print('build-images: ' + message, file=sys.stderr)
    raise SystemExit(code)


def load():
    data = yaml.safe_load(MANIFEST.read_text(encoding='utf-8'))
    if data.get('schemaVersion') != 'cityverse.image-build/v1':
        fail('unsupported manifest schemaVersion', 2)
    return data['images']


def chart_images():
    values = yaml.safe_load((CHART / 'values.yaml').read_text(encoding='utf-8'))
    return values.get('images', {})


def get_image(images, name):
    if name not in images:
        fail('unknown image %r; known: %s' % (name, ', '.join(images)), 2)
    entry = images[name]
    if entry['kind'] != 'built':
        fail('%s is kind=%s; only kind=built images can be built here' % (name, entry['kind']), 2)
    return entry


def parse_inputs(pairs):
    result = {}
    for pair in pairs or []:
        key, sep, value = pair.partition('=')
        if not sep or not key:
            fail('--input must be KEY=VALUE: %r' % pair, 2)
        result[key] = value
    return result


def build_command(name, entry, inputs, out_dir):
    """Return (argv, problems). Problems are reported, not raised."""
    problems = []
    script = ROOT / entry['builder']['script']
    if not script.is_file():
        problems.append('builder script missing: %s' % entry['builder']['script'])
    else:
        commit = entry.get('upstream', {}).get('commit')
        if commit and commit not in script.read_text(encoding='utf-8'):
            problems.append('manifest commit %s is not the commit pinned in %s' % (commit, script.name))
    declared = entry.get('inputs', {})
    for key in inputs:
        if key not in declared:
            problems.append('unknown input %r for %s (declared: %s)' % (key, name, ', '.join(declared) or 'none'))
    argv = [sys.executable, str(script)]
    for flag, source in entry['builder']['args'].items():
        if 'input' in source:
            key = source['input']
            value = inputs.get(key)
            if value is None:
                problems.append('missing --input %s=...  (%s)' % (key, declared[key]['help']))
                value = '<%s>' % key
            elif declared[key]['kind'] == 'path' and not Path(value).exists():
                problems.append('input %s does not exist: %s' % (key, value))
            argv += [flag, value]
        elif 'output' in source:
            argv += [flag, str(out_dir)]
    return argv, problems


def cmd_list(args):
    images = load()
    pinned = chart_images()
    print('%-15s %-13s %-7s %s' % ('name', 'role', 'kind', 'chart value / digest source'))
    for name, entry in images.items():
        where = entry.get('chartValue') or '-'
        if entry['kind'] == 'pinned' and where.startswith('images.'):
            where += '  =  ' + str(pinned.get(where.split('.', 1)[1], '<not in values.yaml>'))
        print('%-15s %-13s %-7s %s' % (name, entry['role'], entry['kind'], where))


def cmd_plan_or_build(args, apply):
    entry = get_image(load(), args.name)
    out_dir = Path(args.build_root).resolve() / args.name
    argv, problems = build_command(args.name, entry, parse_inputs(args.input), out_dir)
    print('Image %s (%s)' % (args.name, entry.get('description', '').strip().split('\n')[0]))
    print('Command:\n  ' + ' '.join(argv))
    for problem in problems:
        print('PROBLEM: ' + problem, file=sys.stderr)
    if not apply:
        print('Read-only plan; add --apply to run the builder.' if not problems else 'Fix the problems above first.')
        return 1 if problems else 0
    if problems:
        fail('refusing to build with the problems above', 2)
    if out_dir.exists():
        fail('output already exists (the builder refuses to overwrite): %s' % out_dir, 2)
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    return subprocess.run(argv, cwd=ROOT).returncode


def nest(dotted, value):
    node = value
    for part in reversed(dotted.split('.')):
        node = {part: node}
    return node


def merge(target, source):
    for key, value in source.items():
        if isinstance(value, dict):
            merge(target.setdefault(key, {}), value)
        else:
            target[key] = value


def import_command(archive, ref):
    script = CHART / 'scripts' / 'import-local-image.py'
    return shlex.join(['sudo', 'python3', str(script), str(archive), ref])


def docker_save_digest(path, nf, tags):
    """Verify the one manifest a `docker save` archive holds for a tag; return (archive, digest, tag)."""
    names = {'docker.io/cityverse/%s:%s' % (nf, tag): tag for tag in tags}
    archive = Path(path).resolve(strict=True)
    with tarfile.open(archive) as image:
        index = json.load(image.extractfile('index.json'))
        rows = [row for row in index['manifests']
                if row.get('annotations', {}).get('io.containerd.image.name') in names]
        if len(rows) != 1 or not re.fullmatch(r'sha256:[0-9a-f]{64}', rows[0]['digest']):
            fail('expected one OCI manifest for ' + ' or '.join(names), 2)
        digest, tag = rows[0]['digest'], names[rows[0]['annotations']['io.containerd.image.name']]
        content = image.extractfile('blobs/sha256/' + digest.split(':')[1]).read()
        if 'sha256:' + hashlib.sha256(content).hexdigest() != digest or not json.loads(content).get('layers'):
            fail('archive manifest is invalid for ' + tag, 2)
        config = json.loads(content)['config']['digest']
        blob = image.extractfile('blobs/sha256/' + config.split(':')[1]).read()
        if ('sha256:' + hashlib.sha256(blob).hexdigest() != config or
                json.loads(blob)['config'].get('Labels', {}).get('io.cityverse.nftrace') != nf + '/v1'):
            fail('expected a traced ' + nf + ' archive from make image-nf', 2)
    return archive, digest, tag


def cmd_values(args):
    if args.require_serving_cell_identity and not args.native_pair_dir:
        fail('--require-serving-cell-identity requires --native-pair-dir', 2)
    # Without a traced directory, the PCF needs its matching AMF, SMF and UE pair named explicitly.
    if args.managed_pcf_archive is not None and not args.traced_nf_dir:
        # Local policy (not a 3GPP requirement): dynamic PCC is only deployed with the N1 Content-ID fixed AMF.
        if args.managed_amf_archive is None:
            fail('--managed-pcf-archive requires --managed-amf-archive', 2)
        if not args.managed_smf_archive or not args.native_pair_dir:
            fail('--managed-pcf-archive requires --managed-smf-archive and --native-pair-dir', 2)
    if args.enable_pcc and not (args.native_pair_dir and args.traced_nf_dir):
        fail('--enable-pcc requires --native-pair-dir and --traced-nf-dir', 2)
    # TS 23.502 §4.3.3.2: PCC needs both ends of the simulated N1/N2 modification procedure.
    enable_pcc = args.enable_pcc or args.managed_pcf_archive is not None
    if enable_pcc and not args.native_pair_dir:
        fail('dynamic PCC requires --native-pair-dir', 2)
    overlay, commands, seen = {}, [], 0
    if args.nf_otlp_endpoint is not None:
        # Scheme, host and port only, so no secret can reach the overlay; the value is never echoed.
        match = OTLP_ENDPOINT.fullmatch(args.nf_otlp_endpoint)
        if not match or not 0 < int(match[1]) <= 65535:
            fail('--nf-otlp-endpoint must be http(s)://host:port without credentials, path, query or fragment', 2)
        overlay['nfOtlpEndpoint'] = args.nf_otlp_endpoint
    if args.traffic_manager_archive:
        archive = Path(args.traffic_manager_archive).resolve(strict=True)
        with tarfile.open(archive) as image:
            manifest, = json.load(image.extractfile('index.json'))['manifests']
            digest = manifest['digest']
            tag = manifest.get('annotations', {}).get('org.opencontainers.image.ref.name', '')
            if not re.fullmatch(r'(?:docker.io/)?cityverse/traffic-manager:[A-Za-z0-9_.-]+', tag):
                fail('expected a traffic manager OCI export', 2)
            if not re.fullmatch(r'sha256:[0-9a-f]{64}', digest):
                fail('traffic manager OCI manifest digest is invalid', 2)
            blob = image.extractfile('blobs/sha256/' + digest[7:]).read()
            if 'sha256:' + hashlib.sha256(blob).hexdigest() != digest or not json.loads(blob).get('layers'):
                fail('traffic manager OCI manifest is invalid', 2)
        ref = 'docker.io/cityverse/traffic-manager@' + digest
        merge(overlay, nest('images.traffic', ref))
        commands.append(import_command(archive, ref))
    images = load()
    pcc = images['nf']['pccArchives']
    explicit = {'smf': args.managed_smf_archive, 'amf': args.managed_amf_archive, 'pcf': args.managed_pcf_archive}
    for nf, tag in images['nf']['archives'].items():
        path, name, tags = explicit.get(nf), nf, [tag]
        if path is None and not args.traced_nf_dir:
            continue
        if enable_pcc and nf in pcc:
            name, tags = 'managed-' + nf, [pcc[nf]]
        elif path is not None and nf in pcc:
            tags.append(pcc[nf])  # only an explicitly named AMF may be the N1 Content-ID fixed one
        if path is None:
            path = Path(args.traced_nf_dir) / (name + '.tar')
        repository = 'docker.io/cityverse/' + nf
        archive, digest, tag = docker_save_digest(path, nf, tags)
        ref = repository + '@' + digest
        if nf in ('smf', 'nssf', 'upf'):
            merge(overlay, nest('images.' + nf, ref))
        else:
            # The free5GC subchart takes name and tag separately and renders name:tag.
            merge(overlay, nest('free5gc.free5gc-%s.%s.image' % (nf, nf),
                                {'name': repository, 'tag': tag + '@' + digest}))
        commands.append(import_command(archive, ref))
    for name, entry in images.items():
        if entry['kind'] != 'built' or not entry.get('receipt'):
            continue
        if args.native_pair_dir and name != 'ue':
            continue
        directory = Path(args.native_pair_dir) if args.native_pair_dir else Path(args.build_root) / name
        receipt_path = directory / entry['receipt']
        if not receipt_path.is_file():
            continue
        seen += 1
        receipt = json.loads(receipt_path.read_text(encoding='utf-8'))
        ref = receipt.get('image', '')
        if not DIGEST_REF.match(ref) or not ref.startswith(entry['repository'] + '@'):
            fail('%s receipt image %r does not match %s@sha256:<digest>' % (name, ref, entry['repository']), 2)
        commit = entry.get('upstream', {}).get('commit')
        if commit and receipt.get('sourceCommit') not in (None, commit):
            fail('%s receipt was built from %s, manifest pins %s' % (name, receipt.get('sourceCommit'), commit), 2)
        if args.native_pair_dir:
            # Full OCI/source/config verification runs in the native post-renderer.
            if (receipt.get('mode') != 'registration' or
                    'cityverse.ue-nssai-authorization/v1' not in receipt.get('capabilities', ()) or
                    ref.rsplit('@', 1)[1] != receipt.get('manifestDigest')):
                fail('expected the registration pair receipt with NSSAI authorization', 2)
            if args.require_serving_cell_identity and receipt.get('patchesSha256',{}).get('fru-gnb-serving-cell.patch') != 'c14ca2e5b67b811b468cc99ee35baf124189b61bc12f32c4180a8c9748abf30b':
                fail('Build the current registration pair to obtain distinct NGAP cell identities', 2)
            if enable_pcc:
                patch = ROOT / 'backend/onprem/images/patches/fru-dynamic-qos.patch'
                if receipt.get('patchesSha256', {}).get(patch.name) != hashlib.sha256(patch.read_bytes()).hexdigest():
                    fail('Dynamic PCC requires a current gNB/UE pair. Rebuild with make image-ue in a fresh BUILD directory.', 2)
            merge(overlay, nest('images.gnb', ref))
        if entry.get('chartValue'):
            merge(overlay, nest(entry['chartValue'], ref))
        archive = receipt.get('archive')
        if args.native_pair_dir:
            archive = directory.resolve() / entry['artifact']
            if not archive.is_file():
                fail('registration pair archive missing: %s' % archive, 2)
        if archive and entry.get('tag'):
            commands.append(import_command(archive, ref))
    if not seen:
        fail('no build receipt found under %s' % (args.native_pair_dir or args.build_root), 1)
    if args.hostname:
        # render.sh --values REPLACES the default Ubuntu overlay (value.yaml),
        # so start from it with this node's hostname and add the built digests.
        base = yaml.safe_load((CHART / 'value.yaml').read_text(encoding='utf-8')
                              .replace('CITYVERSE_LOCAL_HOSTNAME', args.hostname))
        merge(base, overlay)
        overlay = base
    text = ('# Generated by build-images.py from build receipts. Pass to render.sh --values.\n'
            + yaml.safe_dump(overlay, sort_keys=True, default_flow_style=False))
    if args.output:
        Path(args.output).write_text(text, encoding='utf-8')
        print('Wrote %s' % args.output)
    else:
        print(text, end='')
    print('\nRun on the target node to import and verify the canonical tag and digest:', file=sys.stderr)
    print('\n'.join(commands), file=sys.stderr)
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('list')
    for command in ('plan', 'build'):
        p = sub.add_parser(command)
        p.add_argument('name')
        p.add_argument('--build-root', required=True)
        p.add_argument('--input', action='append', metavar='KEY=VALUE')
        if command == 'build':
            p.add_argument('--apply', action='store_true')
    p = sub.add_parser('values')
    receipt_source = p.add_mutually_exclusive_group(required=True)
    receipt_source.add_argument('--build-root')
    receipt_source.add_argument('--native-pair-dir', help='Directory produced by build ue; select the registration pair for gNB and UE')
    p.add_argument('--require-serving-cell-identity',action='store_true',
                   help='Require the reviewed gNB cell identity fix for multi-gNB deployment')
    p.add_argument('--output')
    p.add_argument('--hostname', help='Kubernetes node hostname; include the default Ubuntu overlay for it')
    p.add_argument('--managed-smf-archive', help='OCI archive from docker save cityverse/smf:managed-session-qos')
    p.add_argument('--managed-pcf-archive', help='OCI archive from docker save cityverse/pcf:dynamic-pcc; omit to keep the stock PCF')
    p.add_argument('--managed-amf-archive', help='OCI archive from docker save of the N1 Content-ID fixed AMF; required with --managed-pcf-archive')
    p.add_argument('--traced-nf-dir',
                   help='Directory of <nf>.tar archives written by nf-tracing/build.py')
    p.add_argument('--enable-pcc', action='store_true',
                   help='Select managed-amf.tar and managed-pcf.tar; require a UE pair that handles dynamic PCC')
    p.add_argument('--nf-otlp-endpoint', help='http(s)://host:port written to the overlay as nfOtlpEndpoint')
    p.add_argument('--traffic-manager-archive', help='OCI archive from the source-built patched traffic manager')
    args = parser.parse_args()
    if args.command == 'list':
        return cmd_list(args)
    if args.command == 'values':
        return cmd_values(args)
    return cmd_plan_or_build(args, apply=args.command == 'build' and args.apply)


if __name__ == '__main__':
    raise SystemExit(main() or 0)
