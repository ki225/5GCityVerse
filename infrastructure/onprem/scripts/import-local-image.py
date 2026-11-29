#!/usr/bin/env python3
"""Import an approved local image and verify the names kubelet uses to start it."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tarfile


def import_image(archive, pinned, *, address='/run/containerd/containerd.sock'):
    if not re.fullmatch(r'docker\.io/cityverse/[a-z0-9._-]+@sha256:[a-f0-9]{64}', pinned):
        raise ValueError('Expected a pinned docker.io/cityverse repository and manifest digest')
    repo, digest = pinned.split('@')
    with tarfile.open(archive) as source:
        entries = json.load(source.extractfile('index.json'))['manifests']
        if any(row['digest'] != digest and any(key in row.get('annotations', {}) for key in (
                'io.containerd.image.name', 'org.opencontainers.image.ref.name')) for row in entries):
            raise ValueError('Archive includes another tagged image')
        manifest, = [row for row in entries if row['digest'] == digest]
        blob = source.extractfile('blobs/sha256/' + digest[7:]).read()
        if 'sha256:' + hashlib.sha256(blob).hexdigest() != digest or not json.loads(blob).get('layers'):
            raise ValueError('Archive manifest bytes differ from the approved image')
        annotations = manifest['annotations']
        raw_tag = annotations.get('io.containerd.image.name') or annotations['org.opencontainers.image.ref.name']
        canonical = 'docker.io/' + raw_tag if raw_tag.startswith('cityverse/') else raw_tag
        if not re.fullmatch(re.escape(repo) + r':[A-Za-z0-9_.-]+', canonical):
            raise ValueError('Archive tag is for a different repository')
    command = ['ctr', '--address', address, '-n', 'k8s.io', 'images']

    def inventory():
        result = subprocess.check_output(command + ['ls'], text=True)
        return {parts[0]: (parts[2], parts[-1].split(',')) for line in result.splitlines()[1:]
                if len(parts := line.split()) >= 4}

    records = inventory()
    aliases = (pinned, canonical)
    for ref in {*aliases, raw_tag}:
        if ref in records and records[ref][0] != digest:
            raise ValueError(f'Existing containerd alias points to another manifest: {ref}')
    subprocess.run(command + ['import', '--platform', 'linux/amd64', '--digests', str(archive)], check=True)
    records = inventory()
    source_tag = next((ref for ref in (raw_tag, canonical) if records.get(ref, (None,))[0] == digest), None)
    if not source_tag:
        raise ValueError('Imported archive tag did not resolve to the approved manifest')
    for ref in aliases:
        if ref not in records:
            subprocess.run(command + ['tag', source_tag, ref], check=True)
        elif records[ref][0] != digest:
            raise ValueError(f'Containerd alias changed while importing: {ref}')
        subprocess.run(command + ['label', ref, 'io.cri-containerd.image=managed'], check=True)
    final = inventory()
    for ref in aliases:
        actual, labels = final[ref]
        if actual != digest or 'io.cri-containerd.image=managed' not in labels:
            raise ValueError(f'Containerd did not preserve the expected manifest and managed label: {ref}')
    print(f'Imported {pinned} with canonical tag {canonical}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive', type=Path)
    parser.add_argument('pinned')
    args = parser.parse_args()
    import_image(args.archive.resolve(strict=True), args.pinned)
