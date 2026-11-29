#!/usr/bin/env python3
"""Validate immutable rendered workload images and emit a credential-free list."""
import argparse
import json
from pathlib import Path
import re

import yaml


def inventory(documents):
    result = []
    for document in documents:
        if not isinstance(document, dict):
            continue
        kind = document.get('kind')
        spec = document.get('spec', {})
        if kind == 'CronJob':
            spec = spec.get('jobTemplate', {}).get('spec', {}).get('template', {}).get('spec', {})
        elif kind in {'Deployment', 'StatefulSet', 'DaemonSet', 'Job', 'ReplicaSet'}:
            spec = spec.get('template', {}).get('spec', {})
        elif kind != 'Pod':
            continue
        metadata = document.get('metadata', {})
        for field in ('initContainers', 'containers'):
            for container in spec.get(field, []):
                image = container.get('image')
                if not isinstance(image, str) or not re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', image):
                    raise ValueError(f"{kind}/{metadata.get('name')}/{container.get('name')}: image must use an immutable SHA-256 digest")
                result.append({
                    'kind': kind, 'namespace': metadata.get('namespace'),
                    'workload': metadata.get('name'), 'container': container.get('name'),
                    'init': field == 'initContainers', 'image': image,
                })
    if not result:
        raise ValueError('Rendered manifests contain no workload images')
    return sorted(result, key=lambda row: (row['kind'], row['workload'], row['init'], row['container']))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('manifest', type=Path)
    args = parser.parse_args()
    try:
        rows = inventory(yaml.safe_load_all(args.manifest.read_text()))
    except (ValueError, OSError, yaml.YAMLError) as exc:
        parser.exit(1, f'{exc}\n')
    print(json.dumps({'schemaVersion': 'cityverse.rendered-images/v1', 'images': rows}, indent=2))


if __name__ == '__main__':
    main()
