"""Export exact worker scripts and build a static Linux manager (no downloads)."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.onprem.traffic_manager.worker_scripts import export_scripts
from backend.onprem.traffic_manager.iperf_build import build_iperf3


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--export-only', action='store_true')
    parser.add_argument('--iperf3-source', type=Path,
                        help='Optional pinned ESnet 3.21 tarball; builds the Linux single-listener binary')
    args = parser.parse_args()
    directory = ROOT / 'backend/onprem/traffic_manager'
    digests = export_scripts(directory)
    if not args.export_only:
        cache = ROOT / '.tmp/traffic-manager-build'
        cache.mkdir(parents=True, exist_ok=True)
        environment = dict(os.environ, GOOS='linux', GOARCH='amd64', CGO_ENABLED='0',
                           GOCACHE=str(cache / 'cache'), GOTMPDIR=str(cache), GOTOOLCHAIN='local')
        subprocess.run(['go', 'build', '-trimpath', '-ldflags=-s -w',
                        '-o', 'cityverse-traffic-manager', '.'], cwd=directory,
                       env=environment, check=True)
    result = {'scripts': digests, 'built': not args.export_only}
    if args.iperf3_source:
        result['iperf3'] = build_iperf3(args.iperf3_source, directory)
    print(json.dumps(result))


if __name__ == '__main__':
    main()
