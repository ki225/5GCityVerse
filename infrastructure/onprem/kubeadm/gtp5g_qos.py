"""Official node-wide gtp5g switch. Live callers must own a maintenance fence."""
import argparse
import json
import os
from pathlib import Path
import re
import socket
import subprocess

NODE = 'cv5g-upf'
VERSION = '0.10.1'
QOS = Path('/proc/gtp5g/qos')
MODULE = Path('/sys/module/gtp5g/version')
BOOT = Path('/proc/sys/kernel/random/boot_id')


def assert_no_gtp5g_devices():
    """Kubelet inactivity alone cannot exclude restored containerd workloads."""
    handles = {}
    for process in Path('/proc').iterdir():
        if process.name.isdigit():
            path = process / 'ns/net'
            try:
                handles.setdefault(os.stat(path).st_ino, str(path))
            except FileNotFoundError:
                continue  # The process exited before we observed its namespace.
    for path in Path('/run/netns').glob('*'):
        handles.setdefault(os.stat(path).st_ino, str(path))
    if not handles:
        raise RuntimeError('No network namespaces observed at boot')
    for path in handles.values():
        result = subprocess.run(['nsenter', '--net=' + path, 'ip', '-j', '-d', 'link', 'show', 'type', 'gtp5g'],
                                capture_output=True, text=True, check=True, timeout=5)
        links = json.loads(result.stdout)
        if not isinstance(links, list) or links:
            raise RuntimeError('Boot QoS requires zero gtp5g devices in all host namespaces')


def observe():
    if socket.gethostname() != NODE:
        raise RuntimeError('QoS control is restricted to cv5g-upf')
    version = MODULE.read_text(encoding='ascii').strip()
    if version != VERSION:
        raise RuntimeError('Expected loaded gtp5g 0.10.1')
    with QOS.open('rb') as handle:
        raw = handle.read(65)
    if len(raw) > 64 or re.fullmatch(rb'QoS Enable: [01]\n?', raw) is None:
        raise RuntimeError('Malformed QoS readback')
    return {'node': NODE, 'moduleVersion': version, 'bootId': BOOT.read_text(encoding='ascii').strip(),
            'readback': raw.decode('ascii').strip(), 'value': int(raw.decode('ascii').strip()[-1]),
            'scope': 'kernel-module', 'qosEffectClaimed': False}


def set_value(value, expected, *, boot=False):
    if type(value) is not int or value not in (0, 1) or type(expected) is not int or expected not in (0, 1):
        raise ValueError('Explicit 0 or 1 required')
    if boot:
        check = subprocess.run(['systemctl', 'is-active', 'kubelet.service'], capture_output=True, text=True, timeout=5)
        if check.returncode != 3 or check.stdout.strip() != 'inactive':
            raise RuntimeError('Boot configuration requires kubelet not running')
    before = observe()
    if before['value'] != expected and not (boot and before['value'] == value):
        raise RuntimeError('QoS compare-before-write failed')
    if before['value'] == value:
        return {'changed': False, 'before': before, 'after': before}
    if boot:
        assert_no_gtp5g_devices()
    with QOS.open('wb', buffering=0) as handle:
        if handle.write(str(value).encode('ascii')) != 1:
            raise RuntimeError('Incomplete QoS write')
    after = observe()
    if any(before[key] != after[key] for key in ('node', 'moduleVersion', 'bootId')) or after['value'] != value:
        raise RuntimeError('QoS write/readback identity mismatch')
    return {'changed': True, 'before': before, 'after': after}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='action', required=True)
    sub.add_parser('status')
    setting = sub.add_parser('set')
    setting.add_argument('--value', type=int, choices=(0, 1), required=True)
    setting.add_argument('--expected', type=int, choices=(0, 1), required=True)
    setting.add_argument('--boot', action='store_true')
    args = parser.parse_args(argv)
    result = observe() if args.action == 'status' else set_value(args.value, args.expected, boot=args.boot)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
