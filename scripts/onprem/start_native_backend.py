"""Supervise local-only native evidence forwards and the single-worker backend.

Explicit kubeconfig/context only. No provisioning or UE request is performed.
Keep this process running; Ctrl-C terminates its own children and forwards.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import sqlite3
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
LAB = ROOT / '.cache' / 'kubeadm-lab'
FORWARDS = {
    'amf': ('cityverse-free5gc-amf-service', 8080, 18080),
    'smf': ('smf', 8000, 18081),
    'mongo': ('mongodb', 27017, 27018),
    'webui': ('webui-service', 5000, 15000),
    **{name: (f'upf-{name}-evidence', 9081, 19081 + index)
       for index, name in enumerate(('embb', 'urllc', 'mmtc', 'v2x'))},
}
POLICY_FORWARDS = {
    'pcf': ('cityverse-free5gc-pcf-service', 8080, 18082),
    'callback': ('cityverse-af-callback', 9082, 19092),
}
SMF_INVENTORY_IMAGE = 'docker.io/cityverse/free5gc-smf@sha256:9f221da946c513842d68e0bfb32effcfc9159a6d99a60aa74d847ff0640c398a'


def validate_smf_inventory_image(image):
    if not isinstance(image, str) or not re.fullmatch(
            r'docker\.io/cityverse/free5gc-smf@sha256:[0-9a-f]{64}', image):
        raise SystemExit('SMF inventory image must be an immutable cityverse/free5gc-smf digest')
    return image


def current_ue_generation(path):
    """Read the latest durable generation without starting a UE controller."""
    uri = path.resolve().as_uri() + '?mode=ro'
    connection = sqlite3.connect(uri, uri=True)
    try:
        row = connection.execute('SELECT MAX(id) FROM generations').fetchone()
    finally:
        connection.close()
    if not row or type(row[0]) is not int or row[0] < 1:
        raise RuntimeError('No durable UE generation for native observation')
    return row[0]


def read_smf_inventory_token(command, env):
    """Load the lab's approved bearer from Kubernetes without printing it."""
    try:
        raw = subprocess.check_output(command + ['get', 'secret', 'cityverse-smf-inventory', '-o', 'json'],
                                      env=env, text=True, timeout=20)
        encoded = json.loads(raw)['data']['token']
        token = base64.b64decode(encoded, validate=True).decode('ascii')
        if len(token) != 64 or not token.isalnum():
            raise ValueError('invalid token shape')
        return token
    except (KeyError, ValueError, UnicodeError, base64.binascii.Error, subprocess.CalledProcessError,
            subprocess.TimeoutExpired) as exc:
        raise SystemExit('Pinned SMF inventory Secret is unavailable or invalid') from None


def verify_pfcp_associations(kubectl, kubeconfig, context, namespace):
    """Refuse stale SMF association state after any UPF Pod restart."""
    script = ROOT / 'infrastructure' / 'onprem' / 'kubeadm' / 'pfcp_preflight.py'
    raw = subprocess.check_output([sys.executable, str(script), '--kubectl', str(kubectl),
        '--kubeconfig', str(kubeconfig), '--context', context, '--namespace', namespace],
        text=True, encoding='utf-8', timeout=120)
    proof = json.loads(raw)
    if set(proof.get('associations', {})) != {'upf-embb', 'upf-urllc', 'upf-mmtc', 'upf-v2x'}:
        raise RuntimeError('All four current-epoch PFCP associations must be proven')
    return proof


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--kubeconfig', type=Path, default=LAB / 'kubeconfig')
    parser.add_argument('--context', default='cityverse-kubeadm-lab')
    parser.add_argument('--namespace', default='free5gc-onprem')
    parser.add_argument('--python', type=Path, default=LAB / 'backend-venv' / 'Scripts' / 'python.exe')
    parser.add_argument('--credentials', type=Path, default=LAB / 'groups.json')
    parser.add_argument('--amf-local-port', type=int, default=18080,
                        help='Loopback AMF port; choose another port if the default is occupied')
    parser.add_argument('--enable-mutations', action='store_true')
    parser.add_argument('--enable-traffic', action='store_true', help='Enable the pinned UE traffic sidecar for future intents; submits no UE request')
    parser.add_argument('--enable-smf-inventory', action='store_true',
                        help='Use the pinned custom SMF and Secret-backed authoritative context inventory')
    parser.add_argument('--smf-inventory-image', default=SMF_INVENTORY_IMAGE,
                        help='Explicit immutable image digest expected for SMF inventory; defaults to the proven inventory-v2 image')
    parser.add_argument('--policy-forwards', action='store_true', help='Also expose the verified PCF service and callback health/admin transport on loopback; enables no policy action')
    parser.add_argument('--ue-timeout-seconds', type=int, choices=(900, 1800), default=900,
                        help='Bound for a new UE test attempt; never use to relabel or extend an existing failed attempt')
    parser.add_argument('--check-only', action='store_true')
    parser.add_argument('--capacity-gates', default='',
                        help='Private controller-only UE run: 2, 2-embb-ul, or 100,250,500; never opens a public API')
    parser.add_argument('--capacity-prior-100', type=Path,
                        help='Exact successful and native-cleaned 100 UE run required for a single 500 UE gate')
    parser.add_argument('--capacity-cleanup-from', type=Path,
                        help='Resume guarded cleanup of one failed private capacity evidence directory')
    parser.add_argument('--capacity-observe-output', type=Path,
                        help='Write a read-only native generation snapshot to this exact local JSON path')
    args = parser.parse_args(argv)
    expected_smf_image = validate_smf_inventory_image(args.smf_inventory_image)
    if bool(args.capacity_prior_100) != (args.capacity_gates == '500'):
        raise SystemExit('Single 500 capacity gate requires --capacity-prior-100; other modes must not supply it')
    if not 1024 <= args.amf_local_port <= 65535 or args.amf_local_port in {
            8000, *(entry[2] for name, entry in FORWARDS.items() if name != 'amf'),
            *(entry[2] for entry in POLICY_FORWARDS.values())}:
        raise SystemExit('AMF loopback port must be distinct and in 1024..65535')
    forwards = {**FORWARDS, **(POLICY_FORWARDS if args.policy_forwards else {})}
    forwards['amf'] = (*FORWARDS['amf'][:2], args.amf_local_port)
    kubectl = LAB / 'bin' / 'kubectl.exe'
    checksum = kubectl.with_suffix('.exe.sha256')
    for path in (args.kubeconfig, args.credentials, args.python, kubectl, checksum):
        if not path.is_file(): raise SystemExit(f'Required file missing: {path}')
    if hashlib.sha256(kubectl.read_bytes()).hexdigest() != checksum.read_text().strip().lower():
        raise SystemExit('Pinned kubectl checksum mismatch')
    env = dict(os.environ)
    # Inventory is supervisor-only: inherited values must never enable it without the CLI flag.
    for key in ('CITYVERSE_ONPREM_SMF_INVENTORY_ENABLED',
                'CITYVERSE_ONPREM_SMF_INVENTORY_IMAGE',
                'CITYVERSE_ONPREM_SMF_INVENTORY_URL',
                'CITYVERSE_ONPREM_SMF_INVENTORY_TOKEN'):
        env.pop(key, None)
    env['PATH'] = str(kubectl.parent) + os.pathsep + env.get('PATH', '')
    env['KUBECONFIG'] = str(args.kubeconfig.resolve())
    command = [str(kubectl), '--kubeconfig', env['KUBECONFIG'], '--context', args.context, '-n', args.namespace]
    services = json.loads(subprocess.check_output(command + ['get', 'services', '-o', 'json'], env=env, text=True, timeout=20))
    available = {item['metadata']['name']: {port['port'] for port in item['spec']['ports']} for item in services['items']}
    for service, remote, local in forwards.values():
        if remote not in available.get(service, set()):
            raise SystemExit(f'Required actual service/port absent: {service}:{remote}')
    verify_pfcp_associations(kubectl, args.kubeconfig.resolve(), args.context, args.namespace)
    inventory_token = read_smf_inventory_token(command, env) if args.enable_smf_inventory else None
    for local in [8000, *(entry[2] for entry in forwards.values())]:
        with socket.socket() as probe:
            try: probe.bind(('127.0.0.1', local))
            except OSError: raise SystemExit(f'Loopback port already occupied: {local}') from None
    env.update({
        'CITYVERSE_ONPREM_RUNTIME': 'kubeadm',
        'CITYVERSE_ONPREM_RAN_BACKEND': 'free-ran-ue',
        'CITYVERSE_ONPREM_EVIDENCE_MODE': 'native',
        'CITYVERSE_ONPREM_UE_MUTATIONS_ENABLED': str(args.enable_mutations).lower(),
        'CITYVERSE_ONPREM_TRAFFIC_ENABLED': str(args.enable_traffic).lower(),
        'CITYVERSE_ONPREM_UE_INIT_IMAGE': 'python:3.11-slim@sha256:e41613d42d4891e4930f79523f93f81bbc7632584ec65e36ab055f41a800b41e',
        'CITYVERSE_ONPREM_UE_TEMPO_MS': '500',
        'CITYVERSE_ONPREM_UE_BATCH_INTERVAL': '30',
        'CITYVERSE_ONPREM_UE_TIMEOUT': str(args.ue_timeout_seconds),
        'CITYVERSE_ONPREM_KUBE_CONTEXT': args.context,
        'CITYVERSE_ONPREM_NAMESPACE': args.namespace,
        'CITYVERSE_ONPREM_AMF_OAM_URL': f'http://127.0.0.1:{args.amf_local_port}',
        'CITYVERSE_ONPREM_SMF_OAM_URL': 'http://127.0.0.1:18081',
        'CITYVERSE_ONPREM_MONGO_URI': 'mongodb://127.0.0.1:27018',
        'CITYVERSE_ONPREM_MONGO_DATABASE': 'free5gc',
        'CITYVERSE_ONPREM_CREDENTIALS_FILE': str(args.credentials.resolve()),
        'CITYVERSE_ONPREM_UE_STATE_FILE': str(LAB / 'ue-state.sqlite3'),
        'CITYVERSE_ONPREM_UPF_EVIDENCE_URLS': json.dumps({name: f'http://127.0.0.1:{FORWARDS[name][2]}' for name in ('embb', 'urllc', 'mmtc', 'v2x')}),
    })
    if inventory_token is not None:
        env.update({
            'CITYVERSE_ONPREM_SMF_INVENTORY_ENABLED': 'true',
            'CITYVERSE_ONPREM_SMF_INVENTORY_IMAGE': expected_smf_image,
            'CITYVERSE_ONPREM_SMF_INVENTORY_URL': 'http://127.0.0.1:18081/nsmf-oam/v1/sm-contexts',
            'CITYVERSE_ONPREM_SMF_INVENTORY_TOKEN': inventory_token,
        })
    if args.check_only:
        print('Pinned client checksum, required files, actual service ports, four current-epoch PFCP associations and loopback ports verified.')
        return
    if sum(bool(value) for value in (args.capacity_gates, args.capacity_cleanup_from, args.capacity_observe_output)) > 1:
        raise SystemExit('Capacity run, cleanup recovery, and observation are mutually exclusive')
    if (args.capacity_gates or args.capacity_cleanup_from) and (not args.enable_mutations or not args.enable_traffic or not args.enable_smf_inventory):
        raise SystemExit('Capacity run requires mutations, traffic, and authoritative SMF inventory')
    children, logs = [], []
    flags = subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0
    try:
        for name, (service, remote, local) in forwards.items():
            log = (LAB / f'forward-{name}.log').open('a', encoding='utf-8'); logs.append(log)
            children.append(subprocess.Popen(command + ['port-forward', '--address', '127.0.0.1', f'service/{service}', f'{local}:{remote}'], env=env, stdout=log, stderr=log, creationflags=flags))
        deadline = time.monotonic() + 45
        for _, _, local in forwards.values():
            while True:
                if any(child.poll() is not None for child in children): raise RuntimeError('A forward exited; inspect private forward logs')
                try:
                    with socket.create_connection(('127.0.0.1', local), timeout=0.25): break
                except OSError:
                    if time.monotonic() > deadline: raise RuntimeError('Forward readiness timeout') from None
                    time.sleep(0.2)
        if args.capacity_gates or args.capacity_cleanup_from or args.capacity_observe_output:
            env['CITYVERSE_ONPREM_UE_TIMEOUT'] = '1800'
            if args.capacity_gates == '500':
                env['CITYVERSE_ONPREM_UE_BATCH_SIZE'] = '250'
            run = [str(args.python), str(ROOT / 'scripts' / 'onprem' / 'run_ue_capacity_private.py'),
                   '--gates', args.capacity_gates] + (
                   ['--prior-100-run', str(args.capacity_prior_100)] if args.capacity_prior_100 else []) if args.capacity_gates else [
                   str(args.python), str(ROOT / 'scripts' / 'onprem' / 'run_ue_capacity_private.py'),
                   '--cleanup-from', str(args.capacity_cleanup_from)] if args.capacity_cleanup_from else [
                   str(args.python), str(ROOT / 'scripts' / 'onprem' / 'observe_ue_native.py'),
                   '--generation', str(current_ue_generation(LAB / 'ue-state.sqlite3')),
                   '--output', str(args.capacity_observe_output)]
            capacity_log = (LAB / 'ue-capacity-worker.log').open('a', encoding='utf-8')
            logs.append(capacity_log)
            worker = subprocess.Popen(run, cwd=ROOT, env=env, stdout=capacity_log, stderr=capacity_log, creationflags=flags)
            children.append(worker)
            print('Private capacity controller started; evidence/DB forwards are loopback-only.', flush=True)
            while worker.poll() is None:
                if any(child.poll() is not None for child in children[:-1]):
                    worker.terminate()
                    raise RuntimeError('A native forward exited during capacity run')
                time.sleep(1)
            if worker.returncode:
                raise RuntimeError(f'Private capacity run exited {worker.returncode}')
            return
        log = (LAB / 'backend.log').open('a', encoding='utf-8'); logs.append(log)
        children.append(subprocess.Popen([str(args.python), '-m', 'uvicorn', 'backend.onprem.api.server:app', '--host', '127.0.0.1', '--port', '8000', '--workers', '1'], cwd=ROOT, env=env, stdout=log, stderr=log, creationflags=flags))
        print('Backend launched on 127.0.0.1:8000; evidence/DB forwards are loopback-only. No UE intent submitted.', flush=True)
        while all(child.poll() is None for child in children): time.sleep(1)
        raise RuntimeError('A supervised process exited; inspect private logs')
    except KeyboardInterrupt:
        pass
    finally:
        for child in reversed(children):
            if child.poll() is None: child.terminate()
        for child in children:
            try: child.wait(timeout=5)
            except subprocess.TimeoutExpired: child.kill(); child.wait(timeout=5)
        for log in logs: log.close()


if __name__ == '__main__':
    main()
