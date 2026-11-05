#!/usr/bin/env python3
"""Offline recovery of a failed pre-traffic resident scenario after full cleanup.

Default is read-only validation. Does not delete native resources or start UEs.
Requires the exact successful teardown receipt, retained Pod UID inventory, all
four existing databases and stopped owned services. No new database is created.
"""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'scripts/onprem'))
import service_launcher
from backend.onprem.operations.deployment.deleted_network_recovery import (
    check_native_absence, check_teardown, reconcile, sealed_json,
)


def existing(path):
    path = Path(path)
    if not path.is_absolute() or path.is_symlink() or not path.is_file():
        raise ValueError('Explicit absolute existing regular file required')
    return path.resolve(strict=True)


def receipt_flag(receipt, step, flag):
    matches = [r for r in receipt['steps'] if r['name'] == step]
    if len(matches) != 1:
        raise ValueError('Exact teardown step required')
    command = matches[0]['command']
    if command.count(flag) != 1:
        raise ValueError('Exact teardown command flag required')
    return command[command.index(flag) + 1]


def bound_record_paths(receipt, application_record, controller_record):
    def absolute(value):
        file = Path(value)
        return (file if file.is_absolute() else ROOT / file).resolve()
    if (application_record.resolve() != absolute(receipt_flag(receipt, 'stop-applications', '--state-file'))
            or controller_record.resolve() != absolute(receipt_flag(receipt, 'stop-controllers', '--state-file'))):
        raise ValueError('Service record differs from successful teardown command')
    control = json.loads(existing(controller_record).read_text())
    workspace = receipt_flag(receipt, 'stop-controllers', '--workspace')
    if control.get('status') != 'stopped' or Path(control.get('workspace', '')).resolve() != absolute(workspace):
        raise ValueError('Retained stopped controller record/workspace required')
    for name, port in (('upf', 28101), ('applications', 28102)):
        entry = control.get(name)
        if (not isinstance(entry, dict) or entry.get('port') != port
                or any(k not in entry for k in ('pid', 'pgrp', 'start_ticks', 'boot_id'))):
            raise ValueError('Exact retained controller identities/ports required')


def assert_stopped(application_record, controller_record):
    existing(controller_record)  # Controller stop retains its ownership record.
    for file in (application_record, controller_record):
        if file.exists():
            value = json.loads(existing(file).read_text())
            for record in value.values():
                if isinstance(record, dict) and 'pid' in record:
                    identity = {k: record[k] for k in ('pid', 'pgrp', 'start_ticks', 'boot_id')}
                    if service_launcher.owned(identity):
                        raise ValueError('Owned applications/controllers still running')
    for port in (8000, 28101, 28102):
        with socket.socket() as connection:
            connection.settimeout(0.2)
            if connection.connect_ex(('127.0.0.1', port)) == 0:
                raise ValueError('Backend/controller listener still active')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ('ue-state', 'round-state', 'population-state', 'intent-state', 'runtime-directory',
                 'application-record', 'controller-record', 'teardown-receipt', 'pod-inventory',
                 'backup-directory', 'receipt', 'kubeconfig'):
        p.add_argument('--' + name, type=Path, required=True)
    for name in ('teardown-sha256', 'inventory-sha256', 'context', 'namespace', 'old-namespace-uid', 'round-id', 'owner'):
        p.add_argument('--' + name, required=True)
    p.add_argument('--generation', type=int, required=True)
    p.add_argument('--kubectl', default='/usr/bin/kubectl', type=Path)
    p.add_argument('--crictl', default='/usr/bin/crictl', type=Path)
    p.add_argument('--apply', action='store_true')
    a = p.parse_args()
    if a.generation <= 0 or a.namespace != 'free5gc-onprem':
        p.error('Positive generation and dedicated free5gc-onprem namespace required')
    if any(not re.fullmatch('[0-9a-f]{64}', h) for h in (a.teardown_sha256, a.inventory_sha256)):
        p.error('Exact SHA-256 evidence digests required')
    paths = {key: existing(value) for key, value in (
        ('main', a.ue_state), ('scenario', a.round_state), ('population', a.population_state), ('intent', a.intent_state))}
    runtime = a.runtime_directory.resolve(strict=True)
    if (not a.runtime_directory.is_absolute() or a.runtime_directory.is_symlink()
            or runtime != paths['main'].parent or runtime.stat().st_mode & 0o077):
        p.error('Exact private native runtime directory required')
    if any(file.stat().st_mode & 0o077 for file in paths.values()):
        p.error('Private existing databases required')
    for output in (a.backup_directory, a.receipt):
        if not output.is_absolute() or output.exists() or output.is_symlink() or output.parent.stat().st_mode & 0o077:
            p.error('New private absolute output path required')
    receipt = sealed_json(existing(a.teardown_receipt), a.teardown_sha256)
    inventory = sealed_json(existing(a.pod_inventory), a.inventory_sha256)
    old_pods = check_teardown(receipt, inventory, context=a.context, namespace=a.namespace,
                              namespace_uid=a.old_namespace_uid, now=time.time())
    bound_record_paths(receipt, a.application_record, a.controller_record)
    if existing(a.pod_inventory) != Path(receipt.get('inventory', '')).resolve():
        p.error('Pod inventory differs from retained teardown evidence')
    expected_population = paths['main'].with_name(paths['main'].stem + '.population.db')
    if paths['population'] != expected_population:
        p.error('Population store must belong to the selected UE store')
    for key, name in (('main', 'CITYVERSE_ONPREM_UE_STATE_FILE'), ('scenario', 'CITYVERSE_ONPREM_ROUND_STATE_FILE'), ('intent', 'CITYVERSE_INTENT_STATE_FILE')):
        matches = [r for r in receipt.get('database_backups', []) if r.get('key') == name]
        if len(matches) != 1 or Path(matches[0]['original']).resolve() != paths[key]:
            p.error('Database path differs from retained teardown ownership')
    kubectl, crictl, kubeconfig = map(existing, (a.kubectl, a.crictl, a.kubeconfig))
    command = [str(kubectl), '--kubeconfig', str(kubeconfig), '--context', a.context]
    def call(parts):
        return json.loads(subprocess.check_output(parts, text=True, timeout=30))
    def native_check():
        bound_record_paths(receipt, a.application_record, a.controller_record)
        assert_stopped(a.application_record, a.controller_record)
        return check_native_absence(
            call(command + ['get', 'namespaces', '-o', 'json']),
            call(command + ['get', 'pods', '-A', '-o', 'json']),
            call([str(crictl), '--runtime-endpoint', 'unix:///run/containerd/containerd.sock', 'pods', '-o', 'json']),
            call([str(crictl), '--runtime-endpoint', 'unix:///run/containerd/containerd.sock', 'ps', '-a', '-o', 'json']),
            namespace=a.namespace, namespace_uid=a.old_namespace_uid, old_pods=old_pods)
    os.umask(0o077)
    # Reuse exactly the launcher's OS fence. Never create a missing lock as proof.
    with existing(runtime / 'backend-lifetime.lock').open('r+b') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = reconcile(paths, generation=a.generation, round_id=a.round_id, owner=a.owner,
                           old_pods=old_pods, proof_sha256=a.teardown_sha256,
                           inventory_sha256=a.inventory_sha256, namespace_uid=a.old_namespace_uid,
                           native_check=native_check, backup_directory=a.backup_directory, apply=a.apply)
        if a.apply:
            with a.receipt.open('x') as output:
                json.dump(result, output, indent=2)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
