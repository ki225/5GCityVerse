"""Fail-closed no-NIC boot candidate for separately reviewed staged guests.

No production enable verifier is installed. Planning is read-only; launch is
inert until a pinned independent verifier and signed operator input exist.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
from typing import Protocol

from infrastructure.onprem.kubeadm.kvm_lab import NODES


PROC_ROOT = Path('/proc')
TRUSTED_ENABLE_VERIFIER_SHA256 = None
NAMES = {name: (ip, memory, cpus) for name, ip, memory, cpus in NODES}
REQUIRED_MASKS = {'kubelet.service', 'containerd.service'}


class IsolatedBootBlocked(RuntimeError):
    pass


class EnableVerifier(Protocol):
    provenance_sha256: str

    def verify(self, enable: dict, *, reviewed_stage_sha256: str,
               mask_receipt_sha256: str, guest: str) -> None: ...


def _file_sha(path: Path) -> str:
    if not path.is_absolute() or path.is_symlink() or not path.is_file():
        raise IsolatedBootBlocked('reviewed file missing or linked')
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def _digest(value: object) -> bool:
    return (isinstance(value, str) and len(value) == 64
            and all(char in '0123456789abcdef' for char in value))


def _read_exact(path: Path, expected_sha256: str) -> dict:
    if not _digest(expected_sha256) or _file_sha(path) != expected_sha256:
        raise IsolatedBootBlocked('reviewed receipt SHA256 unavailable or drifted')
    try:
        value = json.loads(path.read_bytes())
    except (ValueError, UnicodeError):
        raise IsolatedBootBlocked('reviewed receipt invalid') from None
    if not isinstance(value, dict):
        raise IsolatedBootBlocked('reviewed receipt invalid')
    return value


def _require_off(workspace: Path) -> None:
    if not PROC_ROOT.is_dir():
        raise IsolatedBootBlocked('process inventory unavailable')
    for process in PROC_ROOT.iterdir():
        if not process.name.isdecimal():
            continue
        try:
            argv = [part.decode() for part in (process / 'cmdline').read_bytes().split(b'\0') if part]
        except (OSError, UnicodeError):
            raise IsolatedBootBlocked('process inventory incomplete') from None
        if argv and Path(argv[0]).name.startswith(('qemu-system-', 'qemu-kvm')):
            raise IsolatedBootBlocked('QEMU already running or ownership ambiguous')
    run_dir = workspace / 'isolated-boot'
    if run_dir.is_symlink():
        raise IsolatedBootBlocked('isolated boot directory linked')
    for name in NAMES:
        if (run_dir / (name + '.pid')).exists() or (run_dir / (name + '.pid')).is_symlink():
            raise IsolatedBootBlocked('isolated boot PID already exists')


def plan_no_nic_boot(workspace, stage_receipt_path, reviewed_stage_sha256, guest):
    workspace, stage_receipt_path = Path(workspace), Path(stage_receipt_path)
    if (guest not in NAMES or workspace.is_symlink() or not workspace.is_dir()
            or ',' in str(workspace)
            or not stage_receipt_path.is_absolute()):
        raise IsolatedBootBlocked('isolated boot workspace or guest invalid')
    stage = _read_exact(stage_receipt_path, reviewed_stage_sha256)
    if (set(stage) != {'schemaVersion', 'guests'}
            or stage['schemaVersion'] != 'cityverse.isolated-boot-stage/v1'
            or not isinstance(stage['guests'], dict)
            or set(stage['guests']) != set(NAMES)):
        raise IsolatedBootBlocked('reviewed three-guest stage receipt invalid')
    for name in NAMES:
        row = stage['guests'][name]
        keys = {'sourceDiskPath', 'sourceDiskSha256', 'seedPath', 'seedSha256',
                'stageImagePath', 'stageSha256', 'maskedImagePath', 'maskedImageSha256',
                'maskReceiptPath', 'maskReceiptSha256'}
        if not isinstance(row, dict) or set(row) != keys:
            raise IsolatedBootBlocked('stage guest identity incomplete')
        if ',' in str(row['maskedImagePath']):
            raise IsolatedBootBlocked('QEMU drive path contains option delimiter')
        for label, sha_label in (('sourceDiskPath', 'sourceDiskSha256'),
                                 ('seedPath', 'seedSha256'),
                                 ('stageImagePath', 'stageSha256'),
                                 ('maskedImagePath', 'maskedImageSha256'),
                                 ('maskReceiptPath', 'maskReceiptSha256')):
            if not _digest(row[sha_label]) or _file_sha(Path(row[label])) != row[sha_label]:
                raise IsolatedBootBlocked('stage guest file identity drift: ' + name)
        if (Path(row['maskedImagePath']).samefile(row['sourceDiskPath'])
                or Path(row['maskedImagePath']).samefile(row['stageImagePath'])):
            raise IsolatedBootBlocked('masked guest image aliases a source or stage')
        mask = _read_exact(Path(row['maskReceiptPath']), row['maskReceiptSha256'])
        if (mask.get('schemaVersion') != 'cityverse.offline-mask-reviewed/v1'
                or mask.get('sourceSha256') != row['sourceDiskSha256']
                or mask.get('stageSha256') != row['stageSha256']
                or mask.get('maskedImageSha256') != row['maskedImageSha256']
                or mask.get('productionGuestSupported') is not True
                or mask.get('startupAuthorized') is not False
                or not isinstance(mask.get('maskedUnits'), list)
                or not REQUIRED_MASKS.issubset(set(mask['maskedUnits']))
                or not isinstance(mask.get('staticPodManifestSha256'), dict)):
            raise IsolatedBootBlocked('reviewed service-mask receipt incomplete: ' + name)
    _require_off(workspace)
    row = stage['guests'][guest]
    _, memory, cpus = NAMES[guest]
    run_dir = workspace / 'isolated-boot'
    serial = run_dir / (guest + '.serial.log')
    monitor = run_dir / (guest + '.monitor.sock')
    pidfile = run_dir / (guest + '.pid')
    if any(path.exists() or path.is_symlink() for path in (serial, monitor, pidfile)):
        raise IsolatedBootBlocked('isolated boot readback artifact already exists')
    command = ['qemu-system-x86_64', '-name', guest + '-isolated',
               '-enable-kvm', '-cpu', 'host', '-smp', str(cpus), '-m', str(memory),
               '-no-user-config', '-nodefaults', '-nic', 'none',
               '-drive', 'file=' + row['maskedImagePath'] + ',if=virtio,format=qcow2',
               '-display', 'none', '-serial', 'file:' + str(serial),
               '-monitor', 'unix:' + str(monitor) + ',server=on,wait=off',
               '-pidfile', str(pidfile)]
    return {'schemaVersion': 'cityverse.isolated-no-nic-boot-plan/v1',
            'guest': guest, 'reviewedStageSha256': reviewed_stage_sha256,
            'maskReceiptSha256': row['maskReceiptSha256'], 'command': command,
            'readback': {'serialPath': str(serial), 'monitorSocket': str(monitor),
                         'monitorCommands': ['info network', 'info qtree'],
                         'guestProcesses': 'unverified'},
            'startupAuthorized': False, 'bootEffectVerified': False}


def launch_no_nic_boot(plan: dict, stage_receipt_path, enable_receipt_path,
                       enable_receipt_sha256, *, verifier: EnableVerifier | None = None,
                       workspace=None):
    """One-shot opt-in launcher; production verifier is intentionally absent."""
    if (TRUSTED_ENABLE_VERIFIER_SHA256 is None or verifier is None
            or verifier.provenance_sha256 != TRUSTED_ENABLE_VERIFIER_SHA256):
        raise IsolatedBootBlocked('independent enable verifier not installed')
    if not isinstance(plan, dict) or plan.get('schemaVersion') != 'cityverse.isolated-no-nic-boot-plan/v1':
        raise IsolatedBootBlocked('isolated boot plan invalid')
    workspace = Path(workspace)
    fresh = plan_no_nic_boot(workspace, stage_receipt_path,
                             plan.get('reviewedStageSha256'), plan.get('guest'))
    if plan != fresh:
        raise IsolatedBootBlocked('isolated boot plan or source identity drift')
    plan_sha256 = hashlib.sha256(json.dumps(plan, sort_keys=True, separators=(',', ':'),
                                          allow_nan=False).encode()).hexdigest()
    enable = _read_exact(Path(enable_receipt_path), enable_receipt_sha256)
    if (enable.get('schemaVersion') != 'cityverse.isolated-no-nic-enable/v1'
            or enable.get('guest') != plan.get('guest')
            or enable.get('reviewedStageSha256') != plan.get('reviewedStageSha256')
            or enable.get('maskReceiptSha256') != plan.get('maskReceiptSha256')
            or enable.get('planSha256') != plan_sha256
            or enable.get('approved') is not True):
        raise IsolatedBootBlocked('isolated boot enable receipt mismatch')
    verifier.verify(enable, reviewed_stage_sha256=plan['reviewedStageSha256'],
                    mask_receipt_sha256=plan['maskReceiptSha256'], guest=plan['guest'])
    _require_off(workspace)
    command = plan.get('command')
    if (not isinstance(command, list) or command.count('-nic') != 1
            or command[command.index('-nic') + 1] != 'none'
            or any(value in command for value in ('-netdev', '-device', '-net', '-nic=bridge'))):
        raise IsolatedBootBlocked('no-NIC command contract drift')
    run_dir = workspace / 'isolated-boot'
    run_dir.mkdir(mode=0o700, exist_ok=True)
    # No shell, bridge, iptables, or host-side forwarding.
    process = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                               start_new_session=True)
    return {'guest': plan['guest'], 'hostPid': process.pid,
            'startupAuthorized': True, 'bootEffectVerified': False,
            'readback': plan['readback']}
