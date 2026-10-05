"""Toy-only offline service-mask prototype. It never authorizes VM startup.

This deliberately rejects the retained 24 GiB, partitioned guest images. A
production port needs independently reviewed partition/mount lineage and an
inventory of every workload autostart path before any guest may boot.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess


MAX_TOY_BYTES = 128 * 1024 * 1024
MANDATORY = {'kubelet.service', 'containerd.service'}
NF_NAMES = {'amf.service', 'smf.service', 'nrf.service', 'nssf.service',
            'ausf.service', 'udm.service', 'udr.service', 'pcf.service',
            'upf.service', 'gnb.service', 'mongodb.service'}


class StageMaskError(RuntimeError):
    pass


def _run(*argv):
    result = subprocess.run(argv, capture_output=True, text=True)
    if result.returncode:
        raise StageMaskError('offline stage command failed: ' + argv[0])
    return result.stdout.strip()


def _hash(path):
    if path.is_symlink() or not path.is_file():
        raise StageMaskError('source/stage missing or linked')
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def _pinned(path, expected):
    if (not isinstance(expected, str) or len(expected) != 64
            or any(char not in '0123456789abcdef' for char in expected)):
        raise StageMaskError('reviewed SHA256 required')
    if _hash(path) != expected:
        raise StageMaskError('source/stage SHA256 drift')


def _mask_on_mounted_stage(root):
    units = root
    for component in ('etc', 'systemd', 'system'):
        units = units / component
        if units.is_symlink() or not units.is_dir():
            raise StageMaskError('stage systemd directory unavailable or linked')
    enabled = set()
    for link_dir in units.iterdir():
        if link_dir.is_symlink() or not link_dir.is_dir() or not link_dir.name.endswith(('.wants', '.requires')):
            continue
        enabled.update(path.name for path in link_dir.iterdir() if path.name.endswith('.service'))
    discovered = {name for name in enabled if (name in NF_NAMES or name.startswith(
        ('cityverse-', 'free5gc-', '5gc-')))}
    targets = MANDATORY | discovered
    for name in targets:
        path = units / name
        if path.exists() or path.is_symlink():
            raise StageMaskError('stage unit already overrides a required mask: ' + name)
    for name in sorted(targets):
        (units / name).symlink_to('/dev/null')
    if any(not (units / name).is_symlink() or os.readlink(units / name) != '/dev/null'
           for name in targets):
        raise StageMaskError('stage mask readback failed')
    static_dir = root / 'etc/kubernetes/manifests'
    static_pods = {}
    if static_dir.exists() or static_dir.is_symlink():
        if (static_dir.is_symlink() or not static_dir.is_dir()
                or any(part.is_symlink() for part in (root / 'etc', root / 'etc/kubernetes'))):
            raise StageMaskError('static Pod manifest path linked or invalid')
        for path in static_dir.iterdir():
            if path.is_symlink() or not path.is_file():
                raise StageMaskError('static Pod manifest entry invalid')
            static_pods[path.name] = _hash(path)
    return {'maskedUnits': sorted(targets),
            'unclassifiedEnabledUnits': sorted(enabled - discovered - MANDATORY),
            'staticPodManifestSha256': static_pods}


def _verify_toy_partition(raw, plan):
    if (not isinstance(plan, dict) or set(plan) != {'label', 'sectorSize', 'startSectors',
                                                   'sizeSectors', 'type', 'rootUuid'}
            or plan['label'] != 'dos' or plan['sectorSize'] != 512
            or type(plan['startSectors']) is not int or plan['startSectors'] < 2048
            or type(plan['sizeSectors']) is not int or plan['sizeSectors'] < 4096
            or plan['type'] != '83' or not isinstance(plan['rootUuid'], str)
            or len(plan['rootUuid']) != 36):
        raise StageMaskError('reviewed toy root partition plan invalid')
    try:
        table = json.loads(_run('sfdisk', '--json', str(raw)))['partitiontable']
    except (ValueError, KeyError, TypeError):
        raise StageMaskError('toy partition table unreadable') from None
    partitions = table.get('partitions')
    if (table.get('label') != plan['label'] or table.get('sectorsize') != plan['sectorSize']
            or not isinstance(partitions, list) or len(partitions) != 1
            or any(partitions[0].get(key) != plan[expected] for key, expected in
                   (('start', 'startSectors'), ('size', 'sizeSectors'), ('type', 'type')))
            or (plan['startSectors'] + plan['sizeSectors']) * 512 > raw.stat().st_size):
        raise StageMaskError('toy root partition lineage drift')
    return plan['startSectors'] * 512, plan['sizeSectors'] * 512


def suppress_toy_stage(workspace, source_sha256, stage_sha256, *, partition_plan=None):
    """Flatten a pinned toy COW stage, mask its ext4 copy, emit a new image."""
    workspace = Path(workspace)
    if workspace.is_symlink() or not workspace.is_dir():
        raise StageMaskError('workspace missing or linked')
    source, stage = workspace / 'source.qcow2', workspace / 'stage.qcow2'
    raw, mountpoint, output = (workspace / 'mask-work.raw', workspace / 'mask-work-mnt',
                               workspace / 'masked.qcow2')
    if any(path.exists() or path.is_symlink() for path in (raw, mountpoint, output)):
        raise StageMaskError('partial mask workspace exists')
    _pinned(source, source_sha256)
    _pinned(stage, stage_sha256)
    try:
        info = json.loads(_run('qemu-img', 'info', '--output=json', str(stage)))
    except ValueError:
        raise StageMaskError('stage qcow2 info invalid') from None
    if (info.get('format') != 'qcow2' or type(info.get('virtual-size')) is not int
            or not 0 < info['virtual-size'] <= MAX_TOY_BYTES
            or info.get('backing-filename') != str(source)
            or info.get('full-backing-filename') != str(source)):
        raise StageMaskError('toy stage backing/size contract unavailable')
    _pinned(source, source_sha256)
    _pinned(stage, stage_sha256)
    success = False
    loop_device = None
    mountpoint.mkdir(mode=0o700)
    try:
        _run('qemu-img', 'convert', '-f', 'qcow2', '-O', 'raw', str(stage), str(raw))
        if partition_plan is None:
            if _run('blkid', '-p', '-o', 'value', '-s', 'TYPE', str(raw)) != 'ext4':
                raise StageMaskError('toy stage must contain unpartitioned ext4')
            mount_source, options = str(raw), 'loop,nosuid,nodev,noexec'
        else:
            offset, size = _verify_toy_partition(raw, partition_plan)
            loop_device = _run('losetup', '--find', '--show', '--offset', str(offset),
                               '--sizelimit', str(size), str(raw))
            if (_run('blkid', '-p', '-o', 'value', '-s', 'TYPE', loop_device) != 'ext4'
                    or _run('blkid', '-p', '-o', 'value', '-s', 'UUID', loop_device) !=
                       partition_plan['rootUuid']):
                raise StageMaskError('toy root filesystem UUID/type drift')
            mount_source, options = loop_device, 'nosuid,nodev,noexec'
        _run('mount', '-t', 'ext4', '-o', options, mount_source, str(mountpoint))
        fields = _run('findmnt', '-n', '-o', 'SOURCE,FSTYPE,TARGET', '--target', str(mountpoint)).split()
        if (len(fields) != 3 or fields[1:] != ['ext4', str(mountpoint)]
                or not fields[0].startswith('/dev/loop')
                or Path(_run('losetup', '-n', '-O', 'BACK-FILE', fields[0])).resolve() != raw.resolve()):
            raise StageMaskError('toy stage mount lineage unavailable')
        if partition_plan is not None:
            if (fields[0] != loop_device
                    or int(_run('losetup', '-n', '-O', 'OFFSET', loop_device)) != offset
                    or int(_run('losetup', '-n', '-O', 'SIZELIMIT', loop_device)) != size):
                raise StageMaskError('toy root partition loop geometry drift')
            fstab = mountpoint / 'etc/fstab'
            if fstab.is_symlink() or not fstab.is_file():
                raise StageMaskError('toy root fstab unavailable')
            roots = [line.split()[:3] for line in fstab.read_text().splitlines()
                     if line.strip() and not line.lstrip().startswith('#') and len(line.split()) >= 3
                     and line.split()[1] == '/']
            if roots != [['UUID=' + partition_plan['rootUuid'], '/', 'ext4']]:
                raise StageMaskError('toy root fstab lineage drift')
        result = _mask_on_mounted_stage(mountpoint)
        _run('umount', str(mountpoint))
        if loop_device is not None:
            _run('losetup', '--detach', loop_device)
            loop_device = None
        _pinned(source, source_sha256)
        _pinned(stage, stage_sha256)
        _run('qemu-img', 'convert', '-f', 'raw', '-O', 'qcow2', str(raw), str(output))
        output_info = json.loads(_run('qemu-img', 'info', '--output=json', str(output)))
        if (output_info.get('format') != 'qcow2'
                or output_info.get('backing-filename') is not None
                or output_info.get('virtual-size') != info['virtual-size']):
            raise StageMaskError('masked toy output image invalid')
        _pinned(source, source_sha256)
        _pinned(stage, stage_sha256)
        receipt = {'schemaVersion': 'cityverse.toy-offline-stage-mask/v1',
                   'sourceSha256': source_sha256, 'stageSha256': stage_sha256,
                   'maskedImageSha256': _hash(output), **result,
                   'partitionPlan': partition_plan,
                   'partitionedGuestSupported': partition_plan is not None,
                   'productionGuestSupported': False, 'startupAuthorized': False}
        success = True
        return receipt
    finally:
        # Exact mountpoint check: findmnt --target would also return its parent.
        mounted = subprocess.run(['findmnt', '-n', '-M', str(mountpoint)],
                                 capture_output=True).returncode == 0
        if mounted:
            _run('umount', str(mountpoint))
        if loop_device is not None:
            _run('losetup', '--detach', loop_device)
        if raw.exists() and not raw.is_symlink():
            raw.unlink()
        if mountpoint.exists():
            mountpoint.rmdir()
        if not success and output.exists() and not output.is_symlink():
            output.unlink()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--toy-only', action='store_true', required=True)
    parser.add_argument('--workspace', type=Path, required=True)
    parser.add_argument('--source-sha256', required=True)
    parser.add_argument('--stage-sha256', required=True)
    args = parser.parse_args()
    print(json.dumps(suppress_toy_stage(args.workspace, args.source_sha256,
                                        args.stage_sha256), indent=2))
