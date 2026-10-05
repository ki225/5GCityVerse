"""Offline-only, opt-in COW staging on a private POSIX filesystem.

This command never boots a VM. The resulting overlays are not authorized for
startup until separate workload suppression and ingress reviews succeed.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess

import kvm_lab


def _directory_fd(path):
    """Open every path component without following a symlink."""
    path = Path(path)
    if not path.is_absolute():
        raise SystemExit('staging path must be absolute')
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open('/', flags)
    try:
        for part in path.parts[1:]:
            child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        return fd
    except BaseException:
        os.close(fd)
        raise


def _source_fd(directory, name):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=directory)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise SystemExit('recovery source is not a regular file: ' + name)
    return fd


def _digest_fd(fd):
    digest = hashlib.sha256()
    size = 0
    os.lseek(fd, 0, os.SEEK_SET)
    while True:
        block = os.read(fd, 1024 * 1024)
        if not block:
            break
        digest.update(block)
        size += len(block)
    return digest.hexdigest(), size


def _copy_pinned(source_fd, target_dir_fd, name, expected):
    destination = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                          0o600, dir_fd=target_dir_fd)
    try:
        digest = hashlib.sha256()
        size = 0
        os.lseek(source_fd, 0, os.SEEK_SET)
        while True:
            block = os.read(source_fd, 1024 * 1024)
            if not block:
                break
            digest.update(block)
            size += len(block)
            view = memoryview(block)
            while view:
                view = view[os.write(destination, view):]
        os.fsync(destination)
    finally:
        os.close(destination)
    if digest.hexdigest() != expected:
        raise SystemExit('recovery source changed while copied: ' + name)
    copied = _source_fd(target_dir_fd, name)
    try:
        if _digest_fd(copied) != (expected, size):
            raise SystemExit('recovery staged copy mismatch: ' + name)
    finally:
        os.close(copied)
    return size


def _image(target_fd, *args):
    result = subprocess.run(['qemu-img', *args], capture_output=True, text=True,
                            pass_fds=(target_fd,))
    if result.returncode:
        raise SystemExit('recovery staged qemu-img failed: ' + args[0])
    return result.stdout


def _info(target_fd, path):
    try:
        return json.loads(_image(target_fd, 'info', '--output=json', path))
    except ValueError:
        raise SystemExit('recovery staged qcow2 info invalid') from None


def _assert_stage_path(stage_root, recovery_id, root_fd, target_fd):
    """Fail if the published absolute path no longer names our pinned files."""
    try:
        visible_root = _directory_fd(stage_root)
    except OSError:
        raise SystemExit('recovery staging path changed or linked') from None
    try:
        if (os.fstat(visible_root).st_dev, os.fstat(visible_root).st_ino) != (
                os.fstat(root_fd).st_dev, os.fstat(root_fd).st_ino):
            raise SystemExit('recovery staging root path changed')
        visible_target = os.open(recovery_id, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                                 dir_fd=visible_root)
        try:
            if (os.fstat(visible_target).st_dev, os.fstat(visible_target).st_ino) != (
                    os.fstat(target_fd).st_dev, os.fstat(target_fd).st_ino):
                raise SystemExit('recovery staging target path changed')
        finally:
            os.close(visible_target)
    except OSError:
        raise SystemExit('recovery staging path changed or linked') from None
    finally:
        os.close(visible_root)


def stage_recovery_overlays(manifest_path, reviewed_sha256, recovery_id, stage_root):
    """Copy and pin source bytes; mutate only verified copies and new overlays."""
    if os.name != 'posix' or not hasattr(os, 'O_NOFOLLOW'):
        raise SystemExit('recovery staging requires Linux POSIX path pinning')
    if not isinstance(recovery_id, str) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,63}', recovery_id):
        raise SystemExit('recovery ID invalid')
    # The existing dry-run validates the exact reviewed source manifest and all
    # current byte hashes. It cannot itself authorize mutation.
    kvm_lab.prepare_recovery_overlays(manifest_path, reviewed_sha256, recovery_id)
    kvm_lab._assert_recovery_guests_off()
    with open(manifest_path, 'rb') as stream:
        raw = stream.read()
    if hashlib.sha256(raw).hexdigest() != reviewed_sha256:
        raise SystemExit('recovery source manifest changed')
    source = json.loads(raw)
    names = [name for name, _, _, _ in kvm_lab.NODES]
    entries = [('jammy.img', source['backing']['sha256'])]
    entries += [(name + '.qcow2', source['guests'][name]['diskSha256']) for name in names]
    source_dir = _directory_fd(kvm_lab.CACHE)
    try:
        root_fd = _directory_fd(stage_root)
    except BaseException:
        os.close(source_dir)
        raise
    source_fds = {}
    target_fd = None
    try:
        root_info = os.fstat(root_fd)
        if (root_info.st_uid != os.geteuid() or stat.S_IMODE(root_info.st_mode) != 0o700
                or not stat.S_ISDIR(root_info.st_mode)):
            raise SystemExit('recovery staging root must be owned private mode 0700')
        if os.fstat(source_dir).st_dev == root_info.st_dev and os.fstat(source_dir).st_ino == root_info.st_ino:
            raise SystemExit('recovery staging root cannot be source directory')
        total = 0
        for filename, expected in entries:
            fd = _source_fd(source_dir, filename)
            source_fds[filename] = fd
            actual, size = _digest_fd(fd)
            if actual != expected:
                raise SystemExit('recovery source identity drift: ' + filename)
            total += size
        if os.statvfs(root_fd).f_bavail * os.statvfs(root_fd).f_frsize < total * 11 // 10:
            raise SystemExit('recovery staging has insufficient free space')
        kvm_lab._assert_recovery_guests_off()
        os.mkdir(recovery_id, 0o700, dir_fd=root_fd)
        target_fd = os.open(recovery_id, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                            dir_fd=root_fd)
        if stat.S_IMODE(os.fstat(target_fd).st_mode) != 0o700:
            raise SystemExit('recovery staging target is not private mode 0700')
        target = Path(stage_root) / recovery_id
        copied = {}
        for filename, expected in entries:
            copied[filename] = _copy_pinned(source_fds[filename], target_fd, filename, expected)
        overlays = {}
        for name in names:
            filename = name + '.qcow2'
            pinned_disk = f'/proc/self/fd/{target_fd}/{filename}'
            before = _info(target_fd, pinned_disk)
            if before.get('format') != 'qcow2' or before.get('backing-filename') != str(kvm_lab.CACHE / 'jammy.img'):
                raise SystemExit('recovery copied qcow2 backing mismatch: ' + name)
            # A relative backing stays inside this pinned directory even if an
            # ancestor path is renamed or replaced while qemu-img is running.
            _image(target_fd, 'rebase', '-u', '-f', 'qcow2', '-F', 'qcow2', '-b', 'jammy.img', pinned_disk)
            after = _info(target_fd, pinned_disk)
            if after.get('format') != 'qcow2' or after.get('backing-filename') != 'jammy.img':
                raise SystemExit('recovery staged qcow2 rebase mismatch: ' + name)
            _image(target_fd, 'check', '-f', 'qcow2', pinned_disk)
            overlay_name = name + '-overlay.qcow2'
            pinned_overlay = f'/proc/self/fd/{target_fd}/{overlay_name}'
            _image(target_fd, 'create', '-f', 'qcow2', '-F', 'qcow2', '-b', filename, pinned_overlay)
            overlay_info = _info(target_fd, pinned_overlay)
            if overlay_info.get('format') != 'qcow2' or overlay_info.get('backing-filename') != filename:
                raise SystemExit('recovery staged overlay backing mismatch: ' + name)
            _image(target_fd, 'check', '-f', 'qcow2', pinned_overlay)
            overlays[name] = str(target / overlay_name)
        for filename, expected in entries:
            if _digest_fd(source_fds[filename])[0] != expected:
                raise SystemExit('recovery original source drift after staging: ' + filename)
            current = os.stat(filename, dir_fd=source_dir, follow_symlinks=False)
            pinned = os.fstat(source_fds[filename])
            if (current.st_dev, current.st_ino, current.st_size) != (pinned.st_dev, pinned.st_ino, pinned.st_size):
                raise SystemExit('recovery original source path changed: ' + filename)
        staged_final = {}
        for filename, _ in entries:
            fd = _source_fd(target_fd, filename)
            try:
                digest, size = _digest_fd(fd)
                staged_final[filename] = {'sha256': digest, 'size': size}
            finally:
                os.close(fd)
        if staged_final['jammy.img']['sha256'] != source['backing']['sha256']:
            raise SystemExit('recovery staged backing drift after qemu-img')
        _assert_stage_path(stage_root, recovery_id, root_fd, target_fd)
        kvm_lab._assert_recovery_guests_off()
        receipt = {'schemaVersion': 'cityverse.kvm-recovery-staging/v1',
                   'reviewedSourceManifestSha256': reviewed_sha256,
                   'sourceCopyBeforeRebase': {name: {'sha256': expected, 'size': copied[name]}
                                              for name, expected in entries},
                   'stagedFinal': staged_final,
                   'overlays': overlays, 'network': 'no-NIC',
                   'workloadSuppression': 'unverified', 'startupAuthorized': False}
        receipt_bytes = json.dumps(receipt, sort_keys=True, indent=2).encode()
        receipt_hash = hashlib.sha256(receipt_bytes).hexdigest()
        receipt_fd = os.open('.staging-receipt.json.tmp', os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                             0o600, dir_fd=target_fd)
        try:
            remaining = memoryview(receipt_bytes)
            while remaining:
                count = os.write(receipt_fd, remaining)
                if count <= 0:
                    raise SystemExit('recovery staging receipt short write')
                remaining = remaining[count:]
            os.fsync(receipt_fd)
        finally:
            os.close(receipt_fd)
        readback = _source_fd(target_fd, '.staging-receipt.json.tmp')
        try:
            if _digest_fd(readback) != (receipt_hash, len(receipt_bytes)):
                raise SystemExit('recovery staging receipt readback mismatch')
        finally:
            os.close(readback)
        os.link('.staging-receipt.json.tmp', 'staging-receipt.json',
                src_dir_fd=target_fd, dst_dir_fd=target_fd, follow_symlinks=False)
        os.unlink('.staging-receipt.json.tmp', dir_fd=target_fd)
        readback = _source_fd(target_fd, 'staging-receipt.json')
        try:
            if _digest_fd(readback) != (receipt_hash, len(receipt_bytes)):
                raise SystemExit('recovery published receipt readback mismatch')
        finally:
            os.close(readback)
        _assert_stage_path(stage_root, recovery_id, root_fd, target_fd)
        os.fsync(target_fd)
        return receipt
    finally:
        for fd in source_fds.values():
            os.close(fd)
        if target_fd is not None:
            os.close(target_fd)
        os.close(root_fd)
        os.close(source_dir)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--identity-manifest', type=Path, required=True)
    parser.add_argument('--identity-sha256', required=True)
    parser.add_argument('--recovery-id', required=True)
    parser.add_argument('--stage-root', type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(stage_recovery_overlays(args.identity_manifest, args.identity_sha256,
                                              args.recovery_id, args.stage_root), indent=2))
