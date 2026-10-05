"""Read-only qemu-nbd/debugfs backend for stage_inventory.

The kernel module and an unused NBD device must already exist. This module
never loads a module, mounts a filesystem, or opens debugfs for writing.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess


class NbdInventoryBlocked(RuntimeError):
    pass


UNIT_SUFFIXES = ('.service', '.socket', '.timer', '.path', '.target', '.mount', '.automount')
PROC_ROOT = Path('/proc')


def _run(*args, optional=False) -> bytes | None:
    try:
        done = subprocess.run(args, capture_output=True, timeout=180, check=False)
    except (OSError, subprocess.TimeoutExpired):
        raise NbdInventoryBlocked('NBD read-only tool unavailable or timed out') from None
    if done.returncode:
        if optional:
            return None
        raise NbdInventoryBlocked('NBD read-only tool failed: ' + str(args[0]))
    return done.stdout


def _text(*args, optional=False) -> str | None:
    raw = _run(*args, optional=optional)
    if raw is None:
        return None
    try:
        return raw.decode('utf-8').strip()
    except UnicodeError:
        raise NbdInventoryBlocked('NBD inspection text is not UTF-8') from None


def _pid(device: str) -> str | None:
    name = Path(device).name
    path = Path('/sys/block') / name / 'pid'
    if not path.exists():
        return None
    try:
        value = path.read_text().strip()
    except OSError:
        raise NbdInventoryBlocked('NBD owner PID unavailable') from None
    if not value.isdecimal():
        raise NbdInventoryBlocked('NBD owner PID invalid')
    return value


def _owner_matches(pid: str, disk: Path, device: str) -> bool:
    # WSL sysfs reports a host-namespace PID that may not exist under /proc.
    # Fence that PID for continuity, then uniquely bind a visible process by
    # executable, exact argv, and both open image/device file descriptors.
    if _pid(device) != pid or not PROC_ROOT.is_dir():
        return False
    matches = 0
    try:
        processes = [entry for entry in PROC_ROOT.iterdir() if entry.name.isdecimal()]
    except OSError:
        return False
    for process in processes:
        try:
            argv = [part.decode() for part in (process / 'cmdline').read_bytes().split(b'\0') if part]
            if (not argv or Path(argv[0]).name != 'qemu-nbd'
                    or (process / 'exe').resolve().name != 'qemu-nbd'
                    or '--read-only' not in argv or '--format=qcow2' not in argv
                    or '--connect=' + device not in argv or str(disk) not in argv):
                continue
            targets = {os.readlink(entry) for entry in (process / 'fd').iterdir()}
        except (OSError, UnicodeError):
            continue
        if device in targets and str(disk) in targets:
            matches += 1
            if matches > 1:
                return False
    return matches == 1 and _pid(device) == pid


def _debug(device: str, command: str, *, optional=False) -> bytes | None:
    # debugfs defaults to read-only. Never pass -w or a command that writes.
    return _run('debugfs', '-R', command, device, optional=optional)


def _stat(device: str, path: str, *, optional=False) -> tuple[str, int, str | None] | None:
    raw = _debug(device, 'stat ' + path, optional=optional)
    if raw is None or optional and not raw.strip():
        return None
    value = raw.decode('utf-8', 'strict')
    kind = re.search(r'\bType: (directory|regular|symlink)\b', value)
    size = re.search(r'\bSize: (\d+)\b', value)
    if not kind or not size:
        if optional and 'File not found' in value:
            return None
        raise NbdInventoryBlocked('debugfs stat incomplete: ' + path)
    target = None
    if kind.group(1) == 'symlink':
        link = re.search(r'Fast link dest: "([^"]+)"', value)
        if link is None:
            raise NbdInventoryBlocked('debugfs symlink target unavailable: ' + path)
        target = link.group(1)
    return kind.group(1), int(size.group(1)), target


def _readfile(device: str, path: str) -> bytes:
    metadata = _stat(device, path)
    if metadata is None or metadata[0] != 'regular' or metadata[1] > 1024 * 1024:
        raise NbdInventoryBlocked('debugfs guest file missing, linked or too large: ' + path)
    content = _debug(device, 'cat ' + path)
    if content is None or len(content) != metadata[1]:
        raise NbdInventoryBlocked('debugfs guest file readback incomplete: ' + path)
    return content


def _listdir(device: str, path: str, *, optional=False) -> dict[str, str]:
    metadata = _stat(device, path, optional=optional)
    if metadata is None and optional:
        return {}
    if metadata is None or metadata[0] != 'directory':
        raise NbdInventoryBlocked('debugfs guest directory missing or linked: ' + path)
    raw = _debug(device, 'ls -p ' + path)
    try:
        lines = raw.decode('utf-8').splitlines()
    except UnicodeError:
        raise NbdInventoryBlocked('debugfs directory listing invalid') from None
    entries = {}
    for line in lines:
        if not line.strip():
            continue
        parts = line.split('/')
        if (len(parts) < 7 or not parts[1].isdecimal()
                or not re.fullmatch(r'[0-7]{5,7}', parts[2])
                or not re.fullmatch(r'[A-Za-z0-9_.@-]+', parts[5])):
            raise NbdInventoryBlocked('debugfs directory entry malformed: ' + repr(line[:160]))
        file_type = stat.S_IFMT(int(parts[2], 8))
        kind = {stat.S_IFDIR: '040', stat.S_IFREG: '010', stat.S_IFLNK: '012'}.get(file_type)
        if kind is None:
            raise NbdInventoryBlocked('debugfs directory entry type unsupported')
        name = parts[5]
        if name in ('.', '..'):
            continue
        if name in entries or len(entries) >= 2048:
            raise NbdInventoryBlocked('debugfs directory duplicate or unbounded')
        entries[name] = kind
    return entries


def _guest_contents(device: str, root_uuid: str, root_label: str) -> dict:
    fstab = _readfile(device, '/etc/fstab')
    try:
        rows = [line.split() for line in fstab.decode('utf-8').splitlines()
                if line.strip() and not line.lstrip().startswith('#')]
    except UnicodeError:
        raise NbdInventoryBlocked('guest fstab is not UTF-8') from None
    roots = [row for row in rows if len(row) >= 3 and row[1] == '/']
    if len(roots) != 1 or roots[0][:3] != ['LABEL=' + root_label, '/', 'ext4']:
        raise NbdInventoryBlocked('guest root fstab differs from reviewed label')
    base = '/etc/systemd/system'
    units = _listdir(device, base)
    enabled, overrides = {}, {}
    for name, mode in units.items():
        path = base + '/' + name
        if name.endswith(('.wants', '.requires')):
            if mode != '040':
                raise NbdInventoryBlocked('enabled unit directory is not a directory')
            for unit, unit_mode in _listdir(device, path).items():
                if unit_mode != '012':
                    raise NbdInventoryBlocked('enabled unit is not a symlink')
                target = _stat(device, path + '/' + unit)
                if target is None or target[0] != 'symlink':
                    raise NbdInventoryBlocked('enabled unit link invalid')
                enabled[name + '/' + unit] = target[2]
        elif name.endswith(UNIT_SUFFIXES):
            if mode == '012':
                metadata = _stat(device, path)
                if metadata is None or metadata[0] != 'symlink':
                    raise NbdInventoryBlocked('unit override link invalid')
                overrides[name] = 'symlink:' + metadata[2]
            elif mode == '010':
                overrides[name] = 'sha256:' + hashlib.sha256(_readfile(device, path)).hexdigest()
            else:
                raise NbdInventoryBlocked('unit override type invalid')
    static = '/etc/kubernetes/manifests'
    manifests = {}
    for name, mode in _listdir(device, static, optional=True).items():
        if mode != '010':
            raise NbdInventoryBlocked('static Pod manifest is not a regular file')
        manifests[name] = hashlib.sha256(_readfile(device, static + '/' + name)).hexdigest()
    return {'fstabSha256': hashlib.sha256(fstab).hexdigest(),
            'enabledUnits': enabled, 'unitOverrides': overrides,
            'staticPodManifestSha256': manifests}


def _preflight(device: str) -> None:
    if (not isinstance(device, str) or re.fullmatch(r'/dev/nbd(?:[0-9]|[1-9][0-9])', device) is None
            or not Path('/sys/module/nbd').is_dir()
            or not Path('/sys/block', Path(device).name).is_dir()
            or not Path(device).exists()
            or not stat.S_ISBLK(Path(device).stat().st_mode)
            or _pid(device) is not None):
        raise NbdInventoryBlocked('preloaded, unused NBD block device required')


def inspect_nbd(disk: Path, layout: dict, device: str) -> dict:
    _preflight(device)
    connected_pid = None
    try:
        _run('qemu-nbd', '--read-only', '--format=qcow2', '--connect=' + device, str(disk))
        connected_pid = _pid(device)
        if (connected_pid is None or not _owner_matches(connected_pid, disk, device)
                or _text('blockdev', '--getro', device) != '1'):
            raise NbdInventoryBlocked('NBD owner/read-only proof unavailable')
        try:
            table = json.loads(_text('sfdisk', '--json', device))['partitiontable']
            sector_size = table['sectorsize']
            rows = table['partitions']
        except (KeyError, TypeError, ValueError):
            raise NbdInventoryBlocked('NBD partition table unreadable') from None
        if (type(sector_size) is not int or sector_size not in (512, 4096)
                or not isinstance(rows, list) or not rows or len(rows) > 16):
            raise NbdInventoryBlocked('NBD partition geometry invalid')
        label = 'msdos' if table.get('label') == 'dos' else table.get('label')
        numbered = {}
        for row in rows:
            match = re.fullmatch(re.escape(device) + r'p([1-9][0-9]*)', str(row.get('node')))
            if (match is None or int(match.group(1)) > 128
                    or int(match.group(1)) in numbered or type(row.get('start')) is not int
                    or type(row.get('size')) is not int or row['start'] < 0 or row['size'] <= 0):
                raise NbdInventoryBlocked('NBD partition node/geometry ambiguous')
            numbered[int(match.group(1))] = row
        parts, geometry, filesystems = [], [], {}
        for number, row in sorted(numbered.items()):
            part = device + 'p' + str(number)
            parts.append('/dev/sda' + str(number))
            geometry.append({'part_num': number, 'part_start': row['start'] * sector_size,
                             'part_size': row['size'] * sector_size})
            kind = _text('blkid', '-p', '-o', 'value', '-s', 'TYPE', part, optional=True)
            if kind:
                filesystems[parts[-1]] = kind
        root = layout['rootDevice']
        root_number = int(root.removeprefix('/dev/sda')) if root in parts else None
        root_device = device + 'p' + str(root_number) if root_number else None
        root_uuid = (_text('blkid', '-p', '-o', 'value', '-s', 'UUID', root_device)
                     if root_device else None)
        root_label = (_text('blkid', '-p', '-o', 'value', '-s', 'LABEL', root_device)
                      if root_device else None)
        if (label != layout['partitionTable'] or parts != layout['partitions']
                or geometry != layout['partitionGeometry']
                or filesystems != layout['filesystems'] or filesystems.get(root) != 'ext4'
                or root_uuid != layout['rootUuid'] or root_label != layout['rootLabel']):
            raise NbdInventoryBlocked('NBD partition/filesystem lineage differs from reviewed layout')
        contents = _guest_contents(root_device, root_uuid, root_label)
        return {'partitionTable': label, 'partitions': parts,
                'partitionGeometry': geometry, 'filesystems': filesystems,
                'rootDevice': root, 'rootUuid': root_uuid, 'rootLabel': root_label, **contents}
    finally:
        # Never disconnect an NBD device now owned by another PID.
        if (connected_pid is not None and _pid(device) == connected_pid
                and _owner_matches(connected_pid, disk, device)):
            _run('qemu-nbd', '--disconnect', device)
