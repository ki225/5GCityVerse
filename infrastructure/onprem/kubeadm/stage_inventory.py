"""Read-only, pinned inventory of one completed recovery-stage guest.

Uses python3-guestfs or an explicit, unused read-only NBD device. This is
evidence collection, never a mask or boot authorization. A reviewed layout pin
is mandatory; unknown layouts fail closed.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess


GUESTS = ('cv5g-cp', 'cv5g-ran', 'cv5g-upf')
SHA = re.compile(r'[0-9a-f]{64}\Z')
NAME = re.compile(r'[A-Za-z0-9_.@-]+\Z')
UNIT_SUFFIXES = ('.service', '.socket', '.timer', '.path', '.target', '.mount', '.automount')


class InventoryBlocked(RuntimeError):
    pass


def _digest(path: Path) -> str:
    if not path.is_absolute() or any(part.is_symlink() for part in (path, *path.parents)) or not path.is_file():
        raise InventoryBlocked('pinned regular file path unavailable or linked')
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def _pinned_json(path: Path, expected: str) -> dict:
    if not isinstance(expected, str) or SHA.fullmatch(expected) is None or _digest(path) != expected:
        raise InventoryBlocked('reviewed JSON SHA256 unavailable or drifted')
    try:
        value = json.loads(path.read_bytes())
    except (ValueError, UnicodeError):
        raise InventoryBlocked('reviewed JSON invalid') from None
    if not isinstance(value, dict):
        raise InventoryBlocked('reviewed JSON must be an object')
    return value


def _command(*argv: str) -> str:
    try:
        result = subprocess.run(argv, capture_output=True, text=True, timeout=180, check=False)
    except (OSError, subprocess.TimeoutExpired):
        raise InventoryBlocked('read-only image inspection command unavailable or timed out') from None
    if result.returncode:
        raise InventoryBlocked('read-only image inspection command failed: ' + argv[1])
    return result.stdout


def _safe_names(values) -> list[str]:
    if not isinstance(values, list) or len(values) > 2048 or any(
            not isinstance(name, str) or NAME.fullmatch(name) is None or name in ('.', '..')
            for name in values):
        raise InventoryBlocked('guest directory entries invalid or unbounded')
    return sorted(values)


def _guest_file(g, path: str) -> bytes:
    if g.is_symlink(path) or not g.is_file(path):
        raise InventoryBlocked('guest file missing or linked: ' + path)
    value = g.read_file(path)
    if not isinstance(value, bytes) or len(value) > 1024 * 1024:
        raise InventoryBlocked('guest file invalid or too large: ' + path)
    return value


def _guest_dir(g, path: str, *, optional=False) -> list[str]:
    if not g.exists(path):
        if optional:
            return []
        raise InventoryBlocked('guest directory missing: ' + path)
    if g.is_symlink(path) or not g.is_dir(path):
        raise InventoryBlocked('guest directory linked or invalid: ' + path)
    return _safe_names(g.ls(path))


def _inspect_guest(g, layout: dict) -> dict:
    if (set(layout) != {'schemaVersion', 'guest', 'partitionTable', 'partitions', 'partitionGeometry',
                        'filesystems', 'rootDevice', 'rootUuid', 'rootLabel'}
            or layout['schemaVersion'] != 'cityverse.stage-reviewed-layout/v1'
            or not isinstance(layout['partitions'], list)
            or not isinstance(layout['filesystems'], dict)
            or layout['rootDevice'] not in layout['partitions']
            or not isinstance(layout['rootUuid'], str) or not layout['rootUuid']
            or not isinstance(layout['rootLabel'], str)
            or NAME.fullmatch(layout['rootLabel']) is None):
        raise InventoryBlocked('reviewed layout schema invalid')
    try:
        g.set_network(False)
        g.launch()
        partition_table = g.part_get_parttype('/dev/sda')
        partitions = g.list_partitions()
        geometry = g.part_list('/dev/sda')
        filesystems = g.list_filesystems()
        root_uuid = g.vfs_uuid(layout['rootDevice'])
        root_label = g.vfs_label(layout['rootDevice'])
    except Exception:
        raise InventoryBlocked('guest partition inventory unavailable') from None
    if (partition_table != layout['partitionTable']
            or partitions != layout['partitions']
            or geometry != layout['partitionGeometry']
            or filesystems != layout['filesystems']
            or filesystems.get(layout['rootDevice']) != 'ext4'
            or root_uuid != layout['rootUuid'] or root_label != layout['rootLabel']):
        raise InventoryBlocked('guest partition/filesystem lineage differs from reviewed layout')
    try:
        g.mount_ro(layout['rootDevice'], '/')
        fstab = _guest_file(g, '/etc/fstab')
        rows = [line.split() for line in fstab.decode('utf-8').splitlines()
                if line.strip() and not line.lstrip().startswith('#')]
        roots = [row for row in rows if len(row) >= 3 and row[1] == '/']
        if len(roots) != 1 or roots[0][:3] != ['LABEL=' + root_label, '/', 'ext4']:
            raise InventoryBlocked('guest root fstab differs from reviewed root label')
        units_dir = '/etc/systemd/system'
        units = _guest_dir(g, units_dir)
        enabled = {}
        for directory in units:
            if not directory.endswith(('.wants', '.requires')):
                continue
            parent = units_dir + '/' + directory
            for name in _guest_dir(g, parent):
                entry = parent + '/' + name
                if not g.is_symlink(entry):
                    raise InventoryBlocked('enabled unit entry is not a symlink')
                enabled[directory + '/' + name] = g.readlink(entry)
        overrides = {}
        for name in units:
            if name.endswith(UNIT_SUFFIXES):
                entry = units_dir + '/' + name
                overrides[name] = ('symlink:' + g.readlink(entry) if g.is_symlink(entry)
                                   else 'sha256:' + hashlib.sha256(_guest_file(g, entry)).hexdigest())
        static_dir = '/etc/kubernetes/manifests'
        manifests = {}
        for name in _guest_dir(g, static_dir, optional=True):
            manifests[name] = hashlib.sha256(_guest_file(g, static_dir + '/' + name)).hexdigest()
        return {'partitionTable': partition_table, 'partitions': partitions,
                'partitionGeometry': geometry,
                'filesystems': filesystems, 'rootDevice': layout['rootDevice'],
                'rootUuid': root_uuid, 'rootLabel': root_label,
                'fstabSha256': hashlib.sha256(fstab).hexdigest(),
                'enabledUnits': enabled, 'unitOverrides': overrides,
                'staticPodManifestSha256': manifests}
    except UnicodeError:
        raise InventoryBlocked('guest fstab is not UTF-8') from None
    except InventoryBlocked:
        raise
    except Exception:
        raise InventoryBlocked('guest read-only inventory incomplete') from None


def inspect_stage(receipt_path, receipt_sha256, layout_path, layout_sha256, guest,
                  *, guestfs_factory=None, nbd_device=None) -> dict:
    receipt_path, layout_path = Path(receipt_path), Path(layout_path)
    if guest not in GUESTS:
        raise InventoryBlocked('guest is not one of the three reviewed guests')
    receipt = _pinned_json(receipt_path, receipt_sha256)
    layout = _pinned_json(layout_path, layout_sha256)
    if (set(receipt) != {'schemaVersion', 'reviewedSourceManifestSha256',
                        'sourceCopyBeforeRebase', 'stagedFinal', 'overlays',
                        'network', 'workloadSuppression', 'startupAuthorized'}
            or receipt['schemaVersion'] != 'cityverse.kvm-recovery-staging/v1'
            or receipt['network'] != 'no-NIC' or receipt['startupAuthorized'] is not False
            or layout.get('guest') != guest):
        raise InventoryBlocked('stage receipt or reviewed guest layout invalid')
    expected_names = {'jammy.img', *(name + '.qcow2' for name in GUESTS)}
    if (not isinstance(receipt['stagedFinal'], dict)
            or set(receipt['stagedFinal']) != expected_names
            or not isinstance(receipt['overlays'], dict)
            or set(receipt['overlays']) != set(GUESTS)):
        raise InventoryBlocked('three-guest stage inventory incomplete')
    stage_dir = receipt_path.parent
    pinned = {}
    for filename in ('jammy.img', guest + '.qcow2'):
        row = receipt['stagedFinal'][filename]
        path = stage_dir / filename
        if (not isinstance(row, dict) or set(row) != {'sha256', 'size'}
                or not isinstance(row['size'], int) or row['size'] <= 0
                or SHA.fullmatch(str(row['sha256'])) is None
                or path.stat().st_size != row['size'] or _digest(path) != row['sha256']):
            raise InventoryBlocked('staged backing/disk bytes differ from receipt')
        pinned[filename] = row['sha256']
    disk = stage_dir / (guest + '.qcow2')
    try:
        info = json.loads(_command('qemu-img', 'info', '--output=json', str(disk)))
        check = json.loads(_command('qemu-img', 'check', '-f', 'qcow2', '--output=json', str(disk)))
    except ValueError:
        raise InventoryBlocked('qemu-img JSON invalid') from None
    if (info.get('format') != 'qcow2' or info.get('backing-filename') != 'jammy.img'
            or info.get('full-backing-filename') != str(stage_dir / 'jammy.img')
            or type(info.get('virtual-size')) is not int or info['virtual-size'] <= 0
            or check.get('corruptions') != 0 or check.get('leaks') != 0):
        raise InventoryBlocked('staged qcow2 backing/check differs from reviewed chain')
    if nbd_device is not None:
        from stage_inventory_nbd import NbdInventoryBlocked, inspect_nbd
        try:
            inventory = inspect_nbd(disk, layout, nbd_device)
        except NbdInventoryBlocked as exc:
            raise InventoryBlocked(str(exc)) from None
    else:
        if guestfs_factory is None:
            try:
                import guestfs
            except ImportError:
                raise InventoryBlocked('python3-guestfs is required for read-only guest inventory') from None
            guestfs_factory = guestfs.GuestFS
        try:
            g = guestfs_factory(python_return_dict=True)
            g.add_drive_opts(str(disk), readonly=1, format='qcow2')
            inventory = _inspect_guest(g, layout)
        except InventoryBlocked:
            raise
        except Exception:
            raise InventoryBlocked('libguestfs read-only inspection failed') from None
        finally:
            if 'g' in locals():
                g.close()
    for filename, expected in pinned.items():
        if _digest(stage_dir / filename) != expected:
            raise InventoryBlocked('staged backing/disk changed during inventory')
    if _digest(receipt_path) != receipt_sha256 or _digest(layout_path) != layout_sha256:
        raise InventoryBlocked('reviewed receipt/layout changed during inventory')
    return {'schemaVersion': 'cityverse.stage-read-only-inventory/v1',
            'guest': guest, 'stageReceiptSha256': receipt_sha256,
            'reviewedLayoutSha256': layout_sha256, 'stagedDiskSha256': pinned[guest + '.qcow2'],
            'backingSha256': pinned['jammy.img'], 'qemuCheck': 'clean',
            **inventory, 'workloadSuppressionVerified': False,
            'startupAuthorized': False}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stage-receipt', type=Path, required=True)
    parser.add_argument('--stage-receipt-sha256', required=True)
    parser.add_argument('--reviewed-layout', type=Path, required=True)
    parser.add_argument('--reviewed-layout-sha256', required=True)
    parser.add_argument('--guest', choices=GUESTS, required=True)
    parser.add_argument('--nbd-device', help='Explicit preloaded unused /dev/nbdN; read-only debugfs backend')
    args = parser.parse_args()
    try:
        result = inspect_stage(args.stage_receipt, args.stage_receipt_sha256,
                               args.reviewed_layout, args.reviewed_layout_sha256, args.guest,
                               nbd_device=args.nbd_device)
    except InventoryBlocked as exc:
        parser.exit(2, 'stage inventory blocked: ' + str(exc) + '\n')
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == '__main__':
    main()
