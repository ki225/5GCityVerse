"""Synthetic files and fake read-only inspection; never open retained images."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import sys

import stage_inventory as inventory


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class FakeGuest:
    def __init__(self, *, geometry=None):
        self.readonly = None
        self.network = None
        self.geometry = geometry or [{'part_num': 1, 'part_start': 1048576, 'part_size': 4096}]
        self.files = {'/etc/fstab': b'LABEL=cloudimg-rootfs / ext4 defaults 0 1\n',
                      '/etc/kubernetes/manifests/etcd.yaml': b'kind: Pod\n'}
        self.dirs = {'/etc/systemd/system': ['multi-user.target.wants', 'kubelet.service'],
                     '/etc/systemd/system/multi-user.target.wants': ['kubelet.service', 'daily.timer'],
                     '/etc/kubernetes/manifests': ['etcd.yaml']}
        self.links = {'/etc/systemd/system/kubelet.service': '/dev/null',
                      '/etc/systemd/system/multi-user.target.wants/kubelet.service':
                          '/lib/systemd/system/kubelet.service',
                      '/etc/systemd/system/multi-user.target.wants/daily.timer':
                          '/lib/systemd/system/daily.timer'}

    def set_network(self, value): self.network = value
    def add_drive_opts(self, *args, **kwargs): self.readonly = kwargs
    def launch(self): pass
    def part_get_parttype(self, *_): return 'msdos'
    def list_partitions(self): return ['/dev/sda1']
    def part_list(self, *_): return self.geometry
    def list_filesystems(self): return {'/dev/sda1': 'ext4'}
    def vfs_uuid(self, *_): return 'root-uuid'
    def vfs_label(self, *_): return 'cloudimg-rootfs'
    def mount_ro(self, *args): self.mounted = args
    def exists(self, path): return path in self.files or path in self.dirs or path in self.links
    def is_symlink(self, path): return path in self.links
    def is_file(self, path): return path in self.files
    def is_dir(self, path): return path in self.dirs
    def read_file(self, path): return self.files[path]
    def ls(self, path): return self.dirs[path]
    def readlink(self, path): return self.links[path]
    def close(self): pass


class StageInventoryTests(unittest.TestCase):
    def setUp(self):
        repo_tmp = Path(__file__).resolve().parents[3] / '.tmp'
        repo_tmp.mkdir(exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=repo_tmp)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.names = ['cv5g-cp', 'cv5g-ran', 'cv5g-upf']
        staged = {}
        for name in ['jammy.img', *(name + '.qcow2' for name in self.names)]:
            path = self.root / name
            path.write_bytes(('toy-' + name).encode())
            staged[name] = {'sha256': sha(path), 'size': path.stat().st_size}
        receipt = {'schemaVersion': 'cityverse.kvm-recovery-staging/v1',
                   'reviewedSourceManifestSha256': '0' * 64,
                   'sourceCopyBeforeRebase': {}, 'stagedFinal': staged,
                   'overlays': {name: str(self.root / (name + '-overlay.qcow2')) for name in self.names},
                   'network': 'no-NIC', 'workloadSuppression': 'unverified',
                   'startupAuthorized': False}
        self.receipt = self.root / 'staging-receipt.json'
        self.receipt.write_text(json.dumps(receipt))
        self.layout = self.root / 'layout.json'
        self.layout.write_text(json.dumps({'schemaVersion': 'cityverse.stage-reviewed-layout/v1',
            'guest': 'cv5g-cp', 'partitionTable': 'msdos', 'partitions': ['/dev/sda1'],
            'partitionGeometry': [{'part_num': 1, 'part_start': 1048576, 'part_size': 4096}],
            'filesystems': {'/dev/sda1': 'ext4'}, 'rootDevice': '/dev/sda1',
            'rootUuid': 'root-uuid', 'rootLabel': 'cloudimg-rootfs'}))
        self.g = FakeGuest()

    def command(self, *args):
        if args[1] == 'info':
            return json.dumps({'format': 'qcow2', 'backing-filename': 'jammy.img',
                'full-backing-filename': str(self.root / 'jammy.img'), 'virtual-size': 4096})
        return json.dumps({'corruptions': 0, 'leaks': 0})

    def inspect(self, guest=None):
        with patch.object(inventory, '_command', side_effect=self.command):
            return inventory.inspect_stage(self.receipt, sha(self.receipt), self.layout,
                                           sha(self.layout), guest or 'cv5g-cp',
                                           guestfs_factory=lambda **_: self.g)

    def test_readonly_inventory_and_no_boot_claim(self):
        result = self.inspect()
        self.assertEqual(self.g.readonly, {'readonly': 1, 'format': 'qcow2'})
        self.assertIs(self.g.network, False)
        self.assertEqual(self.g.mounted, ('/dev/sda1', '/'))
        self.assertEqual(result['staticPodManifestSha256']['etcd.yaml'],
                         hashlib.sha256(b'kind: Pod\n').hexdigest())
        self.assertEqual(result['enabledUnits']['multi-user.target.wants/daily.timer'],
                         '/lib/systemd/system/daily.timer')
        self.assertFalse(result['startupAuthorized'])
        self.assertFalse(result['workloadSuppressionVerified'])

    def test_unknown_geometry_blocks(self):
        self.g.geometry = [{'part_num': 1, 'part_start': 2097152, 'part_size': 4096}]
        with self.assertRaisesRegex(inventory.InventoryBlocked, 'lineage differs'):
            self.inspect()

    def test_fstab_uuid_and_static_symlink_block(self):
        self.g.files['/etc/fstab'] = b'LABEL=wrong / ext4 defaults 0 1\n'
        with self.assertRaisesRegex(inventory.InventoryBlocked, 'fstab'):
            self.inspect()
        self.g.files['/etc/fstab'] = b'LABEL=cloudimg-rootfs / ext4 defaults 0 1\n'
        self.g.links['/etc/kubernetes/manifests/etcd.yaml'] = '/tmp/other'
        with self.assertRaisesRegex(inventory.InventoryBlocked, 'linked'):
            self.inspect()

    def test_receipt_disk_and_postread_drift_block(self):
        (self.root / 'cv5g-cp.qcow2').write_bytes(b'changed')
        with self.assertRaisesRegex(inventory.InventoryBlocked, 'bytes differ'):
            self.inspect()
        (self.root / 'cv5g-cp.qcow2').write_bytes(b'toy-cv5g-cp.qcow2')
        original = inventory._inspect_guest
        def mutate(g, layout):
            result = original(g, layout)
            (self.root / 'jammy.img').write_bytes(b'drift')
            return result
        with patch.object(inventory, '_inspect_guest', side_effect=mutate):
            with self.assertRaisesRegex(inventory.InventoryBlocked, 'changed during'):
                self.inspect()

    def test_linked_disk_blocks(self):
        disk = self.root / 'cv5g-cp.qcow2'
        disk.unlink()
        try:
            disk.symlink_to(self.root / 'jammy.img')
        except OSError:
            self.skipTest('Windows symlink privilege unavailable')
        with self.assertRaises(inventory.InventoryBlocked):
            self.inspect()

    def test_missing_guestfs_dependency_blocks(self):
        with patch.object(inventory, '_command', side_effect=self.command), patch.dict(sys.modules, {'guestfs': None}):
            with self.assertRaisesRegex(inventory.InventoryBlocked, 'python3-guestfs'):
                inventory.inspect_stage(self.receipt, sha(self.receipt), self.layout,
                                        sha(self.layout), 'cv5g-cp')


if __name__ == '__main__':
    unittest.main()
